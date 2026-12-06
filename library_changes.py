"""Durable changed-file worklist; filesystem events never decode video."""
import logging
import os
from pathlib import Path
from threading import Lock
from time import time

_log = logging.getLogger(__name__)
_setup_lock = Lock()
_watch_lock = Lock()
_observer = None
_watches = {}


def install(db):
    with _setup_lock, db.get_conn() as conn:
        exists = conn.execute("SELECT 1 FROM sqlite_master WHERE name='library_changes'").fetchone()
        conn.execute('''CREATE TABLE IF NOT EXISTS library_changes (
            row_id INTEGER PRIMARY KEY, version INTEGER NOT NULL DEFAULT 1, output TEXT, next_check REAL NOT NULL DEFAULT 0)''')
        conn.execute('CREATE INDEX IF NOT EXISTS library_changes_due ON library_changes(next_check,row_id)')
        conn.execute('''CREATE TRIGGER IF NOT EXISTS library_changes_insert AFTER INSERT ON library_files BEGIN
            INSERT INTO library_changes(row_id) VALUES(NEW.id)
            ON CONFLICT(row_id) DO UPDATE SET version=version+1,next_check=0; END''')
        conn.execute('''CREATE TRIGGER IF NOT EXISTS library_changes_update
            AFTER UPDATE OF destination,media_mtime,phash_2 ON library_files
            WHEN OLD.destination IS NOT NEW.destination OR OLD.media_mtime IS NOT NEW.media_mtime
                OR (OLD.phash_2 IS NOT NULL AND NEW.phash_2 IS NULL)
            BEGIN INSERT INTO library_changes(row_id) VALUES(NEW.id)
            ON CONFLICT(row_id) DO UPDATE SET version=version+1,next_check=0; END''')
        conn.execute('''CREATE TRIGGER IF NOT EXISTS library_changes_delete AFTER DELETE ON library_files BEGIN
            DELETE FROM library_changes WHERE row_id=OLD.id; END''')
        # One-time recovery of incomplete filing records, without touching disk.
        if not exists:
            conn.execute("INSERT OR IGNORE INTO library_changes(row_id) SELECT id FROM library_files WHERE phash_2 IS NULL OR phash_2=''")


def enqueue(db, row_id, output=None):
    with db.get_conn() as conn:
        conn.execute('''INSERT INTO library_changes(row_id,output) VALUES(?,?)
            ON CONFLICT(row_id) DO UPDATE SET version=version+1,next_check=0,output=COALESCE(excluded.output,output)''',
            (row_id, output))


def changed_path(db, path, extensions, directory=False):
    path = os.path.abspath(path)
    with db.get_conn() as conn:
        if directory:
            # Escape wildcard characters in user-controlled directory names.
            prefix = path.rstrip(os.sep) + os.sep
            pattern = prefix.replace('\\', '\\\\').replace('%', '\\%').replace('_', '\\_') + '%'
            rows = conn.execute("SELECT id FROM library_files WHERE destination LIKE ? ESCAPE '\\'", (pattern,)).fetchall()
        elif Path(path).suffix.lower() in extensions:
            # An extension-changing rename still belongs to the original row.
            rows = conn.execute('SELECT id,destination FROM library_files WHERE destination=? OR filename_stem=?',
                                (path, Path(path).stem)).fetchall()
            rows = [r for r in rows if Path(r['destination']).parent == Path(path).parent]
        else:
            return
        for row in rows:
            conn.execute('''INSERT INTO library_changes(row_id) VALUES(?)
                ON CONFLICT(row_id) DO UPDATE SET version=version+1,next_check=0''', (row['id'],))


def pending(db, limit):
    with db.get_conn() as conn:
        return [dict(r) for r in conn.execute('''SELECT f.*,c.version AS change_version,c.output AS change_output
            FROM library_changes c JOIN library_files f ON f.id=c.row_id WHERE c.next_check<=? ORDER BY c.next_check,c.row_id LIMIT ?''', (time(), limit))]


def defer(db, row, seconds):
    with db.get_conn() as conn:
        conn.execute('UPDATE library_changes SET next_check=? WHERE row_id=? AND version=?',
                     (time() + seconds, row['id'], row['change_version']))


def acknowledge(db, row):
    with db.get_conn() as conn:
        conn.execute('DELETE FROM library_changes WHERE row_id=? AND version=?', (row['id'], row['change_version']))


def watch(db, roots, extensions):
    """Native events avoid polling every video. Existing indexing repairs missed events."""
    global _observer
    from watchdog.events import FileSystemEventHandler
    from watchdog.observers import Observer

    class Changes(FileSystemEventHandler):
        def on_any_event(self, event):
            if event.event_type not in ('created', 'modified', 'deleted', 'moved', 'closed'):
                return
            # Directory modifications accompany every child write; the child's
            # own event is sufficient. Moves/deletes must cover indexed children.
            if event.is_directory and event.event_type not in ('moved', 'deleted'):
                return
            try:
                changed_path(db, event.src_path, extensions, event.is_directory)
                if event.event_type == 'moved':
                    changed_path(db, event.dest_path, extensions, event.is_directory)
            except Exception:
                _log.exception('Could not queue library file change')

    desired = sorted({os.path.abspath(r) for r in roots if r}, key=len)
    desired = {p for p in desired if not any(p != q and p.startswith(q.rstrip(os.sep)+os.sep) for q in desired)}
    with _watch_lock:
        if _observer is None:
            _observer = Observer()
            _observer.start()
        for path in set(_watches) - desired:
            _observer.unschedule(_watches.pop(path))
        for path in desired - set(_watches):
            try:
                _watches[path] = _observer.schedule(Changes(), path, recursive=True)
            except OSError:
                _log.exception('Library change monitoring unavailable for %s; indexing or post-process notification is required', path)


def stop():
    global _observer
    with _watch_lock:
        if _observer is not None:
            _observer.stop()
            _observer.join(timeout=2)
            _observer = None
        _watches.clear()
