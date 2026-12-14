"""Incremental queue projection. Dirty records survive worker failures/restarts."""
import threading
import time
from pathlib import Path


def install(conn):
    conn.execute('CREATE TABLE IF NOT EXISTS queue_snapshot_dirty (id INTEGER PRIMARY KEY AUTOINCREMENT, filename TEXT NOT NULL)')
    # Ignore projection caches: rendering must not schedule itself indefinitely.
    ignored = {'processed_at', 'guess_studio', 'guess_performers', 'guess_lib_gen',
               'perf_resolver_json', 'parsed_meta_json'}
    for table in ('processed_files', 'processed_movies'):
        columns = [r[1] for r in conn.execute(f'PRAGMA table_info({table})') if r[1] not in ignored]
        def name(ref):
            if table == 'processed_files':
                return f'{ref}.filename'
            return f"'JAV/' || substr({ref}.filename,7)"
        for action in ('INSERT', 'UPDATE', 'DELETE'):
            refs = ('OLD', 'NEW') if action == 'UPDATE' else (('NEW',) if action == 'INSERT' else ('OLD',))
            condition = ' OR '.join(f'OLD."{c}" IS NOT NEW."{c}"' for c in columns) if action == 'UPDATE' else '1'
            statements = ''.join(f"INSERT INTO queue_snapshot_dirty(filename) SELECT {name(ref)} WHERE "
                                 + (f"{ref}.filename LIKE 'jav://%'" if table == 'processed_movies' else '1') + ';' for ref in refs)
            conn.execute(f'CREATE TRIGGER IF NOT EXISTS snapshot_{table}_{action} AFTER {action} ON {table} WHEN {condition} BEGIN {statements} END')
    for table, expression in (
        ('queue_suggestions', '{ref}.filename'),
        ('queue_search_details', "(SELECT CASE WHEN a.queue_table='processed_movies' THEN 'JAV/'||substr(p.filename,7) ELSE f.filename END FROM file_assets a LEFT JOIN processed_files f ON a.queue_table='processed_files' AND f.id=a.queue_id LEFT JOIN processed_movies p ON a.queue_table='processed_movies' AND p.id=a.queue_id WHERE a.id={ref}.file_id)"),
    ):
        for action in ('INSERT', 'UPDATE', 'DELETE'):
            refs = ('OLD', 'NEW') if action == 'UPDATE' else (('NEW',) if action == 'INSERT' else ('OLD',))
            statements = ''.join(f'INSERT INTO queue_snapshot_dirty(filename) SELECT {expression.format(ref=ref)} WHERE {expression.format(ref=ref)} IS NOT NULL;' for ref in refs)
            conn.execute(f'CREATE TRIGGER IF NOT EXISTS snapshot_{table}_{action} AFTER {action} ON {table} BEGIN {statements} END')


def pending(conn):
    watermark = conn.execute('SELECT COALESCE(MAX(id),0) FROM queue_snapshot_dirty').fetchone()[0]
    names = {r[0] for r in conn.execute('SELECT DISTINCT filename FROM queue_snapshot_dirty WHERE id<=?', (watermark,))}
    return watermark, names


def acknowledge(conn, watermark):
    conn.execute('DELETE FROM queue_snapshot_dirty WHERE id<=?', (watermark,))


def row_maps(db, filenames):
    """Read only affected queue records, including legacy extensionless keys."""
    keys = set(filenames) | {str(Path(n).with_suffix('')) for n in filenames}
    scenes, movies, identities = {}, {}, {}
    with db.get_conn() as conn:
        for table, output, names in (
            ('processed_files', scenes, keys),
            ('processed_movies', movies, {'jav://' + n[4:] for n in keys if n.startswith('JAV/')}),
        ):
            names = sorted(names)
            for offset in range(0, len(names), 400):
                batch = names[offset:offset + 400]
                placeholders = ','.join('?' for _ in batch)
                for r in conn.execute(f'SELECT * FROM {table} WHERE filename IN ({placeholders})', batch):
                    output[r['filename']] = dict(r)
                for r in conn.execute(f'SELECT a.*,p.filename FROM file_assets a JOIN {table} p ON p.id=a.queue_id WHERE a.queue_table=? AND p.filename IN ({placeholders})', [table, *batch]):
                    identities[(table, r['filename'])] = dict(r)
    return scenes, movies, identities


class IncrementalQueue:
    """Refresh is serialized by WarmCache; invalidations may arrive on any thread."""
    def __init__(self, db, builder, annotate, reconciliation_seconds=300, clock=time.monotonic, generation=None):
        self.db, self.builder, self.annotate = db, builder, annotate
        self.interval, self.clock = reconciliation_seconds, clock
        self.generation = generation
        self.last_generation = None
        self.snapshot = None
        self.filed = set()
        self.last_full = 0
        self.lock = threading.Lock()
        self.dirty = set()
        self.full = True

    def invalidate(self, filenames=(), *, full=False):
        with self.lock:
            self.dirty.update(filenames)
            self.full |= full

    def refresh(self):
        with self.lock:
            dirty, full = self.dirty, self.full
            self.dirty, self.full = set(), False
        try:
            with self.db.get_conn() as conn:
                watermark, changed = pending(conn)
            dirty |= changed
            generation = self.generation() if self.generation else None
            full |= generation != self.last_generation
            full |= self.snapshot is None or self.clock() - self.last_full >= self.interval
            if not full and not dirty:
                return self.snapshot
            if not full:
                # Legacy DB keys can omit the extension; preserve parent scope.
                dirty |= {n for n in [*(f['filename'] for f in self.snapshot['files']), *self.filed]
                          if str(Path(n).with_suffix('')) in dirty}
            result = self.builder(None if full else dirty)
            if result.get('error'):
                raise RuntimeError(result['error'])
            filed = set(result.get('_filed_names', ()))
            if full:
                rows = {f['filename']: f for f in result['files']}
            else:
                rows = {f['filename']: f for f in self.snapshot['files'] if f['filename'] not in dirty}
                rows.update((f['filename'], f) for f in result['files'])
                filed |= self.filed - dirty
            # Copy row dictionaries before updating cross-file duplicate counts.
            files = [dict(rows[n]) for n in sorted(rows)]
            self.annotate(files)
            counts = dict(total=len(files) + len(filed), filed=len(filed), unmatched=0,
                          error=0, no_dir=0, pending=0, untracked=0)
            for row in files:
                status = row.get('prev_status')
                counts[status if status in ('unmatched', 'error', 'no_dir', 'pending') else 'untracked'] += 1
            snapshot = dict(files=files, source_dir=result['source_dir'], status_counts=counts)
            # Acknowledge only captured events: concurrent mutations remain dirty.
            with self.db.get_conn() as conn:
                acknowledge(conn, watermark)
            self.snapshot, self.filed = snapshot, filed
            self.last_generation = generation
            if full:
                self.last_full = self.clock()
            return snapshot
        except Exception:
            with self.lock:
                self.dirty.update(dirty)
                self.full |= full
            raise


def affected_entries(filenames, settings, extensions, prune=()):
    """Resolve changed paths directly; never recursively walk the inbox."""
    entries = {}
    for name in sorted(filenames):
        rel = Path(name)
        if rel.is_absolute() or any(p.startswith('.') or p.lower() in prune for p in rel.parts):
            continue
        roots = [(settings.get('source_dir'), rel)]
        if name.startswith('Vices/') and settings.get('vice_download_watch_dir'):
            roots.append((settings['vice_download_watch_dir'], Path(name[6:])))
        elif name.startswith('JAV/') and settings.get('jav_download_watch_dir'):
            roots.append((settings['jav_download_watch_dir'], Path(name[4:])))
        for raw, inner in roots:
            if not raw:
                continue
            if raw != settings.get('source_dir') and 'sample' in rel.name.lower():
                continue
            path = Path(raw).expanduser() / inner
            # Legacy extensionless database keys require a local parent lookup.
            if path.suffix.lower() in extensions:
                candidates = [path]
            elif path.parent.is_dir():
                candidates = sorted(p for p in path.parent.iterdir() if p.stem == path.name)
            else:
                candidates = []
            found = False
            for candidate in candidates:
                if candidate.suffix.lower() not in extensions or not candidate.is_file():
                    continue
                actual_name = str(rel.parent / candidate.name)
                entries[actual_name] = candidate
                found = True
            if found:
                break
    return sorted(entries.items())


def generation(db):
    settings = db.get_settings()
    keys = ('source_dir', 'vice_download_watch_dir', 'jav_download_watch_dir',
            'library_walk_prune_dirs', 'filename_patterns', 'filename_strip_words',
            'site_abbreviations', 'site_rename_map')
    return db.library_match_generation(), tuple(settings.get(key, '') for key in keys)
