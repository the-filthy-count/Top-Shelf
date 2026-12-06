"""Incremental reconciliation of filed videos after external processing."""
import json
from pathlib import Path
from threading import Lock
from time import monotonic

_lock = Lock()
_run_lock = Lock()
_observed = {}
_pending = {}
_errors = {}
SCAN_BATCH = 500

def signature(path):
    st = Path(path).stat()
    return (st.st_size, st.st_mtime_ns)

def needs_hash(row, path):
    try:
        size, mtime = signature(path)
    except FileNotFoundError:
        return False
    return not row.get("phash_2") or (row.get("phash_2_size"), row.get("phash_2_mtime_ns")) != (size, mtime)

def queue_completion(db, original, output, extensions):
    if not original or not output:
        raise ValueError("Both original_path and output_path are required")
    original, output = Path(original).resolve(), Path(output).resolve()
    row = db.library_file_get_by_destination(str(original))
    if not row:
        raise ValueError("Original path is not an indexed library file")
    root = Path(row.get("library_root") or original.parent).resolve()
    if not output.is_relative_to(root) or output.suffix.lower() not in extensions or not output.is_file():
        raise ValueError("Output must be a video within the same library root")
    from library_changes import install, enqueue
    install(db)
    enqueue(db, int(row["id"]), str(output))
    return int(row["id"])

def replacement(row, rows, extensions):
    original = Path(row["destination"])
    if original.is_file():
        return original
    # Only reconcile an unambiguous extension change in the SAME directory.
    peers = [r for r in rows if Path(r["destination"]).parent == original.parent
             and Path(r["destination"]).stem == original.stem]
    if len(peers) != 1:
        return None
    try:
        matches = [p for p in original.parent.iterdir() if p.stem == original.stem
                   and p.suffix.lower() in extensions and p.is_file()]
    except FileNotFoundError:
        return None
    return matches[0] if len(matches) == 1 else None

def saved_media_probe(media, expected_signature, path, probe):
    """Reuse inbox analysis only for the unchanged file that was moved."""
    try:
        cached = json.loads(media.get('media_signature') or 'null')
        valid = (cached and tuple(cached[2:4]) == expected_signature
                 and signature(path) == expected_signature
                 and all(media.get(k) for k in ('media_codec', 'media_width', 'media_height')))
    except (ValueError, TypeError, OSError):
        valid = False
    if not valid:
        return probe({}, path)
    # Let the normal helper derive filesystem dates, while skipping ffprobe.
    return probe({**media, 'media_mtime': path.stat().st_mtime}, path)


class UnchangedFailedFile(ValueError):
    """A recorded failure needs changed bytes or an explicit retry."""


class RecordedMediaFailure(RuntimeError):
    """Decode or probe error saved with the attempted file signature."""


def _failure_table(db):
    with db.get_conn() as conn:
        conn.execute("""CREATE TABLE IF NOT EXISTS library_reconcile_failures (
            row_id INTEGER PRIMARY KEY, path TEXT NOT NULL, size INTEGER NOT NULL,
            mtime_ns INTEGER NOT NULL)""")
        conn.execute("""CREATE TRIGGER IF NOT EXISTS library_reconcile_failure_delete
            AFTER DELETE ON library_files BEGIN
            DELETE FROM library_reconcile_failures WHERE row_id=OLD.id; END""")


def failed_unchanged(db, row, path, before):
    _failure_table(db)
    with db.get_conn() as conn:
        failed = conn.execute('SELECT path,size,mtime_ns FROM library_reconcile_failures WHERE row_id=?',
                              (row['id'],)).fetchone()
        # Existing errors predate signature tracking. Park them once on upgrade;
        # do not incur another failing decode just to establish a baseline.
        if failed is None and row.get('media_error'):
            conn.execute('INSERT INTO library_reconcile_failures VALUES(?,?,?,?)',
                         (row['id'], str(path), *before))
            return True
    return bool(failed and tuple(failed) == (str(path), *before))


def refresh(db, row, path, compute, probe, *, known_hash=None, known_signature=None, known_media=None, force=False):
    """Publish only results for a file unchanged throughout hashing/probing."""
    path = Path(path)
    before = signature(path)
    _failure_table(db)
    if not force and failed_unchanged(db, row, path, before):
        raise UnchangedFailedFile('Fingerprint failed previously; change the file or retry manually')
    try:
        h = known_hash if known_hash and known_signature == before else compute(path)
        if not h:
            raise ValueError('Fingerprint returned no result')
        fields = saved_media_probe(known_media, known_signature, path, probe) if known_media else probe({}, path)
        if fields is None:
            raise ValueError('Media probe returned no result')
    except Exception as exc:
        with db.get_conn() as conn:
            conn.execute("UPDATE library_files SET media_error=? WHERE id=? AND destination=?",
                         (str(exc)[:1000], row["id"], row["destination"]))
            conn.execute("""INSERT INTO library_reconcile_failures VALUES(?,?,?,?)
                ON CONFLICT(row_id) DO UPDATE SET path=excluded.path,size=excluded.size,mtime_ns=excluded.mtime_ns""",
                (row['id'], str(path), *before))
        raise RecordedMediaFailure(str(exc)) from exc
    if signature(path) != before:
        return False
    mt, created, codec, width, height = fields
    with db.get_conn() as conn:
        current = conn.execute("SELECT destination FROM library_files WHERE id=?", (row["id"],)).fetchone()
        if not current or current["destination"] != row["destination"]:
            return False
        occupied = conn.execute("SELECT id FROM library_files WHERE destination=? AND id!=?", (str(path), row["id"])).fetchone()
        if occupied:
            return False
        conn.execute("UPDATE library_files SET destination=?, current_filename=?, filename_stem=?, "
                     "phash_2=?, phash_2_size=?, phash_2_mtime_ns=?, phash_3=NULL, phash_3_scanned_at=NULL, "
                     "media_mtime=?, file_created_iso=?, media_codec=?, media_width=?, media_height=?, "
                     "is_removed=0, removed_at=NULL, media_error=NULL, updated_at=? WHERE id=?",
                     (str(path), path.name, path.stem, h, *before, mt, created, codec, width, height, db._iso_now(), row["id"]))
        conn.execute('DELETE FROM library_reconcile_failures WHERE row_id=?', (row['id'],))
        # Preserve links back to the original pipeline records.
        conn.execute("UPDATE processed_files SET destination=?, destination_base=?, destination_ext=? WHERE destination=?",
                     (str(path), str(path.with_suffix("")), path.suffix.lower().lstrip("."), row["destination"]))
        conn.execute("UPDATE processed_movies SET destination=? WHERE destination=?", (str(path), row["destination"]))
        conn.commit()
    return True

def reconcile(db, compute, probe, extensions, emit):
    from library_changes import install, pending, acknowledge, defer
    # Scheduled max_instances=1 plus this lock also protects manual invocation.
    if not _run_lock.acquire(blocking=False):
        return
    try:
        install(db)
        _failure_table(db)
        if _observed:
            with db.get_conn() as conn:
                live = {r[0] for r in conn.execute(
                    'SELECT row_id FROM library_changes WHERE row_id IN (' + ','.join('?' for _ in _observed) + ')',
                    list(_observed))}
            for rid in set(_observed) - live:
                _observed.pop(rid, None)
        selected = pending(db, SCAN_BATCH)
        attempted = 0
        for row in selected:
            rid = int(row["id"])
            explicit = row.get("change_output")
            try:
                from storage_health import root_operation
                with root_operation(row.get("library_root") or Path(row["destination"]).parent):
                    if explicit:
                        path = Path(explicit)
                    else:
                        with db.get_conn() as conn:
                            peers = [dict(r) for r in conn.execute(
                                "SELECT * FROM library_files WHERE filename_stem=? OR id=?",
                                (Path(row["destination"]).stem, rid))]
                        path = replacement(row, peers, extensions)
                    if path is None:
                        _observed.pop(rid, None)
                        defer(db, row, 3600)
                        continue
                    sig = (str(path), *signature(path))
                    if not explicit and failed_unchanged(db, row, path, sig[1:]):
                        acknowledge(db, row)
                        _observed.pop(rid, None)
                        continue
                    if not row.get("media_error") and not needs_hash(row, path) and str(path) == row["destination"]:
                        _observed.pop(rid, None)
                        acknowledge(db, row)
                        continue
                    old = _observed.get(rid)
                    now = monotonic()
                    if not old or old[0] != sig:
                        if row.get("phash_2") or row.get("phash_3"):
                            with db.get_conn() as conn:
                                conn.execute("UPDATE library_files SET phash_2=NULL, phash_3=NULL, phash_3_scanned_at=NULL WHERE id=? AND destination=?", (rid, row["destination"]))
                                conn.commit()
                        if rid in _observed or len(_observed) < SCAN_BATCH * 2:
                            _observed[rid] = (sig, now)
                        continue
                    if now - old[1] < 60:
                        continue
                    attempted += 1
                    if refresh(db, row, path, compute, probe, force=bool(explicit)):
                        acknowledge(db, row)
                        _observed.pop(rid, None)
                        _errors.pop(rid, None)
                        emit(f"Library fingerprint updated: {path.name}")
                    else:
                        _observed.pop(rid, None)
            except UnchangedFailedFile:
                acknowledge(db, row)
                _observed.pop(rid, None)
            except RecordedMediaFailure as exc:
                acknowledge(db, row)
                _observed.pop(rid, None)
                emit(f"Library reconciliation requires manual retry or a changed file: {exc}")
            except Exception as exc:
                if len(_errors) >= 1000:
                    _errors.pop(next(iter(_errors)))
                _errors[rid] = monotonic() + 3600
                defer(db, row, 3600)
                emit(f"Library reconciliation: {exc}")
            if attempted >= 4:
                break
    finally:
        _run_lock.release()
