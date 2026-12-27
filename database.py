"""
SQLite database for Top-Shelf phash filer.
"""

import json
import re
import sqlite3
import threading
import time
import unicodedata
from collections.abc import Callable
from datetime import datetime, timedelta, timezone
from pathlib import Path

import os


def studio_logo_slug(text: str) -> str:
    """Normalised lookup key for the studio_logos table.

    Mirrors main.normalise() exactly so studio names from NFOs, scene
    metadata, RSS titles, and the seed-time filenames all collapse to the
    same key. Lowercased, hyphens/dots/underscores → spaces, non-alnum
    stripped, whitespace collapsed.
    """
    text = unicodedata.normalize("NFD", text or "")
    text = "".join(c for c in text if unicodedata.category(c) != "Mn")
    text = text.lower().replace("-", " ").replace("_", " ").replace(".", " ")
    text = re.sub(r"[^a-z0-9 ]", "", text)
    return re.sub(r"\s+", " ", text).strip()

# Use /app/database if it exists (Docker), otherwise fall back to app directory
_db_dir    = Path("/app/database") if Path("/app/database").exists() else Path(__file__).parent
DB_PATH    = Path(os.environ.get("DB_PATH", str(_db_dir / "phash_filer.db")))
_in_docker = Path("/app/database").exists()

DEFAULTS = {
    "source_dir":        "/downloads/scenes" if _in_docker else "/path/to/your/downloads/scenes",
    "series_dir":        "/library/Series" if _in_docker else "/path/to/your/library/Series",
    "pattern_series":    "{studio} - S{year}E{month}{day} - {title}",
    "pattern_performer": "{performer} - S{year}E{month}{day} - {studio} - {title}",
    "api_key_stashdb":   "",
    "api_key_tpdb":      "",
    "api_key_fansdb":    "",
    "api_key_javstash":  "",
    #: Dedicated JAV library root (indexed like Series/Features). Optional.
    "jav_dir":           "",
    #: Distinct download inbox for JAV releases. Files landing here go
    #: through the movie pipeline in place; their processed_movies row
    #: is what the /unmatched JAV tab reads. Empty = no JAV pipeline
    #: (falls back to movies_source_dir).
    "jav_download_watch_dir": "",
    "iafd_search_enabled": "true",
    #: IAFD background enrichment — slowly scrapes each library
    #: performer's filmography so the bulk matcher and library UI
    #: can read locally instead of hitting IAFD live. Tick every N
    #: minutes; queue-mentioned performers jump to the top of the
    #: pick order inside each tick.
    "iafd_trickle_enabled":          "false",
    "iafd_trickle_interval_minutes": "5",
    "iafd_trickle_refresh_days":     "30",
    "retry_enabled":      "true",
    "retry_hour":         "1",
    "retry_frequency_h":  "24",
    "features_dir":       "/library/Features" if _in_docker else "/path/to/your/library/Features",
    "movies_source_dir":  "/downloads/movies" if _in_docker else "/path/to/your/downloads/movies",
    "api_key_tmdb":       "",
    "stash_enabled":      "true",
    "stash_url":          "",
    "stash_api_key":      "",
    "jellyfin_enabled":   "true",
    "jellyfin_url":       "",
    "jellyfin_api_key":   "",
    "plex_enabled":       "true",
    "plex_url":           "",
    "plex_token":         "",
    "emby_enabled":       "true",
    "emby_url":           "",
    "emby_api_key":       "",
    "prowlarr_url":       "",
    "prowlarr_api_key":   "",
    "prowlarr_category":  "Top-Shelf",
    "prowlarr_category_movies": "",
    "download_rss_feeds": "[]",
    # Seeded news-feed list — applied on first launch so /news has
    # content immediately. Mirrors `_NEWS_DEFAULT_FEEDS` in main.py.
    # Stored as JSON so users can prune / extend via Settings without
    # reaching for the database.
    "news_rss_feeds":     '["http://www.lukeisback.com/feed/", "https://www.venus-adult-news.com/en/feed", "https://www.xbiz.com/rss/all.xml", "https://www.mypornstarblogs.com/feed/", "https://adultfyi.com/feed/", "https://blog.iwantclips.com/feed/", "https://avn.com/feed/articles.rss", "https://theporndude.com/blog/feed/", "https://mikesouth.com/feed/", "https://www.ladbible.com/adult-industry.rss"]',
    "prowlarr_torrent_client": "",
    "prowlarr_nzb_client": "",
    "nzbget_url":         "",
    "nzbget_user":        "nzbget",
    "nzbget_pass":        "",
    "dl_nzb_client":      "",
    "dl_nzb_host":        "",
    "dl_nzb_port":        "",
    "dl_nzb_user":        "",
    "dl_nzb_pass":        "",
    "dl_nzb_api_key":     "",
    "dl_torrent_client":  "",
    "dl_torrent_host":    "",
    "dl_torrent_port":    "",
    "dl_torrent_user":    "",
    "dl_torrent_pass":    "",
    # Native priority value for the active client. Interpreted per-
    # client at grab time:
    #   NZBGet  → int (-100/-50/0/50/100/900)
    #   SABnzbd → int (-2/-1/0/1/2)
    #   Transmission → int (-1/0/1)
    #   qBittorrent → "top"/"normal"/"bottom"  (queue position only)
    #   Deluge      → "top"/"normal"/"bottom"  (queue position only)
    "dl_nzb_priority":     "0",
    "dl_torrent_priority": "normal",
    "tpdb_sync_enabled":      "false",
    "tpdb_sync_frequency_h":  "24",
    "tpdb_sync_hour":         "2",
    "tpdb_sync_performer_dir": "",
    "tpdb_sync_studio_dir":   "",
    "tpdb_sync_to_favs":      "false",
    "alias_lookup_enabled":   "false",
    "library_index_queue_matching_enabled": "true",
    "library_walk_prune_dirs": "",
    "media_scan_enabled": "true",
    "media_scan_debounce_mins": "5",
    "folder_watch_enabled":    "true",
    "folder_watch_hold_secs":  "60",
    "download_watch_enabled":  "false",
    "download_watch_dir":      "/downloads/complete" if _in_docker else "/path/to/your/downloads/complete",
    "movie_download_watch_dir": "",
    "download_watch_hold_secs": "300",
    "download_import_remove_client": "false",
    "favourites_scan_enabled": "false",
    "favourites_scan_hour":    "3",
    "library_phash3_rescan_enabled":       "false",
    "library_phash3_rescan_interval_days": "30",
    "site_abbreviations":      '{"brcc": "Backroom Casting Couch", "excogi": "Exploited College Girls", "nvg": "Net Video Girls", "brf": "Backroom Facials", "hmf": "Hot MILFs Fuck", "bex": "BrazzersExxtra", "ps": "PropertySex", "rk": "Reality Kings", "atk": "ATK", "ftv": "FTV Girls", "bangcasting": "Bang! Casting", "tonightsgf": "Tonights Girlfriend", "2drops": "2 Drops", "hookhot": "Hookup Hotshot", "spacejunk": "Space Junk", "shoplyfter": "Shoplyfter", "painal": "Painal", "wasteland": "Wasteland Ultra", "xxxjob": "XXX Job Interviews", "brandnew": "Brand New Amateurs", "czechcast": "Czech Casting", "czechstreet": "Czech Streets", "escortcast": "Escort Casting", "fuckt5": "Fuck Team Five", "hoby": "Hoby Buchanon", "perv": "Perv Principal"}',
    "site_rename_map":         '{"Shoplyfter Mylf": "Shoplyfter", "Net Girl": "Net Video Girls", "Tonights Girlfriend": "Tonights Girlfriend", "BANG! Casting": "Bang! Casting", "Manyvids 2 Drops Studio": "2 Drops"}',
    "filename_patterns":       "pipe|dot_date|dot_date_short|bracket_site|dash_date",
    "filename_strip_words":    "fuckingsession.com,lulustream.com,xvideoscom,xvideos.com,pornhub.com",
    "min_file_size_mb":        "10",
    "tag_blacklist":           "",
    "scene_title_blacklist":   "[]",
    "monitored_tags":          "[]",
    "log_retention_days":      "14",
}

DEFAULT_PERFORMER_DIRS = [
    {"path": "/library/Stars"   if _in_docker else "/path/to/your/library/Stars",   "label": "Stars",   "rank": 1},
    {"path": "/library/Erotica" if _in_docker else "/path/to/your/library/Erotica", "label": "Erotica", "rank": 2},
    {"path": "/library/E-Girls" if _in_docker else "/path/to/your/library/E-Girls", "label": "E-Girls", "rank": 3},
]


class _ThreadConnectionOwner:
    """Close SQLite deterministically when a thread exits, before cyclic GC."""
    def __init__(self, conn):
        self.conn = conn

    def __del__(self):
        try:
            self.conn.close()
        except Exception:
            pass


_conn_thread_local = threading.local()


def close_thread_connection():
    conn = getattr(_conn_thread_local, "conn", None)
    if conn is not None:
        try:
            conn.close()
        finally:
            del _conn_thread_local.conn
            if hasattr(_conn_thread_local, "owner"):
                del _conn_thread_local.owner


class TimedConnection(sqlite3.Connection):
    """Bounded aggregate latency metrics, without SQL text or user data."""
    def execute(self, *args, **kwargs):
        from performance_metrics import measure
        with measure("database.execute"):
            return super().execute(*args, **kwargs)

    def executemany(self, *args, **kwargs):
        from performance_metrics import measure
        with measure("database.executemany"):
            return super().executemany(*args, **kwargs)

    def commit(self):
        from performance_metrics import measure
        with measure("database.commit"):
            return super().commit()

    def __exit__(self, *args):
        from performance_metrics import measure
        with measure("database.transaction_end"):
            return super().__exit__(*args)


def get_conn() -> sqlite3.Connection:
    """Return a SQLite connection with per-connection PRAGMAs applied.

    Connections are cached per-thread — every helper used to open a
    fresh sqlite3 connection (and immediately close it when its `with`
    block exited), which under WAL is cheap but not free: sqlite3.connect
    still opens the DB file, reads the header, allocates the connection
    object and reapplies PRAGMAs. Under the load of the queue snapshot
    (hundreds of small helpers back-to-back), that adds up. The cached
    conn is reused across every subsequent `with get_conn() as conn:`
    in the same thread — sqlite3's Connection context manager only
    commits/rolls back on exit, it never closes.

    `journal_mode=WAL` is sticky on the database file (set once in
    `init_db`), but `busy_timeout` and `synchronous` are per-connection
    and reset to defaults for every new connection. Without an explicit
    busy_timeout writes fail immediately on contention with
    `database is locked` — the symptom is random 500s and lost
    session-slide writes (which look like sporadic logouts because the
    expiry stops getting refreshed)."""
    conn = getattr(_conn_thread_local, "conn", None)
    if conn is not None:
        return conn
    conn = sqlite3.connect(str(DB_PATH), timeout=10.0, factory=TimedConnection)
    conn.row_factory = sqlite3.Row
    # 10s busy_timeout: any writer that finds the lock held will retry
    # for up to 10s before raising. Plenty of headroom for transient
    # contention from the trickle workers / Watchdog / library indexer.
    try:
        conn.execute("PRAGMA busy_timeout=10000")
        # Keep committed recovery/filing records durable across host crashes.
        conn.execute("PRAGMA synchronous=FULL")
    except BaseException:
        conn.close()
        raise
    _conn_thread_local.owner = _ThreadConnectionOwner(conn)
    _conn_thread_local.conn = conn
    return conn


def _filename_stem_ext(name: str) -> tuple[str, str | None]:
    p = Path(name or "")
    stem = p.stem
    suf = p.suffix.lower().lstrip(".")
    return stem, (suf or None)


def _path_base_ext(path_str: str) -> tuple[str, str | None]:
    p = Path((path_str or "").strip())
    if not str(p):
        return "", None
    base = str(p.with_suffix(""))
    suf = p.suffix.lower().lstrip(".")
    return base, (suf or None)


# Same set as main.VIDEO_EXTENSIONS — try stored ext first, then these (re-encode .mp4 → .mkv).
_VIDEO_SUFFIXES_TRY: tuple[str, ...] = (
    ".mp4",
    ".mkv",
    ".m4v",
    ".avi",
    ".wmv",
    ".mov",
    ".flv",
    ".webm",
    ".ts",
    ".m2ts",
    ".mpg",
    ".mpeg",
)


def processed_files_find_on_disk_path(
    destination: str | None,
    destination_base: str | None,
    destination_ext: str | None,
) -> str | None:
    """
    Resolve a filed video on disk: exact destination path, or same folder + same basename
    with any supported video extension (handles re-encode mp4 → mkv, etc.).
    """
    dest = (destination or "").strip()
    if dest and Path(dest).is_file():
        return str(Path(dest).resolve())
    base = (destination_base or "").strip()
    if not base and dest:
        base = str(Path(dest).with_suffix(""))
    if not base:
        return None
    parent = Path(base).parent
    stem_name = Path(base).name
    stored = (destination_ext or "").strip().lower().lstrip(".")
    order: list[str] = []
    if stored:
        order.append("." + stored)
    for suf in _VIDEO_SUFFIXES_TRY:
        if suf not in order:
            order.append(suf)
    seen: set[str] = set()
    for suf in order:
        if suf in seen:
            continue
        seen.add(suf)
        cand = parent / (stem_name + suf)
        if cand.is_file():
            return str(cand.resolve())
    return None


def processed_files_find_on_disk_path_loose(
    destination: str | None,
    destination_base: str | None,
    destination_ext: str | None,
) -> str | None:
    """Like ``processed_files_find_on_disk_path`` but, if the strict
    path/extension permutations all miss, falls back to a case-insensitive
    directory scan: any sibling video file whose stem matches (lowercased)
    counts as a re-encoded version of the same logical file. Useful when
    the user re-muxed a file in a tool that swapped case or normalised
    whitespace alongside the extension change."""
    strict = processed_files_find_on_disk_path(destination, destination_base, destination_ext)
    if strict:
        return strict
    base = (destination_base or "").strip()
    dest = (destination or "").strip()
    if not base and dest:
        base = str(Path(dest).with_suffix(""))
    if not base:
        return None
    parent = Path(base).parent
    if not parent.is_dir():
        return None
    want_stem = Path(base).name.casefold()
    try:
        for child in parent.iterdir():
            if not child.is_file():
                continue
            if child.suffix.lower() not in _VIDEO_SUFFIXES_TRY:
                continue
            if child.with_suffix("").name.casefold() == want_stem:
                try:
                    return str(child.resolve())
                except OSError:
                    return str(child)
    except OSError:
        return None
    return None


def processed_files_repair_destination_row_if_found(row: dict, *, loose: bool = False) -> bool:
    """If the video exists (exact path or alternate extension), refresh destination* columns. Returns True if on disk.

    ``loose=True`` also accepts a same-stem (case-insensitive) sibling
    video file in the same directory — used by the manual "Resolve all"
    orphan action so users can clean up re-encoded files whose names
    drifted in case/whitespace as well as extension.
    """
    finder = (
        processed_files_find_on_disk_path_loose if loose else processed_files_find_on_disk_path
    )
    resolved = finder(
        row.get("destination"),
        row.get("destination_base"),
        row.get("destination_ext"),
    )
    if not resolved:
        return False
    rid = int(row["id"])
    prev = (row.get("destination") or "").strip()
    b, e = _path_base_ext(resolved)
    base_ok = (row.get("destination_base") or "").strip()
    if prev == resolved and base_ok:
        return True
    with get_conn() as conn:
        conn.execute(
            """
            UPDATE processed_files
            SET destination = ?, destination_base = ?, destination_ext = ?
            WHERE id = ?
            """,
            (resolved, b, e, rid),
        )
        conn.commit()
    return True


def _backfill_processed_files_path_columns(conn: sqlite3.Connection) -> None:
    cur = conn.execute("SELECT id, filename, destination FROM processed_files")
    for r in cur.fetchall():
        rid = int(r["id"])
        fn = r["filename"] or ""
        dst = (r["destination"] or "").strip()
        fst, fex = _filename_stem_ext(fn)
        conn.execute(
            "UPDATE processed_files SET filename_stem = ?, filename_ext = ? WHERE id = ?",
            (fst, fex, rid),
        )
        if dst:
            b, e = _path_base_ext(dst)
            conn.execute(
                "UPDATE processed_files SET destination_base = ?, destination_ext = ? WHERE id = ?",
                (b, e, rid),
            )


def _migrate_processed_filename_to_stem_core(
    conn: sqlite3.Connection,
    *,
    skip_if_done: bool = True,
    progress: Callable[[str, int, int, int], None] | None = None,
) -> dict:
    """
    Scene pipeline identity: normalize processed_files.filename to stem (no extension) where safe.

    Scope: this column only — not library_files, not files on disk. Purpose: lookups and
    upserts stay correct when the same logical download is re-muxed/re-encoded to another
    video extension in the source folder (same stem). Code matches rows using filename OR
    stem (get_phash, update_file, resolve_source_video_path). Filed library paths use
    destination_base + processed_files_find_on_disk_path (alternate extensions) separately.

    Skips rows where multiple processed_files share the same filename_stem (would be two
    different scenes); those keep a full basename key until disambiguated.

    progress(phase, current, total, updated) — phase is "scan" | "apply" | "done".
    Returns {"updated", "skipped_ambiguous", "already_done"}.
    """
    if skip_if_done:
        row = conn.execute(
            "SELECT value FROM settings WHERE key = ?",
            ("migration_processed_filename_stem_v1",),
        ).fetchone()
        if row and (row["value"] or "").strip().lower() == "done":
            if progress:
                progress("done", 0, 0, 0)
            return {"updated": 0, "skipped_ambiguous": 0, "already_done": True}

    cur = conn.execute(
        "SELECT id, filename, filename_stem, filename_ext FROM processed_files"
    )
    rows = cur.fetchall()
    total = len(rows)
    if progress:
        progress("scan", 0, total, 0)

    stems: dict[str, int] = {}
    for i, r in enumerate(rows):
        st = (r["filename_stem"] or "").strip()
        if st:
            stems[st] = stems.get(st, 0) + 1
        if progress and (total <= 1 or i == 0 or (i + 1) % max(1, total // 25) == 0 or i + 1 == total):
            progress("scan", i + 1, total, 0)

    updated = 0
    skipped_ambiguous = 0
    for i, r in enumerate(rows):
        rid = int(r["id"])
        fn = (r["filename"] or "").strip()
        st = (r["filename_stem"] or "").strip()
        fex = (r["filename_ext"] or "").strip().lower()
        if not st or not fn or fn == st:
            pass
        elif stems.get(st, 0) > 1:
            skipped_ambiguous += 1
        elif fex and fn.lower() == f"{st}.{fex}".lower():
            conn.execute(
                "UPDATE processed_files SET filename = ? WHERE id = ?",
                (st, rid),
            )
            updated += 1
        if progress and (total <= 1 or (i + 1) % max(1, total // 25) == 0 or i + 1 == total):
            progress("apply", i + 1, total, updated)

    conn.execute(
        "INSERT OR REPLACE INTO settings (key, value) VALUES (?, ?)",
        ("migration_processed_filename_stem_v1", "done"),
    )
    if progress:
        progress("done", total, total, updated)
    return {
        "updated": updated,
        "skipped_ambiguous": skipped_ambiguous,
        "already_done": False,
    }


def _one_time_migrate_processed_filename_to_stem(conn: sqlite3.Connection) -> None:
    _migrate_processed_filename_to_stem_core(conn, skip_if_done=True, progress=None)


def queue_file_key(video: Path, settings: dict) -> str:
    """Use the same root namespaces as queue path resolution."""
    path = Path(video).resolve()
    for setting, prefix in (("vice_download_watch_dir", "Vices"), ("jav_download_watch_dir", "JAV"), ("source_dir", "")):
        raw = (settings.get(setting) or "").strip()
        if not raw:
            continue
        try:
            relative = path.relative_to(Path(raw).expanduser().resolve()).as_posix()
        except ValueError:
            continue
        return f"{prefix}/{relative}" if prefix else relative
    return str(path)


def queue_cached_row(rows: dict, filename: str) -> dict:
    # Legacy extensionless keys retain their parent path. Never borrow a
    # root-level record for an unrelated nested file with the same basename.
    return rows.get(filename) or rows.get(str(Path(filename).with_suffix(""))) or {}


def resolve_source_video_path(
    source_dir: Path,
    db_filename: str,
    vice_dl_root: Path | None = None,
    jav_dl_root: Path | None = None,
) -> Path | None:
    """Resolve a processed_files.filename (full basename, stem, or a
    subdirectory-prefixed posix rel path like ``Jane Smith/scene.mp4``)
    to a file on disk. Alternate-extension fallback preserves the
    parent-directory prefix so a subdirectory file re-muxed to a
    different container still resolves to its own folder.

    When ``vice_dl_root`` is passed AND the rel is ``Vices/<Vice>/…``,
    that root is checked first — vice-scope files live in
    ``<vice_download_watch_dir>/<Vice>/…`` and only fall back to
    ``<source_dir>/Vices/<Vice>/…`` for legacy placements. Same for
    ``jav_dl_root`` with the ``JAV/…`` prefix."""
    rel_str = str(db_filename or "").strip()
    if any(part.startswith(".") for part in Path(rel_str.replace("\\", "/")).parts):
        return None
    # Vice-scope preference: `Vices/<Vice>/<basename>` maps to the vice
    # download inbox, not source_dir.
    if vice_dl_root is not None and rel_str.startswith("Vices/"):
        parts = rel_str.split("/", 2)
        if len(parts) == 3 and parts[1] and parts[2]:
            inner_rel = parts[2]
            cand = vice_dl_root / parts[1] / inner_rel
            if cand.is_file():
                return cand
            inner_path = Path(inner_rel)
            inner_stem = inner_path.stem
            inner_parent = inner_path.parent
            for suf in _VIDEO_SUFFIXES_TRY:
                q = vice_dl_root / parts[1] / inner_parent / (inner_stem + suf)
                if q.is_file():
                    return q
    # JAV-scope preference: `JAV/<inner_rel>` maps to the jav download
    # inbox. No per-category subfolder split (unlike vices), so the
    # first path component is the release folder itself.
    if jav_dl_root is not None and rel_str.startswith("JAV/"):
        inner_rel = rel_str.split("/", 1)[1] if "/" in rel_str else ""
        if inner_rel:
            cand = jav_dl_root / inner_rel
            if cand.is_file():
                return cand
            inner_path = Path(inner_rel)
            inner_stem = inner_path.stem
            inner_parent = inner_path.parent
            for suf in _VIDEO_SUFFIXES_TRY:
                q = jav_dl_root / inner_parent / (inner_stem + suf)
                if q.is_file():
                    return q
    p = source_dir / db_filename
    if p.is_file():
        return p
    rel = Path(db_filename)
    parent_rel = rel.parent
    stem = rel.stem
    for suf in _VIDEO_SUFFIXES_TRY:
        q = source_dir / parent_rel / (stem + suf)
        if q.is_file():
            return q
    return None


def init_db() -> None:
    with get_conn() as conn:
        conn.execute("PRAGMA journal_mode=WAL")
        conn.execute("PRAGMA synchronous=FULL")
        from app.core.performer_watchlist import install as install_watchlist
        install_watchlist(conn)
        conn.execute("""
            CREATE TABLE IF NOT EXISTS processed_files (
                id            INTEGER PRIMARY KEY AUTOINCREMENT,
                filename      TEXT NOT NULL,
                phash         TEXT,
                match_source  TEXT,
                match_title   TEXT,
                match_studio  TEXT,
                match_date    TEXT,
                performers    TEXT,
                destination   TEXT,
                status        TEXT NOT NULL DEFAULT 'pending',
                error         TEXT,
                processed_at  TEXT
            )
        """)
        conn.execute("CREATE INDEX IF NOT EXISTS idx_filename ON processed_files(filename)")
        conn.execute("CREATE INDEX IF NOT EXISTS idx_pf_status ON processed_files(status)")
        conn.execute("CREATE INDEX IF NOT EXISTS idx_pf_processed_at ON processed_files(processed_at)")
        conn.execute("CREATE INDEX IF NOT EXISTS idx_pf_status_recent ON processed_files(status, processed_at DESC, id DESC)")
        for col_sql in (
            "ALTER TABLE processed_files ADD COLUMN filename_stem TEXT",
            "ALTER TABLE processed_files ADD COLUMN filename_ext TEXT",
            "ALTER TABLE processed_files ADD COLUMN destination_base TEXT",
            "ALTER TABLE processed_files ADD COLUMN destination_ext TEXT",
            "ALTER TABLE processed_files ADD COLUMN match_external_id TEXT",
            "ALTER TABLE processed_files ADD COLUMN media_duration INTEGER",
            "ALTER TABLE processed_files ADD COLUMN media_signature TEXT",
            # Cached filename-parser output: a JSON blob shaped like
            # ``{title, date, site, performers, file_mtime, parsed_at}``.
            # Populated lazily by the queue snapshot builder so the
            # manual-search modal can render parsed fields without
            # waiting on a per-click /api/parse/filename round-trip.
            "ALTER TABLE processed_files ADD COLUMN parsed_meta_json TEXT",
            # Cached studio + performer guess from
            # ``_library_guess_from_release_name`` — persisted so the
            # queue snapshot rebuild doesn't re-run the token scan
            # against every library performer on every rebuild. Reused
            # while ``guess_lib_gen`` matches ``library_match_generation()``
            # — any INSERT/UPDATE/DELETE on favourite_entities or
            # studio_logos shifts the gen and invalidates the cache.
            "ALTER TABLE processed_files ADD COLUMN guess_studio TEXT",
            "ALTER TABLE processed_files ADD COLUMN guess_performers TEXT",
            "ALTER TABLE processed_files ADD COLUMN guess_lib_gen TEXT",
            # Cached output of the queue-snapshot performer resolver
            # (headshot URLs + in/missing-in-library breakdown + dropped-
            # by-filename list). JSON blob carrying its own generation
            # + perf-list hash so the reader can validate before use;
            # avoids the favourite_list scan + IAFD meta reads on
            # cache-hit snapshot rebuilds.
            "ALTER TABLE processed_files ADD COLUMN perf_resolver_json TEXT",
            # Import scope. NULL / 'scene' behaves as-is (routed to Studio /
            # Performer / Vice). 'vice' means the file originated in the
            # Vice download watch dir — routing must file to a matched
            # vice folder or leave the row unmatched; never fall through
            # to Studio / Performer library dirs.
            "ALTER TABLE processed_files ADD COLUMN scope TEXT",
        ):
            try:
                conn.execute(col_sql)
            except sqlite3.OperationalError:
                pass
        # scope filters the Vices / JAV tile snapshot builder; without an
        # index the tile query full-scans processed_files. Index is
        # created after the ADD COLUMN above so the column exists on
        # fresh install AND after the first-run migration.
        try:
            conn.execute("CREATE INDEX IF NOT EXISTS idx_pf_scope ON processed_files(scope)")
        except sqlite3.OperationalError:
            pass
        _backfill_processed_files_path_columns(conn)

        conn.execute("""
            CREATE TABLE IF NOT EXISTS prowlarr_indexers (
                id           INTEGER PRIMARY KEY,
                name         TEXT NOT NULL,
                protocol     TEXT NOT NULL,
                fetched_at   TEXT NOT NULL
            )
        """)

        conn.execute("""
            CREATE TABLE IF NOT EXISTS sessions (
                token      TEXT PRIMARY KEY,
                created_at TEXT NOT NULL,
                expires_at TEXT NOT NULL
            )
        """)

        conn.execute("""
            CREATE TABLE IF NOT EXISTS auth (
                id             INTEGER PRIMARY KEY CHECK (id = 1),
                password_hash  TEXT,
                session_hours  INTEGER NOT NULL DEFAULT 24
            )
        """)
        # Ensure single auth row exists
        conn.execute("INSERT OR IGNORE INTO auth (id) VALUES (1)")
        # Session idle timeout migrated to minute precision so users can
        # configure sub-hour lockouts. session_hours kept for back-compat
        # but session_minutes is authoritative.
        try:
            conn.execute(
                "ALTER TABLE auth ADD COLUMN session_minutes INTEGER NOT NULL DEFAULT 1440"
            )
            conn.execute(
                "UPDATE auth SET session_minutes = COALESCE(session_hours, 24) * 60 "
                "WHERE id = 1"
            )
        except sqlite3.OperationalError:
            pass
        conn.commit()

        # ── Scene-grab provenance ────────────────────────────────────
        # When a user grabs a release from /scenes (clicked a scene tile,
        # searched Prowlarr, sent a result to the download client), we
        # tag the release title with the originating scene's source DB +
        # ID so /downloads can later show the scene's poster on the
        # tile. Match keys are the release title (== job name on the
        # client) and the prowlarr GUID (secondary, since some clients
        # surface it). source_performers is JSON-encoded.
        conn.execute("""
            CREATE TABLE IF NOT EXISTS scene_grab_log (
                id                  INTEGER PRIMARY KEY AUTOINCREMENT,
                release_title       TEXT NOT NULL,
                guid                TEXT,
                download_url        TEXT,
                source_db           TEXT NOT NULL,
                source_id           TEXT NOT NULL,
                kind                TEXT NOT NULL DEFAULT 'scene',
                source_title        TEXT,
                source_studio       TEXT,
                source_performers   TEXT,
                source_poster_url   TEXT,
                source_date         TEXT,
                consumed_at         TEXT,
                created_at          TEXT NOT NULL
            )
        """)
        # download_url / kind / consumed_at / ts_uid added after the
        # initial table shipped — ALTER for any DB created before they
        # existed.
        # download_url: best cross-client match key (NZB/magnet URL).
        # kind: 'scene' vs 'movie', so the auto-file path can short
        #   circuit single-scene grabs without filing every track of a
        #   multi-scene movie release as the parent movie.
        # consumed_at: timestamp the row was used to auto-file, so the
        #   purge job can trim used rows aggressively while keeping
        #   pending ones around longer.
        # ts_uid: a short Top-Shelf-issued opaque id we inject into
        #   the job name as `[ts-XXXXXXXX]` at grab time. Survives
        #   client-side renames and unpack mangling, so it's the
        #   bulletproof match key when filename-based heuristics fail.
        # client_kind / client_job_id capture the stable identifier the
        #   download client returns from append/add/torrent-add (NZBID,
        #   nzo_id, infohash, transmission torrent id, deluge hash). The
        #   ID-based path is the structural source of truth — if the
        #   client tells us "this is job 4711", we don't need to guess
        #   from filenames once it lands on disk.
        # final_name: the canonical top-level on-disk name we asked the
        #   client to use (post-sanitisation / rename). Watch handler
        #   matches the unpacked folder/file against this exactly to
        #   recover the scene_grab_log row when the uid tag was lost.
        for col, decl in (
            ("download_url",  "TEXT"),
            ("kind",          "TEXT NOT NULL DEFAULT 'scene'"),
            ("consumed_at",   "TEXT"),
            ("ts_uid",        "TEXT"),
            ("client_kind",   "TEXT"),
            ("client_job_id", "TEXT"),
            ("final_name",    "TEXT"),
        ):
            try:
                conn.execute(f"ALTER TABLE scene_grab_log ADD COLUMN {col} {decl}")
            except sqlite3.OperationalError:
                pass
        conn.execute("CREATE INDEX IF NOT EXISTS idx_scene_grab_release ON scene_grab_log(release_title COLLATE NOCASE)")
        conn.execute("CREATE INDEX IF NOT EXISTS idx_scene_grab_guid ON scene_grab_log(guid)")
        conn.execute("CREATE INDEX IF NOT EXISTS idx_scene_grab_dlurl ON scene_grab_log(download_url)")
        conn.execute("CREATE INDEX IF NOT EXISTS idx_scene_grab_uid ON scene_grab_log(ts_uid)")
        conn.execute("CREATE INDEX IF NOT EXISTS idx_scene_grab_clientjob ON scene_grab_log(client_kind, client_job_id)")
        conn.execute("CREATE INDEX IF NOT EXISTS idx_scene_grab_final ON scene_grab_log(final_name COLLATE NOCASE)")
        conn.commit()

        conn.execute("""
            CREATE TABLE IF NOT EXISTS processed_movies (
                id            INTEGER PRIMARY KEY AUTOINCREMENT,
                filename      TEXT NOT NULL,
                tmdb_id       TEXT,
                tpdb_id       TEXT,
                match_source  TEXT,
                title         TEXT,
                year          TEXT,
                overview      TEXT,
                poster_url    TEXT,
                destination   TEXT,
                status        TEXT NOT NULL DEFAULT 'pending',
                error         TEXT,
                processed_at  TEXT
            )
        """)
        conn.execute("CREATE INDEX IF NOT EXISTS idx_movie_filename ON processed_movies(filename)")
        try:
            conn.execute(
                "ALTER TABLE processed_movies ADD COLUMN tpdb_id TEXT"
            )
        except sqlite3.OperationalError:
            pass
        try:
            conn.execute(
                "ALTER TABLE processed_movies ADD COLUMN match_source TEXT"
            )
        except sqlite3.OperationalError:
            pass
        try:
            conn.execute(
                "ALTER TABLE processed_movies ADD COLUMN javstash_id TEXT"
            )
        except sqlite3.OperationalError:
            pass

        conn.execute("""
            CREATE TABLE IF NOT EXISTS settings (
                key   TEXT PRIMARY KEY,
                value TEXT NOT NULL
            )
        """)

        conn.execute("""
            CREATE TABLE IF NOT EXISTS directories (
                id    INTEGER PRIMARY KEY AUTOINCREMENT,
                type  TEXT NOT NULL,
                path  TEXT NOT NULL,
                label TEXT NOT NULL,
                rank  INTEGER NOT NULL DEFAULT 0,
                gender_filters TEXT,
                bucket_by_letter INTEGER NOT NULL DEFAULT 0
            )
        """)
        try:
            conn.execute("ALTER TABLE directories ADD COLUMN gender_filters TEXT")
        except sqlite3.OperationalError:
            pass
        try:
            conn.execute("ALTER TABLE directories ADD COLUMN bucket_by_letter INTEGER NOT NULL DEFAULT 0")
        except sqlite3.OperationalError:
            pass
        # Legacy settings UI offered type "Series" for this table, but only
        # ``performer`` rows are used for filing and favourites indexing — so
        # mis-tagged roots vanished from Settings and were skipped by scans.
        conn.execute(
            "UPDATE directories SET type = 'performer' "
            "WHERE lower(trim(coalesce(type, ''))) <> 'performer'"
        )

        conn.execute("""
            CREATE TABLE IF NOT EXISTS download_import_done (
                id           TEXT PRIMARY KEY,
                imported_at  TEXT NOT NULL
            )
        """)

        conn.execute("""
            CREATE TABLE IF NOT EXISTS favourite_entities (
                id               INTEGER PRIMARY KEY AUTOINCREMENT,
                kind             TEXT NOT NULL,
                folder_name      TEXT NOT NULL,
                path             TEXT NOT NULL UNIQUE,
                root_label       TEXT,
                is_favourite     INTEGER NOT NULL DEFAULT 0,
                is_monitored     INTEGER NOT NULL DEFAULT 1,
                image_url        TEXT,
                aliases_json     TEXT,
                match_tpdb_id    TEXT,
                match_tpdb_name  TEXT,
                match_stashdb_id TEXT,
                match_stashdb_name TEXT,
                match_fansdb_id  TEXT,
                match_fansdb_name TEXT,
                sort_birth_date    TEXT,
                gender_filters_json TEXT,
                matches_locked   INTEGER NOT NULL DEFAULT 0,
                scanned_at       TEXT,
                updated_at       TEXT
            )
        """)
        conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_favourite_kind ON favourite_entities(kind)"
        )
        conn.execute("""CREATE TABLE IF NOT EXISTS presort_folder_links (
            path TEXT PRIMARY KEY, entity_id INTEGER NOT NULL,
            kind TEXT NOT NULL CHECK(kind IN ('performer','studio'))
        )""")
        conn.execute("""CREATE TABLE IF NOT EXISTS performer_bio_fields (
            row_id INTEGER NOT NULL REFERENCES favourite_entities(id) ON DELETE CASCADE,
            field TEXT NOT NULL, value TEXT NOT NULL DEFAULT '',
            edited INTEGER NOT NULL DEFAULT 0,
            PRIMARY KEY (row_id, field)
        )""")
        try:
            conn.execute(
                "ALTER TABLE favourite_entities ADD COLUMN sort_birth_date TEXT"
            )
        except sqlite3.OperationalError:
            pass
        try:
            conn.execute(
                "ALTER TABLE favourite_entities ADD COLUMN gender_filters_json TEXT"
            )
        except sqlite3.OperationalError:
            pass
        try:
            conn.execute(
                "ALTER TABLE favourite_entities ADD COLUMN matches_locked INTEGER NOT NULL DEFAULT 0"
            )
        except sqlite3.OperationalError:
            pass
        try:
            conn.execute(
                "ALTER TABLE favourite_entities ADD COLUMN path_missing INTEGER NOT NULL DEFAULT 0"
            )
        except sqlite3.OperationalError:
            pass
        try:
            conn.execute(
                "ALTER TABLE favourite_entities ADD COLUMN match_tmdb_id TEXT"
            )
        except sqlite3.OperationalError:
            pass
        try:
            conn.execute(
                "ALTER TABLE favourite_entities ADD COLUMN match_tmdb_name TEXT"
            )
        except sqlite3.OperationalError:
            pass
        for _col in (
            "custom_url",
            "library_name",
            "match_iafd_url",
            "match_freeones_url",
            "match_coomer_url",
            "match_javdatabase_url",
        ):
            try:
                conn.execute(f"ALTER TABLE favourite_entities ADD COLUMN {_col} TEXT")
            except sqlite3.OperationalError:
                pass
        try:
            conn.execute(
                "ALTER TABLE favourite_entities ADD COLUMN is_group INTEGER NOT NULL DEFAULT 0"
            )
        except sqlite3.OperationalError:
            pass
        try:
            conn.execute(
                "ALTER TABLE favourite_entities ADD COLUMN group_ids_json TEXT"
            )
        except sqlite3.OperationalError:
            pass
        try:
            conn.execute("ALTER TABLE favourite_entities ADD COLUMN is_monitored INTEGER NOT NULL DEFAULT 1")
        except sqlite3.OperationalError:
            pass
        # Manual per-performer weight override for the scene-filing router.
        # NULL = fall back to the default (2 if is_favourite, 1 otherwise).
        # Set values are clamped to 1..10 by the application layer.
        try:
            conn.execute(
                "ALTER TABLE favourite_entities ADD COLUMN weight INTEGER"
            )
        except sqlite3.OperationalError:
            pass
        # Capture the date a row was first added to the library. Unlike
        # scanned_at / updated_at — which are clobbered on every scan via
        # the ON CONFLICT(path) DO UPDATE upsert — added_at is set on
        # INSERT only and never touched again. The spotlight library
        # top-up uses this to surface "most recently added" performers
        # when the StashDB/FansDB fetch underfills.
        try:
            conn.execute(
                "ALTER TABLE favourite_entities ADD COLUMN added_at TEXT"
            )
            # Backfill existing rows with their best-known date — scanned_at
            # is the closest signal we have for legacy entries (it was set
            # on insert, even though it gets overwritten thereafter), and
            # falls back to NOW for rows that never had one.
            conn.execute(
                "UPDATE favourite_entities SET added_at = COALESCE(scanned_at, datetime('now')) "
                "WHERE added_at IS NULL"
            )
        except sqlite3.OperationalError:
            pass
        try:
            conn.execute(
                "ALTER TABLE favourite_entities ADD COLUMN match_javstash_id TEXT"
            )
        except sqlite3.OperationalError:
            pass
        try:
            conn.execute(
                "ALTER TABLE favourite_entities ADD COLUMN match_javstash_name TEXT"
            )
        except sqlite3.OperationalError:
            pass

        conn.execute("CREATE TABLE IF NOT EXISTS download_cleanup_pending (name TEXT PRIMARY KEY, created_at TEXT NOT NULL)")

        conn.execute("""
            CREATE TABLE IF NOT EXISTS library_files (
                id                  INTEGER PRIMARY KEY AUTOINCREMENT,
                filename_stem       TEXT NOT NULL,
                current_filename    TEXT NOT NULL,
                destination         TEXT NOT NULL UNIQUE,
                library_root        TEXT NOT NULL DEFAULT '',
                source_record_id    INTEGER,
                phash_1             TEXT,
                phash_2             TEXT,
                phash_3             TEXT,
                phash_3_scanned_at  TEXT,
                is_removed          INTEGER NOT NULL DEFAULT 0,
                removed_at          TEXT,
                created_at          TEXT,
                updated_at          TEXT,
                media_codec         TEXT,
                media_width         INTEGER,
                media_height        INTEGER,
                file_created_iso    TEXT,
                media_mtime         REAL,
                FOREIGN KEY (source_record_id) REFERENCES processed_files(id) ON DELETE SET NULL
            )
        """)
        conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_library_files_stem_root "
            "ON library_files(filename_stem, library_root)"
        )
        conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_library_files_removed "
            "ON library_files(is_removed)"
        )
        conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_library_files_lr_dest "
            "ON library_files(library_root, destination)"
        )
        for _alter in (
            "ALTER TABLE library_files ADD COLUMN media_error TEXT",
            "ALTER TABLE library_files ADD COLUMN media_codec TEXT",
            "ALTER TABLE library_files ADD COLUMN media_width INTEGER",
            "ALTER TABLE library_files ADD COLUMN media_height INTEGER",
            "ALTER TABLE library_files ADD COLUMN file_created_iso TEXT",
            "ALTER TABLE library_files ADD COLUMN media_mtime REAL",
            "ALTER TABLE library_files ADD COLUMN phash_2_size INTEGER",
            "ALTER TABLE library_files ADD COLUMN phash_2_mtime_ns INTEGER",
        ):
            try:
                conn.execute(_alter)
            except sqlite3.OperationalError:
                pass
        try:
            conn.execute(
                "ALTER TABLE library_files ADD COLUMN duplicate_review_pending INTEGER NOT NULL DEFAULT 0"
            )
        except sqlite3.OperationalError:
            pass
        conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_lf_dup_pending ON library_files(duplicate_review_pending)"
        )
        try:
            conn.execute(
                "ALTER TABLE library_files ADD COLUMN duplicate_ignored INTEGER NOT NULL DEFAULT 0"
            )
        except sqlite3.OperationalError:
            pass
        conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_lf_dup_ignored ON library_files(duplicate_ignored)"
        )

        from app.core.filmography_records import create_schema as _filmography_schema
        _filmography_schema(conn)

        # Scene-side fingerprint cache. Populated when stash-box scene
        # responses include fingerprints (or via on-demand backfill via
        # findScene(id)). Joined against library_files.phash_1/2/3 to
        # answer "is this stash-box scene in my library?" without
        # re-running phash matching.
        conn.execute("""
            CREATE TABLE IF NOT EXISTS scene_fingerprints (
                source       TEXT NOT NULL,    -- 'stashdb' / 'fansdb' / 'tpdb'
                scene_id     TEXT NOT NULL,
                phash        TEXT NOT NULL,    -- normalised lowercase hex
                algorithm    TEXT,             -- 'PHASH' / 'OSHASH' / 'MD5'
                duration     INTEGER,
                fetched_at   TEXT NOT NULL,
                PRIMARY KEY (source, scene_id, phash)
            )
        """)
        conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_scene_fp_phash "
            "ON scene_fingerprints(phash)"
        )
        conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_scene_fp_scene "
            "ON scene_fingerprints(source, scene_id)"
        )

        conn.execute("""
            CREATE TABLE IF NOT EXISTS activity_log (
                id         INTEGER PRIMARY KEY AUTOINCREMENT,
                created_at TEXT NOT NULL,
                line       TEXT NOT NULL
            )
        """)
        conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_activity_log_created ON activity_log(created_at)"
        )
        conn.execute("""
            CREATE TABLE IF NOT EXISTS app_notifications (
                id         INTEGER PRIMARY KEY AUTOINCREMENT,
                created_at TEXT NOT NULL,
                kind       TEXT NOT NULL DEFAULT 'info',
                message    TEXT NOT NULL,
                expires_at TEXT NOT NULL
            )
        """)
        conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_app_notifications_expires ON app_notifications(expires_at)"
        )

        # Persistent manual-action queue. Each row is one user-initiated
        # filing job (bulk-sort, IAFD bulk, vice, single manual) so the
        # sidebar Sort card + the worker itself survive a restart. Rows
        # are inserted with status='pending' by the enqueue helper,
        # flipped to 'running' when the worker picks them up, and either
        # deleted on success or flipped to 'failed' with an error blob
        # on exception. Interrupted jobs (status='running' at startup)
        # get rehydrated back to 'pending'.
        conn.execute("""
            CREATE TABLE IF NOT EXISTS manual_queue_jobs (
                id            INTEGER PRIMARY KEY AUTOINCREMENT,
                job_type      TEXT NOT NULL,
                label         TEXT NOT NULL,
                display_name  TEXT NOT NULL DEFAULT '',
                payload_json  TEXT NOT NULL,
                status        TEXT NOT NULL DEFAULT 'pending',
                error         TEXT,
                created_at    TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
                started_at    TEXT,
                completed_at  TEXT
            )
        """)
        conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_manual_queue_status "
            "ON manual_queue_jobs(status, id)"
        )

        conn.execute("""
            CREATE TABLE IF NOT EXISTS spotlight_excluded (
                performer_id TEXT PRIMARY KEY,
                name         TEXT NOT NULL DEFAULT '',
                excluded_at  TEXT NOT NULL
            )
        """)
        conn.execute("""
            CREATE TABLE IF NOT EXISTS spotlight_top_cache (
                performer_id TEXT PRIMARY KEY,
                name         TEXT NOT NULL DEFAULT '',
                data         TEXT NOT NULL,
                cached_at    TEXT NOT NULL
            )
        """)

        # Persistent raw-performer cache keyed by (source, performer_id).
        # Scraper writes here as it walks recent scenes; rows that aren't
        # re-encountered within `spotlight_ttl_days` get evicted. Composite
        # PK lets the same person live in StashDB+FansDB+TPDB rows without
        # collision — dedup-by-name is a render-time concern.
        conn.execute("""
            CREATE TABLE IF NOT EXISTS spotlight_performers (
                source           TEXT    NOT NULL,
                performer_id     TEXT    NOT NULL,
                name             TEXT    NOT NULL DEFAULT '',
                payload_json     TEXT    NOT NULL,
                first_seen       INTEGER NOT NULL,
                last_seen        INTEGER NOT NULL,
                latest_scene_at  INTEGER,
                times_seen       INTEGER NOT NULL DEFAULT 1,
                PRIMARY KEY (source, performer_id)
            )
        """)
        conn.execute("CREATE INDEX IF NOT EXISTS idx_spotlight_perf_last_seen ON spotlight_performers(last_seen)")
        conn.execute("CREATE INDEX IF NOT EXISTS idx_spotlight_perf_latest_scene ON spotlight_performers(latest_scene_at)")
        conn.execute("CREATE INDEX IF NOT EXISTS idx_spotlight_perf_name ON spotlight_performers(name)")

        # Spotlight v2 migration: collapse any saved `require` mode to
        # `prefer`, EXCEPT `spotlight_gender_mode` which is kept as a real
        # hard gate (so straight users don't get gay results regardless
        # of weighting). Idempotent on re-boot.
        try:
            conn.execute("""
                UPDATE settings
                   SET value = 'prefer'
                 WHERE key LIKE 'spotlight_%_mode'
                   AND key != 'spotlight_gender_mode'
                   AND lower(value) = 'require'
            """)
        except sqlite3.OperationalError:
            pass

        # Studio logos: deterministic studio name → on-disk PNG mapping. Rows
        # are populated by (a) the one-shot seed from the static archive,
        # (b) library / NFO scanning that adds new studio names found in
        # scene metadata, and (c) the background fetcher that downloads
        # missing logos from StashDB / TPDB / FansDB. The endpoint serves
        # files from `{DB parent}/metadata/studio_logos/{logo_path}`.
        conn.execute("""
            CREATE TABLE IF NOT EXISTS studio_logos (
                id                INTEGER PRIMARY KEY AUTOINCREMENT,
                slug              TEXT    NOT NULL UNIQUE,
                name              TEXT    NOT NULL DEFAULT '',
                logo_path         TEXT,
                source            TEXT    NOT NULL DEFAULT 'unknown',
                aliases_json      TEXT,
                last_fetched_at   TEXT,
                last_attempted_at TEXT,
                created_at        TEXT    NOT NULL DEFAULT CURRENT_TIMESTAMP
            )
        """)
        conn.execute("CREATE INDEX IF NOT EXISTS idx_studio_logos_path_null ON studio_logos(logo_path) WHERE logo_path IS NULL")
        try:
            conn.execute(
                "ALTER TABLE studio_logos ADD COLUMN fetch_attempts INTEGER NOT NULL DEFAULT 0"
            )
        except sqlite3.OperationalError:
            pass
        try:
            conn.execute(
                "ALTER TABLE studio_logos ADD COLUMN last_error TEXT"
            )
        except sqlite3.OperationalError:
            pass

        # Phash submissions log: one row per (source, scene_id, phash)
        # we've pushed via submitFingerprint. Used by /health to badge
        # the per-scene DB icons so a user can see, per file, which
        # source DBs have received our fingerprint.
        conn.execute("""
            CREATE TABLE IF NOT EXISTS phash_submissions (
                id           INTEGER PRIMARY KEY AUTOINCREMENT,
                source       TEXT    NOT NULL,
                scene_id     TEXT    NOT NULL,
                phash        TEXT    NOT NULL,
                filename     TEXT,
                submitted_at TEXT    NOT NULL DEFAULT CURRENT_TIMESTAMP,
                UNIQUE(source, scene_id, phash)
            )
        """)
        conn.execute("CREATE INDEX IF NOT EXISTS idx_phash_sub_phash ON phash_submissions(phash)")
        conn.execute("CREATE INDEX IF NOT EXISTS idx_phash_sub_source_scene ON phash_submissions(source, scene_id)")

        # Wanted items: user-starred scenes/movies they want acquired.
        # Surfaces in /downloads under a "Wanted" tab; auto-cleared when
        # the matching phash lands in the library.
        conn.execute("""
            CREATE TABLE IF NOT EXISTS wanted_items (
                id             INTEGER PRIMARY KEY AUTOINCREMENT,
                kind           TEXT    NOT NULL,
                source         TEXT    NOT NULL,
                external_id    TEXT    NOT NULL,
                title          TEXT    NOT NULL DEFAULT '',
                studio         TEXT    NOT NULL DEFAULT '',
                release_date   TEXT    NOT NULL DEFAULT '',
                performers     TEXT    NOT NULL DEFAULT '',
                thumb_url      TEXT    NOT NULL DEFAULT '',
                description    TEXT    NOT NULL DEFAULT '',
                phash          TEXT,
                added_at       TEXT    NOT NULL DEFAULT CURRENT_TIMESTAMP,
                acquired_at    TEXT,
                UNIQUE(kind, source, external_id)
            )
        """)
        conn.execute("CREATE INDEX IF NOT EXISTS idx_wanted_active ON wanted_items(acquired_at)")
        conn.execute("CREATE INDEX IF NOT EXISTS idx_wanted_phash ON wanted_items(phash) WHERE phash IS NOT NULL")
        # Additive columns added after initial schema ship. Wrapped in
        # try/except so second-boot migrations don't raise on existing DBs.
        for _col, _sql in [
            ("tags_json",      "ALTER TABLE wanted_items ADD COLUMN tags_json    TEXT NOT NULL DEFAULT '[]'"),
            ("duration",       "ALTER TABLE wanted_items ADD COLUMN duration     INTEGER NOT NULL DEFAULT 0"),
            ("source_url",     "ALTER TABLE wanted_items ADD COLUMN source_url   TEXT NOT NULL DEFAULT ''"),
            ("stashdb_id",     "ALTER TABLE wanted_items ADD COLUMN stashdb_id   TEXT NOT NULL DEFAULT ''"),
            ("stashdb_url",    "ALTER TABLE wanted_items ADD COLUMN stashdb_url  TEXT NOT NULL DEFAULT ''"),
            ("fansdb_id",      "ALTER TABLE wanted_items ADD COLUMN fansdb_id    TEXT NOT NULL DEFAULT ''"),
            ("fansdb_url",     "ALTER TABLE wanted_items ADD COLUMN fansdb_url   TEXT NOT NULL DEFAULT ''"),
            ("enriched_at",    "ALTER TABLE wanted_items ADD COLUMN enriched_at  TEXT"),
            # Cached `[{"name", "headshot_url"}]` per performer, captured
            # from the source DB's scene/movie payload at enrich time.
            # Lets the wanted tile render headshots for every performer
            # — including ones not in the local library.
            ("performers_json", "ALTER TABLE wanted_items ADD COLUMN performers_json TEXT NOT NULL DEFAULT '[]'"),
        ]:
            try:
                conn.execute(_sql)
            except sqlite3.OperationalError:
                pass

        # Name-search suggestions for files that didn't match on phash.
        # Populated by a background pass that runs the cleaned filename
        # through the same StashDB → TPDB → FansDB search the queue
        # search panel uses, then keeps the top-scoring candidates so the
        # user can accept or reject without re-querying.
        # Composite primary key keeps each (file, source, scene) unique
        # — re-running the search just refreshes scores in place.
        conn.execute("""
            CREATE TABLE IF NOT EXISTS queue_suggestions (
                filename     TEXT NOT NULL,
                source_db    TEXT NOT NULL,
                source_id    TEXT NOT NULL,
                score        REAL NOT NULL DEFAULT 0,
                title        TEXT NOT NULL DEFAULT '',
                studio       TEXT NOT NULL DEFAULT '',
                date         TEXT NOT NULL DEFAULT '',
                performers   TEXT NOT NULL DEFAULT '',
                thumb_url    TEXT NOT NULL DEFAULT '',
                payload_json TEXT NOT NULL DEFAULT '{}',
                searched_at  TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
                PRIMARY KEY (filename, source_db, source_id)
            )
        """)
        conn.execute("CREATE INDEX IF NOT EXISTS idx_qsugg_filename ON queue_suggestions(filename)")
        conn.execute("CREATE TABLE IF NOT EXISTS queue_suggestion_attempts (filename TEXT PRIMARY KEY, attempted_at REAL NOT NULL)")
        if 'rules_version' not in {row[1] for row in conn.execute('PRAGMA table_info(queue_suggestion_attempts)')}:
            conn.execute('ALTER TABLE queue_suggestion_attempts ADD COLUMN rules_version INTEGER NOT NULL DEFAULT 0')
        attempt_columns = {row[1] for row in conn.execute('PRAGMA table_info(queue_suggestion_attempts)')}
        for column, definition in (('failure_count', 'INTEGER NOT NULL DEFAULT 0'),
                                   ('next_retry', 'REAL'), ('outcome', "TEXT NOT NULL DEFAULT 'complete'")):
            if column not in attempt_columns:
                conn.execute(f'ALTER TABLE queue_suggestion_attempts ADD COLUMN {column} {definition}')
        # Per (file, source_id) rejection log — once the user dismisses a
        # candidate, we never resurface it for that file (even on a fresh
        # name-search pass). A different scene from the same source can
        # still surface, which is the user's chosen rejection scope.
        conn.execute("""
            CREATE TABLE IF NOT EXISTS queue_suggestion_rejects (
                filename     TEXT NOT NULL,
                source_db    TEXT NOT NULL,
                source_id    TEXT NOT NULL,
                rejected_at  TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
                PRIMARY KEY (filename, source_db, source_id)
            )
        """)

        # IAFD enrichment tables — persist scraped performer + film data
        # so the bulk matcher, library cards and background trickle worker
        # can all read from one durable source instead of each re-fetching
        # via cloudscraper. Keyed by the canonical IAFD URLs (/person.rme/id=…
        # and /title.rme/id=…) because those are the only stable identifiers
        # IAFD exposes. Scrape timestamps drive the background refresh
        # policy (oldest-first re-scrape, plus queue-jumpers).
        conn.execute("""
            CREATE TABLE IF NOT EXISTS iafd_performers (
                url           TEXT PRIMARY KEY,
                name          TEXT NOT NULL,
                last_scraped  TEXT,
                film_count    INTEGER NOT NULL DEFAULT 0,
                first_year    TEXT,
                last_year     TEXT
            )
        """)
        conn.execute("CREATE INDEX IF NOT EXISTS idx_iafd_perf_name ON iafd_performers(name COLLATE NOCASE)")
        conn.execute("CREATE INDEX IF NOT EXISTS idx_iafd_perf_scraped ON iafd_performers(last_scraped)")

        conn.execute("""
            CREATE TABLE IF NOT EXISTS iafd_films (
                url           TEXT PRIMARY KEY,
                title         TEXT NOT NULL,
                year          TEXT,
                studio        TEXT,
                last_scraped  TEXT
            )
        """)
        conn.execute("CREATE INDEX IF NOT EXISTS idx_iafd_film_title ON iafd_films(title COLLATE NOCASE)")
        conn.execute("CREATE INDEX IF NOT EXISTS idx_iafd_film_year ON iafd_films(year)")

        conn.execute("""
            CREATE TABLE IF NOT EXISTS iafd_performer_films (
                performer_url TEXT NOT NULL,
                film_url      TEXT NOT NULL,
                PRIMARY KEY (performer_url, film_url)
            )
        """)
        conn.execute("CREATE INDEX IF NOT EXISTS idx_iafd_pf_film ON iafd_performer_films(film_url)")

        # Per-scene cast is stored as a JSON array rather than an
        # exploded cast-per-row table because every read is all-scenes-
        # for-one-film (the bulk matcher and the confirm modal), and
        # JSON is a fine fit for that access pattern without needing
        # joins. If we ever want "which films featured these two
        # performers together" we can normalise later.
        conn.execute("""
            CREATE TABLE IF NOT EXISTS iafd_film_scenes (
                film_url     TEXT NOT NULL,
                scene_number INTEGER NOT NULL,
                label        TEXT NOT NULL DEFAULT '',
                cast_json    TEXT NOT NULL DEFAULT '[]',
                PRIMARY KEY (film_url, scene_number)
            )
        """)

        # Durable merged /scenes + Latest Movies grids: successive API pulls
        # append into a capped pool (dedupe + sort) so the payload survives
        # process restarts. Cleared when content-filter fingerprint changes
        # or when the user hits refresh (see main.py).
        conn.execute("""
            CREATE TABLE IF NOT EXISTS feed_display_pools (
                kind         TEXT NOT NULL,
                pool_key     TEXT NOT NULL,
                filter_key   TEXT NOT NULL,
                payload_json TEXT NOT NULL,
                updated_at   REAL NOT NULL,
                PRIMARY KEY (kind, pool_key)
            )
        """)

        # Generic JSON snapshots (RSS caches, tag pool, TPDB detail caches).
        conn.execute("""
            CREATE TABLE IF NOT EXISTS app_json_cache (
                cache_key    TEXT PRIMARY KEY,
                payload_json TEXT NOT NULL,
                updated_at   REAL NOT NULL
            )
        """)

        _one_time_migrate_processed_filename_to_stem(conn)
        conn.execute("DELETE FROM settings WHERE key = 'library_show_jav'")
        conn.commit()

    # Seed defaults if empty
    with get_conn() as conn:
        for key, value in DEFAULTS.items():
            conn.execute(
                "INSERT OR IGNORE INTO settings (key, value) VALUES (?, ?)",
                (key, value)
            )
        row = conn.execute("SELECT COUNT(*) as c FROM directories").fetchone()
        if row["c"] == 0:
            for d in DEFAULT_PERFORMER_DIRS:
                conn.execute(
                    "INSERT INTO directories (type, path, label, rank, gender_filters) VALUES ('performer', ?, ?, ?, ?)",
                    (d["path"], d["label"], d["rank"], "[]"),
                )
        # Purge legacy stash-box submission settings + log if a prior version
        # of Top-Shelf created them. The whole submission feature was removed
        # after StashDB editors clarified that our pHash isn't verified
        # byte-identical to Stash's Go implementation and that stash-boxes
        # don't permit automated submissions in any case. Guarded by a marker
        # so we only run the drop once. See conversation with StashDB editors
        # on 2026-08-25.
        marker = conn.execute(
            "SELECT value FROM settings WHERE key = 'stashbox_submit_purged_v1'"
        ).fetchone()
        if not marker:
            legacy_setting_keys = (
                "submit_phash_enabled",
                "submit_phash_stashdb",
                "submit_phash_fansdb",
                "submit_phash_javstash",
                "submit_scene_stashdb",
                "submit_scene_fansdb",
                "submit_scene_javstash",
                "manual_submit_stashdb_default",
                "stashdb_submit_rate_per_hour",
                "stashdb_submit_pending_cap",
                "fansdb_submit_rate_per_hour",
                "fansdb_submit_pending_cap",
                "javstash_submit_rate_per_hour",
                "javstash_submit_pending_cap",
                "stashdb_paywalled_hosts",
                "stashdb_retailer_hosts",
                "stashdb_banned_studios",
                "phash_submit_forced_off_v1",
            )
            for k in legacy_setting_keys:
                conn.execute("DELETE FROM settings WHERE key = ?", (k,))
            conn.execute("DROP TABLE IF EXISTS stashdb_submission_log")
            conn.execute(
                "INSERT OR REPLACE INTO settings (key, value) VALUES (?, ?)",
                ("stashbox_submit_purged_v1", "true"),
            )
        # (The Stash-compatible pHash wipe migrations v1 and v2 were
        # removed after they'd both fired on the live install — the
        # ``stash_compat_phash_wiped_v{1,2}`` markers remain in the
        # settings table on migrated DBs and act as tombstones so no
        # replacement migration accidentally reuses those slugs. The
        # boot rebuild thread stays put in main.py as a safety net for
        # any DB where ``stash_compat_phash_rehash_pending`` is still
        # 'true' — a rebuild that hadn't completed by the time this
        # code shipped will still resume on next start.)
        from app.core.file_history import install as install_file_history
        install_file_history(conn)
        from app.core.queue_records import install as install_queue_records
        install_queue_records(conn)
        from app.core.video_matching.journal import install as install_video_matching
        install_video_matching(conn)
        from app.core.queue_changes import install as install_queue_changes
        install_queue_changes(conn)
        from app.core.recovery import install as install_recovery
        install_recovery(conn)
        from app.core.jobs import install as install_jobs
        install_jobs(conn)
        from app.core.queue_snapshot import install as install_queue_snapshot
        install_queue_snapshot(conn)
        conn.commit()


# --- Settings ---

_settings_cache: dict | None = None
_settings_cache_ts: float = 0.0
_SETTINGS_CACHE_TTL = 5.0  # seconds


def get_settings() -> dict:
    global _settings_cache, _settings_cache_ts
    now = time.time()
    if _settings_cache is not None and (now - _settings_cache_ts) < _SETTINGS_CACHE_TTL:
        return _settings_cache
    with get_conn() as conn:
        rows = conn.execute("SELECT key, value FROM settings").fetchall()
        _settings_cache = {r["key"]: r["value"] for r in rows}
        _settings_cache_ts = now
        return _settings_cache


def save_settings(data: dict) -> None:
    global _settings_cache, _settings_cache_ts
    with get_conn() as conn:
        for key, value in data.items():
            conn.execute(
                "INSERT OR REPLACE INTO settings (key, value) VALUES (?, ?)",
                (key, str(value))
            )
        conn.commit()
    _settings_cache = None
    _settings_cache_ts = 0.0


# --- /scenes & Latest Movies durable display pools (feed_display_pools) ---


def feed_display_pool_get(kind: str, pool_key: str) -> dict | None:
    """Return ``{"items": [...], "filter_key": str}`` or ``None`` if missing."""
    k = (kind or "").strip()
    pk = (pool_key or "").strip()
    if not k or not pk:
        return None
    with get_conn() as conn:
        row = conn.execute(
            "SELECT filter_key, payload_json FROM feed_display_pools WHERE kind = ? AND pool_key = ?",
            (k, pk),
        ).fetchone()
    if not row:
        return None
    try:
        items = json.loads(row["payload_json"] or "[]")
    except Exception:
        items = []
    if not isinstance(items, list):
        items = []
    return {"items": items, "filter_key": str(row["filter_key"] or "")}


def feed_display_pool_upsert(kind: str, pool_key: str, filter_key: str, items: list) -> None:
    """Replace the stored JSON payload for one pool slot."""
    k = (kind or "").strip()
    pk = (pool_key or "").strip()
    if not k or not pk:
        return
    now = time.time()
    blob = json.dumps(items or [], separators=(",", ":"))
    with get_conn() as conn:
        conn.execute(
            """INSERT INTO feed_display_pools (kind, pool_key, filter_key, payload_json, updated_at)
                   VALUES (?, ?, ?, ?, ?)
                   ON CONFLICT(kind, pool_key) DO UPDATE SET
                       filter_key   = excluded.filter_key,
                       payload_json = excluded.payload_json,
                       updated_at   = excluded.updated_at""",
            (k, pk, str(filter_key), blob, now),
        )
        conn.commit()


def feed_display_pools_clear_kind(kind: str) -> None:
    """Wipe every pool row for ``kind`` (``scenes`` or ``movies``)."""
    k = (kind or "").strip()
    if not k:
        return
    with get_conn() as conn:
        conn.execute("DELETE FROM feed_display_pools WHERE kind = ?", (k,))
        conn.commit()


# --- Generic JSON blob cache (RSS, tag pool, TPDB lookups) ---


def app_json_cache_get(cache_key: str):
    """Return parsed JSON payload or ``None``."""
    ck = (cache_key or "").strip()
    if not ck:
        return None
    with get_conn() as conn:
        row = conn.execute(
            "SELECT payload_json FROM app_json_cache WHERE cache_key = ?",
            (ck,),
        ).fetchone()
    if not row:
        return None
    try:
        return json.loads(row["payload_json"] or "null")
    except Exception:
        return None


def app_json_cache_put(cache_key: str, value) -> None:
    ck = (cache_key or "").strip()
    if not ck:
        return
    now = time.time()
    blob = json.dumps(value, separators=(",", ":"))
    with get_conn() as conn:
        conn.execute(
            """INSERT INTO app_json_cache (cache_key, payload_json, updated_at)
                   VALUES (?, ?, ?)
                   ON CONFLICT(cache_key) DO UPDATE SET
                       payload_json = excluded.payload_json,
                       updated_at   = excluded.updated_at""",
            (ck, blob, now),
        )
        conn.commit()


def app_json_cache_delete(cache_key: str) -> None:
    ck = (cache_key or "").strip()
    if not ck:
        return
    with get_conn() as conn:
        conn.execute("DELETE FROM app_json_cache WHERE cache_key = ?", (ck,))
        conn.commit()


def app_json_cache_delete_prefix(prefix: str) -> int:
    """Delete every row whose ``cache_key`` starts with ``prefix``. Returns rows removed."""
    p = (prefix or "").strip()
    if not p:
        return 0
    with get_conn() as conn:
        cur = conn.execute("DELETE FROM app_json_cache WHERE cache_key LIKE ?", (p + "%",))
        conn.commit()
        return cur.rowcount or 0


def app_json_cache_delete_tpdb_stale(cutoff_ts: float) -> int:
    """Drop TPDB movie-detail / breakdown rows older than ``cutoff_ts`` (unix)."""
    with get_conn() as conn:
        cur = conn.execute(
            """DELETE FROM app_json_cache
                WHERE (cache_key LIKE 'tpdb_movie_detail:%' OR cache_key LIKE 'tpdb_breakdown:%')
                  AND updated_at < ?""",
            (cutoff_ts,),
        )
        conn.commit()
        return cur.rowcount or 0


def spotlight_get_excluded_ids() -> set[str]:
    with get_conn() as conn:
        rows = conn.execute("SELECT performer_id FROM spotlight_excluded").fetchall()
        return {r["performer_id"] for r in rows}


def spotlight_exclude(performer_id: str, name: str) -> None:
    with get_conn() as conn:
        conn.execute(
            "INSERT OR IGNORE INTO spotlight_excluded (performer_id, name, excluded_at) VALUES (?, ?, ?)",
            (performer_id, name, datetime.now(timezone.utc).isoformat()),
        )
        conn.commit()


def spotlight_excluded_clear() -> int:
    """Wipe every never-show-again entry. Returns rows deleted."""
    with get_conn() as conn:
        cur = conn.execute("DELETE FROM spotlight_excluded")
        conn.commit()
        return cur.rowcount or 0


def spotlight_load_top_cache(max_age_days: int = 30) -> list[dict]:
    """Return cached performers whose cached_at is within max_age_days."""
    import json as _json
    cutoff = (datetime.now(timezone.utc) - timedelta(days=max_age_days)).isoformat()
    with get_conn() as conn:
        rows = conn.execute(
            "SELECT data FROM spotlight_top_cache WHERE cached_at > ?",
            (cutoff,),
        ).fetchall()
    result = []
    for r in rows:
        try:
            result.append(_json.loads(r["data"]))
        except Exception:
            pass
    return result


def spotlight_save_top_cache(performers: list[dict]) -> None:
    """Persist the top 100 performers. Purges entries older than 30 days.
    Uses INSERT OR IGNORE so cached_at is never overwritten for existing entries,
    but updates name/data fields when a performer is already in the cache.
    """
    import json as _json
    now_iso = datetime.now(timezone.utc).isoformat()
    cutoff = (datetime.now(timezone.utc) - timedelta(days=30)).isoformat()
    with get_conn() as conn:
        conn.execute("DELETE FROM spotlight_top_cache WHERE cached_at <= ?", (cutoff,))
        for p in performers[:100]:
            pid = p.get("id") or ""
            if not pid:
                continue
            conn.execute(
                """INSERT INTO spotlight_top_cache (performer_id, name, data, cached_at)
                   VALUES (?, ?, ?, ?)
                   ON CONFLICT(performer_id) DO UPDATE SET name = excluded.name, data = excluded.data""",
                (pid, p.get("name") or "", _json.dumps(p), now_iso),
            )
        conn.commit()


def spotlight_clear_top_cache() -> None:
    """Wipe the spotlight disk cache. Called on settings save so a filter
    change can't re-pull stale performers via the underfill fallback in
    `_fetch_spotlight_performers`."""
    with get_conn() as conn:
        conn.execute("DELETE FROM spotlight_top_cache")
        conn.commit()


# ── Spotlight raw performer cache (v2) ────────────────────────────────
# The scraper walks recent scenes from each source and upserts every
# performer it sees. `last_seen` is bumped on every re-encounter,
# `times_seen` counts scrape ticks that surfaced the row, and
# `latest_scene_at` records the freshest release_date seen for that
# performer. TTL eviction (`spotlight_evict_stale`) drops rows that
# haven't been re-encountered within the configured window.

def spotlight_perf_upsert_many(rows: list[dict]) -> int:
    """Bulk upsert performer rows. Each row dict needs:
        source, performer_id, name, payload_json, latest_scene_at (int|None)

    On insert: first_seen = last_seen = now, times_seen = 1.
    On conflict: bumps last_seen, increments times_seen, refreshes
    payload_json/name, and pulls latest_scene_at forward when newer.
    Returns the number of rows written.
    """
    if not rows:
        return 0
    now = int(datetime.now(timezone.utc).timestamp())
    written = 0
    with get_conn() as conn:
        for r in rows:
            src = r.get("source") or ""
            pid = r.get("performer_id") or ""
            if not src or not pid:
                continue
            conn.execute(
                """INSERT INTO spotlight_performers
                       (source, performer_id, name, payload_json,
                        first_seen, last_seen, latest_scene_at, times_seen)
                   VALUES (?, ?, ?, ?, ?, ?, ?, 1)
                   ON CONFLICT(source, performer_id) DO UPDATE SET
                       name            = excluded.name,
                       payload_json    = excluded.payload_json,
                       last_seen       = excluded.last_seen,
                       latest_scene_at = MAX(
                           COALESCE(spotlight_performers.latest_scene_at, 0),
                           COALESCE(excluded.latest_scene_at, 0)
                       ),
                       times_seen      = spotlight_performers.times_seen + 1""",
                (
                    src, pid,
                    r.get("name") or "",
                    r.get("payload_json") or "{}",
                    now, now,
                    r.get("latest_scene_at"),
                ),
            )
            written += 1
        conn.commit()
    return written


def spotlight_evict_stale(ttl_days: int = 30) -> int:
    """Delete performer rows whose last_seen is older than ttl_days.
    Returns the number of rows evicted."""
    cutoff = int(datetime.now(timezone.utc).timestamp()) - (max(1, ttl_days) * 86400)
    with get_conn() as conn:
        cur = conn.execute(
            "DELETE FROM spotlight_performers WHERE last_seen < ?", (cutoff,),
        )
        conn.commit()
        return cur.rowcount or 0


def spotlight_perf_clear_source(source: str) -> int:
    """Wipe every cached row from a single source. Used by the harvest
    strategy migration so old listing-style rows don't linger after a
    switch to scene-driven harvesting. Returns rows deleted."""
    src = (source or "").strip()
    if not src:
        return 0
    with get_conn() as conn:
        cur = conn.execute(
            "DELETE FROM spotlight_performers WHERE source = ?", (src,),
        )
        conn.commit()
        return cur.rowcount or 0


def spotlight_perf_load_active(min_last_seen_days: int | None = None) -> list[dict]:
    """Return all cached performer rows, optionally filtered to those
    seen within the last N days. Each row is the parsed payload dict
    with `_source`, `_first_seen`, `_last_seen`, `_latest_scene_at`,
    `_times_seen` injected for the scorer."""
    import json as _json
    sql = """SELECT source, performer_id, name, payload_json,
                    first_seen, last_seen, latest_scene_at, times_seen
               FROM spotlight_performers"""
    args: tuple = ()
    if min_last_seen_days:
        cutoff = int(datetime.now(timezone.utc).timestamp()) - (min_last_seen_days * 86400)
        sql += " WHERE last_seen >= ?"
        args = (cutoff,)
    out: list[dict] = []
    with get_conn() as conn:
        for r in conn.execute(sql, args).fetchall():
            try:
                p = _json.loads(r["payload_json"])
            except Exception:
                continue
            p["_source"]          = r["source"]
            p["_first_seen"]      = r["first_seen"]
            p["_last_seen"]       = r["last_seen"]
            p["_latest_scene_at"] = r["latest_scene_at"]
            p["_times_seen"]      = r["times_seen"]
            out.append(p)
    return out


def spotlight_perf_count_by_source() -> dict[str, int]:
    """Return {source: row_count} so the scheduler can detect empty cache /
    newly-enabled sources."""
    with get_conn() as conn:
        rows = conn.execute(
            "SELECT source, COUNT(*) AS n FROM spotlight_performers GROUP BY source"
        ).fetchall()
    return {r["source"]: int(r["n"]) for r in rows}


def spotlight_perf_clear() -> None:
    """Wipe the raw cache. Called on a hard reset (e.g. settings explicitly
    request it). Routine settings changes only clear the scored top cache."""
    with get_conn() as conn:
        conn.execute("DELETE FROM spotlight_performers")
        conn.commit()


# ── Studio logos ─────────────────────────────────────────────────────
# Lookup-by-slug for the /api/studio-logo endpoint, plus mutators used by
# the seed migration, library-scan auto-discover, and background fetcher.
# All callers convert their input through `studio_logo_slug()` first.

def studio_logo_get_by_slug(slug: str) -> dict | None:
    """Exact slug lookup. Returns the row dict or None."""
    if not slug:
        return None
    with get_conn() as conn:
        r = conn.execute(
            "SELECT * FROM studio_logos WHERE slug = ?", (slug,)
        ).fetchone()
        return dict(r) if r else None


def studio_logo_get_by_id(row_id: int) -> dict | None:
    """Primary-key lookup. Used by the manager endpoints so per-row
    delete / refetch doesn't need to re-scan the whole table."""
    try:
        rid = int(row_id)
    except (TypeError, ValueError):
        return None
    with get_conn() as conn:
        r = conn.execute(
            "SELECT * FROM studio_logos WHERE id = ?", (rid,)
        ).fetchone()
        return dict(r) if r else None


def studio_logo_list_all() -> list[dict]:
    """Every row, ordered by name. Used by the substring fallback path."""
    with get_conn() as conn:
        rows = conn.execute(
            "SELECT * FROM studio_logos ORDER BY length(slug) DESC"
        ).fetchall()
        return [dict(r) for r in rows]


def studio_logo_list_with_files() -> list[dict]:
    """Rows that have a logo file on disk — the "Logo library" listing.

    Used by the manager panel under /health → Studios so the user can
    browse every logo currently cached in metadata/studio_logos/,
    refetch stale ones, or delete entries they don't want. Ordered by
    name (COLLATE NOCASE) so the UI shows a predictable alphabetical
    list regardless of scrape order.
    """
    with get_conn() as conn:
        rows = conn.execute(
            """SELECT id, slug, name, logo_path, source,
                      last_fetched_at, created_at
               FROM studio_logos
               WHERE logo_path IS NOT NULL
               ORDER BY LOWER(name), LOWER(slug)"""
        ).fetchall()
        return [dict(r) for r in rows]


STUDIO_LOGO_MAX_ATTEMPTS = 5


def studio_logo_list_pending(limit: int = 100, max_attempts: int = STUDIO_LOGO_MAX_ATTEMPTS) -> list[dict]:
    """Rows that don't have a logo file yet — fetcher targets these.

    Ordered by oldest last_attempted_at first (NULL counts as oldest) so
    a single pass can spread retries fairly across all unfetched studios.
    Rows whose ``fetch_attempts`` has hit ``max_attempts`` are parked in
    the dead-letter list (see ``studio_logo_list_unresolvable``) and
    excluded here so the fetcher stops wasting budget on them.
    """
    with get_conn() as conn:
        rows = conn.execute(
            """SELECT * FROM studio_logos
               WHERE logo_path IS NULL
                 AND COALESCE(fetch_attempts, 0) < ?
               ORDER BY COALESCE(last_attempted_at, '') ASC
               LIMIT ?""",
            (int(max_attempts), int(limit)),
        ).fetchall()
        return [dict(r) for r in rows]


def studio_logo_count_pending(max_attempts: int = STUDIO_LOGO_MAX_ATTEMPTS) -> int:
    """Count of rows still eligible for a fetcher pass."""
    with get_conn() as conn:
        r = conn.execute(
            """SELECT COUNT(*) AS n FROM studio_logos
               WHERE logo_path IS NULL
                 AND COALESCE(fetch_attempts, 0) < ?""",
            (int(max_attempts),),
        ).fetchone()
        return int(r["n"] or 0)


def studio_logo_list_unresolvable(min_attempts: int = STUDIO_LOGO_MAX_ATTEMPTS) -> list[dict]:
    """Dead-letter list: rows that have failed enough times to be parked.

    Used by the UI so the user can see exactly which studios StashDB
    couldn't resolve and either drop a PNG manually or delete the row.
    Ordered most-attempts-first, then by name so the list is stable.
    """
    with get_conn() as conn:
        rows = conn.execute(
            """SELECT id, slug, name, fetch_attempts, last_error,
                      last_attempted_at, source
               FROM studio_logos
               WHERE logo_path IS NULL
                 AND COALESCE(fetch_attempts, 0) >= ?
               ORDER BY fetch_attempts DESC, name COLLATE NOCASE ASC""",
            (int(min_attempts),),
        ).fetchall()
        return [dict(r) for r in rows]


def studio_logo_mark_attempt_failed(row_id: int, error: str | None) -> None:
    """Bump fetch_attempts on a pending row and record the last error.

    Called from the fetcher whenever a row fails to produce a usable
    logo. Distinct from ``studio_logo_set_path(row_id, None)`` which was
    the previous (counterless) failure signal.
    """
    now = datetime.now(timezone.utc).isoformat()
    err = (error or "")[:400]
    with get_conn() as conn:
        conn.execute(
            """UPDATE studio_logos
               SET fetch_attempts = COALESCE(fetch_attempts, 0) + 1,
                   last_error = ?,
                   last_attempted_at = ?
               WHERE id = ?""",
            (err, now, int(row_id)),
        )
        conn.commit()


def studio_logo_reset_attempts(row_ids: list[int] | None = None) -> int:
    """Reset fetch_attempts + last_error so rows re-enter the pending queue.

    With no ids, resets every unresolvable row. Returns rows updated.
    """
    with get_conn() as conn:
        if row_ids:
            placeholders = ",".join("?" for _ in row_ids)
            cur = conn.execute(
                f"""UPDATE studio_logos
                    SET fetch_attempts = 0, last_error = NULL
                    WHERE id IN ({placeholders})""",
                tuple(int(i) for i in row_ids),
            )
        else:
            cur = conn.execute(
                """UPDATE studio_logos
                   SET fetch_attempts = 0, last_error = NULL
                   WHERE logo_path IS NULL
                     AND COALESCE(fetch_attempts, 0) > 0"""
            )
        conn.commit()
        return cur.rowcount or 0


def studio_logo_delete(row_ids: list[int]) -> int:
    """Remove rows from the pending/unresolvable list entirely.

    Used when the user confirms a studio isn't worth keeping (e.g. a
    junk name that slipped in from an NFO typo). Returns rows deleted.
    """
    if not row_ids:
        return 0
    with get_conn() as conn:
        placeholders = ",".join("?" for _ in row_ids)
        cur = conn.execute(
            f"DELETE FROM studio_logos WHERE id IN ({placeholders})",
            tuple(int(i) for i in row_ids),
        )
        conn.commit()
        return cur.rowcount or 0


# --- Wanted items ---------------------------------------------------
# Scenes or movies the user has flagged as "wanted" from /scenes. Surface
# under a Wanted tab in /downloads; auto-acquired when a matching phash
# is scanned into the library.


def wanted_add(
    kind: str,
    source: str,
    external_id: str,
    title: str = "",
    studio: str = "",
    release_date: str = "",
    performers: str = "",
    thumb_url: str = "",
    description: str = "",
    phash: str | None = None,
    tags: list[str] | None = None,
    duration: int | None = None,
    source_url: str = "",
    performers_json: str | None = None,
) -> int:
    """Upsert a wanted item. Returns the row id. Resets ``acquired_at``
    so re-adding after auto-clear brings it back to the active list.

    `performers_json` (optional): JSON-encoded list of
    ``[{"name", "headshot_url"}]`` from the source DB's scene/movie
    payload, so the wanted-tile renderer can show every performer's
    face — not just the ones present in the local Favourites index."""
    import json as _json_local
    k = (kind or "").strip().lower() or "scene"
    s = (source or "").strip().lower()
    eid = (external_id or "").strip()
    if not eid:
        raise ValueError("external_id required")
    tags_json = _json_local.dumps([str(t) for t in (tags or []) if t])
    perf_json = (performers_json or "").strip() or "[]"
    dur = int(duration or 0)
    src_url = (source_url or "").strip()
    with get_conn() as conn:
        cur = conn.execute(
            """
            INSERT INTO wanted_items
              (kind, source, external_id, title, studio, release_date,
               performers, thumb_url, description, phash,
               tags_json, duration, source_url, performers_json,
               added_at, acquired_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, CURRENT_TIMESTAMP, NULL)
            ON CONFLICT(kind, source, external_id) DO UPDATE SET
              title           = excluded.title,
              studio          = excluded.studio,
              release_date    = excluded.release_date,
              performers      = excluded.performers,
              thumb_url       = excluded.thumb_url,
              description     = excluded.description,
              phash           = COALESCE(excluded.phash, wanted_items.phash),
              tags_json       = excluded.tags_json,
              duration        = excluded.duration,
              source_url      = excluded.source_url,
              performers_json = excluded.performers_json,
              acquired_at     = NULL
            RETURNING id
            """,
            (k, s, eid, title or "", studio or "", release_date or "",
             performers or "", thumb_url or "", description or "",
             phash or None, tags_json, dur, src_url, perf_json),
        )
        row = cur.fetchone()
        conn.commit()
        return int(row["id"]) if row else 0


def wanted_remove(row_id: int) -> bool:
    with get_conn() as conn:
        cur = conn.execute("DELETE FROM wanted_items WHERE id = ?", (int(row_id),))
        conn.commit()
        return (cur.rowcount or 0) > 0


def wanted_remove_by_external(kind: str, source: str, external_id: str) -> bool:
    with get_conn() as conn:
        cur = conn.execute(
            "DELETE FROM wanted_items WHERE kind = ? AND source = ? AND external_id = ?",
            ((kind or "").strip().lower(), (source or "").strip().lower(), (external_id or "").strip()),
        )
        conn.commit()
        return (cur.rowcount or 0) > 0


def wanted_list(active_only: bool = True) -> list[dict]:
    """Return wanted items as dicts, newest first."""
    sql = "SELECT * FROM wanted_items"
    if active_only:
        sql += " WHERE acquired_at IS NULL"
    sql += " ORDER BY added_at DESC, id DESC"
    with get_conn() as conn:
        return [dict(r) for r in conn.execute(sql).fetchall()]


def wanted_active_external_ids() -> list[dict]:
    """Lightweight ``{kind, source, external_id}`` tuples for active
    items — used to paint the eye-icon state on /scenes cards without
    shipping full thumb/description payloads."""
    with get_conn() as conn:
        return [
            {"kind": r["kind"], "source": r["source"], "external_id": r["external_id"]}
            for r in conn.execute(
                "SELECT kind, source, external_id FROM wanted_items WHERE acquired_at IS NULL"
            ).fetchall()
        ]


def wanted_mark_acquired(kind: str, source: str, external_id: str) -> int:
    with get_conn() as conn:
        cur = conn.execute(
            "UPDATE wanted_items SET acquired_at = CURRENT_TIMESTAMP "
            "WHERE kind = ? AND source = ? AND external_id = ? AND acquired_at IS NULL",
            ((kind or "").strip().lower(), (source or "").strip().lower(), (external_id or "").strip()),
        )
        conn.commit()
        return cur.rowcount or 0


def wanted_mark_acquired_by_phash(phash: str) -> int:
    ph = (phash or "").strip().lower()
    if not ph:
        return 0
    with get_conn() as conn:
        cur = conn.execute(
            "UPDATE wanted_items SET acquired_at = CURRENT_TIMESTAMP "
            "WHERE LOWER(phash) = ? AND acquired_at IS NULL",
            (ph,),
        )
        conn.commit()
        return cur.rowcount or 0


def wanted_mark_acquired_by_id(row_id: int) -> int:
    """Mark a single wanted row acquired by primary key — used by the
    predicted-path probe, which has already pinned the exact row and
    just needs it cleared."""
    with get_conn() as conn:
        cur = conn.execute(
            "UPDATE wanted_items SET acquired_at = CURRENT_TIMESTAMP "
            "WHERE id = ? AND acquired_at IS NULL",
            (int(row_id),),
        )
        conn.commit()
        return cur.rowcount or 0


def wanted_set_crossref(row_id: int, source: str, external_id: str, url: str) -> int:
    """Save a StashDB or FansDB cross-reference on an existing wanted row."""
    src = (source or "").strip().lower()
    col_id = {"stashdb": "stashdb_id", "fansdb": "fansdb_id"}.get(src)
    col_url = {"stashdb": "stashdb_url", "fansdb": "fansdb_url"}.get(src)
    if not col_id or not col_url:
        return 0
    with get_conn() as conn:
        cur = conn.execute(
            f"UPDATE wanted_items SET {col_id} = ?, {col_url} = ?, enriched_at = CURRENT_TIMESTAMP "
            f"WHERE id = ?",
            ((external_id or "").strip(), (url or "").strip(), int(row_id)),
        )
        conn.commit()
        return cur.rowcount or 0


def wanted_mark_enriched(row_id: int) -> int:
    with get_conn() as conn:
        cur = conn.execute(
            "UPDATE wanted_items SET enriched_at = CURRENT_TIMESTAMP WHERE id = ?",
            (int(row_id),),
        )
        conn.commit()
        return cur.rowcount or 0


def wanted_set_phash(kind: str, source: str, external_id: str, phash: str) -> int:
    """Stash the computed phash onto an existing wanted row so future
    phash-only scans (e.g. when the file arrives under a different
    filename) can still auto-clear by phash."""
    ph = (phash or "").strip().lower()
    if not ph:
        return 0
    with get_conn() as conn:
        cur = conn.execute(
            "UPDATE wanted_items SET phash = ? "
            "WHERE kind = ? AND source = ? AND external_id = ? AND acquired_at IS NULL "
            "  AND (phash IS NULL OR phash = '')",
            (ph, (kind or "").strip().lower(), (source or "").strip().lower(), (external_id or "").strip()),
        )
        conn.commit()
        return cur.rowcount or 0


def _normalize_wanted_source(source: str) -> str:
    s = (source or "").strip().lower()
    if s in ("theporndb", "porndb"):
        return "tpdb"
    return s


def library_has_phash(phash: str) -> bool:
    """True when an active library_files row carries this phash."""
    ph = (phash or "").strip().lower()
    if not ph:
        return False
    with get_conn() as conn:
        cur = conn.execute(
            "SELECT 1 FROM library_files "
            "WHERE is_removed = 0 AND ("
            "  lower(COALESCE(phash_1, '')) = ? "
            "  OR lower(COALESCE(phash_2, '')) = ? "
            "  OR lower(COALESCE(phash_3, '')) = ?"
            ") LIMIT 1",
            (ph, ph, ph),
        )
        return cur.fetchone() is not None


def library_match_movies(items: list) -> dict[str, dict]:
    """Like ``library_match_scenes`` for wanted movies — keyed
    ``"<source>:<external_id>"`` when a filed ``processed_movies`` row
    exists with a live library file."""
    if not items:
        return {}
    out: dict[str, dict] = {}
    with get_conn() as conn:
        for it in items:
            if isinstance(it, dict):
                src = _normalize_wanted_source(it.get("source") or "")
                eid = str(it.get("id") or "").strip()
                title = (it.get("title") or "").strip()
                year = str(it.get("year") or it.get("release_date") or "").strip()[:4]
            else:
                continue
            if not src or not eid:
                continue
            key = f"{src}:{eid}"
            if key in out:
                continue
            row = None
            if src in ("tpdb",):
                cur = conn.execute(
                    "SELECT pm.destination AS dest, lf.id AS lf_id "
                    "FROM processed_movies pm "
                    "LEFT JOIN library_files lf ON lf.destination = pm.destination "
                    "WHERE pm.status = 'filed' AND trim(COALESCE(pm.tpdb_id, '')) = ? "
                    "  AND COALESCE(lf.is_removed, 0) = 0 "
                    "LIMIT 1",
                    (eid,),
                )
                row = cur.fetchone()
            elif src == "tmdb":
                cur = conn.execute(
                    "SELECT pm.destination AS dest, lf.id AS lf_id "
                    "FROM processed_movies pm "
                    "LEFT JOIN library_files lf ON lf.destination = pm.destination "
                    "WHERE pm.status = 'filed' AND trim(COALESCE(pm.tmdb_id, '')) = ? "
                    "  AND COALESCE(lf.is_removed, 0) = 0 "
                    "LIMIT 1",
                    (eid,),
                )
                row = cur.fetchone()
            elif src == "javstash":
                cur = conn.execute(
                    "SELECT pm.destination AS dest, lf.id AS lf_id "
                    "FROM processed_movies pm "
                    "LEFT JOIN library_files lf ON lf.destination = pm.destination "
                    "WHERE pm.status = 'filed' AND trim(COALESCE(pm.javstash_id, '')) = ? "
                    "  AND COALESCE(lf.is_removed, 0) = 0 "
                    "LIMIT 1",
                    (eid,),
                )
                row = cur.fetchone()
            if not row and title:
                tl = title.lower()
                if year:
                    cur = conn.execute(
                        "SELECT pm.destination AS dest, lf.id AS lf_id "
                        "FROM processed_movies pm "
                        "LEFT JOIN library_files lf ON lf.destination = pm.destination "
                        "WHERE pm.status = 'filed' "
                        "  AND lower(COALESCE(pm.title, '')) = ? "
                        "  AND substr(COALESCE(pm.year, ''), 1, 4) = ? "
                        "  AND COALESCE(lf.is_removed, 0) = 0 "
                        "LIMIT 1",
                        (tl, year),
                    )
                else:
                    cur = conn.execute(
                        "SELECT pm.destination AS dest, lf.id AS lf_id "
                        "FROM processed_movies pm "
                        "LEFT JOIN library_files lf ON lf.destination = pm.destination "
                        "WHERE pm.status = 'filed' "
                        "  AND lower(COALESCE(pm.title, '')) = ? "
                        "  AND COALESCE(lf.is_removed, 0) = 0 "
                        "LIMIT 1",
                        (tl,),
                    )
                row = cur.fetchone()
            if row:
                out[key] = {
                    "row_id": int(row["lf_id"]) if row["lf_id"] is not None else None,
                    "destination": row["dest"] or "",
                    "via": "processed_movies",
                }
    return out


def wanted_reconcile_with_library(
    *,
    row_id: int | None = None,
    kind: str | None = None,
    source: str | None = None,
    external_id: str | None = None,
) -> dict:
    """Mark active wanted rows acquired when the library already has a
    match (same rules as ``/api/library/scenes-in`` + movie ids).

    Optional filters narrow to one row (after add/toggle). Returns
    ``{"checked": N, "cleared": M}``."""
    rows = wanted_list(active_only=True)
    if row_id is not None:
        rows = [r for r in rows if int(r.get("id") or 0) == int(row_id)]
    elif kind and source and external_id:
        k = (kind or "").strip().lower()
        s = _normalize_wanted_source(source)
        eid = (external_id or "").strip()
        rows = [
            r for r in rows
            if (r.get("kind") or "").lower() == k
            and _normalize_wanted_source(r.get("source") or "") == s
            and (r.get("external_id") or "").strip() == eid
        ]
    checked = len(rows)
    if not checked:
        return {"checked": 0, "cleared": 0}

    scene_items: list[dict] = []
    scene_row_by_key: dict[str, dict] = {}
    movie_items: list[dict] = []
    movie_row_by_key: dict[str, dict] = {}

    def _add_scene_probe(row: dict, src: str, sid: str) -> None:
        src = _normalize_wanted_source(src)
        sid = (sid or "").strip()
        if not src or not sid or src not in ("stashdb", "fansdb", "tpdb", "javstash"):
            return
        key = f"{src}:{sid}"
        if key in scene_row_by_key:
            return
        scene_row_by_key[key] = row
        scene_items.append({
            "source": src,
            "id": sid,
            "title": row.get("title") or "",
            "date": row.get("release_date") or "",
            "studio": row.get("studio") or "",
        })

    for row in rows:
        kind_r = (row.get("kind") or "scene").strip().lower()
        src_r = _normalize_wanted_source(row.get("source") or "")
        eid_r = (row.get("external_id") or "").strip()
        if not eid_r:
            continue
        if kind_r == "movie":
            key = f"{src_r}:{eid_r}"
            if key not in movie_row_by_key:
                movie_row_by_key[key] = row
                year = str(row.get("release_date") or "").strip()
                if len(year) >= 4:
                    year = year[:4]
                movie_items.append({
                    "source": src_r,
                    "id": eid_r,
                    "title": row.get("title") or "",
                    "year": year,
                    "release_date": year,
                })
            continue
        _add_scene_probe(row, src_r, eid_r)
        stash_id = (row.get("stashdb_id") or "").strip()
        fans_id = (row.get("fansdb_id") or "").strip()
        if stash_id:
            _add_scene_probe(row, "stashdb", stash_id)
        if fans_id:
            _add_scene_probe(row, "fansdb", fans_id)

    cleared = 0
    seen_rows: set[int] = set()

    def _clear_row(row: dict) -> None:
        nonlocal cleared
        rid = int(row.get("id") or 0)
        if not rid or rid in seen_rows:
            return
        n = wanted_mark_acquired(
            (row.get("kind") or "scene").lower(),
            _normalize_wanted_source(row.get("source") or ""),
            (row.get("external_id") or "").strip(),
        )
        ph = (row.get("phash") or "").strip().lower()
        m = wanted_mark_acquired_by_phash(ph) if ph else 0
        if n or m:
            seen_rows.add(rid)
            cleared += 1

    if scene_items:
        matches = library_match_scenes(scene_items)
        for key, row in scene_row_by_key.items():
            if key in matches:
                _clear_row(row)

    if movie_items:
        mm = library_match_movies(movie_items)
        for key, row in movie_row_by_key.items():
            if key in mm:
                _clear_row(row)

    for row in rows:
        rid = int(row.get("id") or 0)
        if rid in seen_rows:
            continue
        ph = (row.get("phash") or "").strip().lower()
        if ph and library_has_phash(ph):
            _clear_row(row)

    return {"checked": checked, "cleared": cleared}


def suggestion_performer_ids(names):
    """Use canonical local folder identities, never a global alias lookup."""
    compact = lambda value: re.sub(r"[^a-z0-9]+", "", (value or "").casefold())
    fields = {'TPDB':'match_tpdb_id', 'StashDB':'match_stashdb_id',
              'FansDB':'match_fansdb_id', 'JAVStash':'match_javstash_id'}
    with get_conn() as conn:
        rows = [dict(row) for row in conn.execute(
            "SELECT folder_name,match_tpdb_id,match_stashdb_id,match_fansdb_id,match_javstash_id "
            "FROM favourite_entities WHERE kind='performer' AND COALESCE(is_group,0)=0")]
    result = {}
    for name in names:
        matches = [row for row in rows if compact(row['folder_name']) == compact(name)]
        result[name] = {}
        for source, field in fields.items():
            ids = {str(row[field]).strip() for row in matches if row[field] and str(row[field]).strip()}
            if ids:
                # Conflicting saved identities are explicitly ambiguous; do not
                # replace them with a name-search result from another person.
                result[name][source] = ids
    return result


def queue_suggestion_mark_attempt(filename: str) -> None:
    import time
    with get_conn() as conn:
        from app.core.suggestion_rules import RULES_VERSION
        now = time.time()
        conn.execute("""INSERT INTO queue_suggestion_attempts
            (filename,attempted_at,rules_version,outcome,next_retry) VALUES (?,?,?,'running',?)
            ON CONFLICT(filename) DO UPDATE SET attempted_at=excluded.attempted_at,
            failure_count=CASE WHEN rules_version!=excluded.rules_version THEN 0 ELSE failure_count END,
            rules_version=excluded.rules_version,outcome='running',next_retry=excluded.next_retry""",
            (filename, now, RULES_VERSION, now + 86400))
        conn.commit()


def queue_suggestion_finish_attempt(filename, complete):
    """Automatic suggestion searches repeat no sooner than daily."""
    with get_conn() as conn:
        row = conn.execute('SELECT failure_count FROM queue_suggestion_attempts WHERE filename=?', (filename,)).fetchone()
        if row is None:
            return
        failures = 0 if complete else min(int(row[0]) + 1, 4)
        retry = None if complete else time.time() + 86400
        conn.execute('UPDATE queue_suggestion_attempts SET failure_count=?,next_retry=?,outcome=? WHERE filename=?',
                     (failures, retry, 'complete' if complete else 'incomplete', filename))
        conn.commit()


def queue_suggestion_pending(limit: int = 5, cooldown_seconds: int = 86400) -> list[str]:
    import time
    from app.core.suggestion_rules import RULES_VERSION
    with get_conn() as conn:
        rows = conn.execute(
            "SELECT pf.filename FROM processed_files pf "
            "LEFT JOIN queue_suggestion_attempts a ON a.filename=pf.filename "
            "WHERE pf.status='unmatched' AND pf.filename NOT LIKE '.%' AND pf.filename NOT LIKE '%/.%' "
            "AND (a.attempted_at IS NULL OR (a.attempted_at<=? "
            "AND (a.next_retry IS NULL OR a.next_retry<=?))) "
            "ORDER BY a.attempted_at ASC, pf.processed_at ASC, pf.filename ASC LIMIT ?",
            (time.time()-max(86400,cooldown_seconds), time.time(), limit),
        ).fetchall()
        return [row["filename"] for row in rows]


def cache_media_duration(filename: str, duration: int) -> None:
    """Cache probe data without changing queue status or processing timestamps."""
    with get_conn() as conn:
        conn.execute("UPDATE processed_files SET media_duration=? WHERE filename=?", (duration, filename))
        conn.commit()


def queue_suggestions_clear(filename: str) -> int:
    """Drop every cached candidate for one file. Called before a fresh
    search pass and after a successful accept (the file no longer
    needs suggestions once it's been filed)."""
    with get_conn() as conn:
        cur = conn.execute(
            "DELETE FROM queue_suggestions WHERE filename = ?",
            (filename,),
        )
        conn.commit()
        return cur.rowcount or 0


def queue_suggestions_add(filename: str, suggestions: list[dict], *, replace: bool = False, expected_record=None) -> int:
    """Bulk-insert (or refresh) candidates for one file. Existing rows
    with the same (filename, source_db, source_id) primary key are
    overwritten via INSERT OR REPLACE so re-running the search just
    bumps scores instead of accumulating duplicates."""
    if not suggestions and not replace:
        return 0
    rows = []
    for s in suggestions:
        rows.append((
            filename,
            (s.get("source_db") or "").strip(),
            (s.get("source_id") or "").strip(),
            float(s.get("score") or 0.0),
            (s.get("title") or "")[:300],
            (s.get("studio") or "")[:200],
            (s.get("date") or "")[:32],
            (s.get("performers") or "")[:500],
            (s.get("thumb_url") or "")[:1000],
            json.dumps(s.get("payload") or {}),
        ))
    with get_conn() as conn:
        # Serialize against rejection writes before checking their current state.
        conn.execute("BEGIN IMMEDIATE")
        if expected_record:
            current = conn.execute("SELECT revision FROM queue_search_details WHERE file_id=?",
                                   (expected_record['file_id'],)).fetchone()
            asset = conn.execute("""SELECT p.filename,p.status FROM file_assets a
                JOIN processed_files p ON a.queue_id=p.id
                WHERE a.id=? AND a.queue_table='processed_files'""", (expected_record['file_id'],)).fetchone()
            if (not current or current[0] != expected_record['revision'] or not asset
                    or asset[0] != filename or asset[1] not in ('unmatched', 'pending')):
                return 0
        rejected = {(r[0], r[1]) for r in conn.execute(
            "SELECT source_db, source_id FROM queue_suggestion_rejects WHERE filename=?",
            (filename,))}
        rows = [row for row in rows if (row[1], row[2]) not in rejected]
        if replace:
            conn.execute("DELETE FROM queue_suggestions WHERE filename=?", (filename,))
        conn.executemany(
            "INSERT OR REPLACE INTO queue_suggestions "
            "(filename, source_db, source_id, score, title, studio, date, performers, thumb_url, payload_json, searched_at) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, CURRENT_TIMESTAMP)",
            rows,
        )
    return len(rows)


def queue_suggestions_for_file(filename: str) -> list[dict]:
    """All cached candidates for one file, highest score first."""
    with get_conn() as conn:
        cur = conn.execute(
            "SELECT filename, source_db, source_id, score, title, studio, date, performers, thumb_url, payload_json, searched_at "
            "FROM queue_suggestions WHERE filename = ? "
            "ORDER BY score DESC, source_db ASC",
            (filename,),
        )
        return [dict(r) for r in cur.fetchall()]


def queue_suggestions_all_with_files() -> list[dict]:
    """All unmatched files that have at least one suggestion, with their
    candidates nested. Joins against `processed_files` so the row also
    carries each file's status / phash for the UI to decide whether to
    show it (status must still be 'unmatched')."""
    with get_conn() as conn:
        cur = conn.execute(
            "SELECT pf.filename, pf.status, pf.phash, "
            "       qs.source_db, qs.source_id, qs.score, qs.title, qs.studio, qs.date, "
            "       qs.performers, qs.thumb_url, qs.payload_json, qs.searched_at "
            "FROM processed_files pf "
            "JOIN queue_suggestions qs ON qs.filename = pf.filename "
            "WHERE pf.status = 'unmatched' "
            "ORDER BY pf.filename ASC, qs.score DESC"
        )
        rows = cur.fetchall()
    grouped: dict[str, dict] = {}
    for r in rows:
        fn = r["filename"]
        if fn not in grouped:
            grouped[fn] = {
                "filename":   fn,
                "status":     r["status"],
                "phash":      r["phash"] or "",
                "candidates": [],
            }
        grouped[fn]["candidates"].append({
            "source_db":  r["source_db"],
            "source_id":  r["source_id"],
            "score":      r["score"],
            "title":      r["title"],
            "studio":     r["studio"],
            "date":       r["date"],
            "performers": r["performers"],
            "thumb_url":  r["thumb_url"],
            "payload":    json.loads(r["payload_json"] or "{}"),
            "searched_at": r["searched_at"],
        })
    return list(grouped.values())


def queue_suggestions_remove(filename: str, source_db: str, source_id: str) -> int:
    with get_conn() as conn:
        cur = conn.execute(
            "DELETE FROM queue_suggestions "
            "WHERE filename = ? AND source_db = ? AND source_id = ?",
            (filename, source_db, source_id),
        )
        conn.commit()
        return cur.rowcount or 0


def queue_suggestions_reject(filename: str, source_db: str, source_id: str) -> int:
    """Atomically: persist the rejection and drop the candidate row.
    The rejection survives future name-search passes so the same scene
    never resurfaces for this file."""
    with get_conn() as conn:
        conn.execute(
            "INSERT OR IGNORE INTO queue_suggestion_rejects "
            "(filename, source_db, source_id) VALUES (?, ?, ?)",
            (filename, source_db, source_id),
        )
        cur = conn.execute(
            "DELETE FROM queue_suggestions "
            "WHERE filename = ? AND source_db = ? AND source_id = ?",
            (filename, source_db, source_id),
        )
        conn.commit()
        return cur.rowcount or 0


def queue_suggestion_rejects_for_file(filename: str) -> set[tuple[str, str]]:
    """Set of (source_db, source_id) tuples the user has dismissed for
    this file — used by the search worker to prune candidates before
    persisting them."""
    with get_conn() as conn:
        cur = conn.execute(
            "SELECT source_db, source_id FROM queue_suggestion_rejects WHERE filename = ?",
            (filename,),
        )
        return {(r["source_db"], r["source_id"]) for r in cur.fetchall()}


def queue_suggestions_count_files() -> int:
    """Number of distinct unmatched files that currently have at least
    one suggestion — drives the queue stats counter."""
    with get_conn() as conn:
        r = conn.execute(
            "SELECT COUNT(DISTINCT pf.filename) AS n "
            "FROM processed_files pf "
            "JOIN queue_suggestions qs ON qs.filename = pf.filename "
            "WHERE pf.status = 'unmatched'"
        ).fetchone()
        return int(r["n"] or 0)


def studio_logo_count(only_with_file: bool = False) -> int:
    with get_conn() as conn:
        if only_with_file:
            r = conn.execute(
                "SELECT COUNT(*) AS n FROM studio_logos WHERE logo_path IS NOT NULL"
            ).fetchone()
        else:
            r = conn.execute("SELECT COUNT(*) AS n FROM studio_logos").fetchone()
        return int(r["n"] or 0)


def studio_logo_upsert(
    name: str,
    *,
    logo_path: str | None = None,
    source: str | None = None,
) -> int | None:
    """Insert or update a studio_logos row keyed on the slug derived from name.

    Returns the row id, or None if the name was empty / could not be slugged.
    `logo_path` and `source` are only updated when explicitly provided so the
    library-scan auto-discover path (which only knows the name) doesn't clobber
    a previously-fetched file.
    """
    slug = studio_logo_slug(name)
    if not slug:
        return None
    with get_conn() as conn:
        cur = conn.execute(
            "SELECT id, logo_path, source FROM studio_logos WHERE slug = ?",
            (slug,),
        ).fetchone()
        if cur is None:
            cur2 = conn.execute(
                """INSERT INTO studio_logos (slug, name, logo_path, source, created_at)
                   VALUES (?, ?, ?, ?, ?)""",
                (slug, name, logo_path, source or "unknown",
                 datetime.now(timezone.utc).isoformat()),
            )
            conn.commit()
            return int(cur2.lastrowid)
        # Existing row: only update when the caller explicitly passed a value.
        sets, args = [], []
        if logo_path is not None:
            sets.append("logo_path = ?"); args.append(logo_path)
        if source is not None:
            sets.append("source = ?"); args.append(source)
        if sets:
            args.append(int(cur["id"]))
            conn.execute(
                f"UPDATE studio_logos SET {', '.join(sets)} WHERE id = ?",
                args,
            )
            conn.commit()
        return int(cur["id"])


def studio_logo_set_path(row_id: int, logo_path: str | None, source: str | None = None) -> None:
    now = datetime.now(timezone.utc).isoformat()
    with get_conn() as conn:
        if logo_path is None:
            conn.execute(
                """UPDATE studio_logos
                   SET last_attempted_at = ?
                   WHERE id = ?""",
                (now, int(row_id)),
            )
        else:
            # Success — clear any prior failure counters so a row that
            # recovered (alias added, PNG dropped manually, etc.) isn't
            # permanently stuck in the dead-letter list on next resync.
            conn.execute(
                """UPDATE studio_logos
                   SET logo_path = ?, source = COALESCE(?, source),
                       last_fetched_at = ?, last_attempted_at = ?,
                       fetch_attempts = 0, last_error = NULL
                   WHERE id = ?""",
                (logo_path, source, now, now, int(row_id)),
            )
        conn.commit()


def mark_download_import_done(client_item_id: str) -> None:
    """Record that a client job was cleared after download watch processing (dedup for remove-from-client)."""
    with get_conn() as conn:
        conn.execute(
            "INSERT OR REPLACE INTO download_import_done (id, imported_at) VALUES (?, ?)",
            (client_item_id, datetime.now(timezone.utc).isoformat()),
        )
        conn.commit()


def was_download_import_done(client_item_id: str) -> bool:
    with get_conn() as conn:
        row = conn.execute(
            "SELECT 1 FROM download_import_done WHERE id = ? LIMIT 1",
            (client_item_id,),
        ).fetchone()
        return row is not None


# --- Directories ---

def _directory_row_dict(row: sqlite3.Row) -> dict:
    d = dict(row)
    raw = d.get("gender_filters")
    if isinstance(raw, str) and raw.strip():
        try:
            d["gender_filters"] = json.loads(raw)
        except json.JSONDecodeError:
            d["gender_filters"] = []
    else:
        d["gender_filters"] = []
    try:
        d["bucket_by_letter"] = bool(int(d.get("bucket_by_letter") or 0))
    except (TypeError, ValueError):
        d["bucket_by_letter"] = False
    return d


def get_directories(dir_type: str = None) -> list[dict]:
    with get_conn() as conn:
        if dir_type:
            rows = conn.execute(
                "SELECT * FROM directories WHERE type = ? ORDER BY rank ASC",
                (dir_type,),
            ).fetchall()
        else:
            rows = conn.execute(
                "SELECT * FROM directories ORDER BY type, rank ASC"
            ).fetchall()
        return [_directory_row_dict(r) for r in rows]


def save_directories(dirs: list[dict]) -> None:
    """Replace all directory entries with the provided list."""
    with get_conn() as conn:
        conn.execute("DELETE FROM directories")
        for d in dirs:
            gf_json = "[]"
            if d.get("type") == "performer":
                raw = d.get("gender_filters")
                if isinstance(raw, list):
                    gf_json = json.dumps(raw)
                elif isinstance(raw, str) and raw.strip():
                    gf_json = raw.strip()
            bucket = 1 if bool(d.get("bucket_by_letter")) else 0
            conn.execute(
                "INSERT INTO directories (type, path, label, rank, gender_filters, bucket_by_letter) VALUES (?, ?, ?, ?, ?, ?)",
                (d["type"], d["path"], d["label"], int(d["rank"]), gf_json, bucket),
            )
        conn.commit()


# --- Favourites index (library performer / studio folders) ---
#
# Rows cache folder path + matched IDs per source (TPDB / StashDB / FansDB) so the UI
# can cross-reference the same entity across databases.


def favourite_list(kind: str | None = None) -> list[dict]:
    """Library index rows (performers, studios, movies): alphabetical by
    folder name within each kind. Optional ``kind`` filter restricts the
    SQL scan to one kind — used by /library's lazy per-tab fetch path
    so switching to a fresh tab only pulls that tab's rows."""
    with get_conn() as conn:
        if kind:
            cur = conn.execute(
                """
                SELECT * FROM favourite_entities
                WHERE kind = ?
                ORDER BY folder_name COLLATE NOCASE
                """,
                (kind,),
            )
        else:
            cur = conn.execute(
                """
                SELECT * FROM favourite_entities
                ORDER BY kind, folder_name COLLATE NOCASE
                """
            )
        rows = [dict(r) for r in cur.fetchall()]
        if kind in (None, 'performer'):
            present = {}
            tile_bio = {}
            for bio in conn.execute("SELECT row_id, field, value FROM performer_bio_fields WHERE TRIM(value) != ''"):
                present.setdefault(bio["row_id"], set()).add(bio["field"])
                if bio["field"] in ("country", "gender"):
                    tile_bio.setdefault(bio["row_id"], {})[bio["field"]] = bio["value"]
            for row in rows:
                if row["kind"] == 'performer':
                    row.update(tile_bio.get(row["id"], {}))
                    row["bio_missing_fields"] = sorted({'gender','birthdate','country'} - present.get(row['id'], set()))
        return rows


def favourite_get(row_id: int) -> dict | None:
    with get_conn() as conn:
        row = conn.execute(
            "SELECT * FROM favourite_entities WHERE id = ?", (row_id,)
        ).fetchone()
        return dict(row) if row else None


def favourite_lookup_performer_by_name(name: str) -> dict | None:
    """Find a performer favourite_entities row by exact (case-insensitive)
    folder_name. No alias fallback — single-word aliases like "Luna" can
    appear on multiple performers' alias lists, so an alias hit risks
    routing the popup to the wrong row. Callers that need alias-aware
    lookup should pass an explicit stash_id instead."""
    n = (name or "").strip()
    if not n:
        return None
    with get_conn() as conn:
        row = conn.execute(
            "SELECT * FROM favourite_entities "
            "WHERE kind = 'performer' AND lower(folder_name) = ? LIMIT 1",
            (n.lower(),),
        ).fetchone()
        return dict(row) if row else None


def favourite_lookup_performer_by_alias(name: str) -> dict | None:
    """Find a performer row whose ``aliases_json`` contains an exact
    case-insensitive match. Used when the on-disk folder uses an alias
    but the popup was opened with the canonical StashDB name."""
    n = (name or "").strip().lower()
    if not n:
        return None
    with get_conn() as conn:
        rows = conn.execute(
            "SELECT * FROM favourite_entities "
            "WHERE kind = 'performer' AND aliases_json IS NOT NULL "
            "AND trim(aliases_json) != '' AND aliases_json != '[]'"
        ).fetchall()
        for row in rows:
            try:
                aliases = json.loads(row["aliases_json"] or "[]") or []
            except Exception:
                continue
            if not isinstance(aliases, list):
                continue
            for raw in aliases:
                if isinstance(raw, str) and raw.strip().lower() == n:
                    return dict(row)
    return None


def favourite_get_by_path(path_str: str) -> dict | None:
    """Return the favourites index row for a library folder path (exact or resolved match)."""
    raw = (path_str or "").strip()
    if not raw:
        return None
    try:
        target = Path(raw).expanduser().resolve()
    except OSError:
        target = Path(raw).expanduser()
    target_s = str(target)
    raw_norm = raw.rstrip("/")
    with get_conn() as conn:
        cur = conn.execute("SELECT * FROM favourite_entities")
        for r in cur.fetchall():
            d = dict(r)
            p = (d.get("path") or "").strip()
            if not p:
                continue
            try:
                pr = Path(p).expanduser().resolve()
            except OSError:
                pr = Path(p).expanduser()
            ps = str(pr)
            if (
                p == raw
                or p == path_str
                or ps == target_s
                or ps.rstrip("/") == raw_norm
                or p.rstrip("/") == raw_norm
            ):
                return d
    return None


def favourite_delete(row_id: int) -> bool:
    """Remove a favourites index row. Returns True if a row was deleted."""
    with get_conn() as conn:
        cur = conn.execute("DELETE FROM favourite_entities WHERE id = ?", (row_id,))
        conn.commit()
        return (cur.rowcount or 0) > 0


def favourite_update_path(row_id: int, path: str) -> None:
    """Update the on-disk folder path for a favourites row."""
    p = (path or "").strip()
    if not p:
        return
    now = _iso_now()
    with get_conn() as conn:
        conn.execute(
            "UPDATE favourite_entities SET path = ?, updated_at = ? WHERE id = ?",
            (p, now, int(row_id)),
        )
        conn.commit()


def favourite_promote_to_group(
    row_id: int,
    *,
    folder_name: str,
    path: str,
    group_ids_json: str,
) -> None:
    """Atomically rename + relocate + group-promote a favourites row.

    Used by the performer merge flow: the primary row inherits the
    new group folder name + path and is flipped to is_group=1, with
    the merged-in performers' crosswalk IDs baked into group_ids_json
    so future scenes match via crosswalk."""
    now = _iso_now()
    with get_conn() as conn:
        conn.execute(
            """
            UPDATE favourite_entities SET
                folder_name = ?,
                path = ?,
                is_group = 1,
                group_ids_json = ?,
                path_missing = 0,
                updated_at = ?
            WHERE id = ?
            """,
            (folder_name, path, group_ids_json, now, int(row_id)),
        )
        conn.commit()


def favourite_refresh_all_path_existence() -> None:
    """Set path_missing from ``Path(path).is_dir()`` for every row. Ignores matches_locked."""
    now = datetime.now(timezone.utc).isoformat()
    rows = favourite_list()
    with get_conn() as conn:
        for r in rows:
            pth = (r.get("path") or "").strip()
            ok = False
            if pth:
                try:
                    ok = Path(pth).expanduser().is_dir()
                except OSError:
                    ok = False
            missing = 0 if ok else 1
            conn.execute(
                "UPDATE favourite_entities SET path_missing = ?, updated_at = ? WHERE id = ?",
                (missing, now, r["id"]),
            )
        conn.commit()


def favourite_upsert_folder(
    kind: str,
    folder_name: str,
    path: str,
    root_label: str | None,
    gender_filters_json: str | None = None,
) -> int:
    """Insert or update folder row (preserves matches, star, image on re-scan); return row id.

    `added_at` is populated on INSERT only and intentionally absent from
    the DO UPDATE clause so it survives every subsequent re-scan."""
    now = datetime.now(timezone.utc).isoformat()
    with get_conn() as conn:
        conn.execute(
            """
            INSERT INTO favourite_entities (
                kind, folder_name, path, root_label,
                is_favourite, sort_birth_date, gender_filters_json,
                scanned_at, updated_at, added_at, path_missing
            ) VALUES (?, ?, ?, ?, 0, NULL, ?, ?, ?, ?, 0)
            ON CONFLICT(path) DO UPDATE SET
                kind = excluded.kind,
                folder_name = COALESCE(favourite_entities.library_name, excluded.folder_name),
                root_label = excluded.root_label,
                gender_filters_json = excluded.gender_filters_json,
                scanned_at = excluded.scanned_at,
                updated_at = excluded.updated_at,
                path_missing = 0
            """,
            (kind, folder_name, path, root_label, gender_filters_json, now, now, now),
        )
        conn.commit()
        row = conn.execute("SELECT id FROM favourite_entities WHERE path = ?", (path,)).fetchone()
        return int(row["id"]) if row else 0


def favourite_update_matches(
    row_id: int,
    *,
    image_url: str | None = None,
    aliases_json: str | None = None,
    match_tmdb_id: str | None = None,
    match_tmdb_name: str | None = None,
    match_tpdb_id: str | None = None,
    match_tpdb_name: str | None = None,
    match_stashdb_id: str | None = None,
    match_stashdb_name: str | None = None,
    match_fansdb_id: str | None = None,
    match_fansdb_name: str | None = None,
    match_javstash_id: str | None = None,
    match_javstash_name: str | None = None,
) -> None:
    now = datetime.now(timezone.utc).isoformat()
    fields: list[tuple[str, str | None]] = [("updated_at", now)]
    for k, v in [
        ("image_url", image_url),
        ("aliases_json", aliases_json),
        ("match_tmdb_id", match_tmdb_id),
        ("match_tmdb_name", match_tmdb_name),
        ("match_tpdb_id", match_tpdb_id),
        ("match_tpdb_name", match_tpdb_name),
        ("match_stashdb_id", match_stashdb_id),
        ("match_stashdb_name", match_stashdb_name),
        ("match_fansdb_id", match_fansdb_id),
        ("match_fansdb_name", match_fansdb_name),
        ("match_javstash_id", match_javstash_id),
        ("match_javstash_name", match_javstash_name),
    ]:
        if v is not None:
            fields.append((k, v))
    set_clause = ", ".join(f"{k} = ?" for k, _ in fields)
    vals = [v for _, v in fields] + [row_id]
    with get_conn() as conn:
        conn.execute(
            f"UPDATE favourite_entities SET {set_clause} WHERE id = ?",
            vals,
        )
        conn.commit()


def favourite_clear_image_url(row_id: int) -> None:
    """Explicitly set image_url to NULL for a performer row."""
    now = datetime.now(timezone.utc).isoformat()
    with get_conn() as conn:
        conn.execute(
            "UPDATE favourite_entities SET image_url = NULL, updated_at = ? WHERE id = ?",
            (now, row_id),
        )
        conn.commit()


def favourite_overwrite_matches(
    row_id: int,
    *,
    image_url: str | None,
    aliases_json: str | None,
    match_tmdb_id: str | None,
    match_tmdb_name: str | None,
    match_tpdb_id: str | None,
    match_tpdb_name: str | None,
    match_stashdb_id: str | None,
    match_stashdb_name: str | None,
    match_fansdb_id: str | None,
    match_fansdb_name: str | None,
    match_javstash_id: str | None,
    match_javstash_name: str | None,
    sort_birth_date: str | None,
) -> None:
    """Set all match-related columns, including NULL (clears stale wrong guesses on refresh)."""
    now = datetime.now(timezone.utc).isoformat()
    with get_conn() as conn:
        conn.execute(
            """
            UPDATE favourite_entities SET
                image_url = ?,
                aliases_json = ?,
                match_tmdb_id = ?,
                match_tmdb_name = ?,
                match_tpdb_id = ?,
                match_tpdb_name = ?,
                match_stashdb_id = ?,
                match_stashdb_name = ?,
                match_fansdb_id = ?,
                match_fansdb_name = ?,
                match_javstash_id = ?,
                match_javstash_name = ?,
                sort_birth_date = ?,
                updated_at = ?
            WHERE id = ?
            """,
            (
                image_url,
                aliases_json,
                match_tmdb_id,
                match_tmdb_name,
                match_tpdb_id,
                match_tpdb_name,
                match_stashdb_id,
                match_stashdb_name,
                match_fansdb_id,
                match_fansdb_name,
                match_javstash_id,
                match_javstash_name,
                sort_birth_date,
                now,
                row_id,
            ),
        )
        conn.commit()


def favourite_set_sort_birth_date(row_id: int, sort_birth_date: str | None) -> None:
    """Set ISO sort key (YYYY-MM-DD) for favourites ordering; None clears."""
    now = datetime.now(timezone.utc).isoformat()
    with get_conn() as conn:
        conn.execute(
            "UPDATE favourite_entities SET sort_birth_date = ?, updated_at = ? WHERE id = ?",
            (sort_birth_date, now, row_id),
        )
        conn.commit()


def favourite_merge_linked_aliases(row_id, profiles):
    """Persist aliases only from profiles whose source ID is linked to this row."""
    columns = {'TPDB':'match_tpdb_id', 'StashDB':'match_stashdb_id',
               'FansDB':'match_fansdb_id', 'JAVStash':'match_javstash_id'}
    with get_conn() as conn:
        conn.execute('BEGIN IMMEDIATE')
        row = conn.execute("SELECT * FROM favourite_entities WHERE id=? AND kind='performer'", (row_id,)).fetchone()
        if not row: return False
        try:
            existing = json.loads(row['aliases_json'] or '[]')
        except (ValueError, TypeError):
            existing = []
        if not isinstance(existing, list): existing = []
        merged = list(existing)
        seen = {a.strip().casefold() for a in existing if isinstance(a, str)}
        for source, profile in profiles:
            if source not in columns or not isinstance(profile, dict): continue
            linked = str(row[columns[source]] or '').strip()
            identity = str(profile.get('id') or profile.get('_id') or '').strip()
            if not linked or identity != linked: continue
            aliases = profile.get('aliases') or []
            if not isinstance(aliases, list): continue
            for alias in aliases:
                value = alias.get('name') if isinstance(alias, dict) else alias
                if not isinstance(value, str) or not value.strip(): continue
                value = value.strip()
                if value.casefold() not in seen:
                    seen.add(value.casefold()); merged.append(value)
        if merged == existing: return False
        conn.execute('UPDATE favourite_entities SET aliases_json=?,updated_at=? WHERE id=?',
                     (json.dumps(merged),datetime.now(timezone.utc).isoformat(),row_id))
        conn.commit()
        return True


def favourite_set_aliases_json(row_id: int, aliases_json: str | None) -> None:
    """Replace just the ``aliases_json`` column on a favourite row.

    Used by the manual alias editor on /health so users can tie
    individual performer names (``Silvia Dellai``) to a group folder
    (``Dellai Twins``) for the headshot + RSS matchers. The wider
    ``favourite_overwrite_matches`` helper would clear every other
    match column, which we don't want when the user is only editing
    aliases.
    """
    now = datetime.now(timezone.utc).isoformat()
    with get_conn() as conn:
        conn.execute(
            "UPDATE favourite_entities SET aliases_json = ?, updated_at = ? WHERE id = ?",
            (aliases_json, now, row_id),
        )
        conn.commit()


def favourite_set_star(row_id: int, is_favourite: bool) -> None:
    now = datetime.now(timezone.utc).isoformat()
    with get_conn() as conn:
        conn.execute(
            "UPDATE favourite_entities SET is_favourite = ?, updated_at = ? WHERE id = ?",
            (1 if is_favourite else 0, now, row_id),
        )
        conn.commit()


def favourite_set_monitored(row_id: int, monitored: bool) -> None:
    with get_conn() as conn:
        conn.execute(
            "UPDATE favourite_entities SET is_monitored = ?, updated_at = ? WHERE id = ?",
            (int(monitored), datetime.now(timezone.utc).isoformat(), row_id),
        )
        conn.commit()


def favourite_set_weight(row_id: int, weight: int | None) -> None:
    """Manual router weight for the scene-filing performer picker.

    `weight` must be an int 1..10 or None. None clears the override so the
    default kicks back in (2 if is_favourite, 1 otherwise). Anything out of
    range is rejected with ValueError — callers are expected to validate at
    the API layer before hitting this.
    """
    if weight is not None:
        if not isinstance(weight, int) or weight < 1 or weight > 10:
            raise ValueError("weight must be an integer 1..10 or None")
    now = datetime.now(timezone.utc).isoformat()
    with get_conn() as conn:
        conn.execute(
            "UPDATE favourite_entities SET weight = ?, updated_at = ? WHERE id = ?",
            (weight, now, row_id),
        )
        conn.commit()


def favourite_set_is_group(row_id: int, is_group: bool) -> None:
    """Toggle the group flag on a favourites row. When un-toggling, group_ids_json is cleared."""
    now = datetime.now(timezone.utc).isoformat()
    with get_conn() as conn:
        if is_group:
            conn.execute(
                "UPDATE favourite_entities SET is_group = 1, updated_at = ? WHERE id = ?",
                (now, row_id),
            )
        else:
            conn.execute(
                "UPDATE favourite_entities SET is_group = 0, group_ids_json = NULL, updated_at = ? WHERE id = ?",
                (now, row_id),
            )
        conn.commit()


def _group_ids_load(row_id: int) -> dict:
    """Read a row's group_ids_json, preserving both shapes:
    plain strings (legacy / performer flow) AND ``{id, name, image}``
    dicts (rich entries written by the link pickers).

    The previous implementation called ``str(x)`` on every entry, which
    turned a dict into a Python ``repr`` string like
    ``"{'id': 'F59BB1F1-...', 'name': 'Eveline', 'image': 'https://...'}"``.
    Saving back through favourite_group_add_id / favourite_group_remove_id
    then persisted that mangled string, and the popup rendered it
    verbatim as the member name. Any edit to a group with rich entries
    progressively corrupted every other entry.
    """
    with get_conn() as conn:
        row = conn.execute(
            "SELECT group_ids_json FROM favourite_entities WHERE id = ?",
            (row_id,),
        ).fetchone()
    if not row or not row["group_ids_json"]:
        return {"tpdb": [], "stashdb": [], "fansdb": [], "javstash": []}
    try:
        data = json.loads(row["group_ids_json"]) or {}
    except Exception:
        data = {}
    if not isinstance(data, dict):
        data = {}
    import ast
    def _rescue(s: str):
        # Earlier versions of this function ran ``str(x)`` on dict
        # entries, persisting Python ``repr`` strings like
        # ``"{'id': 'abc', 'name': 'Eveline'}"``. Try to undo that
        # damage so the rich entry resurfaces. ast.literal_eval refuses
        # anything that isn't a pure Python literal, so it's safe.
        if not (s.startswith("{") and s.endswith("}")):
            return None
        try:
            v = ast.literal_eval(s)
        except (ValueError, SyntaxError):
            return None
        if isinstance(v, dict) and "id" in v:
            return v
        return None
    def _coerce(items):
        out: list = []
        for x in items or []:
            if isinstance(x, dict):
                out.append(x)
            elif x is None:
                continue
            else:
                s = str(x).strip()
                if not s:
                    continue
                rescued = _rescue(s)
                out.append(rescued if rescued is not None else s)
        return out
    return {
        "tpdb":     _coerce(data.get("tpdb")),
        "stashdb":  _coerce(data.get("stashdb")),
        "fansdb":   _coerce(data.get("fansdb")),
        "javstash": _coerce(data.get("javstash")),
    }


def _entry_id(x) -> str:
    """Pull the comparable id out of a group_ids_json entry — dicts
    ({id, name, image}) on the studio side, plain strings elsewhere."""
    if isinstance(x, dict):
        return str(x.get("id") or "").strip()
    if isinstance(x, str):
        return x.strip()
    return ""


def favourite_group_add_id(
    row_id: int,
    source: str,
    ext_id: str,
    name: str | None = None,
    image: str | None = None,
) -> dict:
    """Append an additional crosswalk ID to a group folder.

    When ``name``/``image`` are supplied the entry is stored as a
    ``{id, name, image}`` dict (studio popup writes this so the linked-
    logo row has display data). Without them the entry is the plain id
    string (legacy / performer flow). The crosswalk matcher reads both
    shapes via :func:`_entry_id`. Returns the resulting group dict.
    """
    src = (source or "").strip().lower()
    if src not in ("tpdb", "stashdb", "fansdb", "javstash"):
        raise ValueError(f"Unknown source: {source}")
    ext = (ext_id or "").strip()
    if not ext:
        raise ValueError("Empty id")
    data = _group_ids_load(row_id)
    nm = (name or "").strip()
    img = (image or "").strip()
    entry: str | dict = {"id": ext, "name": nm, "image": img} if (nm or img) else ext
    existing_ids = {_entry_id(x) for x in data[src]}
    if ext not in existing_ids:
        data[src].append(entry)
    else:
        # Same ID already linked — upgrade any plain-string entry to the
        # rich shape so a re-add from the studio popup picks up the
        # display payload without leaving the old bare-id sibling.
        data[src] = [
            entry if (_entry_id(x) == ext and isinstance(entry, dict)) else x
            for x in data[src]
        ]
    now = datetime.now(timezone.utc).isoformat()
    with get_conn() as conn:
        conn.execute(
            "UPDATE favourite_entities SET is_group = 1, group_ids_json = ?, updated_at = ? WHERE id = ?",
            (json.dumps(data), now, row_id),
        )
        conn.commit()
    return data


def favourite_group_remove_id(row_id: int, source: str, ext_id: str) -> dict:
    """Remove a single ID from a group folder. Handles both plain-string
    entries and ``{id, ...}`` dict entries."""
    src = (source or "").strip().lower()
    if src not in ("tpdb", "stashdb", "fansdb", "javstash"):
        raise ValueError(f"Unknown source: {source}")
    ext = (ext_id or "").strip()
    data = _group_ids_load(row_id)
    data[src] = [x for x in data[src] if _entry_id(x) != ext]
    now = datetime.now(timezone.utc).isoformat()
    with get_conn() as conn:
        conn.execute(
            "UPDATE favourite_entities SET group_ids_json = ?, updated_at = ? WHERE id = ?",
            (json.dumps(data), now, row_id),
        )
        conn.commit()
    return data


def favourite_set_matches_locked(row_id: int, locked: bool) -> None:
    now = datetime.now(timezone.utc).isoformat()
    with get_conn() as conn:
        conn.execute(
            "UPDATE favourite_entities SET matches_locked = ?, updated_at = ? WHERE id = ?",
            (1 if locked else 0, now, row_id),
        )
        conn.commit()


def favourite_set_all_matches_locked(locked: bool) -> int:
    """Set matches_locked for every favourites row; returns row count updated."""
    now = datetime.now(timezone.utc).isoformat()
    val = 1 if locked else 0
    with get_conn() as conn:
        cur = conn.execute(
            "UPDATE favourite_entities SET matches_locked = ?, updated_at = ?",
            (val, now),
        )
        conn.commit()
        return int(cur.rowcount or 0)


def favourite_clear_all_match_ids(row_id: int) -> None:
    """Clear external match columns and sort key; keep image and aliases."""
    now = datetime.now(timezone.utc).isoformat()
    with get_conn() as conn:
        conn.execute(
            """
            UPDATE favourite_entities SET
                match_tmdb_id = NULL, match_tmdb_name = NULL,
                match_tpdb_id = NULL, match_tpdb_name = NULL,
                match_stashdb_id = NULL, match_stashdb_name = NULL,
                match_fansdb_id = NULL, match_fansdb_name = NULL,
                match_javstash_id = NULL, match_javstash_name = NULL,
                sort_birth_date = NULL,
                updated_at = ?
            WHERE id = ?
            """,
            (now, row_id),
        )
        conn.commit()


def favourite_clear_source_match(row_id: int, source: str) -> None:
    """Clear a single source's match fields. source: TMDB, TPDB, STASHDB, FANSDB, JAVSTASH, IAFD, FREEONES."""
    u = (source or "").strip().upper()
    if u == "TMDB":
        clause = "match_tmdb_id = NULL, match_tmdb_name = NULL"
    elif u == "TPDB":
        clause = "match_tpdb_id = NULL, match_tpdb_name = NULL"
    elif u in ("STASHDB", "STASH"):
        clause = "match_stashdb_id = NULL, match_stashdb_name = NULL"
    elif u in ("FANSDB", "FANS"):
        clause = "match_fansdb_id = NULL, match_fansdb_name = NULL"
    elif u in ("JAVSTASH", "JAV"):
        clause = "match_javstash_id = NULL, match_javstash_name = NULL"
    elif u == "IAFD":
        clause = "match_iafd_url = NULL"
    elif u == "FREEONES":
        clause = "match_freeones_url = NULL"
    elif u == "COOMER":
        clause = "match_coomer_url = NULL"
    elif u in ("JAVDATABASE", "JAV DATABASE"):
        clause = "match_javdatabase_url = NULL"
    else:
        raise ValueError(
            "source must be TMDB, TPDB, StashDB, FansDB, JAVStash, IAFD, Freeones, "
            "Coomer, or JAV Database"
        )
    now = datetime.now(timezone.utc).isoformat()
    with get_conn() as conn:
        conn.execute(
            f"UPDATE favourite_entities SET {clause}, updated_at = ? WHERE id = ?",
            (now, row_id),
        )
        conn.commit()


def favourite_set_ext_link(row_id: int, site: str, url: str) -> None:
    """Store a confirmed external profile URL/ID for a performer.
    site: tmdb, iafd, freeones, coomer, or javdatabase.
    For TMDB, url may be a full person URL (https://www.themoviedb.org/person/123) or a bare numeric ID.
    """
    import re as _re
    s = _re.sub(r"\s+", "", (site or "").strip().lower())
    if s == "tmdb":
        m = _re.search(r'/person/(\d+)', url)
        store_val = m.group(1) if m else (url.strip() or None)
        col = "match_tmdb_id"
    else:
        col_map = {
            "iafd": "match_iafd_url",
            "freeones": "match_freeones_url",
            "coomer": "match_coomer_url",
            "javdatabase": "match_javdatabase_url",
        }
        col = col_map.get(s)
        if not col:
            raise ValueError(
                "site must be tmdb, iafd, freeones, coomer, or javdatabase"
            )
        store_val = url.strip() or None
    now = datetime.now(timezone.utc).isoformat()
    with get_conn() as conn:
        conn.execute(
            f"UPDATE favourite_entities SET {col} = ?, updated_at = ? WHERE id = ?",
            (store_val, now, row_id),
        )
        conn.commit()


def favourite_studios_with_tpdb_ids() -> list[dict]:
    """Studio rows in the Favourites index with a TPDB site id (for scenes feed)."""
    with get_conn() as conn:
        cur = conn.execute(
            """
            SELECT kind, folder_name, match_tpdb_id
            FROM favourite_entities
            WHERE kind = 'studio'
              AND is_monitored = 1
              AND match_tpdb_id IS NOT NULL
              AND trim(COALESCE(match_tpdb_id, '')) != ''
            """
        )
        return [dict(r) for r in cur.fetchall()]


def favourite_starred_with_tpdb_ids() -> list[dict]:
    """Heart-starred performer/studio rows with a TPDB id (for scenes feed)."""
    with get_conn() as conn:
        cur = conn.execute(
            """
            SELECT kind, folder_name, match_tpdb_id
            FROM favourite_entities
            WHERE COALESCE(is_favourite, 0) = 1
              AND is_monitored = 1
              AND match_tpdb_id IS NOT NULL
              AND trim(COALESCE(match_tpdb_id, '')) != ''
              AND kind IN ('performer', 'studio')
            """
        )
        return [dict(r) for r in cur.fetchall()]


def favourite_delete_missing_paths(valid_paths: set[str]) -> int:
    """Remove index rows whose folders no longer exist (optional cleanup)."""
    with get_conn() as conn:
        rows = conn.execute("SELECT id, path FROM favourite_entities").fetchall()
        removed = 0
        for r in rows:
            if r["path"] not in valid_paths:
                conn.execute("DELETE FROM favourite_entities WHERE id = ?", (r["id"],))
                removed += 1
        conn.commit()
        return removed


def favourite_find_performer_folders_by_crosswalk(
    tpdb_id: str | None,
    stash_id: str | None,
    fans_id: str | None,
    javstash_id: str | None = None,
) -> list[dict]:
    """Resolve library folder via entity index (Favourites DB table) by TPDB / StashDB / FansDB / JAVStash performer id.

    Also matches group folders (is_group=1) where the requested ID appears in
    group_ids_json under its source key.
    """
    tid = (tpdb_id or "").strip()
    sid = (stash_id or "").strip()
    fid = (fans_id or "").strip()
    jid = (javstash_id or "").strip()
    if not (tid or sid or fid or jid):
        return []
    import re
    uuid_pattern = re.compile(r"[0-9a-fA-F]{8}(?:-[0-9a-fA-F]{4}){3}-[0-9a-fA-F]{12}")
    sources = (
        ("tpdb", "match_tpdb_id", tid), ("stashdb", "match_stashdb_id", sid),
        ("fansdb", "match_fansdb_id", fid), ("javstash", "match_javstash_id", jid),
    )
    parts, args = [], []
    for _, column, identity in sources:
        if identity:
            collation = " COLLATE NOCASE" if uuid_pattern.fullmatch(identity) else ""
            parts.append(f"trim(COALESCE({column},'')){collation} = ?")
            args.append(identity)
    where = " OR ".join(parts)
    with get_conn() as conn:
        # Pull the weighting + is_group flag alongside path/folder_name so
        # the scene-filing router can both score and detect group folders
        # without a second query per performer.
        rows = conn.execute(
            f"SELECT id, path, folder_name, is_favourite, weight, is_group, group_ids_json "
            f"FROM favourite_entities "
            f"WHERE kind = 'performer' AND ({where}) ORDER BY id",
            args,
        ).fetchall()
        result = {row["id"]: dict(row) for row in rows}
        # Fallback: group folders with additional linked IDs in group_ids_json
        group_rows = conn.execute(
            "SELECT id, path, folder_name, is_favourite, weight, group_ids_json "
            "FROM favourite_entities "
            "WHERE kind = 'performer' AND is_group = 1 AND group_ids_json IS NOT NULL AND group_ids_json != ''"
        ).fetchall()
        for gr in group_rows:
            try:
                data = json.loads(gr["group_ids_json"] or "{}") or {}
            except Exception:
                continue
            if not isinstance(data, dict):
                continue
            def matches(source, identity):
                entries = data.get(source)
                if not identity or not isinstance(entries, list):
                    return False
                linked_ids = (_entry_id(entry) for entry in entries)
                if uuid_pattern.fullmatch(identity):
                    return any(link.lower() == identity.lower() for link in linked_ids)
                return identity in linked_ids

            if any(matches(source, identity) for source, _, identity in sources):
                result[gr["id"]] = {
                    "id": gr["id"],
                    "path": gr["path"],
                    "folder_name": gr["folder_name"],
                    "is_favourite": gr["is_favourite"],
                    "weight": gr["weight"],
                    "is_group": 1,
                    "group_ids_json": gr["group_ids_json"],
                }
        return list(result.values())

def favourite_find_performer_folder_by_crosswalk(tpdb_id, stash_id, fans_id, javstash_id=None):
    """Compatibility wrapper for callers requiring one indexed record."""
    rows = favourite_find_performer_folders_by_crosswalk(tpdb_id, stash_id, fans_id, javstash_id)
    return rows[0] if rows else None



def favourite_find_studio_folder_by_crosswalk(
    tpdb_id: str | None,
    stash_id: str | None,
    fans_id: str | None,
) -> dict | None:
    """Resolve Series library folder via entity index by site/studio ids.

    Also matches studio folders carrying additional crosswalk IDs in
    ``group_ids_json`` (set via the studio popup's "Link other studios"
    flow). This is what lets a scene from a sibling network (e.g.
    "ManyVids: 2 Drops") file under the master folder ("Pure Mature")
    without a name match — the master row knows the sibling's TPDB id
    and short-circuits straight to the canonical path.
    """
    tid = (tpdb_id or "").strip()
    sid = (stash_id or "").strip()
    fid = (fans_id or "").strip()
    if not (tid or sid or fid):
        return None
    parts: list[str] = []
    args: list[str] = []
    if tid:
        parts.append("trim(COALESCE(match_tpdb_id,'')) = ?")
        args.append(tid)
    if sid:
        parts.append("trim(COALESCE(match_stashdb_id,'')) = ?")
        args.append(sid)
    if fid:
        parts.append("trim(COALESCE(match_fansdb_id,'')) = ?")
        args.append(fid)
    if not parts:
        return None
    where = " OR ".join(parts)
    with get_conn() as conn:
        row = conn.execute(
            f"SELECT id, path, folder_name FROM favourite_entities WHERE kind = 'studio' AND ({where}) LIMIT 1",
            args,
        ).fetchone()
        if row:
            return dict(row)
        # Fallback: studio folders with additional linked IDs in
        # group_ids_json. Mirrors the performer-side fallback at
        # favourite_find_performer_folder_by_crosswalk.
        group_rows = conn.execute(
            "SELECT id, path, folder_name, group_ids_json "
            "FROM favourite_entities "
            "WHERE kind = 'studio' AND group_ids_json IS NOT NULL AND group_ids_json != ''"
        ).fetchall()
        # Entries in each source list may be plain strings (legacy /
        # performer-style) OR ``{id, name, image}`` dicts (the studio
        # popup's rich shape). _ids extracts the comparable string id
        # from either.
        def _ids(lst):
            out: list[str] = []
            for x in (lst or []):
                if isinstance(x, dict):
                    v = str(x.get("id") or "").strip()
                elif isinstance(x, str):
                    v = x.strip()
                else:
                    v = ""
                if v:
                    out.append(v)
            return out

        for gr in group_rows:
            try:
                data = json.loads(gr["group_ids_json"] or "{}") or {}
            except Exception:
                continue
            if not isinstance(data, dict):
                continue
            if (
                (tid and tid in _ids(data.get("tpdb")))
                or (sid and sid in _ids(data.get("stashdb")))
                or (fid and fid in _ids(data.get("fansdb")))
            ):
                return {
                    "id": gr["id"],
                    "path": gr["path"],
                    "folder_name": gr["folder_name"],
                    "group_ids_json": gr["group_ids_json"],
                    "_hit_via": "group_ids_json",
                }
        return None


# --- Processed files ---

def upsert_file(filename: str, scope: str | None = None) -> int:
    fst, fex = _filename_stem_ext(filename)
    with get_conn() as conn:
        # 1) Prefer exact filename match (current behavior target).
        cur = conn.execute(
            "SELECT id, filename, status FROM processed_files WHERE filename = ? LIMIT 1",
            (filename,),
        )
        row = cur.fetchone()
        # 2) Legacy fallback: older rows may have filename saved as stem only.
        if not row:
            cur = conn.execute(
                """
                SELECT id, filename, status
                FROM processed_files
                WHERE filename = ?
                LIMIT 1
                """,
                (fst,),
            )
            row = cur.fetchone()
        if row and row['status'] == 'removed':
            # A newly admitted file at a previously removed path is a new asset.
            # The old asset and recovery manifest remain independent of this row.
            old_key = row['filename']
            conn.execute('DELETE FROM processed_files WHERE id=?', (row['id'],))
            for table in ('queue_suggestions', 'queue_suggestion_rejects', 'queue_suggestion_attempts'):
                conn.execute(f'DELETE FROM {table} WHERE filename=?', (old_key,))
            row = None
        if row:
            rid = int(row["id"])
            stored = (row["filename"] or "").strip()
            if stored != filename:
                conn.execute(
                    """
                    UPDATE processed_files
                    SET filename = ?, filename_stem = ?, filename_ext = ?,
                        parsed_meta_json = NULL,
                        guess_studio = NULL, guess_performers = NULL,
                        guess_lib_gen = NULL,
                        perf_resolver_json = NULL
                    WHERE id = ?
                    """,
                    (filename, fst, fex, rid),
                )
            if scope is not None:
                conn.execute(
                    "UPDATE processed_files SET scope = ? WHERE id = ?",
                    (scope, rid),
                )
            conn.commit()
            return rid
        cur = conn.execute(
            """
            INSERT INTO processed_files (filename, filename_stem, filename_ext, status, scope)
            VALUES (?, ?, ?, 'pending', ?)
            """,
            (filename, fst, fex, scope),
        )
        conn.commit()
        return cur.lastrowid


def get_parsed_meta(filename: str) -> dict | None:
    """Return the cached filename-parser blob for a queue file, or None.

    The queue snapshot builder writes this after running ``parse_filename``
    so subsequent reads (manual-search modal open, scene-search modal
    pre-fill, /api/parse/filename) are zero-cost.
    """
    fst, _ = _filename_stem_ext(filename)
    with get_conn() as conn:
        row = conn.execute(
            "SELECT parsed_meta_json FROM processed_files "
            "WHERE (filename = ? OR filename = ?) "
            "AND parsed_meta_json IS NOT NULL AND parsed_meta_json != '' "
            "LIMIT 1",
            (filename, fst),
        ).fetchone()
        if not row or not row["parsed_meta_json"]:
            return None
        try:
            data = json.loads(row["parsed_meta_json"])
            return data if isinstance(data, dict) else None
        except Exception:
            return None


def _write_derived_file_cache(sql: str, parameters: tuple) -> None:
    """Rebuildable cache data need not fsync every row on NAS storage.

    Keep the default FULL policy for imports, edits and recovery records.
    Never change durability inside a caller's existing transaction.
    """
    conn = get_conn()
    if conn.in_transaction:
        conn.execute(sql, parameters)
        return
    previous = int(conn.execute("PRAGMA synchronous").fetchone()[0])
    try:
        conn.execute("PRAGMA synchronous=NORMAL")
        with conn:
            conn.execute(sql, parameters)
    finally:
        conn.execute(f"PRAGMA synchronous={previous}")


def set_parsed_meta(filename: str, meta: dict) -> None:
    """Persist the filename-parser output. Upserts a row if needed so
    a fresh file can be parsed before the pipeline runs."""
    if not filename:
        return
    payload = json.dumps(meta) if isinstance(meta, dict) else None
    if payload is None:
        return
    upsert_file(filename)
    _write_derived_file_cache(
        "UPDATE processed_files SET parsed_meta_json = ? WHERE filename = ?",
        (payload, filename),
    )



def library_match_generation() -> str:
    """Return a token describing the current state of the library-match
    inputs (favourite_entities.performer + .studio rows, and studio_logos).

    Composite of ``MAX(updated_at)`` and ``COUNT(*)`` on each source —
    any INSERT/UPDATE/DELETE on any of them shifts at least one component,
    which invalidates cached guesses stored on ``processed_files`` rows.
    Cheaper than instrumenting every write path (there are 20+ favourite
    UPDATE sites) and self-correcting for DELETEs (which don't touch
    ``updated_at`` but do drop the row count).
    """
    with get_conn() as conn:
        fav_p = conn.execute(
            "SELECT MAX(updated_at) AS m, COUNT(*) AS n "
            "FROM favourite_entities WHERE kind = 'performer'"
        ).fetchone()
        fav_s = conn.execute(
            "SELECT MAX(updated_at) AS m, COUNT(*) AS n "
            "FROM favourite_entities WHERE kind = 'studio'"
        ).fetchone()
        stu = conn.execute(
            "SELECT MAX(last_fetched_at) AS m, COUNT(*) AS n "
            "FROM studio_logos WHERE logo_path IS NOT NULL"
        ).fetchone()
    return "exact-path-names-v6:{}:{}:{}:{}:{}:{}".format(
        (fav_p["m"] if fav_p else "") or "",
        (fav_p["n"] if fav_p else 0) or 0,
        (fav_s["m"] if fav_s else "") or "",
        (fav_s["n"] if fav_s else 0) or 0,
        (stu["m"] if stu else "") or "",
        (stu["n"] if stu else 0) or 0,
    )


def processed_files_set_guess(
    filename: str,
    studio: str,
    performers: str,
    lib_gen: str,
) -> None:
    """Persist the library-match guess (studio + performers) on the
    processed_files row so the queue snapshot builder can reuse it on
    the next rebuild instead of re-tokenising the filename against
    every library performer.

    Upserts the row (via ``upsert_file``) so files that haven't been
    through the pipeline yet still get a durable cache entry.
    ``lib_gen`` is the value of ``library_match_generation()`` at the
    time the guess was computed — the snapshot builder re-computes the
    guess whenever the stored token no longer matches the current one.
    """
    if not filename:
        return
    upsert_file(filename)
    _write_derived_file_cache(
        "UPDATE processed_files "
        "SET guess_studio = ?, guess_performers = ?, guess_lib_gen = ? "
        "WHERE filename = ?",
        (studio or "", performers or "", lib_gen or "", filename),
    )



def processed_files_set_resolver_json(filename: str, payload: str) -> None:
    """Persist the performer-resolver output blob (headshot URLs +
    dropped-by-filename + in/missing-in-library breakdown) on the row.

    Same shape as ``processed_files_set_guess`` — upserts so pending /
    untracked files still get a durable cache entry. Payload validity
    is a caller responsibility (must be a JSON string carrying its own
    ``gen`` + ``perf_hash`` fields the reader compares against current
    library state before trusting it).
    """
    if not filename:
        return
    upsert_file(filename)
    _write_derived_file_cache(
        "UPDATE processed_files SET perf_resolver_json = ? WHERE filename = ?",
        (payload or "", filename),
    )



def favourite_touch(row_id: int) -> None:
    """Bump ``updated_at`` on a favourite_entities row without changing
    any other columns.

    Used by side-channel writes that mutate a performer's derived state
    (IAFD meta refresh, headshot re-download) but don't touch any of
    the columns that already refresh ``updated_at`` on write. Shifts
    ``library_match_generation()`` so queue-snapshot resolver caches
    invalidate on next rebuild — otherwise a fresh IAFD scrape would
    leave the previous cache-busted URL wired into cached headshots
    with no way to knock it loose short of a real library edit.
    """
    try:
        rid = int(row_id)
    except (TypeError, ValueError):
        return
    if rid <= 0:
        return
    with get_conn() as conn:
        conn.execute(
            "UPDATE favourite_entities SET updated_at = ? WHERE id = ?",
            (datetime.now().isoformat(timespec="seconds"), rid),
        )
        conn.commit()


def processed_files_map_by_filename(limit: int = 10000) -> dict[str, dict]:
    """Return ``{filename: row_dict}`` for all processed_files rows
    regardless of status.

    ``get_history`` filters out ``status = 'pending'`` because /history
    only surfaces post-pipeline rows, but the queue snapshot builder
    also needs pending rows so it can read the cached
    ``guess_studio`` / ``guess_performers`` / ``guess_lib_gen`` for
    files still waiting to be filed.
    """
    with get_conn() as conn:
        cur = conn.execute(
            "SELECT * FROM processed_files ORDER BY processed_at DESC LIMIT ?",
            (limit,),
        )
        return {r["filename"]: dict(r) for r in cur.fetchall()}


def media_file_signature(video: Path) -> str:
    st = Path(video).stat()
    return json.dumps([st.st_dev, st.st_ino, st.st_size, st.st_mtime_ns, st.st_ctime_ns])


def validate_media_cache(filename: str, video: Path) -> str:
    """Reuse analysis across renames; invalidate on identity/size/mtime changes.

    Keep the full signature for in-flight mutation checks. Only cache reuse
    ignores ctime: renaming or chmod changes it without changing video bytes.
    Existing five-element signatures remain compatible without a rehash.
    """
    signature = media_file_signature(video)
    current = json.loads(signature)
    with get_conn() as conn:
        row = conn.execute('SELECT media_signature FROM processed_files WHERE filename=?', (filename,)).fetchone()
        if row is not None:
            try:
                previous = json.loads(row[0])
            except (ValueError, TypeError):
                previous = None
            reusable = isinstance(previous, list) and len(previous) == 5 and previous[:4] == current[:4]
            if reusable:
                if row[0] != signature:
                    conn.execute('UPDATE processed_files SET media_signature=? WHERE filename=?', (signature, filename))
            else:
                conn.execute(
                    "UPDATE processed_files SET pipeline_match_json=NULL, phash=NULL, media_duration=NULL, media_size_bytes=NULL, media_codec=NULL, media_width=NULL, media_height=NULL, media_signature=? WHERE filename=?",
                    (signature, filename),
                )
        conn.commit()
    return signature


def get_phash(filename: str) -> str | None:
    """Return cached phash for a filename, or None if not yet computed."""
    fst, _ = _filename_stem_ext(filename)
    with get_conn() as conn:
        row = conn.execute(
            """
            SELECT phash FROM processed_files
            WHERE (filename = ? OR filename = ?) AND phash IS NOT NULL
            """,
            (filename, fst),
        ).fetchone()
        return row["phash"] if row else None


def processed_file_set_phash(filename: str, phash: str) -> int:
    """Set ``phash`` on all processed_files rows matching ``filename``.

    Unlike ``update_file`` this touches only the phash column — no status
    change, no ``processed_at`` bump — so the rehash-on-boot job (see
    ``_stash_compat_phash_rebuild`` in main.py) can refresh a row's
    fingerprint without pretending the file was just re-processed.
    Returns the number of rows updated.
    """
    ph = (phash or "").strip().lower()
    if not ph:
        return 0
    fst, _ = _filename_stem_ext(filename)
    with get_conn() as conn:
        cur = conn.execute(
            "UPDATE processed_files SET phash = ? WHERE filename = ? OR filename = ?",
            (ph, filename, fst),
        )
        conn.commit()
        return cur.rowcount or 0


def get_media_duration(filename: str) -> int | None:
    """Return cached duration for a filename, or None."""
    fst, _ = _filename_stem_ext(filename)
    with get_conn() as conn:
        row = conn.execute(
            "SELECT media_duration FROM processed_files WHERE (filename = ? OR filename = ?)",
            (filename, fst),
        ).fetchone()
        return row["media_duration"] if row else None


def get_file_scope(filename: str) -> str | None:
    """Return the import scope for a queued file ('scene' | 'vice'), or None."""
    fst, _ = _filename_stem_ext(filename)
    with get_conn() as conn:
        row = conn.execute(
            "SELECT scope FROM processed_files WHERE (filename = ? OR filename = ?) LIMIT 1",
            (filename, fst),
        ).fetchone()
        return (row["scope"] if row and row["scope"] else None)


def rename_file(old_filename: str, new_filename: str) -> bool:
    """Rekey a processed_files row after the video moves within source_dir
    (e.g. queue root → performer/studio subfolder). Also migrates the
    filename-keyed side tables (queue_suggestions, queue_suggestion_rejects)
    so previously-rejected candidates stay rejected under the new path.
    Returns True if a processed_files row was updated. No-op when old ==
    new, when no row matches the old key, or when a row already exists
    under new_filename."""
    if not old_filename or not new_filename or old_filename == new_filename:
        return False
    old_stem, _ = _filename_stem_ext(old_filename)
    new_stem, new_ext = _filename_stem_ext(new_filename)
    with get_conn() as conn:
        existing = conn.execute(
            "SELECT id FROM processed_files WHERE filename = ? LIMIT 1",
            (new_filename,),
        ).fetchone()
        if existing:
            return False
        row = conn.execute(
            "SELECT id FROM processed_files WHERE filename = ? OR filename = ? LIMIT 1",
            (old_filename, old_stem),
        ).fetchone()
        if not row:
            return False
        conn.execute(
            "UPDATE processed_files SET filename = ?, filename_stem = ?, filename_ext = ?, "
            "parsed_meta_json=NULL, guess_studio=NULL, guess_performers=NULL, "
            "guess_lib_gen=NULL, perf_resolver_json=NULL WHERE id = ?",
            (new_filename, new_stem, new_ext, int(row["id"])),
        )
        # Migrate side tables keyed by filename so per-file state (cached
        # suggestion candidates, rejection log) follows the row. Rejects
        # in particular must survive the rename — otherwise a rejected
        # candidate re-surfaces after the queue's auto-group move.
        for table in ("queue_suggestions", "queue_suggestion_rejects", "queue_suggestion_attempts"):
            try:
                conn.execute(
                    f"UPDATE OR IGNORE {table} SET filename = ? WHERE filename = ?",
                    (new_filename, old_filename),
                )
                conn.execute(
                    f"DELETE FROM {table} WHERE filename = ?",
                    (old_filename,),
                )
            except sqlite3.OperationalError:
                continue
        conn.commit()
        return True


def update_file(filename, status, phash=None, match_source=None, match_title=None,
                match_studio=None, match_date=None, performers=None,
                destination=None, error=None, match_external_id=None, media_duration=None):
    fst, _ = _filename_stem_ext(filename)
    fields = {"status": status, "processed_at": datetime.now().isoformat(timespec="seconds")}
    # Match the movie updater: each status write carries its current error,
    # rather than retaining an obsolete failure from an earlier attempt.
    fields["error"] = error
    for k, v in [("phash", phash), ("match_source", match_source),
                 ("match_title", match_title), ("match_studio", match_studio),
                 ("match_date", match_date), ("performers", performers),
                 ("destination", destination), ("error", error),
                 ("match_external_id", match_external_id),
                 ("media_duration", media_duration)]:
        if v is not None:
            fields[k] = v
    if destination is not None:
        d = (destination or "").strip()
        if d:
            b, e = _path_base_ext(d)
            fields["destination_base"] = b
            fields["destination_ext"] = e
        else:
            fields["destination_base"] = None
            fields["destination_ext"] = None
    set_clause = ", ".join(f"{k} = ?" for k in fields)
    values = list(fields.values())
    with get_conn() as conn:
        row = conn.execute(
            "SELECT id FROM processed_files WHERE filename = ? OR filename = ? LIMIT 1",
            (filename, fst),
        ).fetchone()
        if not row:
            return
        conn.execute(
            f"UPDATE processed_files SET {set_clause} WHERE id = ?",
            values + [int(row["id"])],
        )
        conn.commit()


def get_history(limit: int = 200) -> list[dict]:
    with get_conn() as conn:
        cur = conn.execute(
            "SELECT * FROM processed_files WHERE status != 'pending' ORDER BY processed_at DESC LIMIT ?",
            (limit,)
        )
        return [dict(r) for r in cur.fetchall()]


def get_history_by_filename(filename: str) -> dict | None:
    """Direct-index lookup instead of get_history(10000) + linear scan.
    Uses idx_filename on processed_files. Returns the most recent
    non-pending row for the filename or None."""
    with get_conn() as conn:
        row = conn.execute(
            "SELECT * FROM processed_files "
            "WHERE filename = ? AND status != 'pending' "
            "ORDER BY processed_at DESC LIMIT 1",
            (filename,),
        ).fetchone()
        return dict(row) if row else None


# ---------------------------------------------------------------------------
# Movie history
# ---------------------------------------------------------------------------

def rename_movie(old_filename: str, new_filename: str) -> bool:
    """Rekey a processed_movies row after the movie file was renamed
    on disk (e.g. release-junk cleanup at pipeline-fire time). Returns
    True if a row was updated. Silently no-op when old == new, when
    the row doesn't exist, or when the new key already has a row."""
    if not old_filename or not new_filename or old_filename == new_filename:
        return False
    with get_conn() as conn:
        existing = conn.execute(
            "SELECT id FROM processed_movies WHERE filename = ? LIMIT 1",
            (new_filename,),
        ).fetchone()
        if existing:
            return False
        row = conn.execute(
            "SELECT id FROM processed_movies WHERE filename = ? LIMIT 1",
            (old_filename,),
        ).fetchone()
        if not row:
            return False
        conn.execute(
            "UPDATE processed_movies SET filename = ? WHERE id = ?",
            (new_filename, int(row["id"])),
        )
        conn.commit()
        return True


def upsert_movie(filename: str) -> int:
    with get_conn() as conn:
        cur = conn.execute("SELECT id, status FROM processed_movies WHERE filename = ?", (filename,))
        row = cur.fetchone()
        if row and row['status'] == 'removed':
            conn.execute('DELETE FROM processed_movies WHERE id=?', (row['id'],))
            row = None
        if row:
            return row["id"]
        cur = conn.execute(
            "INSERT INTO processed_movies (filename, status) VALUES (?, 'pending')", (filename,)
        )
        conn.commit()
        return cur.lastrowid


def update_movie(filename: str, status: str, tmdb_id: str = None, tpdb_id: str = None,
                 javstash_id: str = None, match_source: str = None, title: str = None,
                 year: str = None, overview: str = None, poster_url: str = None,
                 destination: str = None, error: str = None) -> None:
    fields = {"status": status, "processed_at": datetime.now().isoformat(timespec="seconds")}
    # None clears obsolete errors; source changes must not retain another DB's ID.
    fields["error"] = error
    if match_source is not None:
        fields.update(tmdb_id=tmdb_id, tpdb_id=tpdb_id, javstash_id=javstash_id)
    for k, v in [
        ("tmdb_id", tmdb_id),
        ("tpdb_id", tpdb_id),
        ("javstash_id", javstash_id),
        ("match_source", match_source),
        ("title", title),
        ("year", year),
        ("overview", overview),
        ("poster_url", poster_url),
        ("destination", destination),
        ("error", error),
    ]:
        if v is not None:
            fields[k] = v
    set_clause = ", ".join(f"{k} = ?" for k in fields)
    values = list(fields.values()) + [filename]
    with get_conn() as conn:
        conn.execute(f"UPDATE processed_movies SET {set_clause} WHERE filename = ?", values)
        conn.commit()


def get_movie_history(limit: int = 200) -> list[dict]:
    with get_conn() as conn:
        cur = conn.execute(
            "SELECT * FROM processed_movies WHERE status != 'pending' ORDER BY processed_at DESC LIMIT ?",
            (limit,)
        )
        return [dict(r) for r in cur.fetchall()]


def get_movie_by_filename(filename: str) -> dict | None:
    with get_conn() as conn:
        row = conn.execute(
            "SELECT * FROM processed_movies WHERE filename = ?", (filename,)
        ).fetchone()
        return dict(row) if row else None


def get_movie_rows_map() -> dict[str, dict]:
    """All processed_movies rows keyed by filename (for queue UI)."""
    with get_conn() as conn:
        cur = conn.execute("SELECT * FROM processed_movies")
        return {r["filename"]: dict(r) for r in cur.fetchall()}


def get_movie_terminal_filenames() -> set[str]:
    """Explicitly skipped filenames. A reappearing filed filename is new work."""
    with get_conn() as conn:
        cur = conn.execute(
            "SELECT filename FROM processed_movies WHERE status = 'skipped'"
        )
        return {r["filename"] for r in cur.fetchall()}


def get_movie_stats() -> dict:
    with get_conn() as conn:
        cur = conn.execute("""
            SELECT
                COUNT(*) AS total,
                SUM(CASE WHEN status='filed'     THEN 1 ELSE 0 END) AS filed,
                SUM(CASE WHEN status='unmatched' THEN 1 ELSE 0 END) AS unmatched,
                SUM(CASE WHEN status='error'     THEN 1 ELSE 0 END) AS errors,
                SUM(CASE WHEN status='skipped'   THEN 1 ELSE 0 END) AS skipped,
                SUM(CASE WHEN status='no_dir'    THEN 1 ELSE 0 END) AS no_dir,
                SUM(CASE WHEN status='removed'   THEN 1 ELSE 0 END) AS removed
            FROM processed_movies WHERE status != 'pending' AND status != 'removed'
        """)
        row = dict(cur.fetchone())
    return {k: 0 if row[k] is None else row[k] for k in row}


def reconcile_movies_source(source_dir, jav_source_dir=None) -> int:
    """Remove orphan history only after checking every configured movie inbox."""
    from pathlib import Path as _Path
    roots = [_Path(str(raw)).expanduser() for raw in (source_dir, jav_source_dir) if raw and str(raw).strip()]
    if not roots:
        return 0
    # An offline inbox is not evidence that its files have been removed.
    try:
        if any(not root.is_dir() for root in roots):
            return 0
    except OSError:
        return 0
    with get_conn() as conn:
        candidates = conn.execute(
            "SELECT filename FROM processed_movies WHERE status NOT IN ('filed','removed','pending')"
        ).fetchall()
        updated = 0
        for row in candidates:
            fname = row["filename"]
            if fname.startswith("jav://"):
                if not jav_source_dir:
                    continue
                check_roots = [_Path(str(jav_source_dir)).expanduser()]
                relative = fname[len("jav://"):]
            else:
                # Legacy unscoped rows remain intact wherever their file survives.
                check_roots = roots
                relative = fname
            try:
                if any((root / relative).exists() for root in check_roots):
                    continue
            except OSError:
                continue
            conn.execute(
                "UPDATE processed_movies SET status = 'removed', processed_at = ? WHERE filename = ?",
                (datetime.now().isoformat(timespec="seconds"), fname),
            )
            updated += 1
        if updated:
            conn.commit()
    return updated


def library_scan_cache_strip(metric: str, paths) -> None:
    """Atomically remove repaired issues, preserving concurrent repairs."""
    global _settings_cache, _settings_cache_ts
    drop = set(paths)
    if not drop:
        return
    with get_conn() as conn:
        conn.execute("BEGIN IMMEDIATE")
        row = conn.execute("SELECT value FROM settings WHERE key='_library_scan_results'").fetchone()
        if not row:
            return
        results = json.loads(row["value"])
        current = results.get(metric)
        if not isinstance(current, list):
            return
        results[metric] = [p for p in current if p not in drop]
        conn.execute("UPDATE settings SET value=? WHERE key='_library_scan_results'", (json.dumps(results),))
    _settings_cache = None
    _settings_cache_ts = 0.0


def save_setting(key: str, value: str) -> None:
    global _settings_cache, _settings_cache_ts
    with get_conn() as conn:
        conn.execute("INSERT OR REPLACE INTO settings (key, value) VALUES (?, ?)", (key, value))
        conn.commit()
    _settings_cache = None
    _settings_cache_ts = 0.0


def activity_log_append(line: str) -> None:
    if line is None:
        return
    s = str(line)
    if not s.strip():
        return
    now = datetime.now(timezone.utc).isoformat(timespec="seconds")
    with get_conn() as conn:
        conn.execute(
            "INSERT INTO activity_log (created_at, line) VALUES (?, ?)",
            (now, s),
        )
        conn.commit()


def activity_log_append_batch(lines: list[str]) -> None:
    if not lines:
        return
    now = datetime.now(timezone.utc).isoformat(timespec="seconds")
    with get_conn() as conn:
        conn.executemany(
            "INSERT INTO activity_log (created_at, line) VALUES (?, ?)",
            [(now, str(l)) for l in lines if l and str(l).strip()],
        )
        conn.commit()


def activity_log_fetch(*, limit: int = 5000, offset: int = 0, q: str = "") -> list[dict]:
    lim = max(1, min(int(limit), 50_000))
    off = max(0, int(offset))
    qstr = (q or "").strip()
    with get_conn() as conn:
        if qstr:
            # Case-insensitive substring filter at the SQL layer so the
            # frontend's offset/limit pagination tracks the filtered
            # count, not the unfiltered total. Without this, a filter
            # whose first matches sit on page 4 leaves pages 1-3 looking
            # empty even though the matches exist further down.
            cur = conn.execute(
                """
                SELECT id, created_at, line FROM activity_log
                WHERE line LIKE ? ESCAPE '\\' COLLATE NOCASE
                ORDER BY id DESC
                LIMIT ? OFFSET ?
                """,
                (f"%{_sql_like_escape(qstr)}%", lim, off),
            )
        else:
            cur = conn.execute(
                """
                SELECT id, created_at, line FROM activity_log
                ORDER BY id DESC
                LIMIT ? OFFSET ?
                """,
                (lim, off),
            )
        rows = [dict(r) for r in cur.fetchall()]
    rows.reverse()
    return rows


def activity_log_iter_all(*, q: str = ""):
    """Yield every activity-log row in chronological order (oldest →
    newest) as ``(created_at, line)`` tuples. Optional substring
    filter mirrors ``activity_log_fetch``. Used by the log-download
    endpoint so a multi-megabyte history can stream without pinning
    memory — sqlite3 cursors already iterate lazily, no manual chunking
    needed."""
    qstr = (q or "").strip()
    with get_conn() as conn:
        if qstr:
            cur = conn.execute(
                """
                SELECT created_at, line FROM activity_log
                WHERE line LIKE ? ESCAPE '\\' COLLATE NOCASE
                ORDER BY id ASC
                """,
                (f"%{_sql_like_escape(qstr)}%",),
            )
        else:
            cur = conn.execute(
                "SELECT created_at, line FROM activity_log ORDER BY id ASC"
            )
        for r in cur:
            yield (r["created_at"] or "", r["line"] or "")


def activity_log_count(*, q: str = "") -> int:
    qstr = (q or "").strip()
    with get_conn() as conn:
        if qstr:
            row = conn.execute(
                "SELECT COUNT(*) AS cnt FROM activity_log "
                "WHERE line LIKE ? ESCAPE '\\' COLLATE NOCASE",
                (f"%{_sql_like_escape(qstr)}%",),
            ).fetchone()
        else:
            row = conn.execute("SELECT COUNT(*) AS cnt FROM activity_log").fetchone()
        return int(row["cnt"]) if row else 0


def _sql_like_escape(s: str) -> str:
    """Escape SQL LIKE wildcards so a user-typed `%` or `_` filters
    literally instead of acting as a wildcard. Backslash itself is
    escaped first so the doubling-up doesn't turn into `\\\\`."""
    return s.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")


def activity_log_clear() -> None:
    with get_conn() as conn:
        conn.execute("DELETE FROM activity_log")
        conn.commit()


def activity_log_prune(retention_days: int) -> int:
    """Delete log lines older than retention_days. Returns rows removed."""
    d = int(retention_days)
    if d <= 0:
        return 0
    cutoff = (datetime.now(timezone.utc) - timedelta(days=d)).isoformat(timespec="seconds")
    with get_conn() as conn:
        cur = conn.execute("DELETE FROM activity_log WHERE created_at < ?", (cutoff,))
        conn.commit()
        return int(cur.rowcount or 0)


def download_failure_observe(identity: str, status: str, message: str) -> bool:
    """Persist dedup separately from dismissible alerts, atomically."""
    with get_conn() as conn:
        conn.execute("CREATE TABLE IF NOT EXISTS download_failure_seen (identity TEXT PRIMARY KEY, status TEXT NOT NULL)")
        conn.execute("CREATE TABLE IF NOT EXISTS download_failure_notification (identity TEXT NOT NULL, notification_id INTEGER NOT NULL, PRIMARY KEY(identity, notification_id))")
        # Attach alerts created before linkage was introduced on their next observation.
        if message:
            conn.execute("INSERT OR IGNORE INTO download_failure_notification SELECT ?, id FROM app_notifications WHERE message=? ORDER BY id DESC LIMIT 1", (identity, message[:2000]))
        if not status:
            conn.execute("DELETE FROM app_notifications WHERE id IN (SELECT notification_id FROM download_failure_notification WHERE identity=?)", (identity,))
            conn.execute("DELETE FROM download_failure_notification WHERE identity=?", (identity,))
        previous = conn.execute("SELECT status FROM download_failure_seen WHERE identity=?", (identity,)).fetchone()
        if (previous is None and not status) or (previous is not None and previous[0] == status):
            return False
        if not status:
            conn.execute("DELETE FROM download_failure_seen WHERE identity=?", (identity,))
            return False
        cur = conn.execute("INSERT INTO download_failure_seen VALUES (?,?) ON CONFLICT(identity) DO UPDATE SET status=excluded.status WHERE status != excluded.status", (identity, status))
        if not cur.rowcount:
            return False
        now = datetime.now(timezone.utc)
        notification = conn.execute("INSERT INTO app_notifications(created_at,kind,message,expires_at) VALUES (?,?,?,?)", (now.isoformat(timespec="seconds"), "error", message[:2000], (now + timedelta(days=1)).isoformat(timespec="seconds")))
        conn.execute("INSERT OR REPLACE INTO download_failure_notification VALUES (?,?)", (identity, notification.lastrowid))
        return True


def notification_add(kind: str, message: str, ttl_seconds: int = 300) -> int | None:
    """Ephemeral UI notification (header strip). Returns new id or None."""
    msg = (message or "").strip()
    if not msg:
        return None
    k = (kind or "info").strip()[:32] or "info"
    now = datetime.now(timezone.utc)
    exp = now + timedelta(seconds=max(30, int(ttl_seconds)))
    with get_conn() as conn:
        cur = conn.execute(
            """
            INSERT INTO app_notifications (created_at, kind, message, expires_at)
            VALUES (?, ?, ?, ?)
            """,
            (
                now.isoformat(timespec="seconds"),
                k,
                msg[:2000],
                exp.isoformat(timespec="seconds"),
            ),
        )
        conn.commit()
        return int(cur.lastrowid) if cur.lastrowid else None


def notifications_fetch_active(*, limit: int = 10) -> list[dict]:
    now = datetime.now(timezone.utc).isoformat(timespec="seconds")
    lim = max(1, min(int(limit), 50))
    with get_conn() as conn:
        cur = conn.execute(
            """
            SELECT id, created_at, kind, message, expires_at
            FROM app_notifications
            WHERE expires_at > ?
            ORDER BY id DESC
            LIMIT ?
            """,
            (now, lim),
        )
        return [dict(r) for r in cur.fetchall()]


def notifications_delete_expired() -> int:
    now = datetime.now(timezone.utc).isoformat(timespec="seconds")
    with get_conn() as conn:
        cur = conn.execute("DELETE FROM app_notifications WHERE expires_at < ?", (now,))
        conn.commit()
        return int(cur.rowcount or 0)


def notification_dismiss(notification_id: int) -> bool:
    with get_conn() as conn:
        cur = conn.execute(
            "DELETE FROM app_notifications WHERE id = ?",
            (int(notification_id),),
        )
        conn.commit()
        return (cur.rowcount or 0) > 0


def get_retry_files(*, daily=False) -> list[str]:
    """Return filenames of all non-filed, non-removed records.

    Includes ``pending`` so files that crashed mid-pipeline (row created
    at ``upsert_file`` but never advanced to ``processing``) get swept
    on the retry cadence instead of sitting forever with no phash and
    no fingerprint icon on the queue — Watchdog won't re-fire on them
    (no new create event) and the poll-fallback in ``_check_pending_files``
    skips rows that already exist in history. Stale processing rows are
    included, but active work and pending manual actions are left alone.
    """
    with get_conn() as conn:
        cur = conn.execute(
            """SELECT filename FROM processed_files
               WHERE status IN ('unmatched', 'no_dir', 'error', 'pending', 'processing')
                 AND NOT EXISTS (
                   SELECT 1 FROM file_assets a JOIN queue_changes q ON q.file_id=a.id
                   WHERE a.queue_table='processed_files' AND a.queue_id=processed_files.id
                     AND (q.running_revision IS NOT NULL OR q.state='cancelled' OR (q.state IN ('blocked','failed') AND q.action='process' AND (json_extract(q.desired_json,'$._review_required')=1 OR COALESCE(json_extract(q.desired_json,'$.operation'),'') NOT IN ('match_and_file','suggestions'))) OR q.state IN ('pending','running','draft','blocked','failed') AND q.action != 'process')
                 )
                 AND (?=0 OR NOT EXISTS (
                   SELECT 1 FROM file_assets a JOIN video_match_steps v ON v.file_id=a.id
                   WHERE a.queue_table='processed_files' AND a.queue_id=processed_files.id
                     AND v.stage LIKE 'fingerprint:%' AND v.updated_at>?
                 ))
               ORDER BY processed_at ASC""", (int(daily), time.time()-86400)
        )
        return [r["filename"] for r in cur.fetchall()]


def processed_files_purge_source_orphans(present_filenames: set[str]) -> int:
    """Delete processed_files rows whose source file is no longer
    present in source_dir.

    Targets only **unfiled** rows — `status` in
    ``('unmatched', 'no_dir', 'error', 'removed', 'pending')``. Filed
    rows are preserved because they carry the on-disk destination + a
    permanent history of where each scene landed.

    ``present_filenames`` is the set of basenames currently sitting in
    ``source_dir``. Any unfiled row whose ``filename`` isn't in this
    set is deleted. Returns the row count.

    Called from ``_build_queue_snapshot`` after the filesystem walk so
    orphan rows can't drift the queue counters (Errors / No Dir /
    Unmatched tiles read from SQL when the queue payload hasn't loaded
    yet, and a stale "1 error" with no clickable file is confusing).
    """
    targets = ("unmatched", "no_dir", "error", "removed", "pending")
    placeholders = ", ".join("?" * len(targets))
    with get_conn() as conn:
        # Fetch all candidate orphans first so we can diff against the
        # caller-supplied present-set in Python — SQLite has no native
        # set-difference operator and bundling thousands of filenames
        # into a NOT IN clause runs into the variable-binding cap on
        # very large queues.
        rows = conn.execute(
            f"SELECT id, filename FROM processed_files "
            f"WHERE status IN ({placeholders})",
            targets,
        ).fetchall()
        to_delete = [int(r["id"]) for r in rows
                     if (r["filename"] or "") not in present_filenames]
        if not to_delete:
            return 0
        # Chunk the DELETE so an enormous orphan backlog (e.g. queue
        # used to have 50k files, all removed) doesn't blow past
        # SQLite's parameter limit either.
        deleted = 0
        for i in range(0, len(to_delete), 500):
            chunk = to_delete[i:i + 500]
            ph = ", ".join("?" * len(chunk))
            cur = conn.execute(
                f"DELETE FROM processed_files WHERE id IN ({ph})",
                chunk,
            )
            deleted += cur.rowcount or 0
        conn.commit()
        return deleted


VALID_SORT_COLS = {"processed_at", "match_studio", "match_date", "filename", "match_title", "performers"}
VALID_SORT_DIRS = {"ASC", "DESC"}

def get_history_paged(status: str = None, page: int = 1, per_page: int = 20,
                      sort_by: str = "processed_at", sort_dir: str = "DESC",
                      filter_text: str = None) -> dict:
    sort_by  = sort_by  if sort_by  in VALID_SORT_COLS else "processed_at"
    sort_dir = sort_dir if sort_dir in VALID_SORT_DIRS else "DESC"
    order    = f"{sort_by} {sort_dir}"
    offset   = (page - 1) * per_page

    # Build WHERE clause
    conditions = ["status != 'pending'"]
    params = []
    if status:
        conditions = [f"status = ?"]
        params.append(status)
    if filter_text:
        like = f"%{filter_text}%"
        conditions.append(
            "(filename LIKE ? OR match_title LIKE ? OR match_studio LIKE ? OR performers LIKE ?)"
        )
        params.extend([like, like, like, like])

    where = "WHERE " + " AND ".join(conditions)

    with get_conn() as conn:
        total = conn.execute(
            f"SELECT COUNT(*) as c FROM processed_files {where}", params
        ).fetchone()["c"]
        cur = conn.execute(
            f"SELECT * FROM processed_files {where} ORDER BY {order} LIMIT ? OFFSET ?",
            params + [per_page, offset]
        )
        rows = [dict(r) for r in cur.fetchall()]
    for row in rows:
        fn = (row.get("filename") or "").strip()
        st = (row.get("filename_stem") or "").strip()
        row["display_name"] = st or (Path(fn).stem if fn else "")
    return {
        "rows":     rows,
        "total":    total,
        "page":     page,
        "per_page": per_page,
        "pages":    max(1, -(-total // per_page)),
        "sort_by":  sort_by,
        "sort_dir": sort_dir,
    }


def get_stats(scope: str | None = None) -> dict:
    """Aggregate counts over processed_files, optionally restricted to a
    scope ('vice' filters to rows tagged as vice-scope imports)."""
    where = "status != 'pending'"
    params: tuple = ()
    if scope:
        where += " AND scope = ?"
        params = (scope,)
    with get_conn() as conn:
        cur = conn.execute(f"""
            SELECT
                COUNT(*) AS total,
                SUM(CASE WHEN status='filed'     THEN 1 ELSE 0 END) AS filed,
                SUM(CASE WHEN status='unmatched' THEN 1 ELSE 0 END) AS unmatched,
                SUM(CASE WHEN status='error'     THEN 1 ELSE 0 END) AS errors,
                SUM(CASE WHEN status='no_dir'    THEN 1 ELSE 0 END) AS no_dir,
                SUM(CASE WHEN status='removed'    THEN 1 ELSE 0 END) AS removed
            FROM processed_files WHERE {where}
        """, params)
        return dict(cur.fetchone())


# ---------------------------------------------------------------------------
# Library files (health / phash corpus)
# ---------------------------------------------------------------------------

def _iso_now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def library_file_dict(row: sqlite3.Row | dict) -> dict:
    return dict(row)


def get_processed_file_id_by_filename(filename: str) -> int | None:
    fst, _ = _filename_stem_ext(filename)
    with get_conn() as conn:
        row = conn.execute(
            "SELECT id FROM processed_files WHERE filename = ? OR filename = ? LIMIT 1",
            (filename, fst),
        ).fetchone()
        return int(row["id"]) if row else None


def processed_file_delete_by_id(row_id: int) -> bool:
    with get_conn() as conn:
        cur = conn.execute("DELETE FROM processed_files WHERE id = ?", (int(row_id),))
        conn.commit()
        return (cur.rowcount or 0) > 0


def processed_file_get_by_id(row_id: int) -> dict | None:
    with get_conn() as conn:
        row = conn.execute(
            "SELECT * FROM processed_files WHERE id = ?",
            (int(row_id),),
        ).fetchone()
        return dict(row) if row else None


def processed_file_update_library_destination(
    row_id: int,
    *,
    destination: str,
    filename: str,
) -> None:
    """Update filed destination and filename basenames after an on-disk rename."""
    dst = (destination or "").strip()
    fn = (filename or "").strip()
    if not dst or not fn:
        return
    b, ext = _path_base_ext(dst)
    fst, fext = _filename_stem_ext(fn)
    now = datetime.now().isoformat(timespec="seconds")
    with get_conn() as conn:
        conn.execute(
            """
            UPDATE processed_files SET
                destination = ?,
                filename = ?,
                filename_stem = ?,
                filename_ext = ?,
                destination_base = ?,
                destination_ext = ?,
                processed_at = ?
            WHERE id = ?
            """,
            (
                dst,
                fn,
                fst,
                fext,
                b,
                ext,
                now,
                int(row_id),
            ),
        )
        conn.commit()


def processed_files_delete_by_ids(row_ids: list[int]) -> int:
    """Delete processed_files rows by primary key; returns number of rows removed."""
    ids = [int(x) for x in row_ids if x is not None]
    if not ids:
        return 0
    placeholders = ",".join("?" * len(ids))
    with get_conn() as conn:
        cur = conn.execute(
            f"DELETE FROM processed_files WHERE id IN ({placeholders})",
            ids,
        )
        conn.commit()
        return int(cur.rowcount or 0)


def processed_files_delete_removed_status() -> int:
    """Delete all processed_files rows with status 'removed'. Returns number deleted."""
    with get_conn() as conn:
        cur = conn.execute("DELETE FROM processed_files WHERE status = 'removed'")
        conn.commit()
        return int(cur.rowcount or 0)


def processed_files_delete_by_destination(destination: str) -> int:
    """Delete every processed_files row whose ``destination`` matches
    *destination*. Called when a filed video is deleted from disk (e.g.
    /health duplicates → drop the loser) so the row can't linger as an
    "orphaned processed_files record" the user has to hand-resolve.

    Matches on both the raw path and its resolved form so symlinked
    library roots don't leave a survivor. Returns rows removed.
    """
    dst = (destination or "").strip()
    if not dst:
        return 0
    candidates: list[str] = [dst]
    try:
        rp = str(Path(dst).resolve())
        if rp and rp != dst:
            candidates.append(rp)
    except (OSError, RuntimeError):
        pass
    placeholders = ",".join("?" * len(candidates))
    with get_conn() as conn:
        cur = conn.execute(
            f"DELETE FROM processed_files WHERE destination IN ({placeholders})",
            candidates,
        )
        conn.commit()
        return int(cur.rowcount or 0)


def processed_files_filed_rows() -> list[dict]:
    """Filing history rows that reference a library destination (for orphan detection)."""
    with get_conn() as conn:
        cur = conn.execute(
            """
            SELECT id, filename, destination, destination_base, destination_ext,
                   filename_stem, filename_ext
            FROM processed_files
            WHERE status = 'filed'
              AND destination IS NOT NULL
              AND TRIM(destination) != ''
            ORDER BY id
            """
        )
        return [dict(r) for r in cur.fetchall()]


_RELEASE_TAG_RE = re.compile(
    r"\b("
    r"xxx|web.?dl|web.?rip|webrip|webhd|web|hdtv|proper|repack|internal|real|"
    r"2160p|1080p|720p|540p|480p|360p|4k|uhd|sd|hdr|hdr10|dv|"
    r"bluray|bdrip|brrip|dvdrip|hdrip|cam|ts|tc|"
    r"h\.?264|h\.?265|x264|x265|hevc|avc|xvid|divx|"
    r"aac|aac2|ac3|dts|ddp|ddp5|eac3|mp3|flac|opus|"
    r"mp4|mkv|avi|wmv|m4v|mov|flv"
    r")\b",
    re.IGNORECASE,
)

# Known file extensions we strip during release-name normalisation. Kept
# explicit (rather than accepting any 1-5 char alnum suffix) because a
# permissive extension-strip wipes out legitimate trailing title words:
# e.g. `BrazzersExxtra.Ana.Khalifa.And.Alana.Rose.Sluts.Up` would lose
# the final `Up` token, breaking every multi-token performer match that
# depended on the full tail.
_RELEASE_KNOWN_EXTENSIONS = {
    # video
    "mp4", "mkv", "avi", "wmv", "m4v", "mov", "flv", "mpg", "mpeg", "ts", "m2ts",
    "webm", "vob", "ogv",
    # download-client containers / sidecars
    "nzb", "torrent", "magnet", "par2",
    # archives
    "zip", "rar", "7z", "tar", "gz", "bz2",
    # art / metadata
    "jpg", "jpeg", "png", "webp", "gif", "nfo", "srt", "sub", "ass", "vtt",
}


def _library_guess_from_release_name(
    release_name: str,
    studio_index: list[tuple[str, str]] | None = None,
    performer_index: list[tuple[tuple[str, ...], str, int]] | None = None,
) -> dict:
    """Best-effort studio + performer match from a release name alone.

    Used for downloads that haven't been filed yet (and therefore have no
    `processed_files` row to read studio/performers off).

    Studios: matched by alnum prefix against the studio_logos slug (same
    approach as the filing pipeline — studio is typically the first
    word in the release name).

    Performers: matched by requiring each performer's name tokens (or
    alias tokens, or canonical-DB-name tokens) to appear as a
    *contiguous subsequence* of the release name's tokens. A release
    that mentions "Livi.Blossom" matches only the library row whose
    folder_name is "Livi Blossom" or whose aliases_json contains
    "Livi Blossom" — not every row with a "Blossom" token.

    Per-row dedup: a single library row is returned at most once in
    the result even if both its folder_name AND an alias match the
    same release. Token-range overlap also blocks the same position
    being claimed by a shorter performer once a longer one has
    already locked it in (the longest-first sort tries the most
    specific name first).

    studio_index / performer_index are optional pre-built caches so
    callers enriching many items in one pass only pay the DB read once.
    """
    empty = {"studio": None, "performers": []}
    if not release_name:
        return empty
    # A URL is not a release title: hostnames, share IDs and query tokens
    # must never supply cast names. Keep descriptive path slugs/filenames
    # so useful early matching remains available before download completes.
    from urllib.parse import urlsplit, unquote
    if re.match(r"(?i)^https?://", release_name.strip()):
        try:
            parts = urlsplit(release_name.strip())
        except ValueError:
            return empty
        descriptive = []
        for segment in parts.path.split('/'):
            segment = unquote(segment)
            if not segment:
                continue
            is_video = Path(segment).suffix.lower() in {'.mp4', '.mkv', '.avi', '.mov', '.wmv', '.m4v', '.webm', '.mpg', '.mpeg'}
            words = re.findall(r"[^\W\d_]{2,}", segment, re.UNICODE)
            if is_video or (re.search(r"[ _-]", segment) and len(words) >= 2):
                descriptive.append(segment)
        release_name = '/'.join(descriptive)
        if not release_name:
            return empty
    release_key = _normalize_release_for_match(release_name)
    if not release_key:
        return empty
    try:
        if studio_index is None or performer_index is None:
            studio_index, performer_index = _build_library_match_indexes()
    except Exception:
        return empty
    # Batch callers reuse a compiled candidate index. Its delegate receives
    # ordinary lists, so the original ambiguity/overlap rules still run below.
    if getattr(performer_index, 'studios', None) is studio_index and hasattr(performer_index, 'lookup'):
        return performer_index.lookup(release_name or '')
    studio = None
    best_studio_len = 0
    for slug_key, display in studio_index:
        if len(slug_key) < 4:
            continue
        if release_key.startswith(slug_key) and len(slug_key) > best_studio_len:
            studio = display
            best_studio_len = len(slug_key)

    # Keep a non-name boundary between path components. A folder ending in
    # "Dare" and a filename starting in "Taylor" must not invent Dare Taylor.
    release_tokens = []
    for component in re.split(r"[/\\]", release_name):
        if release_tokens:
            release_tokens.append("\x00")
        release_tokens.extend(_tokenize_for_match(component))
    perfs: list[str] = []
    if release_tokens and performer_index:
        # Track token ranges already claimed by a matched performer so
        # a shorter name can't re-claim a position inside a longer
        # matched one ("Emma Rosie" wins over "Emma" at the same pair).
        used: list[tuple[int, int]] = []
        # Track which library rows have already contributed a match so
        # a single row can't surface twice via folder_name + alias both
        # hitting the title. Without this, a folder named
        # "Livi Blossom" that also has "Livi Blossom" as a scraped
        # alias would show up as a duplicate headshot tile.
        matched_row_ids: set[int] = set()

        def _overlaps(a: int, b: int) -> bool:
            return any(not (b < s or a > e) for s, e in used)

        owners = {}
        for tokens, _, owner in performer_index:
            owners.setdefault("".join(tokens), set()).add(owner)
        for ptokens, display, row_id in performer_index:
            if row_id in matched_row_ids:
                continue
            wanted = "".join(ptokens)
            if not wanted or len(owners[wanted]) > 1:
                # A shared alias cannot choose between different library identities.
                continue
            found = False
            for i in range(len(release_tokens)):
                joined = ""
                for end in range(i, len(release_tokens)):
                    token = release_tokens[end]
                    if token == "\x00":
                        break
                    joined += token
                    if not wanted.startswith(joined):
                        break
                    if joined == wanted:
                        if not _overlaps(i, end):
                            used.append((i, end))
                            matched_row_ids.add(row_id)
                            perfs.append(display)
                        found = True
                        break
                if found:
                    break
    return {"studio": studio, "performers": perfs}


def _build_library_match_indexes(*, primary_only=False) -> tuple[list[tuple[str, str]], list[tuple[tuple[str, ...], str, int]]]:
    """Build indexes for studio (alnum prefix) and performer (token
    subsequence) matching over downloads lacking a filed record.

    Returns ``(studio_idx, performer_idx)``:
      - studio_idx: list of ``(alnum_slug, display_name)`` sorted longest-first
      - performer_idx: list of ``(name_tokens, display_name, row_id)``
        sorted by token count desc, then total char count desc. Each
        library row contributes one entry per name surface:
          * folder_name (always)
          * canonical DB primary names (match_tpdb_name /
            match_stashdb_name / match_fansdb_name) when set

    Every saved alias is indexed, including single-token and short aliases.
    Matching still requires complete ordered tokens (or their joined form).
    """
    alnum = re.compile(r"[^a-z0-9]")
    studio_idx: list[tuple[str, str]] = []
    # `perf_idx_raw` carries the tier as a 4th element so the sort can
    # prefer folder_name surfaces over canonical surfaces; the final
    # returned `perf_idx` drops tier after sorting.
    perf_idx_raw: list[tuple[tuple[str, ...], str, int, int]] = []
    # Dedup studio index against `(key, display)` — the studio_logos
    # table + every favourite row's folder / canonical / aliases can
    # each contribute the same slug, and we don't want the alnum-prefix
    # search to iterate the same key three times.
    seen_studio_keys: set[tuple[str, str]] = set()

    def _push_studio(name_str: str, display: str) -> None:
        s = (name_str or "").strip()
        if not s:
            return
        try:
            slug = studio_logo_slug(s)
        except Exception:
            slug = s.lower()
        key = alnum.sub("", (slug or "").lower())
        if not key or len(key) < 4:
            return
        d = (display or s).strip() or s
        pair = (key, d)
        if pair in seen_studio_keys:
            return
        seen_studio_keys.add(pair)
        studio_idx.append(pair)
    with get_conn() as conn:
        for r in conn.execute(
            "SELECT name, slug FROM studio_logos WHERE logo_path IS NOT NULL"
        ).fetchall():
            slug = (r["slug"] or "").lower()
            key = alnum.sub("", slug)
            name = r["name"] or r["slug"]
            if key and len(key) >= 4:
                pair = (key, name)
                if pair not in seen_studio_keys:
                    seen_studio_keys.add(pair)
                    studio_idx.append(pair)
        # Studio favourites: fold in folder_name, canonical DB names,
        # and aliases_json so a filename like `brcc.foo.mp4` prefix-
        # matches "Backroom Casting Couch"'s BRCC alias and files
        # under that folder. `display` stays folder_name so the queue
        # UI shows the local folder name (find_studio_dir then resolves
        # it back to the path via _favourites_name_index).
        for r in conn.execute(
            "SELECT folder_name, aliases_json, "
            "match_tpdb_name, match_stashdb_name, match_fansdb_name "
            "FROM favourite_entities WHERE kind = 'studio'"
        ).fetchall():
            folder_name = (r["folder_name"] or "").strip()
            if not folder_name:
                continue
            _push_studio(folder_name, folder_name)
            for field in ("match_tpdb_name", "match_stashdb_name", "match_fansdb_name"):
                _push_studio((r[field] or "").strip(), folder_name)
            try:
                aliases_raw = r["aliases_json"] or ""
                aliases = json.loads(aliases_raw) if aliases_raw else []
            except Exception:
                aliases = []
            for a in aliases or []:
                if isinstance(a, str):
                    _push_studio(a, folder_name)
        primary_sources = ('tpdb', 'stashdb', 'fansdb', 'javstash', 'tmdb')
        primary_columns = ', '.join(f'match_{source}_{field}' for source in primary_sources for field in ('id', 'name'))
        columns = primary_columns if primary_only else 'match_tpdb_name, match_stashdb_name, match_fansdb_name'
        for r in conn.execute(
            f"SELECT id, folder_name, aliases_json, {columns} FROM favourite_entities WHERE kind='performer'"
        ).fetchall():
            folder_name = (r["folder_name"] or "").strip()
            if not folder_name:
                continue
            row_id = int(r["id"])
            seen_token_tuples: set[tuple[str, ...]] = set()

            def _push(name_str: str, *, tier: int, alias_safe: bool = False) -> None:
                s = (name_str or "").strip()
                if not s:
                    return
                tokens = tuple(_tokenize_for_match(s, release=False))
                if not tokens:
                    return
                if tokens in seen_token_tuples:
                    return
                seen_token_tuples.add(tokens)
                perf_idx_raw.append((tokens, folder_name, row_id, tier))

            # Folder name — primary surface (tier 0). User-curated, so a
            # single-token folder ("Christian") is the user's explicit
            # choice; we trust it even if it risks first-name collisions.
            _push(folder_name, tier=0)
            if primary_only:
                for source in primary_sources:
                    if (r[f'match_{source}_id'] or '').strip():
                        _push(r[f'match_{source}_name'], tier=1)
                continue
            # Linked database names also participate in exact matching.
            for field in ("match_tpdb_name", "match_stashdb_name", "match_fansdb_name"):
                _push((r[field] or "").strip(), tier=1, alias_safe=True)
            # Include all saved aliases.
            try:
                aliases_raw = r["aliases_json"] or ""
                if aliases_raw:
                    aliases = json.loads(aliases_raw) or []
                else:
                    aliases = []
            except Exception:
                aliases = []
            for a in aliases:
                if not isinstance(a, str):
                    continue
                _push(a, tier=2, alias_safe=True)
    # A unique library primary name outranks names/aliases on other rows.
    # Keep duplicate primaries and shared aliases in the index so the
    # matcher still rejects genuinely ambiguous identities.
    primary_owners = {}
    for tokens, _, row_id, tier in perf_idx_raw:
        if tier == 0:
            primary_owners.setdefault("".join(tokens), set()).add(row_id)
    if not primary_only:
        perf_idx_raw = [
            item for item in perf_idx_raw
            if len(primary_owners.get("".join(item[0]), set())) != 1
            or item[2] in primary_owners["".join(item[0])]
        ]
    studio_idx.sort(key=lambda x: -len(x[0]))
    # Sort precedence (most important first):
    #   1. Token count desc — "emma rosie" (2) tried before "emma" (1)
    #   2. Tier asc         — folder_name (0) before canonical (1)
    #                         so two rows with identical tokens prefer
    #                         the one where those tokens are the actual
    #                         folder name, not just a DB primary on
    #                         someone else
    #   3. Total char count desc — more specific name wins on tie
    perf_idx = [
        (tokens, display, row_id)
        for tokens, display, row_id, tier
        in sorted(
            perf_idx_raw,
            key=lambda x: (-len(x[0]), x[3], -sum(len(t) for t in x[0])),
        )
    ]
    from app.core.release_match_index import PerformerIndex
    return studio_idx, PerformerIndex(studio_idx, perf_idx, _tokenize_for_match,
                                      _normalize_release_for_match, _library_guess_from_release_name)


def _normalize_release_for_match(name: str) -> str:
    """
    Collapse a release/filename to an alnum-only key suitable for fuzzy matching
    between download-client display names (e.g. 'Deeplush.26.04.15.Isabella.XXX.1080p.MP4-WRB')
    and Top-Shelf's filed filenames (e.g. 'deeplush.26.04.15.isabella.mp4').

    Strips: extension, trailing release group (`-GROUP`), quality/codec/container
    tags, and all non-alnum characters. Lowercased.
    """
    if not name:
        return ""
    s = name.strip()
    # strip extension (only when the tail is a known extension — see
    # _RELEASE_KNOWN_EXTENSIONS for why a permissive 1–5 char alnum
    # strip silently truncated legitimate trailing title words).
    if "." in s:
        stem, ext = s.rsplit(".", 1)
        if ext.lower() in _RELEASE_KNOWN_EXTENSIONS:
            s = stem
    # strip trailing release group (-GROUPNAME)
    s = re.sub(r"-[a-z0-9]{1,20}$", "", s, flags=re.IGNORECASE)
    # strip quality / codec / container / audio tags
    s = _RELEASE_TAG_RE.sub(" ", s)
    # alnum only
    return re.sub(r"[^a-z0-9]", "", s.lower())


# Splits on non-alnum boundaries PLUS camelCase / digit↔letter transitions so
# "BrazzersExxtra.Ana.Khalifa.And.Alana.Rose" and
# "BrazzersExxtraAnaKhalifaAndAlanaRose" both tokenize to the same list.
# Kept anchored via lookarounds so splits don't consume characters.
_TOKEN_SPLIT_RE = re.compile(
    r"[^A-Za-z0-9]+"
    r"|(?<=[a-z])(?=[A-Z])"
    r"|(?<=[A-Z])(?=[A-Z][a-z])"
    r"|(?<=[A-Za-z])(?=\d)"
    r"|(?<=\d)(?=[A-Z])"
)


def _tokenize_for_match(name: str, *, release: bool = True) -> list[str]:
    """Lowercase alnum tokens with dot/camelCase/digit-boundary awareness.

    Used by performer matching so "Ana Rose" does NOT match "Alana Rose"
    (the alnum-only substring approach does, because `anarose` is inside
    `alanarose`). Strips extension and trailing release group tags the
    same way `_normalize_release_for_match` does so tokenisation is
    consistent with the rest of the pipeline.
    """
    if not name:
        return []
    s = "".join(c for c in unicodedata.normalize("NFKD", name.strip())
                if not unicodedata.combining(c))
    if release:
        if "." in s:
            stem, ext = s.rsplit(".", 1)
            if ext.lower() in {"mp4", "mkv", "avi", "mov", "wmv", "m4v", "webm", "ts", "mpg", "mpeg"}:
                s = stem
        s = _RELEASE_TAG_RE.sub(" ", s)
    # Keep mixed letter/digit identifiers intact. Splitting XCLK2T2 into
    # XCLK / 2 / T / 2 invents a standalone performer alias from a share ID.
    parts = []
    for component in re.split(r"[\W_]+", s):
        if not component:
            continue
        if any(c.isdigit() for c in component):
            parts.append(component)
        else:
            parts.extend(_TOKEN_SPLIT_RE.split(component))
    return [p.lower() for p in parts if p]


def enrich_download_items_with_filing(items: list[dict]) -> None:
    """
    Augment download client rows with ``filing``: whether the item name matches a
    ``filed`` processed_files or processed_movies row (same basename / stem heuristics
    as the rest of the app). Used by the Downloads page to show when a client item
    corresponds to work already completed in Top-Shelf.
    """
    if not items:
        return

    keys: set[str] = set()
    for it in items:
        n = (it.get("name") or "").strip()
        if not n:
            continue
        p = Path(n)
        keys.add(p.stem.lower())
        keys.add(p.name.lower())
        keys.add(n.lower())
    if not keys:
        for it in items:
            it["filing"] = {"filed": False}
        return

    keys_list = list(keys)
    scene_map: dict[str, dict] = {}
    movie_map: dict[str, dict] = {}

    def _index_filed_row(store: dict[str, dict], row: dict, kind: str) -> None:
        pa = row.get("processed_at") or ""
        fn = (row.get("filename") or "").strip()
        stem_raw = (row.get("filename_stem") or "").strip()
        stem = stem_raw.lower() if stem_raw else (Path(fn).stem.lower() if fn else "")
        tagged = {**dict(row), "_kind": kind}
        keyset = {stem, fn.lower()}
        if fn:
            keyset.add(Path(fn).name.lower())
        for key in keyset:
            if not key:
                continue
            prev = store.get(key)
            if prev is None or pa > (prev.get("processed_at") or ""):
                store[key] = tagged

    batch = 500
    with get_conn() as conn:
        pf_cols = {r[1] for r in conn.execute("PRAGMA table_info(processed_files)").fetchall()}
        pf_has_stem = "filename_stem" in pf_cols
        for i in range(0, len(keys_list), batch):
            chunk = keys_list[i : i + batch]
            ph = ",".join("?" * len(chunk))
            if pf_has_stem:
                cur = conn.execute(
                    f"""
                    SELECT filename, filename_stem, processed_at, destination, status,
                           match_studio, performers
                    FROM processed_files
                    WHERE status = 'filed'
                      AND (
                        lower(filename) IN ({ph})
                        OR lower(ifnull(filename_stem, '')) IN ({ph})
                      )
                    """,
                    chunk + chunk,
                )
            else:
                cur = conn.execute(
                    f"""
                    SELECT filename, processed_at, destination, status,
                           match_studio, performers
                    FROM processed_files
                    WHERE status = 'filed'
                      AND lower(filename) IN ({ph})
                    """,
                    chunk,
                )
            for r in cur.fetchall():
                row = dict(r)
                if "filename_stem" not in row:
                    row["filename_stem"] = Path(row.get("filename") or "").stem
                _index_filed_row(scene_map, row, "scene")

            cur = conn.execute(
                f"""
                SELECT filename, processed_at, destination, status
                FROM processed_movies
                WHERE status = 'filed'
                  AND lower(filename) IN ({ph})
                """,
                chunk,
            )
            for r in cur.fetchall():
                row = dict(r)
                row["filename_stem"] = Path(row.get("filename") or "").stem
                _index_filed_row(movie_map, row, "movie")

    def _best_match(name: str, store: dict[str, dict]) -> dict | None:
        n = name.strip()
        if not n:
            return None
        p = Path(n)
        candidates: list[dict] = []
        for k in (p.stem.lower(), p.name.lower(), n.lower()):
            if k in store:
                candidates.append(store[k])
        if not candidates:
            return None
        return max(candidates, key=lambda r: (r.get("processed_at") or "", r.get("filename") or ""))

    # Fuzzy fallback index: alnum-only normalized key → best filed row.
    # Release names on download clients typically carry extra tags the filed
    # file doesn't (.XXX.1080p.MP4-GRP), so exact-stem lookups never match.
    # We load this lazily — only when the exact matcher misses for at least
    # one item — so clean Top-Shelf libraries don't pay the scan cost.
    scene_norm: dict[str, dict] | None = None
    movie_norm: dict[str, dict] | None = None

    def _ensure_normalized_indexes() -> None:
        nonlocal scene_norm, movie_norm
        if scene_norm is not None:
            return
        scene_norm = {}
        movie_norm = {}
        try:
            with get_conn() as conn:
                for r in conn.execute(
                    "SELECT filename, filename_stem, processed_at, destination, "
                    "match_studio, performers FROM processed_files WHERE status='filed'"
                ).fetchall():
                    row = dict(r)
                    stem = (row.get("filename_stem") or
                            Path(row.get("filename") or "").stem)
                    key = _normalize_release_for_match(stem)
                    if not key or len(key) < 8:
                        continue
                    row["_kind"] = "scene"
                    prev = scene_norm.get(key)
                    if prev is None or (row.get("processed_at") or "") > (prev.get("processed_at") or ""):
                        scene_norm[key] = row
                for r in conn.execute(
                    "SELECT filename, processed_at, destination FROM processed_movies WHERE status='filed'"
                ).fetchall():
                    row = dict(r)
                    stem = Path(row.get("filename") or "").stem
                    key = _normalize_release_for_match(stem)
                    if not key or len(key) < 8:
                        continue
                    row["_kind"] = "movie"
                    prev = movie_norm.get(key)
                    if prev is None or (row.get("processed_at") or "") > (prev.get("processed_at") or ""):
                        movie_norm[key] = row
        except Exception:
            pass

    def _normalized_match(name: str, store: dict[str, dict] | None) -> dict | None:
        if not store:
            return None
        key = _normalize_release_for_match(name)
        if not key or len(key) < 8:
            return None
        # Direct hit
        if key in store:
            return store[key]
        # Prefix match either way — the release name usually has the filed
        # stem as a prefix (extra tags appended), but occasionally the filed
        # file is the longer side (trailing descriptor).
        for k, v in store.items():
            if key.startswith(k) or k.startswith(key):
                # Require the shorter side to be at least 70% of the longer
                # to avoid matching one studio's short slug to another.
                shorter = min(len(k), len(key))
                longer = max(len(k), len(key))
                if longer > 0 and shorter / longer >= 0.7:
                    return v
        return None

    # Lazy caches for the library-name fallback (studios + performers).
    lib_studio_idx: list[tuple[str, str]] | None = None
    lib_perf_idx: list[tuple[tuple[str, ...], str, int]] | None = None

    def _library_guess(name: str) -> dict:
        nonlocal lib_studio_idx, lib_perf_idx
        if lib_studio_idx is None or lib_perf_idx is None:
            try:
                lib_studio_idx, lib_perf_idx = _build_library_match_indexes()
            except Exception:
                lib_studio_idx, lib_perf_idx = [], []
        return _library_guess_from_release_name(name, lib_studio_idx, lib_perf_idx)

    for it in items:
        n = (it.get("name") or "").strip()
        if not n:
            it["filing"] = {"filed": False}
            continue
        sr = _best_match(n, scene_map)
        mr = _best_match(n, movie_map)
        match_source = "exact" if (sr or mr) else None
        if sr is None and mr is None:
            _ensure_normalized_indexes()
            sr = _normalized_match(n, scene_norm)
            mr = _normalized_match(n, movie_norm)
            if sr or mr:
                match_source = "normalized_prefix"
        if sr is None and mr is None:
            # No filed row — fall back to library name-match so unfiled
            # downloads still get studio logos + performer headshots on
            # the progress bar.
            guess = _library_guess(n)
            it["filing"] = {
                "filed": False,
                "studio": guess["studio"],
                "performers": guess["performers"],
                "match_source": "library_guess",
            }
            continue
        if sr is None:
            best = mr
        elif mr is None:
            best = sr
        else:
            pa_s = sr.get("processed_at") or ""
            pa_m = mr.get("processed_at") or ""
            best = mr if pa_m > pa_s else sr
        dest = (best.get("destination") or "").strip()
        studio = (best.get("match_studio") or "").strip()
        perfs_raw = (best.get("performers") or "").strip()
        perfs: list[str] = []
        if perfs_raw:
            # Stored as comma-separated; tolerate ` / ` and `|` as alt separators.
            tmp = perfs_raw.replace("|", ",").replace(" / ", ",")
            perfs = [p.strip() for p in tmp.split(",") if p.strip()]
        # Validate each filed performer actually appears in the current
        # download's name — filters out stale performer names that got
        # locked into `processed_files.performers` historically (e.g. an
        # older filing auto-matched the wrong person, or a fuzzy-prefix
        # hit pulled in the previous scene's cast). We keep the filed
        # row for `destination` / `processed_at` / `filed` flag but
        # prune the displayed performer list so the bar shows only
        # people the release actually names. Falls back to the raw list
        # when the release name is too cryptic to contain any of the
        # performer names — avoids blanking the cast on edge cases like
        # release-titles that carry only a scene code.
        if perfs:
            release_tokens = _tokenize_for_match(n)
            if release_tokens:
                def _perf_in_release(perf_name: str) -> bool:
                    tk = _tokenize_for_match(perf_name)
                    if not tk or len(tk) > len(release_tokens):
                        return False
                    for i in range(len(release_tokens) - len(tk) + 1):
                        if release_tokens[i:i + len(tk)] == tk:
                            return True
                    return False
                validated = [p for p in perfs if _perf_in_release(p)]
                if validated:
                    perfs = validated
        it["filing"] = {
            "filed": True,
            "processed_at": best.get("processed_at"),
            "kind": best.get("_kind"),
            "destination": dest if dest else None,
            "studio": studio or None,
            "performers": perfs,
            "match_source": match_source,
            # Preserve the backing row's filename so the UI can show WHICH
            # filed record is being matched against — essential for
            # diagnosing stale / cross-matched fuzzy hits.
            "matched_filename": (best.get("filename") or "").strip() or None,
        }


def library_file_get_by_destination(destination: str) -> dict | None:
    dst = (destination or "").strip()
    if not dst:
        return None
    with get_conn() as conn:
        row = conn.execute(
            "SELECT * FROM library_files WHERE destination = ? LIMIT 1",
            (dst,),
        ).fetchone()
        return dict(row) if row else None


def library_file_find_by_stem_root(stem: str, library_root: str) -> dict | None:
    """Prefer a non-removed row; if multiple, most recently updated."""
    st = (stem or "").strip()
    if not st:
        return None
    lr = (library_root or "").strip()
    with get_conn() as conn:
        row = conn.execute(
            """
            SELECT * FROM library_files
            WHERE filename_stem = ? AND library_root = ? AND is_removed = 0
            ORDER BY updated_at DESC, id DESC
            LIMIT 1
            """,
            (st, lr),
        ).fetchone()
        if row:
            return dict(row)
        row = conn.execute(
            """
            SELECT * FROM library_files
            WHERE filename_stem = ? AND library_root = ?
            ORDER BY is_removed ASC, updated_at DESC, id DESC
            LIMIT 1
            """,
            (st, lr),
        ).fetchone()
        return dict(row) if row else None


def library_file_upsert_from_pipeline(
    *,
    destination: str,
    current_filename: str,
    filename_stem: str,
    library_root: str,
    source_record_id: int | None,
    phash_1: str | None,
) -> int:
    """Insert or update row when a scene is filed; sets phash_1 once if new."""
    now = _iso_now()
    dst = (destination or "").strip()
    cur_fn = (current_filename or "").strip()
    stem = (filename_stem or "").strip()
    lr = (library_root or "").strip()
    if not (dst and cur_fn and stem):
        return 0
    with get_conn() as conn:
        row = conn.execute(
            "SELECT id, phash_1 FROM library_files WHERE destination = ?",
            (dst,),
        ).fetchone()
        if row:
            pid = int(row["id"])
            sets = [
                "current_filename = ?",
                "library_root = ?",
                "updated_at = ?",
            ]
            vals: list = [cur_fn, lr, now]
            if source_record_id is not None:
                sets.append("source_record_id = ?")
                vals.append(source_record_id)
            if phash_1 and not (row["phash_1"] or "").strip():
                sets.append("phash_1 = ?")
                vals.append(phash_1)
            vals.append(pid)
            conn.execute(
                f"UPDATE library_files SET {', '.join(sets)} WHERE id = ?",
                vals,
            )
            conn.commit()
            return pid
        conn.execute(
            """
            INSERT INTO library_files (
                filename_stem, current_filename, destination, library_root,
                source_record_id, phash_1, phash_2, phash_3,
                phash_3_scanned_at, is_removed, removed_at, created_at, updated_at
            ) VALUES (?, ?, ?, ?, ?, ?, NULL, NULL, NULL, 0, NULL, ?, ?)
            """,
            (
                stem,
                cur_fn,
                dst,
                lr,
                source_record_id,
                (phash_1 or "").strip() or None,
                now,
                now,
            ),
        )
        conn.commit()
        return int(conn.execute("SELECT last_insert_rowid() AS x").fetchone()["x"])


def library_file_upsert_from_movie_filing(
    *,
    destination: str,
    current_filename: str,
    filename_stem: str,
    library_root: str,
    phash_1: str | None,
) -> int:
    """Movie pipeline: no processed_files FK."""
    return library_file_upsert_from_pipeline(
        destination=destination,
        current_filename=current_filename,
        filename_stem=filename_stem,
        library_root=library_root,
        source_record_id=None,
        phash_1=phash_1,
    )


def library_file_insert_index_row(
    *,
    destination: str,
    current_filename: str,
    filename_stem: str,
    library_root: str,
    phash_2: str,
    source_record_id: int | None,
) -> int:
    now = _iso_now()
    with get_conn() as conn:
        conn.execute(
            """
            INSERT INTO library_files (
                filename_stem, current_filename, destination, library_root,
                source_record_id, phash_1, phash_2, phash_3,
                phash_3_scanned_at, is_removed, removed_at, created_at, updated_at
            ) VALUES (?, ?, ?, ?, ?, NULL, ?, NULL, NULL, 0, NULL, ?, ?)
            """,
            (
                filename_stem,
                current_filename,
                destination,
                library_root,
                source_record_id,
                phash_2,
                now,
                now,
            ),
        )
        conn.commit()
        return int(conn.execute("SELECT last_insert_rowid() AS x").fetchone()["x"])


def library_file_insert_index_stub(
    *,
    destination: str,
    current_filename: str,
    filename_stem: str,
    library_root: str,
    source_record_id: int | None,
) -> int:
    """Insert a library_files row before phash/ffprobe (phash_2 NULL). Index job fills media next."""
    now = _iso_now()
    with get_conn() as conn:
        conn.execute(
            """
            INSERT INTO library_files (
                filename_stem, current_filename, destination, library_root,
                source_record_id, phash_1, phash_2, phash_3,
                phash_3_scanned_at, is_removed, removed_at, created_at, updated_at
            ) VALUES (?, ?, ?, ?, ?, NULL, NULL, NULL, NULL, 0, NULL, ?, ?)
            """,
            (
                filename_stem,
                current_filename,
                destination,
                library_root,
                source_record_id,
                now,
                now,
            ),
        )
        conn.commit()
        return int(conn.execute("SELECT last_insert_rowid() AS x").fetchone()["x"])


def library_file_set_phash2(row_id: int, phash_2: str) -> None:
    now = _iso_now()
    with get_conn() as conn:
        conn.execute(
            """
            UPDATE library_files SET phash_2 = ?, updated_at = ?
            WHERE id = ? AND (phash_2 IS NULL OR TRIM(COALESCE(phash_2, '')) = '')
            """,
            (phash_2, now, int(row_id)),
        )
        conn.commit()


def library_file_set_phash3(row_id: int, phash_3: str) -> None:
    now = _iso_now()
    with get_conn() as conn:
        conn.execute(
            """
            UPDATE library_files SET
                phash_3 = ?, phash_3_scanned_at = ?, is_removed = 0, removed_at = NULL,
                updated_at = ?
            WHERE id = ?
            """,
            (phash_3, now, now, int(row_id)),
        )
        conn.commit()


def library_file_update_destination_row(
    row_id: int,
    *,
    destination: str,
    current_filename: str,
    filename_stem: str,
) -> None:
    now = _iso_now()
    with get_conn() as conn:
        old = conn.execute("SELECT destination FROM library_files WHERE id=?", (int(row_id),)).fetchone()
        conn.execute(
            """
            UPDATE library_files SET
                destination = ?, current_filename = ?, filename_stem = ?,
                is_removed = 0, removed_at = NULL, updated_at = ?
            WHERE id = ?
            """,
            (destination, current_filename, filename_stem, now, int(row_id)),
        )
        if old and old["destination"] != destination:
            base, ext = _path_base_ext(destination)
            conn.execute("UPDATE processed_files SET destination=?, destination_base=?, destination_ext=? WHERE destination=?", (destination, base, ext, old["destination"]))
            conn.execute("UPDATE processed_movies SET destination=? WHERE destination=?", (destination, old["destination"]))
        conn.commit()


def library_file_set_library_root(row_id: int, library_root: str) -> None:
    """Point a row at a different configured root (re-home after path layout changes)."""
    now = _iso_now()
    lr = (library_root or "").strip()
    with get_conn() as conn:
        conn.execute(
            "UPDATE library_files SET library_root = ?, updated_at = ? WHERE id = ?",
            (lr, now, int(row_id)),
        )
        conn.commit()


def library_file_delete_by_destination(destination: str) -> None:
    dst = (destination or "").strip()
    if not dst:
        return
    with get_conn() as conn:
        conn.execute("DELETE FROM library_files WHERE destination = ?", (dst,))
        conn.commit()


def library_files_delete_under_folder(folder_path: str) -> int:
    """Delete library_files rows whose destination is the folder or a file inside it."""
    raw = (folder_path or "").strip()
    if not raw:
        return 0
    try:
        fp = str(Path(raw).expanduser().resolve())
    except OSError:
        fp = str(Path(raw).expanduser())
    prefix = fp + os.sep
    with get_conn() as conn:
        cur = conn.execute(
            "DELETE FROM library_files WHERE destination = ? OR destination LIKE ?",
            (fp, prefix + "%"),
        )
        conn.commit()
        return int(cur.rowcount or 0)


def library_file_mark_removed(row_id: int) -> None:
    now = _iso_now()
    with get_conn() as conn:
        conn.execute(
            """
            UPDATE library_files SET is_removed = 1, removed_at = ?, updated_at = ?
            WHERE id = ?
            """,
            (now, now, int(row_id)),
        )
        conn.commit()


def library_files_mark_removed_bulk(row_ids: list[int]) -> int:
    """Batch equivalent of ``library_file_mark_removed`` — flip
    ``is_removed`` on a list of rows in a single transaction. The
    library-index scanner walks the whole disk after a pass to prune
    stubs whose files have vanished; per-row commits meant N tiny
    transactions each grabbing the writer lock in turn, blocking
    any user-triggered edit for the duration. Batch keeps the lock
    held once, briefly.

    Chunked to 500 ids/statement so we stay well under the SQLite
    default ``SQLITE_MAX_VARIABLE_NUMBER`` (999).
    """
    ids = [int(x) for x in (row_ids or []) if x]
    if not ids:
        return 0
    now = _iso_now()
    total = 0
    with get_conn() as conn:
        for chunk_start in range(0, len(ids), 500):
            chunk = ids[chunk_start:chunk_start + 500]
            placeholders = ",".join("?" for _ in chunk)
            cur = conn.execute(
                f"UPDATE library_files "
                f"SET is_removed = 1, removed_at = ?, updated_at = ? "
                f"WHERE id IN ({placeholders})",
                [now, now, *chunk],
            )
            total += cur.rowcount or 0
        conn.commit()
    return total


def library_files_apply_index_heavy_results(items: list[dict]) -> int:
    """Batch-apply a list of library-index heavy-task results in a
    single transaction. Each item is a dict of the form:

        {"row_id": int,
         "phash_2": Optional[str],
         "probe": Optional[(mtime, created_iso, codec, w, h)]}

    Fields set only when present. Replaces per-task
    ``library_file_set_phash2`` + ``library_file_update_media_probe``
    commits so a bulk decode pass doesn't fire hundreds of tiny
    transactions in a tight loop.

    Returns the count of rows updated (statements executed).
    """
    if not items:
        return 0
    now = _iso_now()
    executed = 0
    with get_conn() as conn:
        for it in items:
            row_id = int(it.get("row_id") or 0)
            if not row_id:
                continue
            phash_2 = it.get("phash_2")
            probe = it.get("probe")
            if phash_2:
                conn.execute(
                    "UPDATE library_files SET phash_2 = ?, updated_at = ? "
                    "WHERE id = ? AND (phash_2 IS NULL "
                    "OR TRIM(COALESCE(phash_2, '')) = '')",
                    (phash_2, now, row_id),
                )
                executed += 1
            if probe:
                mt, created_iso, codec, w, h = probe
                conn.execute(
                    "UPDATE library_files SET "
                    "media_codec = ?, media_width = ?, media_height = ?, "
                    "file_created_iso = ?, media_mtime = ?, updated_at = ? "
                    "WHERE id = ?",
                    (codec, w, h, created_iso, mt, now, row_id),
                )
                executed += 1
        conn.commit()
    return executed


def library_file_clear_removed_if_exists(destination: str) -> None:
    now = _iso_now()
    dst = (destination or "").strip()
    if not dst:
        return
    with get_conn() as conn:
        conn.execute(
            """
            UPDATE library_files SET is_removed = 0, removed_at = NULL, updated_at = ?
            WHERE destination = ? AND (is_removed != 0 OR removed_at IS NOT NULL)
            """,
            (now, dst),
        )
        conn.commit()


def library_file_update_media_probe(
    row_id: int,
    *,
    media_codec: str | None,
    media_width: int | None,
    media_height: int | None,
    file_created_iso: str | None,
    media_mtime: float,
) -> None:
    now = _iso_now()
    with get_conn() as conn:
        conn.execute(
            """
            UPDATE library_files SET
                media_codec = ?, media_width = ?, media_height = ?,
                file_created_iso = ?, media_mtime = ?, updated_at = ?
            WHERE id = ?
            """,
            (
                media_codec,
                media_width,
                media_height,
                file_created_iso,
                media_mtime,
                now,
                int(row_id),
            ),
        )
        conn.commit()


def library_files_list_active_rows() -> list[dict]:
    with get_conn() as conn:
        cur = conn.execute(
            """
            SELECT * FROM library_files
            WHERE is_removed = 0
            ORDER BY library_root, destination
            """
        )
        return [dict(r) for r in cur.fetchall()]


def _library_scope_sql(scope_prefix: str | None) -> tuple[str, list]:
    """Optional filter: destination must start with scope_prefix (Health tree scope)."""
    if not scope_prefix or not str(scope_prefix).strip():
        return "", []
    sp = str(scope_prefix).strip().rstrip(os.sep)
    return " AND destination LIKE ?", [sp + os.sep + "%"]


def _library_destination_under_sql(dir_path: str) -> tuple[str, list]:
    """SQL fragment: row destination is under dir_path (folder or file at exact path)."""
    dp = os.path.normpath((dir_path or "").strip())
    if not dp:
        return "", []
    p = dp.rstrip(os.sep) + os.sep
    return " AND (destination LIKE ? OR destination = ?)", [p + "%", dp]


def _library_exclude_prefixes_sql(
    exclude_destination_prefixes: list[str] | None,
) -> tuple[str, list]:
    """Exclude rows under longer nested library roots (avoid double-counting parent roots)."""
    if not exclude_destination_prefixes:
        return "", []
    parts: list[str] = []
    args: list = []
    for raw in exclude_destination_prefixes:
        ep = os.path.normpath((raw or "").strip())
        if not ep:
            continue
        p = ep.rstrip(os.sep) + os.sep
        parts.append("destination NOT LIKE ?")
        args.append(p + "%")
    if not parts:
        return "", []
    return " AND (" + " AND ".join(parts) + ")", args


def library_files_count_under_destination(
    dir_path: str,
    scope_prefix: str | None = None,
    exclude_destination_prefixes: list[str] | None = None,
) -> int:
    """Count indexed videos by on-disk path (destination), not library_root column."""
    dest_sql, dest_args = _library_destination_under_sql(dir_path)
    if not dest_sql:
        return 0
    scope_sql, scope_args = _library_scope_sql(scope_prefix)
    excl_sql, excl_args = _library_exclude_prefixes_sql(exclude_destination_prefixes)
    with get_conn() as conn:
        row = conn.execute(
            f"""
            SELECT COUNT(*) AS c FROM library_files
            WHERE is_removed = 0
            {dest_sql}
            {scope_sql}
            {excl_sql}
            """,
            (*dest_args, *scope_args, *excl_args),
        ).fetchone()
        return int(row["c"] or 0)


def library_files_expand_dir_by_destination(
    dir_path: str,
    scope_prefix: str | None = None,
) -> tuple[list[dict], list[tuple[str, int]]]:
    """Immediate children under dir_path using destination paths only (Health tree browse)."""
    dp = os.path.normpath((dir_path or "").strip())
    if not dp:
        return [], []
    p = dp.rstrip(os.sep) + os.sep
    plen = len(p)
    dest_sql, dest_args = _library_destination_under_sql(dp)
    scope_sql, scope_args = _library_scope_sql(scope_prefix)

    with get_conn() as conn:
        sql_leaves = f"""
            SELECT * FROM library_files
            WHERE is_removed = 0
            {dest_sql}
              AND instr(substr(destination, ? + 1), '/') = 0
            {scope_sql}
        """
        args_leaves = [*dest_args, plen, *scope_args]
        leaf_rows = [dict(r) for r in conn.execute(sql_leaves, args_leaves).fetchall()]

        sql_seg = f"""
            SELECT DISTINCT substr(substr(destination, ? + 1), 1,
                instr(substr(destination, ? + 1) || '/', '/') - 1) AS seg
            FROM library_files
            WHERE is_removed = 0
            {dest_sql}
              AND instr(substr(destination, ? + 1), '/') > 0
            {scope_sql}
        """
        args_seg = [plen, plen, *dest_args, plen, *scope_args]
        segs: list[str] = []
        for row in conn.execute(sql_seg, args_seg).fetchall():
            seg = (row["seg"] or "").strip()
            if seg:
                segs.append(seg)
        segs = sorted(set(segs), key=lambda s: s.lower())

    out_pairs: list[tuple[str, int]] = []
    for seg in segs:
        child_path = os.path.normpath(os.path.join(dp, seg))
        c = library_files_count_under_destination(child_path, scope_prefix)
        out_pairs.append((seg, c))

    leaf_rows.sort(key=lambda r: str(r.get("destination") or "").lower())
    return leaf_rows, out_pairs


def library_files_count_for_root(library_root: str) -> int:
    lr = (library_root or "").strip()
    if not lr:
        return 0
    with get_conn() as conn:
        row = conn.execute(
            "SELECT COUNT(*) AS c FROM library_files WHERE is_removed = 0 AND library_root = ?",
            (lr,),
        ).fetchone()
        return int(row["c"] or 0)


def library_files_count_under_path(
    library_root: str,
    dir_path: str,
    scope_prefix: str | None = None,
) -> int:
    """Count indexed files under dir_path (folder + all subfolders), optionally scoped."""
    lr = (library_root or "").strip()
    dp = os.path.normpath((dir_path or "").strip())
    if not lr or not dp:
        return 0
    lr_n = os.path.normpath(lr)
    extra_sql, extra_args = _library_scope_sql(scope_prefix)
    if os.path.normpath(dp) == lr_n:
        with get_conn() as conn:
            row = conn.execute(
                f"""
                SELECT COUNT(*) AS c FROM library_files
                WHERE is_removed = 0 AND library_root = ?
                {extra_sql}
                """,
                (lr, *extra_args),
            ).fetchone()
            return int(row["c"] or 0)
    p = dp.rstrip(os.sep) + os.sep
    with get_conn() as conn:
        row = conn.execute(
            f"""
            SELECT COUNT(*) AS c FROM library_files
            WHERE is_removed = 0 AND library_root = ? AND destination LIKE ?
            {extra_sql}
            """,
            (lr, p + "%", *extra_args),
        ).fetchone()
        return int(row["c"] or 0)


def library_files_expand_dir(
    library_root: str,
    dir_path: str,
    scope_prefix: str | None = None,
) -> tuple[list[dict], list[tuple[str, int]]]:
    """
    Immediate children under dir_path: leaf rows and (subdir_name, subtree_count) pairs.
    Uses targeted SQL (no full-table load).
    """
    lr = (library_root or "").strip()
    dp = os.path.normpath((dir_path or "").strip())
    if not lr or not dp:
        return [], []
    p = dp.rstrip(os.sep) + os.sep
    plen = len(p)
    extra_sql, extra_args = _library_scope_sql(scope_prefix)

    with get_conn() as conn:
        sql_leaves = f"""
            SELECT * FROM library_files
            WHERE is_removed = 0 AND library_root = ?
              AND destination LIKE ?
              AND instr(substr(destination, ? + 1), '/') = 0
              {extra_sql}
        """
        args_leaves = [lr, p + "%", plen, *extra_args]
        leaf_rows = [dict(r) for r in conn.execute(sql_leaves, args_leaves).fetchall()]

        sql_seg = f"""
            SELECT DISTINCT substr(substr(destination, ? + 1), 1,
                instr(substr(destination, ? + 1) || '/', '/') - 1) AS seg
            FROM library_files
            WHERE is_removed = 0 AND library_root = ?
              AND destination LIKE ?
              AND instr(substr(destination, ? + 1), '/') > 0
              {extra_sql}
        """
        args_seg = [plen, plen, lr, p + "%", plen, *extra_args]
        segs: list[str] = []
        for row in conn.execute(sql_seg, args_seg).fetchall():
            seg = (row["seg"] or "").strip()
            if seg:
                segs.append(seg)
        segs = sorted(set(segs), key=lambda s: s.lower())

    out_pairs: list[tuple[str, int]] = []
    for seg in segs:
        child_path = os.path.normpath(os.path.join(dp, seg))
        c = library_files_count_under_path(lr, child_path, scope_prefix)
        out_pairs.append((seg, c))

    leaf_rows.sort(key=lambda r: str(r.get("destination") or "").lower())
    return leaf_rows, out_pairs


def library_files_find_processed_match_for_stem(stem: str) -> int | None:
    """First filed processed_files row whose destination basename stem matches."""
    st = (stem or "").strip()
    if not st:
        return None
    with get_conn() as conn:
        rows = conn.execute(
            """
            SELECT id, destination FROM processed_files
            WHERE status = 'filed' AND destination IS NOT NULL AND TRIM(destination) != ''
            """,
        ).fetchall()
    for r in rows:
        dest = (r["destination"] or "").strip()
        if not dest:
            continue
        try:
            if Path(dest).stem == st:
                return int(r["id"])
        except Exception:
            continue
    return None


def library_files_duplicate_groups() -> list[dict]:
    """Groups of 2+ active files sharing effective phash (3 then 2 then 1).

    Missing paths are excluded without deleting their records (storage may be offline).
    Within each phash bucket we dedupe by case-folded destination so a
    stale index row (e.g. the file was originally indexed as `.MKV` and
    later re-indexed as `.mkv` without the old row being marked removed)
    doesn't surface as a "duplicate" of itself. When two rows collide on
    the casefolded key we prefer the one whose destination still exists
    on disk — that's the row the user can actually act on.
    """
    from pathlib import Path
    rows = library_files_list_active_rows()
    buckets: dict[str, list[dict]] = {}
    for r in rows:
        p3 = (r.get("phash_3") or "").strip()
        p2 = (r.get("phash_2") or "").strip()
        p1 = (r.get("phash_1") or "").strip()
        eff = p3 or p2 or p1
        if not eff:
            continue
        buckets.setdefault(eff, []).append(r)
    out = []
    for ph, members in sorted(buckets.items(), key=lambda x: x[0]):
        if len(members) < 2:
            continue
        seen: dict[str, dict] = {}
        for m in members:
            dest = (m.get("destination") or "").strip()
            if not dest:
                continue
            try:
                if not Path(dest).is_file():
                    continue
            except OSError:
                continue
            key = dest.casefold()
            prev = seen.get(key)
            if prev is None:
                seen[key] = m
                continue
            # Collision on case-folded path: prefer the row whose file
            # actually exists on disk over a stale index entry.
            try:
                prev_exists = Path(prev.get("destination") or "").is_file()
            except OSError:
                prev_exists = False
            try:
                cur_exists = Path(dest).is_file()
            except OSError:
                cur_exists = False
            if cur_exists and not prev_exists:
                seen[key] = m
        unique_members = list(seen.values())
        if len(unique_members) < 2:
            continue
        out.append({"phash": ph, "files": unique_members})
    return out


def library_files_active_matching_phash(phash: str) -> list[dict]:
    """
    Active library_files rows whose effective phash (phash_3 → phash_2 → phash_1)
    equals the given string. Uses OR match on stored columns, then filters to effective phash.
    """
    ph = (phash or "").strip()
    if not ph:
        return []
    with get_conn() as conn:
        cur = conn.execute(
            """
            SELECT * FROM library_files
            WHERE is_removed = 0
              AND (
                TRIM(COALESCE(phash_1, '')) = ?
                OR TRIM(COALESCE(phash_2, '')) = ?
                OR TRIM(COALESCE(phash_3, '')) = ?
              )
            """,
            (ph, ph, ph),
        )
        rows = [dict(r) for r in cur.fetchall()]
    out: list[dict] = []
    for r in rows:
        p3 = (r.get("phash_3") or "").strip()
        p2 = (r.get("phash_2") or "").strip()
        p1 = (r.get("phash_1") or "").strip()
        eff = p3 or p2 or p1
        if eff == ph:
            out.append(r)
    return out


def library_files_mark_duplicate_pending(row_ids: list[int]) -> None:
    """Set duplicate_review_pending=1 for the given row IDs."""
    ids = [int(x) for x in row_ids if x is not None]
    if not ids:
        return
    placeholders = ",".join("?" * len(ids))
    now = _iso_now()
    with get_conn() as conn:
        conn.execute(
            f"UPDATE library_files SET duplicate_review_pending = 1, updated_at = ? "
            f"WHERE id IN ({placeholders})",
            (now, *ids),
        )
        conn.commit()


def library_files_clear_duplicate_pending(row_id: int) -> None:
    """Clear duplicate_review_pending after manual resolution."""
    with get_conn() as conn:
        conn.execute(
            """
            UPDATE library_files SET duplicate_review_pending = 0, updated_at = ?
            WHERE id = ?
            """,
            (_iso_now(), int(row_id)),
        )
        conn.commit()


def library_files_set_duplicate_ignored_for_phash(phash: str, ignored: int) -> int:
    """
    Set duplicate_ignored (0 or 1) for every active library_files row whose effective
    phash (phash_3 → phash_2 → phash_1) equals phash. Returns number of rows updated.
    """
    ph = (phash or "").strip()
    if not ph:
        return 0
    want = 1 if int(ignored) else 0
    rows = library_files_list_active_rows()
    ids: list[int] = []
    for r in rows:
        p3 = (r.get("phash_3") or "").strip()
        p2 = (r.get("phash_2") or "").strip()
        p1 = (r.get("phash_1") or "").strip()
        eff = p3 or p2 or p1
        if eff == ph:
            ids.append(int(r["id"]))
    if not ids:
        return 0
    now = _iso_now()
    placeholders = ",".join("?" * len(ids))
    with get_conn() as conn:
        conn.execute(
            f"""
            UPDATE library_files SET duplicate_ignored = ?, updated_at = ?
            WHERE id IN ({placeholders})
            """,
            (want, now, *ids),
        )
        conn.commit()
    return len(ids)


def library_files_count_removed() -> int:
    with get_conn() as conn:
        row = conn.execute(
            "SELECT COUNT(*) AS c FROM library_files WHERE is_removed = 1"
        ).fetchone()
        return int(row["c"] or 0)


def library_files_clean_removed(*, purge_linked_processed_files: bool) -> dict:
    """Delete is_removed rows; optionally delete linked processed_files."""
    removed_ids: list[int] = []
    pf_ids: list[int] = []
    with get_conn() as conn:
        cur = conn.execute(
            "SELECT id, source_record_id FROM library_files WHERE is_removed = 1"
        )
        for r in cur.fetchall():
            removed_ids.append(int(r["id"]))
            sid = r["source_record_id"]
            if sid is not None and purge_linked_processed_files:
                pf_ids.append(int(sid))
        conn.execute("DELETE FROM library_files WHERE is_removed = 1")
        pf_deleted = 0
        if purge_linked_processed_files:
            for pid in set(pf_ids):
                c2 = conn.execute("DELETE FROM processed_files WHERE id = ?", (pid,))
                pf_deleted += c2.rowcount or 0
        conn.commit()
    return {
        "library_files_deleted": len(removed_ids),
        "processed_files_deleted": pf_deleted,
    }


# ---------------------------------------------------------------------------
# Auth
# ---------------------------------------------------------------------------

def get_password_hash() -> str | None:
    with get_conn() as conn:
        cur = conn.execute("SELECT password_hash, session_hours FROM auth WHERE id = 1")
        row = cur.fetchone()
        return row["password_hash"] if row else None


def get_session_hours() -> int:
    """Back-compat shim — derive from session_minutes (authoritative)."""
    return max(1, int(round(get_session_minutes() / 60)))


def set_password(hashed: str) -> None:
    with get_conn() as conn:
        conn.execute("UPDATE auth SET password_hash = ? WHERE id = 1", (hashed,))
        conn.execute("DELETE FROM sessions")
        conn.commit()


def get_session_minutes() -> int:
    with get_conn() as conn:
        cur = conn.execute("SELECT session_minutes FROM auth WHERE id = 1")
        row = cur.fetchone()
        return row["session_minutes"] if row else 1440


def set_session_minutes(minutes: int) -> None:
    from datetime import timedelta
    cap = (datetime.now() + timedelta(minutes=minutes)).isoformat()
    with get_conn() as conn:
        conn.execute(
            "UPDATE auth SET session_minutes = ?, session_hours = ? WHERE id = 1",
            (int(minutes), max(1, int(round(minutes / 60)))),
        )
        # Shorter settings take effect for existing sessions without reviving
        # expired sessions or extending sessions belonging to idle devices.
        conn.execute("UPDATE sessions SET expires_at = ? WHERE expires_at > ?", (cap, cap))
        conn.commit()


def set_session_hours(hours: int) -> None:
    """Back-compat shim; routes through the minutes setter."""
    set_session_minutes(int(hours) * 60)


def create_session(token: str, minutes: int) -> None:
    from datetime import timedelta
    now = datetime.now()
    expires = now + timedelta(minutes=minutes)
    with get_conn() as conn:
        conn.execute(
            "INSERT OR REPLACE INTO sessions (token, created_at, expires_at) VALUES (?, ?, ?)",
            (token, now.isoformat(), expires.isoformat())
        )
        conn.commit()


def validate_session(token: str) -> bool:
    """Pure read — return True iff the session exists and has not
    idle-expired. Does NOT slide the window. Sliding happens only via
    :func:`touch_session`, called from the heartbeat endpoint triggered
    by real user input (mouse / keyboard / touch). Background polls
    therefore can no longer keep an abandoned tab signed in forever.
    """
    if not token:
        return False
    with get_conn() as conn:
        cur = conn.execute(
            "SELECT expires_at FROM sessions WHERE token = ?", (token,)
        )
        row = cur.fetchone()
        if not row:
            return False
        now = datetime.now()
        expires_at = datetime.fromisoformat(row["expires_at"])
        if expires_at < now:
            conn.execute("DELETE FROM sessions WHERE token = ?", (token,))
            conn.commit()
            return False
        return True


def touch_session(token: str) -> int:
    """Slide the session's idle window forward. Returns remaining
    seconds after the slide (0 if the session does not exist)."""
    if not token:
        return 0
    from datetime import timedelta
    with get_conn() as conn:
        cur = conn.execute("SELECT 1 FROM sessions WHERE token = ?", (token,))
        if not cur.fetchone():
            return 0
        mcur = conn.execute("SELECT session_minutes FROM auth WHERE id = 1")
        mrow = mcur.fetchone()
        minutes = mrow["session_minutes"] if mrow else 1440
        now = datetime.now()
        expires = now + timedelta(minutes=minutes)
        updated = conn.execute(
            "UPDATE sessions SET expires_at = ? WHERE token = ? AND expires_at > ?",
            (expires.isoformat(), token, now.isoformat()),
        )
        conn.commit()
        return int(minutes) * 60 if updated.rowcount else 0


def get_session_remaining_seconds(token: str) -> int:
    """Seconds remaining until idle expiry. 0 if expired or unknown."""
    if not token:
        return 0
    with get_conn() as conn:
        cur = conn.execute(
            "SELECT expires_at FROM sessions WHERE token = ?", (token,)
        )
        row = cur.fetchone()
        if not row:
            return 0
        try:
            expires_at = datetime.fromisoformat(row["expires_at"])
        except ValueError:
            return 0
        remaining = (expires_at - datetime.now()).total_seconds()
        return max(0, int(remaining))


def delete_session(token: str) -> None:
    with get_conn() as conn:
        conn.execute("DELETE FROM sessions WHERE token = ?", (token,))
        conn.commit()


def purge_expired_sessions() -> None:
    with get_conn() as conn:
        conn.execute("DELETE FROM sessions WHERE expires_at < ?",
                     (datetime.now().isoformat(),))
        conn.commit()


# ---------------------------------------------------------------------------
# Scene-grab provenance — links download-client jobs to the source scene
# they were grabbed from on /scenes.
# ---------------------------------------------------------------------------

def record_scene_grab(
    release_title: str,
    guid: str,
    source_db: str,
    source_id: str,
    source_title: str = "",
    source_studio: str = "",
    source_performers: list[str] | None = None,
    source_poster_url: str = "",
    source_date: str = "",
    download_url: str = "",
    kind: str = "scene",
    ts_uid: str = "",
    client_kind: str = "",
    client_job_id: str = "",
    final_name: str = "",
) -> int:
    """Persist the link from a download client job to the scene it was
    grabbed from on /scenes. Stores layered match keys — strongest
    first:
      1. `(client_kind, client_job_id)` — opaque ID the client returns
         from append/add/torrent-add. Stable across renames.
      2. `final_name` — canonical top-level on-disk name we asked the
         client to use, matched against the watched folder.
      3. `ts_uid` — short tag injected into the title; survives most
         renames as a substring on the eventual filename.
      4. `download_url` / `guid` / `release_title` — soft fallbacks.
    Idempotent: re-grabbing the same release just appends another row;
    the lookup picks the most recent. Returns the inserted row id so
    the caller can stamp client_job_id later if the ID isn't known
    until after the client responds."""
    rt = (release_title or "").strip()
    if not rt:
        return 0
    perfs_json = json.dumps([p for p in (source_performers or []) if p])
    k = (kind or "scene").strip().lower()
    if k not in ("scene", "movie"):
        k = "scene"
    with get_conn() as conn:
        cur = conn.execute(
            """
            INSERT INTO scene_grab_log
                (release_title, guid, download_url, source_db, source_id,
                 kind, ts_uid, source_title, source_studio, source_performers,
                 source_poster_url, source_date,
                 client_kind, client_job_id, final_name,
                 created_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                rt, (guid or "").strip(), (download_url or "").strip(),
                (source_db or "").strip(), (source_id or "").strip(),
                k, (ts_uid or "").strip(),
                source_title or "", source_studio or "", perfs_json,
                source_poster_url or "", source_date or "",
                (client_kind or "").strip().lower(),
                (client_job_id or "").strip(),
                (final_name or "").strip(),
                datetime.now().isoformat(timespec="seconds"),
            ),
        )
        conn.commit()
        return int(cur.lastrowid or 0)


def update_scene_grab_client_job(grab_id: int, client_kind: str = "",
                                  client_job_id: str = "", final_name: str = "") -> None:
    """Stamp the client-returned identifiers onto an existing
    scene_grab_log row. Used when the grab is recorded before the
    client call and we learn the job ID from the client's response."""
    if not grab_id:
        return
    sets = []
    args: list[str | int] = []
    if client_kind:
        sets.append("client_kind = ?")
        args.append((client_kind or "").strip().lower())
    if client_job_id:
        sets.append("client_job_id = ?")
        args.append((client_job_id or "").strip())
    if final_name:
        sets.append("final_name = ?")
        args.append((final_name or "").strip())
    if not sets:
        return
    args.append(int(grab_id))
    with get_conn() as conn:
        conn.execute(
            f"UPDATE scene_grab_log SET {', '.join(sets)} WHERE id = ?",
            tuple(args),
        )
        conn.commit()


def lookup_scene_grab_by_client_job(client_kind: str, client_job_id: str) -> dict | None:
    """Find the most recent un-consumed scene_grab_log row for a given
    download-client job. The (kind, id) pair is the strongest match
    we have because the client owns it — survives every rename and
    unpack. Returns None if the row was already consumed (so a
    duplicate grab can't be auto-filed twice)."""
    ck = (client_kind or "").strip().lower()
    cj = (client_job_id or "").strip()
    if not ck or not cj:
        return None
    with get_conn() as conn:
        cur = conn.execute(
            """
            SELECT * FROM scene_grab_log
            WHERE consumed_at IS NULL
              AND LOWER(client_kind) = ?
              AND client_job_id = ?
            ORDER BY created_at DESC
            LIMIT 1
            """,
            (ck, cj),
        )
        row = cur.fetchone()
        return dict(row) if row else None


def lookup_scene_grab_by_final_name(name: str) -> dict | None:
    """Find the most recent un-consumed scene_grab_log row whose
    `final_name` matches the on-disk entry name (case-insensitive
    exact). Used by the download-watch handler to recover a row when
    the [ts-XXXXXXXX] tag has been stripped by the client/unpacker
    but the canonical job name is still on disk."""
    n = (name or "").strip()
    if not n:
        return None
    with get_conn() as conn:
        cur = conn.execute(
            """
            SELECT * FROM scene_grab_log
            WHERE consumed_at IS NULL
              AND LOWER(final_name) = LOWER(?)
            ORDER BY created_at DESC
            LIMIT 1
            """,
            (n,),
        )
        row = cur.fetchone()
        return dict(row) if row else None


def lookup_scene_grab_by_ts_uid(ts_uid: str) -> dict | None:
    """Direct lookup by the Top-Shelf-injected uid extracted from a
    `[ts-XXXXXXXX]` tag in the filename. Bulletproof match key —
    survives any client-side renaming because the tag rides along
    inside the job name itself."""
    uid = (ts_uid or "").strip().lower()
    if not uid:
        return None
    with get_conn() as conn:
        cur = conn.execute(
            """
            SELECT * FROM scene_grab_log
            WHERE LOWER(ts_uid) = ?
            ORDER BY created_at DESC
            LIMIT 1
            """,
            (uid,),
        )
        row = cur.fetchone()
        return dict(row) if row else None


def lookup_scene_grab_for_filename(filename: str) -> dict | None:
    """Find the most recent un-consumed scene_grab_log row whose
    `release_title` matches the file's name. Used by `process_single`
    on /scenes-initiated downloads to short-circuit phash-based
    matching when we already know the source scene from the grab.

    Match strategy (case-insensitive, all in one query):
      • exact full filename
      • the filename's stem (no extension)
      • the release_title is a prefix of the stem
      • the stem is a prefix of the release_title
    The prefix variants catch the common case where the client adds
    `.mkv` / `.mp4` to the release name, or where the unpack drops a
    `.s01e02-WRB.mkv` style suffix off a Movies-grabbed scene.

    Returns the most recently created un-consumed row or None.
    Consumed rows (already auto-filed) are excluded so a duplicate
    grab of the same release can't trigger a double-file."""
    fn = (filename or "").strip()
    if not fn:
        return None
    stem = Path(fn).stem
    fn_l = fn.lower()
    stem_l = stem.lower()
    with get_conn() as conn:
        cur = conn.execute(
            """
            SELECT * FROM scene_grab_log
            WHERE consumed_at IS NULL
              AND (
                LOWER(release_title) = ?
                OR LOWER(release_title) = ?
                OR LOWER(?) LIKE LOWER(release_title) || '%'
                OR LOWER(release_title) LIKE LOWER(?) || '%'
              )
            ORDER BY created_at DESC
            LIMIT 1
            """,
            (fn_l, stem_l, stem_l, stem_l),
        )
        row = cur.fetchone()
        return dict(row) if row else None


def mark_scene_grab_consumed(grab_id: int) -> None:
    """Stamp `consumed_at` on a scene_grab_log row so it won't be
    re-applied to another file. Called after a successful auto-file
    from a grab tag."""
    if not grab_id:
        return
    with get_conn() as conn:
        conn.execute(
            "UPDATE scene_grab_log SET consumed_at = ? WHERE id = ?",
            (datetime.now().isoformat(timespec="seconds"), int(grab_id)),
        )
        conn.commit()


def purge_orphan_scene_grabs(max_age_days: int = 30) -> int:
    """Delete scene_grab_log rows that are either already consumed and
    older than 7 days, or unconsumed and older than `max_age_days`.
    Keeps the table from growing forever — pending grabs that never
    make it to disk fall off after a month, used grabs fall off
    quickly (the source_scene poster has already been displayed by
    then). Returns the number of rows deleted."""
    from datetime import timedelta
    now = datetime.now()
    consumed_cutoff = (now - timedelta(days=7)).isoformat(timespec="seconds")
    pending_cutoff = (now - timedelta(days=max_age_days)).isoformat(timespec="seconds")
    with get_conn() as conn:
        cur = conn.execute(
            """
            DELETE FROM scene_grab_log
            WHERE (consumed_at IS NOT NULL AND consumed_at < ?)
               OR (consumed_at IS NULL AND created_at < ?)
            """,
            (consumed_cutoff, pending_cutoff),
        )
        conn.commit()
        return cur.rowcount or 0


def enrich_download_items_with_source_scene(items: list[dict]) -> None:
    """Attach a `source_scene` dict to each download item that we have
    a scene-grab record for.

    Match priority (strongest stable identifier first):
      1. `ts_uid` — the Top-Shelf uid we injected into the job name as
         `[ts-XXXXXXXX]` at grab time. Survives every client rename.
      2. `download_url` — the magnet / NZB URL we sent to the client,
         which the client preserves verbatim per job.
      3. `guid` — the prowlarr GUID, exposed by some clients.
      4. `release_title` — the job name (case-insensitive against the
         release_title we stored at grab time, plus stem/basename).

    Each download collector populates `it["source_url"]`, `it["guid"]`,
    and `it["ts_uid"]` (extracted from the name) where it can. Title
    fallback only fires when nothing stronger matched. Most-recent
    grab wins on collisions."""
    if not items:
        return
    uids: set[str] = set()
    title_keys: set[str] = set()
    guids: set[str] = set()
    urls: set[str] = set()
    for it in items:
        ux = (it.get("ts_uid") or "").strip().lower()
        if ux:
            uids.add(ux)
        n = (it.get("name") or "").strip()
        if n:
            title_keys.add(n.lower())
            title_keys.add(Path(n).stem.lower())
            title_keys.add(Path(n).name.lower())
        g = (it.get("guid") or "").strip()
        if g:
            guids.add(g)
        u = (it.get("source_url") or "").strip()
        if u:
            urls.add(u)
    if not (uids or title_keys or guids or urls):
        return
    rows: list[dict] = []
    with get_conn() as conn:
        if uids:
            placeholders = ",".join("?" for _ in uids)
            cur = conn.execute(
                f"""
                SELECT * FROM scene_grab_log
                WHERE LOWER(ts_uid) IN ({placeholders})
                ORDER BY created_at DESC
                """,
                list(uids),
            )
            rows.extend(dict(r) for r in cur.fetchall())
        if urls:
            placeholders = ",".join("?" for _ in urls)
            cur = conn.execute(
                f"""
                SELECT * FROM scene_grab_log
                WHERE download_url IN ({placeholders})
                ORDER BY created_at DESC
                """,
                list(urls),
            )
            rows.extend(dict(r) for r in cur.fetchall())
        if guids:
            placeholders = ",".join("?" for _ in guids)
            cur = conn.execute(
                f"""
                SELECT * FROM scene_grab_log
                WHERE guid IN ({placeholders})
                ORDER BY created_at DESC
                """,
                list(guids),
            )
            rows.extend(dict(r) for r in cur.fetchall())
        if title_keys:
            placeholders = ",".join("?" for _ in title_keys)
            cur = conn.execute(
                f"""
                SELECT * FROM scene_grab_log
                WHERE LOWER(release_title) IN ({placeholders})
                ORDER BY created_at DESC
                """,
                list(title_keys),
            )
            rows.extend(dict(r) for r in cur.fetchall())
    if not rows:
        return
    # Lookup tables keyed by each match identifier; first row per key
    # wins (rows already sorted DESC by created_at).
    by_uid:   dict[str, dict] = {}
    by_url:   dict[str, dict] = {}
    by_guid:  dict[str, dict] = {}
    by_title: dict[str, dict] = {}
    for r in rows:
        ux = (r.get("ts_uid") or "").lower()
        if ux and ux not in by_uid:
            by_uid[ux] = r
        u = (r.get("download_url") or "")
        if u and u not in by_url:
            by_url[u] = r
        g = (r.get("guid") or "")
        if g and g not in by_guid:
            by_guid[g] = r
        rt = (r.get("release_title") or "").lower()
        if rt and rt not in by_title:
            by_title[rt] = r
    for it in items:
        ux = (it.get("ts_uid") or "").strip().lower()
        u = (it.get("source_url") or "").strip()
        g = (it.get("guid") or "").strip()
        n = (it.get("name") or "").strip().lower()
        match = None
        if ux:
            match = by_uid.get(ux)
        if not match and u:
            match = by_url.get(u)
        if not match and g:
            match = by_guid.get(g)
        if not match and n:
            match = by_title.get(n) or by_title.get(Path(n).stem.lower())
        if not match:
            continue
        try:
            performers = json.loads(match.get("source_performers") or "[]")
        except Exception:
            performers = []
        it["source_scene"] = {
            "db":         match.get("source_db") or "",
            "id":         match.get("source_id") or "",
            "kind":       (match.get("kind") or "scene"),
            "title":      match.get("source_title") or "",
            "studio":     match.get("source_studio") or "",
            "performers": performers if isinstance(performers, list) else [],
            "poster_url": match.get("source_poster_url") or "",
            "date":       match.get("source_date") or "",
        }


# ---------------------------------------------------------------------------
# Prowlarr indexer cache
# ---------------------------------------------------------------------------

def get_cached_indexers() -> list[dict]:
    with get_conn() as conn:
        cur = conn.execute("SELECT id, name, protocol FROM prowlarr_indexers ORDER BY id")
        return [{"id": r["id"], "name": r["name"], "protocol": r["protocol"]} for r in cur.fetchall()]


def cache_indexers(indexers: list[dict]) -> None:
    with get_conn() as conn:
        conn.execute("DELETE FROM prowlarr_indexers")
        for idx in indexers:
            conn.execute(
                "INSERT INTO prowlarr_indexers (id, name, protocol, fetched_at) VALUES (?, ?, ?, ?)",
                (idx["id"], idx["name"], idx["protocol"], datetime.now().isoformat())
            )
        conn.commit()


def clear_indexer_cache() -> None:
    with get_conn() as conn:
        conn.execute("DELETE FROM prowlarr_indexers")
        conn.commit()


# ---------------------------------------------------------------------------
# IAFD enrichment — persisted performer filmography + scene breakdowns.
#
# Write-through from the existing scrapers in main.py: whenever we hit
# IAFD and parse a performer's filmography or a film's scene breakdowns,
# we also upsert into these tables so the data accretes durably and
# survives restarts. Reads are opportunistic for now (step 1: tables +
# write-through only); a later step hooks library UI + background
# trickle worker off the same tables.
# ---------------------------------------------------------------------------


def iafd_upsert_film(url: str, title: str, year: str = "",
                     studio: str = "") -> None:
    """Insert or update a film record. last_scraped is touched only when
    we have real metadata (title + year) — thin placeholders inserted
    from a performer filmography row don't claim freshness, so the
    background worker still picks them up for full scraping later."""
    if not url or not title:
        return
    now = datetime.now().isoformat(timespec="seconds")
    with get_conn() as conn:
        conn.execute(
            """
            INSERT INTO iafd_films (url, title, year, studio, last_scraped)
            VALUES (?, ?, ?, ?, ?)
            ON CONFLICT(url) DO UPDATE SET
                title        = excluded.title,
                year         = COALESCE(NULLIF(excluded.year, ''), iafd_films.year),
                studio       = COALESCE(NULLIF(excluded.studio, ''), iafd_films.studio),
                last_scraped = excluded.last_scraped
            """,
            (url, title, year or "", studio or "", now),
        )
        conn.commit()


def iafd_upsert_performer_filmography(
    performer_url: str,
    performer_name: str,
    films: list[dict],
) -> None:
    """Save a performer's full filmography in one transaction. Replaces
    the existing performer→film links so stale entries disappear when
    IAFD rewrites a performer's page. Each ``films`` dict is
    {url, title, year, studio}."""
    if not performer_url or not performer_name:
        return
    now = datetime.now().isoformat(timespec="seconds")
    years = [f.get("year") for f in films if f.get("year")]
    first_year = min(years) if years else None
    last_year = max(years) if years else None
    with get_conn() as conn:
        conn.execute(
            """
            INSERT INTO iafd_performers (url, name, last_scraped, film_count, first_year, last_year)
            VALUES (?, ?, ?, ?, ?, ?)
            ON CONFLICT(url) DO UPDATE SET
                name         = excluded.name,
                last_scraped = excluded.last_scraped,
                film_count   = excluded.film_count,
                first_year   = excluded.first_year,
                last_year    = excluded.last_year
            """,
            (performer_url, performer_name, now, len(films), first_year, last_year),
        )
        for f in films:
            fu = (f.get("url") or "").strip()
            ft = (f.get("title") or "").strip()
            if not fu or not ft:
                continue
            conn.execute(
                """
                INSERT INTO iafd_films (url, title, year, studio)
                VALUES (?, ?, ?, ?)
                ON CONFLICT(url) DO UPDATE SET
                    title  = excluded.title,
                    year   = COALESCE(NULLIF(excluded.year, ''), iafd_films.year),
                    studio = COALESCE(NULLIF(excluded.studio, ''), iafd_films.studio)
                """,
                (fu, ft, f.get("year") or "", f.get("studio") or ""),
            )
        # Rebuild the link set for this performer: delete existing, then
        # insert current. Films themselves are untouched so other
        # performers' joins aren't affected.
        conn.execute(
            "DELETE FROM iafd_performer_films WHERE performer_url = ?",
            (performer_url,),
        )
        for f in films:
            fu = (f.get("url") or "").strip()
            if not fu:
                continue
            conn.execute(
                "INSERT OR IGNORE INTO iafd_performer_films (performer_url, film_url) VALUES (?, ?)",
                (performer_url, fu),
            )
        conn.commit()


def iafd_upsert_scene_breakdowns(film_url: str, scenes: list[dict]) -> None:
    """Persist a film's scene breakdown. Each ``scenes`` dict is
    {number, label, cast: [names...]}. Replaces the film's existing
    rows wholesale — breakdowns don't usually change post-release but
    IAFD does occasionally correct cast lists."""
    if not film_url:
        return
    import json as _json
    with get_conn() as conn:
        conn.execute("DELETE FROM iafd_film_scenes WHERE film_url = ?", (film_url,))
        for sc in scenes or []:
            number = sc.get("number")
            if number is None:
                continue
            label = sc.get("label") or f"Scene {number}"
            cast = [n for n in (sc.get("cast") or []) if n]
            conn.execute(
                """
                INSERT INTO iafd_film_scenes (film_url, scene_number, label, cast_json)
                VALUES (?, ?, ?, ?)
                """,
                (film_url, int(number), label, _json.dumps(cast, ensure_ascii=False)),
            )
        conn.commit()


def iafd_get_filmography(performer_url: str) -> list[dict]:
    """Return a performer's stored filmography as
    ``[{url, title, year, studio}, ...]`` ordered by year desc then
    title asc. Empty list when the performer hasn't been scraped yet."""
    if not performer_url:
        return []
    with get_conn() as conn:
        cur = conn.execute(
            """
            SELECT f.url, f.title, f.year, f.studio
            FROM iafd_performer_films pf
            JOIN iafd_films f ON f.url = pf.film_url
            WHERE pf.performer_url = ?
            ORDER BY COALESCE(f.year, '') DESC, f.title COLLATE NOCASE ASC
            """,
            (performer_url,),
        )
        return [
            {"url": r["url"], "title": r["title"],
             "year": r["year"] or "", "studio": r["studio"] or ""}
            for r in cur.fetchall()
        ]


def iafd_get_scene_breakdowns(film_url: str) -> list[dict]:
    """Return a film's stored scene breakdowns as
    ``[{number, label, cast:[...]}, ...]``. Empty list when the film
    hasn't been scraped yet or had no breakdown section."""
    if not film_url:
        return []
    import json as _json
    with get_conn() as conn:
        cur = conn.execute(
            """
            SELECT scene_number, label, cast_json
            FROM iafd_film_scenes
            WHERE film_url = ?
            ORDER BY scene_number ASC
            """,
            (film_url,),
        )
        out = []
        for r in cur.fetchall():
            try:
                cast = _json.loads(r["cast_json"] or "[]")
            except Exception:
                cast = []
            out.append({
                "number": int(r["scene_number"]),
                "label": r["label"] or "",
                "cast": cast if isinstance(cast, list) else [],
            })
        return out


def iafd_get_performer_by_url(performer_url: str) -> dict | None:
    if not performer_url:
        return None
    with get_conn() as conn:
        cur = conn.execute(
            "SELECT url, name, last_scraped, film_count, first_year, last_year "
            "FROM iafd_performers WHERE url = ?",
            (performer_url,),
        )
        r = cur.fetchone()
        return dict(r) if r else None


def iafd_get_performer_by_name(name: str) -> dict | None:
    if not name:
        return None
    with get_conn() as conn:
        cur = conn.execute(
            "SELECT url, name, last_scraped, film_count, first_year, last_year "
            "FROM iafd_performers WHERE name = ? COLLATE NOCASE",
            (name,),
        )
        r = cur.fetchone()
        return dict(r) if r else None


def iafd_trickle_candidates(stale_threshold_iso: str) -> list[dict]:
    """Return the list of library performers the trickle worker can
    consider scraping next, left-joined against iafd_performers so the
    worker can tell scraped / stale / never-scraped apart.

    ``stale_threshold_iso`` is an ISO timestamp; performers scraped
    at-or-before this count as stale. Use (now - refresh_days) to get
    the usual refresh rule.

    Returns dicts shaped::

        {"folder_name": "Cytherea", "last_scraped": "...", "is_scraped": bool}

    Ordered: never-scraped first (NULL last_scraped sorts first with the
    CASE trick), then stalest first. Caller decides whether to promote
    queue-mentioned rows to the top.
    """
    with get_conn() as conn:
        cur = conn.execute(
            """
            SELECT fe.folder_name AS folder_name,
                   ip.last_scraped AS last_scraped,
                   ip.url          AS iafd_url
            FROM favourite_entities fe
            LEFT JOIN iafd_performers ip
              ON ip.name = fe.folder_name COLLATE NOCASE
            WHERE fe.kind = 'performer'
              AND (ip.last_scraped IS NULL OR ip.last_scraped <= ?)
            ORDER BY
                CASE WHEN ip.last_scraped IS NULL THEN 0 ELSE 1 END ASC,
                ip.last_scraped ASC,
                fe.folder_name COLLATE NOCASE ASC
            """,
            (stale_threshold_iso,),
        )
        return [
            {
                "folder_name": r["folder_name"],
                "last_scraped": r["last_scraped"] or "",
                "iafd_url": r["iafd_url"] or "",
                "is_scraped": bool(r["last_scraped"]),
            }
            for r in cur.fetchall()
        ]


def iafd_performer_count() -> int:
    """Total performers persisted in the enrichment table — used for
    status readouts / UI."""
    with get_conn() as conn:
        cur = conn.execute("SELECT COUNT(*) AS c FROM iafd_performers")
        r = cur.fetchone()
        return int(r["c"]) if r else 0


# ── Scene fingerprint crosswalk (option-3 phash lookup) ──────────────

def scene_fingerprints_upsert(source: str, scene_id: str, fingerprints: list[dict]) -> int:
    """Persist fingerprints for a stash-box scene. Each entry is a dict
    with at least `hash` and `algorithm`; `duration` is optional. The
    table has a composite primary key (source, scene_id, phash) so
    repeat calls are idempotent. Returns count of rows inserted."""
    src = (source or "").strip().lower()
    sid = (scene_id or "").strip()
    if not src or not sid or not fingerprints:
        return 0
    now = datetime.now(timezone.utc).isoformat()
    inserted = 0
    with get_conn() as conn:
        for fp in fingerprints:
            if not isinstance(fp, dict):
                continue
            phash = (fp.get("hash") or "").strip().lower()
            if not phash:
                continue
            try:
                conn.execute(
                    "INSERT OR REPLACE INTO scene_fingerprints "
                    "(source, scene_id, phash, algorithm, duration, fetched_at) "
                    "VALUES (?, ?, ?, ?, ?, ?)",
                    (
                        src, sid, phash,
                        (fp.get("algorithm") or "").upper() or None,
                        int(fp.get("duration") or 0) or None,
                        now,
                    ),
                )
                inserted += 1
            except sqlite3.OperationalError:
                pass
        conn.commit()
    return inserted


def nearby_phashes(phash, filename, max_bits=12):
    """Rank cached PHASH values only. Collapse alternate hashes for one result."""
    import re
    valid = re.compile(r'[0-9a-fA-F]{16}').fullmatch
    if not isinstance(phash, str) or not valid(phash):
        raise ValueError('Expected a 16-digit hexadecimal pHash')
    target = int(phash, 16)

    def distance(value):
        if isinstance(value, str) and valid(value):
            return (int(value, 16) ^ target).bit_count()
        return 65

    with get_conn() as conn:
        conn.create_function('review_phash_distance', 1, distance, deterministic=True)
        try:
            rows = conn.execute("""
                SELECT * FROM (
                    SELECT source,scene_id AS identity,scene_id AS label,
                           MIN(review_phash_distance(phash)) AS bits
                    FROM scene_fingerprints WHERE UPPER(algorithm)='PHASH'
                    GROUP BY source,scene_id
                    UNION ALL
                    SELECT 'Library',destination,current_filename,
                           MIN(review_phash_distance(phash_1),review_phash_distance(phash_2),
                               review_phash_distance(phash_3))
                    FROM library_files WHERE is_removed=0
                    UNION ALL
                    SELECT 'Queue',filename,filename,review_phash_distance(phash)
                    FROM processed_files WHERE filename<>? AND phash IS NOT NULL
                      AND status NOT IN ('filed','removed')
                      AND filename NOT LIKE '.%' AND filename NOT LIKE '%/.%'
                ) WHERE bits<=? ORDER BY bits,source,label,identity LIMIT 20
            """, (filename,max_bits)).fetchall()
        finally:
            conn.create_function('review_phash_distance', 1, None)
    return [dict(row) for row in rows]


def scene_fingerprints_match_phashes(phashes: list[str]) -> dict[str, list[dict]]:
    """For each input phash (case-insensitive), return matching
    `{source, scene_id}` entries from scene_fingerprints. Used by the
    /health tree to surface DB links for library files whose phash is
    already crosswalked. Empty phashes are skipped."""
    out: dict[str, list[dict]] = {}
    norm: list[str] = []
    for p in phashes or []:
        s = (p or "").strip().lower()
        if s:
            norm.append(s)
    if not norm:
        return out
    seen_pairs: dict[str, set[tuple[str, str]]] = {}
    with get_conn() as conn:
        for i in range(0, len(norm), 400):
            chunk = norm[i:i + 400]
            ph_marks = ",".join("?" * len(chunk))
            cur = conn.execute(
                f"SELECT phash, source, scene_id FROM scene_fingerprints "
                f"WHERE phash IN ({ph_marks})",
                chunk,
            )
            for r in cur.fetchall():
                ph = (r["phash"] or "").strip().lower()
                src = (r["source"] or "").strip().lower()
                sid = (r["scene_id"] or "").strip()
                if not ph or not src or not sid:
                    continue
                key = (src, sid)
                bucket = seen_pairs.setdefault(ph, set())
                if key in bucket:
                    continue
                bucket.add(key)
                out.setdefault(ph, []).append({"source": src, "scene_id": sid})
    return out


def phash_submission_record(
    source: str,
    scene_id: str,
    phash: str,
    filename: str | None = None,
) -> bool:
    """Log a successful phash submission. Returns True if a new row was
    inserted (dedup on ``(source, scene_id, phash)`` — same phash for
    the same scene doesn't log twice)."""
    src = (source or "").strip().lower()
    sid = (scene_id or "").strip()
    ph  = (phash or "").strip().lower()
    if not src or not sid or not ph:
        return False
    fn = (filename or "").strip() or None
    with get_conn() as conn:
        cur = conn.execute(
            """
            INSERT OR IGNORE INTO phash_submissions (source, scene_id, phash, filename)
            VALUES (?, ?, ?, ?)
            """,
            (src, sid, ph, fn),
        )
        conn.commit()
        return (cur.rowcount or 0) > 0


def phash_submissions_for_phashes(phashes: list[str]) -> dict[str, set[tuple[str, str]]]:
    """For each input phash (case-insensitive), return the set of
    ``(source, scene_id)`` pairs where we've submitted that phash.
    Used by /health to badge per-scene DB icons."""
    out: dict[str, set[tuple[str, str]]] = {}
    norm: list[str] = []
    for p in phashes or []:
        s = (p or "").strip().lower()
        if s:
            norm.append(s)
    if not norm:
        return out
    with get_conn() as conn:
        for i in range(0, len(norm), 400):
            chunk = norm[i:i + 400]
            marks = ",".join("?" * len(chunk))
            cur = conn.execute(
                f"SELECT phash, source, scene_id FROM phash_submissions "
                f"WHERE phash IN ({marks})",
                chunk,
            )
            for r in cur.fetchall():
                ph = (r["phash"] or "").strip().lower()
                src = (r["source"] or "").strip().lower()
                sid = (r["scene_id"] or "").strip()
                if not ph or not src or not sid:
                    continue
                out.setdefault(ph, set()).add((src, sid))
    return out


def scene_fingerprints_known_ids(source: str, scene_ids: list[str]) -> set[str]:
    """Return the subset of `scene_ids` for which we already have at
    least one fingerprint cached. Used by the API to decide which
    ids still need backfilling."""
    src = (source or "").strip().lower()
    ids = [str(s).strip() for s in (scene_ids or []) if str(s).strip()]
    if not src or not ids:
        return set()
    out: set[str] = set()
    with get_conn() as conn:
        # SQLite's variadic IN clause; chunk to keep parameter count sane
        for i in range(0, len(ids), 400):
            chunk = ids[i:i+400]
            placeholders = ",".join("?" * len(chunk))
            cur = conn.execute(
                f"SELECT DISTINCT scene_id FROM scene_fingerprints "
                f"WHERE source = ? AND scene_id IN ({placeholders})",
                [src, *chunk],
            )
            for r in cur.fetchall():
                out.add(str(r["scene_id"]))
    return out


def library_match_scenes(items: list) -> dict[str, dict]:
    """For each item, return a match descriptor when the scene is in
    the library, or omit the key when not.

    Each item can be either:
      • A 2-tuple ``(source, scene_id)`` — id-only match
      • A dict ``{"source", "id", "title"?, "date"?, "studio"?}`` — id
        match with title/date/studio fallbacks for cross-source scenes

    Match strategy, in order of cheapness:
      1. processed_files.match_source / match_external_id direct hit
      2. scene_fingerprints joined against library_files.phash_1/2/3
         (exact phash match across any of the three seek points)
      3. processed_files.match_title (case-insensitive) + match_date —
         catches scenes imported via a different stash-box (so the id
         doesn't align with the source the user is currently browsing)

    Returns: ``{"source:scene_id": {"row_id": int, "destination": str}}``
    """
    if not items:
        return {}
    out: dict[str, dict] = {}

    # Normalise inputs to a uniform list of dicts
    needed: dict[tuple[str, str], dict] = {}
    for it in items:
        if isinstance(it, dict):
            src = (it.get("source") or "").strip().lower()
            sid = str(it.get("id") or "").strip()
            extra = {
                "title":  (it.get("title") or "").strip(),
                "date":   (it.get("date") or "").strip(),
                "studio": (it.get("studio") or "").strip(),
            }
        elif isinstance(it, (list, tuple)) and len(it) >= 2:
            src = str(it[0] or "").strip().lower()
            sid = str(it[1] or "").strip()
            extra = {"title": "", "date": "", "studio": ""}
        else:
            continue
        if not src or not sid:
            continue
        needed[(src, sid)] = extra
    if not needed:
        return {}

    with get_conn() as conn:
        # Step 1 — processed_files direct match
        # processed_files.match_source is stored case-as-supplied
        # (importer writes 'StashDB' / 'TPDB' / 'FansDB' from
        # query_with_fallback); compare case-insensitively so the
        # caller can pass either case. match_external_id is the scene
        # id. destination is the absolute path of the moved file —
        # join library_files on destination to get the row id.
        for (src, sid) in list(needed.keys()):
            cur = conn.execute(
                "SELECT pf.destination AS dest, lf.id AS lf_id "
                "FROM processed_files pf "
                "LEFT JOIN library_files lf ON lf.destination = pf.destination "
                "WHERE lower(COALESCE(pf.match_source, '')) = ? "
                "  AND pf.match_external_id = ? "
                "  AND pf.status = 'success' "
                "  AND COALESCE(lf.is_removed, 0) = 0 "
                "LIMIT 1",
                (src, sid),
            )
            r = cur.fetchone()
            if r:
                out[f"{src}:{sid}"] = {
                    "row_id": int(r["lf_id"]) if r["lf_id"] is not None else None,
                    "destination": r["dest"] or "",
                    "via": "processed_files",
                }
                needed.pop((src, sid), None)

        # Step 2 — phash crosswalk for whatever's left
        if needed:
            # Fetch every fingerprint for the remaining scenes in one
            # query, then for each fingerprint try to find a library
            # file whose phash_1/2/3 matches. Hash-equality match only
            # (Hamming distance would need bit-popcount; v1 uses exact).
            wanted_keys = list(needed.keys())
            for i in range(0, len(wanted_keys), 200):
                chunk = wanted_keys[i:i+200]
                # OR-of-(source, scene_id) — kept inline since the
                # composite PK isn't expressible as a single IN list.
                where = " OR ".join("(source = ? AND scene_id = ?)" for _ in chunk)
                args: list[str] = []
                for s, sid in chunk:
                    args.append(s); args.append(sid)
                cur = conn.execute(
                    f"SELECT source, scene_id, phash FROM scene_fingerprints "
                    f"WHERE {where}",
                    args,
                )
                # Group fingerprints by scene
                by_scene: dict[tuple[str, str], list[str]] = {}
                for r in cur.fetchall():
                    key = (r["source"], r["scene_id"])
                    by_scene.setdefault(key, []).append(r["phash"])
                if not by_scene:
                    continue
                # Flatten unique phashes for one bulk library_files lookup.
                # scene_fingerprints stores phashes lowercase (see
                # scene_fingerprints_upsert) but library_files preserves
                # whatever case the importer / FFmpeg wrote — case-fold
                # both sides so the IN match succeeds regardless.
                all_phashes: set[str] = set()
                for plist in by_scene.values():
                    all_phashes.update(p.lower() for p in plist if p)
                phash_list = list(all_phashes)
                lf_phash_to_row: dict[str, int] = {}
                for j in range(0, len(phash_list), 400):
                    pchunk = phash_list[j:j+400]
                    ph = ",".join("?" * len(pchunk))
                    cur2 = conn.execute(
                        f"SELECT id, phash_1, phash_2, phash_3 "
                        f"FROM library_files "
                        f"WHERE is_removed = 0 AND ("
                        f"lower(phash_1) IN ({ph}) "
                        f"OR lower(phash_2) IN ({ph}) "
                        f"OR lower(phash_3) IN ({ph}))",
                        [*pchunk, *pchunk, *pchunk],
                    )
                    for lr in cur2.fetchall():
                        for p in (lr["phash_1"], lr["phash_2"], lr["phash_3"]):
                            if not p:
                                continue
                            pl = p.lower()
                            if pl in all_phashes:
                                # Earliest-wins for each phash
                                lf_phash_to_row.setdefault(pl, int(lr["id"]))
                # Also fold the by_scene phashes lowercase so the lookup
                # below hits the lowercase keys we built above.
                by_scene = {
                    k: [p.lower() for p in v if p]
                    for k, v in by_scene.items()
                }
                for (src, sid), plist in by_scene.items():
                    for p in plist:
                        rid = lf_phash_to_row.get(p)
                        if rid:
                            out.setdefault(f"{src}:{sid}", {
                                "row_id": rid,
                                "destination": "",
                                "via": "phash",
                            })
                            break

        # Step 3 — title + date fallback. Catches scenes imported via a
        # different stash-box than the one the user is currently
        # browsing (e.g. file matched on StashDB but they're browsing
        # the same scene on TPDB — IDs don't align). Match is case-
        # insensitive on match_title; date is matched on the YYYY-MM-DD
        # prefix so "2023-01-01" matches "2023-01-01T00:00:00Z" too.
        remaining = [(s, i) for (s, i) in needed if f"{s}:{i}" not in out]
        for (src, sid) in remaining:
            extra = needed.get((src, sid), {})
            title = (extra.get("title") or "").strip()
            date  = (extra.get("date")  or "").strip()[:10]  # YYYY-MM-DD
            if not title:
                continue
            tl = title.lower()
            if date:
                cur = conn.execute(
                    "SELECT pf.destination AS dest, lf.id AS lf_id "
                    "FROM processed_files pf "
                    "LEFT JOIN library_files lf ON lf.destination = pf.destination "
                    "WHERE lower(COALESCE(pf.match_title, '')) = ? "
                    "  AND substr(COALESCE(pf.match_date, ''), 1, 10) = ? "
                    "  AND pf.status = 'success' "
                    "  AND COALESCE(lf.is_removed, 0) = 0 "
                    "LIMIT 1",
                    (tl, date),
                )
                r = cur.fetchone()
                if r:
                    out[f"{src}:{sid}"] = {
                        "row_id": int(r["lf_id"]) if r["lf_id"] is not None else None,
                        "destination": r["dest"] or "",
                        "via": "title_date",
                    }
                    continue
            # Title alone — last-ditch (looser; collisions possible).
            cur = conn.execute(
                "SELECT pf.destination AS dest, lf.id AS lf_id "
                "FROM processed_files pf "
                "LEFT JOIN library_files lf ON lf.destination = pf.destination "
                "WHERE lower(COALESCE(pf.match_title, '')) = ? "
                "  AND pf.status = 'success' "
                "  AND COALESCE(lf.is_removed, 0) = 0 "
                "LIMIT 1",
                (tl,),
            )
            r = cur.fetchone()
            if r:
                out[f"{src}:{sid}"] = {
                    "row_id": int(r["lf_id"]) if r["lf_id"] is not None else None,
                    "destination": r["dest"] or "",
                    "via": "title_only",
                }
    return out


# ── Manual queue jobs (persistent sort list) ───────────────────
#
# Backing store for `_manual_action_queue`. Every user-initiated
# filing goes into `manual_queue_jobs` before touching the in-memory
# queue so a restart mid-batch can rehydrate whatever was pending
# (or running mid-move) and pick up right where the worker left off.
# Rows are deleted on success and flipped to `failed` on exception.

def manual_job_create(job_type: str, label: str, display_name: str, payload: dict) -> int:
    """Insert a pending job row and return its id."""
    return manual_jobs_create([(job_type, label, display_name, payload)])[0]


def manual_jobs_create(jobs: list[tuple]) -> list[int]:
    """Persist a batch and its canonical commands atomically, with one commit."""
    from app.core.queue_changes import request
    ids = []
    with get_conn() as conn:
        conn.execute('BEGIN IMMEDIATE')
        for job_type, label, display_name, original in jobs:
            payload = dict(original or {})
            if payload.get('file_id'):
                payload['_change_revision'] = request(
                    conn, payload['file_id'], job_type, payload,
                    expected_revision=payload.pop('_expected_change_revision', None))
            cur = conn.execute(
                "INSERT INTO manual_queue_jobs "
                "(job_type, label, display_name, payload_json, status, created_at) "
                "VALUES (?, ?, ?, ?, ?, ?)",
                (job_type, label or "", display_name or "", json.dumps(payload or {}),
                 "pending", datetime.utcnow().isoformat()),
            )
            ids.append(int(cur.lastrowid))
        conn.commit()
    return ids


def manual_job_claim(job_id: int):
    """Claim and load the canonical command atomically; job rows are projections."""
    from app.core.queue_changes import claim
    with get_conn() as conn:
        conn.execute('BEGIN IMMEDIATE')
        row = conn.execute('SELECT payload_json FROM manual_queue_jobs WHERE id=?', (int(job_id),)).fetchone()
        if not row:
            return None
        reference = json.loads(row[0])
        file_id, revision = reference.get('file_id'), reference.get('_change_revision')
        if not file_id or not revision:
            raise ValueError('Legacy job has no canonical command; restart to migrate it')
        command = conn.execute('SELECT * FROM queue_changes WHERE file_id=? AND revision=?',
                               (file_id, revision)).fetchone()
        if not command or not claim(conn, file_id, revision):
            if not command:
                conn.execute("UPDATE manual_queue_jobs SET status='superseded' WHERE id=?", (job_id,))
            return None
        payload = json.loads(command['desired_json'])
        payload.update(file_id=file_id, _change_revision=revision)
        conn.execute("UPDATE manual_queue_jobs SET status='running',started_at=?,error=NULL WHERE id=?",
                     (datetime.utcnow().isoformat(), int(job_id)))
        return {'action': command['action'], 'payload': payload}


def manual_job_mark_started(job_id: int) -> bool:
    return manual_job_claim(job_id) is not None


def manual_job_mark_pending(job_id: int) -> None:
    """Flip an interrupted (status=running at startup) job back to
    pending so the rehydrator re-enqueues it cleanly."""
    with get_conn() as conn:
        conn.execute(
            "UPDATE manual_queue_jobs SET status = ?, started_at = NULL WHERE id = ?",
            ("pending", int(job_id)),
        )
        conn.commit()


def _manual_change_finish(conn, job_id, state, error=None):
    row = conn.execute('SELECT payload_json FROM manual_queue_jobs WHERE id=?',(int(job_id),)).fetchone()
    if row:
        payload = json.loads(row[0])
        if payload.get('_change_revision'):
            from app.core.queue_changes import finish
            finish(conn,payload['file_id'],payload['_change_revision'],state,error=error)


def manual_job_delete(job_id: int) -> None:
    """Retain completed jobs and their desired state for review."""
    with get_conn() as conn:
        _manual_change_finish(conn,job_id,'completed')
        conn.execute("UPDATE manual_queue_jobs SET status='completed',completed_at=? WHERE id=?",
                     (datetime.utcnow().isoformat(),int(job_id)))


def manual_job_mark_failed(job_id: int, error: str) -> None:
    with get_conn() as conn:
        _manual_change_finish(conn,job_id,'failed',error)
        conn.execute(
            "UPDATE manual_queue_jobs "
            "SET status = ?, error = ?, completed_at = ? WHERE id = ?",
            ("failed", (error or "")[:1000], datetime.utcnow().isoformat(), int(job_id)),
        )
        conn.commit()


def manual_job_list_active(limit: int = 64) -> list[dict]:
    """Read readiness from canonical commands, never the legacy status column."""
    with get_conn() as conn:
        conn.execute('BEGIN IMMEDIATE')
        # Rebuild disposable worker projections from pending commands after a
        # restart, including a crash between submission and worker admission.
        conn.execute("""INSERT INTO manual_queue_jobs(job_type,label,display_name,payload_json,status,created_at)
            SELECT c.action,a.current_path,'',
                   json_set(c.desired_json,'$.file_id',c.file_id,'$._change_revision',c.revision),
                   'pending',datetime('now') FROM queue_changes c
            JOIN file_assets a ON a.id=c.file_id
            WHERE c.action!='process' AND c.state='pending' AND c.running_revision IS NULL
              AND NOT EXISTS(SELECT 1 FROM manual_queue_jobs m
                WHERE json_extract(m.payload_json,'$.file_id')=c.file_id
                  AND json_extract(m.payload_json,'$._change_revision')=c.revision)""")
        return [dict(row) for row in conn.execute("""
            SELECT m.* FROM queue_changes c JOIN manual_queue_jobs m
              ON json_extract(m.payload_json, '$.file_id')=c.file_id
             AND json_extract(m.payload_json, '$._change_revision')=c.revision
            WHERE c.state='pending' AND c.running_revision IS NULL
            ORDER BY c.updated_at,m.id LIMIT ?""", (max(1, min(int(limit), 128)),))]


def manual_job_list_failed(limit: int = 50) -> list[dict]:
    with get_conn() as conn:
        cur = conn.execute(
            "SELECT * FROM manual_queue_jobs WHERE status = ? "
            "ORDER BY completed_at DESC LIMIT ?",
            ("failed", int(limit)),
        )
        return [dict(r) for r in cur.fetchall()]


def manual_job_clear_failed() -> int:
    with get_conn() as conn:
        cur = conn.execute("DELETE FROM manual_queue_jobs WHERE status = ?", ("failed",))
        conn.commit()
        return cur.rowcount or 0


PERFORMER_BIO_FIELDS = frozenset({
    "gender", "birthdate", "death_date", "country", "ethnicity", "hair_color",
    "eye_color", "height", "weight", "measurements", "career_start_year", "career_end_year",
    "tattoos", "piercings", "biography",
})


def performer_search_birthdate(row_id: int) -> str | None:
    """Read the profile date, preserving manual corrections and cleared values."""
    with get_conn() as conn:
        row = conn.execute(
            "SELECT value FROM performer_bio_fields WHERE row_id=? AND field='birthdate'",
            (row_id,),
        ).fetchone()
    return row["value"] if row else None


def performer_bio_merge(row_id: int, source: dict) -> dict:
    """Persist individual source fields; manual edits (including blanks) win."""
    with get_conn() as conn:
        for field in PERFORMER_BIO_FIELDS:
            value = str(source.get(field) or "")
            conn.execute("""INSERT INTO performer_bio_fields(row_id, field, value, edited)
                VALUES (?, ?, ?, 0) ON CONFLICT(row_id, field) DO UPDATE SET value=excluded.value
                WHERE performer_bio_fields.edited=0 AND performer_bio_fields.value != excluded.value""",
                (row_id, field, value))
        values = conn.execute("SELECT field, value FROM performer_bio_fields WHERE row_id=?", (row_id,)).fetchall()
    return {**source, **{r["field"]: r["value"] for r in values}}


def _validate_performer_bio_field(field: str, value: str) -> None:
    if field not in PERFORMER_BIO_FIELDS or not isinstance(value, str) or len(value) > 20000:
        raise ValueError("Invalid bio field or value")
    if field in {"career_start_year", "career_end_year"} and value.strip():
        from datetime import date
        import re
        raw = value.strip()
        if not re.fullmatch(r"[0-9]{4}", raw) or not 1900 <= int(raw) <= date.today().year:
            raise ValueError(f"Enter a four-digit year between 1900 and {date.today().year}")
    if field in {"birthdate", "death_date"} and value.strip():
        from datetime import date
        import re
        raw = value.strip()
        if not re.fullmatch(r"\d{4}-\d{2}-\d{2}", raw):
            raise ValueError("Use a date in YYYY-MM-DD format")
        try:
            parsed = date.fromisoformat(raw)
        except ValueError:
            raise ValueError("Enter a valid calendar date") from None
        today = date.today()
        if parsed > today:
            raise ValueError("Date cannot be in the future")
        age = today.year - parsed.year - ((today.month, today.day) < (parsed.month, parsed.day))
        if field == "birthdate" and age < 18:
            raise ValueError("Performer must be at least 18 years old")

def performer_bio_set_many(row_id: int, fields: dict) -> dict:
    if not isinstance(fields, dict) or len(fields) > len(PERFORMER_BIO_FIELDS):
        raise ValueError("Invalid bio fields")
    for field, value in fields.items():
        _validate_performer_bio_field(field, value)
    cleaned = {field: value.strip() for field, value in fields.items()}
    with get_conn() as conn:
        row = conn.execute("SELECT kind FROM favourite_entities WHERE id=?", (row_id,)).fetchone()
        if not row or row["kind"] != "performer":
            raise ValueError("Performer not found")
        conn.executemany("""INSERT INTO performer_bio_fields(row_id, field, value, edited)
            VALUES (?, ?, ?, 1) ON CONFLICT(row_id, field) DO UPDATE SET value=excluded.value, edited=1""",
            [(row_id, field, value) for field, value in cleaned.items()])
    return cleaned


def performer_bio_set(row_id: int, field: str, value: str) -> None:
    performer_bio_set_many(row_id, {field: value})


def favourite_merge_commit(plan: dict) -> None:
    """One commit for group promotion, secondary retirement and replay marker."""
    with get_conn() as conn:
        conn.execute("PRAGMA synchronous=FULL")
        conn.execute("CREATE TABLE IF NOT EXISTS performer_merge_commits (operation_id TEXT PRIMARY KEY)")
        conn.execute("BEGIN IMMEDIATE")
        if conn.execute("SELECT 1 FROM performer_merge_commits WHERE operation_id=?", (plan['operation_id'],)).fetchone():
            return
        for row in plan['rows']:
            current = conn.execute("SELECT path FROM favourite_entities WHERE id=?", (row['id'],)).fetchone()
            if not current or current['path'] != row['path']:
                raise ValueError("A merge source changed in the library; refusing to commit")
        conn.execute("""UPDATE favourite_entities SET folder_name=?,library_name=NULL,path=?,is_group=1,
                     group_ids_json=?,path_missing=0,updated_at=? WHERE id=?""",
                     (plan['group_name'], plan['destination'], json.dumps(plan['group_ids']),
                      _iso_now(), plan['primary_id']))
        for item in plan['files']:
            source, target = item['source'], item['destination']
            if source != target:
                conn.execute("""UPDATE library_files SET destination=?,current_filename=?,
                             filename_stem=?,library_root=?,updated_at=? WHERE destination=?""",
                             (target, Path(target).name, Path(target).stem,
                              plan['library_root'], _iso_now(), source))
        for row in plan['rows'][1:]:
            conn.execute("DELETE FROM favourite_entities WHERE id=?", (row['id'],))
        conn.execute("INSERT INTO performer_merge_commits VALUES (?)", (plan['operation_id'],))
        conn.commit()


def download_cleanup_enqueue(name):
    with get_conn() as conn:
        conn.execute("INSERT OR IGNORE INTO download_cleanup_pending(name,created_at) VALUES(?,?)", (name, _iso_now()))
        conn.commit()

def download_cleanup_names():
    with get_conn() as conn:
        return [r[0] for r in conn.execute("SELECT name FROM download_cleanup_pending ORDER BY created_at LIMIT 200")]

def download_cleanup_complete(name):
    with get_conn() as conn:
        conn.execute("DELETE FROM download_cleanup_pending WHERE name=?", (name,))
        conn.commit()

# Durable file provenance and processing jobs. Paths remain compatibility keys;
# identity and history survive their changes and removal of old queue rows.
def file_operation_connection():
    """Own connection: journaling must never commit a caller's transaction."""
    from contextlib import contextmanager

    @contextmanager
    def connection():
        conn = sqlite3.connect(str(DB_PATH), timeout=10.0)
        try:
            conn.execute("PRAGMA synchronous=FULL")
            yield conn
        finally:
            conn.close()

    return connection()


def file_identity(filename: str, table: str = 'processed_files') -> dict | None:
    if table not in ('processed_files', 'processed_movies'):
        raise ValueError('Unknown queue')
    with get_conn() as conn:
        row = conn.execute(f'''SELECT a.* FROM file_assets a JOIN {table} p
            ON p.id=a.queue_id AND a.queue_table=? WHERE p.filename=?''',(table, filename)).fetchone()
        return dict(row) if row else None


def processing_job_enqueue(filename: str, table: str = "processed_files", *, options=None):
    from app.core.jobs import enqueue
    asset = file_identity(filename, table)
    if asset:
        with get_conn() as conn:
            from app.core.queue_changes import schedule_processing
            if schedule_processing(conn, asset['id'], options):
                enqueue(conn, asset['id'])
            conn.commit()


def file_identity_map():
    with get_conn() as conn:
        return {(r['queue_table'], r['filename']): dict(r) for r in conn.execute(
            "SELECT a.*,p.filename FROM file_assets a JOIN processed_files p ON p.id=a.queue_id WHERE a.queue_table='processed_files' "
            "UNION ALL SELECT a.*,p.filename FROM file_assets a JOIN processed_movies p ON p.id=a.queue_id WHERE a.queue_table='processed_movies'")}


def processing_job_start(filename: str, table: str = "processed_files", *, expected_file_id=None, expected_revision=None) -> str | None:
    from app.core import jobs
    from app.core.queue_changes import start_processing
    asset = file_identity(filename, table)
    if not asset or (expected_file_id is not None and asset['id'] != expected_file_id):
        return None
    with get_conn() as conn:
        conn.execute('BEGIN IMMEDIATE')
        if expected_revision is not None:
            current = conn.execute('SELECT revision FROM queue_changes WHERE file_id=?', (asset['id'],)).fetchone()
            if not current or current[0] != expected_revision:
                return None
        if not start_processing(conn, asset['id']):
            return None
        jobs.enqueue(conn, asset['id'])
        conn.execute("""UPDATE processing_jobs SET state='running',phase='Reading media',
            attempts=(SELECT attempts FROM queue_changes WHERE file_id=?),updated_at=? WHERE file_id=?""",
            (asset['id'],time.time(),asset['id']))
    return asset['id']


def processing_job_checkpoint(file_id: str, phase: str):
    from app.core.jobs import checkpoint
    with get_conn() as conn:
        checkpoint(conn, file_id, phase)
        conn.commit()


def processing_job_finish(file_id: str, outcome: str, error=None, retry_after=None):
    from app.core.jobs import finish
    with get_conn() as conn:
        finish(conn, file_id, outcome, error, retry_after=retry_after)
        from app.core.queue_changes import finish_processing
        finish_processing(conn,file_id,outcome,error,retry_after=retry_after)
        # "processing" is transient, never a durable result of a paused job.
        asset = conn.execute('SELECT queue_table,queue_id FROM file_assets WHERE id=?', (file_id,)).fetchone()
        if asset and asset[0] in ('processed_files', 'processed_movies'):
            status = 'error' if outcome in ('error', 'failed') else 'pending'
            conn.execute(f"UPDATE {asset[0]} SET status=? WHERE id=? AND status='processing'",
                         (status, asset[1]))
        conn.commit()


def processing_jobs_ready(limit=20, table="processed_files"):
    if table not in ('processed_files', 'processed_movies'):
        raise ValueError('Unknown processing queue')
    with get_conn() as conn:
        return [r[0] for r in conn.execute(f"""SELECT p.filename FROM queue_changes j
            JOIN file_assets a ON a.id=j.file_id AND a.queue_table=?
            JOIN {table} p ON p.id=a.queue_id
            WHERE j.action='process' AND j.state='pending' AND j.running_revision IS NULL
            AND j.available_at<=? AND p.status NOT IN ('filed','removed') ORDER BY j.updated_at LIMIT ?""",
            (table, time.time(), max(1, min(int(limit), 100))))]


def processing_work_result(file_id):
    with get_conn() as conn:
        asset = conn.execute('SELECT queue_table,queue_id FROM file_assets WHERE id=?', (file_id,)).fetchone()
        if not asset or asset[0] not in ('processed_files','processed_movies'):
            return {'status':'busy'}
        row = conn.execute(f'SELECT status,error FROM {asset[0]} WHERE id=?', (asset[1],)).fetchone()
        return dict(row) if row else {'status':'busy'}


def processing_work_ready(limit=100):
    """The single automatic work list. Legacy processing_jobs is display only."""
    with get_conn() as conn:
        rows = conn.execute("""SELECT COUNT(*) OVER() AS ready_count,j.file_id,j.revision,j.desired_json,j.updated_at,
            a.queue_table,p.filename FROM queue_changes j
            JOIN file_assets a ON a.id=j.file_id
            JOIN (SELECT id,filename,status,'processed_files' AS queue_table FROM processed_files
                  UNION ALL SELECT id,filename,status,'processed_movies' FROM processed_movies) p
              ON p.id=a.queue_id AND p.queue_table=a.queue_table
            WHERE j.action='process' AND j.state='pending' AND j.running_revision IS NULL
              AND j.available_at<=? AND p.status!='removed'
            ORDER BY CASE WHEN json_extract(j.desired_json,'$.operation')='suggestions' THEN 1 ELSE 0 END,
                     j.updated_at,j.file_id LIMIT ?""", (time.time(),max(1,int(limit)))).fetchall()
    return [dict(row) for row in rows]


def queue_search_record(filename):
    from app.core.queue_records import read
    return read(filename)


def queue_observe_media(filename, video):
    from app.core.queue_records import observe_media
    return observe_media(filename, video)


def favourite_set_custom_url(row_id: int, url: str) -> None:
    from urllib.parse import urlsplit
    if not isinstance(url, str) or len(url) > 2000:
        raise ValueError('URL must be under 2000 characters')
    url=url.strip()
    if url:
        try:
            parsed=urlsplit(url)
            valid=parsed.scheme in ('http','https') and parsed.hostname and not parsed.username and not parsed.password and not any(c.isspace() or ord(c)<32 for c in url)
        except ValueError:
            valid=False
        if not valid: raise ValueError('Enter a valid HTTP or HTTPS URL')
    with get_conn() as conn:
        result=conn.execute('UPDATE favourite_entities SET custom_url=? WHERE id=?',(url or None,row_id))
        if not result.rowcount: raise ValueError('Library entry not found')
        conn.commit()
