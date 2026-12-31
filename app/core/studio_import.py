"""Find existing episodes by studio metadata and move selected files safely."""
import json
import os
import re
from datetime import datetime, timezone
from pathlib import Path
from xml.etree import ElementTree

from app.utils.fs import safe_move


STUDIO_NAME_FIELDS = (
    'folder_name', 'library_name', 'match_tpdb_name', 'match_stashdb_name',
    'match_fansdb_name', 'match_javstash_name',
)
SIDECAR_EXTENSIONS = {
    '.nfo', '.jpg', '.jpeg', '.png', '.webp', '.srt', '.ass', '.ssa',
    '.vtt', '.sub', '.idx', '.smi',
}


def studio_names(row):
    names = [row.get(field) for field in STUDIO_NAME_FIELDS]
    try:
        aliases = json.loads(row.get('aliases_json') or '[]')
    except (ValueError, TypeError):
        aliases = []
    if isinstance(aliases, list):
        names.extend(aliases)
    return {name.strip().casefold() for name in names if isinstance(name, str) and name.strip()}


def episode_nfo(path):
    nfo = path.with_suffix('.nfo')
    try:
        if nfo.is_symlink() or nfo.stat().st_size > 1024 * 1024:
            return None
        root = ElementTree.parse(nfo).getroot()
    except (OSError, ElementTree.ParseError):
        return None
    return root if root.tag == 'episodedetails' else None


def indexed_scenes(conn):
    return conn.execute("""SELECT p.destination, p.match_studio, p.match_date
        FROM processed_files p
        WHERE p.status='filed' AND p.destination IS NOT NULL
          AND TRIM(COALESCE(p.match_studio,''))!=''
        ORDER BY p.id""")


def match_episode(path, names, indexed):
    """Prefer the episode NFO when it has an explicit studio."""
    nfo = episode_nfo(path)
    if nfo is not None:
        studios = {(node.text or '').strip().casefold() for node in nfo.findall('studio')}
        studios.discard('')
        if studios:
            return (nfo.findtext('aired') or nfo.findtext('premiered') or '') if studios & names else None
    if indexed and (indexed['match_studio'] or '').strip().casefold() in names:
        return indexed['match_date'] or ''
    return None


def scan(db, roots, destination, names, extensions):
    with db.get_conn() as conn:
        records = {r['destination']: dict(r) for r in indexed_scenes(conn)}
    files, skipped = {}, []
    for root in roots:
        if not root.is_dir():
            skipped.append(str(root))
            continue

        def visit_error(error):
            skipped.append(error.filename or str(root))

        for folder, dirs, entries in os.walk(root, onerror=visit_error):
            folder = Path(folder)
            dirs[:] = [name for name in dirs if not name.startswith('.') and
                       not (folder / name).is_symlink() and folder / name != destination]
            if folder.is_relative_to(destination):
                dirs.clear()
                continue
            nfos = {Path(name).stem for name in entries if name.lower().endswith('.nfo')}
            for name in entries:
                path = folder / name
                if name.startswith('.') or path.suffix.lower() not in extensions:
                    continue
                indexed = records.get(str(path))
                if (not indexed and path.stem not in nfos) or path.is_symlink():
                    continue
                date = match_episode(path, names, indexed)
                if date is not None and path.is_file():
                    files[str(path)] = {'path': str(path), 'date': date}
    return {'files': sorted(files.values(), key=lambda item: item['path'].casefold()),
            'skipped_folders': list(dict.fromkeys(skipped))}


def move_episode(db, raw, roots, destination, library_root, names, extensions):
    source = Path(raw)
    if not source.is_absolute() or source != source.resolve() or not source.is_file():
        raise ValueError('The source file has moved or is unavailable')
    if source.suffix.lower() not in extensions or source.is_relative_to(destination) or not any(
        source.is_relative_to(root) for root in roots
    ):
        raise ValueError('The source is outside the eligible library folders')
    with db.get_conn() as conn:
        indexed = conn.execute("""SELECT match_studio,match_date FROM processed_files
            WHERE destination=? AND status='filed' ORDER BY id DESC LIMIT 1""", (str(source),)).fetchone()
    date = match_episode(source, names, indexed)
    if date is None:
        raise ValueError('Studio metadata no longer matches')
    season = re.fullmatch(r'Season (\d{4})', source.parent.name, re.I)
    year = re.match(r'\d{4}(?=-|$)', date.strip())
    season_year = season[1] if season else year[0] if year else None
    folder = destination / f'Season {season_year}' if season_year else destination
    if folder.resolve() != folder:
        raise ValueError('The destination season is a symlink')
    target = folder / source.name
    # Do not take a shared sidecar from a second container with the same stem.
    siblings = list(source.parent.iterdir())
    shared = any(p != source and p.stem == source.stem and p.suffix.lower() in extensions for p in siblings)
    if shared:
        raise ValueError('Another video shares the same sidecar filenames')
    sidecars = [p for p in siblings if p.suffix.lower() in SIDECAR_EXTENSIONS and (
        p.stem == source.stem or p.stem.startswith(source.stem + '.') or
        p.stem in {source.stem + '-thumb', source.stem + '-poster', source.stem + '-fanart'}
    )]
    moves = [(p, folder / p.name) for p in sidecars] + [(source, target)]
    if any(p.is_symlink() or not p.is_file() for p, _ in moves):
        raise ValueError('A video or sidecar has changed')
    if any(out.exists() or out.is_symlink() for _, out in moves):
        raise ValueError('A file with the same name already exists in the studio folder')
    folder.mkdir(parents=True, exist_ok=True)
    moved = []
    try:
        for path, out in moves:
            safe_move(path, out, replace_existing=False)
            moved.append((path, out))
        with db.get_conn() as conn:
            conn.execute('BEGIN IMMEDIATE')
            now = datetime.now(timezone.utc).isoformat()
            indexed = conn.execute("""UPDATE library_files SET destination=?, library_root=?, updated_at=?
                WHERE destination=? AND is_removed=0""", (str(target), library_root, now, str(source))).rowcount
            conn.execute("""UPDATE processed_files SET destination=?,destination_base=?
                WHERE destination=? AND status='filed'""", (str(target), str(target.with_suffix('')), str(source)))
            if not indexed:
                conn.execute("""INSERT INTO library_files
                    (destination, current_filename, filename_stem, library_root, created_at, updated_at)
                    VALUES (?, ?, ?, ?, ?, ?)""",
                    (str(target), target.name, target.stem, library_root, now, now))
    except Exception:
        for path, out in reversed(moved):
            try:
                safe_move(out, path, replace_existing=False)
            except OSError as rollback_error:
                raise RuntimeError(f'Move failed and could not restore {path}. The file is at {out}.') from rollback_error
        raise
    return str(target)
