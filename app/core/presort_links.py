"""Persistent pre-sort directory identity, independent of display names."""
from pathlib import Path
from app.utils.text import _sanitize_fs_component


def ensure(db):
    with db.get_conn() as conn:
        conn.execute('''CREATE TABLE IF NOT EXISTS presort_folder_links (
            path TEXT PRIMARY KEY, entity_id INTEGER NOT NULL,
            kind TEXT NOT NULL CHECK(kind IN ('performer','studio'))
        )''')


def resolve(db, folder, kind=None):
    """Keep established links, even if the entry is renamed or deleted.

    A deleted target returns an unavailable marker rather than rebinding its
    folder to another person with the same name. Ambiguous names stay unlinked.
    """
    folder = Path(folder).resolve()
    with db.get_conn() as conn:
        link = conn.execute('SELECT entity_id,kind FROM presort_folder_links WHERE path=?', (str(folder),)).fetchone()
        if link:
            if kind and link['kind'] != kind:
                return None
            row = conn.execute('SELECT id,kind,path,folder_name FROM favourite_entities WHERE id=? AND kind=?', (link['entity_id'], link['kind'])).fetchone()
            return dict(row) if row else {'unavailable': True, 'id': link['entity_id'], 'kind': link['kind']}
        rows = conn.execute("SELECT id,kind,path,folder_name FROM favourite_entities WHERE kind IN ('performer','studio')").fetchall()
        hits = [dict(row) for row in rows if folder.name.casefold() in {
            str(row['folder_name'] or '').strip().casefold(),
            _sanitize_fs_component(row['folder_name'] or '').casefold()}]
        if len(hits) != 1:
            return {'ambiguous': True} if hits else None
        row = hits[0]
        if kind and row['kind'] != kind:
            return None
        conn.execute('INSERT OR IGNORE INTO presort_folder_links(path,entity_id,kind) VALUES(?,?,?)',
                     (str(folder), row['id'], row['kind']))
        return row


def backfill(db, root):
    """Link existing directories without moving files or guessing identities."""
    ensure(db)
    root = Path(root).expanduser() if root else None
    if not root or not root.is_dir():
        return 0
    linked = 0
    for folder in root.rglob('*'):
        if folder.is_dir() and not folder.is_symlink():
            row = resolve(db, folder)
            if row and not row.get('ambiguous') and not row.get('unavailable'):
                linked += 1
    return linked
