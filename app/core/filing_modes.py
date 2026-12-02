"""Library filing defaults and per-entity overrides, independent of provider IDs."""
import json
from datetime import datetime
from pathlib import Path
from app.utils.text import _sanitize_fs_component

MODES = {'matched', 'auto', 'hash'}
PREFIX = 'filing_mode:'


class DestinationUnavailable(ValueError):
    pass


def libraries(db, settings):
    roots = [str(d['path']).rstrip('/') for d in db.get_conn().execute("SELECT path FROM directories WHERE type='performer'") if d['path']]
    roots += [str(settings[k]).rstrip('/') for k in ('series_dir', 'vices_dir') if settings.get(k)]
    return list(dict.fromkeys(roots))


def key(scope, target):
    return PREFIX + scope + ':' + str(target)


def library_for(db, settings, target):
    path = Path(target['path'])
    roots = [root for root in libraries(db, settings) if path == Path(root) or Path(root) in path.parents]
    return max(roots, key=len) if roots else None


def state(db, scope, identifier):
    settings = db.get_settings()
    identifier = str(identifier)
    if scope == 'library':
        identifier = identifier.rstrip('/')
        if identifier not in libraries(db, settings):
            raise ValueError('Library directory is not configured; save the directory first')
        default = 'matched'
        root = identifier
    else:
        target = entity(db, settings, scope, identifier)
        root = library_for(db, settings, target)
        default = settings.get(key('library', root), 'matched') if root else 'matched'
    override = settings.get(key(scope, identifier))
    return {'mode': override if override in MODES else default if default in MODES else 'matched',
            'override': override if override in MODES else None,
            'default': default if default in MODES else 'matched', 'library': root}


def entity(db, settings, scope, identifier):
    if scope == 'entity':
        row = db.get_conn().execute('SELECT id,kind,path,folder_name FROM favourite_entities WHERE id=?', (identifier,)).fetchone()
        if not row or row['kind'] not in ('performer', 'studio'):
            raise ValueError('Library performer or studio not found')
        return dict(row)
    if scope == 'vice':
        for v in json.loads(settings.get('vices_json') or '[]'):
            if str(v.get('id')) == str(identifier):
                root = settings.get('vices_dir')
                if not root:
                    raise ValueError('Vices library is not configured')
                return {'kind': 'vice', 'id': v['id'], 'folder_name': v['name'],
                        'path': str(Path(root) / _sanitize_fs_component(v['name']))}
        raise ValueError('Vice not found')
    raise ValueError('Unknown filing policy scope')


def target_for_video(db, video, settings):
    """Use only unique pre-sort ancestors; studio priority matches normal routing."""
    video = Path(video).resolve()
    vice_root = settings.get('vice_download_watch_dir')
    if vice_root:
        try:
            relative = video.relative_to(Path(vice_root).expanduser().resolve())
        except ValueError:
            pass
        else:
            if len(relative.parts) < 2 or not settings.get('vices_dir'):
                return None
            hits = [v for v in json.loads(settings.get('vices_json') or '[]')
                    if _sanitize_fs_component(v.get('name', '')).casefold() == relative.parts[0].casefold()]
            return entity(db, settings, 'vice', hits[0]['id']) if len(hits) == 1 else None
    root = settings.get('source_dir')
    if not root:
        return None
    try:
        relative = video.relative_to(Path(root).expanduser().resolve())
    except ValueError:
        return None
    from app.core.presort_links import resolve as resolve_presort
    for kind in ('studio', 'performer'):
        for parent in relative.parents:
            if parent == Path('.'):
                break
            row = resolve_presort(db, Path(root).expanduser().resolve() / parent, kind)
            if row:
                return None if row.get('ambiguous') or row.get('unavailable') else row
    return None


def recorded_date(db, filename, video):
    cached = db.get_parsed_meta(filename) or {}
    date = str(cached.get('file_mtime') or '')
    try:
        datetime.strptime(date, '%Y-%m-%d')
    except ValueError:
        date = datetime.fromtimestamp(video.stat().st_mtime).strftime('%Y-%m-%d')
    return date


def automatic_scene(db, video, filename, media, parse):
    settings = db.get_settings()
    target = target_for_video(db, video, settings)
    if not target:
        return None
    scope = 'vice' if target['kind'] == 'vice' else 'entity'
    mode = state(db, scope, target['id'])['mode']
    if mode == 'matched':
        return None
    if not target.get('path') or not Path(target['path']).is_dir():
        raise DestinationUnavailable('Automatic filing destination is unavailable: ' + target['folder_name'])
    date = recorded_date(db, filename, video)
    title = media['phash'] if mode == 'hash' else str(parse(filename, settings).get('title') or '').strip()
    # A filename containing only the folder label has no usable title.
    title = title or media['phash']
    name = target['folder_name']
    scene = {'title': title, 'release_date': date, 'images': [],
             'studio': {'name': name if target['kind'] != 'performer' else ''},
             'performers': [{'performer': {'name': name, 'gender': ''}}] if target['kind'] == 'performer' else [],
             '_filing_mode': mode, '_extra_kind': ''}
    if scope == 'vice':
        scene['_force_vice'] = name
        scene['_scope'] = 'vice'
    else:
        scene['_local_filing_row_id'] = target['id']
    return scene


def entries_for_library(db, settings, root):
    entries = [('entity', dict(r)) for r in db.get_conn().execute("SELECT id,kind,path,folder_name FROM favourite_entities WHERE kind IN ('performer','studio')")]
    if settings.get('vices_dir'):
        entries += [('vice', entity(db, settings, 'vice', v['id']))
                    for v in json.loads(settings.get('vices_json') or '[]')]
    return [(scope, row) for scope, row in entries if library_for(db, settings, row) == root]


def change_library(db, root, mode, apply):
    if apply not in ('all', 'new'):
        raise ValueError('Choose all entries or new entries only')
    root = str(root).rstrip('/')
    state(db, 'library', root)
    with db.get_conn() as conn:
        conn.execute('BEGIN IMMEDIATE')
        settings = {r['key']: r['value'] for r in conn.execute('SELECT key,value FROM settings')}
        default = settings.get(key('library', root), 'matched')
        default = default if default in MODES else 'matched'
        for scope, row in entries_for_library(db, settings, root):
            entry_key = key(scope, row['id'])
            current = settings.get(entry_key)
            value = '' if apply == 'all' else current if current in MODES else default
            conn.execute('INSERT OR REPLACE INTO settings(key,value) VALUES (?,?)', (entry_key, value))
        conn.execute('INSERT OR REPLACE INTO settings(key,value) VALUES (?,?)', (key('library', root), mode))
    db._settings_cache = None
    db._settings_cache_ts = 0.0


def mode_for_video(db, video):
    settings = db.get_settings()
    target = target_for_video(db, video, settings)
    if not target:
        return 'matched'
    return state(db, 'vice' if target['kind'] == 'vice' else 'entity', target['id'])['mode']


def enqueue_local(db, filename, video):
    """An explicit Sort run can bypass old provider cooldown/review work.

    Never replace a manual action or a running/cancelled job.
    """
    if mode_for_video(db, video) == 'matched':
        return False
    asset = db.file_identity(filename)
    if not asset:
        return False
    from app.core.queue_changes import request
    from app.core.jobs import enqueue
    with db.get_conn() as conn:
        conn.execute('BEGIN IMMEDIATE')
        old = conn.execute('SELECT action,state FROM queue_changes WHERE file_id=?', (asset['id'],)).fetchone()
        if old and (old['state'] in ('running', 'cancelled') or (old['action'] != 'process' and old['state'] != 'completed')):
            return True
        request(conn, asset['id'], 'process', {'operation': 'match_and_file'})
        enqueue(conn, asset['id'])
    return True


def presort_performer_guard(db, video, mode=None):
    """Identity constraint for automatic fallback; explicit matched mode is unchanged."""
    if mode == 'matched':
        return None
    target = target_for_video(db, video, db.get_settings())
    if not target or target['kind'] != 'performer':
        return None
    if (mode or state(db, 'entity', target['id'])['mode']) not in ('auto', 'hash'):
        return None
    row = db.get_conn().execute('SELECT * FROM favourite_entities WHERE id=?', (target['id'],)).fetchone()
    return dict(row) if row else None


def scene_contains_performer(scene, source, target):
    """Provider IDs take precedence; otherwise compare exact normalized names/aliases."""
    from app.core.video_matching.decisions import normal
    provider = str(source).lower()
    expected_id = str(target.get('match_' + provider + '_id') or '')
    names = [target.get('folder_name')]
    names += [target.get('match_' + key + '_name') for key in ('tpdb', 'stashdb', 'fansdb', 'javstash')]
    try:
        names += json.loads(target.get('aliases_json') or '[]')
    except (ValueError, TypeError):
        pass
    wanted = {normal(n) for n in names if isinstance(n, str) and n.strip()}
    for entry in scene.get('performers') or []:
        if not isinstance(entry, dict):
            continue
        performer = entry.get('performer') or entry
        actual_id = str(performer.get('id') or '')
        if expected_id and actual_id:
            if expected_id == actual_id:
                return True
            continue
        aliases = performer.get('aliases') or []
        if isinstance(aliases, str):
            aliases = [aliases]
        if wanted & {normal(n) for n in [performer.get('name'), *aliases] if isinstance(n, str) and n.strip()}:
            return True
    return False
