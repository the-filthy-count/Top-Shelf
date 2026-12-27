"""Persistent, paginated performer credits. Source failures retain the last good scan."""
from app.integrations import database_http
import hashlib
import json
import re
import time
import threading
from urllib.parse import quote
import requests
import database as db
from app.core import filmography_records as records
from runtime_jobs import KeyedExecutor

SOURCES = {'tpdb': ('TPDB', 'https://api.theporndb.net'),
           'stashdb': ('StashDB', 'https://stashdb.org'),
           'fansdb': ('FansDB', 'https://fansdb.cc'),
           'javstash': ('JAVStash', 'https://javstash.org')}
QUERY = '''query Filmography($input: SceneQueryInput!) { queryScenes(input: $input) {
 scenes { id title release_date fingerprints { hash algorithm duration } studio { name } performers { as performer { id } } }
} }'''
_active = set()
_lock = threading.Lock()
_jobs = KeyedExecutor(max_workers=2, pending=16, thread_name_prefix='filmography')


def identity(row):
    try:
        groups = json.loads(row.get('group_ids_json') or '{}')
    except (TypeError, ValueError):
        groups = {}
    result = {}
    for source in SOURCES:
        ids = {str(row.get('match_' + source + '_id') or '').strip()}
        for item in groups.get(source, []) if isinstance(groups, dict) else []:
            ids.add(str(item.get('id') or '') if isinstance(item, dict) else str(item))
        result[source] = sorted(i for i in ids if i)
    return result


def cache_key(ids):
    return 'filmography:v1:' + hashlib.sha256(json.dumps(ids, sort_keys=True).encode()).hexdigest()


def fetch_source(source, performer_id, api_key, session=requests, limit=None):
    label, host = SOURCES[source]
    rows, seen = [], set()
    for page in range(1, 1001):
        if source == 'tpdb':
            response = database_http.get(host + '/performers/' + quote(performer_id, safe='') + '/scenes', session=session,
                headers={'Authorization': 'Bearer ' + api_key, 'Accept': 'application/json'},
                params={'page': page, 'per_page': 25}, timeout=30)
        else:
            response = database_http.post(host + '/graphql', session=session, headers={'ApiKey': api_key},
                json={'query': QUERY, 'variables': {'input': {'page': page, 'per_page': 50,
                'sort': 'DATE', 'direction': 'DESC',
                'performers': {'value': [performer_id], 'modifier': 'INCLUDES'}}}}, timeout=30)
        response.raise_for_status()
        body = response.json()
        if body.get('errors'):
            raise ValueError('Source returned GraphQL errors')
        batch = body.get('data') if source == 'tpdb' else (body.get('data') or {}).get('queryScenes', {}).get('scenes')
        if not isinstance(batch, list):
            raise ValueError('Source returned no scene list')
        fresh = 0
        for item in batch:
            sid = str(item.get('id') or '')
            if not sid or sid in seen:
                continue
            seen.add(sid); fresh += 1
            date = str(item.get('date' if source == 'tpdb' else 'release_date') or '')
            studio = item.get('site' if source == 'tpdb' else 'studio') or {}
            credited_as = ''
            for credit in item.get('performers') or item.get('credits') or []:
                if not isinstance(credit, dict):
                    continue
                person = credit.get('performer') or credit.get('parent') or credit
                if str(person.get('id') or person.get('_id') or '') == performer_id:
                    credited_as = str(credit.get('as') or credit.get('credited_as') or '').strip()
                    if credited_as:
                        break
            rows.append({'id': sid, 'credited_as': credited_as, 'source': label, 'title': item.get('title') or '',
                         'date': date, 'year': date[:4], 'studio': studio.get('name') or '',
                         'fingerprints': records.fingerprints(item.get('fingerprints') or item.get('hashes')),
                         'url': ('https://theporndb.net' if source == 'tpdb' else host) + '/scenes/' + quote(sid, safe='')})
        if limit is not None and len(rows) >= limit:
            return rows[:limit]
        if source == 'tpdb':
            last = (body.get('meta') or {}).get('last_page')
            finished = page >= int(last) if last is not None else not (body.get('links') or {}).get('next')
        else:
            finished = len(batch) < 50
        if finished:
            return rows
        if not fresh:
            raise ValueError('Pagination repeated a page; scan incomplete')
    raise ValueError('Pagination safety limit reached; scan incomplete')


def dedupe(rows):
    def norm(value):
        return ' '.join(re.findall(r'\w+', str(value).casefold()))
    merged, keys = [], {}
    for row in rows:
        # Cross-source merge requires exact title, date AND studio; unknowns never merge.
        exact = ('id', row['source'], row['id'])
        title, studio, date = norm(row['title']), norm(row['studio']), row['date']
        cross = ('scene', title, date, studio) if title and studio and len(date) == 10 else exact
        index = keys.get(exact, keys.get(cross))
        if index is not None and exact not in keys and any(link['source'] == row['source'] for link in merged[index]['sources']):
            index = None
        if index is None:
            index = len(merged)
            merged.append(dict(row, sources=[], credited_names=[], library_paths=[]))
        names = row.get('credited_names') or [row.get('credited_as')]
        for name in names:
            if name and name not in merged[index]['credited_names']:
                merged[index]['credited_names'].append(name)
        paths = merged[index]['library_paths']
        for path in row.get('library_paths') or []:
            if path not in paths:
                paths.append(path)
        merged[index]['in_library'] = bool(merged[index].get('in_library') or row.get('in_library'))
        keys[exact] = keys[cross] = index
        link = {'source': row['source'], 'id': row['id'], 'url': row['url']}
        if link not in merged[index]['sources']:
            merged[index]['sources'].append(link)
    return sorted(merged, key=lambda row: (row['date'], row['title'].casefold()), reverse=True)


def migrate(ids):
    # Import existing per-source saved scans without guessing performer identity
    # from the combined display list. Keep JSON backups for rollback.
    key = cache_key(ids)
    with db.get_conn() as conn:
        existing = {(r['source'],r['performer_id']) for r in conn.execute('SELECT source,performer_id FROM filmography_sync')}
    for source, performers in ids.items():
        for performer in performers:
            if (source,performer) not in existing:
                saved = db.app_json_cache_get(key + ':' + source + ':' + performer)
                if saved and isinstance(saved.get('scenes'),list):
                    records.save(source,performer,saved['scenes'],updated_at=0)


def refresh(ids):
    migrate(ids)
    settings = db.get_settings()
    for source, performer_ids in ids.items():
        api_key = str(settings.get('api_key_' + source) or '').strip()
        if not api_key:
            continue
        for performer_id in performer_ids:
            try:
                scenes = fetch_source(source, performer_id, api_key)
                records.save(source,performer_id,scenes)
            except Exception:
                records.failed(source,performer_id)


def read(ids):
    migrate(ids)
    result = records.read(ids,SOURCES)
    result['films'] = dedupe(result['films'])
    with _lock:
        result['loading'] = cache_key(ids) in _active
    return result


def start(ids):
    key = cache_key(ids)
    with _lock:
        if key in _active:
            return True
        _active.add(key)
    def run():
        try:
            refresh(ids)
        finally:
            with _lock:
                _active.discard(key)
    accepted = _jobs.submit_once(key, run)
    if not accepted:
        with _lock:
            _active.discard(key)
    return accepted


def preview(source, performer_id, force=False):
    if source not in SOURCES or not performer_id or len(performer_id) > 200:
        raise ValueError('Invalid performer source or ID')
    key = 'filmography-preview:v1:' + source + ':' + performer_id
    saved = db.app_json_cache_get(key)
    if saved and not force and time.time() - saved.get('updated_at', 0) < 3600 and all('credited_names' in film for film in saved.get('films', [])):
        return saved
    api_key = str(db.get_settings().get('api_key_' + source) or '').strip()
    if not api_key:
        raise ValueError('This source needs an API key in Settings')
    try:
        rows = fetch_source(source, performer_id, api_key, limit=50)
    except Exception:
        if saved:
            return dict(saved, sources=[{'source': SOURCES[source][0], 'state': 'Refresh failed; showing saved results'}])
        raise
    result = {'films': dedupe(rows), 'sources': [], 'updated_at': time.time(), 'loading': False, 'preview': True}
    db.app_json_cache_put(key, result)
    return result
