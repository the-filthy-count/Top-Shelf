"""Unidentified performers: persisted leads, explicit identity confirmation."""
from app.integrations import database_http
import json
import logging
import threading
import time
import re
import unicodedata
from concurrent.futures import ThreadPoolExecutor, as_completed
from urllib.parse import urlparse, quote, unquote, parse_qsl, urlencode
import requests
import database as db

SOURCES = {'TPDB': ('api_key_tpdb', 'https://api.theporndb.net/performers'),
           'StashDB': ('api_key_stashdb', 'https://stashdb.org/graphql'),
           'FansDB': ('api_key_fansdb', 'https://fansdb.cc/graphql'),
           'JAVStash': ('api_key_javstash', 'https://javstash.org/graphql')}
COOMER_BASE = 'https://site1.coomer.com.co'
EXTERNAL_SOURCES = ('Coomer', 'IAFD')
_iafd_search = None
_creators_lock = threading.Lock()
_creators_cache = (0, [])
_wake = threading.Event()
_thread = None

def install(conn):
    conn.execute('''CREATE TABLE IF NOT EXISTS performer_watchlist (
        id INTEGER PRIMARY KEY, name TEXT NOT NULL, aliases TEXT NOT NULL DEFAULT '[]',
        notes TEXT NOT NULL DEFAULT '', source_url TEXT NOT NULL DEFAULT '',
        candidates TEXT NOT NULL DEFAULT '[]', checks TEXT NOT NULL DEFAULT '{}',
        confirmed TEXT, checked_at REAL, next_check REAL NOT NULL DEFAULT 0,
        checking INTEGER NOT NULL DEFAULT 0, revision INTEGER NOT NULL DEFAULT 1)''')
    if 'details' not in {row[1] for row in conn.execute('PRAGMA table_info(performer_watchlist)')}:
        conn.execute("ALTER TABLE performer_watchlist ADD COLUMN details TEXT NOT NULL DEFAULT '{}'")
    for column, definition in [('monitored', 'INTEGER NOT NULL DEFAULT 1'), ('submissions', "TEXT NOT NULL DEFAULT '{}'"), ('library_row_id', 'INTEGER'), ('origin_sources', "TEXT NOT NULL DEFAULT '[]'"), ('linked_profiles', "TEXT NOT NULL DEFAULT '{}'")]:
        if column not in {row[1] for row in conn.execute('PRAGMA table_info(performer_watchlist)')}:
            conn.execute(f'ALTER TABLE performer_watchlist ADD COLUMN {column} {definition}')
    # Older versions treated supplementary profiles as final identities.
    for row in conn.execute('SELECT id,confirmed,linked_profiles FROM performer_watchlist WHERE confirmed IS NOT NULL').fetchall():
        hit=json.loads(row[1])
        if hit.get('source') in EXTERNAL_SOURCES:
            links=json.loads(row[2]);links[hit['source']]=hit
            conn.execute('UPDATE performer_watchlist SET linked_profiles=?,confirmed=NULL,checking=0,next_check=0,revision=revision+1 WHERE id=?',(json.dumps(links),row[0]))
    conn.execute('CREATE UNIQUE INDEX IF NOT EXISTS watchlist_name ON performer_watchlist(lower(name))')

def validate(payload):
    name = str(payload.get('name') or '').strip()
    aliases = payload.get('aliases') or []
    if not name or len(name) > 150: raise ValueError('Enter a name or alias (up to 150 characters)')
    if not isinstance(aliases, list) or any(not isinstance(a, str) for a in aliases) or len(aliases) > 10: raise ValueError('Use up to 10 additional aliases')
    aliases = list(dict.fromkeys(str(a).strip() for a in aliases if str(a).strip()))
    if any(len(a) > 150 for a in aliases): raise ValueError('Aliases must be under 150 characters')
    notes = str(payload.get('notes') or '').strip()
    url = str(payload.get('source_url') or '').strip()
    if len(notes) > 2000 or len(url) > 2000: raise ValueError('Notes or URL are too long')
    if url and (urlparse(url).scheme not in ('https', 'http') or not urlparse(url).netloc):
        raise ValueError('Source link must be an HTTP or HTTPS URL')
    return name, json.dumps(aliases), notes, url

def name_key(value):
    return ''.join(c for c in unicodedata.normalize('NFKC', str(value or '')).casefold() if c.isalnum())

def duplicate_entry(conn, name, aliases, exclude_id=None):
    """Compare all submitted names against saved and confirmed profile aliases."""
    wanted = {name_key(value) for value in [name, *aliases]} - {''}
    for row in conn.execute('SELECT id,name,aliases,confirmed,linked_profiles FROM performer_watchlist'):
        identity, saved_name, saved_aliases, confirmed, linked = row
        if identity == exclude_id:
            continue
        names = [saved_name, *json.loads(saved_aliases or '[]')]
        profiles = list(json.loads(linked or '{}').values())
        if confirmed:
            profiles.append(json.loads(confirmed))
        for profile in profiles:
            if not isinstance(profile, dict):
                continue
            names.append(profile.get('name'))
            profile_aliases = profile.get('aliases') or []
            if isinstance(profile_aliases, str):
                profile_aliases = profile_aliases.split(',')
            names.extend(a.get('name', '') if isinstance(a, dict) else a for a in profile_aliases)
        if wanted & {name_key(value) for value in names}:
            return {'id': identity, 'name': saved_name}
    return None


def matches_names(hit, names):
    wanted = {name_key(name) for name in names} - {''}
    aliases = hit.get('aliases') or []
    if isinstance(aliases, str): aliases = aliases.split(',')
    recorded = [hit.get('name') or ''] + [a.get('name', '') if isinstance(a, dict) else a for a in aliases]
    return any(name_key(name) in wanted for name in recorded)

def profile_url_key(value):
    """Comparison only: retain original URLs for display and navigation."""
    value = str(value or '').strip()
    if not value:
        return ''
    try:
        parsed = urlparse(value if '://' in value else 'https://' + value)
        if parsed.scheme not in ('http', 'https') or not parsed.hostname or parsed.username:
            return ''
        host = parsed.hostname.lower().removeprefix('www.')
        if '.' not in host:
            return ''
        port = parsed.port
        if port and port not in (80, 443):
            host += ':' + str(port)
        path = parsed.path.rstrip('/')
        # OnlyFans profile names are case-insensitive. Trial links belong
        # to the same profile, but other paths must not be collapsed.
        if host == 'onlyfans.com':
            parts = path.strip('/').split('/')
            if len(parts) >= 2 and parts[1].lower() == 'trial':
                path = '/' + parts[0]
            path = path.lower()
            query = []
        else:
            # Keep identity-bearing query parameters on unknown sites.
            query = [(k, v) for k, v in parse_qsl(parsed.query, keep_blank_values=True)
                     if not k.lower().startswith('utm_')
                     and k.lower() not in ('fbclid', 'gclid', 'ref', 'referrer')]
        return host + path + ('?' + urlencode(sorted(query)) if query else '')
    except (ValueError, TypeError):
        return ''


def profile_urls(value):
    if isinstance(value, str):
        value = value.splitlines()
    if not isinstance(value, list):
        return []
    return [u.get('url', '') if isinstance(u, dict) else u
            for u in value if isinstance(u, (str, dict))]


def matches_profile(hit, names, urls=()):
    if matches_names(hit, names):
        return True
    wanted = {profile_url_key(u) for u in urls} - {''}
    return bool(wanted.intersection(profile_url_key(u) for u in profile_urls(hit.get('urls'))))


def watchlist_urls(row):
    details = row.get('details') or {}
    if isinstance(details, str):
        try:
            details = json.loads(details)
        except (ValueError, TypeError):
            details = {}
    return [row.get('source_url') or ''] + profile_urls(details.get('urls'))


def search_terms(names):
    terms = []
    for name in names:
        spaced = re.sub(r'[\s_]+', ' ', name).strip()
        for term in (spaced, spaced.replace(' ', '')):
            if term and term.casefold() not in {t.casefold() for t in terms}: terms.append(term)
    return terms

def library_identity(source, identity):
    identity = str(identity or '').strip()
    if re.fullmatch(r'[0-9a-fA-F]{8}(?:-[0-9a-fA-F]{4}){3}-[0-9a-fA-F]{12}', identity):
        identity = identity.lower()
    return source, identity

def rows():
    with db.get_conn() as c:
        result = [dict(r) for r in c.execute('SELECT * FROM performer_watchlist ORDER BY lower(name),id')]
        fields = {'TPDB': 'match_tpdb_id', 'StashDB': 'match_stashdb_id',
                  'FansDB': 'match_fansdb_id', 'JAVStash': 'match_javstash_id'}
        library = set()
        library_names = set()
        library_urls = set()
        columns = {col[1] for col in c.execute('PRAGMA table_info(favourite_entities)')}
        url_fields = [field for field in ('match_iafd_url', 'match_freeones_url', 'match_coomer_url', 'match_javdatabase_url') if field in columns]
        bases = {'TPDB':'https://theporndb.net/performers/', 'StashDB':'https://stashdb.org/performers/',
                 'FansDB':'https://fansdb.cc/performers/', 'JAVStash':'https://javstash.org/performers/'}
        extra_fields = (',' + ','.join(url_fields)) if url_fields else ''
        for record in c.execute("SELECT folder_name, aliases_json, match_tpdb_id, match_tpdb_name, match_stashdb_id, match_stashdb_name, match_fansdb_id, match_fansdb_name, match_javstash_id, match_javstash_name, is_group, group_ids_json" + extra_fields + " FROM favourite_entities WHERE kind='performer'"):
            entity = dict(record)
            library_urls.update(profile_url_key(entity.get(field)) for field in url_fields if entity.get(field))
            names = [entity.get('folder_name')]
            names.extend(entity.get(field.replace('_id', '_name')) for field in fields.values())
            try:
                aliases = json.loads(entity.get('aliases_json') or '[]')
            except (ValueError, TypeError):
                aliases = []
            if isinstance(aliases, list):
                names.extend(a.get('name') if isinstance(a, dict) else a
                             for a in aliases if isinstance(a, (str, dict)))
            library_names.update(name_key(n) for n in names if isinstance(n, str) and name_key(n))
            for source, field in fields.items():
                if entity[field] and str(entity[field]).strip():
                    library.add(library_identity(source, entity[field]))
                    library_urls.add(profile_url_key(bases[source] + str(entity[field])))
            if entity['is_group']:
                try:
                    linked = json.loads(entity['group_ids_json'] or '{}')
                except (ValueError, TypeError):
                    linked = {}
                if isinstance(linked, dict):
                    for source in fields:
                        entries = linked.get(source.lower(), [])
                        if not isinstance(entries, list):
                            continue
                        for entry in entries:
                            if isinstance(entry, dict) and entry.get('name'):
                                library_names.add(name_key(entry['name']))
                            identity = db._entry_id(entry)
                            if identity:
                                library.add(library_identity(source, identity))
    for r in result:
        for k in ('aliases','candidates','checks','confirmed','details','origin_sources','linked_profiles'): r[k] = json.loads(r[k]) if r[k] else None
    for r in result:
        for hit in [r.get('confirmed') or {}, *(r.get('linked_profiles') or {}).values(), *(r.get('candidates') or [])]:
            if library_identity(hit.get('source'), hit.get('id')) in library:
                library_urls.update(profile_url_key(url) for url in profile_urls(hit.get('urls')))
    library_urls.discard('')
    for r in result:
        r['candidates'] = [h for h in r['candidates'] if h.get('source') in (*SOURCES, *EXTERNAL_SOURCES) and matches_profile(h, [r['name']] + (r['aliases'] or []), watchlist_urls(r))]
        for hit in r['candidates']:
            hit['in_library'] = (library_identity(hit.get('source'), hit.get('id')) in library
                                 or bool(library_urls.intersection(profile_url_key(url) for url in profile_urls(hit.get('urls')))))
            wanted = {profile_url_key(u) for u in watchlist_urls(r)} - {''}
            reasons = []
            if wanted.intersection(profile_url_key(u) for u in profile_urls(hit.get('urls'))):
                reasons.append('Profile URL')
            if name_key(hit.get('name')) == name_key(r['name']):
                reasons.append('Name')
            elif matches_names(hit, [r['name']] + (r['aliases'] or [])):
                reasons.append('Alias')
            hit['identity_conflict'] = len({h.get('id') for h in r['candidates'] if h.get('source') == hit.get('source')}) > 1
            hit['match_reasons'] = reasons
            hit['name_in_library'] = any(name_key(n) in library_names for n in [hit.get('name')] + (hit.get('aliases') if isinstance(hit.get('aliases'), list) else []) if isinstance(n, str))
        r['checks'] = {k: v for k, v in r['checks'].items() if k in (*SOURCES, *EXTERNAL_SOURCES)}
        confirmed = r.get('confirmed') or {}
        r['profile_image'] = profile_image(r)
        r['library_profile'] = next((hit for hit in [confirmed, *(r.get('linked_profiles') or {}).values()] if hit.get('source') in SOURCES and library_identity(hit.get('source'), hit.get('id')) in library), None)
        r['in_library'] = (bool(r.get('library_row_id'))
                           or library_identity(confirmed.get('source'), confirmed.get('id')) in library
                           or bool(library_urls.intersection(profile_url_key(url) for url in watchlist_urls(r)))
                           or bool(r['library_profile'])
                           or any(name_key(n) in library_names
                                  for n in [r['name']] + (r['aliases'] or []) if name_key(n)))
    return result

def search_source(source, names, settings, urls=()):
    key, endpoint = SOURCES[source]
    if not settings.get(key): return [], 'Not configured'
    hits = {}
    try:
        url_terms = ['https://' + key for key in dict.fromkeys(profile_url_key(u) for u in urls) if key]
        for name in list(dict.fromkeys(search_terms(names) + url_terms)):
            if source == 'TPDB':
                response = database_http.get(endpoint, params={'q': name}, headers={'Authorization': 'Bearer '+settings[key]}, timeout=15)
            else:
                query = 'query($name: String!) { searchPerformer(term: $name, limit: 25) { id name aliases images { url } urls { url } } }'
                response = database_http.post(endpoint, json={'query': query, 'variables': {'name': name}}, headers={'ApiKey': settings[key]}, timeout=15)
            response.raise_for_status()
            body = response.json()
            if body.get('errors'): raise ValueError('Database returned an error')
            data = body.get('data') if source == 'TPDB' else (body.get('data') or {}).get('searchPerformer')
            if not isinstance(data, list): raise ValueError('Unexpected database response')
            for item in data:
                if not matches_profile(item, names, urls): continue
                identity = str(item.get('id') or '')
                if not identity: continue
                from app.integrations.tpdb_images import image_url
                image = image_url(item.get('posters') or item.get('images') or item.get('image'))
                if urlparse(str(image)).scheme not in ('http','https'): image = ''
                hits[identity] = {'source':source,'id':identity,'name':str(item.get('name') or name),
                                  'image':image,'aliases':item.get('aliases') or [],
                                  'urls':profile_urls(item.get('urls'))}
        return list(hits.values()), 'Checked'
    except Exception:
        # Never turn a failed request into a definitive "not found".
        return list(hits.values()), 'Check failed — retry later'

def search_external(source, names):
    """Supplementary profile leads, never library identity confirmations."""
    hits = {}
    try:
        if source == 'IAFD':
            from app.core.iafd_dataset import search
            lookup = _iafd_search or search
            for name in names:
                for item in lookup(name):
                    if not matches_names(item, names) or not item.get('urls'): continue
                    url = item['urls'][0]
                    hits[url] = dict(source='IAFD', id=item.get('id') or url, name=item['name'],
                                     aliases=item.get('aliases') or [], url=url,
                                     image=item.get('thumb_url') or '', external_only=True)
        elif source == 'Coomer':
            global _creators_cache
            # The creator catalogue is shared across all watchlist entries.
            with _creators_lock:
                if time.time() - _creators_cache[0] > 3600:
                    response = database_http.get(COOMER_BASE + '/api/v1/creators',
                                            headers={'Accept': 'application/json'}, timeout=30)
                    response.raise_for_status()
                    creators = response.json()
                    if not isinstance(creators, list): raise ValueError('Unexpected creator catalogue')
                    _creators_cache = (time.time(), creators)
                creators = _creators_cache[1]
            for creator in creators:
                service, identity = creator.get('service'), str(creator.get('id') or '')
                if service not in ('onlyfans', 'fansly', 'candfans') or not identity: continue
                hit = {'name': creator.get('name') or identity, 'aliases': [identity]}
                if not matches_names(hit, names): continue
                url = f'{COOMER_BASE}/{service}/user/{quote(identity, safe="")}'
                hits[url] = dict(hit, source=source, id=url, url=url, image=f'https://img.coomer.st/icons/{service}/{quote(identity, safe="")}', external_only=True)
        return list(hits.values()), 'Checked'
    except Exception:
        return list(hits.values()), 'Check failed — retry later'


def check_entry(row):
    # A queued snapshot may have been confirmed before the worker started it.
    with db.get_conn() as c:
        current = c.execute('SELECT confirmed,revision FROM performer_watchlist WHERE id=?', (row['id'],)).fetchone()
    if not row.get('monitored', 1):
        return
    if current is None or current['confirmed'] is not None or current['revision'] != row['revision']:
        return
    names = list(dict.fromkeys([row['name']] + json.loads(row['aliases'])))
    settings = db.get_settings()
    previous = json.loads(row.get('checks') or '{}')
    saved = json.loads(row.get('candidates') or '[]')
    recent = time.time() - (row.get('checked_at') or 0) < 86400
    sources = [source for source in (*SOURCES, *EXTERNAL_SOURCES)
               if not (recent and previous.get(source) == 'Checked')]
    candidates = list(saved)
    checks = {source: value for source, value in previous.items() if source in (*SOURCES, *EXTERNAL_SOURCES)}
    with ThreadPoolExecutor(max_workers=4) as pool:
        pending = {pool.submit(search_source, source, names, settings, watchlist_urls(row))
                   if source in SOURCES else pool.submit(search_external, source, names): source
                   for source in sources}
        for future in as_completed(pending):
            source = pending[future]
            try:
                hits, state = future.result()
            except Exception:
                hits, state = [], 'Check failed — retry later'
            if state in ('Checked', 'Not configured'):
                candidates = [hit for hit in candidates if hit.get('source') != source]
            known = {(hit.get('source'), hit.get('id')) for hit in candidates}
            candidates.extend(hit for hit in hits if (hit.get('source'), hit.get('id')) not in known)
            checks[source] = state
            # Persist each completed source so a restart/retry keeps its work.
            with db.get_conn() as c:
                c.execute('UPDATE performer_watchlist SET candidates=?,checks=?,checked_at=? WHERE id=? AND revision=? AND confirmed IS NULL AND monitored=1',
                          (json.dumps(candidates), json.dumps(checks), time.time(), row['id'], row['revision']))
                c.commit()
    failed = any(value not in ('Checked', 'Not configured') for value in checks.values())
    with db.get_conn() as c:
        c.execute('''UPDATE performer_watchlist SET candidates=?,checks=?,checked_at=?,
            next_check=?,checking=0 WHERE id=? AND revision=? AND confirmed IS NULL''',
            (json.dumps(candidates),json.dumps(checks),time.time(),time.time()+(3600 if failed else 86400),row['id'],row['revision']))
        c.commit()

def start(iafd_search=None):
    global _thread, _iafd_search
    _iafd_search = iafd_search
    if _thread and _thread.is_alive(): return
    with db.get_conn() as c:
        c.execute('UPDATE performer_watchlist SET checking=0'); c.commit()
    def run():
        while True:
            try:
                with db.get_conn() as c:
                    c.execute('BEGIN IMMEDIATE')
                    row = c.execute('SELECT * FROM performer_watchlist WHERE monitored=1 AND confirmed IS NULL AND checking=0 AND next_check<=? ORDER BY next_check,id LIMIT 1', (time.time(),)).fetchone()
                    if row:
                        row = dict(row)
                        c.execute('UPDATE performer_watchlist SET checking=1 WHERE id=?',(row['id'],)); c.commit()
                if row:
                    try: check_entry(row)
                    except Exception:
                        logging.exception('Watchlist check failed')
                        with db.get_conn() as c:
                            c.execute('UPDATE performer_watchlist SET checking=0,next_check=? WHERE id=? AND revision=?',(time.time()+3600,row['id'],row['revision'])); c.commit()
                    continue
            except Exception: logging.exception('Watchlist worker failed')
            _wake.wait(60); _wake.clear()
    _thread = threading.Thread(target=run,name='performer-watchlist',daemon=True); _thread.start()


def validate_details(details):
    if not isinstance(details, dict):
        raise ValueError('Invalid performer details')
    extra = {'image_url', 'urls', 'evidence'}
    if set(details) - db.PERFORMER_BIO_FIELDS - extra:
        raise ValueError('Unknown performer detail')
    for field, value in details.items():
        if not isinstance(value, str) or len(value) > 20000:
            raise ValueError('Invalid performer detail')
        if field in db.PERFORMER_BIO_FIELDS:
            db._validate_performer_bio_field(field, value)
        if field in {'image_url', 'urls'}:
            for url in value.splitlines():
                if url.strip() and (urlparse(url.strip()).scheme not in ('http','https') or not urlparse(url.strip()).netloc):
                    raise ValueError('Image and profile links must be HTTP or HTTPS URLs')
    return {key: value.strip() for key, value in details.items()}

_detail_loader = None
_library_creator = None
_submission_lock = threading.Lock()

def hydrate_details(identity):
    with db.get_conn() as c:
        row = c.execute('SELECT * FROM performer_watchlist WHERE id=?',(identity,)).fetchone()
        if not row: raise ValueError('Entry not found')
        row = dict(row)
    hit = json.loads(row['confirmed'] or 'null')
    hits=list(json.loads(row['linked_profiles']).values())
    if hit: hits=[h for h in hits if h['source'] != hit['source']]+[hit]
    if not hits: return json.loads(row['details'])
    data={}
    main_image=''
    for profile in hits:
        if _detail_loader:
            loaded=_detail_loader(profile) or {}
            data.update(loaded)
            if profile.get('source') in SOURCES: main_image=loaded.get('image_url') or main_image
    details = {}
    for key, value in data.items():
        try: details.update(validate_details({key:value}))
        except ValueError: continue
    with db.get_conn() as c:
        current = c.execute('SELECT details,confirmed,linked_profiles FROM performer_watchlist WHERE id=?',(identity,)).fetchone()
        if not current or (current['confirmed'] != row['confirmed'] or current['linked_profiles'] != row['linked_profiles']): raise ValueError('Confirmed match changed; reopen the editor')
        details.update(json.loads(current['details']))  # Explicit edits, including blanks, win.
        if main_image and urlparse(main_image).scheme in ('http','https'):
            details['image_url']=main_image
        origins=set(json.loads(row['origin_sources'])) | {h['source'] for h in hits}
        c.execute('UPDATE performer_watchlist SET details=?,origin_sources=? WHERE id=?',(json.dumps(details),json.dumps(sorted(origins)),identity))
        c.commit()
    return details

def submit_draft(identity, source, destination, confirm_same_name=False):
    if source not in ('FansDB','JAVStash'): raise ValueError('Submission is not enabled for this database')
    if not _library_creator: raise ValueError('Library creation is not available')
    with _submission_lock:
        with db.get_conn() as c:
            raw=c.execute('SELECT * FROM performer_watchlist WHERE id=?',(identity,)).fetchone()
            if not raw: raise ValueError('Entry not found')
            row=dict(raw)
        origins=set(json.loads(row['origin_sources']))
        confirmed=json.loads(row['confirmed'] or 'null')
        if confirmed: origins.add(confirmed.get('source'))
        if source in origins: raise ValueError('Cannot submit imported details back to their source database')
        details=validate_details(json.loads(row['details']))
        if not all(details.get(k) for k in ('image_url','gender','evidence')) or not (details.get('urls') or row['source_url']):
            raise ValueError('Add a photo URL, gender, source link and evidence before submitting')
        key, endpoint=SOURCES[source]
        token=db.get_settings().get(key)
        if not token: raise ValueError('Configure the database API key first')
        receipts=json.loads(row['submissions'])
        receipt=receipts.get(source)
        if receipt and receipt.get('state')=='sending':
            raise ValueError('Previous submission outcome is unknown. Check your drafts on the database before retrying.')
        # Create/index locally first; this callback is idempotent for this watchlist entry.
        row['_confirm_same_name']=confirm_same_name is True
        library_id=_library_creator(row,destination)
        if receipt and receipt.get('id'): return {'library_row_id':library_id,**receipt}
        data={'name':row['name'],'aliases':', '.join(json.loads(row['aliases'])),
              'urls':list(dict.fromkeys(filter(None,[row['source_url']]+details.get('urls','').splitlines()))),
              'disambiguation':details.get('biography','')}
        for field in ('gender','ethnicity','country','eye_color','hair_color','height','measurements','tattoos','piercings'):
            if details.get(field): data[field]=details[field]
        for old,new in (('birthdate','birthdate'),('death_date','deathdate')):
            if details.get(old): data[new]=details[old]
        for field in ('career_start_year','career_end_year'):
            if details.get(field): data[field]=int(details[field])
        # Include evidence and the photo link without inventing an uploaded image ID.
        data['urls']=list(dict.fromkeys(data['urls']+[details['image_url']]))
        data['disambiguation']='\n\n'.join(filter(None,[data['disambiguation'],details['evidence']]))
        receipts[source]={'state':'sending'}
        def persist():
            with db.get_conn() as c:
                c.execute('UPDATE performer_watchlist SET submissions=? WHERE id=?',(json.dumps(receipts),identity));c.commit()
        persist()
        response=database_http.post(endpoint,headers={'ApiKey':token},json={
            'query':'mutation($input: PerformerDraftInput!) { submitPerformerDraft(input: $input) { id } }',
            'variables':{'input':data}},timeout=30)
        response.raise_for_status()
        body=response.json()
        if body.get('errors'):
            receipts.pop(source,None);persist()
            raise ValueError('Database rejected submission: '+str(body['errors'][0].get('message','Unknown error')))
        draft_id=((body.get('data') or {}).get('submitPerformerDraft') or {}).get('id')
        if not draft_id: raise ValueError('Database did not return a draft ID; check the destination before retrying')
        receipts[source]={'state':'draft','id':draft_id}
        persist()
        return {'library_row_id':library_id,**receipts[source]}


def profile_image(row):
    confirmed=row.get('confirmed') or {}
    links=row.get('linked_profiles') or {}
    choices=[confirmed.get('image') if confirmed.get('source') in SOURCES else '',
             (row.get('details') or {}).get('image_url')]
    for source in ('IAFD','Coomer'):
        hit=links.get(source) or {}
        image=hit.get('image')
        if not image and source == 'Coomer':
            parsed=urlparse(hit.get('url') or '')
            parts=parsed.path.strip('/').split('/')
            if parsed.hostname in ('coomer.st','coomer.su','site1.coomer.com.co') and len(parts)==3 and parts[1]=='user' and parts[0] in ('onlyfans','fansly','candfans'):
                image=f'https://img.coomer.st/icons/{parts[0]}/{quote(unquote(parts[2]),safe="")}'
        choices.append(image)
    return next((value for value in choices if value and urlparse(value).scheme in ('http','https') and urlparse(value).netloc),'')
