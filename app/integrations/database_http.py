"""Identified database requests and shared JAVStash API policy."""
import asyncio
import json
import re
import threading
import time
from urllib.parse import urlsplit
import requests
from app.integrations import provider_status

USER_AGENT = 'Top-Shelf (+https://github.com/the-filthy-count/Top-Shelf)'
_HOSTS = {'javstash.org', 'stashdb.org', 'fansdb.cc', 'api.theporndb.net', 'theporndb.net'}
_lock = threading.Lock()
_next = {}


def _delay(url):
    parsed = urlsplit(url)
    host = parsed.hostname
    if host == 'javstash.org':
        key, interval = host, 1.05
    elif host == 'api.theporndb.net' or (host == 'theporndb.net' and parsed.path == '/graphql'):
        key, interval = 'tpdb', .55
    else:
        return 0
    # Recheck after each wait: another worker may have received a block meanwhile.
    from app.integrations import fingerprint_cooldown
    fingerprint_cooldown._check_blocked(url)
    cooldown = fingerprint_cooldown.remaining(url)
    if cooldown > 0:
        raise fingerprint_cooldown.RateLimited('Provider cooling down', cooldown)
    with _lock:
        now = time.monotonic()
        delay = _next.get(key, 0) - now
        if delay <= 0:
            _next[key] = now + interval  # Shared by sync/async workers, REST and GraphQL.
            return 0
        return delay


def prepare(url, kwargs):
    options = dict(kwargs)
    host = urlsplit(url).hostname
    if host in _HOSTS:
        options['headers'] = {k:v for k,v in (options.get('headers') or {}).items() if k.lower() != 'user-agent'}
        options['headers']['User-Agent'] = USER_AGENT
    legacy = None
    body = options.get('json') or {}
    if host == 'javstash.org' and isinstance(body, dict):
        query = body.get('query') or ''
        match = re.search(r'\b(searchPerformer[s]?|searchScene[s]?)\s*\(([^)]*)\)\s*\{', query)
        if match:
            legacy, args = match.group(1, 2)
            variables = body.get('variables') or {}
            term = re.search(r'term\s*:\s*(\$\w+|"(?:[^"\\]|\\.)*")', args)
            if not term:
                raise ValueError('JAVStash search requires a term')
            token = term.group(1)
            name = variables.get(token[1:]) if token.startswith('$') else json.loads(token)
            limit = re.search(r'limit\s*:\s*(\$\w+|\d+)', args)
            token = limit.group(1) if limit else '25'
            per_page = variables.get(token[1:]) if token.startswith('$') else int(token)
            per_page = min(50, max(1, int(per_page or 25)))
            start = match.end(); depth = 1; end = start
            while end < len(query) and depth:
                depth += (query[end] == '{') - (query[end] == '}')
                end += 1
            if depth:
                raise ValueError('Invalid JAVStash search selection')
            kind = 'Performer' if 'Performer' in legacy else 'Scene'
            field = 'performers' if kind == 'Performer' else 'scenes'
            options['json'] = {'query': 'query($input: '+kind+'QueryInput!) { query'+kind+'s(input: $input) { '+field+' { '+query[start:end-1]+' } } }',
                               'variables': {'input': {('name' if kind == 'Performer' else 'title'): name or '', 'page': 1, 'per_page': per_page}}}
    return options, legacy


def _restore(response, legacy):
    if legacy and response.status_code < 400:
        body = response.json()
        data = body.get('data')
        if isinstance(data, dict):
            kind = 'Performer' if 'Performer' in legacy else 'Scene'
            field = 'performers' if kind == 'Performer' else 'scenes'
            result = data.get('query'+kind+'s')
            if isinstance(result, dict):
                data[legacy] = result.get(field) or []
                response._content = json.dumps(body).encode()
    return response


def post(url, *, session=None, **kwargs):
    options, legacy = prepare(url, kwargs)
    def request():
        while (delay := _delay(url)) > 0:
            time.sleep(delay)
        return provider_status.request(url, lambda: (session or requests).post(url, **options))
    if urlsplit(url).hostname in _HOSTS:
        from app.integrations.fingerprint_cooldown import send_once
        response = send_once(url, request)
    else:
        response = request()
    return _restore(response, legacy)


async def post_async(client, url, **kwargs):
    options, legacy = prepare(url, kwargs)
    while (delay := _delay(url)) > 0:
        await asyncio.sleep(delay)
    return _restore(await provider_status.request_async(url, lambda: client.post(url, **options)), legacy)


def get(url, *, session=None, **kwargs):
    options, _ = prepare(url, kwargs)
    def request():
        while (delay := _delay(url)) > 0:
            time.sleep(delay)
        return provider_status.request(url, lambda: (session or requests).get(url, **options))
    if urlsplit(url).hostname in _HOSTS:
        from app.integrations.fingerprint_cooldown import send_once
        return send_once(url, request)
    return request()
