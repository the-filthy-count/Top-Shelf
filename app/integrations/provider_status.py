"""Credential-free status of observed database requests; no background probes."""
import math
import threading
import time
from urllib.parse import urlsplit

PROVIDERS = {
    'stashdb': ('StashDB', ('stashdb.org',)),
    'tpdb': ('TPDB', ('api.theporndb.net', 'theporndb.net')),
    'fansdb': ('FansDB', ('fansdb.cc',)),
    'javstash': ('JAVStash', ('javstash.org',)),
}
_lock = threading.Lock()
_observed = {}


def record(url, response=None, failed=False):
    host = urlsplit(url).hostname
    key = next((key for key, (_, hosts) in PROVIDERS.items() if host in hosts), None)
    if key is None:
        return
    if failed:
        state, detail = 'error', 'Request failed or timed out'
    else:
        code = response.status_code
        state, detail = ('ok', 'Last request succeeded') if 200 <= code < 300 else ('error', f'HTTP {code}')
        if state == 'ok':
            try:
                body = response.json()
                if isinstance(body, dict) and body.get('errors'):
                    state, detail = 'error', 'Database returned an API error'
            except (ValueError, TypeError):
                state, detail = 'error', 'Invalid API response'
    with _lock:
        _observed[key] = (state, detail, time.monotonic())


def request(url, send):
    try:
        response = send()
    except Exception:
        record(url, failed=True)
        raise
    record(url, response)
    return response


async def request_async(url, send):
    try:
        response = await send()
    except Exception:
        record(url, failed=True)
        raise
    record(url, response)
    return response


def record_performer_search(provider, failed):
    # Other operations can succeed while performer search is failing.
    with _lock:
        key = (provider, 'performer')
        if failed:
            _observed[key] = ('error', 'Performer search failed', time.monotonic())
        else:
            _observed.pop(key, None)


def snapshot(settings):
    from app.integrations.fingerprint_cooldown import active_waits
    waits = {item['provider']: item for item in active_waits()}
    with _lock:
        observed = dict(_observed)
    rows = []
    for key, (name, hosts) in PROVIDERS.items():
        if not str(settings.get('api_key_' + key) or '').strip():
            continue
        state, detail, checked = observed.get(key, ('unknown', 'Not yet checked', 0))
        wait = max((waits.get(host, {}) for host in hosts), key=lambda item: item.get('seconds', 0), default={})
        seconds = wait.get('seconds', 0)
        failure = observed.get((key, 'performer'))
        if failure and time.monotonic() - failure[2] <= 900:
            state, detail, checked = failure
        if seconds:
            state, detail = 'cooldown', 'Waiting before retrying database access'
        elif state == 'ok' and time.monotonic() - checked > 900:
            state, detail = 'unknown', 'No recent request; status not verified'
        rows.append({'id': key, 'name': name, 'state': state, 'detail': detail,
                     'seconds': math.ceil(seconds), 'duration': wait.get('duration', 0)})
    return rows
