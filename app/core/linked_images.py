"""Share bounded background image lookups across picker requests."""
import json
import threading
import time
from concurrent.futures import ThreadPoolExecutor, wait

_pool = ThreadPoolExecutor(max_workers=4, thread_name_prefix='linked-images')
_lock = threading.Lock()
_jobs = {}


def candidates(row, fetch):
    keys = ('tpdb', 'stashdb', 'fansdb', 'javstash')
    try:
        groups = json.loads(row.get('group_ids_json') or '{}') if row.get('is_group') else {}
    except (ValueError, TypeError):
        groups = {}
    if not isinstance(groups, dict):
        groups = {}
    jobs, queued = [], []
    now = time.monotonic()
    with _lock:
        for key, (future, started) in list(_jobs.items()):
            if future.done() and now - started > (30 if future.exception() else 300):
                del _jobs[key]
        for source in keys:
            if not row.get('match_' + source + '_id') and not groups.get(source):
                continue
            part = dict(row)
            for other in keys:
                if other != source:
                    part['match_' + other + '_id'] = ''
            part['group_ids_json'] = json.dumps({source: groups.get(source, [])})
            key = json.dumps(part, sort_keys=True, default=str)
            if key not in _jobs:
                # Avoid an unbounded executor backlog during a provider outage.
                if sum(not f.done() for f, _ in _jobs.values()) >= 32:
                    queued.append(source)
                    continue
                _jobs[key] = (_pool.submit(fetch, part), now)
            jobs.append((source, _jobs[key][0]))
    wait([future for _, future in jobs], timeout=2)
    items, pending, errors, seen = [], queued, [], set()
    for source, future in jobs:
        if not future.done():
            pending.append(source)
        elif future.exception():
            errors.append(source)
        else:
            for item in future.result() or []:
                if item.get('image') and item['image'] not in seen:
                    seen.add(item['image'])
                    items.append(item)
    return {'candidates': items, 'pending': pending, 'unavailable': errors}
