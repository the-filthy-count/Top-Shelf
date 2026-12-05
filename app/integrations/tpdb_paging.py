"""Bounded TPDB REST list requests respecting its 25-row page limit."""
import math

class ListResponse:
    def __init__(self, response, body):
        self.response, self.body = response, body
    def json(self):
        return self.body
    def __getattr__(self, name):
        return getattr(self.response, name)

def get_list(url, *, params=None, requester=None, **kwargs):
    from app.integrations.database_http import get
    requester = requester or get
    pairs = list((params or {}).items()) if isinstance(params, dict) else list(params or [])
    values = dict(pairs)
    size = max(1, int(values.get('per_page', values.get('limit', 25))))
    page = max(1, int(values.get('page', 1)))
    # Never forward the ambiguous legacy limit parameter.
    base = [(k,v) for k,v in pairs if k not in ('page','per_page','limit')]
    if size <= 25:
        return requester(url, params=base + [('page',page),('per_page',size)], **kwargs)
    if size > 250:
        raise ValueError('TPDB list request exceeds bounded page budget')
    start = (page - 1) * size
    offset = start % 25
    upstream = start // 25 + 1
    rows = []
    for number in range(upstream, upstream + math.ceil((size + offset) / 25)):
        response = requester(url, params=base + [('page',number),('per_page',25)], **kwargs)
        if response.status_code != 200:
            return response
        body = response.json()
        batch = body.get('data')
        if not isinstance(batch, list):
            raise ValueError('TPDB returned an invalid list')
        rows.extend(batch[offset:] if number == upstream else batch)
        last = (body.get('meta') or {}).get('last_page')
        if (last is not None and number >= int(last)) or (last is None and not (body.get('links') or {}).get('next')):
            break
    merged = dict(body, data=rows[:size])
    meta = dict(body.get('meta') or {})
    if meta.get('total') is not None:
        meta.update(current_page=page, per_page=size, last_page=max(1,math.ceil(int(meta['total'])/size)))
    merged['meta'] = meta
    return ListResponse(response, merged)
