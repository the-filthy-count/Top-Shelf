"""JAVStash performer lookups using the rate-limited database client."""
from datetime import date

from app.integrations import database_http, provider_status
from app.integrations.fingerprint_cooldown import RateLimited
from scene_search_runtime import SourceSearchError


def spellings(name, alternatives=(), *, limit=None):
    """Try both orders of each distinct two-part name, optionally limiting provider queries."""
    seen = set()
    groups = 0
    for value in (name, *alternatives):
        parts = value.split()
        value = ' '.join(parts)
        if not value or value.casefold() in seen:
            continue
        for term in (value, ' '.join(reversed(parts))) if len(parts) == 2 else (value,):
            if term.casefold() not in seen:
                seen.add(term.casefold())
                yield term
        groups += 1
        if limit is not None and groups >= limit:
            break


def lookup(endpoint, key, name, *, strict=False, alternatives=(), birthdate=None):
    try:
        hits = _query(endpoint, key, name, strict, alternatives, birthdate)
    except RateLimited:
        raise  # The cooldown has its own status and expiry.
    except Exception:
        provider_status.record_performer_search('javstash', failed=True)
        raise
    provider_status.record_performer_search('javstash', failed=False)
    return hits


def _query(endpoint, key, name, strict, alternatives, birthdate):
    terms = [('name', name)] if strict else [
        (field, term) for term in spellings(name, alternatives, limit=3) for field in ('name', 'alias')
    ]
    # A Japanese primary name may only expose its Roman spelling in the
    # returned aliases. Use the date to retrieve candidates, never as proof.
    if not strict and birthdate:
        try:
            day = date.fromisoformat(birthdate)
        except (ValueError, TypeError):
            pass
        else:
            terms.append(('birthdate', {'value': day.isoformat(), 'modifier': 'EQUALS'}))
    variables = {}
    fields = []
    for i, (field, value) in enumerate(terms):
        alias = f'hits{i}'
        variables[alias] = {field: value, 'page': 1, 'per_page': 100 if field == 'birthdate' else 40 if strict else 10}
        fields.append(f'{alias}: queryPerformers(input: ${alias}) {{ performers {{ id name gender aliases images {{ url }} }} }}')
    params = ', '.join(f'${alias}: PerformerQueryInput!' for alias in variables)
    response = database_http.post(endpoint, headers={'ApiKey': key.strip()}, timeout=10,
                                  json={'query': f'query({params}) {{ {" ".join(fields)} }}',
                                        'variables': variables})
    response.raise_for_status()
    body = response.json()
    if body.get('errors'):
        raise SourceSearchError('performer lookup returned an API error')
    hits = {}
    expected = {v.casefold() for v in spellings(name, alternatives)}
    for alias in variables:
        rows = ((body.get('data') or {}).get(alias) or {}).get('performers')
        if not isinstance(rows, list):
            raise SourceSearchError('invalid performer response')
        for row in rows:
            if 'birthdate' in variables[alias]:
                names = [row.get('name'), *(row.get('aliases') or [])]
                if not any(isinstance(v, str) and ' '.join(v.split()).casefold() in expected for v in names):
                    continue
            if row.get('id') and row.get('name'):
                hits.setdefault(row['id'], row)
    return list(hits.values())
