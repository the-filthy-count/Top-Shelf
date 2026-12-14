"""Optional library badges must never delay release search indefinitely."""
from runtime_jobs import BoundedExecutor

_EXECUTOR = BoundedExecutor(max_workers=1, pending=0, thread_name_prefix='prowlarr-badges')


def enrich(results, db, timeout=2.0):
    if not results:
        return results
    # Workers only touch copies: an expired task cannot mutate the response.
    copies = [dict(result) for result in results]

    def lookup():
        from app.core.release_match_index import build_matcher
        studios, performers = db._build_library_match_indexes()
        matcher = build_matcher(studios, performers, db._tokenize_for_match,
                                db._normalize_release_for_match,
                                db._library_guess_from_release_name)
        for result in copies:
            title = (result.get('title') or '').strip()
            if title:
                match = matcher(title)
                result['match'] = {'studio': match.get('studio'),
                                   'performers': (match.get('performers') or [])[:3]}
        return copies

    try:
        future = _EXECUTOR.submit(lookup)
    except RuntimeError:
        return results
    try:
        return future.result(timeout=timeout)
    except Exception:
        future.cancel()
        return results
