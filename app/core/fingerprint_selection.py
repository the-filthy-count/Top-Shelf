"""Choose among a database's fingerprint hits without depending on response order."""


def distance(scene, phash):
    from app.core.video_matching.decisions import distance as measure
    return measure(scene,phash)


def select_scene(matches, phash):
    from app.core.video_matching.decisions import fingerprint
    return fingerprint(matches,phash).candidate


def save_review(db, filename, matches, source, phash):
    """Preserve ambiguous hits in the existing suggestions review queue."""
    rows = {}
    for scene in matches:
        if not isinstance(scene, dict) or not scene.get('id'):
            continue
        dist = distance(scene, phash)
        payload = dict(scene, _source=source, _fingerprint_review=True)
        payload['_reasons'] = [{'label': 'Fingerprint ambiguity — review required', 'kind': 'warning'}]
        images = scene.get('images') or []
        rows[str(scene['id'])] = {
            'source_db': source, 'source_id': str(scene['id']),
            'score': (64-dist)/64 if dist is not None else 0,
            'title': scene.get('title') or '', 'date': scene.get('release_date') or '',
            'studio': (scene.get('studio') or {}).get('name') or '',
            'performers': ', '.join((p.get('performer') or p).get('name') or '' for p in scene.get('performers') or []),
            'thumb_url': images[0].get('url', '') if images else '', 'payload': payload,
        }
    db.update_file(filename, status='unmatched')
    db.queue_suggestions_add(filename, list(rows.values()))


def review_filenames(db):
    """Expose saved fingerprint conflicts to the queue without treating misses as review."""
    with db.get_conn() as conn:
        return {row[0] for row in conn.execute("""SELECT DISTINCT filename
            FROM queue_suggestions
            WHERE json_valid(payload_json)
              AND json_extract(payload_json, '$._fingerprint_review')=1""")}


def merge_review_candidates(results, suggestions, sources=None):
    """Include the evidence behind a conflict even when text search finds nothing.

    These are candidates for human review, never automatic match approvals.
    The manual-search cast/fingerprint gate still applies in the client.
    """
    import json
    merged = list(results)
    positions = {(s.get('_source'), str(s.get('id'))): i for i, s in enumerate(merged)}
    for row in suggestions:
        try:
            scene = json.loads(row.get('payload_json') or '{}')
        except (ValueError, TypeError):
            continue
        if not isinstance(scene, dict) or not scene.get('_fingerprint_review') or not scene.get('id'):
            continue
        source = row['source_db']
        if sources and source.upper() not in sources:
            continue
        scene = dict(scene, _source=source)
        key = (source, str(scene['id']))
        if key in positions:
            merged[positions[key]] = dict(merged[positions[key]], **scene)
        else:
            positions[key] = len(merged)
            merged.append(scene)
    return merged
