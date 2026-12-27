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


def eligible_candidate(scene, phash, performers):
    """Use the manual-search exact-hash OR complete-cast rule."""
    import unicodedata
    if distance(scene, phash) == 0:
        return True
    def normal(value):
        return ''.join(c for c in unicodedata.normalize('NFKC', str(value or '')).lower() if c.isalnum())
    wanted = {normal(name) for name in performers if normal(name)}
    if not wanted:
        return True
    names = set()
    for entry in scene.get('performers') or []:
        person = entry.get('performer') or entry
        names.add(normal(person.get('name')))
        aliases = person.get('aliases') or []
        if isinstance(aliases, str):
            aliases = aliases.split(',')
        names.update(normal(alias.get('name') if isinstance(alias, dict) else alias) for alias in aliases)
    return wanted.issubset(names)


def primary_cast_matches(scene, performers, source, linked_ids):
    """Check provider identity or the candidate's primary display name."""
    from app.core.video_matching.decisions import normal
    source_key = str(source or '').casefold()
    cast = []
    for entry in scene.get('performers') or []:
        if isinstance(entry, dict):
            person = entry.get('performer') or entry
            cast.append((str(person.get('id') or person.get('_id') or ''), normal(person.get('name'))))
    for name in performers:
        wanted = normal(name)
        if not wanted:
            continue
        ids = {str(uid) for provider, values in linked_ids.get(name, {}).items()
               if provider.casefold() == source_key for uid in values}
        if ids:
            if len(ids) != 1 or not any(uid in ids or (not uid and primary == wanted)
                                        for uid, primary in cast):
                return False
        elif not any(primary == wanted for _, primary in cast):
            return False
    return True


def automatic_candidate(scene, phash, record, source):
    from app.core.queue_records import saved_ids
    return distance(scene, phash) == 0 or primary_cast_matches(
        scene, (record.get('fields') or {}).get('performers') or [], source, saved_ids(record))



def review_filenames(db, *, read_record=None, filenames=None):
    """Revalidate legacy conflict evidence against current search details."""
    import json
    with db.get_conn() as conn:
        query = """SELECT filename,payload_json FROM queue_suggestions
            WHERE json_valid(payload_json)
              AND json_extract(payload_json, '$._fingerprint_review')=1"""
        if filenames is None:
            rows = conn.execute(query).fetchall()
        else:
            names = sorted(filenames)
            rows = []
            for offset in range(0, len(names), 400):
                batch = names[offset:offset + 400]
                rows.extend(conn.execute(query + ' AND filename IN (' + ','.join('?' for _ in batch) + ')', batch).fetchall())
    read_record = read_record or db.queue_search_record
    records, candidates = {}, {}
    for filename, payload in rows:
        if filename not in records:
            try:
                records[filename] = read_record(filename)
            except ValueError:
                records[filename] = None
        record = records[filename]
        if not record:
            continue
        scene = json.loads(payload)
        if automatic_candidate(scene, record['technical'].get('phash'), record, scene.get('_source')):
            candidates.setdefault(filename, set()).add((scene.get('_source'), scene.get('id')))
    return {filename for filename, ids in candidates.items() if len(ids) > 1}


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
