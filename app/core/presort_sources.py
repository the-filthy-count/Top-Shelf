"""Database scope derived from the stable pre-sort folder's library entity."""
from app.core.filing_modes import target_for_video

FIELDS = {
    'StashDB': 'match_stashdb_id', 'TPDB': 'match_tpdb_id',
    'FansDB': 'match_fansdb_id', 'JAVStash': 'match_javstash_id',
    'IAFD': 'match_iafd_url',
}


def for_video(db, video, settings):
    """None means unscoped; an empty set means a linked entity has no DB links."""
    target = target_for_video(db, video, settings)
    if not target or target.get('kind') not in ('performer', 'studio'):
        return None
    row = db.favourite_get(target['id'])
    if not row:
        return set()
    row = dict(row)
    return {source for source, field in FIELDS.items() if str(row.get(field) or '').strip()}
