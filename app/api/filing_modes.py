from fastapi import APIRouter, HTTPException
import database as db
from app.core import filing_modes as modes

router = APIRouter()


@router.get('/api/filing-mode')
def read_mode(scope: str, target: str):
    try:
        return modes.state(db, scope, target)
    except ValueError as exc:
        raise HTTPException(400, str(exc))


@router.put('/api/filing-mode')
def save_mode(payload: dict):
    scope, target, mode = payload.get('scope'), payload.get('target'), payload.get('mode')
    if mode is not None and (not isinstance(mode, str) or mode not in modes.MODES):
        raise HTTPException(400, 'Unknown filing mode')
    if not isinstance(target, (str, int)) or isinstance(target, bool):
        raise HTTPException(400, 'A library or entity is required')
    try:
        modes.state(db, scope, target)
        if scope == 'library':
            if mode is None:
                raise ValueError('Library defaults require a filing mode')
            modes.change_library(db, target, mode, payload.get('apply'))
            return modes.state(db, scope, target)
        # An empty override inherits the library default. Separate keys avoid
        # overwriting concurrent edits to other performers or libraries.
        db.save_settings({modes.key(scope, target): mode or ''})
        return modes.state(db, scope, target)
    except ValueError as exc:
        raise HTTPException(400, str(exc))


@router.get('/api/filing-mode/queue')
def queue_mode(filename: str):
    from pathlib import Path
    settings = db.get_settings()
    vice = settings.get('vice_download_watch_dir')
    video = db.resolve_source_video_path(Path(settings.get('source_dir') or ''), filename,
                                         vice_dl_root=Path(vice) if vice else None)
    if video is None:
        raise HTTPException(404, 'Queue file not found')
    return {'mode': modes.mode_for_video(db, video)}
