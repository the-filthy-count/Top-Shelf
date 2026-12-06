from fastapi import APIRouter
from fastapi.responses import Response
from app.integrations.tpdb_artwork import fetch, validate_url

router = APIRouter()


@router.get('/api/metadata/tpdb-image')
def artwork(url: str):
    try:
        validate_url(url)
    except ValueError:
        return Response(status_code=400)
    try:
        data, mime = fetch(url)
        return Response(data, media_type=mime, headers={'Cache-Control':'private, max-age=3600'})
    except Exception:
        return Response(status_code=502, headers={'Cache-Control':'no-store'})
