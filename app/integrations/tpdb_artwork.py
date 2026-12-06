"""Bounded fallback for public TPDB CDN artwork; never an arbitrary URL proxy."""
from collections import OrderedDict
from io import BytesIO
from threading import Lock, BoundedSemaphore
from urllib.parse import urlsplit
import time
import requests
from PIL import Image

_cache = OrderedDict()
_lock = Lock()
_slots = BoundedSemaphore(4)
_MAX_BYTES = 8 * 1024 * 1024
_CACHE_BYTES = 64 * 1024 * 1024


def validate_url(url):
    parts = urlsplit(url)
    if (parts.scheme != 'https' or parts.netloc != 'cdn.theporndb.net'
            or not parts.path.startswith(('/performer/', '/scene/', '/site/'))
            or parts.query or parts.fragment):
        raise ValueError('Only public TPDB CDN artwork is supported')
    return url


def fetch(url):
    url = validate_url(url)
    with _lock:
        cached = _cache.get(url)
        if cached and cached[0] > time.monotonic():
            _cache.move_to_end(url)
            return cached[1:]
        _cache.pop(url, None)
    if not _slots.acquire(timeout=1):
        raise TimeoutError('Artwork downloads busy')
    try:
        deadline = time.monotonic() + 10
        with requests.get(url, timeout=(3, 5), stream=True, allow_redirects=False) as response:
            if response.status_code != 200:
                raise ValueError('TPDB artwork unavailable')
            data = bytearray()
            for chunk in response.iter_content(65536):
                if time.monotonic() > deadline:
                    raise TimeoutError('Artwork download timed out')
                data.extend(chunk)
                if len(data) > _MAX_BYTES:
                    raise ValueError('Artwork exceeds size limit')
        data = bytes(data)
        with Image.open(BytesIO(data)) as picture:
            if picture.width * picture.height > 40_000_000:
                raise ValueError('Artwork dimensions too large')
            mime = Image.MIME.get(picture.format)
            if mime not in ('image/jpeg', 'image/png', 'image/webp', 'image/gif'):
                raise ValueError('Unsupported artwork format')
            picture.verify()
        with _lock:
            _cache[url] = (time.monotonic() + 3600, data, mime)
            while sum(len(entry[1]) for entry in _cache.values()) > _CACHE_BYTES or len(_cache) > 256:
                _cache.popitem(last=False)
        return data, mime
    finally:
        _slots.release()
