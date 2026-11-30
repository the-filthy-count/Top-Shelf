"""Normalise TPDB artwork fields across API response shapes."""
def image_url(value):
    if isinstance(value, str):
        return value
    if isinstance(value, dict):
        for key in ('medium', 'large', 'full', 'small', 'url'):
            url = image_url(value.get(key))
            if url:
                return url
    if isinstance(value, list):
        for item in value:
            url = image_url(item)
            if url:
                return url
    return ''

def scene_image(scene):
    for key in ('background', 'image', 'poster', 'poster_image', 'posters'):
        url = image_url(scene.get(key))
        if url:
            return url
    return ''
