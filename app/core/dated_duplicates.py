"""Break Health quality ties for copies filed under different episode dates."""
from datetime import datetime
from pathlib import Path
import re

_DATE = re.compile(r' - S(\d{4})E(\d{4}) - ', re.I)


def _scope(path):
    folder = path.parent
    if re.fullmatch(r'Season [0-9]{4}', folder.name, re.I):
        return folder.parent
    return folder


def earlier_copy(files):
    """Compare dated copies within one show, including sibling seasons."""
    if len(files) != 2:
        return None
    first, second = files
    if not first.get('size_bytes') or first['size_bytes'] != second.get('size_bytes'):
        return None
    paths = [Path(f['destination']) for f in files]
    if _scope(paths[0]) != _scope(paths[1]):
        return None
    names = [p.name for p in paths]
    if _DATE.sub(' - DATE - ', names[0]) != _DATE.sub(' - DATE - ', names[1]):
        return None
    dates = []
    for name in names:
        matches = _DATE.findall(name)
        if len(matches) != 1:
            return None
        try:
            dates.append(datetime.strptime(''.join(matches[0]), '%Y%m%d'))
        except ValueError:
            return None
    if dates[0] == dates[1]:
        return None
    return first if dates[0] < dates[1] else second


def episode_order(row):
    match = _DATE.search(Path(row['destination']).name)
    return match.groups() if match else ('', '')


def identical_videos(keeper, other, signature):
    """Stream without a comparison cache and reject changes during the read."""
    try:
        if any(p.is_symlink() or not p.is_file() for p in (keeper, other)):
            return False
        if keeper.samefile(other) or not keeper.stat().st_size or keeper.stat().st_size != other.stat().st_size:
            return False
        before = signature(keeper), signature(other)
        with keeper.open('rb') as left, other.open('rb') as right:
            while True:
                block = left.read(1024 * 1024)
                if block != right.read(1024 * 1024):
                    return False
                if not block:
                    break
        return before == (signature(keeper), signature(other))
    except OSError:
        return False
