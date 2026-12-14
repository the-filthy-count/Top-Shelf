"""Return unused glibc allocator pages without evicting live application data.

The Docker image limits arenas at process startup. This low-frequency worker
also releases free pages trapped between allocations in long-lived threads.
It deliberately does not run a full Python GC or trim on HTTP request paths.
"""
import ctypes
import os
import sys
import threading
import time
from pathlib import Path

_lock = threading.Lock()
_loaded = False
_trim = None
_state = {'supported': None, 'calls': 0, 'released_calls': 0,
          'last_duration_ms': None, 'rss_before_bytes': None,
          'rss_after_bytes': None, 'error': None}


def resident_bytes():
    try:
        return int(Path('/proc/self/statm').read_text().split()[1]) * os.sysconf('SC_PAGE_SIZE')
    except (OSError, ValueError, IndexError):
        return None


def _load_trim():
    if sys.platform != 'linux':
        return None
    try:
        function = ctypes.CDLL(None).malloc_trim
    except (AttributeError, OSError):
        return None
    function.argtypes = [ctypes.c_size_t]
    function.restype = ctypes.c_int
    return function


def release_unused_memory():
    """glibc is thread-safe; only already-free pages can be returned to Linux."""
    global _loaded, _trim
    if not _lock.acquire(blocking=False):
        return
    try:
        if not _loaded:
            _trim = _load_trim()
            _loaded = True
            _state['supported'] = _trim is not None
        if _trim is None:
            return
        before = resident_bytes()
        started = time.monotonic()
        try:
            released = bool(_trim(0))
        except Exception as exc:
            _state['error'] = type(exc).__name__
            _trim = None  # Do not repeatedly fail in the scheduler.
            return
        _state.update(calls=_state['calls'] + 1,
                      released_calls=_state['released_calls'] + int(released),
                      last_duration_ms=round((time.monotonic() - started) * 1000, 2),
                      rss_before_bytes=before, rss_after_bytes=resident_bytes())
    finally:
        _lock.release()


def snapshot():
    with _lock:
        state = dict(_state)
    # Before/after RSS is observational: other workers may allocate concurrently.
    return {'rss_bytes': resident_bytes(), 'allocator': state}
