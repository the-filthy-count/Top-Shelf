"""Bounded, disposable preparation; durable queue claims remain authoritative."""
import json
from concurrent.futures import ThreadPoolExecutor
from threading import Lock


class ManualLookahead:
    def __init__(self, prepare, limit=4):
        self.prepare = prepare
        self.limit = limit
        self.pool = ThreadPoolExecutor(max_workers=2, thread_name_prefix='manual-prepare')
        self.lock = Lock()
        self.pending = {}

    @staticmethod
    def key(payload):
        return json.dumps(payload, sort_keys=True)

    def fill(self, rows):
        candidates = {int(r['id']): json.loads(r['payload_json']) for r in rows
                      if r['job_type'] == 'bulk_folder'}
        with self.lock:
            for ident in list(self.pending):
                if ident not in candidates:
                    self.pending.pop(ident)[1].cancel()
            for ident, payload in candidates.items():
                if len(self.pending) >= self.limit:
                    break
                if ident not in self.pending:
                    self.pending[ident] = (self.key(payload), self.pool.submit(self.prepare, payload))

    def take(self, ident, payload):
        with self.lock:
            entry = self.pending.pop(ident, None)
        if not entry:
            return None
        key, future = entry
        if key != self.key(payload):
            future.cancel()
            return None
        try:
            return future.result()
        except Exception:
            # Preparation never changes job state; execution reports real errors.
            return None

    def shutdown(self):
        self.pool.shutdown(wait=False, cancel_futures=True)
