import threading
import unittest
from app.core import linked_images

class LinkedImageTests(unittest.TestCase):
    def setUp(self):
        linked_images._jobs.clear()

    def test_fast_source_visible_while_slow_source_pending_and_requests_reused(self):
        release = threading.Event()
        calls = []
        def fetch(row):
            source = 'tpdb' if row.get('match_tpdb_id') else 'fansdb'
            calls.append(source)
            if source == 'tpdb': release.wait(10)
            return [{'image':source}]
        row = {'kind':'performer','match_tpdb_id':'1','match_fansdb_id':'2'}
        try:
            result = linked_images.candidates(row, fetch)
            self.assertEqual(result['candidates'], [{'image':'fansdb'}])
            self.assertEqual(result['pending'], ['tpdb'])
            release.set()
            result = linked_images.candidates(row, fetch)
            self.assertEqual(len(result['candidates']),2)
            self.assertEqual(sorted(calls),['fansdb','tpdb'])
        finally:
            release.set()

    def test_failed_source_does_not_hide_successful_results(self):
        def fetch(row):
            if row.get('match_tpdb_id'): raise RuntimeError('offline')
            return [{'image':'good'}]
        result = linked_images.candidates({'match_tpdb_id':'1','match_fansdb_id':'2'},fetch)
        self.assertEqual(result['unavailable'],['tpdb'])
        self.assertEqual(result['candidates'],[{'image':'good'}])
