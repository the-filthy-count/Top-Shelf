import threading
import unittest
from types import SimpleNamespace
from app.core.prowlarr_badges import enrich, _EXECUTOR


class BadgeTests(unittest.TestCase):
    def test_slow_database_returns_releases_and_does_not_mutate_them(self):
        release = threading.Event()
        finished = threading.Event()

        def indexes():
            release.wait(2)
            return [], []

        def match(*args):
            finished.set()
            return {'studio': 'Example', 'performers': []}

        db = SimpleNamespace(_build_library_match_indexes=indexes,
                             _tokenize_for_match=lambda s: s.split(),
                             _normalize_release_for_match=lambda s: s,
                             _library_guess_from_release_name=match)
        rows = [{'title': 'Example release'}]
        try:
            self.assertIs(enrich(rows, db, timeout=0.01), rows)
            # Busy enrichment is skipped, not queued behind a stalled database.
            self.assertIs(enrich(rows, db, timeout=0.01), rows)
        finally:
            release.set()
        self.assertTrue(finished.wait(2))
        self.assertNotIn('match', rows[0])

    def test_empty_results_do_not_read_database(self):
        self.assertEqual(enrich([], None), [])


if __name__ == '__main__':
    unittest.main()
