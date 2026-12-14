"""Saved conflict evidence must survive a fresh text search with no results."""
import json
import unittest
from app.core.fingerprint_selection import merge_review_candidates


class ReviewSearchTests(unittest.TestCase):
    def row(self, identifier='one', source='StashDB', review=True):
        return {'source_db': source, 'payload_json': json.dumps({
            'id': identifier, '_fingerprint_review': review,
            'fingerprints': [{'algorithm': 'PHASH', 'hash': '1234567890abcdef'}],
            'performers': [{'performer': {'name': 'Alice'}}]})}

    def test_empty_search_preserves_conflict_and_evidence(self):
        results = merge_review_candidates([], [self.row(), self.row('two')])
        self.assertEqual([s['id'] for s in results], ['one', 'two'])
        self.assertEqual(results[0]['fingerprints'][0]['hash'], '1234567890abcdef')
        self.assertEqual(results[0]['performers'][0]['performer']['name'], 'Alice')

    def test_duplicate_keeps_hash_evidence(self):
        results = merge_review_candidates([{'id': 'one', '_source': 'StashDB', 'title': 'Title'}], [self.row()])
        self.assertEqual(len(results), 1)
        self.assertEqual(results[0]['title'], 'Title')
        self.assertTrue(results[0]['fingerprints'])

    def test_sources_nonconflicts_and_invalid_payloads(self):
        results = merge_review_candidates([], [self.row(), self.row(source='TPDB'),
            self.row(review=False), {'payload_json': 'broken'}, {'payload_json': '[]'}], {'TPDB'})
        self.assertEqual(len(results), 1)
        self.assertEqual(results[0]['_source'], 'TPDB')


if __name__ == '__main__':
    unittest.main()
