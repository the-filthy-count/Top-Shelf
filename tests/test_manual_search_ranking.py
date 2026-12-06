import unittest
from app.core.scene_relevance import rank_manual_results


class ManualRankingTests(unittest.TestCase):
    def test_noisy_title_ranks_without_hiding_other_hash_hits(self):
        rows = [{'id': 'other', 'title': 'Meet Someone'},
                {'id': 'best', 'title': 'The Real Interview'},
                {'id': 'missing'}]
        ranked = rank_manual_results(rows, '034 All Vids & Photosets The Real Interview', keep_all=True)
        self.assertEqual(ranked[0]['id'], 'best')
        self.assertEqual({r['id'] for r in ranked}, {'other', 'best', 'missing'})

    def test_existing_strict_callers_remain_strict(self):
        self.assertEqual(rank_manual_results([{'title': 'Unrelated'}], 'The Real Interview'), [])

if __name__ == '__main__':
    unittest.main()
