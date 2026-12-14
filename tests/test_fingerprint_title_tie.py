import unittest
from app.core.video_matching.decisions import fingerprint

HASH = '1234567890abcdef'
def scene(identifier, title, value=HASH):
    return {'id': identifier, 'title': title, 'fingerprints': [{'algorithm': 'PHASH', 'hash': value}]}

class TitleTieTests(unittest.TestCase):
    def test_exact_tie_uses_strong_title_in_either_order(self):
        rows = [scene('other', 'Meet Someone'), scene('right', 'The Real Interview')]
        for candidates in (rows, rows[::-1]):
            decision = fingerprint(candidates, HASH, '034 All Vids & Photosets The Real Interview')
            self.assertEqual(decision.state, 'matched')
            self.assertEqual(decision.candidate['id'], 'right')

    def test_equal_titles_remain_review(self):
        self.assertEqual(fingerprint([scene('a', 'The Real Interview'), scene('b', 'The Real Interview')], HASH, 'The Real Interview').state, 'review')

    def test_missing_or_unrelated_title_remains_review(self):
        for title in (None, '', 'Completely Different'):
            self.assertEqual(fingerprint([scene('a', 'One Scene'), scene('b', 'Another Scene')], HASH, title).state, 'review')

    def test_near_hash_tie_does_not_use_title(self):
        rows = [scene('a', 'The Real Interview', '1234567890abcdee'), scene('b', 'Other Scene', '1234567890abcdee')]
        self.assertEqual(fingerprint(rows, HASH, 'The Real Interview').state, 'review')

if __name__ == '__main__':
    unittest.main()
