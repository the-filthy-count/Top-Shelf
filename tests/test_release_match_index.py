import unittest
import database as db
from app.core.release_match_index import build_matcher

class ReleaseIndexTests(unittest.TestCase):
    def test_preserves_order_ambiguity_aliases_and_path_boundaries(self):
        studios=[('examplestudio','Example'),('example','Short')]
        performers=[(('emma','rosie'),'Emma Rosie',1),(('emma',),'Emma',2),
                    (('shared',),'First',3),(('shared',),'Second',4),
                    (('lea','pam'),'Lea Pam',5),(('dare','taylor'),'Dare Taylor',6)]
        lookup=build_matcher(studios,performers,db._tokenize_for_match,db._normalize_release_for_match,db._library_guess_from_release_name)
        for title in ['Example.Studio.Emma.Rosie.1080p','Shared Scene','LeaPam scene',
                      'Léa-Pam Scene','Dare/Taylor Scene','Emma Rosie and Emma','https://host/Lea-Pam.mp4','Nothing']:
            with self.subTest(title=title):
                self.assertEqual(lookup(title),db._library_guess_from_release_name(title,studios,performers))

    def test_compiled_library_index_reuses_candidate_maps_and_serializes_unchanged(self):
        import json
        from app.core.release_match_index import PerformerIndex
        from unittest.mock import Mock
        studios = [('example', 'Example')]
        rows = [(('alice', 'smith'), 'Alice Smith', 1), (('shared',), 'A', 2), (('shared',), 'B', 3)]
        delegate = Mock(wraps=db._library_guess_from_release_name)
        index = PerformerIndex(studios, rows, db._tokenize_for_match, db._normalize_release_for_match, delegate)
        self.assertEqual(json.dumps(index), json.dumps(rows))
        for title in ('AliceSmith scene', 'Shared scene', 'Nothing', 'https://host/Alice-Smith.mp4', ''):
            self.assertEqual(db._library_guess_from_release_name(title, studios, index),
                             db._library_guess_from_release_name(title, studios, rows))
        delegate.reset_mock()
        db._library_guess_from_release_name('Alice Smith scene', studios, index)
        self.assertEqual(delegate.call_count, 1)
        self.assertEqual(delegate.call_args.args[2], [rows[0]])

    def test_indexed_matches_equal_full_scan_on_generated_alias_combinations(self):
        import random
        from app.core.release_match_index import PerformerIndex
        rng = random.Random(53)
        words = ['alice', 'smith', 'emma', 'rosie', 'shared', 'lee']
        rows = [(tuple(rng.choices(words, k=rng.randint(1, 3))), str(i), i // 2) for i in range(100)]
        rows.sort(key=lambda row: -len(row[0]))
        studios = [('example', 'Example')]
        index = PerformerIndex(studios, rows, db._tokenize_for_match, db._normalize_release_for_match, db._library_guess_from_release_name)
        for _ in range(200):
            title = rng.choice([' ', '.', '/', '']).join(rng.choices(words, k=6))
            self.assertEqual(db._library_guess_from_release_name(title, studios, index),
                             db._library_guess_from_release_name(title, studios, rows))
