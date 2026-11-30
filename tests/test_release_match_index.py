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
