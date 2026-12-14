import unittest
from unittest.mock import patch
from app.core.filename_parser import cache_signature


class ParserSnapshotTests(unittest.TestCase):
    def test_shared_snapshot_has_same_signature_without_library_rescans(self):
        indexes = ([('studio', 'Studio')], [(('alice',), 'Alice', 1)])
        logos = [{'name': 'Studio', 'slug': 'studio'}]
        with patch('database._build_library_match_indexes', return_value=indexes) as build, \
             patch('database.studio_logo_list_all', return_value=logos) as read:
            expected = cache_signature({})
            build.reset_mock()
            read.reset_mock()
            self.assertEqual(cache_signature({}, library_indexes=indexes, studio_logos=logos), expected)
            build.assert_not_called()
            read.assert_not_called()

    def test_empty_snapshot_does_not_fall_back_to_database(self):
        with patch('database._build_library_match_indexes', side_effect=AssertionError), \
             patch('database.studio_logo_list_all', side_effect=AssertionError):
            cache_signature({}, library_indexes=([], []), studio_logos=[])

    def test_compiled_indexes_preserve_parser_output_and_cache_signature(self):
        import database as db
        from app.core.filename_parser import parse_filename
        from app.core.release_match_index import PerformerIndex
        studios = [('example', 'Example')]
        performers = [(('alice', 'smith'), 'Alice Smith', 1), (('bob', 'jones'), 'Bob Jones', 2)]
        plain = (studios, performers)
        compiled = (studios, PerformerIndex(studios, performers, db._tokenize_for_match,
                                            db._normalize_release_for_match, db._library_guess_from_release_name))
        self.assertEqual(cache_signature({}, library_indexes=plain, studio_logos=[]),
                         cache_signature({}, library_indexes=compiled, studio_logos=[]))
        for filename in ('Alice Smith/[Alice Smith] Example - AliceSmith and Bob Jones 2020-01-01.mp4',
                         'Unknown/No names.mp4'):
            self.assertEqual(parse_filename(filename, {}, library_indexes=plain, studio_logos=[]),
                             parse_filename(filename, {}, library_indexes=compiled, studio_logos=[]))
