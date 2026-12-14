import ast
import sqlite3
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock


def load_functions(path, names, namespace):
    for node in ast.parse(Path(path).read_text()).body:
        if isinstance(node, ast.FunctionDef) and node.name in names:
            exec(compile(ast.Module(body=[node], type_ignores=[]), path, 'exec'), namespace)


class BioCorrectionTests(unittest.TestCase):
    def setUp(self):
        self.conn = sqlite3.connect(':memory:')
        self.conn.row_factory = sqlite3.Row
        self.conn.execute('CREATE TABLE performer_bio_fields(row_id INTEGER, field TEXT, value TEXT, edited INTEGER, PRIMARY KEY(row_id, field))')
        self.settings = {}
        self.db = SimpleNamespace(
            favourite_get=lambda rid: {'kind': 'performer'},
            get_conn=lambda: self.conn,
            save_setting=lambda key, value: self.settings.update({key: value}))
        self.ns = {'db': self.db, '_performer_popup_cache_invalidate_row': Mock(), '_favourites_warm': Mock()}
        load_functions('main.py', {'_performer_match_bio_changed', '_performer_bio_sources'}, self.ns)
        self.ns['get_conn'] = lambda: self.conn
        self.ns['PERFORMER_BIO_FIELDS'] = {'country', 'height', 'eye_color'}
        load_functions('database.py', {'performer_bio_merge'}, self.ns)

    def tearDown(self):
        self.conn.close()

    def test_correction_replaces_imports_preserves_manual_values_and_blanks(self):
        self.conn.executemany('INSERT INTO performer_bio_fields VALUES(1,?,?,?)', [
            ('country', 'Wrong country', 0), ('height', '170', 1), ('eye_color', '', 1)])
        self.ns['_performer_match_bio_changed'](1, 'TPDB')
        result = self.ns['performer_bio_merge'](1, {'country': 'Correct country', 'height': '180', 'eye_color': 'blue'})
        self.assertEqual(result, {'country': 'Correct country', 'height': '170', 'eye_color': ''})
        self.assertEqual(self.settings['performer_bio_source:1'], 'TPDB')
        self.ns['_performer_popup_cache_invalidate_row'].assert_called_once_with(1)

    def test_corrected_source_cannot_inherit_stale_iafd_or_other_db_fields(self):
        choose = self.ns['_performer_bio_sources']
        iafd, tpdb, stash, jav = ({'country': label} for label in ('old', 'tpdb', 'stash', 'jav'))
        self.assertEqual(choose('TPDB', iafd, tpdb, stash, jav), (None, tpdb, None, None))
        self.assertEqual(choose('FANSDB', iafd, tpdb, stash, jav), (None, {}, stash, None))
        self.assertEqual(choose('JAVSTASH', iafd, tpdb, stash, jav), (None, {}, None, jav))
        self.assertEqual(choose('IAFD', iafd, tpdb, stash, jav), (iafd, {}, None, None))
        self.assertEqual(choose('', iafd, tpdb, stash, jav), (iafd, tpdb, stash, jav))

    def test_missing_corrected_profile_stays_blank(self):
        self.assertEqual(self.ns['_performer_bio_sources']('TPDB', {'country': 'wrong'}, {}, None, None), (None, {}, None, None))

    def test_non_performer_is_unchanged(self):
        self.db.favourite_get = lambda rid: {'kind': 'studio'}
        self.ns['_performer_match_bio_changed'](1, 'TPDB')
        self.assertEqual(self.settings, {})


if __name__ == '__main__':
    unittest.main()
