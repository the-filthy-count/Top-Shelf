import ast
from pathlib import Path
from unittest.mock import Mock
import unittest
import database as db
import test_suggestion_rule_versions as fixtures


class DeferredWantedTests(unittest.TestCase):
    setUp = fixtures.SuggestionRuleVersionTests.setUp

    def env(self, rows):
        names = {'_queue_wanted_cross_reference', '_drain_wanted_cross_references',
                 '_wanted_cross_reference_by_phash'}
        tree = ast.parse(Path('main.py').read_text())
        proxy = Mock(wraps=db)
        proxy.wanted_active_external_ids.return_value = rows
        query = Mock(return_value=[{'id': 'matched'}])
        env = {'db': proxy, 'query_stashbox': query,
               'get_api_keys': lambda: dict.fromkeys(('stashdb', 'tpdb', 'fansdb'), 'key')}
        for name in ('STASHDB_ENDPOINT', 'TPDB_ENDPOINT', 'FANSDB_ENDPOINT', 'STASHDB_QUERY', 'TPDB_QUERY'):
            env[name] = name
        exec(compile(ast.Module(body=[n for n in tree.body if isinstance(n, ast.FunctionDef) and n.name in names], type_ignores=[]), 'wanted', 'exec'), env)
        return env, query

    def test_submit_is_local_deduplicated_and_drain_only_queries_wanted_source(self):
        env, query = self.env([{'kind': 'scene', 'source': 'fansdb'}])
        env['_queue_wanted_cross_reference']('abc')
        env['_queue_wanted_cross_reference']('abc')
        query.assert_not_called()
        with db.get_conn() as conn:
            self.assertEqual(conn.execute('SELECT COUNT(*) FROM wanted_pending_phashes').fetchone()[0], 1)
        env['_drain_wanted_cross_references']()
        query.assert_called_once_with('abc', 'FANSDB_ENDPOINT', 'key', 'STASHDB_QUERY', 'scene')
        with db.get_conn() as conn:
            self.assertEqual(conn.execute('SELECT COUNT(*) FROM wanted_pending_phashes').fetchone()[0], 0)

    def test_network_failure_keeps_durable_work(self):
        env, query = self.env([{'kind': 'scene', 'source': 'fansdb'}])
        env['_queue_wanted_cross_reference']('abc')
        query.side_effect = TimeoutError()
        env['_drain_wanted_cross_references']()
        with db.get_conn() as conn:
            self.assertEqual(conn.execute('SELECT phash FROM wanted_pending_phashes').fetchone()[0], 'abc')

    def test_empty_wanted_list_never_queries_providers(self):
        env, query = self.env([])
        self.assertTrue(env['_wanted_cross_reference_by_phash']('abc'))
        query.assert_not_called()
