import ast
import json
import sqlite3
import time
import unittest
from pathlib import Path
from unittest.mock import patch
from app.core import performer_watchlist as watch


class HTTPError(Exception):
    def __init__(self, status_code, detail):
        self.status_code = status_code
        super().__init__(detail)


class WorkflowTests(unittest.TestCase):
    def setUp(self):
        self.conn = sqlite3.connect(':memory:')
        self.conn.row_factory = sqlite3.Row
        watch.install(self.conn)
        self.patch = patch.object(watch.db, 'get_conn', return_value=self.conn)
        self.patch.start()
        self.addCleanup(self.patch.stop)
        self.addCleanup(self.conn.close)
        tree = ast.parse(Path('app/api/performer_watchlist.py').read_text())
        self.api = {'watch': watch, 'db': watch.db, 'json': json, 'HTTPException': HTTPError, 'Body': lambda x: x}
        for node in tree.body:
            if isinstance(node, ast.FunctionDef) and node.name in ('bulk', 'edit', 'check_all'):
                node.decorator_list = []
                exec(compile(ast.Module(body=[node], type_ignores=[]), 'watchlist-api', 'exec'), self.api)

    def add(self, **values):
        values = {'name': 'Example', **values}
        keys = ','.join(values)
        marks = ','.join('?' for _ in values)
        rid = self.conn.execute(f'INSERT INTO performer_watchlist({keys}) VALUES({marks})', list(values.values())).lastrowid
        self.conn.commit()
        return rid

    def test_failed_retry_preserves_successful_source(self):
        checked = {'TPDB': 'Checked', 'FansDB': 'Check failed — retry later'}
        hit = {'source': 'TPDB', 'id': 'kept', 'name': 'Example'}
        rid = self.add(checks=json.dumps(checked), candidates=json.dumps([hit]), checked_at=time.time())
        row = dict(self.conn.execute('SELECT * FROM performer_watchlist WHERE id=?', (rid,)).fetchone())
        with patch.object(watch.db, 'get_settings', return_value={}), patch.object(watch, 'search_source', return_value=([], 'Checked')) as search, patch.object(watch, 'search_external', return_value=([], 'Checked')):
            watch.check_entry(row)
        self.assertNotIn('TPDB', [call.args[0] for call in search.call_args_list])
        saved = self.conn.execute('SELECT candidates,checks,checking FROM performer_watchlist').fetchone()
        self.assertEqual(json.loads(saved['candidates']), [hit])
        self.assertEqual(json.loads(saved['checks'])['FansDB'], 'Checked')
        self.assertEqual(saved['checking'], 0)

    def test_source_url_edit_invalidates_search(self):
        rid = self.add(source_url='https://example.com/old', checks='{"TPDB":"Checked"}')
        self.api['edit'](rid, {'name':'Example', 'source_url':'https://example.com/new'})
        row = self.conn.execute('SELECT * FROM performer_watchlist').fetchone()
        self.assertEqual(row['checks'], '{}')
        self.assertIsNone(row['confirmed'])
        self.assertEqual(row['revision'], 2)

    def test_bulk_monitoring_stale_worker_and_remove(self):
        rid = self.add(next_check=123)
        row = dict(self.conn.execute('SELECT * FROM performer_watchlist').fetchone())
        self.api['bulk']({'ids':[rid], 'action':'unmonitor'})
        self.api['check_all']()
        self.assertEqual(self.conn.execute('SELECT next_check FROM performer_watchlist').fetchone()[0], 123)
        with patch.object(watch, 'search_source') as search:
            watch.check_entry(row)
            search.assert_not_called()
        self.api['bulk']({'ids':[rid], 'action':'monitor'})
        self.api['bulk']({'ids':[rid], 'action':'check'})
        self.assertEqual(self.conn.execute('SELECT next_check FROM performer_watchlist').fetchone()[0], 0)
        self.api['bulk']({'ids':[rid], 'action':'remove'})
        self.assertEqual(self.conn.execute('SELECT count(*) FROM performer_watchlist').fetchone()[0], 0)

    def test_bulk_rejects_bad_ids_and_actions(self):
        for payload in ({'ids':[True],'action':'remove'}, {'ids':[], 'action':'check'}, {'ids':[1], 'action':'confirm'}):
            with self.assertRaises(HTTPError):
                self.api['bulk'](payload)
