import json
import threading
import unittest
from app.core.manual_lookahead import ManualLookahead


class LookaheadTests(unittest.TestCase):
    def rows(self, count):
        return [dict(id=i, job_type='bulk_folder', payload_json=json.dumps({'file_id': str(i)})) for i in range(count)]

    def test_buffer_is_bounded_and_prepares_before_take(self):
        started = threading.Event()
        pool = ManualLookahead(lambda payload: (started.set(), payload)[1])
        self.addCleanup(pool.shutdown)
        pool.fill(self.rows(100))
        self.assertTrue(started.wait(2))
        self.assertEqual(len(pool.pending), 4)
        self.assertEqual(pool.take(0, {'file_id': '0'}), {'file_id': '0'})
        pool.fill(self.rows(100)[1:])
        self.assertEqual(len(pool.pending), 4)

    def test_changed_request_does_not_use_old_preparation(self):
        pool = ManualLookahead(lambda payload: 'old')
        self.addCleanup(pool.shutdown)
        pool.fill(self.rows(1))
        self.assertIsNone(pool.take(0, {'file_id': '0', 'title': 'edited'}))

    def test_cancelled_jobs_are_evicted_and_failure_falls_back(self):
        def fail(payload):
            raise FileNotFoundError()
        pool = ManualLookahead(fail)
        self.addCleanup(pool.shutdown)
        pool.fill(self.rows(4))
        pool.fill(self.rows(1))
        self.assertEqual(len(pool.pending), 1)
        self.assertIsNone(pool.take(0, {'file_id': '0'}))


class ViceRoutingPreparationTests(unittest.TestCase):
    def test_names_only_preserves_vice_priority_without_normalising_tags(self):
        import ast
        from pathlib import Path
        tree = ast.parse(Path('main.py').read_text())
        node = next(n for n in tree.body if isinstance(n, ast.FunctionDef) and n.name == '_bulk_vice_name')
        env = {'json': json, '_vice_folder_name': lambda name: name}
        exec(compile(ast.Module(body=[node], type_ignores=[]), 'vice-routing', 'exec'), env)
        settings = {'vices_json': json.dumps([{'name': 'Example', 'tags': [{'id': 'unchanged'}]}])}
        self.assertEqual(env['_bulk_vice_name']('example', settings), 'Example')
        self.assertIsNone(env['_bulk_vice_name']('Studio', settings))
        with self.assertRaises(ValueError):
            env['_bulk_vice_name']('Example', {'monitored_tags': '["Example"]'})
