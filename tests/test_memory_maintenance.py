import ast
import unittest
from pathlib import Path
from unittest.mock import Mock, patch
import memory_maintenance as memory


class MemoryMaintenanceTests(unittest.TestCase):
    def setUp(self):
        for name, value in [('_loaded', False), ('_trim', None),
                            ('_state', dict(memory._state, supported=None, calls=0, released_calls=0, error=None))]:
            p=patch.object(memory, name, value);p.start();self.addCleanup(p.stop)

    def test_releases_only_allocator_free_pages_and_reports_observation(self):
        trim=Mock(return_value=1)
        with patch.object(memory, '_load_trim', return_value=trim), \
             patch.object(memory, 'resident_bytes', side_effect=[900,400,450]):
            memory.release_unused_memory()
            state=memory.snapshot()
        trim.assert_called_once_with(0)
        self.assertEqual(state['rss_bytes'],450)
        self.assertEqual(state['allocator']['calls'],1)
        self.assertEqual(state['allocator']['released_calls'],1)
        self.assertEqual(state['allocator']['rss_before_bytes'],900)
        self.assertEqual(state['allocator']['rss_after_bytes'],400)

    def test_no_free_pages_is_normal(self):
        with patch.object(memory, '_load_trim', return_value=Mock(return_value=0)):
            memory.release_unused_memory()
        self.assertEqual(memory._state['calls'],1)
        self.assertEqual(memory._state['released_calls'],0)

    def test_unavailable_allocator_is_a_cached_noop(self):
        with patch.object(memory, '_load_trim', return_value=None) as load:
            memory.release_unused_memory();memory.release_unused_memory()
        load.assert_called_once()
        self.assertFalse(memory._state['supported'])
        self.assertEqual(memory._state['calls'],0)

    def test_overlapping_trim_does_not_wait_or_run_twice(self):
        with patch.object(memory, '_load_trim') as load:
            with memory._lock:
                memory.release_unused_memory()
        load.assert_not_called()

    def test_failure_does_not_break_background_scheduler(self):
        trim=Mock(side_effect=RuntimeError('test'))
        with patch.object(memory, '_load_trim', return_value=trim):
            memory.release_unused_memory();memory.release_unused_memory()
        self.assertEqual(memory._state['error'],'RuntimeError')
        trim.assert_called_once()

    def test_platform_without_glibc_is_supported(self):
        with patch.object(memory.sys,'platform','darwin'):
            self.assertIsNone(memory._load_trim())
        with patch.object(memory.ctypes,'CDLL',return_value=object()):
            self.assertIsNone(memory._load_trim())
        with patch.object(Path,'read_text',side_effect=OSError):
            self.assertIsNone(memory.resident_bytes())

    def test_scheduler_runs_at_most_one_trim_per_minute(self):
        tree=ast.parse((Path(__file__).resolve().parents[1]/'main.py').read_text())
        calls=[n for n in ast.walk(tree) if isinstance(n,ast.Call)
               and any(k.arg=='id' and isinstance(k.value,ast.Constant) and k.value.value=='allocator-trim' for k in n.keywords)]
        self.assertEqual(len(calls),1)
        options={k.arg:ast.literal_eval(k.value) for k in calls[0].keywords}
        self.assertEqual(options['seconds'],60)
        self.assertEqual(options['max_instances'],1)
        self.assertTrue(options['coalesce'])
