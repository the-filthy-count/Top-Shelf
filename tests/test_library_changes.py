"""Changed-only reconciliation with real SQLite and temporary videos."""
from unittest.mock import Mock, patch
import library_changes as changes
import library_reconcile as lr
import unittest
import test_library_reconcile as fixtures


class ChangedLibraryTests(unittest.TestCase):
    row = fixtures.ReconcileTests.row
    def setUp(self):
        fixtures.ReconcileTests.setUp(self)
        # Start with a fully indexed video, as in the existing library.
        lr.refresh(self.db, self.row(), self.old, lambda p: 'hash', self.probe)
        changes.install(self.db)

    def test_idle_job_does_not_stat_or_hash_library_files(self):
        with patch.object(lr, 'signature', side_effect=AssertionError('Idle filesystem scan')):
            for _ in range(3):
                lr.reconcile(self.db, Mock(), self.probe, {'.mp4'}, print)
        self.assertEqual(changes.pending(self.db, 500), [])

    def test_only_changed_file_is_processed(self):
        self.conn.execute('INSERT INTO library_files(id,destination,filename_stem,phash_2) VALUES(2,?,?,?)',
                          (str(self.root/'untouched.mp4'), 'untouched', 'hash'))
        self.conn.execute('DELETE FROM library_changes')
        self.old.write_bytes(b'changed contents')
        changes.changed_path(self.db, str(self.old), {'.mp4'})
        compute = Mock(return_value='new')
        for now in (100, 161, 200):
            with patch.object(lr, 'monotonic', return_value=now):
                lr.reconcile(self.db, compute, self.probe, {'.mp4'}, print)
        compute.assert_called_once_with(self.old)
        self.assertEqual(changes.pending(self.db, 500), [])

    def test_event_during_processing_is_not_acknowledged(self):
        changes.enqueue(self.db, 1)
        row = changes.pending(self.db, 500)[0]
        changes.enqueue(self.db, 1)
        changes.acknowledge(self.db, row)
        self.assertEqual(len(changes.pending(self.db, 500)), 1)

    def test_explicit_completion_survives_memory_reset(self):
        self.new.write_bytes(b'replacement')
        lr.queue_completion(self.db, str(self.old), str(self.new), {'.mkv'})
        lr._pending.clear()
        self.assertEqual(changes.pending(self.db, 500)[0]['change_output'], str(self.new))

    def test_deferred_file_does_not_starve_other_files(self):
        changes.enqueue(self.db, 1)
        changes.defer(self.db, changes.pending(self.db, 500)[0], 3600)
        self.assertEqual(changes.pending(self.db, 1), [])
        changes.enqueue(self.db, 1)
        self.assertEqual(len(changes.pending(self.db, 1)), 1)

    def test_rename_event_locates_original_record(self):
        self.conn.execute('UPDATE library_files SET filename_stem=? WHERE id=1', ('video',))
        self.old.rename(self.new)
        changes.changed_path(self.db, str(self.new), {'.mkv'})
        self.assertEqual(changes.pending(self.db, 1)[0]['id'], 1)

    def test_directory_move_queues_only_its_children(self):
        changes.changed_path(self.db, str(self.root), {'.mp4'}, directory=True)
        self.assertEqual(changes.pending(self.db, 1)[0]['id'], 1)

    def test_deleted_index_row_clears_work(self):
        changes.enqueue(self.db, 1)
        self.conn.execute('DELETE FROM library_files WHERE id=1')
        self.assertEqual(self.conn.execute('SELECT COUNT(*) FROM library_changes').fetchone()[0], 0)

    @unittest.skipUnless(__import__('importlib.util', fromlist=['find_spec']).find_spec('watchdog'), 'watchdog not installed')
    def test_native_watcher_enqueues_real_video_write(self):
        import sqlite3
        import time
        from contextlib import contextmanager
        from types import SimpleNamespace
        target = self.root / 'watch.sqlite'
        with sqlite3.connect(target) as conn:
            self.conn.backup(conn)
        @contextmanager
        def connection():
            conn = sqlite3.connect(target, timeout=5)
            conn.row_factory = sqlite3.Row
            try:
                with conn:
                    yield conn
            finally:
                conn.close()
        db = SimpleNamespace(get_conn=connection)
        self.addCleanup(changes.stop)
        changes.watch(db, [str(self.root)], {'.mp4'})
        self.old.write_bytes(b'changed via actual filesystem event')
        deadline = time.monotonic() + 3
        while not changes.pending(db, 1) and time.monotonic() < deadline:
            time.sleep(.02)
        self.assertEqual(changes.pending(db, 1)[0]['id'], 1)
