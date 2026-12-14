import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, patch
from test_duplicate_filing_safety import load

class PermanentDuplicateTests(unittest.TestCase):
    def test_library_loser_is_purged(self):
        delete = load('main.py', '_duplicate_delete_one_library_video', {})
        with patch('app.core.video_recovery.archive', return_value={'recovery_id':'op'}) as archive, patch('app.core.queue_recovery.store') as store:
            store.return_value.purge.return_value = {'freed_bytes':123}
            self.assertEqual(delete('/library/old.mp4', permanent=True), 123)
            archive.assert_called_once_with('/library/old.mp4')
            store.return_value.purge.assert_called_once_with('op')

    def test_queue_loser_is_purged_and_failure_is_reported(self):
        db = SimpleNamespace(update_file=Mock(), update_movie=Mock())
        delete = load('main.py', '_queue_discard_source_after_library_phash', {'Path':Path,'db':db,'emit':Mock()})
        with patch('app.core.queue_recovery.archive_pipeline', return_value={'recovery_id':'op'}), patch('app.core.queue_recovery.store') as store:
            result = delete(Path('/queue/old.mp4'),'old.mp4','hash','duplicate')
            self.assertEqual(result['status'], 'removed')
            store.return_value.purge.assert_called_once_with('op')
            store.return_value.purge.side_effect = OSError('permission denied')
            result = delete(Path('/queue/old.mp4'),'old.mp4','hash','duplicate')
            self.assertEqual(result['status'],'error')
            self.assertIn('permanently delete',result['error'])
