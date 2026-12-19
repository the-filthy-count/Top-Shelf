import tempfile
import threading
import unittest
from pathlib import Path
from unittest.mock import Mock

from app.core.dated_duplicates import earlier_copy, episode_order, identical_videos
from test_duplicate_filing_safety import load


class DatedDuplicateTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.old, self.new = [Path(tmp.name) / f'Name - S2026E{date} - Unknown - abc.m4v'
                              for date in ('0906', '1214')]
        self.rows = []
        for i, path in enumerate((self.new, self.old), 1):
            path.write_bytes(b'video')
            self.rows.append(dict(destination=str(path), id=i, size_bytes=5, on_disk=True))
        self.db = Mock()
        self.db.library_files_duplicate_groups.return_value = [{'files': self.rows}]
        self.db.media_file_signature.side_effect = lambda p: (p.stat().st_ino, p.stat().st_mtime_ns, p.stat().st_size)
        self.delete = Mock(return_value=5)
        self.status = {}
        env = dict(Path=Path, episode_order=episode_order, db=self.db, earlier_copy=earlier_copy, identical_videos=identical_videos,
                   _dup_resolve_lock=threading.Lock(), _dup_resolve_status=self.status,
                   _health_dup_file_payload=lambda r: r, _health_library_roots=lambda: [tmp.name],
                   _health_assert_path_under_roots=lambda *args: None, emit=Mock(),
                   _duplicate_delete_one_library_video=self.delete)
        for fn in ('_dup_resolution_pixels', '_dup_int_size', '_duplicate_recommend',
                   '_duplicate_resolve_non_keepers', '_run_dup_resolve_all_job'):
            self.run_job = load('main.py', fn, env)

    def test_earlier_wins_regardless_of_id(self):
        self.run_job()
        self.assertEqual(self.status['result']['resolved'], 1)
        self.delete.assert_called_once_with(str(self.new))
        self.db.library_files_clear_duplicate_pending.assert_called_once_with(2)

    def test_same_size_different_bytes(self):
        self.new.write_bytes(b'videX')
        self.run_job()
        self.assertEqual(self.status['result']['skipped'], 1)
        self.delete.assert_not_called()

    def test_hard_link(self):
        self.new.unlink()
        self.new.hardlink_to(self.old)
        self.run_job()
        self.delete.assert_not_called()
        self.assertEqual(self.status['result']['skipped'], 1)

    def test_ambiguous_dates_or_paths(self):
        for name in ('Name - S2026E0230 - Unknown - abc.m4v', 'different.m4v',
                     'other/' + self.old.name, self.new.name):
            self.rows[1]['destination'] = str(self.new.parent / name)
            self.assertIsNone(earlier_copy(self.rows))

    def test_changed_signature(self):
        self.assertFalse(identical_videos(self.old, self.new, Mock(side_effect=[1,2,1,3])))

    def test_cross_season_group_preserves_oldest_and_other_cut(self):
        root = self.old.parent
        for i, year in enumerate((2025, 2023, 2026, 2024)):
            folder = root / f'Season {year}'
            folder.mkdir()
            path = folder / f'Name - S{year}E0509 - Unknown - abc.m4v'
            path.write_bytes(b'other' if year == 2024 else b'video')
            if i >= len(self.rows):
                self.rows.append(dict(id=i+1, size_bytes=5, on_disk=True))
            self.rows[i]['destination'] = str(path)
        self.run_job()
        self.assertEqual([c.args[0] for c in self.delete.call_args_list],
                         [self.rows[i]['destination'] for i in (0, 2)])
        self.db.library_files_mark_duplicate_pending.assert_called_once_with([2, 4])
        self.assertEqual(self.status['result']['freed_bytes'], 10)
        self.assertEqual(self.status['result']['skipped'], 1)

    def test_different_shows_are_separate(self):
        for row, show in zip(self.rows, ('First', 'Second')):
            row['destination'] = str(Path(show) / 'Season 2026' / Path(row['destination']).name)
        self.assertIsNone(earlier_copy(self.rows))
