import tempfile
import unittest
import sqlite3
import shutil
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, patch
from test_duplicate_filing_safety import load


class PresortDuplicateTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        self.library = self.root / 'library'
        self.library.mkdir()
        self.old = self.library / 'scene.mp4'
        self.old.write_bytes(b'old')
        self.new = self.root / 'incoming.mp4'
        self.new.write_bytes(b'better')
        self.env = {'Path': Path, 'emit': Mock(),
            'db': SimpleNamespace(media_file_signature=lambda p: 'stable',
                library_files_active_matching_phash=lambda h: [{'destination': str(self.old)}]),
            '_queue_library_duplicate_scope': lambda *a, **k: self.library,
            '_queue_source_video_dup_compare_payload': lambda *a: {'destination': str(self.new), 'phash':'hash'},
            '_health_dup_file_payload': lambda row: row,
            '_phash_for_library_destination': lambda p: 'hash',
            '_library_duplicate_comparable': lambda *a: True,
            'get_video_duration': lambda p: 100,
            '_duplicate_recommend': lambda rows: {'confidence': 'high', 'keeper': rows[-1]},
            '_upgrade_library_duplicate': Mock(return_value={'status': 'filed'}),
            '_queue_discard_source_after_library_phash': Mock(return_value={'status': 'removed'})}
        self.resolve = load('main.py', '_queue_resolve_phash_vs_indexed_library', self.env)

    def test_better_incoming_files_without_provider_lookup(self):
        self.assertEqual(self.resolve(self.new, 'incoming.mp4', 'hash'), {'status': 'filed'})
        self.env['_upgrade_library_duplicate'].assert_called_once_with(self.new, 'incoming.mp4', 'hash', self.old, 'stable', source_signature='stable')
        self.env['_queue_discard_source_after_library_phash'].assert_not_called()

    def test_better_library_keeps_incumbent(self):
        self.env['_duplicate_recommend'] = lambda rows: {'confidence': 'high', 'keeper': rows[0]}
        self.assertEqual(self.resolve(self.new, 'incoming.mp4', 'hash'), {'status': 'removed'})
        self.env['_upgrade_library_duplicate'].assert_not_called()

    def test_no_scope_or_wrong_destination_never_deletes(self):
        for scope in (None, self.root / 'someone-else'):
            self.env['_queue_library_duplicate_scope'] = lambda *a, **k: scope
            self.assertIsNone(self.resolve(self.new, 'incoming.mp4', 'hash'))
        self.env['_upgrade_library_duplicate'].assert_not_called()
        self.env['_queue_discard_source_after_library_phash'].assert_not_called()

    def test_uncertain_or_incompatible_requires_review(self):
        self.env['_duplicate_recommend'] = lambda rows: {'confidence': 'low', 'keeper': rows[0]}
        self.assertIsNone(self.resolve(self.new, 'incoming.mp4', 'hash'))
        self.env['_library_duplicate_comparable'] = lambda *a: False
        self.assertIsNone(self.resolve(self.new, 'incoming.mp4', 'hash'))
        self.env['_queue_discard_source_after_library_phash'].assert_not_called()

    def test_changed_incoming_hash_or_file_is_not_deleted(self):
        self.env['_queue_source_video_dup_compare_payload'] = lambda *a: {'phash': 'changed'}
        self.assertIsNone(self.resolve(self.new, 'incoming.mp4', 'hash'))
        self.env['_queue_source_video_dup_compare_payload'] = lambda *a: {'phash': 'hash'}
        calls = 0
        def signature(path):
            nonlocal calls
            if path == self.new:
                calls += 1
                return 'before' if calls == 1 else 'after'
            return 'stable'
        self.env['db'].media_file_signature = signature
        self.assertIsNone(self.resolve(self.new, 'incoming.mp4', 'hash'))
        self.env['_upgrade_library_duplicate'].assert_not_called()
        self.env['_queue_discard_source_after_library_phash'].assert_not_called()

    def test_cleanup_does_not_remove_another_library_entry(self):
        outside = self.root / 'other-performer' / 'scene.mp4'
        outside.parent.mkdir()
        outside.write_bytes(b'other')
        env = dict(self.env)
        env['db'] = SimpleNamespace(media_file_signature=lambda p:'stable',
            favourite_list=lambda:[{'path':str(self.library)}],
            library_files_active_matching_phash=lambda p:[{'destination':str(outside)}])
        env['_load_vices'] = lambda:[]
        env['_duplicate_delete_one_library_video'] = Mock()
        fn = load('main.py', '_cleanup_superseded_library_copies', env)
        fn({'status':'filed', 'destination':str(self.old)}, 'hash')
        env['_duplicate_delete_one_library_video'].assert_not_called()

    def test_runtime_and_media_information_are_required(self):
        comparable = load('main.py', '_library_duplicate_comparable', {})
        good = dict(media_duration=600, media_width=1920, media_height=1080, size_bytes=1000)
        self.assertTrue(comparable(good, {**good, 'media_duration': 602}))
        for change in ({'media_duration': 300}, {'media_duration': None}, {'media_width': 0}, {'size_bytes': 0}):
            self.assertFalse(comparable(good, {**good, **change}))

    def test_studio_priority_and_ambiguous_scope(self):
        lookup = Mock(return_value=(self.library, 'Studio'))
        env = {'Path': Path, 'db': SimpleNamespace(get_settings=lambda: {}), '_presort_library_performer': lookup, '_resolve_import_vice_dir':lambda p:None}
        scope = load('main.py', '_queue_library_duplicate_scope', env)
        self.assertEqual(scope(self.new), self.library)
        self.assertEqual(lookup.call_count, 1)
        self.assertEqual(lookup.call_args.kwargs['kind'], 'studio')
        lookup.return_value = {'status': 'error'}
        self.assertIsNone(scope(self.new))

    def upgrade_env(self, failure=None):
        conn = sqlite3.connect(':memory:')
        conn.row_factory = sqlite3.Row
        conn.execute('CREATE TABLE processed_files(id INTEGER, destination TEXT, status TEXT, match_source TEXT, match_title TEXT, match_studio TEXT, match_date TEXT, performers TEXT, match_external_id TEXT)')
        conn.execute('INSERT INTO processed_files VALUES(1,?,"filed","FansDB","Title","Studio","2020-01-01","Performer","scene-id")', (str(self.old),))
        conn.commit()
        self.addCleanup(conn.close)
        target = self.library / 'scene (2).mp4'
        def move(src, dst, **kwargs):
            if failure == 'move':
                raise OSError('disk full')
            shutil.move(src, dst)
        env = {'Path': Path, 'db': SimpleNamespace(get_settings=lambda: {}, media_file_signature=lambda p:'stable',
                get_conn=lambda:conn, update_file=Mock(), library_file_get_by_destination=lambda p: None if failure=='index' else {'is_removed':0}),
            'require_complete_queue_video':Mock(), '_next_free_dest_slot':lambda p:target,
            'safe_move':move, '_health_register_filed_scene':Mock(), '_cleanup_superseded_library_copies':Mock()}
        return env, target

    def test_upgrade_preserves_exact_nfo_and_art_before_cleanup(self):
        self.old.with_suffix('.nfo').write_bytes(b'<episode><uniqueid>123</uniqueid></episode>')
        self.old.with_name('scene-thumb.jpg').write_bytes(b'picture')
        env, target = self.upgrade_env()
        fn = load('main.py', '_upgrade_library_duplicate', env)
        with patch('app.core.queue_changes.begin_effects'), patch('app.core.queue_changes.annotate_current'):
            result = fn(self.new, 'incoming.mp4', 'hash', self.old, 'stable')
        self.assertEqual(result['status'], 'filed')
        self.assertEqual(target.read_bytes(), b'better')
        self.assertEqual(target.with_suffix('.nfo').read_bytes(), self.old.with_suffix('.nfo').read_bytes())
        self.assertEqual(target.with_name(target.stem+'-thumb.jpg').read_bytes(), b'picture')
        self.assertTrue(self.old.exists()) # Cleanup is mocked; incumbent survives until this point.
        self.assertEqual(env['db'].update_file.call_args.kwargs['match_external_id'], 'scene-id')
        env['_cleanup_superseded_library_copies'].assert_called_once()

    def test_failed_move_or_index_never_removes_incumbent(self):
        for failure in ('move', 'index'):
            with self.subTest(failure=failure):
                self.new.write_bytes(b'better')
                env, target = self.upgrade_env(failure)
                fn = load('main.py', '_upgrade_library_duplicate', env)
                with patch('app.core.queue_changes.begin_effects'), patch('app.core.queue_changes.annotate_current'):
                    with self.assertRaises((OSError, ValueError)):
                        fn(self.new, 'incoming.mp4', 'hash', self.old, 'stable')
                self.assertEqual(self.old.read_bytes(), b'old')
                env['_cleanup_superseded_library_copies'].assert_not_called()
                if target.exists(): target.unlink()

if __name__ == '__main__':
    unittest.main()
