"""Exercise real queue rendering and durable invalidation on an isolated DB."""
import ast
import hashlib
import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import Mock, patch

import database as db
from app.core.queue_snapshot import IncrementalQueue, pending, acknowledge, affected_entries, row_maps


class IncrementalQueueTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        source = Path(__file__).resolve().parents[1] / 'main.py'
        names = {'_build_queue_snapshot', '_annotate_queue_files_duplicate_flags'}
        nodes = [n for n in ast.parse(source.read_text()).body if isinstance(n, ast.FunctionDef) and n.name in names]
        cls.code = compile(ast.Module(body=nodes, type_ignores=[]), str(source), 'exec')

    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        db.close_thread_connection()
        old = db.DB_PATH
        db.DB_PATH = self.root / 'test.sqlite'
        self.addCleanup(setattr, db, 'DB_PATH', old)
        self.addCleanup(db.close_thread_connection)
        db.init_db()
        settings = {'source_dir': str(self.root)}
        settings_patch = patch.object(db, 'get_settings', return_value=settings)
        settings_patch.start()
        self.addCleanup(settings_patch.stop)
        self.settings = settings
        self.walk = Mock(side_effect=lambda root, settings: [(p.relative_to(root).as_posix(), p) for p in sorted(root.rglob('*.mp4'))])
        self.errors = []
        ns = dict(Path=Path, db=db, hashlib=hashlib, json=json, VIDEO_EXTENSIONS={'.mp4', '.mkv'},
                  _scene_source_video_relpaths=self.walk, _library_walk_prune_basenames=lambda s: set(),
                  _release_name_with_folders=lambda n:n, emit=self.errors.append)
        exec(self.code, ns)
        self.builder = Mock(side_effect=ns['_build_queue_snapshot'])
        self.now = 0
        self.queue = IncrementalQueue(db, self.builder, ns['_annotate_queue_files_duplicate_flags'], clock=lambda:self.now)

    def add(self, name, phash=None):
        p = self.root / name
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_bytes(b'test video')
        db.upsert_file(name)
        if phash:
            db.update_file(name, status='unmatched', phash=phash)
        return p

    def settle(self):
        self.queue.refresh()
        self.queue.refresh()  # New parsed/technical observations are durable events.
        self.queue.refresh()
        self.builder.reset_mock()
        self.walk.reset_mock()
        self.assertEqual(self.errors, [])

    def test_one_status_change_only_renders_one_file_and_idle_does_no_work(self):
        for name in ('a.mp4', 'b.mp4', 'c.mp4'):
            self.add(name)
        self.settle()
        old = self.queue.snapshot
        db.update_file('b.mp4', status='error', error='Unreadable')
        result = self.queue.refresh()
        self.builder.assert_called_once_with({'b.mp4'})
        self.walk.assert_not_called()
        self.assertEqual(result['status_counts']['error'], 1)
        self.assertEqual(result['files'][1]['error'], 'Unreadable')
        self.assertEqual(old['files'][0], result['files'][0])
        self.assertNotEqual(old['files'][1]['error'], 'Unreadable')
        self.builder.reset_mock()
        for _ in range(20):
            self.queue.refresh()
        self.builder.assert_not_called()

    def test_delete_and_filing_remove_rows_and_update_duplicate_peers(self):
        a = self.add('a.mp4', '0123456789abcdef')
        self.add('b.mp4', '0123456789abcdef')
        self.settle()
        old = self.queue.snapshot
        self.assertTrue(old['files'][0]['in_duplicate_group'])
        a.unlink()
        self.queue.invalidate(['a.mp4'])
        result = self.queue.refresh()
        self.assertEqual([r['filename'] for r in result['files']], ['b.mp4'])
        self.assertFalse(result['files'][0]['in_duplicate_group'])
        self.assertTrue(old['files'][0]['in_duplicate_group'])
        db.update_file('b.mp4', status='filed', destination='/library/b.mp4')
        result = self.queue.refresh()
        self.assertEqual(result['files'], [])
        self.assertEqual(result['status_counts']['filed'], 1)
        self.walk.assert_not_called()

    def test_rename_tracks_both_names(self):
        old = self.add('a.mp4')
        self.settle()
        old.rename(self.root / 'b.mp4')
        db.rename_file('a.mp4', 'b.mp4')
        result = self.queue.refresh()
        self.assertEqual([r['filename'] for r in result['files']], ['b.mp4'])
        self.builder.assert_called_once_with({'a.mp4', 'b.mp4'})
        self.walk.assert_not_called()

    def test_failure_keeps_dirty_work_and_last_good_snapshot(self):
        self.add('a.mp4')
        self.settle()
        old = self.queue.snapshot
        db.update_file('a.mp4', status='error', error='Test')
        real_builder = self.builder.side_effect
        self.builder.side_effect = RuntimeError('temporary failure')
        with self.assertRaises(RuntimeError):
            self.queue.refresh()
        self.assertIs(self.queue.snapshot, old)
        with db.get_conn() as conn:
            self.assertIn('a.mp4', pending(conn)[1])
        self.builder.side_effect = real_builder
        self.assertEqual(self.queue.refresh()['status_counts']['error'], 1)

    def test_mutation_during_refresh_is_not_acknowledged(self):
        self.add('a.mp4')
        self.add('b.mp4')
        self.settle()
        db.update_file('a.mp4', status='error', error='A')
        real_builder = self.builder.side_effect
        def concurrent(names):
            result = real_builder(names)
            db.update_file('b.mp4', status='error', error='B')
            return result
        self.builder.side_effect = concurrent
        self.queue.refresh()
        with db.get_conn() as conn:
            self.assertIn('b.mp4', pending(conn)[1])
        self.builder.side_effect = real_builder
        self.assertEqual(self.queue.refresh()['status_counts']['error'], 2)

    def test_periodic_and_explicit_full_reconciliation(self):
        self.add('a.mp4')
        self.settle()
        self.now = 301
        self.queue.refresh()
        self.builder.assert_called_once_with(None)
        self.builder.reset_mock()
        self.queue.invalidate(full=True)
        self.queue.refresh()
        self.builder.assert_called_once_with(None)

    def test_render_cache_updates_do_not_trigger_refresh_but_manual_edits_do(self):
        self.add('a.mp4')
        self.settle()
        with db.get_conn() as conn:
            conn.execute("UPDATE processed_files SET guess_studio='Cached',perf_resolver_json='{}',processed_at='tomorrow'")
            self.assertEqual(pending(conn)[1], set())
            conn.execute("UPDATE queue_search_details SET overrides_json='{}',revision=revision+1")
            self.assertEqual(pending(conn)[1], {'a.mp4'})

    def test_suggestions_and_transaction_rollback(self):
        self.add('a.mp4')
        self.settle()
        with db.get_conn() as conn:
            conn.execute("INSERT INTO queue_suggestions(filename,source_db,source_id) VALUES('a.mp4','TPDB','1')")
            self.assertEqual(pending(conn)[1], {'a.mp4'})
            conn.rollback()
        with db.get_conn() as conn:
            self.assertEqual(pending(conn)[1], set())

    def test_vice_jav_and_legacy_paths_preserve_folder_scope(self):
        self.settings.update(vice_download_watch_dir=str(self.root/'vice'), jav_download_watch_dir=str(self.root/'jav'))
        for name in ('vice/Folder/a.mp4', 'jav/Folder/b.mkv', 'Folder/c.mp4', 'c.mp4'):
            p=self.root/name;p.parent.mkdir(parents=True,exist_ok=True);p.write_bytes(b'test')
        result = dict(affected_entries({'Vices/Folder/a.mp4', 'JAV/Folder/b.mkv', 'Folder/c', '../escape.mp4'}, self.settings, {'.mp4','.mkv'}))
        self.assertEqual(set(result), {'Vices/Folder/a.mp4','JAV/Folder/b.mkv','Folder/c.mp4'})
        db.upsert_movie('jav://Folder/b.mkv')
        db.upsert_file('Folder/c')
        scenes, movies, ids = row_maps(db, {'JAV/Folder/b.mkv','Folder/c.mp4'})
        self.assertIn('Folder/c', scenes)
        self.assertIn('jav://Folder/b.mkv', movies)
        self.assertIn(('processed_movies','jav://Folder/b.mkv'), ids)
        with db.get_conn() as conn:
            self.assertIn('JAV/Folder/b.mkv', pending(conn)[1])

    def test_new_file_event_adds_row_without_walking_other_files(self):
        self.add('a.mp4')
        self.settle()
        (self.root / 'new.mp4').write_bytes(b'new video')
        self.queue.invalidate(['new.mp4'])
        result = self.queue.refresh()
        self.assertEqual([r['filename'] for r in result['files']], ['a.mp4', 'new.mp4'])
        self.builder.assert_called_once_with({'new.mp4'})
        self.walk.assert_not_called()

    def test_background_library_generation_change_reconciles(self):
        self.add('a.mp4')
        self.queue.generation = lambda: 'first'
        self.settle()
        self.queue.generation = lambda: 'second'
        self.queue.refresh()
        self.builder.assert_called_once_with(None)

    def test_large_queue_only_sends_changed_row_to_renderer(self):
        rows = [{'filename':f'{i}.mp4', 'prev_status':'unmatched', 'phash':''} for i in range(10000)]
        def build(names):
            return {'files': rows if names is None else [dict(rows[123], prev_status='error')], 'source_dir':'/queue'}
        render = Mock(side_effect=build)
        queue = IncrementalQueue(db, render, lambda files: None, clock=lambda:0)
        queue.refresh()
        render.reset_mock()
        queue.invalidate(['123.mp4'])
        result = queue.refresh()
        render.assert_called_once_with({'123.mp4'})
        self.assertEqual(len(result['files']), 10000)
        self.assertEqual(result['status_counts']['error'], 1)

    def test_unrelated_settings_do_not_invalidate_projection_generation(self):
        from app.core.queue_snapshot import generation
        before = generation(db)
        self.settings['last_background_scan'] = 'tomorrow'
        self.assertEqual(generation(db), before)
        self.settings['filename_strip_words'] = 'new rule'
        self.assertNotEqual(generation(db), before)

    def test_legacy_brackets_are_literal_and_source_root_precedence_is_stable(self):
        self.add('Folder/[Name] title.mp4')
        extra = self.root/'extra'
        extra.mkdir()
        self.settings['jav_download_watch_dir'] = str(extra)
        (extra/'a.mp4').write_bytes(b'external')
        source = self.add('JAV/a.mp4')
        entries = dict(affected_entries({'Folder/[Name] title', 'JAV/a.mp4'}, self.settings, {'.mp4'}))
        self.assertIn('Folder/[Name] title.mp4', entries)
        self.assertEqual(entries['JAV/a.mp4'], source)
