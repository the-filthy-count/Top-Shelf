import asyncio
import json
import os
import tempfile
import unittest
from pathlib import Path
from unittest.mock import Mock, AsyncMock, patch
import database as db
from app.core import filing_modes as modes, queue_media
from app.core.video_matching.engine import MatchingEngine


class FilingModeTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory(); self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        db.close_thread_connection()
        self.enterContext(patch.object(db, 'DB_PATH', self.root/'state.db'))
        self.enterContext(patch.object(db, '_settings_cache', None))
        self.addCleanup(db.close_thread_connection)
        db.init_db()
        for folder in ('inbox', 'stars', 'studios', 'vices', 'vice-inbox'):
            (self.root/folder).mkdir()
        db.save_directories([{'type':'performer','path':str(self.root/'stars'),'label':'Stars','rank':1}])
        db.save_settings({'source_dir':str(self.root/'inbox'), 'series_dir':str(self.root/'studios'),
                          'vices_dir':str(self.root/'vices'), 'vice_download_watch_dir':str(self.root/'vice-inbox'),
                          'vices_json':json.dumps([{'id':'1','name':'Example Vice'}])})
        self.star = self.add('performer','Example','stars')
        db.save_settings({'api_key_stashdb':'test-key'})
        with db.get_conn() as conn:
            conn.execute("UPDATE favourite_entities SET match_stashdb_id='linked-id' WHERE id=?", (self.star,))
        self.parse = Mock(return_value={'title':'Clean title'})

    def add(self, kind, name, root):
        path = self.root/root/name;path.mkdir(parents=True,exist_ok=True)
        with db.get_conn() as conn:
            return conn.execute('INSERT INTO favourite_entities(kind,folder_name,path) VALUES(?,?,?)',
                                (kind,name,str(path))).lastrowid

    def video(self, folder='Example', root='inbox'):
        video=self.root/root/folder/'[Example] Original 1080p.mp4'
        video.parent.mkdir(parents=True,exist_ok=True);video.write_bytes(b'video')
        return video

    def test_presort_sources_use_linked_ids_and_distinguish_unscoped(self):
        from app.core.presort_sources import for_video
        self.assertEqual(for_video(db,self.video(),db.get_settings()), {'StashDB'})
        self.assertIsNone(for_video(db,self.video('Unlinked'),db.get_settings()))
        with db.get_conn() as conn:
            conn.execute("UPDATE favourite_entities SET match_stashdb_id=NULL WHERE id=?", (self.star,))
        self.assertEqual(for_video(db,self.video(),db.get_settings()), set())
        studio = self.add('studio','Example Studio','studios')
        with db.get_conn() as conn:
            conn.execute("UPDATE favourite_entities SET match_tpdb_id='studio-id' WHERE id=?", (studio,))
        self.assertEqual(for_video(db,self.video('Example Studio'),db.get_settings()), {'TPDB'})

    def test_no_linked_databases_skips_requests_and_uses_auto_fallback(self):
        video=self.video();filename='Example/'+video.name;db.upsert_file(filename)
        with db.get_conn() as conn:
            conn.execute("UPDATE favourite_entities SET match_stashdb_id=NULL WHERE id=?", (self.star,))
        queue_media.read(filename,video,duration_probe=lambda _:100,phash_probe=lambda _:'abcdef1234567890')
        filed=Mock(return_value={'status':'filed'})
        engine=MatchingEngine(db,{'file_scene_from_match':filed},complete=Mock())
        async def inline(fn,*a,**kw):return fn(*a,**kw)
        with patch.object(asyncio,'to_thread',inline),patch('app.core.video_matching.engine.fingerprints',new_callable=AsyncMock) as lookup:
            result=asyncio.run(engine.scene(video,filing_mode='auto',fallback_scene={'title':'Clean title'}))
        lookup.assert_not_awaited()
        self.assertEqual(result['status'],'filed')
        self.assertEqual(filed.call_args.args[2],'Manual')

    def test_presort_guard_only_for_auto_hash_performers(self):
        video = self.video()
        self.assertIsNone(modes.presort_performer_guard(db, video))
        modes.change_library(db, str(self.root/'stars'), 'auto', 'all')
        self.assertEqual(modes.presort_performer_guard(db, video)['id'], self.star)
        self.assertIsNone(modes.presort_performer_guard(db, video, 'matched'))
        self.assertEqual(modes.presort_performer_guard(db, video, 'hash')['id'], self.star)
        self.assertIsNone(modes.presort_performer_guard(db, self.video('Unknown'), 'auto'))

    def test_cast_identity_uses_ids_then_primary_names(self):
        target = {'folder_name': 'Example', 'match_stashdb_id': 'expected', 'match_stashdb_name': 'Provider Name', 'aliases_json': '["Known Alias"]'}
        def contains(person):
            return modes.scene_contains_performer({'performers':[{'performer':person}]}, 'StashDB', target)
        self.assertTrue(contains({'id':'expected', 'name':'Renamed'}))
        self.assertFalse(contains({'id':'different', 'name':'Example'}))
        self.assertTrue(contains({'name':'Provider Name'}))
        self.assertFalse(contains({'name':'Known Alias'}))
        self.assertFalse(contains({'name':'Example Two'}))
        self.assertFalse(modes.scene_contains_performer({'performers':[]}, 'StashDB', target))

    def test_default_override_and_inherit(self):
        self.assertEqual(modes.state(db,'entity',self.star)['mode'],'matched')
        modes.change_library(db,str(self.root/'stars'),'auto','all')
        self.assertEqual(modes.state(db,'entity',self.star)['mode'],'auto')
        db.save_settings({modes.key('entity',self.star):'hash'})
        self.assertEqual(modes.state(db,'entity',self.star)['mode'],'hash')
        db.save_settings({modes.key('entity',self.star):''})
        self.assertEqual(modes.state(db,'entity',self.star)['mode'],'auto')

    def test_new_only_preserves_effective_methods_and_all_clears_overrides(self):
        other=self.add('performer','Other','stars')
        db.save_settings({modes.key('entity',other):'hash'})
        modes.change_library(db,str(self.root/'stars'),'auto','new')
        self.assertEqual(modes.state(db,'entity',self.star)['mode'],'matched')
        self.assertEqual(modes.state(db,'entity',other)['mode'],'hash')
        new=self.add('performer','New','stars')
        self.assertEqual(modes.state(db,'entity',new)['mode'],'auto')
        modes.change_library(db,str(self.root/'stars'),'matched','all')
        for rid in (self.star,other,new):
            self.assertEqual(modes.state(db,'entity',rid)['mode'],'matched')
            self.assertIsNone(modes.state(db,'entity',rid)['override'])

    def test_nested_roots_and_other_libraries_untouched(self):
        db.save_directories([{'type':'performer','path':str(self.root/'stars'),'label':'Stars','rank':1},
                            {'type':'performer','path':str(self.root/'stars'/'nested'),'label':'Nested','rank':2}])
        nested=self.add('performer','Nested Star','stars/nested')
        modes.change_library(db,str(self.root/'stars'),'hash','all')
        self.assertEqual(modes.state(db,'entity',nested)['mode'],'matched')
        self.assertEqual(modes.state(db,'vice','1')['mode'],'matched')

    def test_scene_uses_recorded_date_and_hash_ignores_title(self):
        video=self.video(); filename='Example/'+video.name
        db.upsert_file(filename)
        with patch.object(db,'get_parsed_meta',return_value={'file_mtime':'2020-02-03'}):
            modes.change_library(db,str(self.root/'stars'),'auto','all')
            scene=modes.automatic_scene(db,video,filename,{'phash':'abcdef1234567890'},self.parse)
            self.assertEqual(scene['release_date'],'2020-02-03')
            self.assertEqual(scene['title'],'Clean title')
            self.assertEqual(scene['_local_filing_row_id'],self.star)
            modes.change_library(db,str(self.root/'stars'),'hash','all')
            self.parse.reset_mock()
            scene=modes.automatic_scene(db,video,filename,{'phash':'abcdef1234567890'},self.parse)
            self.assertEqual(scene['title'],'abcdef1234567890');self.parse.assert_not_called()

    def test_studio_priority_and_ambiguous_destination(self):
        video=self.video()
        studio=self.add('studio','Example','studios')
        # A shared performer/studio name cannot establish a new ID link safely.
        self.assertIsNone(modes.target_for_video(db,video,db.get_settings()))
        self.add('studio','Example','studios/alternate')
        self.assertIsNone(modes.target_for_video(db,video,db.get_settings()))
        self.assertIsNone(modes.target_for_video(db,self.root/'outside'/'Example'/'video.mp4',db.get_settings()))

    def test_vice_scope_and_new_only(self):
        (self.root/'vices'/'Example Vice').mkdir()
        video=self.video('Example Vice','vice-inbox')
        modes.change_library(db,str(self.root/'vices'),'hash','new')
        self.assertEqual(modes.state(db,'vice','1')['mode'],'matched')
        modes.change_library(db,str(self.root/'vices'),'hash','all')
        scene=modes.automatic_scene(db,video,'Vices/Example Vice/'+video.name,{'phash':'123456789abcdef0'},self.parse)
        self.assertEqual(scene['_force_vice'],'Example Vice')
        self.assertEqual(scene['_scope'],'vice')
        self.assertIsNone(modes.target_for_video(db,self.video('Unknown','vice-inbox'),db.get_settings()))

    def test_auto_title_uses_existing_filename_cleanup(self):
        from app.core.filename_parser import parse_filename
        video=self.video(); filename='Example/[Example] Example - A title [TS-123abc] 1080p.mp4'
        modes.change_library(db,str(self.root/'stars'),'auto','all')
        scene=modes.automatic_scene(db,video,filename,{'phash':'hash'},parse_filename)
        self.assertNotIn('example',scene['title'].lower())
        self.assertNotIn('TS-',scene['title'])
        self.assertNotIn('1080p',scene['title'])
        self.assertIn('title',scene['title'].lower())

    def test_missing_destination_does_not_fall_back_elsewhere(self):
        video=self.video();modes.change_library(db,str(self.root/'stars'),'auto','all')
        (self.root/'stars'/'Example').rmdir()
        with self.assertRaisesRegex(ValueError,'unavailable'):
            modes.automatic_scene(db,video,'Example/'+video.name,{'phash':'hash'},self.parse)

    def test_new_sort_bypasses_cooldown_but_preserves_manual_action(self):
        video=self.video();filename='Example/'+video.name
        db.upsert_file(filename);db.processing_job_enqueue(filename)
        asset=db.file_identity(filename)['id']
        with db.get_conn() as conn:
            conn.execute('UPDATE queue_changes SET available_at=9999999999 WHERE file_id=?',(asset,))
        modes.change_library(db,str(self.root/'stars'),'hash','all')
        self.assertTrue(modes.enqueue_local(db,filename,video))
        self.assertEqual(db.processing_work_ready()[0]['file_id'],asset)
        with db.get_conn() as conn:
            conn.execute("UPDATE queue_changes SET action='file_scene',state='pending' WHERE file_id=?",(asset,))
        modes.enqueue_local(db,filename,video)
        self.assertEqual(db.get_conn().execute('SELECT action FROM queue_changes WHERE file_id=?',(asset,)).fetchone()[0],'file_scene')

    def test_local_filing_uses_existing_naming_and_exact_destination(self):
        import ast
        from datetime import datetime
        from app.utils.text import apply_caps, render_pattern, _sanitize_fs_component
        tree=ast.parse(Path('main.py').read_text())
        plan=next(n for n in tree.body if isinstance(n,ast.FunctionDef) and n.name=='_scene_filing_plan')
        env={'Path':Path,'db':db,'datetime':datetime,'emit':lambda _:None,
             'apply_caps':apply_caps,'render_pattern':render_pattern,'_sanitize_fs_component':_sanitize_fs_component,
             '_presort_library_performer':lambda *a,**kw:None,
             '_scene_extract_plot_and_tags':lambda s:('',[]),'_library_index_queue_matching_enabled':lambda s:False,
             'find_studio_dir':lambda *a:None,'shorten_filename':lambda n,*a:n,
             'apply_extra_kind':lambda base,title,tags,kind:(base,title,tags),
             '_find_performer_dir_via_library_index':Mock(side_effect=AssertionError('Identity lookup')),
             'find_performer_dir':Mock(side_effect=AssertionError('Name lookup'))}
        exec(compile(ast.Module(body=[plan],type_ignores=[]),'filing-plan','exec'),env)
        scene={'title':'abcdef0123456789','release_date':'2020-02-03','studio':{'name':''},
               'performers':[{'performer':{'name':'Example'}}], '_local_filing_row_id':self.star}
        result=env['_scene_filing_plan'](scene,db.get_settings(),'Manual','.mp4')
        self.assertEqual(result['status'],'ok')
        self.assertEqual(result['dest_season'],self.root/'stars'/'Example'/'Season 2020')
        self.assertEqual(result['base_name'],'Example - S2020E0203 - Unknown - abcdef0123456789')
        self.assertEqual(result['perf_names'],['Example'])

    def test_manual_modes_choose_the_right_persistent_job(self):
        import ast
        video=self.video();filename='Example/'+video.name;db.upsert_file(filename)
        node=next(n for n in ast.parse(Path('main.py').read_text()).body
                  if isinstance(n,ast.FunctionDef) and n.name=='file_manual_bulk_folder')
        node.decorator_list=[]
        env={'Path':Path,'db':db,'JSONResponse':lambda body,**kw:dict(body,**kw),
             '_classify_folder_as_studio_or_performer':lambda n:'performer',
             '_resolve_queue_file_path':lambda f,s:video,'_manual_action_rehydrate':Mock()}
        exec(compile(ast.Module(body=[node],type_ignores=[]),'bulk-endpoint','exec'),env)
        with patch.object(db,'manual_jobs_create') as create:
            for mode,job in [('auto','bulk_folder'),('hash','bulk_folder'),('matched','desired_process')]:
                item={'filename':filename}
                if mode=='auto':item.update(title='Edited title',date='2020-01-02')
                result=env['file_manual_bulk_folder']({'folder':'Example','mode':mode,'items':[item]})
                self.assertEqual(result['queued'],1)
                queued=create.call_args.args[0][0]
                self.assertEqual(queued[0],job)
                self.assertEqual(queued[3]['filing_mode'],mode)
            result=env['file_manual_bulk_folder']({'folder':'Example','mode':'auto','items':[{'filename':filename}]})
            self.assertEqual(result['status_code'],400)

    def test_manual_batch_handoff_preserves_fallback(self):
        import ast
        from app.core import queue_changes
        video=self.video();filename='Example/'+video.name;db.upsert_file(filename)
        fid=db.file_identity(filename)['id']
        with db.get_conn() as conn:
            rev=queue_changes.request(conn,fid,'bulk_folder',{})
            queue_changes.claim(conn,fid,rev)
        node=next(n for n in ast.parse(Path('main.py').read_text()).body
                  if isinstance(n,ast.FunctionDef) and n.name=='_manual_run_bulk_folder')
        node.decorator_list=[]
        run=Mock()
        env={'Path':Path,'db':db,'run_pipeline':run}
        exec(compile(ast.Module(body=[node],type_ignores=[]),'bulk-worker','exec'),env)
        scene={'title':'Reviewed title','release_date':'2020-02-03'}
        env['_manual_run_bulk_folder']({'file_id':fid,'_change_revision':rev,'filing_mode':'hash','_prepared_bulk':{
            'filename':filename,'folder':'Example','kind':'performer','scene':scene,
            'vices_json':db.get_settings().get('vices_json')}})
        run.assert_called_once_with([filename],options={'filing_mode':'hash','fallback_scene':scene})
        self.assertEqual(db.get_conn().execute('SELECT state FROM queue_changes WHERE file_id=?',(fid,)).fetchone()[0],'completed')

    def test_explicit_matched_does_not_use_folder_auto_mode(self):
        video=self.video();filename='Example/'+video.name;db.upsert_file(filename)
        queue_media.read(filename,video,duration_probe=lambda _:100,phash_probe=lambda _:'hash')
        auto=Mock(side_effect=AssertionError('Automatic filing must not run'))
        engine=MatchingEngine(db,{'automatic_scene':auto,'queue_suggestions':Mock()},complete=Mock())
        async def inline(fn,*a,**kw):return fn(*a,**kw)
        with patch.object(asyncio,'to_thread',inline),patch('app.core.video_matching.engine.fingerprints',new_callable=AsyncMock,return_value=([],'')) as query:
            result=asyncio.run(engine.scene(video,filing_mode='matched'))
            self.assertEqual(result['status'],'unmatched');query.assert_awaited_once();auto.assert_not_called()

    def test_engine_checks_providers_before_fallback_and_reuses_analysis(self):
        video=self.video();filename='Example/'+video.name
        db.upsert_file(filename)
        queue_media.read(filename,video,duration_probe=lambda _:100,phash_probe=lambda _:'abcdef1234567890')
        modes.change_library(db,str(self.root/'stars'),'hash','all')
        filed=Mock(return_value={'status':'filed'})
        engine=MatchingEngine(db,{'automatic_scene':lambda v,f,m:modes.automatic_scene(db,v,f,m,self.parse),
                                 'file_scene_from_match':filed,'queue_resolve_phash':lambda *a:None},
                              complete=Mock(),duration=Mock(side_effect=AssertionError('reanalysis')),
                              phash=Mock(side_effect=AssertionError('rehash')))
        async def inline(fn,*args,**kwargs):return fn(*args,**kwargs)
        with patch.object(asyncio,'to_thread',inline), patch('app.core.video_matching.engine.fingerprints',new_callable=AsyncMock,return_value=([],'')) as lookup:
            self.assertEqual(asyncio.run(engine.scene(video))['status'],'filed')
            lookup.assert_awaited_once()
        self.assertEqual(set(lookup.call_args.args[1]), {'stashdb'})
        self.assertEqual(filed.call_args.args[1]['title'],'abcdef1234567890')
        self.assertEqual(filed.call_args.args[2],'Manual')

    def test_match_wins_and_errors_never_trigger_fallback(self):
        video=self.video();filename='Example/'+video.name;db.upsert_file(filename)
        queue_media.read(filename,video,duration_probe=lambda _:100,phash_probe=lambda _:'abcdef1234567890')
        async def inline(fn,*a,**kw):return fn(*a,**kw)
        for outcome in ('match','error','review','manual_hash','manual_auto'):
            with self.subTest(outcome=outcome):
                with db.get_conn() as conn:
                    conn.execute('UPDATE processed_files SET pipeline_match_json=NULL WHERE filename=?',(filename,))
                filed=Mock(return_value={'status':'filed'})
                automatic=Mock(side_effect=AssertionError('Unexpected automatic fallback'))
                engine=MatchingEngine(db,{'automatic_scene':automatic,'file_scene_from_match':filed},complete=Mock())
                lookup=AsyncMock(return_value=([{'id':'verified','title':'Database title','performers':[{'name':'Example'}]}],'StashDB') if outcome=='match' else ([],''))
                if outcome=='error':lookup.side_effect=RuntimeError('Search incomplete')
                if outcome=='review':lookup.return_value=([{'id':'one','performers':[{'name':'Example'}]},{'id':'two','performers':[{'name':'Example'}]}],'StashDB')
                fallback={'title':'Reviewed title','release_date':'2020-02-03','performers':[]}
                mode='auto' if outcome=='manual_auto' else 'hash'
                with patch.object(asyncio,'to_thread',inline),patch('app.core.video_matching.engine.fingerprints',lookup):
                    if outcome=='error':
                        with self.assertRaisesRegex(RuntimeError,'incomplete'):
                            asyncio.run(engine.scene(video,filing_mode=mode,fallback_scene=fallback))
                        filed.assert_not_called()
                    elif outcome=='review':
                        with patch('app.core.fingerprint_selection.save_review'):
                            result=asyncio.run(engine.scene(video,filing_mode=mode,fallback_scene=fallback))
                        self.assertTrue(result['review_required']);filed.assert_not_called()
                    else:
                        asyncio.run(engine.scene(video,filing_mode=mode,fallback_scene=fallback))
                        scene=filed.call_args.args[1]
                        if outcome=='match':
                            self.assertEqual(scene['title'],'Database title')
                            self.assertEqual(filed.call_args.args[2],'StashDB')
                        else:
                            self.assertEqual(scene['title'],'Reviewed title' if mode=='auto' else 'abcdef1234567890')
                            self.assertEqual(filed.call_args.args[2],'Manual')
                lookup.assert_awaited_once();automatic.assert_not_called()



if __name__ == '__main__':unittest.main()
