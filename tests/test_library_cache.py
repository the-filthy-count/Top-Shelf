"""Library cache integration without starting the app or touching user data."""
import ast
import logging
import json
from pathlib import Path
import threading
import time
import unittest
from unittest.mock import Mock, MagicMock

SOURCE=Path(__file__).resolve().parents[1]/'main.py'

def load():
    tree=ast.parse(SOURCE.read_text())
    names={'_WarmCache','_LibrarySnapshots','_build_favourites_snapshot','api_favourites_list','_favourites_current_aliases'}
    nodes=[n for n in tree.body if isinstance(n,(ast.ClassDef,ast.FunctionDef)) and n.name in names]
    for n in nodes:n.decorator_list=[]
    rows=[{'id':1,'kind':'performer','folder_name':'A'},{'id':2,'kind':'studio','folder_name':'B'},{'id':3,'kind':'movie','folder_name':'C'},{'id':4,'kind':'jav','folder_name':'D'}]
    db=Mock();db.favourite_list.side_effect=lambda kind=None:[dict(r) for r in rows if kind is None or r['kind']==kind]
    db.get_settings.return_value={}
    db.get_conn = MagicMock()
    db.get_conn.return_value.__enter__.return_value.execute.return_value.fetchall.side_effect = lambda: [
        {'id': r['id'], 'aliases_json': '[]'} for r in rows]
    vices=Mock(return_value=[])
    ns=dict(JSONResponse=lambda data:data,json=json,threading=threading,time=time,_log=logging.getLogger(),Path=Path,db=db,
            _favourites_row_api=lambda r, **kwargs:r,_load_vices=vices,_movie_library_sort_key=lambda s:s)
    exec(compile(ast.Module(body=nodes,type_ignores=[]),str(SOURCE),'exec'),ns)
    ns['_favourites_warm']=ns['_LibrarySnapshots']()
    return ns,rows,db,vices

class LibraryCacheTests(unittest.TestCase):
    def test_slow_build_reports_worker_stack_and_cancels_diagnostic(self):
        from unittest.mock import patch
        ns, *_ = load()
        logger = Mock()
        ns['_log'] = logger
        def build():
            timer.call_args.args[1]()
            return {'files': []}
        with patch.object(threading, 'Timer') as timer:
            cache = ns['_WarmCache']('queue', build, 60)
            cache._rebuild_locked()
            timer.return_value.cancel.assert_called_once()
        self.assertEqual(cache.peek(), {'files': []})
        logger.warning.assert_called_once()
        self.assertIn('build', logger.warning.call_args.args[-1])

    def test_failed_build_cancels_diagnostic(self):
        from unittest.mock import patch
        ns, *_ = load()
        ns['_log'] = Mock()
        with patch.object(threading, 'Timer') as timer:
            cache = ns['_WarmCache']('queue', Mock(side_effect=ValueError('broken')), 60)
            cache._rebuild_locked()
            timer.return_value.cancel.assert_called_once()
        self.assertEqual(cache._cold_failures, 1)
        self.assertIsNone(cache.peek())

    def test_route_category_isolation_reuse_and_settings(self):
        ns,rows,db,vices=load();route=ns['api_favourites_list']
        result=route(kind='performer')
        self.assertEqual(result['performers'][0]['id'],1)
        self.assertEqual(result['studios'],[])
        db.favourite_list.assert_called_once_with('performer');vices.assert_not_called()
        route(kind='performer');self.assertEqual(db.favourite_list.call_count,1)
        invalid=route(kind='unknown');self.assertEqual(invalid['settings'],result['settings'])

    def test_add_edit_delete_visible_after_invalidation(self):
        ns,rows,db,vices=load();route=ns['api_favourites_list'];cache=ns['_favourites_warm']
        route(kind='performer');rows[0]['folder_name']='Changed';cache.invalidate()
        self.assertEqual(route(kind='performer')['performers'][0]['folder_name'],'Changed')
        rows.append({'id':5,'kind':'performer','folder_name':'Added'});cache.invalidate()
        self.assertEqual(len(route(kind='performer')['performers']),2)
        rows[:]=[r for r in rows if r['id']!=1];cache.invalidate()
        self.assertEqual([r['id'] for r in route(kind='performer')['performers']],[5])

    def test_vice_list_defers_artwork_to_image_endpoint(self):
        ns, _, _, vices = load()
        vices.return_value = [{'name': 'Example', 'tags': []}]
        ns['_vice_folder_name'] = lambda name: name
        ns['quote'] = lambda name: name
        ns['_ensure_vice_logo'] = Mock(side_effect=AssertionError('Artwork blocked list'))
        ns['_vice_logo_path'] = Mock(side_effect=AssertionError('Artwork stat blocked list'))
        result = ns['api_favourites_list'](kind='vice')
        self.assertEqual(result['vices'][0]['image_url'], '/api/vice-logo?name=Example')

    def test_targeted_invalidation_preserves_other_categories(self):
        ns, rows, db, _ = load()
        route = ns['api_favourites_list']
        route(kind='performer'); route(kind='studio')
        ns['_favourites_warm'].invalidate({'performer'})
        route(kind='studio')
        self.assertEqual(db.favourite_list.call_count, 2)
        route(kind='performer')
        self.assertEqual(db.favourite_list.call_count, 3)

    def test_full_and_multiple_categories_preserve_shape(self):
        ns,rows,db,vices=load();route=ns['api_favourites_list']
        full=route();self.assertEqual(set(full),{'performers','studios','movies','jav','vices','settings'})
        for key in ('performers','studios','movies','jav'):self.assertEqual(len(full[key]),1)
        partial=route(kinds='studio,performer')
        self.assertEqual(partial['movies'],[]);self.assertEqual(len(partial['studios']),1)

    def test_invalidation_during_build_discards_old_data(self):
        ns,*_=load();started=threading.Event();resume=threading.Event();calls=[]
        def build():
            calls.append(1)
            if len(calls)==1:
                started.set();resume.wait(2);return 'old'
            return 'new'
        cache=ns['_WarmCache']('test',build,3600);results=[]
        worker=threading.Thread(target=lambda:results.append(cache.get()))
        worker.start();self.assertTrue(started.wait(2));cache.invalidate();resume.set();worker.join(3)
        self.assertFalse(worker.is_alive());self.assertEqual(results,['new'])

    def test_active_cold_cache_does_not_repeat_scan_on_invalidation(self):
        ns,*_=load(); calls=[]
        def build():
            calls.append(1)
            cache.invalidate()
            return {'files': ['fixture']}
        cache=ns['_WarmCache']('queue-test',build,60)
        cache._started=True
        self.assertEqual(cache.get(), {'files': ['fixture']})
        self.assertEqual(len(calls),1)
        self.assertTrue(cache._dirty.is_set())

if __name__=='__main__':unittest.main()

class QueueCacheWorkerTests(unittest.TestCase):
    def test_background_worker_publishes_first_scan_despite_invalidation(self):
        ns,*_=load()
        stop=threading.Event();ns['_runtime_stop']=stop
        def build():
            cache.invalidate()
            stop.set()
            return {'files':['ready.mp4']}
        cache=ns['_WarmCache']('queue',build,60)
        cache._loop()
        self.assertEqual(cache.peek(),{'files':['ready.mp4']})
        self.assertTrue(cache._dirty.is_set())

class LibraryTileLookupTests(unittest.TestCase):
    def load_helpers(self):
        tree = ast.parse(SOURCE.read_text())
        names = {'_favourite_row_tile_gender', '_favourite_row_tile_country'}
        nodes = [n for n in tree.body if isinstance(n, ast.FunctionDef) and n.name in names]
        ns = {'_performers_iafd_read_meta': Mock(return_value={}),
              '_bio_gender_from_popup_cache': Mock(return_value=''),
              '_bio_country_from_popup_cache': Mock(return_value=''),
              '_gender_from_tvshow_nfo_path': Mock(return_value='Female'),
              '_country_from_tvshow_nfo_path': Mock(return_value='US')}
        exec(compile(ast.Module(body=nodes, type_ignores=[]), str(SOURCE), 'exec'), ns)
        return ns

    def test_grid_uses_recorded_bio_without_metadata_io(self):
        import re
        tree = ast.parse(SOURCE.read_text())
        names = {'_favourites_row_api', '_favourite_row_tile_gender', '_favourite_row_tile_country'}
        nodes = [n for n in tree.body if isinstance(n, ast.FunctionDef) and n.name in names]
        meta = Mock(side_effect=AssertionError('Unnecessary metadata read'))
        ns = dict(json=json, re=re, _performers_iafd_read_meta=meta)
        exec(compile(ast.Module(body=nodes, type_ignores=[]), str(SOURCE), 'exec'), ns)
        row = ns['_favourites_row_api']({'id': 1, 'kind': 'performer', 'country': 'US', 'gender': 'Female'}, allow_folder_lookup=False)
        self.assertEqual(row['country'], 'US')
        self.assertEqual(row['gender'], 'Female')
        meta.assert_not_called()

    def test_library_listing_never_reads_performer_folders(self):
        ns = self.load_helpers()
        for field in ('gender', 'country'):
            self.assertEqual(ns['_favourite_row_tile_' + field](
                {'id': 1, 'path': '/slow-nas/performer'}, {}, allow_folder_lookup=False), '')
            ns['_' + field + '_from_tvshow_nfo_path'].assert_not_called()
        self.assertEqual(ns['_favourite_row_tile_gender']({'id': 1, 'path': '/folder'}, {}), 'Female')

    def test_recorded_bio_avoids_cache_and_folder_fallbacks(self):
        ns = self.load_helpers()
        for field, value in (('gender', 'Female'), ('country', 'US')):
            self.assertEqual(ns['_favourite_row_tile_' + field]({'id': 1, field: value}), value)
            ns['_bio_' + field + '_from_popup_cache'].assert_not_called()
        ns['_performers_iafd_read_meta'].assert_not_called()
