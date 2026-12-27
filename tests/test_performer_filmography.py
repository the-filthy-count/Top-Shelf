import unittest
from unittest.mock import Mock, patch
from app.integrations import performer_filmography as f

class FilmographyTests(unittest.TestCase):
    def row(self, source, sid='1', title='Scene', date='2024-01-01', studio='Studio'):
        return dict(source=source,id=sid,title=title,date=date,year=date[:4],studio=studio,url='https://example.com/'+sid)

    def test_cross_source_dedupe_retains_links_and_distinct_scenes(self):
        rows = [self.row('TPDB'),self.row('StashDB'),self.row('TPDB','2'),self.row('FansDB',date='2024-02-01')]
        result=f.dedupe(rows)
        self.assertEqual(len(result),3)
        self.assertTrue(any(len(row['sources'])==2 for row in result))
        self.assertEqual(len(f.dedupe([self.row('TPDB',date=''),self.row('FansDB',date='')])),2)

    def test_tpdb_follows_all_pages(self):
        session=Mock()
        session.get.side_effect=[Mock(status_code=200, json=Mock(return_value={'data':[{'id':str(i),'title':'Scene','date':'2024-01-01'}], 'meta':{'last_page':3}})) for i in range(3)]
        self.assertEqual(len(f.fetch_source('tpdb','p','key',session)),3)
        self.assertEqual(session.get.call_count,3)

    def test_stashbox_follows_pages_and_rejects_repeated_page(self):
        session=Mock()
        rows=[{'id':str(i),'title':'Scene'} for i in range(50)]
        session.post.side_effect=[Mock(status_code=200, json=Mock(return_value={'data':{'queryScenes':{'scenes':rows}}})),Mock(status_code=200, json=Mock(return_value={'data':{'queryScenes':{'scenes':[]}}}))]
        self.assertEqual(len(f.fetch_source('fansdb','p','key',session)),50)
        session.post.side_effect=None
        session.post.return_value=Mock(status_code=200, json=Mock(return_value={'data':{'queryScenes':{'scenes':rows}}}))
        with self.assertRaises(ValueError): f.fetch_source('fansdb','p','key',session)

    def test_failed_refresh_keeps_saved_source_results(self):
        ids={source:['p'] if source=='tpdb' else [] for source in f.SOURCES}
        key=f.cache_key(ids)
        with patch.object(f,'migrate'), patch.object(f.db,'get_settings',return_value={'api_key_tpdb':'key'}), patch.object(f.records,'save') as save, patch.object(f.records,'failed') as failed, patch.object(f,'fetch_source',side_effect=RuntimeError('offline')):
            f.refresh(ids)
        save.assert_not_called()
        failed.assert_called_once_with('tpdb','p')

    def test_preview_stops_after_first_page(self):
        session=Mock()
        rows=[{'id':str(i),'title':'Scene'} for i in range(50)]
        session.post.return_value=Mock(status_code=200, json=Mock(return_value={'data':{'queryScenes':{'scenes':rows}}}))
        self.assertEqual(len(f.fetch_source('javstash','p','key',session,limit=50)),50)
        self.assertEqual(session.post.call_count,1)

    def test_preview_keeps_source_identity_and_uses_saved_results(self):
        saved={'films':[], 'updated_at':f.time.time(), 'preview':True}
        with patch.object(f.db,'app_json_cache_get',return_value=saved) as read, patch.object(f,'fetch_source') as fetch:
            self.assertEqual(f.preview('fansdb','performer-id'),saved)
            read.assert_called_once_with('filmography-preview:v1:fansdb:performer-id')
            fetch.assert_not_called()
        with self.assertRaises(ValueError): f.preview('unknown','id')

    def test_scene_credit_belongs_to_searched_performer(self):
        session = Mock()
        scene = {'id': 'scene', 'performers': [
            {'as': 'Co-star', 'performer': {'id': 'other'}},
            {'as': 'Bingobobbo', 'performer': {'id': 'tailor'}},
        ]}
        session.post.return_value = Mock(status_code=200, json=Mock(return_value={
            'data': {'queryScenes': {'scenes': [scene]}},
        }))
        films = f.dedupe(f.fetch_source('stashdb', 'tailor', 'key', session))
        self.assertEqual(films[0]['credited_names'], ['Bingobobbo'])

    def test_group_ids_are_source_scoped(self):
        ids=f.identity({'match_tpdb_id':'one','group_ids_json':'{"tpdb":["two", {"id":"one"}], "fansdb":["three"]}'})
        self.assertEqual(ids['tpdb'],['one','two'])
        self.assertEqual(ids['fansdb'],['three'])

class TPDBPageLimitTests(unittest.TestCase):
    def test_tpdb_uses_valid_page_size_and_continues(self):
        session = Mock()
        session.get.side_effect = [Mock(status_code=200, json=lambda: {'data': [{'id': 'a'}], 'meta': {'last_page': 2}}),
                                   Mock(status_code=200, json=lambda: {'data': [{'id': 'b'}], 'meta': {'last_page': 2}})]
        rows = f.fetch_source('tpdb', 'performer', 'key', session=session)
        self.assertEqual([r['id'] for r in rows], ['a', 'b'])
        self.assertEqual([c.kwargs['params'] for c in session.get.call_args_list],
                         [{'page': 1, 'per_page': 25}, {'page': 2, 'per_page': 25}])
