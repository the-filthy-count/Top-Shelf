import unittest
from unittest.mock import Mock
from app.integrations.tpdb_paging import get_list

class PagingTests(unittest.TestCase):
    def requester(self, total=120):
        def fetch(url, params, **kwargs):
            p=dict(params); self.assertLessEqual(p['per_page'],25)
            start=(p['page']-1)*p['per_page']
            return Mock(status_code=200,json=lambda:{'data':list(range(start,min(start+p['per_page'],total))), 'meta':{'total':total,'last_page':(total+24)//25}})
        return Mock(side_effect=fetch)
    def test_large_request_preserves_filters_and_count(self):
        get=self.requester()
        result=get_list('url',params=[('per_page',60),('tags[]','a'),('tags[]','b')],requester=get)
        self.assertEqual(result.json()['data'],list(range(60)))
        self.assertEqual(len(get.call_args_list),3)
        self.assertEqual(get.call_args.kwargs['params'][:2],[('tags[]','a'),('tags[]','b')])
    def test_virtual_pages_do_not_skip_or_repeat(self):
        get=self.requester()
        result=get_list('url',params={'limit':60,'page':2},requester=get)
        self.assertEqual(result.json()['data'],list(range(60,120)))
        self.assertEqual(result.json()['meta']['last_page'],2)
    def test_end_and_error_not_disguised_as_complete(self):
        get=self.requester(30)
        self.assertEqual(len(get_list('url',params={'per_page':60},requester=get).json()['data']),30)
        failed=Mock(status_code=429)
        get=Mock(side_effect=[self.requester()('url',{'page':1,'per_page':25}),failed])
        self.assertIs(get_list('url',params={'per_page':60},requester=get),failed)
