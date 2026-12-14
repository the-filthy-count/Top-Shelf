import asyncio
import json
import unittest
from unittest.mock import patch, Mock
import requests
from app.integrations import database_http as http
from app.integrations import fingerprint_cooldown as cooldown

URL='https://javstash.org/graphql'
class PolicyTests(unittest.TestCase):
    def setUp(self):
        http._next.clear()
        cooldown._until.clear();cooldown._blocked_until.clear()

    def test_search_conversion_retains_fields_and_result_contract(self):
        for kind, field, term in [('Performer','performers','name'),('Scene','scenes','title')]:
            body={'query':f'query($t:String!,$limit:Int){{search{kind}(term:$t,limit:$limit){{id images{{url}}}}}}','variables':{'t':'Example','limit':100}}
            options,legacy=http.prepare(URL,{'headers':{'ApiKey':'secret','user-agent':'generic'},'json':body})
            self.assertIn('query'+kind+'s',options['json']['query'])
            self.assertNotIn('search'+kind,options['json']['query'])
            self.assertEqual(options['json']['variables']['input'],{term:'Example','page':1,'per_page':50})
            self.assertEqual(options['headers']['User-Agent'],http.USER_AGENT)
            self.assertEqual(body['variables']['limit'],100)
            response=requests.Response();response.status_code=200
            response._content=json.dumps({'data':{'query'+kind+'s':{field:[{'id':'1'}]}}}).encode()
            self.assertEqual(http._restore(response,legacy).json()['data']['search'+kind],[{'id':'1'}])

    def test_all_requests_share_rate_gate(self):
        with patch.object(http.time,'monotonic',return_value=10):
            self.assertEqual(http._delay(URL),0)
            self.assertAlmostEqual(http._delay(URL),1.05)
            self.assertEqual(http._delay('https://stashdb.org/graphql'),0)
            self.assertEqual(http._delay('https://api.theporndb.net/scenes'),0)
            self.assertAlmostEqual(http._delay('https://theporndb.net/graphql'),.55)
        with patch.object(http.time,'monotonic',return_value=11.05):
            self.assertEqual(http._delay(URL),0)

    def test_sync_and_async_identification(self):
        response=requests.Response();response.status_code=200;response._content=b'{"data":{}}'
        with patch.object(http.requests,'post',return_value=response) as call:
            http.post(URL,json={'query':'{__typename}'})
            self.assertEqual(call.call_args.kwargs['headers']['User-Agent'],http.USER_AGENT)
        http._next.clear()
        class Client:
            async def post(self,url,**options):
                self.options=options;return response
        client=Client();asyncio.run(http.post_async(client,URL,json={'query':'{__typename}'}))
        self.assertEqual(client.options['headers']['User-Agent'],http.USER_AGENT)

    def test_block_prevents_next_call(self):
        response=requests.Response();response.status_code=403
        response._content=b'<html>Cloudflare Attention Required</html>'
        with patch.object(http.requests,'post',return_value=response) as call:
            for _ in range(2):
                with self.assertRaises(cooldown.ProviderBlocked):http.post(URL,json={'query':'{__typename}'})
            self.assertEqual(call.call_count,1)

    def test_other_service_unchanged(self):
        options={'headers':{'User-Agent':'custom'},'json':{'query':'searchScene'}}
        self.assertEqual(http.prepare('https://example.com/api',options),(options,None))

if __name__=='__main__':unittest.main()
