import unittest
from unittest.mock import Mock, AsyncMock, patch
import httpx
from app.integrations import fingerprint_cooldown as cooldown

class BlockTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        cooldown._until.clear(); cooldown._blocked_until.clear()
    def tearDown(self):
        cooldown._until.clear(); cooldown._blocked_until.clear()
    async def test_sync_block_prevents_async_requests_until_expiry(self):
        endpoint='https://javstash.org/graphql'
        response=httpx.Response(403,text='<html>Cloudflare: Sorry, you have been blocked</html>')
        send=Mock(return_value=response)
        with patch.object(cooldown.time,'monotonic',return_value=100):
            with self.assertRaises(cooldown.ProviderBlocked) as error:
                cooldown.send(endpoint,send)
            self.assertEqual(error.exception.retry_after,1800)
            request=AsyncMock()
            with self.assertRaises(cooldown.ProviderBlocked):
                await cooldown.send_async(endpoint,request)
            request.assert_not_awaited()
            with self.assertRaises(cooldown.ProviderBlocked):cooldown.send(endpoint,send)
            self.assertEqual(send.call_count,1)
            with self.assertRaises(cooldown.ProviderBlocked):cooldown.send_once(endpoint,send)
            self.assertEqual(send.call_count,1)
            other=Mock(return_value=httpx.Response(200,json={'data':{}}))
            cooldown.send('https://fansdb.cc/graphql',other)
            other.assert_called_once()
        with patch.object(cooldown.time,'monotonic',return_value=1901):
            retry=Mock(return_value=httpx.Response(200,json={'data':{}}))
            cooldown.send(endpoint,retry)
            retry.assert_called_once()
    async def test_async_challenge_honours_retry_header(self):
        response=httpx.Response(503,headers={'cf-mitigated':'challenge','Retry-After':'120'})
        with self.assertRaises(cooldown.ProviderBlocked) as error:
            await cooldown.send_async('https://javstash.org/graphql',AsyncMock(return_value=response))
        self.assertLessEqual(error.exception.retry_after,120)
        self.assertGreater(error.exception.retry_after,119)
    def test_ordinary_auth_error_is_not_a_cloudflare_block(self):
        response=httpx.Response(403,json={'errors':[{'message':'invalid API key'}]})
        self.assertIs(cooldown.send('https://javstash.org/graphql',lambda:response),response)
        self.assertFalse(cooldown._blocked_until)
