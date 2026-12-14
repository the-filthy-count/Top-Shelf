import asyncio
import json
import unittest
from unittest.mock import patch
import requests
from app.integrations import provider_status as status, fingerprint_cooldown as cooldown


class ProviderStatusTests(unittest.TestCase):
    def setUp(self):
        status._observed.clear()
        cooldown._until.clear()
        cooldown._blocked_until.clear()
        self.settings = {'api_key_javstash': 'secret'}

    def response(self, code=200, body=None):
        response = requests.Response()
        response.status_code = code
        response._content = json.dumps(body or {'data': {}}).encode()
        return response

    def test_only_configured_and_never_leaks_credentials(self):
        self.assertEqual(status.snapshot({}), [])
        row = status.snapshot(self.settings)[0]
        self.assertEqual(row['id'], 'javstash')
        self.assertEqual(row['state'], 'unknown')
        self.assertNotIn('secret', json.dumps(row))

    def test_error_and_recovery(self):
        url = 'https://javstash.org/graphql'
        status.request(url, lambda: self.response(401))
        self.assertEqual(status.snapshot(self.settings)[0]['state'], 'error')
        status.request(url, lambda: self.response(body={'errors': [{'message':'secret error'}]}))
        self.assertNotIn('secret error', json.dumps(status.snapshot(self.settings)))
        self.assertEqual(status.snapshot(self.settings)[0]['state'], 'error')
        status.request(url, lambda: self.response())
        self.assertEqual(status.snapshot(self.settings)[0]['state'], 'ok')

    def test_cooldown_precedes_health_and_expires_without_false_success(self):
        url = 'https://javstash.org/graphql'
        with patch.object(cooldown.time, 'monotonic', return_value=100):
            status.record(url, self.response(429))
            with self.assertRaises(cooldown.RateLimited):
                cooldown.rate_limited(url, 60)
            self.assertEqual(status.snapshot(self.settings)[0]['seconds'], 60)
            self.assertEqual(status.snapshot(self.settings)[0]['state'], 'cooldown')
        with patch.object(cooldown.time, 'monotonic', return_value=161):
            self.assertEqual(status.snapshot(self.settings)[0]['state'], 'error')

    def test_async_timeout_is_preserved_and_recorded(self):
        async def fail():
            raise TimeoutError('sensitive URL')
        with self.assertRaises(TimeoutError):
            asyncio.run(status.request_async('https://javstash.org/graphql', fail))
        self.assertEqual(status.snapshot(self.settings)[0]['state'], 'error')
        self.assertNotIn('sensitive', json.dumps(status.snapshot(self.settings)))

    def test_tpdb_hosts_share_state_and_stale_success_is_unknown(self):
        settings = {'api_key_tpdb': 'key'}
        with patch.object(status.time, 'monotonic', return_value=10):
            status.record('https://api.theporndb.net/scenes', self.response())
            self.assertEqual(status.snapshot(settings)[0]['state'], 'ok')
        with patch.object(status.time, 'monotonic', return_value=911):
            self.assertEqual(status.snapshot(settings)[0]['state'], 'unknown')
        status.record('https://theporndb.net/graphql', self.response(403))
        self.assertEqual(status.snapshot(settings)[0]['state'], 'error')
