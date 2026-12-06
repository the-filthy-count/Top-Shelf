import io
import unittest
from unittest.mock import patch, Mock
from PIL import Image
from app.integrations import tpdb_artwork as art

URL = 'https://cdn.theporndb.net/performer/example/poster/image.webp'

class ArtworkTests(unittest.TestCase):
    def setUp(self):
        art._cache.clear()

    def test_only_cdn_artwork_no_redirects_or_credentials(self):
        for url in ('http://cdn.theporndb.net/performer/x', 'https://localhost/performer/x',
                    'https://cdn.theporndb.net@localhost/performer/x',
                    'https://cdn.theporndb.net:443/performer/x',
                    URL+'?redirect=http://localhost', 'https://cdn.theporndb.net/api/key'):
            with self.assertRaises(ValueError): art.validate_url(url)

    def test_content_type_comes_from_image_not_webp_extension_and_is_cached(self):
        output=io.BytesIO();Image.new('RGB',(2,2)).save(output,format='JPEG')
        response=Mock(status_code=200)
        response.__enter__=Mock(return_value=response);response.__exit__=Mock(return_value=False)
        response.iter_content.return_value=[output.getvalue()]
        with patch.object(art.requests,'get',return_value=response) as request:
            data,mime=art.fetch(URL)
            self.assertEqual(mime,'image/jpeg')
            self.assertEqual(art.fetch(URL),(data,mime))
            self.assertEqual(request.call_count,1)
            self.assertFalse(request.call_args.kwargs['allow_redirects'])

    def test_failures_are_not_cached(self):
        response=Mock(status_code=403)
        response.__enter__=Mock(return_value=response);response.__exit__=Mock(return_value=False)
        with patch.object(art.requests,'get',return_value=response) as request:
            for _ in range(2):
                with self.assertRaises(ValueError): art.fetch(URL)
            self.assertEqual(request.call_count,2)
