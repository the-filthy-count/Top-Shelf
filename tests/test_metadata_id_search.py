import ast
import re
import unittest
from pathlib import Path
from unittest.mock import Mock


class MetadataIdSearchTests(unittest.TestCase):
    def setUp(self):
        self.performer = Mock(return_value={'name':'Example','posters':[{'url':'image.jpg'}]})
        self.studio = Mock(return_value={'name':'Studio','images':[{'url':'logo.jpg'}]})
        self.ns = {'re':re,'fetch_performer_detail':self.performer,'fetch_studio_detail':self.studio,
                   '_performer_image_url':lambda image:image.get('url') if isinstance(image,dict) else image,
                   '_tpdb_site_image_url':lambda data:'tpdb-logo.jpg',
                   'normalize_performer_gender_to_bucket':lambda value:value,
                   '_normalise_performer_aliases':lambda aliases,name:aliases or []}
        node = next(n for n in ast.parse(Path('main.py').read_text()).body if isinstance(n,ast.FunctionDef) and n.name=='_search_metadata_id')
        exec(compile(ast.Module(body=[node],type_ignores=[]),'main.py','exec'),self.ns)
        self.search = self.ns['_search_metadata_id']

    def test_name_keeps_existing_search(self):
        self.assertIsNone(self.search('Example Name','performer'))
        self.performer.assert_not_called()

    def test_uuid_uses_direct_lookup_and_preserves_id(self):
        uid='12345678-abcd-1234-abcd-123456789012'
        result=self.search(uid,'performer','FansDB')
        self.performer.assert_called_once_with('FansDB',uid)
        self.assertEqual(result[0]['id'],uid)
        self.assertEqual(result[0]['image'],'image.jpg')

    def test_numeric_studio_id_is_tpdb_only(self):
        result=self.search('123','studio')
        self.studio.assert_called_once_with('TPDB','123')
        self.assertEqual(result[0]['image'],'tpdb-logo.jpg')
        self.assertEqual(self.search('123','studio','StashDB'),[])

    def test_missing_id_returns_no_hit(self):
        self.performer.return_value=None
        self.assertEqual(self.search('123','performer'),[])
