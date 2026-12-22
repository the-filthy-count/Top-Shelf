import unittest
from unittest.mock import patch

from app.integrations import javstash_performers as jav, provider_status as status
from scene_search_runtime import SourceSearchError

URL = 'https://javstash.org/graphql'


@patch.object(jav.database_http, 'post')
class PerformerLookupTests(unittest.TestCase):
    def setUp(self):
        status._observed.clear()
        self.addCleanup(status._observed.clear)

    def test_alias_and_reversed_name_in_one_request(self, post):
        hit = {'name': 'Example Name', 'id': '1'}
        post.return_value.json.return_value = {'data': {
            f'hits{i}': {'performers': [hit] if i in (1, 2) else []} for i in range(4)
        }}
        self.assertEqual(jav.lookup(URL, 'key', 'Name Example'), [hit])
        post.assert_called_once()
        payload = post.call_args.kwargs['json']
        self.assertNotIn('searchPerformer', payload['query'])
        self.assertEqual(payload['variables']['hits1']['alias'], 'Name Example')
        self.assertEqual(payload['variables']['hits2']['name'], 'Example Name')
        self.assertEqual(payload['variables']['hits3']['alias'], 'Example Name')

    def test_birthdate_lookup_checks_beyond_first_ten_candidates(self, post):
        uid = '344b3f35-2760-4398-9d7d-914574883bfb'
        target = {'id': uid, 'name': '瀬戸愛莉', 'aliases': ['Airi Seto', 'Seto Airi']}
        unrelated = [{'id': str(i), 'name': 'Other', 'aliases': []} for i in range(60)]
        def respond(url, **kwargs):
            from unittest.mock import Mock
            rows = unrelated + [target]
            data = {field: {'performers': rows[:args['per_page']] if 'birthdate' in args else []}
                    for field, args in kwargs['json']['variables'].items()}
            return Mock(json=lambda: {'data': data})
        post.side_effect = respond
        self.assertEqual(jav.lookup(URL, 'key', 'Airi Seto', birthdate='1994-11-30'), [target])

    def test_failure_survives_unrelated_success_until_valid_empty_result(self, post):
        settings = {'api_key_javstash': 'key'}
        response = post.return_value
        response.status_code = 200
        response.json.return_value = {'errors': [{'message': 'private'}]}
        with self.assertRaises(SourceSearchError):
            jav.lookup(URL, 'key', 'Name')
        response.json.return_value = {'data': {'hits0': {'performers': []}}}
        status.record(URL, response)
        self.assertEqual(status.snapshot(settings)[0]['state'], 'error')
        self.assertEqual(jav.lookup(URL, 'key', 'Name', strict=True), [])
        self.assertEqual(status.snapshot(settings)[0]['state'], 'ok')
        self.assertEqual(len(post.call_args.kwargs['json']['variables']), 1)

    def test_manual_library_alias_lookup(self, post):
        import ast
        import json
        import unicodedata
        from pathlib import Path
        from unittest.mock import Mock
        tree = ast.parse(Path('main.py').read_text())
        funcs = {'metadata_search', 'search_performers', '_performer_search_name_key',
                 '_performer_search_match_score', '_normalise_performer_aliases',
                 '_apply_gender_allowlist', 'normalize_performer_gender_to_bucket'}
        nodes = [f for f in tree.body if isinstance(f, ast.FunctionDef) and f.name in funcs]
        for f in nodes:
            f.decorator_list = []
        db = Mock()
        db.get_settings.return_value = {'api_key_javstash': 'test'}
        db.favourite_list.return_value = [{'folder_name': 'Rina Hatsume',
                                           'aliases_json': '["Rina Hatsusaki"]'}]
        ns = dict(db=db, ALLOWED_GENDER_BUCKETS={'female'}, json=json, unicodedata=unicodedata, JAVSTASH_ENDPOINT=URL,
                  normalise=str.lower, _search_metadata_id=lambda *a: None)
        exec(compile(ast.Module(body=nodes, type_ignores=[]), 'main.py', 'exec'), ns)
        uid = '60e2013e-01ef-41ad-957c-36b9a99ef45b'
        remote_name = "Rina Hatsusaki"

        def respond(url, **kwargs):
            data = {}
            for field, args in kwargs['json']['variables'].items():
                hit = {'id': uid, 'name': remote_name, 'gender': 'FEMALE'}
                data[field] = {'performers': [hit] if args.get('name') == hit['name'] else []}
            return Mock(json=lambda: {'data': data})
        post.side_effect = respond
        result = ns['metadata_search']('Rina Hatsume', strict='0')
        self.assertEqual(result['warnings'], [])
        self.assertEqual([x['id'] for x in result['results']], [uid])
        post.assert_called_once()
        self.assertEqual(ns['metadata_search']('Rina Hatsume', strict='1')['results'], [])

        remote_name = 'Rina Hatsume'
        post.reset_mock()
        result = ns['metadata_search']('Rina Hatsusaki', strict='0')
        self.assertEqual([x['id'] for x in result['results']], [uid])
        post.assert_called_once()
        # The supplied UID has a Japanese primary name. The Latin spelling
        # appears in the opposite order in its aliases.
        db.favourite_list.return_value[0]['id'] = 42
        db.performer_search_birthdate.return_value = '1990-01-02'
        target = {'id': uid, 'name': '初咲里奈', 'aliases': ['Aoi Kana', 'Hatsume Rina']}
        unrelated = {'id': 'other', 'name': 'Another Person', 'aliases': ['Rina']}
        for match_field in ('alias', 'birthdate'):
            def japanese_response(url, **kwargs):
                data = {}
                for field, args in kwargs['json']['variables'].items():
                    rows = []
                    if match_field == 'alias' and args.get('alias') == 'Hatsume Rina':
                        rows = [target]
                    if match_field == 'birthdate' and args.get('birthdate') == {
                        'value': '1990-01-02', 'modifier': 'EQUALS'
                    }:
                        rows = [unrelated, target]
                    data[field] = {'performers': rows}
                return Mock(json=lambda: {'data': data})
            post.side_effect = japanese_response
            for name in ('Rina Hatsusaki', 'Rina Hatsume'):
                post.reset_mock()
                result = ns['metadata_search'](name, strict='0')
                self.assertEqual([x['id'] for x in result['results']], [uid])
                post.assert_called_once()

        post.side_effect = respond
        db.favourite_list.return_value.append({'folder_name': 'Rina Hatsume',
                                                'aliases_json': '["Someone Else"]'})
        remote_name = 'Rina Hatsusaki'
        self.assertEqual(ns['metadata_search']('Rina Hatsume', strict='0')['results'], [])
