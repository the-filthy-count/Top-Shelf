"""Exercise preview/submission functions without starting FastAPI or NAS jobs."""
import ast
import time
import unittest
from pathlib import Path
from threading import Lock
from types import SimpleNamespace
from unittest.mock import Mock
from urllib.parse import urlsplit

class HTTPError(Exception):
    def __init__(self, status, detail):
        self.status_code = status
        super().__init__(detail)

class PreviewTests(unittest.TestCase):
    def setUp(self):
        self.credentials = ('http://nas', 'token')
        self.request = Mock(return_value={'preview_id':'preview', 'files':[
            {'id':'yes','available':True}, {'id':'no','available':False}]})
        self.ns = dict(Download=object, HTTPException=HTTPError, urlsplit=urlsplit,
            connection=lambda:self.credentials, request=self.request, _previews={},
            _preview_lock=Lock(), time=time, invalidate=Mock())
        tree=ast.parse(Path('magpie_integration.py').read_text())
        nodes=[n for n in tree.body if isinstance(n, ast.FunctionDef) and n.name in ('preview','enqueue')]
        for node in nodes: node.decorator_list=[]
        exec(compile(ast.Module(body=nodes,type_ignores=[]),'magpie_integration.py','exec'),self.ns)
        self.body=SimpleNamespace(url='https://example.com/album',password=SimpleNamespace(get_secret_value=lambda:'secret'),
            destination_id='photos',category='',custom_fields={},preview_id=None,selected_files=None)

    def preview(self):
        self.ns['preview'](self.body)
        self.body.preview_id='preview';self.body.selected_files=['yes']

    def test_same_credentials_password_and_subset_forwarded_then_consumed(self):
        self.preview()
        self.ns['enqueue'](self.body)
        calls=self.request.call_args_list
        self.assertEqual(calls[0].kwargs['read_timeout'],100)
        self.assertEqual(calls[0].kwargs['credentials'],calls[1].kwargs['credentials'])
        self.assertEqual(calls[0].kwargs['body']['password'],'secret')
        self.assertEqual(calls[1].kwargs['body']['password'],'secret')
        self.assertEqual(calls[1].kwargs['body']['selected_files'],['yes'])
        self.assertEqual(self.ns['_previews'],{})

    def test_empty_unavailable_and_expired_rejected(self):
        for selection in ([], ['no']):
            self.preview();self.body.selected_files=selection
            with self.assertRaises(HTTPError):self.ns['enqueue'](self.body)
        self.preview();self.ns['_previews']['preview']['expires']=0
        with self.assertRaisesRegex(HTTPError,'expired'):self.ns['enqueue'](self.body)

    def test_changed_token_or_password_rejected(self):
        self.preview();self.credentials=('http://nas','changed')
        with self.assertRaisesRegex(HTTPError,'changed'):self.ns['enqueue'](self.body)
        self.preview();self.body.password=None
        with self.assertRaisesRegex(HTTPError,'changed'):self.ns['enqueue'](self.body)

    def test_single_file_needs_no_preview_id(self):
        self.request.return_value={'single_file':True,'preview_id':None,'files':[]}
        self.assertEqual(self.ns['preview'](self.body),{'single_file':True})
        self.assertEqual(self.ns['_previews'],{})

    def test_direct_album_unchanged(self):
        self.ns['enqueue'](self.body)
        self.assertNotIn('preview_id',self.request.call_args.kwargs['body'])
        self.assertNotIn('selected_files',self.request.call_args.kwargs['body'])

    def test_failed_submission_does_not_consume_preview(self):
        self.preview();self.request.side_effect=HTTPError(502,'offline')
        with self.assertRaises(HTTPError):self.ns['enqueue'](self.body)
        self.assertIn('preview',self.ns['_previews'])
