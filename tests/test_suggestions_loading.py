import ast
import asyncio
from pathlib import Path
from types import SimpleNamespace, ModuleType
from unittest.mock import Mock, patch
import unittest


class SuggestionsLoadingTests(unittest.TestCase):
    def test_list_uses_shared_lookups_and_keeps_identity(self):
        modules = {}
        records = ModuleType('app.core.queue_records')
        records._library_links = Mock(return_value={})
        records.saved_ids = lambda record: {}
        records.read = Mock(side_effect=lambda filename, **kwargs: {
            'file_id': filename, 'fields': {'studio': 'Studio', 'performers': []}})
        modules[records.__name__] = records
        parser = ModuleType('app.core.filename_parser')
        parser.cache_signature = lambda settings: 'version'
        modules[parser.__name__] = parser
        guard = ModuleType('app.core.suggestion_guard')
        guard.bind_saved_identities = lambda scene, *args: scene
        modules[guard.__name__] = guard
        db = SimpleNamespace(get_settings=Mock(return_value={}), studio_logo_list_all=Mock(return_value=[]))
        env = {'db': db, '_ensure_lib_idx': Mock(return_value={}),
               '_suggestion_identity_matches': lambda *args: True,
               '_suggestion_candidate_passes_filters': lambda candidate: True}
        tree = ast.parse(Path('main.py').read_text())
        node = next(n for n in tree.body if isinstance(n, ast.FunctionDef) and n.name == '_filter_suggestion_file_list')
        exec(compile(ast.Module(body=[node], type_ignores=[]), 'suggestions', 'exec'), env)
        with patch.dict('sys.modules', modules):
            rows = env['_filter_suggestion_file_list']([
                {'filename': f'{i}.mp4', 'candidates': [{'payload': {}}]} for i in range(20)])
        self.assertEqual(len(rows), 20)
        self.assertEqual(rows[0]['file_id'], '0.mp4')
        self.assertEqual(records._library_links.call_count, 2)
        db.get_settings.assert_called_once()
        db.studio_logo_list_all.assert_called_once()
        contexts = [call.kwargs['link_indexes'] for call in records.read.call_args_list]
        self.assertTrue(all(context is contexts[0] for context in contexts))
