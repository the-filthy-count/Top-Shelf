"""Saved vice reads cannot wait for a remote database."""
import ast
from pathlib import Path
import unittest
from unittest.mock import Mock
import re


class ViceTagNormalizationTests(unittest.TestCase):
    def test_normalization_preserves_provider_ids_without_resolving_names(self):
        tree = ast.parse((Path(__file__).resolve().parents[1] / 'main.py').read_text())
        names = {'_normalize_vice_tag_row', '_is_stashdb_tag_uuid'}
        remote = Mock(side_effect=AssertionError('Remote lookup during local normalization'))
        ns = dict(re=re, _stash_uuid_for_saved_vice_tag=remote)
        constant = next(n for n in tree.body if isinstance(n, ast.Assign) and any(isinstance(t, ast.Name) and t.id == '_STASH_TAG_UUID_RE' for t in n.targets))
        exec(compile(ast.Module(body=[constant], type_ignores=[]), 'main.py', 'exec'), ns)
        exec(compile(ast.Module(body=[n for n in tree.body if isinstance(n, ast.FunctionDef) and n.name in names], type_ignores=[]), 'main.py', 'exec'), ns)
        normalize = ns['_normalize_vice_tag_row']
        uuid = '12345678-1234-4234-8234-123456789012'
        for tag, primary in [({'name': 'Tag', 'id': '42'}, '42'),
                             ({'name': 'Tag', 'id': uuid}, uuid),
                             ({'name': 'Tag', 'tpdb_id': '42', 'stash_id': uuid}, uuid),
                             ({'name': 'Tag', 'fansdb_id': uuid}, uuid),
                             ({'name': 'Tag'}, '')]:
            with self.subTest(tag=tag):
                result = normalize(tag)
                self.assertEqual(result['id'], primary)
                self.assertEqual(result['name'], 'Tag')
        remote.assert_not_called()
