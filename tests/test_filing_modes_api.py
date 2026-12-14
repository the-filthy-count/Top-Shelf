import unittest
from unittest.mock import patch, Mock
import ast
from pathlib import Path
from types import SimpleNamespace
import database as db
from app.core import filing_modes as modes


class HTTPException(Exception):
    def __init__(self, status_code, detail):
        self.status_code = status_code
        super().__init__(detail)


# Exercise the endpoint bodies without importing the full web server.
namespace = {'db': db, 'modes': modes, 'HTTPException': HTTPException}
for node in ast.parse(Path('app/api/filing_modes.py').read_text()).body:
    if isinstance(node, ast.FunctionDef):
        node.decorator_list = []
        exec(compile(ast.Module(body=[node], type_ignores=[]), 'filing-modes-api', 'exec'), namespace)
api = SimpleNamespace(**namespace)


class FilingModeApiTests(unittest.TestCase):
    def test_library_change_requires_explicit_choice(self):
        with patch.object(api.modes,'state',return_value={}), self.assertRaises(HTTPException) as error:
            api.save_mode({'scope':'library','target':'/library/Stars','mode':'auto'})
        self.assertEqual(error.exception.status_code,400)

    def test_library_choice_and_entity_reset(self):
        with patch.object(api.modes,'state',return_value={'mode':'hash'}), patch.object(api.modes,'change_library') as change:
            self.assertEqual(api.save_mode({'scope':'library','target':'/library/Stars','mode':'hash','apply':'new'})['mode'],'hash')
            change.assert_called_once_with(api.db,'/library/Stars','hash','new')
        with patch.object(api.modes,'state',return_value={}), patch.object(api.db,'save_settings') as save:
            api.save_mode({'scope':'entity','target':42,'mode':None})
            save.assert_called_once_with({'filing_mode:entity:42':''})

    def test_invalid_modes_do_not_write(self):
        with patch.object(api.db,'save_settings') as save:
            for mode in ('unknown',[],{},123):
                with self.assertRaises(HTTPException):
                    api.save_mode({'scope':'entity','target':42,'mode':mode})
            save.assert_not_called()
