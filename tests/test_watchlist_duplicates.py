import ast
import json
import sqlite3
import unicodedata
import unittest
from pathlib import Path

class DuplicateTests(unittest.TestCase):
    def test_alias_collisions_and_self_edit(self):
        tree=ast.parse(Path('app/core/performer_watchlist.py').read_text())
        nodes=[n for n in tree.body if isinstance(n,ast.FunctionDef) and n.name in ('name_key','duplicate_entry')]
        ns=dict(json=json,unicodedata=unicodedata)
        exec(compile(ast.Module(body=nodes,type_ignores=[]),'watchlist','exec'),ns)
        c=sqlite3.connect(':memory:');self.addCleanup(c.close)
        c.execute('CREATE TABLE performer_watchlist(id,name,aliases,confirmed,linked_profiles)')
        c.execute('INSERT INTO performer_watchlist VALUES(1,?,?,?,?)',('Primary Name',json.dumps(['Other Alias']),json.dumps({'name':'DB Name','aliases':['DB Alias']}),json.dumps({'FansDB':{'name':'Linked Name','aliases':[{'name':'Linked Alias'}]}})))
        duplicate=ns['duplicate_entry']
        for name,aliases in [('other ALIAS',[]),('New',['Primary Name']),('New',['other-alias']),('DB Alias',[]),('Linked Alias',[])]:
            self.assertEqual(duplicate(c,name,aliases)['id'],1)
        self.assertIsNone(duplicate(c,'Other Alias',[],exclude_id=1))
        self.assertIsNone(duplicate(c,'Distinct Person',[]))
        self.assertIsNone(duplicate(c,'Other Alias Two',[]))
