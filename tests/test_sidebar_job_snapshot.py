import ast
import sqlite3
import unittest
from pathlib import Path
from types import SimpleNamespace
from contextlib import contextmanager


class SidebarSnapshotTests(unittest.TestCase):
    def test_completed_command_cannot_leave_a_ghost_waiting_job(self):
        conn = sqlite3.connect(':memory:')
        conn.row_factory = sqlite3.Row
        conn.executescript('''
            CREATE TABLE processing_jobs(file_id,state,phase,error,available_at,updated_at);
            CREATE TABLE file_assets(id,current_path);
            CREATE TABLE queue_changes(file_id,state,running_revision);
        ''')
        for number, state in enumerate(['completed','failed','blocked','cancelled','pending','running']):
            conn.execute('INSERT INTO file_assets VALUES (?,?)', (str(number),'video.mp4'))
            conn.execute('INSERT INTO processing_jobs VALUES (?,?,?,?,?,?)', (str(number),'pending','Provider locked','old cooldown',0,0))
            conn.execute('INSERT INTO queue_changes VALUES (?,?,NULL)', (str(number),state))
        @contextmanager
        def get_conn():
            yield conn
        tree = ast.parse(Path('main.py').read_text())
        node = next(n for n in tree.body if isinstance(n,ast.FunctionDef) and n.name=='_filing_jobs_snapshot')
        scope = {'db':SimpleNamespace(get_conn=get_conn)}
        exec(compile(ast.Module(body=[node],type_ignores=[]), 'main.py','exec'),scope)
        self.assertEqual([r['file_id'] for r in scope['_filing_jobs_snapshot']()], ['4','5'])
        # An older revision still executing must remain visible even if a newer draft exists.
        conn.execute("UPDATE queue_changes SET state='draft',running_revision=1 WHERE file_id='5'")
        self.assertEqual([r['file_id'] for r in scope['_filing_jobs_snapshot']()], ['4','5'])
