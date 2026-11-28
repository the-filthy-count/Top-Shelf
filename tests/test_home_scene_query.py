import sqlite3
import unittest
from pathlib import Path
from types import SimpleNamespace
from test_duplicate_filing_safety import load

class HomeSceneQueryTests(unittest.TestCase):
    def test_removed_records_are_excluded_without_null_poisoning(self):
        conn=sqlite3.connect(':memory:')
        self.addCleanup(conn.close)
        conn.row_factory=sqlite3.Row
        conn.executescript('''
          CREATE TABLE favourite_entities(id INTEGER, kind TEXT, path TEXT, folder_name TEXT);
          CREATE TABLE library_files(destination TEXT,is_removed INTEGER);
          CREATE TABLE processed_files(id INTEGER, destination TEXT, status TEXT, match_external_id TEXT,
            match_source TEXT,match_title TEXT,match_studio TEXT,performers TEXT,match_date TEXT,processed_at TEXT);
          INSERT INTO favourite_entities VALUES(1,'performer','/library/Star','Star');
          INSERT INTO processed_files VALUES(1,'/library/Star/keep.mp4','filed','','','Keep','','Star','','2026-11-28');
          INSERT INTO processed_files VALUES(2,'/library/Star/removed.mp4','filed','','','Removed','','Star','','2026-11-28');
          INSERT INTO library_files VALUES('/library/Star/removed.mp4',1);
          INSERT INTO library_files VALUES(NULL,1);
        ''')
        fn=load('main.py','_home_downloaded_scenes_by_kind',{'Path':Path,'db':SimpleNamespace(get_conn=lambda:conn,get_settings=lambda:{})})
        result=fn(80)
        self.assertEqual([r['history_id'] for r in result['all']],[1])
        self.assertEqual(result['star'][0]['library_entry']['name'],'Star')

    def test_sparse_categories_and_duplicate_history_fill_their_own_limits(self):
        conn=sqlite3.connect(':memory:'); self.addCleanup(conn.close); conn.row_factory=sqlite3.Row
        conn.executescript("""
          CREATE TABLE favourite_entities(id INTEGER, kind TEXT, path TEXT, folder_name TEXT);
          CREATE TABLE library_files(destination TEXT,is_removed INTEGER);
          CREATE TABLE processed_files(id INTEGER, destination TEXT, status TEXT, match_external_id TEXT,
            match_source TEXT,match_title TEXT,match_studio TEXT,performers TEXT,match_date TEXT,processed_at TEXT);
        """)
        for i in range(2100):
            conn.execute("INSERT INTO processed_files VALUES(?,?,'filed','','','Star','','Star','','2026-11-28')",(i+10,f'/library/Star/{i}.mp4'))
        for i in (1,2,3):
            conn.execute("INSERT INTO processed_files VALUES(?,?,'filed','','','Studio','','','','2025-01-01')",(i,'/library/Studio/one.mp4' if i>1 else '/library/Studio/two.mp4'))
        fn=load('main.py','_home_downloaded_scenes_by_kind',{'Path':Path,'db':SimpleNamespace(get_conn=lambda:conn,get_settings=lambda:{})})
        result=fn(2)
        self.assertEqual(len(result['all']),2)
        self.assertEqual(len(result['star']),2)
        self.assertEqual([r['history_id'] for r in result['studio']],[3,1])
        self.assertEqual(result['vice'],[])
