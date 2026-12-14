import sqlite3
import unittest
from app.core.queue_completion import filed_names

class CompletionTests(unittest.TestCase):
    def test_only_confirmed_filed_entries_are_removed(self):
        conn=sqlite3.connect(':memory:')
        for table in ('processed_files','processed_movies'):
            conn.execute(f'create table {table}(filename text,status text)')
        conn.executemany('insert into processed_files values (?,?)',
            [('done','filed'),('waiting','pending'),('failed','error'),('review','unmatched')])
        conn.execute("insert into processed_movies values ('movie','filed')")
        self.assertEqual(filed_names(conn,['done','waiting','failed','review','missing','done']),['done'])
        self.assertEqual(filed_names(conn,['movie']),[])
        self.assertEqual(filed_names(conn,['movie'],movies=True),['movie'])
        self.assertEqual(filed_names(conn,[]),[])
        self.assertEqual(filed_names(conn,[str(i) for i in range(1000)]+['done']),['done'])
if __name__=='__main__':unittest.main()
