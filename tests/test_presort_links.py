import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch
import database as db
from app.core import presort_links as links


class PresortLinksTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        db.close_thread_connection()
        self.enterContext(patch.object(db, 'DB_PATH', self.root/'state.db'))
        self.addCleanup(db.close_thread_connection)
        db.init_db()

    def add(self, name, kind='performer'):
        with db.get_conn() as conn:
            return conn.execute('INSERT INTO favourite_entities(kind,folder_name,path) VALUES(?,?,?)',
                                (kind,name,str(self.root/'library'/kind/name))).lastrowid

    def test_backfill_and_rename_keep_identity(self):
        rid = self.add('Original')
        inbox = self.root/'inbox'
        folder = inbox/'Original'; folder.mkdir(parents=True)
        self.assertEqual(links.backfill(db,inbox),1)
        with db.get_conn() as conn:
            conn.execute('UPDATE favourite_entities SET folder_name=?,path=? WHERE id=?', ('Corrected', '/library/Corrected',rid))
        self.add('Original')
        row = links.resolve(db,folder)
        self.assertEqual(row['id'],rid)
        self.assertEqual(row['path'],'/library/Corrected')
        self.assertIsNone(links.resolve(db,folder,'studio'))

    def test_ambiguous_and_unknown_folders_are_not_linked(self):
        self.add('Same'); self.add('Same','studio')
        self.assertTrue(links.resolve(db,self.root/'Same')['ambiguous'])
        self.assertIsNone(links.resolve(db,self.root/'Unknown'))
        with db.get_conn() as conn:
            self.assertEqual(conn.execute('SELECT count(*) FROM presort_folder_links').fetchone()[0],0)

    def test_removed_target_does_not_rebind(self):
        rid = self.add('Original')
        folder = self.root/'Original'
        links.resolve(db,folder)
        with db.get_conn() as conn:
            conn.execute('DELETE FROM favourite_entities WHERE id=?',(rid,))
        self.add('Original')
        self.assertTrue(links.resolve(db,folder)['unavailable'])


if __name__ == '__main__': unittest.main()
