import sqlite3
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch
import library_reconcile as lr

class ReconcileTests(unittest.TestCase):
    def test_saved_media_reused_only_when_signature_matches(self):
        import json
        from unittest.mock import Mock
        with tempfile.TemporaryDirectory() as tmp:
            video = Path(tmp) / 'video.mp4'
            video.write_bytes(b'video')
            sig = lr.signature(video)
            media = dict(media_signature=json.dumps([1, 2, *sig, 3]),
                         media_codec='h264', media_width=1920, media_height=1080)
            probe = Mock(return_value=('fields',))
            lr.saved_media_probe(media, sig, video, probe)
            self.assertEqual(probe.call_args.args[0]['media_width'], 1920)
            self.assertIn('media_mtime', probe.call_args.args[0])
            video.write_bytes(b'changed video')
            lr.saved_media_probe(media, sig, video, probe)
            self.assertEqual(probe.call_args.args[0], {})

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        self.old = self.root / 'video.mp4'
        self.new = self.root / 'video.mkv'
        self.old.write_bytes(b'original')
        self.conn = sqlite3.connect(':memory:')
        self.conn.row_factory = sqlite3.Row
        self.addCleanup(self.conn.close)
        self.conn.executescript('''CREATE TABLE library_files (
          id INTEGER PRIMARY KEY, destination TEXT UNIQUE, library_root TEXT,
          current_filename TEXT, filename_stem TEXT, phash_1 TEXT, phash_2 TEXT,
          phash_2_size INTEGER, phash_2_mtime_ns INTEGER, phash_3 TEXT, phash_3_scanned_at TEXT,
          media_error TEXT, media_mtime REAL, file_created_iso TEXT, media_codec TEXT, media_width INTEGER,
          media_height INTEGER, is_removed INTEGER, removed_at TEXT, updated_at TEXT);
          CREATE TABLE processed_files (destination TEXT, destination_base TEXT, destination_ext TEXT);
          CREATE TABLE processed_movies (destination TEXT);''')
        self.conn.execute('INSERT INTO library_files(id,destination,library_root,phash_1) VALUES(1,?,?,?)', (str(self.old),str(self.root),'original-hash'))
        self.conn.execute('INSERT INTO processed_files(destination) VALUES(?)',(str(self.old),))
        self.conn.commit()
        self.db=SimpleNamespace(get_conn=lambda:self.conn,_iso_now=lambda:'now',library_file_get_by_destination=lambda p:dict(self.conn.execute('SELECT * FROM library_files WHERE destination=?',(p,)).fetchone()))
        self.probe=lambda row,p:(p.stat().st_mtime,'today','h264',1920,1080)
        lr._observed.clear();lr._pending.clear();lr._errors.clear()
    def row(self):return dict(self.conn.execute('SELECT * FROM library_files WHERE id=1').fetchone())
    def test_decode_failure_backs_off_until_file_changes(self):
        from unittest.mock import Mock
        compute = Mock(side_effect=RuntimeError('invalid video data'))
        with self.assertRaises(RuntimeError):
            lr.refresh(self.db, self.row(), self.old, compute, self.probe)
        with self.assertRaises(ValueError):
            lr.refresh(self.db, self.row(), self.old, compute, self.probe)
        self.assertEqual(compute.call_count, 1)
        self.old.write_bytes(b'new replacement data')
        with self.assertRaises(RuntimeError):
            lr.refresh(self.db, self.row(), self.old, compute, self.probe)
        self.assertEqual(compute.call_count, 2)

    def test_failure_warning_persists_and_clears_after_success(self):
        def broken(path):
            raise RuntimeError('Invalid NAL unit')
        with self.assertRaises(RuntimeError):
            lr.refresh(self.db, self.row(), self.old, broken, self.probe)
        self.assertEqual(self.row()['media_error'], 'Invalid NAL unit')
        self.assertTrue(lr.refresh(self.db, self.row(), self.old, lambda p: 'fixed', self.probe, force=True))
        self.assertIsNone(self.row()['media_error'])

    def test_filing_reuses_verified_hash(self):
        def unexpected(path):
            self.fail('Unchanged filed file was hashed twice')
        self.assertTrue(lr.refresh(self.db, self.row(), self.old, unexpected, self.probe,
                                   known_hash='filed-hash', known_signature=lr.signature(self.old)))
        self.assertFalse(lr.needs_hash(self.row(), self.old))
        self.assertEqual(self.row()['phash_2'], 'filed-hash')
        self.assertEqual(self.row()['media_width'], 1920)

    def test_changed_destination_does_not_reuse_source_hash(self):
        before = lr.signature(self.old)
        self.old.write_bytes(b'replaced by a different video')
        self.assertTrue(lr.refresh(self.db, self.row(), self.old, lambda p: 'new-hash', self.probe,
                                   known_hash='stale-hash', known_signature=before))
        self.assertEqual(self.row()['phash_2'], 'new-hash')

    def test_failed_hash_is_not_marked_complete(self):
        with self.assertRaises(lr.RecordedMediaFailure):
            lr.refresh(self.db, self.row(), self.old, lambda p: None, self.probe)
        self.assertTrue(lr.needs_hash(self.row(), self.old))

    def test_changed_file_gets_new_hash_but_keeps_original(self):
        self.assertTrue(lr.refresh(self.db,self.row(),self.old,lambda p:'second',self.probe))
        self.assertFalse(lr.needs_hash(self.row(),self.old))
        self.old.write_bytes(b'new longer contents')
        self.assertTrue(lr.needs_hash(self.row(),self.old))
        self.assertTrue(lr.refresh(self.db,self.row(),self.old,lambda p:'third',self.probe))
        self.assertEqual(self.row()['phash_1'],'original-hash')
        self.assertEqual(self.row()['phash_2'],'third')
    def test_extension_change_keeps_identity_and_pipeline_link(self):
        self.old.rename(self.new)
        self.assertEqual(lr.replacement(self.row(),[self.row()],{'.mp4','.mkv'}),self.new)
        self.assertTrue(lr.refresh(self.db,self.row(),self.new,lambda p:'new',self.probe))
        self.assertEqual(self.row()['id'],1)
        self.assertEqual(self.conn.execute('SELECT destination_ext FROM processed_files').fetchone()[0],'mkv')
    def test_changing_during_hash_is_not_saved(self):
        def compute(p):p.write_bytes(b'changed during read');return 'bad'
        self.assertFalse(lr.refresh(self.db,self.row(),self.old,compute,self.probe))
        self.assertIsNone(self.row()['phash_2'])
    def test_ambiguous_replacement_is_not_guessed(self):
        self.old.unlink();self.new.write_bytes(b'1');self.new.with_suffix('.avi').write_bytes(b'2')
        self.assertIsNone(lr.replacement(self.row(),[self.row()],{'.mkv','.avi'}))
    def test_stability_window_and_skip_unchanged(self):
        calls=[]
        def compute(p):calls.append(p);return 'hash'
        for now in (100,130,161,200):
            with patch.object(lr,'monotonic',return_value=now):
                lr.reconcile(self.db,compute,self.probe,{'.mp4'},lambda _:None)
        self.assertEqual(len(calls),1)
    def test_completion_path_validation(self):
        self.new.write_bytes(b'encoded')
        self.assertEqual(lr.queue_completion(self.db,str(self.old),str(self.new),{'.mkv'}),1)
        with self.assertRaises(ValueError):lr.queue_completion(self.db,'',str(self.new),{'.mkv'})
        with self.assertRaises(ValueError):lr.queue_completion(self.db,str(self.old),'/etc/passwd',{'.mkv'})

if __name__=='__main__':unittest.main()
