import unittest
import database as db
from app.core import queue_changes as changes
import test_suggestion_rule_versions as fixtures


class ProcessingStatusTests(unittest.TestCase):
    setUp = fixtures.SuggestionRuleVersionTests.setUp

    def test_rate_limit_clears_processing_label_without_losing_analysis(self):
        db.upsert_file('test.mp4')
        fid = db.file_identity('test.mp4')['id']
        with db.get_conn() as conn:
            rev = changes.request(conn, fid, 'process', {'operation': 'match_and_file'})
            changes.claim(conn, fid, rev)
        db.update_file('test.mp4', status='processing', phash='abc')
        with changes.owner(fid, rev):
            db.processing_job_finish(fid, 'rate_limited', 'Retry later', retry_after=60)
        with db.get_conn() as conn:
            row = conn.execute("SELECT status,phash FROM processed_files WHERE filename='test.mp4'").fetchone()
            self.assertEqual(tuple(row), ('pending', 'abc'))
            self.assertEqual(conn.execute('SELECT state FROM queue_changes WHERE file_id=?', (fid,)).fetchone()[0], 'pending')

    def test_restart_clears_stale_labels_and_preserves_filed(self):
        for name, status in [('stale.mp4', 'processing'), ('done.mp4', 'filed')]:
            db.upsert_file(name)
            db.update_file(name, status=status)
        with db.get_conn() as conn:
            changes.recover(conn)
            states = dict(conn.execute('SELECT filename,status FROM processed_files'))
        self.assertEqual(states['stale.mp4'], 'pending')
        self.assertEqual(states['done.mp4'], 'filed')
