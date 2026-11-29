import unittest
import database as db
import test_suggestion_rule_versions as fixtures


class ManualBatchTests(unittest.TestCase):
    setUp = fixtures.SuggestionRuleVersionTests.setUp

    def jobs(self, count):
        result = []
        for i in range(count):
            filename = f"batch-{i}.mp4"
            db.upsert_file(filename)
            result.append(("bulk_folder", filename, "Studio", {
                "file_id": db.file_identity(filename)["id"],
                "filename": filename, "title": f"Title {i}", "date": "2026-01-01"}))
        return result

    def test_batch_commits_once_and_keeps_claimable_commands(self):
        jobs = self.jobs(428)
        statements = []
        with db.get_conn() as conn:
            conn.set_trace_callback(statements.append)
        try:
            ids = db.manual_jobs_create(jobs)
        finally:
            conn.set_trace_callback(None)
        self.assertEqual(len(ids), 428)
        self.assertEqual(sum(s == 'COMMIT' for s in statements), 1)
        for job_id, job in zip(ids, jobs):
            command = db.manual_job_claim(job_id)
            self.assertEqual(command['payload']['title'], job[3]['title'])
            self.assertEqual(command['payload']['file_id'], job[3]['file_id'])

    def test_invalid_later_command_rolls_back_whole_batch(self):
        jobs = self.jobs(2)
        jobs[1][3]['file_id'] = 'missing-id'
        with self.assertRaises(ValueError):
            db.manual_jobs_create(jobs)
        with db.get_conn() as conn:
            self.assertEqual(conn.execute('SELECT COUNT(*) FROM manual_queue_jobs').fetchone()[0], 0)
            self.assertEqual(conn.execute('SELECT COUNT(*) FROM queue_changes').fetchone()[0], 0)


if __name__ == '__main__':
    unittest.main()
