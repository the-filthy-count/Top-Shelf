import json
import sqlite3
import unittest
from contextlib import nullcontext
from app.core.fingerprint_selection import eligible_candidate, review_filenames

H='1234567890abcdef'
def scene(id, name='Other', hash='1234567890abcdee'):
    return {'id':id,'_source':'TPDB','_fingerprint_review':True,'performers':[{'performer':{'name':name}}], 'fingerprints':[{'algorithm':'PHASH','hash':hash}]}

class EligibilityTests(unittest.TestCase):
    def test_cast_or_exact_hash(self):
        self.assertFalse(eligible_candidate(scene('a'), H, ['Alice']))
        self.assertTrue(eligible_candidate(scene('a',hash=H), H, ['Alice']))
        self.assertTrue(eligible_candidate(scene('a','Alice'), H, ['Alice']))
        self.assertFalse(eligible_candidate(scene('a','Alice'), H, ['Alice','Beth']))
        row=scene('a','Alice');row['performers'][0]['performer']['aliases']=['Alias']
        self.assertTrue(eligible_candidate(row,H,['Alias']))

    def test_saved_conflicts_need_multiple_eligible_candidates(self):
        c=sqlite3.connect(':memory:')
        c.execute('create table queue_suggestions(filename,payload_json)')
        class DB:
            def get_conn(self):return nullcontext(c)
            def queue_search_record(self, filename):
                return {'technical':{'phash':H},'fields':{'performers':['Alice']}}
        for filename, rows in [('rejected',[scene('a'),scene('b')]),
                               ('one',[scene('a','Alice'),scene('b')]),
                               ('conflict',[scene('a',hash=H),scene('b',hash=H)])]:
            c.executemany('insert into queue_suggestions values(?,?)',[(filename,json.dumps(row)) for row in rows])
        self.assertEqual(review_filenames(DB()),{'conflict'})
        # A supplied snapshot reader is used once per file, not per candidate.
        from unittest.mock import Mock
        reader = Mock(side_effect=DB().queue_search_record)
        self.assertEqual(review_filenames(DB(), read_record=reader), {'conflict'})
        self.assertEqual(reader.call_count, 3)

if __name__=='__main__':unittest.main()
