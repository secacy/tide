import unittest
from reliability_report import interval_distribution,effective_gap,summarize

class AssessmentStatisticsTests(unittest.TestCase):
    def test_interval_percentiles_keep_bounds(self):
        q=interval_distribution([[.1,.2],[1,1.1],[2,2.2]])
        self.assertEqual(q['p50'],[1,1.1]);self.assertEqual(q['p95'],[2,2.2])
        with self.assertRaises(ValueError):interval_distribution([[2,1]])
    def test_final_repeat_is_not_new_text_but_identical_new_segment_is(self):
        row=dict(client={'Completed':True},messages=[dict(seq='1',segmentId='1',text='hello',isFinal=False),dict(seq='2',segmentId='1',text='hello',isFinal=True),dict(seq='3',segmentId='2',text='hello',isFinal=False)],arrival_ns=[10,30,50])
        r=effective_gap(row,dict(begin_ns=20,end_ns=21));self.assertEqual(r['first_new_seq'],3);self.assertEqual(r['gap_seconds'],40/1e9)
        row['messages']=row['messages'][:2];row['arrival_ns']=row['arrival_ns'][:2];self.assertEqual(effective_gap(row,dict(begin_ns=20,end_ns=21))['status'],'no_new_text')
        row['client']['Completed']=False;self.assertEqual(effective_gap(row,dict(begin_ns=20,end_ns=21))['status'],'failed_without_new_text')
    def test_correlated_sessions_and_missing_trials_retained(self):
        p=dict(trials=[dict(id=f'kill-mid-{i}',fault='kill',window='mid') for i in range(3)])
        def row(i,success):return dict(id=f'kill-mid-{i}',sessions=[dict(variant=v,success=success,updates={'status':'no_new_text'}) for v in (0,6)],node_success=success,evidence_valid=True,window_matched=True,service_quality_pass=success)
        q=summarize(p,[row(0,True),row(1,False)])['groups']['all'];self.assertEqual(q['node_success_rate'],.5);self.assertEqual(q['sessions'],4);self.assertEqual(q['missing'],1)
        self.assertEqual(q['session_cluster_bootstrap95'],[0,1]);self.assertLess(q['node_wilson95'][0],.5)
        with self.assertRaises(ValueError):summarize(p,[row(0,True),row(0,True)])
if __name__=='__main__':unittest.main()
