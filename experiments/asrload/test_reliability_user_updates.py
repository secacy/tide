import unittest
from reliability_user_updates import review

class RestoredUpdateAttributionTests(unittest.TestCase):
    def fixture(self):
        def message(seq,text,final=False):return dict(seq=str(seq),segmentId='1',text=text,isFinal=final,inputAnchor=dict(endOffset='3200',origin='AUDIO_CHUNK'))
        def response(text,final=False):return dict(segment_id='1',text=text,is_final=final,input_anchor=dict(end_offset=3200,origin=1))
        row=dict(variant=0,client={'Completed':True},messages=[message(1,'a'),message(2,'ab'),message(3,'abc')],arrival_ns=[10,30,60],end_to_completed_seconds=.02)
        p={'signals.json':[dict(name='KILL',begin_ns=20,end_ns=21)],'phases.json':[dict(name='formal',rows=[row])],
           'gateway/bindings.json':[dict(phase='formal',variant=0,worker=0,rpc=1),dict(phase='formal',variant=0,worker=4,rpc=1)],
           'gateway/rpc.json':dict(events=[dict(worker=0,rpc=1,response=response(t)) for t in ('a','ab')]+[dict(worker=4,rpc=1,response=response(t)) for t in ('a','ab','abc')])}
        c={'phases.json':[dict(name='formal',rows=[dict(row,messages=list(row['messages']),arrival_ns=[10,15,25])])]}
        return p,c
    def test_inflight_source_result_is_not_reported_as_exact_recovery(self):
        p,c=self.fixture();r=review(p,c,0)
        self.assertTrue(r['origin_ambiguous']);self.assertEqual(r['earliest_candidate_seq'],2);self.assertEqual(r['first_proven_replacement_seq'],3)
        self.assertEqual(r['fault_to_restored_update_seconds_interval'],[9/1e9,40/1e9])
        self.assertEqual(r['natural_content_span_seconds_interval'],[5/1e9,15/1e9])
    def test_no_overlap_makes_attribution_exact_apart_from_signal_bracket(self):
        p,c=self.fixture();p['gateway/rpc.json']['events'].pop(1);r=review(p,c,0)
        self.assertFalse(r['origin_ambiguous']);self.assertEqual(r['first_proven_replacement_seq'],2)
        self.assertEqual(r['fault_to_restored_update_seconds_interval'],[9/1e9,10/1e9])
    def test_unchanged_tail_final_is_not_new_text(self):
        p,c=self.fixture();row=p['phases.json'][0]['rows'][0];row['messages']=row['messages'][:1]+[dict(row['messages'][0],seq='2',isFinal=True)];row['arrival_ns']=[10,60]
        r=review(p,c,0);self.assertEqual(r['status'],'no_new_text');self.assertEqual(r['completion_tail_seconds'],.02)
        row['client']['Completed']=False;self.assertEqual(review(p,c,0)['status'],'failed_without_restored_text')
    def test_missing_target_proof_is_censored_not_zero(self):
        p,c=self.fixture();p['gateway/rpc.json']['events'].insert(2,dict(worker=0,rpc=1,response=p['gateway/rpc.json']['events'][-1]['response']))
        r=review(p,c,0);self.assertEqual(r['status'],'right_censored_ambiguous_origin');self.assertIsNone(r['fault_to_restored_update_seconds_interval'][1])
if __name__=='__main__':unittest.main()
