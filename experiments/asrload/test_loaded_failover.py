import unittest
from loaded_failover import plans, distribution, threshold_interval, analyze_row

class LoadedFailoverTests(unittest.TestCase):
    def test_plan_has_fixed_gates_controls_and_fault_windows(self):
        p=plans();self.assertEqual(len(p),14);self.assertEqual([r['workers'] for r in p[:2]],[6,5])
        self.assertEqual(sum(not r['enabled'] for r in p),2)
        self.assertEqual(len({(r['window'],r['fault']) for r in p[4:]}),10)
    def test_two_victims_require_the_actual_source_binding(self):
        s={'gateway':{'ActiveSessions':10},'bindings':[dict(worker=i%6,rpc=1,phase='formal',variant=i,ready=True,terminal=False) for i in range(10)]}
        self.assertTrue(distribution(s));s['bindings'][6]['worker']=4;self.assertFalse(distribution(s));s['bindings'][6]['worker']=0;s['bindings'][9]['terminal']=True;self.assertFalse(distribution(s))
    def test_two_transitions_are_not_two_copies_of_first_detection(self):
        rows=[{'begin_ns':n*100,'end_ns':n*100+20,'state':{'failover':{'CaughtUp':v}}} for n,v in enumerate([0,1,1,2])]
        signal={'begin_ns':0,'end_ns':10}
        self.assertEqual(threshold_interval(rows,'CaughtUp',1,signal),[-10/1e9,120/1e9])
        self.assertEqual(threshold_interval(rows,'CaughtUp',2,signal),[190/1e9,320/1e9])
        self.assertIsNone(threshold_interval(rows,'CaughtUp',3,signal))
    def row(self):
        r={'phase':'formal','variant':1,'seconds':70,'source_closes':1,'source_bytes':2240000,'start_lag_seconds':0,'read_gap_seconds':.1,'end_to_completed_seconds':.01,'arrival_ns':[1000000000],
           'messages':[{'seq':'1','segmentId':'1','text':'a','isFinal':False,'inputAnchor':{'endOffset':'3200','origin':'AUDIO_CHUNK'}}],
           'client':{'Completed':True,'CompletionAckWritten':True,'FinalOffset':2240000,'AppliedSeq':1,'Timings':{'MaxAudioWriteLag':0},'ResultLatencies':{'results_seen':1,'dropped_results':0,'dropped_chunks':0,'samples':[{'seq':'1','kind':'audio_partial','status':'measured','seconds':.02,'end_offset':'3200'}]}}}
        ref={'terminal':'EOF','results':[{'segment':'1','text':'a','final':False,'end':3200,'origin':'AUDIO_CHUNK'}]};return r,ref
    def test_healthy_local_failure_is_not_hidden_by_other_sessions(self):
        r,ref=self.row();r['client']['ResultLatencies']['samples'][0]['seconds']=.15
        result=analyze_row(r,ref,True,True,{'begin_ns':0,'end_ns':0},[0,2])
        self.assertIn('partial_slo',result['reasons']);self.assertEqual(result['fault_windows']['recovery']['count'],1)
    def test_expected_network_delay_only_exempts_that_victim(self):
        r,ref=self.row();r['client']['Timings']['MaxAudioWriteLag']=5000000000;r['network_recovery']=True;r['variant']=0
        self.assertNotIn('pacing',analyze_row(r,ref,False,True,{'begin_ns':0,'end_ns':0},None)['reasons'])
        r['variant']=6;self.assertIn('pacing',analyze_row(r,ref,False,True,{'begin_ns':0,'end_ns':0},None)['reasons'])
    def test_failed_stream_may_only_have_a_reference_prefix(self):
        r,ref=self.row();r['client']['Completed']=False;r['messages'][0]['text']='wrong'
        self.assertIn('failed_transcript_not_reference_prefix',analyze_row(r,ref,False,True,None,None)['reasons'])
    def test_missing_result_measurements_are_a_failure(self):
        r,ref=self.row();r['client']['ResultLatencies']['samples']=[]
        self.assertIn('measurement_counts',analyze_row(r,ref,True,True,None,None)['reasons'])
    def test_local_result_window_cannot_be_empty_for_whole_stream(self):
        r,ref=self.row();r['client']['ResultLatencies']['samples'][0]['kind']='input_end_partial'
        self.assertIn('partial_slo',analyze_row(r,ref,True,True,None,None)['reasons'])

if __name__=='__main__':unittest.main()
