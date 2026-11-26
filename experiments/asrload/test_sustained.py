import unittest
from sustained import plan
from sustained_analysis import summarize_case

class SustainedPlanTests(unittest.TestCase):
    def test_full_calendar_and_nominal_concurrency(self):
        phases=plan()['phases'];self.assertEqual(sum(len(p['jobs']) for p in phases if p['realtime']),96)
        arrivals=next(p for p in phases if p['name']=='arrivals')['jobs']
        self.assertEqual([j['offset_seconds'] for j in arrivals],list(range(0,160,4)))
        events=sorted([(j['offset_seconds'],1) for j in arrivals]+[(j['offset_seconds']+j['seconds']+.5,-1) for j in arrivals])
        active=peak=0
        for _,delta in events:active+=delta;peak=max(peak,active)
        self.assertEqual(peak,8)
        self.assertEqual([j['seconds'] for j in next(p for p in phases if p['name']=='long')['jobs']],[120]*8)
    def test_pilot_separate_from_formal(self):
        pilot=plan(True);self.assertTrue(pilot['pilot']);self.assertEqual([p['name'] for p in pilot['phases']],['warmup','pilot'])
    def test_case_failures_and_segment_windows_preserved(self):
        ref=[{'seq':'1','inputAnchor':{'endOffset':'640000'}}]
        row={'id':'one','seconds':20,'source_bytes':640000,'source_closes':1,'messages':ref,
             'start_lag_seconds':.001,'read_gap_seconds':.1,'end_to_completed_seconds':.01,
             'client':{'Completed':True,'CompletionAckWritten':True,'FinalOffset':640000,'AppliedSeq':1,'Timings':{'MaxAudioWriteLag':1},
             'ResultLatencies':{'results_seen':1,'samples':[{'seq':'1','end_offset':'640000','kind':'segment_final','status':'measured','seconds':.1}], 'dropped_results':0,'dropped_chunks':0}}}
        case,_=summarize_case(row,ref)
        self.assertIn('ordinary_response_slo',case['reasons']);self.assertIn('0',case['segment_windows'])
        row['client']['Completed']=False;row['source_closes']=2
        case,_=summarize_case(row,ref);self.assertIn('incomplete',case['reasons']);self.assertIn('source_ownership',case['reasons'])
