import unittest
from loaded_pacing import sampler_overlap,ORDER
from pacing_analysis import timeline_data

class LoadedPacingTests(unittest.TestCase):
    def test_fixed_order_is_not_reproduction_until_pass(self):
        self.assertEqual(ORDER,('inline','external','external','inline'))
    def test_local_overlap_is_intersection_not_duration_or_cause(self):
        chunks=[{'offset':3200,'plan_ns':10,'write_start_ns':80,'write_lag_ns':70}]
        ops=[{'kind':'sampler.ps','start_ns':0,'at_ns':50},{'kind':'sampler.http','start_ns':90,'at_ns':100}]
        r=sampler_overlap(chunks,ops)[0];self.assertEqual(len(r['overlapping_operations']),1);self.assertEqual(r['overlapping_operations'][0]['overlap_ns'],40)
    def test_read_delay_is_measured_separately_from_write_call(self):
        events=[]
        for kind,start,end,plan in [('diag.source_read',10,80000010,0),('client.source_chunk',0,80000011,10),('client.audio_write',80000020,80000030,0)]:
            events.append({'kind':kind,'start_ns':start,'at_ns':end,'plan_ns':plan,'offset':0,'bytes':3200,'failed':False})
        data={'records':events,'epoch':'2026-11-29T00:00:00Z','dropped':0};case={'id':'case','seconds':.1,'client':{'Timings':{'MaxAudioWriteLag':80000010}}}
        # timeline requires integer fixed chunk schedules; use 1s / ten chunks.
        case['seconds']=1
        for i in range(1,10):
            base=i*100000000
            for kind,start,end,plan in [('diag.source_read',base,base+2,0),('client.source_chunk',0,base+3,base),('client.audio_write',base+4,base+6,0)]:events.append({'kind':kind,'start_ns':start,'at_ns':end,'plan_ns':plan,'offset':i*3200,'bytes':3200,'failed':False})
        r=timeline_data(data,case,True);self.assertTrue(r['valid']);worst=r['worst'];self.assertEqual(worst['read_ns'],80000000);self.assertEqual(worst['write_call_ns'],10);self.assertEqual(worst['after_read_to_write_ns'],10)
    def test_lost_chunk_or_budget_does_not_become_no_anomaly(self):
        data={'records':[],'epoch':'2026-11-29T00:00:00Z','dropped':1};case={'id':'case','seconds':1,'client':{'Timings':{'MaxAudioWriteLag':0}}}
        r=timeline_data(data,case,True);self.assertFalse(r['valid']);self.assertIn('event_budget_exhausted',r['errors']);self.assertIn('missing_event',r['errors'])
if __name__=='__main__':unittest.main()
