import copy
import unittest

from gateway_margin import ORDER, build_plan, compare, response_windows


class GatewayMarginTests(unittest.TestCase):
    def test_same_arrival_calendar_and_saturated_phase_counts(self):
        a,b=build_plan(4),build_plan(3)
        for p,total in ((a,58),(b,48)):
            self.assertEqual(sum(len(phase['jobs']) for phase in p['phases'] if phase['realtime']),total)
            self.assertEqual([phase['name'] for phase in p['phases']],['warmup','wave-1','wave-2','wave-3','arrivals','long','probe'])
            self.assertTrue(p['split_gateway']);self.assertEqual(p['idle_seconds'],5)
            self.assertEqual(len(next(phase for phase in p['phases'] if phase['name']=='long')['jobs']),2*p['streams_per_worker'])
        x=next(p for p in a['phases'] if p['name']=='arrivals');y=next(p for p in b['phases'] if p['name']=='arrivals')
        self.assertEqual(x,y);jobs=x['jobs'];self.assertEqual(len(jobs),18)
        events=sorted([(j['offset_seconds'],1) for j in jobs]+[(j['offset_seconds']+j['seconds']+.5,-1) for j in jobs])
        active=peak=0
        for _,delta in events:active+=delta;peak=max(peak,active)
        self.assertEqual(peak,5);self.assertEqual(max(j['offset_seconds']+j['seconds'] for j in jobs),136)

    def test_pilot_is_separate_and_invalid_registration_is_rejected(self):
        p=build_plan(3,True);self.assertTrue(p['pilot']);self.assertEqual([phase['name'] for phase in p['phases']],['warmup','pilot'])
        self.assertEqual([j['seconds'] for j in p['phases'][1]['jobs']],[4]*6)
        with self.assertRaises(ValueError):build_plan(2)

    def test_local_window_failure_is_not_hidden_by_whole_case_p95(self):
        phases=[{'name':'long','realtime':True,'cases':[{'id':'x','seconds':120,'segment_windows':{'0':{'audio_partial':{'count':28,'p95':.06,'p99':.07}},'1':{'audio_partial':{'count':28,'p95':.11,'p99':.12}}}}]}]
        windows=response_windows(phases);self.assertEqual([w['passed'] for w in windows],[True,False])
        phases[0]['cases'][0]['segment_windows']['1']={}
        self.assertFalse(response_windows(phases)[1]['passed'])

    def test_comparison_keeps_failed_gates_and_six_eight_cost(self):
        points={name:{'streams_per_worker':n,'formal_attempts':58 if n==4 else 48,'integrity_valid':True,'configuration_valid':True,'pacing_timeline_valid':True,
                      'sustained_validation_passed':n==3,'meets_20ms_headroom_target':False,'headroom_to_100ms_seconds':.01} for name,n in ORDER}
        out=compare(points);self.assertFalse(out['points']['four']['sustained_validation_passed']);self.assertTrue(out['points']['three']['sustained_validation_passed'])
        bad=copy.deepcopy(points);bad['three']['streams_per_worker']=4
        with self.assertRaises(ValueError):compare(bad)
        del points['three']
        with self.assertRaises(ValueError):compare(points)
