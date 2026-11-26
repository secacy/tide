import unittest
from boundary import jobs, aggregate

class BoundaryTests(unittest.TestCase):
    def test_fixed_plan_balances_repeats_and_models(self):
        plan=jobs();self.assertEqual(len(plan),21)
        for n in (4,5,6,7,8):self.assertEqual(sum(j['phase']=='boundary' and j['streams']==n for j in plan),3)
        for topology in ('resident-8','shared-1','shared-2'):
            group=[j for j in plan if j['phase']=='deployment' and j['topology']==topology]
            self.assertEqual(len(group),2)
            self.assertTrue(all(j['streams']==8 and j['streams']%j['workers']==0 for j in group))
    def test_no_recommendation_from_incomplete_or_unfair_repeats(self):
        row={'phase':'boundary','topology':'one-model','streams':4,'passed':True,'all_stream_p95_passed':True,
            'response_seconds':{'audio_partial':{'p95':.09}},'worst_stream_partial_p95_seconds':.09,
            'resources':{'workers':{'rss_peak_mib':500,'cpu_core_equivalents':.7}},'reasons':[]}
        self.assertFalse(aggregate([row])[0]['all_waves_recommended'])
        self.assertTrue(aggregate([row,row,row])[0]['all_waves_recommended'])
        self.assertFalse(aggregate([row,row,row|{'all_stream_p95_passed':False}])[0]['all_waves_recommended'])
        self.assertFalse(aggregate([row,row,row|{'passed':False,'reasons':['response_slo_failed']}])[0]['all_waves_recommended'])

class RoutingEvidenceTests(unittest.TestCase):
    def test_balanced_load_is_observed_from_each_process(self):
        import json
        from pathlib import Path
        import tempfile
        from compare import routing
        with tempfile.TemporaryDirectory() as directory:
            root=Path(directory);(root/'metrics').mkdir()
            (root/'run.json').write_text(json.dumps({'worker_count':2,'streams':8,'mode':'shared','planned_at':'2026-11-23T00:00:00+00:00','finished_at':'2026-11-23T00:00:20+00:00'}))
            (root/'rpc-distribution.json').write_text('[8,8]')
            scrapes=[]
            for i in range(2):
                worker=root/f'worker-{i:02d}';worker.mkdir();(worker/'server.log').write_text('{"msg":"model_created"}\n{"msg":"model_closed"}\n')
                name=f'{i}.prom';(root/'metrics'/name).write_text('tide_asr_executor_sessions 4\n')
                scrapes.append({'target':f'worker-{i:02d}','file':name})
            # Use the declared time window, independent of fixture epoch constants.
            from datetime import datetime
            at=int(datetime.fromisoformat('2026-11-23T00:00:10+00:00').timestamp()*1e9)
            (root/'metrics/samples.jsonl').write_text(json.dumps({'wall_ns':at,'scrapes':scrapes})+'\n')
            facts=routing(root)
            self.assertEqual(facts['peak_sessions_per_worker'],[4,4]);self.assertEqual(facts['cycles_all_workers_at_expected_load'],1)
            self.assertEqual(facts['model_created'],2);self.assertEqual(facts['model_closed'],2)
            (root/'metrics/0.prom').write_text('tide_asr_executor_sessions 3\n')
            self.assertEqual(routing(root)['cycles_all_workers_at_expected_load'],0)
