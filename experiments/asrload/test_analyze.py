import copy
from datetime import datetime, timezone
import json
from pathlib import Path
import tempfile
import unittest

from analyze import summarize, PCM_SHA, quantiles

class AnalyzeTests(unittest.TestCase):
    def setUp(self):
        self.temp=tempfile.TemporaryDirectory();self.addCleanup(self.temp.cleanup)
        self.root=Path(self.temp.name);(self.root/'metrics').mkdir()
        self.ref=[{'seq':'1','text':'a'},{'seq':'2','text':'b'}]
        self.client={'Completed':True,'CompletionAckWritten':True,'FinalOffset':640000,'AppliedSeq':2,
            'Timings':{'MaxAudioWriteLag':1_000_000},'ResultLatencies':{'results_seen':2,'dropped_results':0,'dropped_chunks':0,
            'samples':[{'kind':'audio_partial','status':'measured','seconds':.03},{'kind':'input_end_final','status':'measured','seconds':.04}]}}
        self.case={'index':0,'start_lag_seconds':.001,'read_gap_seconds':.1,'client':self.client,'messages':self.ref}
        self.write('cases.json',[self.case]);self.write('warmup.json',[self.case])
        iso=lambda seconds:datetime.fromtimestamp(seconds,timezone.utc).isoformat()
        self.write('run.json',{'mode':'shared','streams':1,'planned_at':iso(1001),'finished_at':iso(1021),'cleanup_error':'<nil>','returned_leases':1,'memory_guard':False})
        rpc={'audio_sha256':PCM_SHA,'audio_bytes':640000,'terminal':'EOF','half_closed':True}
        self.write('rpc.json',[rpc,rpc])
        self.samples=[]
        for i in range(44):
            scrapes=[]
            for target in ['worker-00','driver']:
                name=f'{i}-{target}.prom';(self.root/'metrics'/name).write_text(f'process_resident_memory_bytes 1048576\nprocess_cpu_seconds_total {i*.1}\n')
                scrapes.append({'target':target,'file':name})
            self.samples.append({'wall_ns':int((1000+i*.5)*1e9),'elapsed_ns':int(i*.5*1e9),'span_ns':1000000,'scrapes':scrapes})
        self.save_samples()
    def write(self,name,data): (self.root/name).write_text(json.dumps(data))
    def save_samples(self): (self.root/'metrics/samples.jsonl').write_text(''.join(json.dumps(r)+'\n' for r in self.samples))
    def analyze(self): return summarize(self.root,self.ref)
    def test_good_and_nearest_rank(self):
        result=self.analyze();self.assertTrue(result['passed'],result)
        self.assertAlmostEqual(result['resources']['workers']['cpu_core_equivalents'],.2)
        self.assertEqual(quantiles([1,2,3])['p95'],3)
    def test_failure_denominator_not_replaced(self):
        self.case['error']='worker unavailable';self.case['client']['Completed']=False;self.write('cases.json',[self.case])
        result=self.analyze();self.assertEqual(result['attempts'],1);self.assertEqual(result['completed'],0);self.assertFalse(result['passed'])
    def test_short_successful_prefix_is_not_full_output(self):
        self.case['messages']=self.ref[:1];self.write('cases.json',[self.case]);self.assertIn('snapshot_mismatch:0',self.analyze()['reasons'])
    def test_audio_hash_and_cleanup_required(self):
        self.write('rpc.json',[]);r=self.analyze();self.assertIn('rpc_audio_or_terminal_mismatch',r['reasons'])
    def test_failed_scrape_and_sleep_invalidate(self):
        self.samples[10]['scrapes'][0]['error']='timeout';self.samples[20]['wall_ns']+=10_000_000_000;self.save_samples()
        self.assertFalse(self.analyze()['sampling']['valid'])
    def test_missing_resource_not_zero_cost(self):
        (self.root/'metrics/3-worker-00.prom').write_text('go_goroutines 10\n');self.assertFalse(self.analyze()['sampling']['valid'])
    def test_tail_and_partial_thresholds(self):
        self.client['ResultLatencies']['samples'][0]['seconds']=.201;self.write('cases.json',[self.case]);self.assertIn('response_slo_failed',self.analyze()['reasons'])
    def test_lost_measurements_are_visible(self):
        self.client['ResultLatencies']['dropped_chunks']=1;self.write('cases.json',[self.case]);self.assertIn('invalid_result_measurements:0',self.analyze()['reasons'])

if __name__=='__main__':unittest.main()

class HistogramTests(unittest.TestCase):
    def test_interpolation_and_missing_samples(self):
        from report import histogram_quantile
        self.assertEqual(histogram_quantile([(0.01,5),(.02,10),(float('inf'),10)],.5),.01)
        self.assertIsNone(histogram_quantile([(.01,0),(float('inf'),0)],.95))
        self.assertEqual(histogram_quantile([(.01,1),(float('inf'),10)],.95),.01)

class ResourceIntegrityTests(AnalyzeTests):
    def test_missing_entire_target_rejected(self):
        for row in self.samples:row['scrapes']=[s for s in row['scrapes'] if s['target']!='worker-00']
        self.save_samples();self.assertFalse(self.analyze()['sampling']['valid'])
    def test_nonfinite_and_reset_resources_rejected(self):
        p=self.root/'metrics/3-worker-00.prom';p.write_text('process_resident_memory_bytes NaN\nprocess_cpu_seconds_total 0.3\n')
        self.assertFalse(self.analyze()['sampling']['valid'])
        p.write_text('process_resident_memory_bytes 1048576\nprocess_cpu_seconds_total 0\n')
        self.assertFalse(self.analyze()['sampling']['valid'])
    def test_distribution_must_cover_each_worker(self):
        run=json.loads((self.root/'run.json').read_text());run['worker_count']=1;self.write('run.json',run)
        self.write('rpc-distribution.json',[1]);self.assertIn('rpc_distribution_mismatch',self.analyze()['reasons'])
        self.write('rpc-distribution.json',[2]);self.assertTrue(self.analyze()['passed'])
    def test_applied_result_prefix_is_not_complete(self):
        self.client['AppliedSeq']=1;self.write('cases.json',[self.case]);self.assertEqual(self.analyze()['completed'],0)
    def test_nonfinite_latency_not_published_as_quantile(self):
        self.client['ResultLatencies']['samples'][0]['seconds']=float('nan');self.write('cases.json',[self.case])
        r=self.analyze();self.assertIn('invalid_result_measurements:0',r['reasons']);self.assertNotIn('audio_partial',r['response_seconds'])
