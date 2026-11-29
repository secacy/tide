import copy
import unittest
import tempfile
from pathlib import Path
from unittest.mock import patch
from loaded_validation import observed_plans,trace_case,continue_interrupted,analyze
from run import save,sha

class LoadedValidationTests(unittest.TestCase):
    def data(self,n=10):
        records=[]
        for i in range(n):
            at=i*100000000
            for kind,start,end,plan in [('diag.source_read',at+1,at+2,0),('client.source_chunk',0,at+3,at),('client.audio_write',at+5,at+6,0)]:records.append(dict(kind=kind,start_ns=start,at_ns=end,plan_ns=plan,offset=i*3200,bytes=3200,failed=False))
        return {'records':records,'epoch':'test','dropped':0}
    def case(self,completed=True):return {'id':'case','seconds':1,'client':{'Completed':completed,'Timings':{'MaxAudioWriteLag':5}}}
    def test_observation_does_not_select_one_wave_diagnostic(self):
        p=observed_plans();self.assertEqual(len(p),14);self.assertTrue(all(r['observe_pacing'] and not r.get('diagnostic') for r in p));self.assertEqual(p[0]['workers'],6);self.assertEqual(p[1]['workers'],5)
    def test_failed_control_keeps_contiguous_prefix_and_initial_failure(self):
        raw=self.data(7);raw['records'][-1]['failed']=True;before=copy.deepcopy(raw)
        r=trace_case(raw,self.case(False),True,expected_failure=True);self.assertTrue(r['valid'],r['errors']);self.assertEqual(r['expected_chunks'],7);self.assertEqual(r['failed_first_write_offsets'],[19200]);self.assertEqual(raw,before)
    def test_initial_failed_attempt_is_not_replaced_by_successful_replay(self):
        raw=self.data();raw['records'][2]['failed']=True;raw['records'].append(dict(raw['records'][2],start_ns=2000000000,at_ns=2000000001,failed=False))
        r=trace_case(raw,self.case(),True,recovering=True);self.assertTrue(r['valid'],r['errors']);self.assertEqual(r['max_lag_ns'],5);self.assertEqual(r['replayed_audio_writes'],1);self.assertEqual(r['failed_first_write_offsets'],[0])
    def test_healthy_failure_and_replay_are_invalid(self):
        raw=self.data();raw['records'][2]['failed']=True
        self.assertFalse(trace_case(raw,self.case(),True)['valid']);raw['records'].append(raw['records'][2]);self.assertIn('unexpected_replayed_write',trace_case(raw,self.case(),True)['errors'])
    def test_noncontiguous_failed_prefix_does_not_hide_missing_block(self):
        raw=self.data(3);raw['records']=[e for e in raw['records'] if e['offset']!=3200]
        self.assertIn('noncontiguous_first_writes',trace_case(raw,self.case(False),True,expected_failure=True)['errors'])
    def test_fast_probe_never_compares_to_realtime_max(self):
        r=trace_case(self.data(),self.case(),False);self.assertTrue(r['valid']);self.assertIsNone(r['reported_max_lag_ns'])

    def interruption_fixture(self,root):
        plans=observed_plans();row={'plan':plans[0],'passed':True};save(root/'plans.json',plans);save(root/'summary.json',[row])
        (root/'input.pcm').write_bytes(b'input');trace=root/'trace-tool';trace.write_bytes(b'trace')
        save(root/'identity.json',{'source_sha256':{},'tools_sha256':{},'binaries':{},'model_sha256':{},'input_sha256':sha(root/'input.pcm')});save(root/'trace-tool.json',{'sha256':sha(trace)})
        point=root/'normal-w5';point.mkdir();(point/'partial').write_text('retained');(root/'normal-w5.log').write_text('incomplete')
        return row,trace

    def test_interrupted_point_preserved_before_fresh_attempt(self):
        with tempfile.TemporaryDirectory() as d:
            root=Path(d);row,trace=self.interruption_fixture(root)
            with patch('loaded_validation.analyze',return_value=row):self.assertEqual(continue_interrupted(root,'normal-w5',root,trace),[row])
            self.assertFalse((root/'normal-w5').exists());saved=root/'interruptions/normal-w5-01'
            self.assertEqual((saved/'normal-w5/partial').read_text(),'retained');self.assertEqual((saved/'normal-w5.log').read_text(),'incomplete')

    def test_continuation_refuses_terminal_completed_and_failed_points(self):
        for reason in ['terminal','completed','failed']:
            with self.subTest(reason=reason),tempfile.TemporaryDirectory() as d:
                root=Path(d);row,trace=self.interruption_fixture(root)
                if reason=='terminal':save(root/'stop.json',{})
                if reason=='completed':save(root/'normal-w5/run.json',{})
                if reason=='failed':row['passed']=False;save(root/'summary.json',[row])
                with patch('loaded_validation.analyze',return_value=row),self.assertRaises(AssertionError):continue_interrupted(root,'normal-w5',root,trace)
                self.assertTrue((root/'normal-w5/partial').exists());self.assertFalse((root/'interruptions.json').exists())

    def test_continuation_rejects_changed_executable_before_moving_evidence(self):
        with tempfile.TemporaryDirectory() as d:
            root=Path(d);row,trace=self.interruption_fixture(root);(root/'bin').mkdir();(root/'bin/worker').write_bytes(b'changed')
            import json
            identity=json.loads((root/'identity.json').read_text());identity['binaries']={'worker':'wrong'};save(root/'identity.json',identity)
            with patch('loaded_validation.analyze',return_value=row),self.assertRaises(AssertionError):continue_interrupted(root,'normal-w5',root,trace)
            self.assertTrue((root/'normal-w5/partial').exists())

    def test_runtime_parser_failure_preserves_actual_gate_failure(self):
        import subprocess
        with tempfile.TemporaryDirectory() as d:
            root=Path(d);point=root/'point';point.mkdir()
            save(root/'reference-provenance.json',{'source_profile':'p'})
            save(point/'run.json',{'plan':{'observe_pacing':True,'resource_mode':'inline'},'profile':'p'})
            save(point/'phases.json',[])
            for name in ['client-resource-timeline.json','client-status-timeline.json']:save(point/name,{'dropped':0,'limit':16384})
            (point/'anomaly-runtime.trace').write_bytes(b'raw');save(point/'anomaly.json',{'error':''})
            failure=subprocess.CalledProcessError(1,['tool'],stderr=b'parse failed')
            with patch('loaded_validation.analyze_case',return_value={'passed':False,'reasons':['actual_pacing_failure']}),patch('loaded_validation.parse_trace',side_effect=failure):
                row=analyze(root,'point',Path('tool'))
            self.assertFalse(row['passed']);self.assertIn('actual_pacing_failure',row['reasons']);self.assertIn('runtime_parse_failed',row['reasons'])
            with patch('loaded_validation.analyze_case',return_value={'passed':False,'reasons':['actual_pacing_failure']}):self.assertEqual(analyze(root,'point'),row)

if __name__=='__main__':unittest.main()
