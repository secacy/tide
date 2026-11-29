import json
from pathlib import Path
import tempfile
import unittest

from worker_failover import interval, canonical_ws, canonical_ref, canonical_rpc, resources, signal_rows

class WorkerFaultAnalysisTests(unittest.TestCase):
    def test_normal_case_null_signals_means_no_fault(self):
        self.assertEqual(signal_rows(None),[]);self.assertEqual(signal_rows([]),[])
        with self.assertRaises(ValueError):signal_rows("STOP")
    def test_bracket_uses_http_intervals_and_signal_uncertainty(self):
        rows=[{'begin_ns':0,'end_ns':20,'state':{'failover':{'Started':0}}},
              {'begin_ns':50,'end_ns':80,'state':{'failover':{'Started':1}}}]
        self.assertEqual(interval(rows,'Started',{'begin_ns':25,'end_ns':30}),[0,55/1e9])
        rows[0]['begin_ns']=40;rows[0]['end_ns']=45
        self.assertEqual(interval(rows,'Started',{'begin_ns':25,'end_ns':30}),[10/1e9,55/1e9])
    def test_missing_transition_or_left_bracket_is_unknown(self):
        self.assertIsNone(interval([],'Started',{}))
        self.assertIsNone(interval([{'begin_ns':1,'end_ns':2,'state':{'failover':{'Started':1}}}],'Started',{}))
    def test_representations_preserve_same_offset_revisions(self):
        ws={'segmentId':'1','text':'a','isFinal':False,'inputAnchor':{'endOffset':'3200','origin':'AUDIO_CHUNK'}}
        ref={'segment':'1','text':'a','final':False,'end':3200,'origin':'AUDIO_CHUNK'}
        rpc={'segment_id':'1','text':'a','input_anchor':{'end_offset':3200,'origin':1},'revision':1}
        self.assertEqual(canonical_ws(ws),canonical_ref(ref));self.assertEqual(canonical_ref(ref),canonical_rpc(rpc))
        rpc['text']='ab';self.assertNotEqual(canonical_ws(ws),canonical_rpc(rpc))
    def test_unknown_anchor_is_not_text_dedup(self):
        a={'segment_id':'1','text':'a'}
        b=a|{'input_anchor':{'end_offset':3200,'origin':1}}
        self.assertNotEqual(canonical_rpc(a),canonical_rpc(b))
    def test_only_source_after_fault_can_be_expected_unavailable(self):
        with tempfile.TemporaryDirectory() as tmp:
            p=Path(tmp);(p/'resources').mkdir()
            (p/'resources/good.prom').write_text('process_resident_memory_bytes 100\nprocess_cpu_seconds_total 1\n')
            rows=[]
            for n in range(2):
                rows.append({'elapsed_ns':n*250000000,'wall_ns':n*250000000,'span_ns':10000,
                    'scrapes':[{'target':k,'at_ns':n*250000000,'file':'good.prom'} for k in ['driver','gateway','source','target']]})
            rows[1]['scrapes'][2].update(error='expected_unavailable_after_injection',file='')
            path=p/'resources/samples.jsonl'
            path.write_text('\n'.join(json.dumps(r) for r in rows))
            _,bad=resources(p,{'begin_ns':100000000})
            self.assertNotIn('scrape_failed',bad)
            rows[1]['scrapes'][3].update(error='expected_unavailable_after_injection',file='')
            path.write_text('\n'.join(json.dumps(r) for r in rows))
            _,bad=resources(p,{'begin_ns':100000000});self.assertIn('scrape_failed',bad)
    def test_sampling_gaps_and_process_metrics_are_not_ignored(self):
        with tempfile.TemporaryDirectory() as tmp:
            p=Path(tmp);(p/'resources').mkdir();(p/'resources/bad.prom').write_text('go_goroutines 1\n')
            rows=[{'elapsed_ns':n*2000000000,'wall_ns':n*2000000000,'span_ns':0,'scrapes':[{'target':k,'at_ns':0,'file':'bad.prom'} for k in ['driver','gateway','source','target']]} for n in range(2)]
            (p/'resources/samples.jsonl').write_text('\n'.join(json.dumps(r) for r in rows))
            summary,bad=resources(p,None);self.assertFalse(summary['valid']);self.assertIn('sampling_timing',bad);self.assertIn('missing_process_metrics',bad)

if __name__=='__main__':unittest.main()
