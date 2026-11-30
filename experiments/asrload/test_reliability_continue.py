import json
from pathlib import Path
import tempfile
import types
import unittest
from reliability_continue import pending,fault_only,uncertain

class ContinuationTests(unittest.TestCase):
    def test_failed_or_uncertain_points_never_reappear_in_pending(self):
        schedule=dict(trials=[dict(id='a'),dict(id='b')]);ledger=[dict(name='a-control',id='a',baseline=True,state='finished',driver_exit=1),dict(name='b-fault',id='b',baseline=False,state='attempting')]
        self.assertEqual(pending(schedule,ledger),{'a-fault','b-control'})
        with self.assertRaises(ValueError):pending(schedule,ledger+[ledger[0]])
        with self.assertRaises(ValueError):pending(schedule,[dict(name='unknown')])
    def test_missing_control_does_not_erase_valid_recovery_or_become_a_pass(self):
        with tempfile.TemporaryDirectory() as d:
            root=Path(d);point=root/'a-fault';point.mkdir();(root/'references').mkdir()
            rows=[];stages=[]
            for v in (0,6):
                rows.append(dict(variant=v,seconds=50,client=dict(Completed=True,CompletionAckWritten=True,FinalOffset=1600000,AppliedSeq=1),messages=[dict(text='expected')]))
                (root/'references'/f'v{v:02d}-s50.json').write_text(json.dumps({'results':[dict(text='expected')]}))
                stages.append(dict(variant=v,detection_seconds_interval=[1,1.1],ready_seconds_interval=[1.1,1.2],caught_seconds_interval=[2,2.1]))
            (point/'phases.json').write_text(json.dumps([dict(name='formal',rows=rows)]));(point/'signals.json').write_text(json.dumps([dict(name='KILL')]))
            f=types.SimpleNamespace(loaded=types.SimpleNamespace(canonical_ws=lambda r:r['text'],canonical_ref=lambda r:r['text']),report=types.SimpleNamespace(effective_gap=lambda r,s:dict(status='no_new_text')))
            a=dict(name='a-fault',stages=dict(victims=stages,window_matched=True),analysis=dict(reasons=[]));b=dict(driver_exit=1,analysis_error='no marker')
            r=fault_only(root,dict(id='a',fault='kill',window='end'),a,b,f)
            self.assertTrue(r['node_success']);self.assertTrue(r['evidence_valid']);self.assertFalse(r['control_evidence_valid']);self.assertFalse(r['service_quality_pass'])
            self.assertTrue(all(s['control_updates']['status']=='missing' for s in r['sessions']))
            rows[0]['messages'][0]['text']='wrong';(point/'phases.json').write_text(json.dumps([dict(name='formal',rows=rows)]))
            self.assertFalse(fault_only(root,dict(id='a',fault='kill',window='end'),a,b,f)['node_success'])
    def test_invalid_fault_is_explicitly_uncertain_not_success(self):
        r=uncertain(dict(id='a',fault='stop',window='mid'),'capture failure')
        self.assertFalse(r['evidence_valid']);self.assertFalse(r['node_success']);self.assertTrue(r['outcome_uncertain'])
if __name__=='__main__':unittest.main()
