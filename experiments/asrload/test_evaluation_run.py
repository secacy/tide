import tempfile
from pathlib import Path
import unittest
from evaluation_run import representative_plan,pilot_plans
from loaded_failover import full_distribution,worker_log_lines

class EvaluationPreflightTests(unittest.TestCase):
    def test_representative_is_separate_from_four_hundred_trials(self):
        p=representative_plan()
        self.assertEqual(p['evaluation']['sessions'],12)
        self.assertEqual(p['name'],'capacity-12-kill')
        self.assertTrue(p['enabled']);self.assertFalse(p['evaluation']['baseline'])
    def test_three_pilots_preserve_the_matched_resume_control(self):
        rows=pilot_plans()
        self.assertEqual(len(rows),3)
        self.assertTrue(rows[1]['evaluation']['baseline'])
        self.assertFalse(rows[2]['evaluation']['baseline'])
        self.assertEqual(rows[1]['evaluation']['position_fraction'],rows[2]['evaluation']['position_fraction'])
        self.assertTrue(all(r['evaluation']['sessions']==10 for r in rows))
    def test_full_distribution_requires_ready_twelve_not_ten(self):
        s={'gateway':{'ActiveSessions':12},'bindings':[dict(worker=i%6,variant=i,phase='formal',ready=True,terminal=False) for i in range(12)]}
        self.assertTrue(full_distribution(s))
        s['bindings'][11]['ready']=False;self.assertFalse(full_distribution(s))
        s['bindings'][11]['ready']=True;s['bindings'][11]['worker']=4;self.assertFalse(full_distribution(s))
    def test_killed_test_worker_log_needs_explicit_death_evidence(self):
        with tempfile.TemporaryDirectory() as d:
            p=Path(d)/'server.log';p.write_text('=== RUN   TestLoadedCommandWorkerChild\n{"msg":"model_created"}\n')
            with self.assertRaises(ValueError):worker_log_lines(p,True)
            self.assertEqual(worker_log_lines(p,True,allow_killed=True),[{'msg':'model_created'}])
            p.write_text(p.read_text()+'FAIL\n')
            with self.assertRaises(ValueError):worker_log_lines(p,True,allow_killed=True)

if __name__=='__main__':unittest.main()
