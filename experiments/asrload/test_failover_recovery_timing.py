import unittest
from failover_recovery_timing import application_gap, analyze

class RecoveryTimingTests(unittest.TestCase):
    def row(self):
        return dict(messages=[dict(seq=str(i+1), text=t) for i,t in enumerate(['a','a','ab'])],arrival_ns=[1_000_000_000,4_000_000_000,5_000_000_000])
    def test_application_gap_includes_natural_spacing_and_final_same_text(self):
        out=application_gap(self.row(),dict(begin_ns=2_000_000_000,end_ns=2_100_000_000))
        self.assertEqual(out['update_gap_seconds'],3)
        self.assertEqual(out['new_text_gap_seconds'],4)
        self.assertEqual(out['fault_to_new_text_seconds_interval'],[2.9,3.0])
    def test_no_new_text_not_zero(self):
        row=self.row();row['messages'][-1]['text']='a'
        out=application_gap(row,dict(begin_ns=2_000_000_000,end_ns=2_100_000_000))
        self.assertEqual(out['new_text_status'],'no_new_text');self.assertIsNone(out['new_text_gap_seconds'])
    def test_absent_postfault_not_deleted(self):
        self.assertEqual(application_gap(self.row(),dict(begin_ns=6_000_000_000,end_ns=6_000_000_001))['status'],'no_postfault_update')
    def test_updates_during_uncertain_signal_interval_are_explicit(self):
        out=application_gap(self.row(),dict(begin_ns=3_000_000_000,end_ns=4_500_000_000))
        self.assertEqual(out['uncertain_updates'],1);self.assertEqual(out['next_seq'],'3')
    def test_bad_clock_or_sequences_rejected(self):
        row=self.row();row['arrival_ns']=[2,1,3]
        with self.assertRaises(ValueError):application_gap(row,dict(begin_ns=0,end_ns=0))
        row=self.row();row['messages'][1]['seq']='3'
        with self.assertRaises(ValueError):application_gap(row,dict(begin_ns=0,end_ns=0))
    def test_missing_counter_evidence_not_replaced_by_zero(self):
        with self.assertRaises(ValueError):analyze(dict(**{'signals.json':[dict(name='STOP',begin_ns=0,end_ns=1,fallback=False)],'states.json':[]}))

if __name__=='__main__':unittest.main()
