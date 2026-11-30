import unittest
from reliability_resume_audit import remaining

class RemainingPointsTests(unittest.TestCase):
    def schedule(self):return {'trials':[{'id':'a'},{'id':'b'}]}
    def test_failed_control_is_never_pending_again(self):
        ledger=[dict(name='a-control',id='a',baseline=True,state='finished',driver_exit=1)]
        r=remaining(self.schedule(),ledger)
        self.assertEqual(r['pending_faults'],2);self.assertEqual(r['pending_controls'],1)
        self.assertEqual(r['failed_or_uncertain_do_not_repeat'],['a-control'])
        self.assertNotIn('a-control',[p['name'] for p in r['pending']])
    def test_unknown_and_duplicate_attempts_rejected(self):
        r=dict(name='a-fault',id='a',baseline=False,state='attempting')
        for ledger in ([r,r],[dict(r,name='outside')],[dict(r,baseline=True)]):
            with self.assertRaises(ValueError):remaining(self.schedule(),ledger)
    def test_uncertain_attempt_is_preserved_not_retried(self):
        r=dict(name='a-fault',id='a',baseline=False,state='attempting')
        a=remaining(self.schedule(),[r]);self.assertEqual(a['failed_or_uncertain_do_not_repeat'],['a-fault'])
        self.assertEqual(a['pending_faults'],1)
if __name__=='__main__':unittest.main()
