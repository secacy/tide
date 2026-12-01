import unittest
from reliability_continuation_verify import injected,injection_status

class InjectionAuditTests(unittest.TestCase):
    def test_missing_log_is_not_proven_no_injection(self):
        self.assertEqual(injection_status(None,'stop'),'unknown')
        self.assertEqual(injection_status([],'stop'),'not_injected')
        self.assertEqual(injection_status([dict(name='STOP')],'stop'),'verified')
        self.assertEqual(injection_status([dict(name='STOP',error='failed')],'stop'),'unverified')
    def test_slot_completion_is_not_an_injection(self):
        self.assertFalse(injected(None,'kill'));self.assertFalse(injected([],'stop'))
    def test_only_one_matching_successful_nonfallback_signal_counts(self):
        self.assertTrue(injected([dict(name='STOP'),dict(name='CONT')],'stop'))
        for rows in ([dict(name='KILL',error='failed')],[dict(name='KILL',fallback=True)],[dict(name='STOP')],[dict(name='KILL'),dict(name='KILL')]):
            self.assertFalse(injected(rows,'kill'))
if __name__=='__main__':unittest.main()
