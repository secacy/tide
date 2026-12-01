import unittest
from reliability_interrupted import mark_interrupted
from reliability_continue import pending


class InterruptedTests(unittest.TestCase):
    def test_keeps_old_ledger_and_never_retries_interrupted_name(self):
        old=[dict(name='a-fault',id='a',baseline=False,state='attempting'),dict(name='a-control',id='a',baseline=True,state='finished')]
        new=mark_interrupted(old,dict(name='a-fault',state='attempting'))
        self.assertEqual(old[0]['state'],'attempting')
        self.assertEqual(new[0]['state'],'interrupted')
        self.assertNotIn('driver_exit',new[0])
        self.assertEqual(new[1],old[1])
        self.assertEqual(pending(dict(trials=[dict(id='a'),dict(id='b')]),new),{'b-fault','b-control'})

    def test_completed_or_ambiguous_attempt_not_rewritten(self):
        for ledger in ([],[dict(name='a',state='finished')],[dict(name='a',state='attempting')]*2):
            with self.assertRaises(ValueError):mark_interrupted(ledger,dict(name='a',state='attempting'))


if __name__=='__main__':unittest.main()
