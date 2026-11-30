import unittest
from collections import Counter
from pathlib import Path
import tempfile
from failover_reliability import plan
from failover_reliability import fingerprint
from reliability_rescope import reduced_schedule
from reliability_finalize import schedule_target
from run import save


class RescopeTests(unittest.TestCase):
    def test_balanced_deterministic_subset_preserves_trials_and_pair_order(self):
        old=plan();ledger=[dict(name=t['id']+'-fault',id=t['id'],baseline=False,state='finished') for t in old['trials'][:48]]
        new=reduced_schedule(old,ledger)
        self.assertEqual(new,reduced_schedule(old,ledger))
        self.assertEqual(Counter((t['fault'],t['window']) for t in new['trials']),{(f,w):20 for f in ('kill','stop') for w in ('mid','boundary','end','resume')})
        for t in new['trials']:
            self.assertEqual(t,old['trials'][new['source_order'][t['id']]])
        self.assertEqual(old,plan())

    def test_cannot_drop_failed_or_uncertain_attempt(self):
        old=plan();t=old['trials'][-1]
        for state in ('finished','attempting'):
            with self.assertRaisesRegex(ValueError,'unknown attempt'):
                reduced_schedule(old,[dict(name=t['id']+'-fault',id=t['id'],baseline=False,state=state,driver_exit=1)])

    def test_unapproved_budget_rejected(self):
        with self.assertRaisesRegex(ValueError,'authorized'):reduced_schedule(plan(),[],10)

    def test_offline_verifier_requires_original_subset_and_authorization(self):
        with tempfile.TemporaryDirectory() as d:
            root=Path(d);old=plan();new=reduced_schedule(old,[])
            save(root/'original.json',old)
            note=dict(authorized_total=160,per_stratum=20,original_schedule='original.json',
                      original_schedule_sha256=fingerprint(old),new_schedule_sha256=fingerprint(new))
            save(root/'rescope.json',note)
            self.assertEqual(schedule_target(root,new),(160,20))
            # A different balanced selection is still forbidden, even if rehashed.
            swapped=dict(new,trials=list(new['trials']))
            swapped['trials'][0]=old['trials'][-1]
            note['new_schedule_sha256']=fingerprint(swapped);save(root/'rescope.json',note)
            with self.assertRaisesRegex(ValueError,'outcome-independent'):schedule_target(root,swapped)
            (root/'rescope.json').unlink()
            with self.assertRaisesRegex(ValueError,'balanced'):schedule_target(root,new)


if __name__=='__main__':unittest.main()
