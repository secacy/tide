import tempfile
from pathlib import Path
import unittest
from failover_reliability import plan,fingerprint
from reliability_rescope import reduced_schedule
from reliability_reserve import extend
from reliability_finalize import schedule_target
from run import save


class ReserveTests(unittest.TestCase):
    def test_keeps_failed_id_and_uses_first_unused_position_with_new_id(self):
        original=plan();base=reduced_schedule(original,[])
        result,trial,candidate=extend(base,original,'kill-end-034')
        self.assertEqual(result['trials'][:-1],base['trials'])
        self.assertEqual(trial['id'],'kill-end-reserve-001')
        self.assertIn('kill-end-034',{t['id'] for t in result['trials']})
        self.assertEqual(trial['position_fraction'],next(t['position_fraction'] for t in original['trials'] if t['id']==candidate))
        self.assertEqual(len({t['id'] for t in result['trials']}),161)
        self.assertEqual(extend(base,original,'kill-end-034')[0],result)

    def test_offline_verifier_rejects_changed_reserve_or_deleted_failed_point(self):
        with tempfile.TemporaryDirectory() as d:
            p=Path(d);old=plan();base=reduced_schedule(old,[]);new,t,c=extend(base,old,'kill-end-034')
            save(p/'original.json',old);save(p/'base.json',base)
            save(p/'rescope.json',dict(authorized_total=160,per_stratum=20,original_schedule='original.json',original_schedule_sha256=fingerprint(old),new_schedule_sha256=fingerprint(base)))
            note=dict(authorized_extra_trials=1,target_actual_faults=160,base_schedule='base.json',base_sha256=fingerprint(base),new_sha256=fingerprint(new),failed_id='kill-end-034',reserve_id=t['id'],candidate_original_id=c)
            save(p/'reserve.json',note);self.assertEqual(schedule_target(p,new),(160,20))
            new['trials'][-1]['position_fraction']=.5;note['new_sha256']=fingerprint(new);save(p/'reserve.json',note)
            with self.assertRaisesRegex(ValueError,'deterministic'):schedule_target(p,new)
            (p/'reserve.json').unlink()
            with self.assertRaises(ValueError):schedule_target(p,new)


if __name__=='__main__':unittest.main()
