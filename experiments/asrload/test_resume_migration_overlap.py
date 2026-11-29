import copy
import unittest
from resume_migration_overlap import plans,proof

class OverlapProofTests(unittest.TestCase):
    def fixture(self):
        proxy=dict(dropped=0,events=[],same_identity=True,initial_generation=1,resume_generation=2,cut_ns=100,ready_ns=200,ready_write_begin_ns=200,ready_write_end_ns=220,witness_ns=210,witness_kind='audio',permit_ns=180,release_begin_ns=230,release_end_ns=250,release_error=False)
        entries=[dict(Worker=i,RPC=2,BeginNS=10,EndNS=50,Delivered=True,Error='') for i in [4,5]]
        gate=dict(Entries=entries,Events=[dict(kind='release',at_ns=40)],Error='',Dropped=0)
        bindings=[dict(worker=i,rpc=2,phase='formal',variant=v) for i,v in [(4,0),(5,6)]]
        return proxy,gate,bindings,dict(begin_ns=100),[0,0.00000001],[0.000001,0.000002],'controlled'
    def test_controlled_causality_without_comparing_process_epochs(self):
        args=self.fixture();r=proof(*args);self.assertTrue(r['valid'],r)
        shifted=copy.deepcopy(args)
        for e in shifted[1]['Entries']:e['BeginNS']+=10**12;e['EndNS']+=10**12
        shifted[1]['Events'][0]['at_ns']+=10**12
        self.assertEqual(proof(*shifted),r)
    def test_ready_write_may_finish_after_client_witness(self):
        args=self.fixture();self.assertTrue(proof(*args)['valid'])
        args[0]['witness_ns']=199;self.assertIn('missing_client_acceptance_witness',proof(*args)['errors'])
    def test_unknown_candidate_bad_release_and_budget_fail(self):
        for key,value in [('same_identity',False),('resume_generation',3),('dropped',1),('release_begin_ns',205),('release_error',True)]:
            args=self.fixture();args[0][key]=value;self.assertFalse(proof(*args)['valid'],key)
        args=self.fixture();args[1]['Entries'][1]['RPC']=3;self.assertIn('gate_not_both_replacements',proof(*args)['errors'])
        args=self.fixture();args[1]['Entries'][0]['EndNS']=2_000_000_000;self.assertIn('hold_not_bounded',proof(*args)['errors'])
    def test_natural_order_classification_is_cohort_only(self):
        args=list(self.fixture());args[-1]='natural';args[1]=None;args[0].update(ready_ns=6_000_000_100,ready_write_begin_ns=6_000_000_100,ready_write_end_ns=6_000_000_300,witness_ns=6_000_000_200)
        self.assertEqual(proof(*args)['order'],'after_all_caught_up')
        args[0]['ready_ns']=200;self.assertIn('short_natural_outage',proof(*args)['errors'])
    def test_fixed_order_keeps_old_failure_independent(self):
        self.assertEqual([p['name'] for p in plans()],['natural-kill','natural-stop','controlled-kill','controlled-stop'])
        self.assertTrue(all(not p.get('observe_commands') and p['window']=='resume' for p in plans()))

if __name__=='__main__':unittest.main()
