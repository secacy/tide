import copy
import hashlib
import unittest

from isolation import fault_windows,match_rpc,pcm_variant,proxy_control_valid,stop_control_valid


class IsolationTests(unittest.TestCase):
    def test_rotated_input_prefix_identifies_canceled_and_complete_rpc(self):
        base=bytes(range(251))*257
        inputs={str(i):pcm_variant(base,i,2) for i in range(9)}
        self.assertEqual(len({p[:3200] for p in inputs.values()}),9)
        for key,pcm in inputs.items():
            for n in (3200,len(pcm)):
                self.assertEqual(match_rpc({'audio_bytes':n,'audio_sha256':hashlib.sha256(pcm[:n]).hexdigest()},inputs),key)
        with self.assertRaises(ValueError):match_rpc({'audio_bytes':0,'audio_sha256':hashlib.sha256(b'').hexdigest()},inputs)
        with self.assertRaises(ValueError):match_rpc({'audio_bytes':3200,'audio_sha256':hashlib.sha256(inputs['0'][:3200]).hexdigest()},{'a':inputs['0'],'b':inputs['0']})

    def test_stop_requires_native_release_after_retention_not_client_return(self):
        ph={'fault_at_ns':1_000_000_000,'client_exited_ns':1_010_000_000,'reusable_ns':11_100_000_000,
            'held':{'snapshot':{'ActiveSessions':8},'leases':0},'held_native':8,
            'released':{'snapshot':{'ActiveSessions':7},'leases':1},'released_native':7}
        self.assertTrue(stop_control_valid(ph))
        for change in ('native','early','held','late'):
            bad=copy.deepcopy(ph)
            if change=='native':bad['released_native']=8
            elif change=='early':bad['reusable_ns']=1_100_000_000
            elif change=='held':bad['held']['leases']=1
            else:bad['reusable_ns']=15_000_000_000
            self.assertFalse(stop_control_valid(bad),change)

    def test_proxy_ready_does_not_prove_new_audio_result(self):
        p={'Connections':2,'Refused':5,'CutAt':1_000_000_000,'ReadyAt':3_500_000_000,'FreshResultAt':3_700_000_000}
        self.assertTrue(proxy_control_valid(p))
        p['FreshResultAt']=0;self.assertFalse(proxy_control_valid(p))
        p['FreshResultAt']=3_700_000_000;p['ReadyAt']=2_500_000_000;self.assertFalse(proxy_control_valid(p))

    def test_fault_centered_windows_keep_short_latency_violation(self):
        at=10_000_000_000
        row={'arrivals':[{'seq':1,'at_ns':at-1},{'seq':2,'at_ns':at},{'seq':3,'at_ns':at+5_000_000_000}],
             'client':{'ResultLatencies':{'samples':[{'seq':str(i),'kind':'audio_partial','status':'measured','seconds':s} for i,s in enumerate((.05,.12,.06),1)]}}}
        result=fault_windows([row],at)
        self.assertTrue(result['before']['passed']);self.assertFalse(result['during']['passed']);self.assertTrue(result['after']['passed'])
        self.assertEqual(result['during']['partial']['count'],1)
        row['arrivals']=[];self.assertFalse(fault_windows([row],at)['during']['passed'])
