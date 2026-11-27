import copy
import hashlib
import json
from pathlib import Path
import tempfile
import unittest

from isolation import fault_windows,match_rpc,pcm_variant,proxy_control_valid,stop_control_valid,recovery_timeline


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

    def test_replay_does_not_overwrite_initial_write_time_or_denominator(self):
        events=[]
        for i in range(10):
            plan=i*100_000_000;offset=i*3200
            for kind,start,at in (('diag.source_read',plan+1,plan+2),('client.source_chunk',0,plan+3),('client.audio_write',plan+5,plan+6)):
                events.append({'kind':kind,'offset':offset,'bytes':3200,'start_ns':start,'at_ns':at,'plan_ns':plan,'failed':False})
        replay=dict(events[2],start_ns=2_000_000_000,at_ns=2_000_000_100);events.append(replay)
        case={'id':'x','seconds':1,'client':{'Timings':{'MaxAudioWriteLag':5}}}
        with tempfile.TemporaryDirectory() as d:
            p=Path(d)/'trace.json';p.write_text(json.dumps({'epoch':'x','dropped':0,'records':events}))
            result=recovery_timeline(p,case)
            self.assertTrue(result['valid'],result['errors']);self.assertEqual(result['replayed_audio_writes'],1);self.assertEqual(result['max_lag_ns'],5)
            self.assertEqual(len(json.loads(p.read_text())['records']),31)
