import json
from pathlib import Path
import tempfile
import unittest
from evaluation_analysis import event_bracket,stage_analysis

class EvaluationStageTests(unittest.TestCase):
    def test_parent_bracket_preserves_sampling_uncertainty(self):
        event=dict(stream_id=7,attempt=1,kind='replay.detected')
        rows=[dict(begin_ns=100,end_ns=110,state={'evaluation':{'events':None,'dropped':0}}),
              dict(begin_ns=200,end_ns=210,state={'evaluation':{'events':[event],'dropped':0}})]
        self.assertEqual(event_bracket(rows,7,1,'replay.detected',dict(begin_ns=150,end_ns=160)),[0,60/1e9])
        rows[1]['state']['evaluation']['dropped']=1
        with self.assertRaises(ValueError):event_bracket(rows,7,1,'replay.detected',dict(begin_ns=150,end_ns=160))

    def fixture(self,root):
        (root/'gateway').mkdir()
        bindings=[dict(worker=i%6,rpc=i//6+1,phase='formal',variant=i,ready=True,terminal=False) for i in range(10)]
        events=[]
        for i,b in enumerate(bindings):
            for j,kind in enumerate(['replay.selected','replay.rpc_bound','replay.ready']):
                events.append(dict(kind=kind,at_ns=i*10+j,stream_id=i+1,attempt=1,worker_id=str(b['worker']),rpc=b['rpc'] if kind=='replay.rpc_bound' else 0,offset=0))
        original=list(events)
        for i in (0,6):events.append(dict(kind='replay.detected',at_ns=200+i,stream_id=i+1,attempt=1,worker_id='0',rpc=0,offset=0))
        rows=[dict(variant=i,client={'Completed':False},failure_code='migration_exhausted',messages=[dict(seq='1',text='a',isFinal=False,inputAnchor={'endOffset':'320000'}),dict(seq='2',text='ab',isFinal=False,inputAnchor={'endOffset':'323200'})],arrival_ns=[50,250]) for i in range(10)]
        data={'run.json':dict(plan=dict(window='mid',fault='kill',evaluation=dict(baseline=False,sessions=10,position_fraction=.4)),injection_status=dict(gateway={'ActiveSessions':10},bindings=bindings)),
              'signals.json':[dict(name='KILL',begin_ns=150,end_ns=160)],
              'states.json':[dict(begin_ns=100,end_ns=110,state={'evaluation':dict(events=original,dropped=0)}),dict(begin_ns=200,end_ns=210,state={'evaluation':dict(events=events,dropped=0)})],
              'phases.json':[dict(name='formal',rows=rows)],'gateway/bindings.json':bindings,
              'gateway/gate.json':None,'gateway/evaluation-events.json':dict(events=events,dropped=0)}
        for name,value in data.items():(root/name).write_text(json.dumps(value))
        return data

    def test_join_does_not_claim_missing_target_was_ready(self):
        with tempfile.TemporaryDirectory() as d:
            p=Path(d);self.fixture(p);result=stage_analysis(p)
            self.assertTrue(result['window_matched']);self.assertEqual([v['variant'] for v in result['victims']],[0,6])
            self.assertTrue(all(v['replacements']==0 and 'ready_seconds_interval' not in v for v in result['victims']))

    def test_missing_binding_or_causal_order_rejected(self):
        for mode in ('binding','order','budget'):
            with tempfile.TemporaryDirectory() as d:
                p=Path(d);data=self.fixture(p);capture=data['gateway/evaluation-events.json']
                if mode=='binding':capture['events'][1]['rpc']=99
                elif mode=='order':capture['events'][2]['at_ns']=0
                else:capture['dropped']=1
                (p/'gateway/evaluation-events.json').write_text(json.dumps(capture))
                with self.assertRaises(ValueError):stage_analysis(p)

    def test_resume_window_requires_actual_handshake_to_contain_signal(self):
        with tempfile.TemporaryDirectory() as d:
            p=Path(d);data=self.fixture(p);data['run.json']['plan']['window']='resume'
            (p/'run.json').write_text(json.dumps(data['run.json']))
            proxy=dict(same_identity=True,resume_generation=2,initial_generation=1,resume_gate_begin_ns=140,resume_gate_end_ns=170)
            (p/'proxy.json').write_text(json.dumps(proxy));self.assertTrue(stage_analysis(p)['window_matched'])
            proxy['resume_gate_end_ns']=155;(p/'proxy.json').write_text(json.dumps(proxy));self.assertFalse(stage_analysis(p)['window_matched'])

if __name__=='__main__':unittest.main()

class MatchedContractTests(unittest.TestCase):
    def test_mismatched_control_is_rejected_before_reading_samples(self):
        from evaluation_analysis import matched_healthy
        with tempfile.TemporaryDirectory() as d:
            root=Path(d)
            for name,baseline,fraction in (('fault',False,.4),('control',True,.5)):
                p=root/name;p.mkdir()
                run=dict(profile='p',plan=dict(workers=6,enabled=True,window='mid',fault='kill',observe_commands=True,observe_pacing=True,evaluation=dict(sessions=10,position_fraction=fraction,baseline=baseline)))
                (p/'run.json').write_text(json.dumps(run))
            with self.assertRaisesRegex(ValueError,'unmatched comparison contract'):matched_healthy(root,'fault','control')
