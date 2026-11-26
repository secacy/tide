import copy
import hashlib
import unittest
from command_chain import link_case


class CommandChainTests(unittest.TestCase):
    def fixture(self):
        pcm=bytes(3200)
        client={'ID':'formal-000','Worker':0,'Error':'','SendError':'','EOF':True,'EndStart':175,
                'Writes':[{'Offset':0,'Start':5,'End':6,'Plan':5}],
                'Results':[{'Seq':1,'Offset':3200,'Origin':'AUDIO_CHUNK','Final':False,'Segment':'1','Text':'x','At':200}]}
        def cmd(i,name,begin,run,at):return {'kind':'command','name':name,'Session':7,'Command':i,'Begin':begin,'Run':run,'At':at,'Failed':False,'Skipped':False}
        events=[{'kind':'audio','Offset':3200,'Bytes':3200,'At':10},cmd(1,'accept',12,22,32),cmd(2,'ready',35,50,52),cmd(3,'decode_snapshot',54,80,100),
                {'kind':'send','Begin':110,'At':250,'Offset':3200,'Seq':1,'Origin':'AUDIO_CHUNK','Final':False,'Failed':False},
                {'kind':'eof','Offset':3200,'At':260}]
        trace={'id':client['ID'],'events':events,'dropped':0,'terminal':'OK','eof':True,'received_bytes':3200,'sha256':hashlib.sha256(pcm).hexdigest()}
        return client,trace,[{'segmentId':'1','text':'x','isFinal':False}],pcm,cmd

    def test_exact_prefix_and_overlapping_send_are_not_double_subtracted(self):
        client,trace,ref,pcm,_=self.fixture();out=link_case(client,trace,ref,pcm,True)
        self.assertTrue(out['valid'],out['errors']);r=out['results'][0]
        self.assertAlmostEqual(r['queue_seconds'],51e-9);self.assertAlmostEqual(r['execution_seconds'],32e-9)
        self.assertAlmostEqual(r['worker_other_seconds'],17e-9);self.assertAlmostEqual(r['outside_worker_pre_send_seconds'],95e-9)
        self.assertEqual(r['commands'],['accept','ready','decode_snapshot']) # Cached Result creates no invented command.

    def test_input_end_uses_eof_and_segment_end_uses_audio(self):
        client,trace,ref,pcm,cmd=self.fixture()
        trace['events'][-2]['At']=115;trace['events'][-1]['At']=180
        trace['events'] += [cmd(4,'finish',181,182,183),cmd(5,'ready',184,185,186),cmd(6,'result',188,189,190)]
        send={'kind':'send','Begin':200,'At':210,'Offset':3200,'Seq':2,'Origin':'INPUT_END','Final':True,'Failed':False};trace['events'].append(send)
        client['Results'].append({'Seq':2,'Offset':3200,'Origin':'INPUT_END','Final':True,'Segment':'1','Text':'x','At':300});ref.append({'segmentId':'1','text':'x','isFinal':True})
        out=link_case(client,trace,ref,pcm,True);self.assertTrue(out['valid'],out['errors']);self.assertEqual(out['results'][1]['command_ids'],[4,5,6])
        self.assertAlmostEqual(out['results'][1]['worker_pre_send_seconds'],20e-9)
        send['Origin']='SEGMENT_END';client['Results'][1]['Origin']='SEGMENT_END'
        out=link_case(client,trace,ref,pcm,True);self.assertTrue(out['valid'],out['errors']);self.assertEqual(out['results'][1]['command_ids'],[1,2,3,4,5,6])

    def test_bad_identity_drop_and_skipped_command_invalidate(self):
        client,trace,ref,pcm,_=self.fixture();trace=copy.deepcopy(trace);trace['dropped']=1;trace['id']='other'
        trace['events'][1]['Skipped']=True;trace['events'][1]['Run']=0
        out=link_case(client,trace,ref,pcm,True);self.assertFalse(out['valid']);self.assertIn('invalid_command',out['errors']);self.assertIn('rpc_identity_or_terminal',out['errors'])

    def test_fused_input_wait_is_not_lost_or_counted_as_separate_ready(self):
        client,trace,ref,pcm,_=self.fixture()
        trace['events'][1]['name']='accept_ready'
        trace['events']=[e for e in trace['events'] if not(e['kind']=='command' and e['name']=='ready')]
        out=link_case(client,trace,ref,pcm,True);self.assertTrue(out['valid'],out['errors']);r=out['results'][0]
        self.assertAlmostEqual(r['accept_queue_seconds'],10e-9);self.assertEqual(r['ready_queue_seconds'],0)
        self.assertEqual(out['command_counts'],{'accept_ready':1,'decode_snapshot':1})

class FusionComparisonTests(unittest.TestCase):
    def points(self):
        from fusion import ORDER
        points={}
        for name,fused in ORDER:
            q={'p50':.05,'p95':.08 if not fused else .06,'p99':.09,'max':.1}
            c={'accept_ready':1600,'ready':528,'decode_snapshot':520,'finish':8,'result':8,'release_segment':8} if fused else {'accept':1600,'ready':2128,'decode_snapshot':520,'finish':8,'result':8,'release_segment':8}
            points[name]={'formal_command_counts':c,'fuse_accept_ready':fused,'valid':True,'pacing_valid':True,'response_slo_passed':True,'distributions':{k:{'end_to_end_seconds':q} for k in ('partial','segment_end_final')}}
        return points

    def test_pair_direction_and_invalid_load_are_preserved(self):
        from fusion import compare
        p=self.points();p['on-2']['pacing_valid']=False;p['off-1']['response_slo_passed']=False
        result=compare(p);a,b=result['pairs']
        self.assertTrue(a['eligible_for_performance_comparison']);self.assertFalse(a['both_response_slos_passed'])
        self.assertAlmostEqual(a['end_to_end']['partial']['p95']['reduction_fraction'],.25)
        self.assertFalse(b['eligible_for_performance_comparison'])

    def test_incomplete_order_bad_mode_or_command_mechanism(self):
        from fusion import compare
        p=self.points();del p['off-2']
        with self.assertRaises(ValueError):compare(p)
        p=self.points();p['on-1']['fuse_accept_ready']=False
        with self.assertRaises(ValueError):compare(p)
        p=self.points();p['on-1']['formal_command_counts']['ready']=529
        r=compare(p);self.assertFalse(r['mechanism']['on-1']['passed']);self.assertFalse(r['pairs'][0]['eligible_for_performance_comparison'])
