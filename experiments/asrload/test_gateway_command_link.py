import copy
import unittest

from command_chain import link_case
from gateway_command_link import bridge_client,origin_kind
import test_command_chain


class GatewayCommandLinkTests(unittest.TestCase):
    def fixture(self):
        client,worker,reference,pcm,_=test_command_chain.CommandChainTests().fixture()
        message={'seq':'1','segmentId':'1','text':'x','isFinal':False,'inputAnchor':{'endOffset':'3200','origin':'AUDIO_CHUNK'}}
        row={'messages':[message],'arrivals':[{'seq':1,'at_ns':200}],'client':{'Completed':True}}
        def event(kind,start,at,offset=0):return {'kind':kind,'offset':offset,'bytes':3200,'start_ns':start,'at_ns':at,'plan_ns':5,'failed':False}
        timeline={'dropped':0,'records':[event('diag.source_read',1,2),event('client.source_chunk',0,3),event('client.audio_write',5,6),event('client.audio_write',300,301),event('client.end_write',175,176,3200)]}
        return row,timeline,worker,reference,pcm

    def test_gateway_bridge_preserves_initial_write_after_replay(self):
        row,timeline,worker,ref,pcm=self.fixture()
        client=bridge_client(row,timeline,0,worker['id'])
        self.assertEqual(len(client['Writes']),1);self.assertEqual(client['Writes'][0]['Start'],5);self.assertEqual(client['EndStart'],175)
        linked=link_case(client,worker,ref,pcm,True)
        self.assertTrue(linked['valid'],linked['errors']);r=linked['results'][0]
        self.assertAlmostEqual(r['queue_seconds'],51e-9);self.assertAlmostEqual(r['execution_seconds'],32e-9)
        self.assertAlmostEqual(r['outside_worker_pre_send_seconds'],95e-9) # Send return overlaps client receive.

    def test_mismatched_native_anchor_and_truncated_events_fail_linkage(self):
        row,timeline,worker,ref,pcm=self.fixture();worker=copy.deepcopy(worker)
        worker['events'][-2]['Offset']=3199
        linked=link_case(bridge_client(row,timeline,0,worker['id']),worker,ref,pcm,True)
        self.assertFalse(linked['valid']);self.assertIn('result_anchor_mismatch',linked['errors'])
        timeline['dropped']=1
        with self.assertRaises(ValueError):bridge_client(row,timeline,0,worker['id'])

    def test_flush_partials_are_separate_from_ordinary_partials(self):
        self.assertEqual(origin_kind('AUDIO_CHUNK',False),'audio_partial')
        self.assertEqual(origin_kind('SEGMENT_END',False),'segment_partial')
        self.assertEqual(origin_kind('SEGMENT_END',True),'segment_final')
        self.assertEqual(origin_kind('INPUT_END',True),'input_end_final')
        with self.assertRaises(KeyError):origin_kind('UNKNOWN',False)
