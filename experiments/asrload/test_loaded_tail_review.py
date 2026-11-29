import copy
import unittest
from loaded_tail_review import linked_result,intersections

class LoadedTailReviewTests(unittest.TestCase):
    def fixture(self):
        msg={'seq':'1','segmentId':'1','text':'x','isFinal':False,'inputAnchor':{'endOffset':'3200','origin':'AUDIO_CHUNK'}}
        row={'id':'formal-01','variant':1,'messages':[msg],'arrival_ns':[220]}
        records=[{'kind':'diag.source_read','offset':0,'bytes':3200,'start_ns':90,'at_ns':91,'failed':False},
                 {'kind':'client.source_chunk','offset':0,'bytes':3200,'plan_ns':80,'at_ns':92,'failed':False},
                 {'kind':'client.audio_write','offset':0,'bytes':3200,'start_ns':100,'at_ns':110,'failed':False}]
        events=[{'worker':1,'rpc':2,'kind':'send_begin','bytes':3200,'offset':0,'at_ns':9000},
                {'worker':1,'rpc':2,'kind':'send_end','bytes':3200,'offset':0,'at_ns':9005},
                {'worker':1,'rpc':2,'kind':'recv','at_ns':9050,'response':{'segment_id':'1','text':'x','input_anchor':{'end_offset':3200,'origin':1}}}]
        return row,{'records':records,'dropped':0},{'seq':'1','end_offset':'3200','kind':'audio_partial','seconds':1e-7},{'worker':1,'rpc':2},events
    def test_unrelated_epoch_shift_does_not_change_duration_residual(self):
        args=self.fixture();r=linked_result(*args)
        self.assertEqual(r['latency_ns'],100);self.assertEqual(r['callback_after_receive_ns'],20);self.assertEqual(r['outside_gateway_rpc_interval_ns'],50)
        shifted=copy.deepcopy(args)
        for e in shifted[-1]:e['at_ns']+=10**12
        self.assertEqual(linked_result(*shifted),r)
    def test_ambiguous_result_and_wrong_owner_rejected(self):
        args=self.fixture();args[-1].append(copy.deepcopy(args[-1][-1]))
        with self.assertRaisesRegex(ValueError,'ambiguous'):linked_result(*args)
        args=self.fixture();args[3]['rpc']=3
        with self.assertRaisesRegex(ValueError,'ambiguous'):linked_result(*args)
    def test_send_may_overlap_received_response(self):
        args=self.fixture();args[-1][1]['at_ns']=9060
        r=linked_result(*args);self.assertTrue(r['send_overlaps_recv']);self.assertEqual(r['send_return_to_recv_ns'],-10)
    def test_failed_input_and_impossible_causality_rejected(self):
        args=self.fixture();args[1]['records'][-1]['failed']=True
        with self.assertRaisesRegex(ValueError,'failed triggering'):linked_result(*args)
        args=self.fixture();args[-1][-1]['at_ns']=9200
        with self.assertRaisesRegex(ValueError,'causal'):linked_result(*args)
        args=self.fixture();args[0]['arrival_ns']=[197]
        with self.assertRaisesRegex(ValueError,'callback precedes'):linked_result(*args)
    def test_sampling_overlap_does_not_include_touching_intervals(self):
        r=intersections([{'kind':'sample','start_ns':1,'at_ns':5},{'kind':'sample','start_ns':8,'at_ns':11}],5,10)
        self.assertEqual(len(r),1);self.assertEqual(r[0]['overlap_ns'],2)


class SourceValidationTests(unittest.TestCase):
    def test_pinned_archive_and_manifest_both_bind_the_input(self):
        import tempfile,json,tarfile
        from pathlib import Path
        from unittest.mock import patch
        from run import sha
        from loaded_tail_review import validate_source
        with tempfile.TemporaryDirectory() as directory:
            p=Path(directory);root=p/'collection';root.mkdir();(root/'raw').write_bytes(b'raw')
            (root/'manifest.json').write_text(json.dumps({'raw':sha(root/'raw')}));archive=p/'source.tar'
            with tarfile.open(archive,'w') as tf:tf.add(root,arcname='collection')
            with self.assertRaisesRegex(ValueError,'wrong source archive'):validate_source(archive,root)
            with patch('loaded_tail_review.ARCHIVE_SHA',sha(archive)):
                validate_source(archive,root);(root/'raw').write_bytes(b'changed')
                with self.assertRaisesRegex(ValueError,'source manifest mismatch'):validate_source(archive,root)
                (root/'manifest.json').write_text('{}')
                with self.assertRaisesRegex(ValueError,'wrong extracted manifest'):validate_source(archive,root)

if __name__=='__main__':unittest.main()
