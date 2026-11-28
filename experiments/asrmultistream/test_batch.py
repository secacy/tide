import copy
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from batch_analysis import reconcile_original
from batch_verify import compare_stream, config, groups, plan, verify_rounds


class BatchIsolationTests(unittest.TestCase):
    def test_legacy_numeric_histogram_keys_reconcile_after_json_roundtrip(self):
        raw={'cases':{'legacy':{'batch_sizes':{1:2,3:4}}}}
        with tempfile.TemporaryDirectory() as temporary:
            root=Path(temporary)
            (root/'verified.json').write_text(json.dumps(raw))
            with patch('batch_analysis.verify',return_value=raw):
                self.assertEqual(reconcile_original(root)['cases']['legacy']['batch_sizes'],{'1':2,'3':4})
            with patch('batch_analysis.verify',return_value={'cases':{}}),self.assertRaises(ValueError):
                reconcile_original(root)

    def test_fixed_plan_is_twenty_slots_with_reversed_second_round(self):
        rows=plan()
        self.assertEqual(len(rows),20)
        self.assertEqual([r['mode'] for r in rows[:10]],list(reversed([r['mode'] for r in rows[10:]])))
        self.assertEqual(len({r['name'] for r in rows}),20)

    def test_mode_contract_keeps_audio_identity_and_limits_separate(self):
        self.assertEqual(config('batch1')['limit'],1)
        self.assertEqual(config('batch2')['limit'],2)
        self.assertEqual(config('batch4_reverse')['inputs'],['0','1','silence','0'])
        self.assertTrue(config('batch4_reverse')['reverse'])
        self.assertEqual(config('batch4_identical')['inputs'],['0']*4)
        self.assertTrue(config('serial_cancel')['cancel'])
        with self.assertRaises(ValueError):config('legacy_batch')

    def fixture(self):
        def call(kind,ids,ready=None):
            value={'kind':kind,'ids':ids,'Tick':0,'Round':0}
            if ready is not None:value['ready']=ready
            return value
        rounds=[{'Tick':0,'Round':0,'IDs':['0','1','2']}]
        calls=[call('ready',[sid],True) for sid in ['0','1','2']]+[call('decode_batch',['0','1']),call('decode_batch',['2'])]
        return rounds,calls

    def test_one_step_per_ready_member_and_short_last_batch(self):
        rounds,calls=self.fixture()
        verify_rounds(rounds,calls,config('batch2'),{(0,0):{'0','1','2'}})
        self.assertEqual(groups(['0','1','2'],2,True),[['2','1'],['0']])
        self.assertEqual(groups([],4,False),[])

    def test_missing_or_repeated_member_and_changed_order_are_rejected(self):
        for member in [['0'],['0','0'],['1','0']]:
            rounds,calls=self.fixture();calls[-2]['ids']=member
            with self.subTest(member=member),self.assertRaises(ValueError):verify_rounds(rounds,calls,config('batch2'))

    def test_ready_cannot_be_added_after_decode_begins(self):
        rounds,calls=self.fixture()
        calls.insert(3,calls.pop(2))
        with self.assertRaisesRegex(ValueError,'mid-round'):verify_rounds(rounds,calls,config('batch2'))

    def test_false_ready_and_omitted_active_stream_are_rejected(self):
        rounds,calls=self.fixture();calls[0]['ready']=False
        with self.assertRaisesRegex(ValueError,'ready set'):verify_rounds(rounds,calls,config('batch2'))
        rounds,calls=self.fixture()
        with self.assertRaisesRegex(ValueError,'active'):verify_rounds(rounds,calls,config('batch2'),{(0,0):{'0','1','2','3'}})

    def test_unrecorded_and_duplicate_rounds_are_rejected(self):
        rounds,calls=self.fixture()
        with self.assertRaisesRegex(ValueError,'duplicate'):verify_rounds(rounds+rounds,calls,config('batch2'))
        calls[0]['Round']=1
        with self.assertRaises(ValueError):verify_rounds(rounds,calls,config('batch2'))

    def stream(self):
        return {'Snapshots':[{'Samples':89600,'Step':18,'Finished':False,'Text':'original','Tokens':['original'],
                              'Times':[5.1],'Members':['0'],'Tick':55,'Round':0}],
                'Ticks':[{'Text':'original'}]}

    def test_matching_text_does_not_hide_token_or_timestamp_difference(self):
        a=self.stream();b=copy.deepcopy(a);a['Snapshots'][0]['Times']=[5.2]
        result=compare_stream(a,b)
        self.assertTrue(result['final_equal']);self.assertTrue(result['step_text_equal'])
        self.assertFalse(result['timestamps_equal']);self.assertEqual(result['first_difference']['samples'],89600)
        self.assertFalse(result['first_difference']['finished'])

    def test_late_final_equality_does_not_hide_early_text_difference(self):
        a=self.stream();b=copy.deepcopy(a);a['Snapshots'][0]['Text']='different'
        result=compare_stream(a,b)
        self.assertTrue(result['final_equal']);self.assertFalse(result['step_text_equal'])
        self.assertEqual(result['first_difference']['reference_text'],'original')

    def test_timing_or_membership_changes_do_not_invalidate_same_stream_state(self):
        a=self.stream();b=copy.deepcopy(a)
        a['Snapshots'][0].update(Members=['2','0'],Tick=99,Round=3)
        result=compare_stream(a,b)
        self.assertTrue(result['contexts_equal']);self.assertIsNone(result['first_difference'])
        a['Snapshots'][0]['Finished']=True
        self.assertFalse(compare_stream(a,b)['contexts_equal'])

    def test_step_count_difference_is_explicit(self):
        a=self.stream();b=copy.deepcopy(a);a['Snapshots'].append(copy.deepcopy(a['Snapshots'][0]))
        result=compare_stream(a,b)
        self.assertFalse(result['contexts_equal']);self.assertEqual(result['first_difference'],{'length_mismatch':[2,1]})


if __name__=='__main__':unittest.main()
