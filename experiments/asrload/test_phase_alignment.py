import copy
import json
from pathlib import Path
import tempfile
import unittest

from phase_alignment import (commands_for_case, cover_queue, first_writes, input_spreads,
                             pending_decode_snapshots, recompute, validate_commands)


def command(cid, begin, run, end, name='decode_snapshot', session=None, worker=0):
    return {'id': cid, 'begin': begin, 'run': run, 'end': end, 'name': name,
            'session': session or cid, 'worker': worker, 'rpc': f'rpc-{session or cid}',
            'epoch': f'worker-{worker}-epoch', 'skipped': False, 'failed': False}


class PhaseAlignmentTests(unittest.TestCase):
    def test_queue_uses_partial_intersections_and_reports_uncovered_time(self):
        a = command(1, 1, 5, 20)
        b = command(2, 21, 22, 25, 'ready')
        current = command(3, 10, 30, 35)
        result = cover_queue(current, [a, b, current], [20, 25, 35])
        self.assertEqual(result, {'queue_ns': 20, 'decode_covered_ns': 10,
                                 'other_covered_ns': 3, 'uncovered_ns': 7, 'blockers': [1, 2]})

    def test_execution_ending_at_enqueue_or_starting_at_run_is_excluded(self):
        a = command(1, 1, 2, 10)
        current = command(2, 10, 30, 40)
        r = cover_queue(current, [a, current], [10, 40])
        self.assertEqual(r['decode_covered_ns'], 0)
        self.assertEqual(r['uncovered_ns'], 20)

    def test_pending_snapshot_excludes_future_submissions_and_running_command(self):
        a = command(1, 1, 10, 20)
        b = command(2, 5, 30, 40)
        ready = command(3, 6, 20, 22, 'ready')
        future = command(4, 21, 40, 50)
        validate_commands([a, b, ready, future])
        result = pending_decode_snapshots([a, b, ready, future])
        self.assertEqual(result[1], [2])
        self.assertEqual(result[2], [4])
        self.assertEqual(result[4], [])

    def test_begin_equal_start_is_visible_but_failed_peer_is_not_batch_candidate(self):
        a = command(1, 1, 10, 20)
        b = command(2, 10, 20, 30)
        self.assertEqual(pending_decode_snapshots([a, b])[1], [2])
        b['failed'] = True
        self.assertEqual(pending_decode_snapshots([a, b])[1], [])

    def test_validation_rejects_owner_overlap_epoch_and_identity_errors(self):
        a = command(1, 1, 10, 20)
        cases = []
        cases.append([a, command(2, 2, 15, 25)])
        other = command(2, 2, 20, 25); other['epoch'] = 'different'; cases.append([a, other])
        cases.append([a, copy.deepcopy(a)])
        cases.append([a, command(2, 15, 20, 25, session=1)])
        other = command(2, 21, 22, 23, session=1); other['rpc'] = 'another'; cases.append([a, other])
        other = command(2, 21, 0, 23); cases.append([a, other])
        for rows in cases:
            with self.subTest(rows=rows), self.assertRaises(ValueError):
                validate_commands(rows)

    def test_separate_workers_can_overlap_and_skipped_command_has_no_execution(self):
        a, b = command(1, 1, 10, 20), command(1, 1, 10, 20, worker=1)
        skipped = command(2, 21, 0, 30); skipped['skipped'] = True
        result = validate_commands([a, b, skipped])
        self.assertEqual([len(result[i]) for i in (0, 1)], [1, 1])
        skipped['run'] = 22
        with self.assertRaises(ValueError): validate_commands([a, skipped])

    def test_same_session_cannot_offer_two_pending_commands(self):
        a = command(1, 1, 10, 20)
        b = command(2, 5, 30, 40, session=1)
        with self.assertRaises(ValueError): pending_decode_snapshots([a, b])

    def test_finish_and_new_segment_decode_contexts(self):
        case = {'worker': 0, 'phase': 'baseline', 'id': 'baseline-0', 'rpc_id': 'rpc-1'}
        def cmd(cid, name, at):
            return {'kind':'command', 'name':name, 'Begin':at, 'Run':at+1, 'At':at+2,
                    'Session':1, 'Command':cid, 'Failed':False, 'Skipped':False}
        trace = {'id':'rpc-1', 'epoch':'one', 'dropped':0, 'events':[
            {'kind':'audio', 'At':1, 'Offset':3200}, cmd(1,'decode_snapshot',2),
            cmd(2,'finish',5), cmd(3,'decode_snapshot',8), cmd(4,'start_segment',11),
            {'kind':'audio','At':14,'Offset':6400}, cmd(5,'decode_snapshot',15),
            {'kind':'eof','At':18},cmd(6,'decode_snapshot',19)]}
        rows = [c for c in commands_for_case(case,trace) if c['name']=='decode_snapshot']
        self.assertEqual([c['flush'] for c in rows],[False,True,False,True])
        self.assertEqual([c['offset'] for c in rows],[3200,3200,6400,6400])
        trace['dropped']=1
        with self.assertRaises(ValueError): commands_for_case(case,trace)

    def test_input_spread_requires_common_process_clocks_and_keeps_first_write(self):
        with tempfile.TemporaryDirectory() as temporary:
            root=Path(temporary); (root/'candidate/timeline').mkdir(parents=True)
            members=[]
            for i in range(2):
                case={'id':f'case-{i}'}
                timeline={'epoch':'client-clock','dropped':0,'records':[
                    {'kind':'client.audio_write','offset':0,'start_ns':10+i*2,'bytes':3200,'failed':False},
                    {'kind':'client.audio_write','offset':0,'start_ns':999,'bytes':3200,'failed':False}]}
                (root/f"candidate/timeline/{case['id']}.json").write_text(json.dumps(timeline))
                members.append((case,{'epoch':'worker-clock','events':[{'kind':'audio','Offset':3200,'Bytes':3200,'At':100+i*30}]}))
            summary,rows=input_spreads(members,root)
            self.assertEqual(summary['streams'],2)
            self.assertEqual(rows,[{'offset':0,'write_spread_ns':2,'recv_spread_ns':30}])
            timeline['epoch']='another-client-clock'
            (root/'candidate/timeline/case-1.json').write_text(json.dumps(timeline))
            with self.assertRaises(ValueError): input_spreads(members,root)

    def test_invalid_first_write_and_exhausted_budget_are_not_hidden_by_replay(self):
        trace={'dropped':0,'records':[{'kind':'client.audio_write','offset':0,'failed':True,'bytes':3200},
                                     {'kind':'client.audio_write','offset':0,'failed':False,'bytes':3200}]}
        with self.assertRaises(ValueError): first_writes(trace)
        trace['dropped']=1
        with self.assertRaises(ValueError): first_writes(trace)

    def test_unknown_archive_is_rejected_before_extracting_or_running_anything(self):
        with tempfile.TemporaryDirectory() as temporary:
            path=Path(temporary)/'unknown.tar';path.write_bytes(b'not the pinned evidence')
            with self.assertRaisesRegex(ValueError,'SHA'): recompute(path)


if __name__ == '__main__':
    unittest.main()
