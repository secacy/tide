import json
from pathlib import Path
import tempfile
import unittest
from pacing_analysis import decompose,timeline

class PacingTests(unittest.TestCase):
    def test_read_delay_and_queue_delay_are_not_write_duration(self):
        read={'start_ns':100,'at_ns':175};source={'plan_ns':100,'at_ns':177};write={'start_ns':180,'at_ns':182,'offset':0,'bytes':3200}
        d=decompose(read,source,write);self.assertEqual(d['write_lag_ns'],80);self.assertEqual(d['read_ns'],75);self.assertEqual(d['after_read_to_write_ns'],5);self.assertEqual(d['write_call_ns'],2)
        read={'start_ns':160,'at_ns':161};d=decompose(read,source,write);self.assertEqual(d['before_read_ns'],60)
    def test_missing_dropped_and_metric_mismatch_invalidate(self):
        with tempfile.TemporaryDirectory() as directory:
            p=Path(directory)/'events.json';p.write_text(json.dumps({'epoch':'x','dropped':1,'records':[]}))
            case={'id':'x','seconds':1,'client':{'Timings':{'MaxAudioWriteLag':75}}}
            r=timeline(p,case,True);self.assertFalse(r['valid']);self.assertIn('missing_event',r['errors']);self.assertIn('event_budget_exhausted',r['errors']);self.assertIn('production_lag_mismatch',r['errors'])

class RuntimeAlignmentTests(unittest.TestCase):
    def test_parser_uses_current_go_debug_mode_and_propagates_stderr(self):
        import subprocess
        from unittest.mock import patch
        from pacing_runtime import parse_trace
        with tempfile.TemporaryDirectory() as directory:
            p=Path(directory)/'parsed'
            with patch('pacing_runtime.subprocess.run') as run:
                parse_trace('go-trace','raw.trace',p)
                self.assertEqual(run.call_args.args[0],['go-trace','-d=parsed','raw.trace'])
                self.assertTrue(run.call_args.kwargs['check'])
            failure=subprocess.CalledProcessError(1,['go-trace'],stderr=b'invalid trace')
            with patch('pacing_runtime.subprocess.run',side_effect=failure),self.assertRaises(subprocess.CalledProcessError) as caught:
                parse_trace('go-trace','raw.trace',p)
            self.assertEqual(caught.exception.stderr,b'invalid trace')

    def test_same_process_alignment_and_overlap_do_not_erase_read_cost(self):
        from pacing_runtime import inspect
        with tempfile.TemporaryDirectory() as directory:
            p=Path(directory)/'trace.txt'
            p.write_text('M=1 P=0 G=7 Log Time=1100000000 Task=1 Category="pacing.anchor" Message="case=x elapsed_ns=100000000"\n'
                'M=1 P=0 G=8 RangeBegin Time=1210000000 Name="stop-the-world (GC mark termination)" Scope=Goroutine(8)\n'
                'M=1 P=0 G=8 RangeEnd Time=1220000000 Name="stop-the-world (GC mark termination)" Scope=Goroutine(8)\n'
                'M=1 P=0 G=9 Log Time=1310000000 Task=1 Category="pacing.write" Message="case=x offset=0 start_ns=300000000 end_ns=310000000"\n')
            chunk={'offset':0,'plan_ns':200000000,'read_start_ns':201000000,'read_end_ns':276000000,'write_start_ns':300000000,'write_end_ns':310000000,'write_lag_ns':100000000,'before_read_ns':1000000,'read_ns':75000000,'after_read_to_write_ns':24000000,'write_call_ns':10000000}
            result=inspect(p,{'cases':[{'id':'x','late_chunks':[chunk]}]})
            self.assertTrue(result['valid_alignment']);self.assertEqual(result['trace_minus_process_epoch_ns'],1000000000)
            self.assertEqual(result['late_chunks'][0]['stw_overlap_ns'],10000000)
            self.assertEqual(result['late_chunks'][0]['read_ns'],75000000)
            outside=dict(chunk,plan_ns=1,write_start_ns=2)
            result=inspect(p,{'cases':[{'id':'x','late_chunks':[outside]}]})
            self.assertEqual(result['late_chunks'],[])
            self.assertEqual(result['uncovered_late_chunks'],[{'case':'x','offset':0}])

    def test_source_waiting_and_runnable_are_distinct_from_writer(self):
        from pacing_runtime import inspect
        with tempfile.TemporaryDirectory() as directory:
            p=Path(directory)/'trace.txt'
            p.write_text('M=1 P=0 G=7 Log Time=1100000000 Category="pacing.anchor" Message="case=x elapsed_ns=100000000"\n'
                'M=1 P=0 G=8 StateTransition Time=1200000000 GoID=8 Running->Waiting Reason="select"\n'
                'TransitionStack=\n\tcollectV2Audio @ 0x1\n\t\t/source/internal/wsclient/io_v2.go:78\n'
                'M=1 P=0 G=8 StateTransition Time=1250000000 GoID=8 Waiting->Runnable Reason=""\n'
                'M=1 P=0 G=8 StateTransition Time=1260000000 GoID=8 Runnable->Running Reason=""\n'
                'M=1 P=0 G=8 Log Time=1262000000 Category="pacing.read" Message="case=x offset=0 start_ns=260000000 end_ns=261000000"\n'
                'M=1 P=0 G=9 Log Time=1270000000 Category="pacing.write" Message="case=x offset=0 start_ns=262000000 end_ns=263000000"\n')
            chunk={'offset':0,'plan_ns':200000000,'read_start_ns':260000000,'read_end_ns':261000000,'write_start_ns':262000000,'write_end_ns':263000000,'write_lag_ns':62000000,'before_read_ns':60000000,'read_ns':1000000,'after_read_to_write_ns':1000000,'write_call_ns':1000000}
            r=inspect(p,{'cases':[{'id':'x','late_chunks':[chunk]}]})['late_chunks'][0]
            self.assertEqual(r['runtime_read_log']['source_goroutine'],8);self.assertEqual(r['runtime_write_log']['writer_goroutine'],9)
            self.assertTrue(r['read_log_matches_timeline'])
            self.assertIn('io_v2.go:78',r['source_intervals_near_lag'][0]['stack'][0])
            self.assertEqual([(s['state'],s['before_read_overlap_ns']) for s in r['source_intervals_near_lag']],[('Waiting',50000000),('Runnable',10000000)])

class HeartbeatTests(unittest.TestCase):
    def test_gaps_clock_drift_and_process_identity(self):
        from pacing_runtime import inspect_heartbeats
        with tempfile.TemporaryDirectory() as directory:
            r=Path(directory);(r/'client-meta.json').write_text(json.dumps({'pid':7}))
            def beats(role,pid,epoch,drift=0):
                data={'pid':pid,'epoch_wall_ns':epoch,'limit':32768,'points':[{'elapsed_ns':n,'wall_ns':epoch+n+drift} for n in (1000000,100000000)]}
                (r/(role+'-beats.json')).write_text(json.dumps(data))
            beats('client',7,1000000000);beats('peer',8,1000000000)
            phases=[{'cases':[{'id':'x','late_chunks':[{'offset':0,'plan_ns':2000000,'read_start_ns':60000000,'before_read_ns':58000000}]}]}]
            result=inspect_heartbeats(r,phases);self.assertTrue(result['valid']);self.assertEqual(len(result['late_chunks'][0]['heartbeats']['peer']['overlapping_gaps']),1)
            beats('peer',7,1000000000,6000000)
            result=inspect_heartbeats(r,phases);self.assertFalse(result['valid']);self.assertIn('wall_step:peer',result['errors']);self.assertIn('heartbeat_process_identity',result['errors'])
            self.assertFalse(result['late_chunks'][0]['heartbeats']['client']['wall_alignment_eligible'])

    def test_local_bracketing_handles_smooth_clock_slew(self):
        from pacing_runtime import wall_at_elapsed
        points=[{'elapsed_ns':0,'wall_ns':1000000000},{'elapsed_ns':1000000000,'wall_ns':2000010000}]
        self.assertEqual(wall_at_elapsed(points,500000000),1500005000)
        self.assertIsNone(wall_at_elapsed(points,1000000001))
