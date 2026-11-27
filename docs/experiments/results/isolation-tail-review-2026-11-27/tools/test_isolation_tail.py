import copy
import unittest

from isolation_tail import wall_ns,calibrate,to_wall,first_events,result_detail,bracket,command_delta,counter_delta


class IsolationTailTests(unittest.TestCase):
    def test_wall_nanoseconds_and_bracketed_clock_interpolation(self):
        self.assertEqual(wall_ns('1970-01-01T08:00:01.123456789+08:00'),1_123_456_789)
        self.assertEqual(wall_ns('1970-01-01T00:00:01Z'),1_000_000_000)
        clock=calibrate([{'mono_ns':0,'wall_ns':1_000_000_000},{'mono_ns':1_000_000_000,'wall_ns':2_000_010_000}])
        self.assertEqual(to_wall(clock,500_000_000),1_500_005_000)
        with self.assertRaises(ValueError):to_wall(clock,-1)
        with self.assertRaises(ValueError):to_wall(clock,1_000_000_001)
        with self.assertRaises(ValueError):calibrate([{'mono_ns':0,'wall_ns':0},{'mono_ns':100,'wall_ns':10_000_000}])

    def test_first_write_timestamp_survives_replay(self):
        trace={'dropped':0,'records':[{'kind':'client.audio_write','offset':0,'start_ns':10},{'kind':'client.audio_write','offset':0,'start_ns':100}]}
        self.assertEqual(first_events(trace)[('client.audio_write',0)]['start_ns'],10)
        trace['records']=[{'kind':'diag.source_read','offset':0}]*2
        with self.assertRaises(ValueError):first_events(trace)

    def test_client_segments_are_on_the_same_event_not_subtracted_from_quantiles(self):
        def event(kind,start,at):return {'kind':kind,'offset':0,'bytes':3200,'plan_ns':90,'start_ns':start,'at_ns':at,'failed':False}
        trace={'dropped':0,'records':[event('diag.source_read',95,96),event('client.source_chunk',0,97),event('client.audio_write',100,103)]}
        row={'id':'stop-005','phase':'stop','variant':5,'arrivals':[{'seq':7,'at_ns':200}]}
        sample={'end_offset':'3200','seq':'7','seconds':100/1e9}
        d=result_detail(row,trace,sample);self.assertEqual(d['latency_ns'],100);self.assertEqual(d['write_return_to_receive_ns'],97)
        self.assertEqual(d['client']['before_read_ns'],5);self.assertEqual(d['client']['read_ns'],1)
        wrong=dict(sample,seconds=150/1e9)
        with self.assertRaises(ValueError):result_detail(row,trace,wrong)

    def test_metric_bracket_includes_full_row_and_padding(self):
        raw=[{'wall_ns':t,'span_ns':100_000} for t in (0,10_000_000,20_000_000)]
        self.assertEqual(bracket(raw,11_000_000,12_000_000),(0,2))
        with self.assertRaises(ValueError):bracket(raw,500_000,1_000_000)

    def test_histogram_interval_counts_are_not_request_durations(self):
        family='tide_asr_executor_execution_seconds'
        def values(count,small,medium,total):
            return {family+'_bucket{command="decode_snapshot",le="0.05"}':small,
                    family+'_bucket{command="decode_snapshot",le="0.1"}':medium,
                    family+'_bucket{command="decode_snapshot",le="+Inf"}':count,
                    family+'_count{command="decode_snapshot"}':count,
                    family+'_sum{command="decode_snapshot"}':total}
        a=values(10,9,10,.2);b=values(13,10,12,.4)
        d=command_delta(a,b,'decode_snapshot','execution');self.assertEqual(d['count'],3);self.assertEqual(d['over_50ms'],2);self.assertEqual(d['over_100ms'],1)
        with self.assertRaises(ValueError):command_delta(b,a,'decode_snapshot','execution')
        with self.assertRaises(ValueError):counter_delta({'cpu':2},{'cpu':1},'cpu')
