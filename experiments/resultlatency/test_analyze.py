import copy
import unittest

from analyze import distribution, reconcile


def fixture():
    case = {"name": "regular-01", "traced": True, "segment_bytes": 0}
    summary = dict(case, realtime=True, input_bytes=640000, final_offset=640000, completed=True,
                   completion_ack_written=True, overflow=False, gateway_active=0, resume_attempts=0,
                   audio_write_samples=200, applied_seq=2,
                   result_latencies={"results_seen": 2, "dropped_results": 0, "dropped_chunks": 0,
                                     "samples": [{"seq": "1", "end_offset": "3200", "kind": "audio_partial", "status": "measured", "seconds": .000008},
                                                 {"seq": "2", "end_offset": "640000", "kind": "input_end_final", "status": "measured", "seconds": .000008}]})
    events = []

    def event(kind, at, start=None, **extra):
        value = {"kind": kind, "at_ns": at, "failed": False, **extra}
        if start is not None:
            value["start_ns"] = start
        events.append(value)

    for i in range(200):
        t, offset = i*100000000, i*3200
        event("client.audio_write", t+1000, t, offset=offset, bytes=3200)
        event("gateway.audio_receive", t+2000, offset=offset, bytes=3200)
        event("gateway.grpc_send", t+3100, t+3000, offset=offset, bytes=3200)
        event("worker.audio_receive", t+4000, offset=offset, bytes=3200)
    end = 20000000000
    event("client.end_write", end+1000, end, offset=640000)
    event("gateway.end_receive", end+2000, offset=640000)
    event("gateway.grpc_close_send", end+3100, end+3000, offset=640000)
    event("worker.end_receive", end+4000, offset=640000)
    for seq, t, offset in [(1, 0, 3200), (2, end, 640000)]:
        event("worker.result_send", t+5100, t+5000, seq=seq, offset=offset)
        event("gateway.result_receive", t+6000, seq=seq, offset=offset)
        event("gateway.result_write", t+7100, t+7000, seq=seq)
        event("client.result_receive", t+8000, seq=seq)
    return summary, events, case


class AnalysisTests(unittest.TestCase):
    def test_quantiles_are_nearest_rank(self):
        result = distribution(range(1, 21))
        self.assertEqual((result["p50"], result["p95"], result["p99"]), (10, 19, 20))
        self.assertEqual(distribution([]), {"n": 0})

    def test_all_phases_close(self):
        rows, gap = reconcile(*fixture())
        self.assertEqual(gap, 100000000)
        self.assertEqual(len(rows), 2)
        for row in rows:
            self.assertAlmostEqual(row["response_ms"], .008)
            self.assertAlmostEqual(row["gateway_internal_ms"], .002)
            self.assertEqual(sum(row["phases_ns"].values()), 8000)

    def test_invalid_evidence_is_rejected(self):
        for mode in ("duplicate", "missing_output", "reversed_phase", "wrong_anchor", "wrong_duration", "dropped", "sequence_gap"):
            with self.subTest(mode=mode):
                summary, events, case = fixture()
                if mode == "duplicate":
                    events.append(copy.deepcopy(events[0]))
                elif mode == "missing_output":
                    events.pop()
                elif mode == "reversed_phase":
                    next(e for e in events if e["kind"] == "gateway.result_write")["start_ns"] = 5999
                elif mode == "wrong_anchor":
                    next(e for e in events if e["kind"] == "gateway.result_receive")["offset"] = 6400
                elif mode == "wrong_duration":
                    summary["result_latencies"]["samples"][0]["seconds"] = 0
                elif mode == "dropped":
                    summary["result_latencies"]["dropped_chunks"] = 1
                elif mode == "sequence_gap":
                    summary["result_latencies"]["samples"][0]["seq"] = "2"
                with self.assertRaises(ValueError):
                    reconcile(summary, events, case)

    def test_untraced_control_has_no_internal_measurement(self):
        summary, _, case = fixture()
        summary["traced"] = case["traced"] = False
        rows, gap = reconcile(summary, [], case)
        self.assertIsNone(gap)
        self.assertTrue(all("gateway_internal_ms" not in row for row in rows))


if __name__ == "__main__":
    unittest.main()
