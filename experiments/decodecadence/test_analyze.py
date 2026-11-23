import copy
import unittest

from analyze import distribution, expected_slots, pair_cases, validate_case


def fixture(mode="fast", scale=1):
    inputs = []
    calls, tick = [], 0

    def call(kind, prefix, phase="audio", ready=False, text=""):
        nonlocal tick
        row = {"kind": kind, "phase": phase, "prefix": prefix, "start_ns": tick, "end_ns": tick+scale*1000, "ready": ready, "text": text}
        calls.append(row)
        tick = row["end_ns"]+1000

    # Synthetic trace has exactly the expected 63 normal and two tail steps;
    # durations and negative paired differences have explicit known values.
    steps = 0
    for i in range(200):
        if mode == "realtime":
            tick = max(tick, i*100000000)
        inputs.append({"offset": i*3200, "planned_ns": i*100000000, "start_ns": tick})
        prefix = (i+1)*3200
        call("native.accept", prefix)
        if i % 3 == 0 and steps < 63:
            call("native.ready", prefix, ready=True)
            call("native.decode", prefix)
            call("native.result", prefix, text=str(steps))
            steps += 1
        call("native.ready", prefix)
    if mode == "realtime":
        tick = max(tick, 20000000000)
    for i in range(2):
        call("native.ready", 640000, "tail", ready=True)
        call("native.decode", 640000, "tail")
        call("native.result", 640000, "tail", text="final")
    call("native.ready", 640000, "tail")
    call("native.result", 640000, "tail", text="final")
    return {"mode": mode, "calls": calls, "inputs": inputs, "closed": True, "overflow": False,
            "duration_ns": tick, "cpu_user_us": 1000, "cpu_system_us": 100, "max_lag_ns": 0}


class AnalysisTests(unittest.TestCase):
    def test_plan_balances_orders(self):
        slots = expected_slots()
        self.assertEqual(len(slots), 8)
        for threads in (1, 2):
            selected = [s for s in slots if s["threads"] == threads]
            self.assertEqual([s["round"] for s in selected], [1, 2, 3, 4])
            self.assertEqual(sum(s["order"][0] == "fast" for s in selected), 2)

    def test_quantiles_and_negative_differences(self):
        self.assertEqual(distribution(list(range(-10, 10)))["p95"], 8)
        with self.assertRaises(ValueError):
            distribution([float("nan")])
        pair = pair_cases(fixture(scale=2), fixture(mode="realtime"))
        self.assertEqual(pair["paired_audio_difference_ms"]["p50"], -.001)
        self.assertEqual(pair["paired_audio_ratio"]["p50"], .5)
        self.assertEqual(len(pair["pairs"]), 65)

    def test_corrupt_evidence_rejected(self):
        for mode in ("missing_input", "overlap", "missing_step", "overflow", "not_closed", "prefix", "snapshot"):
            with self.subTest(mode=mode):
                bad = fixture("realtime")
                if mode == "missing_input":
                    bad["inputs"].pop()
                elif mode == "overlap":
                    bad["calls"][1]["start_ns"] = 0
                elif mode == "missing_step":
                    bad["calls"] = [c for c in bad["calls"] if c["kind"] != "native.decode"]
                elif mode == "overflow":
                    bad["overflow"] = True
                elif mode == "not_closed":
                    bad["closed"] = False
                elif mode == "prefix":
                    next(c for c in bad["calls"] if c["kind"] == "native.decode")["prefix"] += 3200
                elif mode == "snapshot":
                    next(c for c in bad["calls"] if c["kind"] == "native.result")["text"] = "changed"
                with self.assertRaises(ValueError):
                    pair_cases(fixture(), bad)

    def test_late_input_marks_pacing_invalid(self):
        bad = copy.deepcopy(fixture("realtime"))
        bad["inputs"][100]["start_ns"] += 60000000
        bad["max_lag_ns"] = 60000000
        for call in bad["calls"]:
            if 10000000000 <= call["start_ns"] < 10100000000:
                call["start_ns"] += 60000000
                call["end_ns"] += 60000000
        report, _, _ = validate_case(bad)
        self.assertFalse(report["pacing_valid"])


if __name__ == "__main__":
    unittest.main()
