"""Unit tests (pass + counterexample) for I1-I6 offline invariant checker."""

import unittest

from slow_migration_check import (
    check_i1_correctness,
    check_i2_resources,
    check_i3_no_false_triggers,
    check_i4_anti_oscillation,
    check_i5_recovery,
    check_i6_paired_comparison,
    evaluate_bundle,
)


class SlowMigrationCheckTests(unittest.TestCase):
    def test_i1_pass_and_counterexamples(self):
        ref = {
            "a": [
                {"segment": 1, "text": "你", "final": False, "end": 3200, "origin": "AUDIO_CHUNK"},
                {"segment": 1, "text": "你好", "final": True, "end": 6400, "origin": "INPUT_END"},
            ]
        }
        good = [
            {
                "session_id": "s1",
                "outcome": "completed",
                "reference_key": "a",
                "stale_leaks": 0,
                "updates": [
                    {"seq": 1, "segment": 1, "text": "你", "final": False, "end": 3200, "origin": "AUDIO_CHUNK"},
                    {"seq": 2, "segment": 1, "text": "你好", "final": True, "end": 6400, "origin": "INPUT_END"},
                ],
            }
        ]
        self.assertTrue(check_i1_correctness(good, ref)["passed"])

        # Stale leak & duplicate update counterexamples.
        bad_leak = [dict(good[0], stale_leaks=1)]
        self.assertFalse(check_i1_correctness(bad_leak, ref)["passed"])
        bad_dup = [dict(good[0], updates=good[0]["updates"] + [good[0]["updates"][-1]])]
        self.assertFalse(check_i1_correctness(bad_dup, ref)["passed"])

    def test_i2_pass_and_leak_detection(self):
        gw = {
            "active_sessions": 0,
            "replay_bytes": 0,
            "active_migrations": 0,
            "slow_migrations_active": 0,
        }
        workers = [
            {"worker_id": "w1", "active_leases": 0, "catching_up": 0},
            {"worker_id": "w2", "active_leases": 0, "catching_up": 0},
        ]
        probes = [{"session_id": "p1", "outcome": "completed"}]
        self.assertTrue(check_i2_resources(gw, workers, probes)["passed"])

        leaked_worker = [
            {"worker_id": "w1", "active_leases": 0, "catching_up": 1},
        ]
        res = check_i2_resources(gw, leaked_worker, probes)
        self.assertFalse(res["passed"])
        self.assertIn("w1:catching_up_nonzero:1", res["errors"])

    def test_i3_clean_soak_and_false_trigger(self):
        self.assertTrue(check_i3_no_false_triggers([])["passed"])
        events = [
            {"kind": "health_transition", "worker_id": "w1", "from": "healthy", "to": "slow_degraded"},
            {"kind": "migration_started", "session_id": "s1", "reason": "slow_drain"},
        ]
        res = check_i3_no_false_triggers(events)
        self.assertFalse(res["passed"])
        self.assertEqual(res["slow_degraded_count"], 1)
        self.assertEqual(res["slow_migration_count"], 1)

    def test_i4_concurrency_cooldown_and_global_slowdown(self):
        ok_events = [
            {"at_s": 10.0, "kind": "migration_started", "session_id": "s1", "reason": "slow_drain"},
            {"at_s": 11.0, "kind": "migration_caught_up", "session_id": "s1", "reason": "slow_drain"},
            # Fault migration must NOT count against slow concurrency or cooldown.
            {"at_s": 15.0, "kind": "migration_started", "session_id": "s1", "reason": "fault"},
            {"at_s": 41.0, "kind": "migration_started", "session_id": "s1", "reason": "slow_prefuse"},
            {"at_s": 42.0, "kind": "migration_caught_up", "session_id": "s1", "reason": "slow_prefuse"},
        ]
        self.assertTrue(check_i4_anti_oscillation(ok_events)["passed"])

        # Concurrent slow migrations exceed cap=1.
        storm = [
            {"at_s": 10.0, "kind": "migration_started", "session_id": "s1", "reason": "slow_drain"},
            {"at_s": 10.5, "kind": "migration_started", "session_id": "s2", "reason": "slow_prefuse"},
        ]
        self.assertFalse(check_i4_anti_oscillation(storm)["passed"])

        # Cooldown violated on same session.
        pingpong = [
            {"at_s": 10.0, "kind": "migration_started", "session_id": "s1", "reason": "slow_drain"},
            {"at_s": 11.0, "kind": "migration_caught_up", "session_id": "s1", "reason": "slow_drain"},
            {"at_s": 20.0, "kind": "migration_started", "session_id": "s1", "reason": "slow_drain"},
        ]
        self.assertFalse(check_i4_anti_oscillation(pingpong, session_cooldown_s=30.0)["passed"])

        # Cluster-wide slowdown must have 0 slow migrations.
        self.assertFalse(
            check_i4_anti_oscillation(ok_events, expect_zero_slow_migrations=True)["passed"]
        )

    def test_i5_true_and_fake_recovery(self):
        true_events = [
            {"at_s": 70.0, "kind": "health_transition", "worker_id": "w1", "from": "slow_degraded", "to": "half_open"},
            {"at_s": 71.0, "kind": "session_admitted", "worker_id": "w1"},
            {"at_s": 76.0, "kind": "health_transition", "worker_id": "w1", "from": "half_open", "to": "healthy"},
            {"at_s": 78.0, "kind": "session_admitted", "worker_id": "w1"},
        ]
        res = check_i5_recovery(
            true_events, worker_id="w1", unthrottle_at_s=60.0, max_recovery_window_s=20.0
        )
        self.assertTrue(res["passed"])
        self.assertAlmostEqual(res["recovery_seconds"], 16.0)

        fake_events = [
            {"at_s": 70.0, "kind": "health_transition", "worker_id": "w1", "from": "slow_degraded", "to": "half_open"},
            {"at_s": 71.0, "kind": "session_admitted", "worker_id": "w1"},
            {"at_s": 73.0, "kind": "health_transition", "worker_id": "w1", "from": "half_open", "to": "slow_degraded"},
        ]
        res_fake = check_i5_recovery(
            fake_events,
            worker_id="w1",
            unthrottle_at_s=60.0,
            max_recovery_window_s=20.0,
            expect_recovered=False,
            expect_fake_intercepted=True,
        )
        self.assertTrue(res_fake["passed"])

        # Counterexample: 2 probes admitted during HalfOpen violates cap=1.
        bad_fake = fake_events + [{"at_s": 71.5, "kind": "session_admitted", "worker_id": "w1"}]
        self.assertFalse(
            check_i5_recovery(
                bad_fake,
                worker_id="w1",
                unthrottle_at_s=60.0,
                max_recovery_window_s=20.0,
                expect_recovered=False,
                expect_fake_intercepted=True,
            )["passed"]
        )

    def test_i6_paired_comparison_and_bundle(self):
        arm_a = {
            "sessions": [{"outcome": "completed"}] * 8 + [{"outcome": "failed", "failure_code": "audio_backlog_exceeded"}] * 2,
            "overall_partial_ms": [80.0] * 18 + [220.0, 260.0],
            "affected_partial_ms": [220.0, 260.0],
            "target_healthy_partial_ms": [70.0] * 10,
        }
        arm_b = {
            "sessions": [{"outcome": "completed"}] * 8 + [{"outcome": "failed", "failure_code": "audio_backlog_exceeded"}] * 2,
            "overall_partial_ms": [75.0] * 18 + [210.0, 250.0],
            "affected_partial_ms": [210.0, 250.0],
            "target_healthy_partial_ms": [72.0] * 10,
        }
        arm_c = {
            "sessions": [{"outcome": "completed"}] * 10,
            "overall_partial_ms": [75.0] * 18 + [90.0, 95.0],
            "affected_partial_ms": [90.0, 95.0],
            "target_healthy_partial_ms": [88.0] * 10,
        }
        res = check_i6_paired_comparison(
            arm_a, arm_b, arm_c, max_target_healthy_p95_delta_ms=30.0
        )
        self.assertTrue(res["passed"])
        self.assertAlmostEqual(res["target_healthy_p95_delta_ms"], 16.0)

        bundle_res = evaluate_bundle({"i3": {"events": []}, "i6": {"baseline_a": arm_a, "baseline_b": arm_b, "target_c": arm_c, "max_target_healthy_p95_delta_ms": 30.0}})
        self.assertTrue(bundle_res["passed"])


if __name__ == "__main__":
    unittest.main()
