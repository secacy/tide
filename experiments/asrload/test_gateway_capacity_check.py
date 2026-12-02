import unittest

from gateway_capacity_check import (
    check_i1_validity,
    check_i2_integrity,
    check_i3_latency,
    check_i4_runtime,
    check_i5_zero_leak,
    diff_runtime_metrics,
)


class GatewayCapacityCheckTest(unittest.TestCase):
    def test_diff_runtime_metrics_and_i3_i4(self) -> None:
        start = {
            "timestamp_unix_ns": 1_000_000_000_000,
            "heap_alloc_total_bytes": 10 * 1024 * 1024,
            "heap_alloc_total_objects": 100_000,
            "gc_cycles_total": 10,
            "gc_cpu_seconds": 0.2,
            "total_cpu_seconds": 4.0,
            "gc_pauses": {
                "buckets": [0.0, 0.0005, 0.002, 0.005, 0.02],
                "counts": [5, 3, 2, 0],
            },
            "internal_latency": {
                "ingress_to_grpc_send": {
                    "bounds_us": [100, 500, 2000, 10000],
                    "buckets": [10, 5, 0, 0, 0],
                    "sum_us": 2000,
                    "max_ms": 0.5,
                },
                "grpc_recv_to_ws_write": {
                    "bounds_us": [100, 500, 2000, 10000],
                    "buckets": [10, 5, 0, 0, 0],
                    "sum_us": 2000,
                    "max_ms": 0.5,
                },
            },
        }
        end = {
            "timestamp_unix_ns": 1_010_000_000_000,  # +10s
            "heap_alloc_total_bytes": 110 * 1024 * 1024,  # +100 MiB => 10 MB/s
            "heap_alloc_total_objects": 200_000,
            "gc_cycles_total": 20,  # +10 cycles => 60/min
            "gc_cpu_seconds": 0.6,  # +0.4s
            "total_cpu_seconds": 14.0,  # +10.0s => 4% GC CPU
            "gc_pauses": {
                "buckets": [0.0, 0.0005, 0.002, 0.005, 0.02],
                "counts": [10, 8, 2, 0],  # +5 in <=0.5ms, +5 in <=2ms => p99=2ms
            },
            "internal_latency": {
                "ingress_to_grpc_send": {
                    "bounds_us": [100, 500, 2000, 10000],
                    "buckets": [100, 15, 5, 0, 0],
                    "sum_us": 22000,
                    "max_ms": 2.0,
                },
                "grpc_recv_to_ws_write": {
                    "bounds_us": [100, 500, 2000, 10000],
                    "buckets": [100, 15, 5, 0, 0],
                    "sum_us": 22000,
                    "max_ms": 2.0,
                },
            },
        }
        diff = diff_runtime_metrics(start, end)
        self.assertAlmostEqual(diff["alloc_rate_mb_s"], 10.0, places=2)
        self.assertAlmostEqual(diff["gc_cycles_per_min"], 60.0, places=2)
        self.assertAlmostEqual(diff["gc_cpu_fraction"], 0.04, places=4)
        self.assertAlmostEqual(diff["stw_ms"]["p99_ms"], 2.0, places=3)
        self.assertEqual(diff["internal_total_upper_p99_ms"], 4.0)

        self.assertTrue(check_i3_latency(diff, slo_p95_ms=10.0, slo_p99_ms=25.0)["passed"])
        self.assertTrue(check_i4_runtime(diff, [50_000_000, 52_000_000, 51_000_000, 53_000_000])["passed"])
        self.assertFalse(check_i4_runtime(diff, [10_000_000, 12_000_000, 30_000_000, 40_000_000])["passed"])

    def test_i1_i2_i5_positive_and_negative(self) -> None:
        self.assertTrue(check_i1_validity(1.2, [{"proc_p99_ms": 0.2}])["passed"])
        self.assertFalse(check_i1_validity(12.5, [{"proc_p99_ms": 0.2}])["passed"])
        self.assertFalse(check_i1_validity(1.0, [{"proc_p99_ms": 3.5}])["passed"])

        self.assertTrue(check_i2_integrity(100, 95, 5, 0, 0, 0, 0)["passed"])
        self.assertFalse(check_i2_integrity(100, 99, 0, 1, 0, 0, 0)["passed"])
        self.assertFalse(check_i2_integrity(100, 100, 0, 0, 1, 0, 0)["passed"])

        base = {"num_goroutine": 20, "open_fds": 25, "live_heap_bytes": 4_000_000}
        good = {
            "active_sessions": 0,
            "replay_bytes": 0,
            "active_migrations": 0,
            "slow_migrations_active": 0,
            "num_goroutine": 22,
            "open_fds": 26,
            "live_heap_bytes": 5_000_000,
        }
        self.assertTrue(check_i5_zero_leak(base, good)["passed"])
        bad = dict(good, num_goroutine=45)
        self.assertFalse(check_i5_zero_leak(base, bad)["passed"])


if __name__ == "__main__":
    unittest.main()
