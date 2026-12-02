"""Tide Mock 网关极限压测与 Go 运行时分析的离线不变量检查器（I1–I6）。"""

from __future__ import annotations

import math
from typing import Any


def _hist_quantile_from_counts(
    bounds: list[float], counts: list[int], q: float, fallback_max: float = 0.0
) -> float:
    """从直方图差分桶计算近似分位数（返回桶上界，确保保守不低估延迟）。"""
    total = sum(counts)
    if total <= 0:
        return 0.0
    target = max(1, math.ceil(q * total))
    acc = 0
    for i, c in enumerate(counts):
        acc += c
        if acc >= target:
            # runtime/metrics Float64Histogram 的 Buckets 长度为 len(Counts)+1，取右边界 bounds[i+1]；
            # Gateway 自定义直方图 len(Bounds) == len(Counts)-1，超界取 fallback_max。
            if len(bounds) == len(counts) + 1:
                hi = bounds[i + 1]
                return fallback_max if hi >= 1e8 and fallback_max > 0 else hi
            if i < len(bounds):
                return bounds[i]
            return fallback_max if fallback_max > 0 else (bounds[-1] if bounds else 0.0)
    return fallback_max


def diff_internal_latency(start_hist: dict[str, Any], end_hist: dict[str, Any]) -> dict[str, Any]:
    """对 Gateway 内部延迟直方图做稳态窗口差分，剔除爬坡与收尾噪音。"""
    bounds_us = [float(x) for x in end_hist.get("bounds_us", [])]
    b_start = [int(x) for x in start_hist.get("buckets", [0] * len(end_hist.get("buckets", [])))]
    b_end = [int(x) for x in end_hist.get("buckets", [])]
    delta_buckets = [max(0, e - s) for s, e in zip(b_start, b_end)]
    count = sum(delta_buckets)
    sum_us = max(0, int(end_hist.get("sum_us", 0)) - int(start_hist.get("sum_us", 0)))
    max_ms = float(end_hist.get("max_ms", 0.0))

    bounds_ms = [u / 1000.0 for u in bounds_us]
    return {
        "count": count,
        "mean_ms": round((sum_us / count) / 1000.0, 3) if count > 0 else 0.0,
        "p50_ms": round(_hist_quantile_from_counts(bounds_ms, delta_buckets, 0.50, max_ms), 3),
        "p95_ms": round(_hist_quantile_from_counts(bounds_ms, delta_buckets, 0.95, max_ms), 3),
        "p99_ms": round(_hist_quantile_from_counts(bounds_ms, delta_buckets, 0.99, max_ms), 3),
        "p999_ms": round(_hist_quantile_from_counts(bounds_ms, delta_buckets, 0.999, max_ms), 3),
        "global_max_ms": round(max_ms, 3),
    }


def diff_runtime_metrics(start_snap: dict[str, Any], end_snap: dict[str, Any]) -> dict[str, Any]:
    """对稳态窗口起止两帧 /debug/runtime 做差分，计算 Alloc Rate、GC 频率、STW 分位数与内部附加延迟。"""
    dt_s = max(1e-6, (int(end_snap["timestamp_unix_ns"]) - int(start_snap["timestamp_unix_ns"])) / 1e9)
    d_alloc_bytes = max(0, int(end_snap["heap_alloc_total_bytes"]) - int(start_snap["heap_alloc_total_bytes"]))
    d_alloc_objs = max(0, int(end_snap["heap_alloc_total_objects"]) - int(start_snap["heap_alloc_total_objects"]))
    d_gc_cycles = max(0, int(end_snap["gc_cycles_total"]) - int(start_snap["gc_cycles_total"]))
    d_gc_cpu = max(0.0, float(end_snap["gc_cpu_seconds"]) - float(start_snap["gc_cpu_seconds"]))
    d_tot_cpu = max(0.0, float(end_snap["total_cpu_seconds"]) - float(start_snap["total_cpu_seconds"]))

    # runtime/metrics /gc/pauses:seconds 桶差分（单位转换为 ms）。
    p_start = start_snap.get("gc_pauses") or {}
    p_end = end_snap.get("gc_pauses") or {}
    p_bounds_ms = [float(b) * 1000.0 for b in p_end.get("buckets", [])]
    c_start = [int(x) for x in p_start.get("counts", [0] * len(p_end.get("counts", [])))]
    c_end = [int(x) for x in p_end.get("counts", [])]
    d_pauses = [max(0, e - s) for s, e in zip(c_start, c_end)]
    pause_count = sum(d_pauses)
    max_pause_ms = 0.0
    for i in range(len(d_pauses) - 1, -1, -1):
        if d_pauses[i] > 0:
            max_pause_ms = p_bounds_ms[i + 1] if i + 1 < len(p_bounds_ms) else 0.0
            break

    stw = {
        "count": pause_count,
        "p50_ms": round(_hist_quantile_from_counts(p_bounds_ms, d_pauses, 0.50, max_pause_ms), 4),
        "p95_ms": round(_hist_quantile_from_counts(p_bounds_ms, d_pauses, 0.95, max_pause_ms), 4),
        "p99_ms": round(_hist_quantile_from_counts(p_bounds_ms, d_pauses, 0.99, max_pause_ms), 4),
        "max_ms": round(max_pause_ms, 4),
    }

    il_start = start_snap.get("internal_latency") or {}
    il_end = end_snap.get("internal_latency") or {}
    uplink = diff_internal_latency(
        il_start.get("ingress_to_grpc_send") or {},
        il_end.get("ingress_to_grpc_send") or {},
    )
    downlink = diff_internal_latency(
        il_start.get("grpc_recv_to_ws_write") or {},
        il_end.get("grpc_recv_to_ws_write") or {},
    )

    return {
        "window_seconds": round(dt_s, 3),
        "alloc_rate_mb_s": round(d_alloc_bytes / (1024 * 1024) / dt_s, 3),
        "alloc_objects_per_s": round(d_alloc_objs / dt_s, 1),
        "gc_cycles": d_gc_cycles,
        "gc_cycles_per_min": round(d_gc_cycles / (dt_s / 60.0), 2),
        "gc_cpu_fraction": round(d_gc_cpu / d_tot_cpu, 5) if d_tot_cpu > 0 else 0.0,
        "stw_ms": stw,
        "internal_uplink_ms": uplink,
        "internal_downlink_ms": downlink,
        # 保守上界口径：上下行 P95/P99 直接相加作为完整内部附加延迟上界。
        "internal_total_upper_p95_ms": round(uplink["p95_ms"] + downlink["p95_ms"], 3),
        "internal_total_upper_p99_ms": round(uplink["p99_ms"] + downlink["p99_ms"], 3),
    }


def check_i1_validity(
    loadgen_send_lag_p99_ms: float,
    mock_worker_stats: list[dict[str, Any]],
    *,
    max_send_lag_p99_ms: float = 10.0,
    max_mock_proc_p99_ms: float = 2.0,
    os_errors: list[str] | None = None,
) -> dict[str, Any]:
    """I1：校验压测端 send_lag、Mock Worker 处理延迟与 OS 资源，确保未失真。"""
    errors: list[str] = []
    if loadgen_send_lag_p99_ms >= max_send_lag_p99_ms:
        errors.append(f"loadgen_send_lag_p99_exceeded:{loadgen_send_lag_p99_ms:.3f}ms>={max_send_lag_p99_ms}ms")
    for i, m in enumerate(mock_worker_stats):
        p99 = float(m.get("proc_p99_ms", 0.0))
        if p99 > max_mock_proc_p99_ms:
            errors.append(f"mock_{i}_proc_p99_exceeded:{p99:.3f}ms>{max_mock_proc_p99_ms}ms")
    for e in os_errors or []:
        errors.append(f"os_error:{e}")
    return {
        "invariant": "I1",
        "passed": not errors,
        "loadgen_send_lag_p99_ms": round(loadgen_send_lag_p99_ms, 3),
        "mock_max_proc_p99_ms": round(max((float(m.get("proc_p99_ms", 0.0)) for m in mock_worker_stats), default=0.0), 3),
        "errors": errors,
    }


def check_i2_integrity(
    sessions_steady: int,
    sessions_completed: int,
    sessions_planned_canceled: int,
    sessions_failed: int,
    seq_errors: int,
    slow_degraded_count: int,
    slow_migration_count: int,
) -> dict[str, Any]:
    """I2：校验稳态完成率 100%、序号零错漏且无误慢降级/误慢迁移。"""
    errors: list[str] = []
    if sessions_steady <= 0:
        errors.append("no_steady_sessions")
    if sessions_failed != 0:
        errors.append(f"steady_sessions_failed:{sessions_failed}")
    if sessions_completed + sessions_planned_canceled != sessions_steady:
        errors.append(
            f"steady_account_mismatch:{sessions_completed}+{sessions_planned_canceled}!={sessions_steady}"
        )
    if seq_errors != 0:
        errors.append(f"seq_errors:{seq_errors}")
    if slow_degraded_count != 0:
        errors.append(f"false_slow_degraded:{slow_degraded_count}")
    if slow_migration_count != 0:
        errors.append(f"false_slow_migrations:{slow_migration_count}")
    return {
        "invariant": "I2",
        "passed": not errors,
        "sessions_steady": sessions_steady,
        "sessions_completed": sessions_completed,
        "sessions_planned_canceled": sessions_planned_canceled,
        "sessions_failed": sessions_failed,
        "seq_errors": seq_errors,
        "errors": errors,
    }


def check_i3_latency(
    runtime_diff: dict[str, Any],
    *,
    slo_p95_ms: float = 10.0,
    slo_p99_ms: float = 25.0,
    client_partial_p95_ms: float | None = None,
    client_partial_p99_ms: float | None = None,
) -> dict[str, Any]:
    """I3：校验 Gateway 内部附加延迟（及客户端净附加延迟）满足冻结 SLO。"""
    errors: list[str] = []
    int_p95 = float(runtime_diff["internal_total_upper_p95_ms"])
    int_p99 = float(runtime_diff["internal_total_upper_p99_ms"])
    if int_p95 >= slo_p95_ms:
        errors.append(f"internal_p95_exceeded:{int_p95:.3f}ms>={slo_p95_ms}ms")
    if int_p99 >= slo_p99_ms:
        errors.append(f"internal_p99_exceeded:{int_p99:.3f}ms>={slo_p99_ms}ms")
    if client_partial_p95_ms is not None and client_partial_p95_ms >= slo_p95_ms:
        errors.append(f"client_partial_p95_exceeded:{client_partial_p95_ms:.3f}ms>={slo_p95_ms}ms")
    if client_partial_p99_ms is not None and client_partial_p99_ms >= slo_p99_ms:
        errors.append(f"client_partial_p99_exceeded:{client_partial_p99_ms:.3f}ms>={slo_p99_ms}ms")
    return {
        "invariant": "I3",
        "passed": not errors,
        "internal_total_upper_p95_ms": int_p95,
        "internal_total_upper_p99_ms": int_p99,
        "client_partial_p95_ms": client_partial_p95_ms,
        "client_partial_p99_ms": client_partial_p99_ms,
        "errors": errors,
    }


def check_i4_runtime(
    runtime_diff: dict[str, Any],
    steady_live_heap_series: list[int],
    *,
    max_stw_p99_ms: float = 10.0,
    max_heap_growth_ratio: float = 1.35,
) -> dict[str, Any]:
    """I4：校验单次 STW P99 与稳态窗内活堆稳定性（无持续单调泄漏增长）。"""
    errors: list[str] = []
    stw_p99 = float(runtime_diff["stw_ms"]["p99_ms"])
    if stw_p99 >= max_stw_p99_ms:
        errors.append(f"stw_p99_exceeded:{stw_p99:.3f}ms>={max_stw_p99_ms}ms")

    growth_ratio = 1.0
    if len(steady_live_heap_series) >= 4:
        mid = len(steady_live_heap_series) // 2
        first_avg = sum(steady_live_heap_series[:mid]) / mid
        second_avg = sum(steady_live_heap_series[mid:]) / (len(steady_live_heap_series) - mid)
        if first_avg > 0:
            growth_ratio = second_avg / first_avg
            if growth_ratio > max_heap_growth_ratio:
                errors.append(f"steady_heap_growth_ratio:{growth_ratio:.3f}>{max_heap_growth_ratio}")

    return {
        "invariant": "I4",
        "passed": not errors,
        "stw_p99_ms": stw_p99,
        "alloc_rate_mb_s": runtime_diff["alloc_rate_mb_s"],
        "gc_cycles_per_min": runtime_diff["gc_cycles_per_min"],
        "gc_cpu_fraction": runtime_diff["gc_cpu_fraction"],
        "steady_heap_growth_ratio": round(growth_ratio, 3),
        "errors": errors,
    }


def check_i5_zero_leak(
    baseline: dict[str, Any],
    post_gc: dict[str, Any],
    *,
    goroutine_tol: int = 5,
    fd_tol: int = 5,
    heap_abs_tol_bytes: int = 8 * 1024 * 1024,
) -> dict[str, Any]:
    """I5：校验压测排空 + GC 后会话、缓冲、Goroutine、FD 与 Live Heap 回归启动基线。"""
    errors: list[str] = []
    for field in ("active_sessions", "replay_bytes", "active_migrations", "slow_migrations_active"):
        v = int(post_gc.get(field, 0))
        if v != 0:
            errors.append(f"{field}_nonzero:{v}")

    g_delta = int(post_gc.get("num_goroutine", 0)) - int(baseline.get("num_goroutine", 0))
    if abs(g_delta) > goroutine_tol:
        errors.append(f"goroutine_delta:{g_delta:+d}>±{goroutine_tol}")

    fd_delta = None
    if baseline.get("open_fds") is not None and post_gc.get("open_fds") is not None:
        fd_delta = int(post_gc["open_fds"]) - int(baseline["open_fds"])
        if abs(fd_delta) > fd_tol:
            errors.append(f"fd_delta:{fd_delta:+d}>±{fd_tol}")

    base_heap = int(baseline.get("live_heap_bytes", 0))
    end_heap = int(post_gc.get("live_heap_bytes", 0))
    heap_limit = max(int(base_heap * 1.5), base_heap + heap_abs_tol_bytes)
    if end_heap > heap_limit:
        errors.append(f"live_heap_not_returned:{end_heap}>{heap_limit}(base={base_heap})")

    return {
        "invariant": "I5",
        "passed": not errors,
        "goroutine_delta": g_delta,
        "fd_delta": fd_delta,
        "baseline_live_heap_bytes": base_heap,
        "post_gc_live_heap_bytes": end_heap,
        "errors": errors,
    }
