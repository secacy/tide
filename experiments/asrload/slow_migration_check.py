"""P2C+EWMA 调度与慢节点迁移的离线不变量检查器（I1-I6）。"""

from __future__ import annotations

import argparse
import json
import math
from pathlib import Path
from typing import Any


def percentile(values: list[float], pct: float) -> float | None:
    """计算最近秩分位数。"""
    if not values:
        return None
    if pct <= 0:
        return min(values)
    if pct >= 100:
        return max(values)
    ordered = sorted(values)
    rank = max(1, math.ceil((pct / 100.0) * len(ordered)))
    return ordered[rank - 1]


def summarize_latencies(values: list[float]) -> dict[str, Any]:
    return {
        "count": len(values),
        "p50_ms": percentile(values, 50),
        "p95_ms": percentile(values, 95),
        "p99_ms": percentile(values, 99),
        "max_ms": max(values) if values else None,
    }


def _normalize_update(u: dict[str, Any]) -> tuple[Any, ...]:
    return (
        int(u["segment"]),
        str(u["text"]),
        bool(u["final"]),
        int(u["end"]),
        str(u["origin"]),
    )


def check_i1_correctness(
    sessions: list[dict[str, Any]],
    references: dict[str, list[dict[str, Any]]],
) -> dict[str, Any]:
    """I1：校验转录文本、final 序列与无故障参考逐条一致且无旧 attempt 泄漏。"""
    errors: list[str] = []
    checked = 0
    for s in sessions:
        sid = str(s.get("session_id", s.get("id", "unknown")))
        if s.get("outcome") != "completed":
            continue
        checked += 1
        ref_key = str(s.get("reference_key", "default"))
        if ref_key not in references:
            errors.append(f"{sid}:missing_reference:{ref_key}")
            continue
        updates = s.get("updates", [])
        seqs = [u.get("seq") for u in updates if "seq" in u]
        if seqs and seqs != list(range(1, len(seqs) + 1)):
            errors.append(f"{sid}:non_contiguous_seq")
        if int(s.get("stale_leaks", 0)) != 0:
            errors.append(f"{sid}:stale_attempt_leak:{s['stale_leaks']}")
        got = [_normalize_update(u) for u in updates]
        want = [_normalize_update(u) for u in references[ref_key]]
        if got != want:
            errors.append(f"{sid}:transcript_mismatch(got={len(got)},want={len(want)})")
    return {
        "invariant": "I1",
        "passed": not errors,
        "checked_sessions": checked,
        "errors": errors,
    }


def check_i2_resources(
    gateway_end: dict[str, Any],
    worker_snapshots: list[dict[str, Any]],
    probe_sessions: list[dict[str, Any]] | None = None,
) -> dict[str, Any]:
    """I2：校验结束后会话、重放缓冲、名额、追赶计数归零且后续探针可用。"""
    errors: list[str] = []
    for field in (
        "active_sessions",
        "replay_bytes",
        "active_migrations",
        "slow_migrations_active",
    ):
        val = int(gateway_end.get(field, 0))
        if val != 0:
            errors.append(f"gateway_{field}_nonzero:{val}")

    for w in worker_snapshots:
        wid = str(w.get("worker_id", "unknown"))
        if int(w.get("active_leases", 0)) != 0:
            errors.append(f"{wid}:active_leases_nonzero:{w['active_leases']}")
        if int(w.get("catching_up", 0)) != 0:
            errors.append(f"{wid}:catching_up_nonzero:{w['catching_up']}")

    probes = probe_sessions or []
    probe_failed = [
        str(p.get("session_id", i))
        for i, p in enumerate(probes)
        if p.get("outcome") != "completed"
    ]
    if probe_failed:
        errors.append(f"probe_failed:{','.join(probe_failed)}")

    return {
        "invariant": "I2",
        "passed": not errors,
        "probe_count": len(probes),
        "errors": errors,
    }


def check_i3_no_false_triggers(events: list[dict[str, Any]]) -> dict[str, Any]:
    """I3：校验无注入长跑下误标 SlowDegraded 与误慢迁移均为 0。"""
    slow_degraded = [
        e for e in events
        if e.get("kind") == "health_transition" and e.get("to") == "slow_degraded"
    ]
    slow_migrations = [
        e for e in events
        if e.get("kind") == "migration_started" and str(e.get("reason", "")).startswith("slow")
    ]
    errors: list[str] = []
    if slow_degraded:
        errors.append(f"false_slow_degraded:{len(slow_degraded)}")
    if slow_migrations:
        errors.append(f"false_slow_migrations:{len(slow_migrations)}")
    return {
        "invariant": "I3",
        "passed": not errors,
        "slow_degraded_count": len(slow_degraded),
        "slow_migration_count": len(slow_migrations),
        "errors": errors,
    }


def check_i4_anti_oscillation(
    events: list[dict[str, Any]],
    *,
    max_concurrent_slow: int = 1,
    session_cooldown_s: float = 30.0,
    expect_zero_slow_migrations: bool = False,
) -> dict[str, Any]:
    """I4：校验慢迁移并发上限、单会话冷却与全员降速零迁移风暴。"""
    errors: list[str] = []
    ordered = sorted(events, key=lambda e: float(e.get("at_s", 0.0)))

    active_slow = 0
    peak_concurrent_slow = 0
    slow_started = 0
    last_slow_by_session: dict[str, float] = {}
    cooldown_violations = 0

    for e in ordered:
        kind = e.get("kind")
        reason = str(e.get("reason", ""))
        if not reason.startswith("slow"):
            continue
        at_s = float(e.get("at_s", 0.0))
        sid = str(e.get("session_id", ""))
        if kind == "migration_started":
            slow_started += 1
            active_slow += 1
            peak_concurrent_slow = max(peak_concurrent_slow, active_slow)
            if sid:
                prev = last_slow_by_session.get(sid)
                if prev is not None and (at_s - prev) < session_cooldown_s - 1e-6:
                    cooldown_violations += 1
                    errors.append(
                        f"cooldown_violation:{sid}:delta={at_s - prev:.3f}s<{session_cooldown_s}s"
                    )
                last_slow_by_session[sid] = at_s
        elif kind in ("migration_caught_up", "migration_ended", "migration_failed"):
            active_slow = max(0, active_slow - 1)

    if peak_concurrent_slow > max_concurrent_slow:
        errors.append(
            f"slow_concurrency_exceeded:{peak_concurrent_slow}>{max_concurrent_slow}"
        )
    if expect_zero_slow_migrations and slow_started != 0:
        errors.append(f"unexpected_slow_migrations:{slow_started}")

    return {
        "invariant": "I4",
        "passed": not errors,
        "slow_migrations_started": slow_started,
        "peak_concurrent_slow": peak_concurrent_slow,
        "cooldown_violations": cooldown_violations,
        "errors": errors,
    }


def check_i5_recovery(
    events: list[dict[str, Any]],
    *,
    worker_id: str,
    unthrottle_at_s: float,
    max_recovery_window_s: float,
    expect_recovered: bool = True,
    expect_fake_intercepted: bool = False,
) -> dict[str, Any]:
    """I5：校验慢节点真恢复有界回流，或假恢复在 HalfOpen 被拦截。"""
    errors: list[str] = []
    relevant = sorted(
        (e for e in events if str(e.get("worker_id", "")) == worker_id),
        key=lambda e: float(e.get("at_s", 0.0)),
    )
    post = [e for e in relevant if float(e.get("at_s", 0.0)) >= unthrottle_at_s]

    half_open_at: float | None = None
    healthy_at: float | None = None
    demoted_from_half_open_at: float | None = None
    admitted_during_half_open = 0
    admitted_after_healthy = 0
    in_half_open = False

    for e in post:
        kind = e.get("kind")
        at_s = float(e.get("at_s", 0.0))
        if kind == "health_transition":
            frm, to = e.get("from"), e.get("to")
            if to == "half_open":
                if half_open_at is None:
                    half_open_at = at_s
                in_half_open = True
            elif to == "healthy":
                if healthy_at is None:
                    healthy_at = at_s
                in_half_open = False
            elif frm == "half_open" and to == "slow_degraded":
                if demoted_from_half_open_at is None:
                    demoted_from_half_open_at = at_s
                in_half_open = False
        elif kind == "session_admitted":
            if in_half_open:
                admitted_during_half_open += 1
            elif healthy_at is not None and at_s >= healthy_at:
                admitted_after_healthy += 1

    recovery_s = (healthy_at - unthrottle_at_s) if healthy_at is not None else None
    if expect_recovered:
        if healthy_at is None:
            errors.append("never_recovered_to_healthy")
        elif recovery_s is not None and recovery_s > max_recovery_window_s:
            errors.append(
                f"recovery_too_slow:{recovery_s:.3f}s>{max_recovery_window_s}s"
            )
        if admitted_after_healthy == 0:
            errors.append("no_traffic_after_recovery")

    if expect_fake_intercepted:
        if demoted_from_half_open_at is None:
            errors.append("fake_recovery_not_intercepted_in_half_open")
        if healthy_at is not None:
            errors.append("fake_recovery_falsely_promoted_to_healthy")
        if admitted_during_half_open > 1:
            errors.append(
                f"half_open_probe_cap_exceeded:{admitted_during_half_open}>1"
            )

    return {
        "invariant": "I5",
        "passed": not errors,
        "worker_id": worker_id,
        "half_open_at_s": half_open_at,
        "healthy_at_s": healthy_at,
        "recovery_seconds": recovery_s,
        "demoted_from_half_open_at_s": demoted_from_half_open_at,
        "admitted_during_half_open": admitted_during_half_open,
        "admitted_after_healthy": admitted_after_healthy,
        "errors": errors,
    }


def _summarize_arm(arm: dict[str, Any]) -> dict[str, Any]:
    sessions = arm.get("sessions", [])
    total = len(sessions)
    completed = sum(1 for s in sessions if s.get("outcome") == "completed")
    fused = sum(
        1 for s in sessions
        if s.get("failure_code") == "audio_backlog_exceeded"
        or s.get("outcome") == "processing_backlog"
    )
    overall_partials = [float(x) for x in arm.get("overall_partial_ms", [])]
    affected_partials = [float(x) for x in arm.get("affected_partial_ms", [])]
    target_healthy_partials = [float(x) for x in arm.get("target_healthy_partial_ms", [])]
    return {
        "sessions_total": total,
        "sessions_completed": completed,
        "sessions_fused": fused,
        "fuse_rate": (fused / total) if total > 0 else 0.0,
        "overall_partial": summarize_latencies(overall_partials),
        "affected_partial": summarize_latencies(affected_partials),
        "target_healthy_partial": summarize_latencies(target_healthy_partials),
    }


def check_i6_paired_comparison(
    baseline_a: dict[str, Any],
    baseline_b: dict[str, Any],
    target_c: dict[str, Any],
    *,
    control_d: dict[str, Any] | None = None,
    max_target_healthy_p95_delta_ms: float | None = None,
) -> dict[str, Any]:
    """I6：对比 A/B/C/D 组的熔断率、partial 尾延迟与目标节点健康流增量。"""
    sum_a = _summarize_arm(baseline_a)
    sum_b = _summarize_arm(baseline_b)
    sum_c = _summarize_arm(target_c)
    sum_d = _summarize_arm(control_d) if control_d is not None else None

    errors: list[str] = []
    if sum_c["fuse_rate"] > sum_a["fuse_rate"] + 1e-9:
        errors.append(
            f"target_c_fuse_rate_worse_than_a:{sum_c['fuse_rate']:.4f}>{sum_a['fuse_rate']:.4f}"
        )
    if sum_c["fuse_rate"] > sum_b["fuse_rate"] + 1e-9:
        errors.append(
            f"target_c_fuse_rate_worse_than_b:{sum_c['fuse_rate']:.4f}>{sum_b['fuse_rate']:.4f}"
        )

    c_p95 = sum_c["overall_partial"]["p95_ms"]
    a_p95 = sum_a["overall_partial"]["p95_ms"]
    b_p95 = sum_b["overall_partial"]["p95_ms"]
    if c_p95 is not None and a_p95 is not None and c_p95 >= a_p95:
        errors.append(f"target_c_p95_not_better_than_a:{c_p95:.2f}>={a_p95:.2f}")
    if c_p95 is not None and b_p95 is not None and c_p95 >= b_p95:
        errors.append(f"target_c_p95_not_better_than_b:{c_p95:.2f}>={b_p95:.2f}")

    target_delta: float | None = None
    c_th = sum_c["target_healthy_partial"]["p95_ms"]
    b_th = sum_b["target_healthy_partial"]["p95_ms"]
    if c_th is not None and b_th is not None:
        target_delta = c_th - b_th
        if (
            max_target_healthy_p95_delta_ms is not None
            and target_delta > max_target_healthy_p95_delta_ms
        ):
            errors.append(
                f"target_healthy_p95_delta_exceeded:{target_delta:.2f}>{max_target_healthy_p95_delta_ms:.2f}"
            )

    result: dict[str, Any] = {
        "invariant": "I6",
        "passed": not errors,
        "baseline_a": sum_a,
        "baseline_b": sum_b,
        "target_c": sum_c,
        "target_healthy_p95_delta_ms": target_delta,
        "errors": errors,
    }
    if sum_d is not None:
        result["control_d"] = sum_d
    return result


def evaluate_bundle(bundle: dict[str, Any]) -> dict[str, Any]:
    """按归档 JSON 中包含的段落逐项执行不变量检查。"""
    checks: dict[str, Any] = {}
    if "i1" in bundle:
        checks["I1"] = check_i1_correctness(
            bundle["i1"]["sessions"], bundle["i1"]["references"]
        )
    if "i2" in bundle:
        checks["I2"] = check_i2_resources(
            bundle["i2"]["gateway_end"],
            bundle["i2"]["worker_snapshots"],
            bundle["i2"].get("probe_sessions"),
        )
    if "i3" in bundle:
        checks["I3"] = check_i3_no_false_triggers(bundle["i3"]["events"])
    if "i4" in bundle:
        cfg = bundle["i4"]
        checks["I4"] = check_i4_anti_oscillation(
            cfg["events"],
            max_concurrent_slow=int(cfg.get("max_concurrent_slow", 1)),
            session_cooldown_s=float(cfg.get("session_cooldown_s", 30.0)),
            expect_zero_slow_migrations=bool(
                cfg.get("expect_zero_slow_migrations", False)
            ),
        )
    if "i5" in bundle:
        cfg = bundle["i5"]
        checks["I5"] = check_i5_recovery(
            cfg["events"],
            worker_id=str(cfg["worker_id"]),
            unthrottle_at_s=float(cfg["unthrottle_at_s"]),
            max_recovery_window_s=float(cfg["max_recovery_window_s"]),
            expect_recovered=bool(cfg.get("expect_recovered", True)),
            expect_fake_intercepted=bool(cfg.get("expect_fake_intercepted", False)),
        )
    if "i6" in bundle:
        cfg = bundle["i6"]
        checks["I6"] = check_i6_paired_comparison(
            cfg["baseline_a"],
            cfg["baseline_b"],
            cfg["target_c"],
            control_d=cfg.get("control_d"),
            max_target_healthy_p95_delta_ms=cfg.get("max_target_healthy_p95_delta_ms"),
        )
    passed = bool(checks) and all(c["passed"] for c in checks.values())
    return {"passed": passed, "checks": checks}


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Offline I1-I6 invariant checker")
    parser.add_argument("bundle", type=Path, help="Path to archived JSON bundle")
    args = parser.parse_args(argv)
    bundle = json.loads(args.bundle.read_text(encoding="utf-8"))
    report = evaluate_bundle(bundle)
    print(json.dumps(report, indent=2, ensure_ascii=False))
    return 0 if report["passed"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
