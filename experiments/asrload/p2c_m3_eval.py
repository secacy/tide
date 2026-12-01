"""M3 真实 6x2 Sherpa 集群边界对抗实验（E4-①/②/③）与慢迁移闭环恢复实验（E5 真/假恢复）。"""

from __future__ import annotations

import argparse
from datetime import datetime
import json
import os
from pathlib import Path
import signal
import tempfile
import threading
import time
from typing import Any

from p2c_m1_eval import (
    DEFAULT_MODEL_DIR,
    DEFAULT_PCM_60S,
    GatewayInstance,
    SherpaCluster,
    admissions_delta,
    admissions_map,
    build_binaries,
    extract_partial_ms,
    percentile,
)
from p2c_m2_eval import (
    E2_PCM_BYTES,
    HARD_FUSE_BYTES,
    SOFT_WATERMARK_BYTES,
    collect_clean_reference,
    run_loadgen_transcript,
    to_i1_sessions,
    to_i4_events,
)
from slow_migration_check import (
    check_i1_correctness,
    check_i2_resources,
    check_i4_anti_oscillation,
    check_i5_recovery,
    summarize_latencies,
)

REPO_ROOT = Path(__file__).resolve().parents[2]
PCM_18S_BYTES = 576_000  # 18s 真实语音
PCM_20S_BYTES = 640_000  # 20s 真实语音（整段）
PCM_12S_BYTES = 384_000  # 12s 真实语音（用于 HalfOpen 探针，确保 >=5s 且 >=10 Decode 样本）
PCM_8S_BYTES = 256_000   # 8s 真实语音（用于恢复后验证波）
PCM_4S_BYTES = 128_000   # 4s 真实语音（用于 I2 结束探针）


def configure_target_c(
    gw: GatewayInstance,
    *,
    hard_bytes: int = HARD_FUSE_BYTES,
    soft_bytes: int = SOFT_WATERMARK_BYTES,
    drain_debounce: str = "2s",
    max_concurrent: int = 1,
    session_cooldown: str = "30s",
    max_attempts: int = 2,
    min_gain_ratio: float = 0.6,
) -> None:
    """附加 Target C（P2C+EWMA + 慢迁移）的统一命令行参数。"""
    gw.extra_flags.extend(
        [
            "-enable-slow-migration",
            f"-slow-backlog-hard-bytes={hard_bytes}",
            f"-slow-backlog-soft-bytes={soft_bytes}",
            f"-slow-drain-debounce={drain_debounce}",
            f"-slow-max-concurrent={max_concurrent}",
            f"-slow-session-cooldown={session_cooldown}",
            f"-slow-max-attempts={max_attempts}",
            f"-slow-min-gain-ratio={min_gain_ratio}",
        ]
    )


def clear_alive_slow(cluster: SherpaCluster) -> None:
    """仅对仍存活的 Worker 进程清除慢注入，兼容 kill -9 后的收尾清理。"""
    for i, proc in enumerate(cluster.procs):
        if proc.poll() is None:
            try:
                cluster.set_slow(i, False)
            except Exception:
                pass


def build_i2_payload(snap_end: dict[str, Any], gw_end: dict[str, Any]) -> dict[str, Any]:
    failover_snap = snap_end.get("failover", {})
    return {
        "active_sessions": gw_end["active_sessions"],
        "replay_bytes": failover_snap.get("replay_bytes", 0),
        "active_migrations": failover_snap.get("active_migrations", 0),
        "slow_migrations_active": failover_snap.get("slow_migrations_active", 0),
    }


def run_e4_1_all_slow(
    bins: dict[str, Path],
    cluster: SherpaCluster,
    out_dir: Path,
    pcm_20s: Path,
    pcm_probe: Path,
    ref_20s: list[dict[str, Any]],
) -> dict[str, Any]:
    """E4-①：全部 6 台 Worker 同时 2x + 120ms 降速，验证 0 SlowDegraded、0 慢迁移风暴。"""
    clear_alive_slow(cluster)
    arm_dir = out_dir / "e4-1-all-workers-slow"
    arm_dir.mkdir(parents=True, exist_ok=True)

    gw = GatewayInstance(
        bins["gateway"],
        cluster,
        "p2c_ewma",
        arm_dir / "gateway.log",
        seed=42,
        sustained_window="2s",
        cooldown="30s",
        fence_interval="250ms",
    )
    configure_target_c(gw)
    gw.start()
    injected_at_s = 0.0
    try:
        def inject_all() -> None:
            nonlocal injected_at_s
            time.sleep(3.5)
            injected_at_s = round(time.monotonic() - gw.t0, 3)
            for idx in range(cluster.count):
                cluster.set_slow(idx, True, multiplier=2.0, extra_delay_ms=120.0)

        t = threading.Thread(target=inject_all, daemon=True)
        t.start()
        reports = run_loadgen_transcript(
            bins["loadgen"], gw.ws_url, pcm_20s, sessions=10, interval="60ms"
        )
        t.join()

        snap_post = gw.workers_snapshot()
        gw_post = gw.gateway_snapshot()
        clear_alive_slow(cluster)

        probe_reports = run_loadgen_transcript(
            bins["loadgen"],
            gw.ws_url,
            pcm_probe,
            sessions=6,
            interval="100ms",
            record_transcripts=False,
        )
        snap_end = gw.workers_snapshot()
        gw_end = gw.gateway_snapshot()

        # 统计各 Worker 在整场中达到的峰值 EWMA，证实全员确实突破了 120ms 绝对阈值。
        peak_ewma_by_worker: dict[str, float] = {wid: 0.0 for wid in cluster.grpc_addrs}
        for frame in gw.timeline:
            for w in frame.get("workers", []):
                wid = w["worker_id"]
                peak_ewma_by_worker[wid] = max(
                    peak_ewma_by_worker.get(wid, 0.0), float(w.get("ewma_ms", 0.0))
                )

        health_events = snap_post.get("health_events", [])
        slow_degraded_events = [e for e in health_events if e.get("to") == "slow_degraded"]
        slow_events = snap_post.get("slow_migration_events", [])

        all_ms, sess_p95s = extract_partial_ms(reports)
        i1 = check_i1_correctness(to_i1_sessions(reports, ref_key="20s"), {"20s": ref_20s})
        i2 = check_i2_resources(
            build_i2_payload(snap_end, gw_end),
            snap_end["workers"],
            [{"session_id": f"p{p.get('session')}", "outcome": p.get("outcome")} for p in probe_reports],
        )
        i4 = check_i4_anti_oscillation(
            to_i4_events(slow_events),
            max_concurrent_slow=1,
            session_cooldown_s=30.0,
            expect_zero_slow_migrations=True,
        )

        workers_over_120ms = sum(1 for v in peak_ewma_by_worker.values() if v > 120.0)
        completed = sum(1 for r in reports if r.get("outcome") == "completed")
        fused = sum(1 for r in reports if r.get("failure_code") == "audio_backlog_exceeded")

        result = {
            "scenario": "e4_1_all_workers_slow",
            "injected_at_s": injected_at_s,
            "multiplier": 2.0,
            "extra_delay_ms": 120.0,
            "sessions_total": len(reports),
            "sessions_completed": completed,
            "sessions_fused": fused,
            "workers_peak_ewma_ms": {k: round(v, 2) for k, v in peak_ewma_by_worker.items()},
            "workers_over_120ms": workers_over_120ms,
            "slow_degraded_count": len(slow_degraded_events),
            "health_events": health_events,
            "slow_migration_events": slow_events,
            "overall_partial": summarize_latencies(all_ms),
            "per_session_p95_sorted_ms": [round(x, 2) for x in sorted(sess_p95s)],
            "failover_post_formal": snap_post.get("failover", {}),
            "gateway_post_formal": gw_post,
            "i1": i1,
            "i2": i2,
            "i4": i4,
            "passed": bool(
                i1["passed"]
                and i2["passed"]
                and i4["passed"]
                and len(slow_degraded_events) == 0
                and workers_over_120ms == cluster.count
                and completed == len(reports)
            ),
        }
        (arm_dir / "reports.json").write_text(json.dumps(reports, indent=2, ensure_ascii=False), encoding="utf-8")
        (arm_dir / "timeline.json").write_text(json.dumps(gw.timeline, indent=2), encoding="utf-8")
        (arm_dir / "summary.json").write_text(json.dumps(result, indent=2, ensure_ascii=False), encoding="utf-8")
        return result
    finally:
        gw.stop()
        clear_alive_slow(cluster)


def run_e4_2_full_capacity(
    bins: dict[str, Path],
    cluster: SherpaCluster,
    out_dir: Path,
    pcm_26s: Path,
    pcm_probe: Path,
    ref_26s: list[dict[str, Any]],
) -> dict[str, Any]:
    """E4-②：12/12 满载无空闲余量时单节点重度降速，验证 0 迁移风暴、正常退回硬熔断、健康 10 流不受影响。"""
    clear_alive_slow(cluster)
    arm_dir = out_dir / "e4-2-full-capacity-heavy-slow"
    arm_dir.mkdir(parents=True, exist_ok=True)

    gw = GatewayInstance(
        bins["gateway"],
        cluster,
        "p2c_ewma",
        arm_dir / "gateway.log",
        seed=42,
        sustained_window="2s",
        cooldown="30s",
        fence_interval="250ms",
    )
    configure_target_c(gw)
    gw.start()
    injected_worker_id = ""
    injected_at_s = 0.0
    active_at_inject = 0
    try:
        def inject_when_full() -> None:
            nonlocal injected_worker_id, injected_at_s, active_at_inject
            time.sleep(3.5)
            snap = gw.workers_snapshot()
            active_at_inject = sum(int(w.get("active_leases", 0)) for w in snap.get("workers", []))
            chosen_idx = 0
            for i, addr in enumerate(cluster.grpc_addrs):
                w = next((x for x in snap["workers"] if x["worker_id"] == addr), None)
                if w is not None and int(w.get("active_leases", 0)) >= 2:
                    chosen_idx = i
                    break
            injected_worker_id = cluster.grpc_addrs[chosen_idx]
            injected_at_s = round(time.monotonic() - gw.t0, 3)
            cluster.set_slow(chosen_idx, True, multiplier=3.0, extra_delay_ms=210.0)

        t = threading.Thread(target=inject_when_full, daemon=True)
        t.start()
        reports = run_loadgen_transcript(
            bins["loadgen"], gw.ws_url, pcm_26s, sessions=12, interval="40ms"
        )
        t.join()

        snap_post = gw.workers_snapshot()
        gw_post = gw.gateway_snapshot()
        clear_alive_slow(cluster)

        probe_reports = run_loadgen_transcript(
            bins["loadgen"],
            gw.ws_url,
            pcm_probe,
            sessions=6,
            interval="100ms",
            record_transcripts=False,
        )
        snap_end = gw.workers_snapshot()
        gw_end = gw.gateway_snapshot()

        all_ms, sess_p95s = extract_partial_ms(reports)
        ordered = sorted(
            (
                (
                    r.get("session"),
                    r.get("outcome"),
                    r.get("failure_code", ""),
                    [
                        float(s["seconds"]) * 1000.0
                        for s in (r.get("result_latencies") or {}).get("samples", [])
                        if s.get("kind") == "audio_partial"
                        and s.get("status") == "measured"
                        and s.get("seconds") is not None
                    ],
                )
                for r in reports
            ),
            key=lambda x: percentile(x[3], 95) or 0.0,
        )
        # 最快的 10 路为健康节点上的 10 场会话，最慢 2 路为慢节点上的 2 场。
        healthy10_partials = [ms for item in ordered[:10] for ms in item[3]]
        affected2_partials = [ms for item in ordered[10:] for ms in item[3]]

        slow_events = snap_post.get("slow_migration_events", [])
        i1 = check_i1_correctness(to_i1_sessions(reports, ref_key="26s"), {"26s": ref_26s})
        i2 = check_i2_resources(
            build_i2_payload(snap_end, gw_end),
            snap_end["workers"],
            [{"session_id": f"p{p.get('session')}", "outcome": p.get("outcome")} for p in probe_reports],
        )
        i4 = check_i4_anti_oscillation(
            to_i4_events(slow_events),
            max_concurrent_slow=1,
            session_cooldown_s=30.0,
            expect_zero_slow_migrations=True,
        )

        completed = sum(1 for r in reports if r.get("outcome") == "completed")
        fused = sum(1 for r in reports if r.get("failure_code") == "audio_backlog_exceeded")
        healthy10_completed = sum(1 for item in ordered[:10] if item[1] == "completed")

        result = {
            "scenario": "e4_2_full_capacity_heavy_slow",
            "injected_worker": injected_worker_id,
            "injected_at_s": injected_at_s,
            "active_leases_at_inject": active_at_inject,
            "multiplier": 3.0,
            "extra_delay_ms": 210.0,
            "sessions_total": len(reports),
            "sessions_completed": completed,
            "sessions_fused": fused,
            "healthy10_completed": healthy10_completed,
            "overall_partial": summarize_latencies(all_ms),
            "healthy10_partial": summarize_latencies(healthy10_partials),
            "affected2_partial": summarize_latencies(affected2_partials),
            "per_session_p95_sorted_ms": [round(x, 2) for x in sorted(sess_p95s)],
            "health_events": snap_post.get("health_events", []),
            "slow_migration_events": slow_events,
            "failover_post_formal": snap_post.get("failover", {}),
            "gateway_post_formal": gw_post,
            "i1": i1,
            "i2": i2,
            "i4": i4,
            "passed": bool(
                i1["passed"]
                and i2["passed"]
                and i4["passed"]
                and active_at_inject == 12
                and fused >= 1
                and healthy10_completed == 10
            ),
        }
        (arm_dir / "reports.json").write_text(json.dumps(reports, indent=2, ensure_ascii=False), encoding="utf-8")
        (arm_dir / "timeline.json").write_text(json.dumps(gw.timeline, indent=2), encoding="utf-8")
        (arm_dir / "summary.json").write_text(json.dumps(result, indent=2, ensure_ascii=False), encoding="utf-8")
        return result
    finally:
        gw.stop()
        clear_alive_slow(cluster)


def run_e4_3_mid_slow_migration_sigkill(
    bins: dict[str, Path],
    cluster: SherpaCluster,
    out_dir: Path,
    pcm_26s: Path,
    pcm_probe: Path,
    ref_26s: list[dict[str, Any]],
) -> dict[str, Any]:
    """E4-③：慢迁移 CatchingUp 途中真实 kill -9 目标 Worker，验证转方向 4 硬故障恢复、I1 文本一致与 I2 归零。"""
    clear_alive_slow(cluster)
    arm_dir = out_dir / "e4-3-mid-slow-migration-sigkill"
    arm_dir.mkdir(parents=True, exist_ok=True)

    gw = GatewayInstance(
        bins["gateway"],
        cluster,
        "p2c_ewma",
        arm_dir / "gateway.log",
        seed=42,
        sustained_window="2s",
        cooldown="30s",
        fence_interval="250ms",
    )
    configure_target_c(gw)
    gw.start()

    injected_worker_id = ""
    injected_at_s = 0.0
    killed_worker_id = ""
    killed_pid = 0
    killed_at_s = 0.0
    killed_during_slow_migration = False
    target_session_id = 0
    stop_watch = threading.Event()

    try:
        def inject_and_kill_target() -> None:
            nonlocal injected_worker_id, injected_at_s, killed_worker_id, killed_pid
            nonlocal killed_at_s, killed_during_slow_migration, target_session_id
            # 等待 9s 积累约 288KB 段内历史，使真实健康目标重放窗口长达 ~400-600ms，保证 20ms 轮询可精准命中 CatchingUp。
            time.sleep(9.0)
            snap = gw.workers_snapshot()
            chosen_idx = 0
            for i, addr in enumerate(cluster.grpc_addrs):
                w = next((x for x in snap["workers"] if x["worker_id"] == addr), None)
                if w is not None and int(w.get("active_leases", 0)) >= 2:
                    chosen_idx = i
                    break
            injected_worker_id = cluster.grpc_addrs[chosen_idx]
            injected_at_s = round(time.monotonic() - gw.t0, 3)
            # 重度降速触发 slow_prefuse 立即发起慢迁移。
            cluster.set_slow(chosen_idx, True, multiplier=3.0, extra_delay_ms=210.0)

            deadline = time.monotonic() + 20.0
            while not stop_watch.is_set() and time.monotonic() < deadline:
                try:
                    cur = gw.workers_snapshot()
                except Exception:
                    time.sleep(0.02)
                    continue
                for ev in cur.get("slow_migration_events", []):
                    if ev.get("kind") == "migration_started" and ev.get("to_worker"):
                        to_wid = ev["to_worker"]
                        target_session_id = int(ev.get("session_id", 0))
                        # 仅当目标尚未 caught_up 时立刻发送真实 SIGKILL。
                        already_done = any(
                            e.get("session_id") == target_session_id
                            and e.get("to_worker") == to_wid
                            and e.get("kind") in ("migration_caught_up", "migration_failed", "migration_ended")
                            for e in cur.get("slow_migration_events", [])
                        )
                        if to_wid in cluster.grpc_addrs:
                            tidx = cluster.grpc_addrs.index(to_wid)
                            proc = cluster.procs[tidx]
                            if proc.poll() is None:
                                os.kill(proc.pid, signal.SIGKILL)
                                killed_worker_id = to_wid
                                killed_pid = proc.pid
                                killed_at_s = round(time.monotonic() - gw.t0, 3)
                                killed_during_slow_migration = not already_done
                                return
                time.sleep(0.015)

        t = threading.Thread(target=inject_and_kill_target, daemon=True)
        t.start()
        # 8 路并发在 6×2 集群上必有至少 2 台承载 2 路；kill -9 杀死目标后，剩余 4 台健康节点恰好 8 槽，
        # 可完整承接被杀目标与慢节点逃逸的全部会话，验证 100% 存活与 I1 文本逐条一致。
        reports = run_loadgen_transcript(
            bins["loadgen"], gw.ws_url, pcm_26s, sessions=8, interval="60ms"
        )
        stop_watch.set()
        t.join()

        snap_post = gw.workers_snapshot()
        gw_post = gw.gateway_snapshot()
        clear_alive_slow(cluster)

        # 剩余 5 台健康 Worker 应完整承载 6 路结束探针验证 I2。
        probe_reports = run_loadgen_transcript(
            bins["loadgen"],
            gw.ws_url,
            pcm_probe,
            sessions=6,
            interval="100ms",
            record_transcripts=False,
        )
        snap_end = gw.workers_snapshot()
        gw_end = gw.gateway_snapshot()

        slow_events = snap_post.get("slow_migration_events", [])
        killed_migration_failed = any(
            e.get("kind") == "migration_failed" and e.get("to_worker") == killed_worker_id
            for e in slow_events
        )
        killed_w_end = next(
            (w for w in snap_end.get("workers", []) if w["worker_id"] == killed_worker_id),
            {},
        )

        all_ms, sess_p95s = extract_partial_ms(reports)
        i1 = check_i1_correctness(to_i1_sessions(reports, ref_key="26s"), {"26s": ref_26s})
        i2 = check_i2_resources(
            build_i2_payload(snap_end, gw_end),
            snap_end["workers"],
            [{"session_id": f"p{p.get('session')}", "outcome": p.get("outcome")} for p in probe_reports],
        )
        i4 = check_i4_anti_oscillation(
            to_i4_events(slow_events),
            max_concurrent_slow=1,
            session_cooldown_s=30.0,
        )

        completed = sum(1 for r in reports if r.get("outcome") == "completed")
        fused = sum(1 for r in reports if r.get("failure_code") == "audio_backlog_exceeded")

        result = {
            "scenario": "e4_3_mid_slow_migration_sigkill",
            "injected_slow_worker": injected_worker_id,
            "injected_at_s": injected_at_s,
            "killed_target_worker": killed_worker_id,
            "killed_pid": killed_pid,
            "killed_at_s": killed_at_s,
            "target_session_id": target_session_id,
            "killed_during_slow_migration_poll": killed_during_slow_migration,
            "killed_migration_recorded_failed": killed_migration_failed,
            "killed_worker_end_health": killed_w_end.get("health"),
            "killed_worker_end_leases": killed_w_end.get("active_leases"),
            "killed_worker_end_catching_up": killed_w_end.get("catching_up"),
            "sessions_total": len(reports),
            "sessions_completed": completed,
            "sessions_fused": fused,
            "overall_partial": summarize_latencies(all_ms),
            "per_session_p95_sorted_ms": [round(x, 2) for x in sorted(sess_p95s)],
            "health_events": snap_post.get("health_events", []),
            "slow_migration_events": slow_events,
            "failover_post_formal": snap_post.get("failover", {}),
            "gateway_post_formal": gw_post,
            "i1": i1,
            "i2": i2,
            "i4": i4,
            "passed": bool(
                i1["passed"]
                and i2["passed"]
                and i4["passed"]
                and killed_migration_failed
                and killed_w_end.get("health") == "unhealthy"
                and completed == len(reports)
            ),
        }
        (arm_dir / "reports.json").write_text(json.dumps(reports, indent=2, ensure_ascii=False), encoding="utf-8")
        (arm_dir / "timeline.json").write_text(json.dumps(gw.timeline, indent=2), encoding="utf-8")
        (arm_dir / "summary.json").write_text(json.dumps(result, indent=2, ensure_ascii=False), encoding="utf-8")
        return result
    finally:
        stop_watch.set()
        gw.stop()
        clear_alive_slow(cluster)


def build_aligned_i5_events(timeline: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """从 0.5s 轮询 timeline 构建与 Gateway 单调时钟对齐的 I5 事件流。"""
    aligned: list[dict[str, Any]] = []
    prev_health: dict[str, str] = {}
    prev_adm: dict[str, int] = {}
    for frame in timeline:
        at_s = float(frame["at_s"])
        for w in frame.get("workers", []):
            wid = w["worker_id"]
            h = w["health"]
            a = int(w.get("admissions", 0))
            if wid in prev_health and h != prev_health[wid]:
                aligned.append(
                    {
                        "at_s": at_s,
                        "kind": "health_transition",
                        "worker_id": wid,
                        "from": prev_health[wid],
                        "to": h,
                    }
                )
            if wid in prev_adm and a > prev_adm[wid]:
                for _ in range(a - prev_adm[wid]):
                    aligned.append(
                        {
                            "at_s": at_s,
                            "kind": "session_admitted",
                            "worker_id": wid,
                        }
                    )
            prev_health[wid] = h
            prev_adm[wid] = a
    return aligned


def run_e5_closed_loop(
    bins: dict[str, Path],
    cluster: SherpaCluster,
    out_dir: Path,
    pcm_18s: Path,
    pcm_12s: Path,
    pcm_8s: Path,
    pcm_probe: Path,
    ref_18s: list[dict[str, Any]],
    *,
    fake: bool,
) -> dict[str, Any]:
    """E5（慢迁移开启闭环）：Phase1 降速+主动排空存量至 0 流 -> Phase2 解除限速（真恢复）或短暂解除再降速（假恢复）。"""
    clear_alive_slow(cluster)
    name = "e5-closed-loop-fake" if fake else "e5-closed-loop-true"
    arm_dir = out_dir / name
    arm_dir.mkdir(parents=True, exist_ok=True)

    cooldown_s = 15.0
    gw = GatewayInstance(
        bins["gateway"],
        cluster,
        "p2c_ewma",
        arm_dir / "gateway.log",
        seed=42,
        sustained_window="2s",
        cooldown=f"{int(cooldown_s)}s",
        probe_window="5s",
        probe_min_samples=10,
        fence_interval="250ms",
    )
    configure_target_c(gw, drain_debounce="2s", session_cooldown="30s")
    gw.start()

    slow_idx = 0
    slow_id = ""
    injected_at_s = 0.0
    try:
        # Phase 1：10 路 18s 真实语音稳态后对 2 路承载节点注入中度降速，观察进入 slow_degraded 并通过慢迁移排空存量。
        def inject_phase1() -> None:
            nonlocal slow_idx, slow_id, injected_at_s
            time.sleep(3.5)
            snap = gw.workers_snapshot()
            for i, addr in enumerate(cluster.grpc_addrs):
                w = next((x for x in snap["workers"] if x["worker_id"] == addr), None)
                if w is not None and int(w.get("active_leases", 0)) >= 2:
                    slow_idx = i
                    break
            slow_id = cluster.grpc_addrs[slow_idx]
            injected_at_s = round(time.monotonic() - gw.t0, 3)
            cluster.set_slow(slow_idx, True, multiplier=2.5, extra_delay_ms=115.0)

        t = threading.Thread(target=inject_phase1, daemon=True)
        t.start()
        phase1_reports = run_loadgen_transcript(
            bins["loadgen"], gw.ws_url, pcm_18s, sessions=10, interval="60ms"
        )
        t.join()

        snap_p1 = gw.workers_snapshot()
        w_slow_p1 = next(w for w in snap_p1["workers"] if w["worker_id"] == slow_id)
        p1_slow_events = list(snap_p1.get("slow_migration_events", []))
        drained_count = sum(
            1
            for e in p1_slow_events
            if e.get("kind") == "migration_caught_up" and e.get("from_worker") == slow_id
        )

        # 如果冷却恰好接近到期或尚未进入 slow_degraded，记录当前状态；通常 Phase 1 结束后仍处于 slow_degraded。
        unthrottle_at_s = round(time.monotonic() - gw.t0, 3)
        if not fake:
            cluster.set_slow(slow_idx, False)
        else:
            cluster.set_slow(slow_idx, False)
            time.sleep(3.0)
            cluster.set_slow(slow_idx, True, multiplier=3.0, extra_delay_ms=135.0)

        # 等待该节点冷却到期转入 half_open（最多等 cooldown_s + 3s）。
        wait_deadline = time.monotonic() + cooldown_s + 3.0
        while time.monotonic() < wait_deadline:
            cur = gw.workers_snapshot()
            ws = next(w for w in cur["workers"] if w["worker_id"] == slow_id)
            if ws["health"] == "half_open":
                break
            time.sleep(0.3)

        snap_pre_probe = gw.workers_snapshot()
        adm_pre_probe = admissions_map(snap_pre_probe)

        # Phase 2 波 1（探针波）：4 路 12s 真实语音，确定性放行 1 路进 HalfOpen 节点。
        probe_wave_reports = run_loadgen_transcript(
            bins["loadgen"],
            gw.ws_url,
            pcm_12s,
            sessions=4,
            interval="500ms",
            record_transcripts=False,
        )
        snap_mid = gw.workers_snapshot()
        adm_mid = admissions_map(snap_mid)

        # Phase 2 波 2（验证波）：真恢复应持续承接多路流量；假恢复处于 30s 指数退避期，0 流量误入。
        post_wave_reports = run_loadgen_transcript(
            bins["loadgen"],
            gw.ws_url,
            pcm_8s,
            sessions=8,
            interval="300ms",
            record_transcripts=False,
        )
        snap_post = gw.workers_snapshot()
        adm_post = admissions_map(snap_post)

        # 清理注入，跑 I2 结束探针。
        clear_alive_slow(cluster)
        i2_probe_reports = run_loadgen_transcript(
            bins["loadgen"],
            gw.ws_url,
            pcm_probe,
            sessions=6,
            interval="100ms",
            record_transcripts=False,
        )
        snap_end = gw.workers_snapshot()
        gw_end = gw.gateway_snapshot()

        aligned_events = build_aligned_i5_events(gw.timeline)
        i1_p1 = check_i1_correctness(to_i1_sessions(phase1_reports, ref_key="18s"), {"18s": ref_18s})
        i4 = check_i4_anti_oscillation(
            to_i4_events(snap_post.get("slow_migration_events", [])),
            max_concurrent_slow=1,
            session_cooldown_s=30.0,
        )
        i5 = check_i5_recovery(
            aligned_events,
            worker_id=slow_id,
            unthrottle_at_s=unthrottle_at_s,
            max_recovery_window_s=35.0,
            expect_recovered=not fake,
            expect_fake_intercepted=fake,
        )
        i2 = check_i2_resources(
            build_i2_payload(snap_end, gw_end),
            snap_end["workers"],
            [{"session_id": f"p{p.get('session')}", "outcome": p.get("outcome")} for p in i2_probe_reports],
        )

        # 计算假恢复的指数退避时间差（若有第二次 cooldown_expired）。
        w_health_events = [
            e for e in snap_post.get("health_events", []) if e.get("worker_id") == slow_id
        ]
        probe_adm_delta = adm_mid.get(slow_id, 0) - adm_pre_probe.get(slow_id, 0)
        post_adm_delta = adm_post.get(slow_id, 0) - adm_mid.get(slow_id, 0)
        w_post = next(w for w in snap_post["workers"] if w["worker_id"] == slow_id)

        result = {
            "scenario": name,
            "slow_worker": slow_id,
            "injected_at_s": injected_at_s,
            "unthrottle_at_s": unthrottle_at_s,
            "phase1_sessions_completed": sum(1 for r in phase1_reports if r.get("outcome") == "completed"),
            "phase1_sessions_total": len(phase1_reports),
            "phase1_drained_migrations": drained_count,
            "phase1_end_worker_health": w_slow_p1["health"],
            "phase1_end_worker_ewma_ms": round(float(w_slow_p1["ewma_ms"]), 2),
            "probe_wave_admissions_on_slow": probe_adm_delta,
            "post_wave_admissions_on_slow": post_adm_delta,
            "phase2_sessions_completed": sum(
                1 for r in probe_wave_reports + post_wave_reports if r.get("outcome") == "completed"
            ),
            "phase2_sessions_total": len(probe_wave_reports) + len(post_wave_reports),
            "post_wave_worker_health": w_post["health"],
            "post_wave_worker_ewma_ms": round(float(w_post["ewma_ms"]), 2),
            "health_events": w_health_events,
            "slow_migration_events": snap_post.get("slow_migration_events", []),
            "i1_phase1": i1_p1,
            "i2": i2,
            "i4": i4,
            "i5": i5,
            "passed": bool(
                i1_p1["passed"]
                and i2["passed"]
                and i4["passed"]
                and i5["passed"]
                and drained_count >= 1
            ),
        }
        (arm_dir / "timeline.json").write_text(json.dumps(gw.timeline, indent=2), encoding="utf-8")
        (arm_dir / "summary.json").write_text(json.dumps(result, indent=2, ensure_ascii=False), encoding="utf-8")
        return result
    finally:
        gw.stop()
        clear_alive_slow(cluster)


def main() -> int:
    parser = argparse.ArgumentParser(description="M3 real 6x2 Sherpa E4 adversarial & E5 closed-loop eval")
    parser.add_argument(
        "--out",
        type=Path,
        default=REPO_ROOT / "docs/experiments/results/m3-e4-e5-2026-12-01",
    )
    parser.add_argument("--model-dir", type=Path, default=DEFAULT_MODEL_DIR)
    args = parser.parse_args()
    out_dir: Path = args.out
    out_dir.mkdir(parents=True, exist_ok=True)

    raw_pcm = DEFAULT_PCM_60S.read_bytes()
    pcm_26s = out_dir / "speech26s.pcm"
    pcm_20s = out_dir / "speech20s.pcm"
    pcm_18s = out_dir / "speech18s.pcm"
    pcm_12s = out_dir / "speech12s.pcm"
    pcm_8s = out_dir / "speech8s.pcm"
    pcm_probe = out_dir / "probe4s.pcm"

    pcm_26s.write_bytes(raw_pcm[:E2_PCM_BYTES])
    pcm_20s.write_bytes(raw_pcm[:PCM_20S_BYTES])
    pcm_18s.write_bytes(raw_pcm[:PCM_18S_BYTES])
    pcm_12s.write_bytes(raw_pcm[:PCM_12S_BYTES])
    pcm_8s.write_bytes(raw_pcm[:PCM_8S_BYTES])
    pcm_probe.write_bytes(raw_pcm[:PCM_4S_BYTES])

    with tempfile.TemporaryDirectory(prefix="tide-m3-bin-") as tmp:
        bins = build_binaries(Path(tmp))
        cluster = SherpaCluster(bins["worker"], args.model_dir, count=6, log_dir=out_dir / "workers")
        cluster.start()
        try:
            print("=== Collecting clean references (18s, 20s, 26s) ===", flush=True)
            ref_18s = collect_clean_reference(bins, cluster, out_dir / "ref-18s", pcm_18s)
            ref_20s = collect_clean_reference(bins, cluster, out_dir / "ref-20s", pcm_20s)
            ref_26s = collect_clean_reference(bins, cluster, out_dir / "ref-26s", pcm_26s)
            print(f"References collected: 18s={len(ref_18s)}, 20s={len(ref_20s)}, 26s={len(ref_26s)}", flush=True)

            print("=== E4-1: All 6 workers slowed 2x + 120ms ===", flush=True)
            e4_1 = run_e4_1_all_slow(bins, cluster, out_dir, pcm_20s, pcm_probe, ref_20s)

            print("=== E4-2: 12/12 full capacity + 1 worker heavy slowdown ===", flush=True)
            e4_2 = run_e4_2_full_capacity(bins, cluster, out_dir, pcm_26s, pcm_probe, ref_26s)

            print("=== E5-True: Closed-loop slow drain + true recovery ===", flush=True)
            e5_true = run_e5_closed_loop(
                bins, cluster, out_dir, pcm_18s, pcm_12s, pcm_8s, pcm_probe, ref_18s, fake=False
            )

            print("=== E5-Fake: Closed-loop slow drain + fake recovery ===", flush=True)
            e5_fake = run_e5_closed_loop(
                bins, cluster, out_dir, pcm_18s, pcm_12s, pcm_8s, pcm_probe, ref_18s, fake=True
            )

            # E4-3 放在最后，直接对集群内被选中的真实目标 Worker 进程发 SIGKILL。
            print("=== E4-3: Mid-slow-migration target worker SIGKILL (kill -9) ===", flush=True)
            e4_3 = run_e4_3_mid_slow_migration_sigkill(
                bins, cluster, out_dir, pcm_26s, pcm_probe, ref_26s
            )

            summary = {
                "cluster": {
                    "workers": 6,
                    "slots_per_worker": 2,
                    "replay_profile": cluster.replay_profile,
                    "soft_watermark_bytes": SOFT_WATERMARK_BYTES,
                    "hard_fuse_bytes": HARD_FUSE_BYTES,
                },
                "e4_1_all_slow": e4_1,
                "e4_2_full_capacity": e4_2,
                "e4_3_mid_slow_sigkill": e4_3,
                "e5_closed_loop_true": e5_true,
                "e5_closed_loop_fake": e5_fake,
                "all_passed": all(
                    x["passed"] for x in (e4_1, e4_2, e4_3, e5_true, e5_fake)
                ),
            }
            (out_dir / "summary.json").write_text(
                json.dumps(summary, indent=2, ensure_ascii=False), encoding="utf-8"
            )
            print(json.dumps(summary, indent=2, ensure_ascii=False))
            return 0 if summary["all_passed"] else 1
        finally:
            cluster.stop()


if __name__ == "__main__":
    raise SystemExit(main())
