"""M2 真实 6x2 Sherpa 集群 E2 主对照实验（中度/重度两档降速 × Baseline A / B / Target C）。"""

from __future__ import annotations

import argparse
import json
from pathlib import Path
import subprocess
import tempfile
import threading
import time
from typing import Any

from p2c_m1_eval import (
    DEFAULT_MODEL_DIR,
    DEFAULT_PCM_60S,
    MAX_AUDIO_BYTES,
    SEGMENT_BYTES,
    GatewayInstance,
    SherpaCluster,
    build_binaries,
    extract_partial_ms,
    free_port,
    percentile,
)
from slow_migration_check import (
    check_i1_correctness,
    check_i2_resources,
    check_i4_anti_oscillation,
    check_i6_paired_comparison,
    summarize_latencies,
)

REPO_ROOT = Path(__file__).resolve().parents[2]
E2_PCM_BYTES = 832_000  # 26s 真实语音（跨 640KB 段边界，覆盖段中与跨段重放）
HARD_FUSE_BYTES = 35_200  # 1.1s @ 16kHz mono S16LE
SOFT_WATERMARK_BYTES = 24_000  # 0.75s @ 16kHz mono S16LE


def run_loadgen_transcript(
    loadgen_bin: Path,
    ws_url: str,
    pcm_path: Path,
    *,
    sessions: int,
    interval: str,
    timeout: str = "120s",
    record_transcripts: bool = True,
) -> list[dict[str, Any]]:
    mport = free_port()
    cmd = [
        str(loadgen_bin),
        f"-url={ws_url}",
        f"-metrics-listen=127.0.0.1:{mport}",
        f"-pcm={pcm_path}",
        f"-sessions={sessions}",
        f"-interval={interval}",
        f"-timeout={timeout}",
        "-start-delay=0s",
        "-scrape-linger=0s",
        "-result-latencies",
    ]
    if record_transcripts:
        cmd.append("-record-transcripts")
    proc = subprocess.run(cmd, capture_output=True, text=True, check=False)
    reports: list[dict[str, Any]] = []
    for line in proc.stdout.splitlines():
        line = line.strip()
        if not line:
            continue
        try:
            reports.append(json.loads(line))
        except json.JSONDecodeError:
            pass
    return reports


def to_i1_sessions(reports: list[dict[str, Any]], ref_key: str = "e2") -> list[dict[str, Any]]:
    out = []
    for r in reports:
        out.append(
            {
                "session_id": f"s{r.get('session')}",
                "outcome": r.get("outcome"),
                "failure_code": r.get("failure_code", ""),
                "reference_key": ref_key,
                "stale_leaks": 0,
                "updates": r.get("updates", []),
            }
        )
    return out


def to_i4_events(slow_events: list[dict[str, Any]]) -> list[dict[str, Any]]:
    if not slow_events:
        return []
    from datetime import datetime

    t0 = datetime.fromisoformat(slow_events[0]["at"].replace("Z", "+00:00"))
    out = []
    for ev in slow_events:
        dt = datetime.fromisoformat(ev["at"].replace("Z", "+00:00"))
        out.append(
            {
                "at_s": (dt - t0).total_seconds(),
                "kind": ev["kind"],
                "session_id": str(ev.get("session_id", "")),
                "reason": ev.get("reason", ""),
                "from_worker": ev.get("from_worker", ""),
                "to_worker": ev.get("to_worker", ""),
            }
        )
    return out


def collect_clean_reference(
    bins: dict[str, Path],
    cluster: SherpaCluster,
    out_dir: Path,
    pcm_path: Path,
) -> list[dict[str, Any]]:
    cluster.clear_all_slow()
    gw = GatewayInstance(
        bins["gateway"],
        cluster,
        "p2c_ewma",
        out_dir / "ref-gateway.log",
        fence_interval="250ms",
    )
    gw.start()
    try:
        reps = run_loadgen_transcript(
            bins["loadgen"], gw.ws_url, pcm_path, sessions=1, interval="0s"
        )
        if len(reps) != 1 or reps[0].get("outcome") != "completed":
            raise RuntimeError(f"reference run failed: {reps}")
        updates = reps[0].get("updates", [])
        (out_dir / "reference.json").write_text(
            json.dumps(updates, indent=2, ensure_ascii=False), encoding="utf-8"
        )
        return updates
    finally:
        gw.stop()


def run_e2_arm(
    bins: dict[str, Path],
    cluster: SherpaCluster,
    out_dir: Path,
    pcm_path: Path,
    pcm_probe: Path,
    reference_updates: list[dict[str, Any]],
    *,
    tier: str,
    arm_name: str,
    strategy: str,
    enable_slow_migration: bool,
    multiplier: float,
    extra_delay_ms: float,
) -> dict[str, Any]:
    """执行 E2 单臂：10 路 26s 存量会话稳态后对承载 2 路的 Worker 注入降速，结束后跑探针验证 I1/I2/I4/I6。"""
    cluster.clear_all_slow()
    arm_dir = out_dir / f"e2-{tier}-{arm_name}"
    arm_dir.mkdir(parents=True, exist_ok=True)

    gw = GatewayInstance(
        bins["gateway"],
        cluster,
        strategy,
        arm_dir / "gateway.log",
        seed=42,
        sustained_window="2s",
        cooldown="30s",
        fence_interval="250ms",
    )
    gw.extra_flags.extend(
        [
            f"-slow-backlog-hard-bytes={HARD_FUSE_BYTES}",
            f"-slow-backlog-soft-bytes={SOFT_WATERMARK_BYTES}",
            "-slow-drain-debounce=2s",
            "-slow-max-concurrent=1",
            "-slow-session-cooldown=30s",
            "-slow-max-attempts=2",
            "-slow-min-gain-ratio=0.6",
        ]
    )
    if enable_slow_migration:
        gw.extra_flags.append("-enable-slow-migration")

    gw.start()
    injected_worker_id = ""
    injected_at_s = 0.0
    try:
        def inject_on_loaded_worker() -> None:
            nonlocal injected_worker_id, injected_at_s
            time.sleep(3.5)
            snap = gw.workers_snapshot()
            # 挑选当前承载 2 路存量会话的 Worker（优先靠前）注入降速。
            chosen_idx = 0
            for i, addr in enumerate(cluster.grpc_addrs):
                w = next((x for x in snap["workers"] if x["worker_id"] == addr), None)
                if w is not None and int(w.get("active_leases", 0)) >= 2:
                    chosen_idx = i
                    break
            injected_worker_id = cluster.grpc_addrs[chosen_idx]
            injected_at_s = round(time.monotonic() - gw.t0, 3)
            cluster.set_slow(
                chosen_idx,
                True,
                multiplier=multiplier,
                extra_delay_ms=extra_delay_ms,
            )

        t = threading.Thread(target=inject_on_loaded_worker, daemon=True)
        t.start()
        reports = run_loadgen_transcript(
            bins["loadgen"], gw.ws_url, pcm_path, sessions=10, interval="60ms"
        )
        t.join()

        # 解除降速并执行 6 路新会话探针验证 I2 资源可复用。
        cluster.clear_all_slow()
        snap_post_formal = gw.workers_snapshot()
        gw_post_formal = gw.gateway_snapshot()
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
        # 按每会话 P95 排序，最慢的 2 场代表受影响会话，其余 8 场代表健康会话（用于对比受影响与健康流影响）。
        ordered_sess = sorted(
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
        healthy_partials = [ms for item in ordered_sess[:-2] for ms in item[3]]
        affected_partials = [ms for item in ordered_sess[-2:] for ms in item[3]]

        i1_sessions = to_i1_sessions(reports, ref_key="e2")
        i1 = check_i1_correctness(i1_sessions, {"e2": reference_updates})
        failover_snap = snap_end.get("failover", {})
        i2 = check_i2_resources(
            {
                "active_sessions": gw_end["active_sessions"],
                "replay_bytes": failover_snap.get("replay_bytes", 0),
                "active_migrations": failover_snap.get("active_migrations", 0),
                "slow_migrations_active": failover_snap.get("slow_migrations_active", 0),
            },
            snap_end["workers"],
            [{"session_id": f"p{p.get('session')}", "outcome": p.get("outcome")} for p in probe_reports],
        )
        slow_events = snap_post_formal.get("slow_migration_events", [])
        i4 = check_i4_anti_oscillation(
            to_i4_events(slow_events),
            max_concurrent_slow=1,
            session_cooldown_s=30.0,
        )

        completed = sum(1 for r in reports if r.get("outcome") == "completed")
        fused = sum(1 for r in reports if r.get("failure_code") == "audio_backlog_exceeded")

        arm_for_i6 = {
            "sessions": [
                {"outcome": r.get("outcome"), "failure_code": r.get("failure_code", "")}
                for r in reports
            ],
            "overall_partial_ms": all_ms,
            "affected_partial_ms": affected_partials,
            "target_healthy_partial_ms": healthy_partials,
        }
        result = {
            "tier": tier,
            "arm": arm_name,
            "strategy": strategy,
            "slow_migration_enabled": enable_slow_migration,
            "injected_worker": injected_worker_id,
            "injected_at_s": injected_at_s,
            "multiplier": multiplier,
            "extra_delay_ms": extra_delay_ms,
            "sessions_total": len(reports),
            "sessions_completed": completed,
            "sessions_fused": fused,
            "fuse_rate": round(fused / len(reports), 4) if reports else 0.0,
            "overall_partial": summarize_latencies(all_ms),
            "affected_top2_partial": summarize_latencies(affected_partials),
            "healthy_other8_partial": summarize_latencies(healthy_partials),
            "per_session_p95_sorted_ms": [round(x, 2) for x in sorted(sess_p95s)],
            "slow_migration_events": slow_events,
            "health_events": snap_post_formal.get("health_events", []),
            "failover_post_formal": snap_post_formal.get("failover", {}),
            "gateway_post_formal": gw_post_formal,
            "i1": i1,
            "i2": i2,
            "i4": i4,
            "_arm_i6": arm_for_i6,
        }
        (arm_dir / "reports.json").write_text(json.dumps(reports, indent=2, ensure_ascii=False), encoding="utf-8")
        (arm_dir / "timeline.json").write_text(json.dumps(gw.timeline, indent=2), encoding="utf-8")
        (arm_dir / "summary.json").write_text(
            json.dumps({k: v for k, v in result.items() if k != "_arm_i6"}, indent=2, ensure_ascii=False),
            encoding="utf-8",
        )
        return result
    finally:
        gw.stop()
        cluster.clear_all_slow()


def main() -> int:
    parser = argparse.ArgumentParser(description="M2 real 6x2 Sherpa E2 slow migration evaluation")
    parser.add_argument(
        "--out",
        type=Path,
        default=REPO_ROOT / "docs/experiments/results/m2-e2-slow-migration-2026-12-01",
    )
    parser.add_argument("--model-dir", type=Path, default=DEFAULT_MODEL_DIR)
    args = parser.parse_args()
    out_dir: Path = args.out
    out_dir.mkdir(parents=True, exist_ok=True)

    pcm_26s = out_dir / "speech26s.pcm"
    pcm_26s.write_bytes(DEFAULT_PCM_60S.read_bytes()[:E2_PCM_BYTES])
    pcm_probe = out_dir / "probe4s.pcm"
    pcm_probe.write_bytes(DEFAULT_PCM_60S.read_bytes()[:128_000])

    with tempfile.TemporaryDirectory(prefix="tide-m2-bin-") as tmp:
        bins = build_binaries(Path(tmp))
        cluster = SherpaCluster(bins["worker"], args.model_dir, count=6, log_dir=out_dir / "workers")
        cluster.start()
        try:
            print("=== Collecting clean 26s reference transcript ===", flush=True)
            ref_updates = collect_clean_reference(bins, cluster, out_dir, pcm_26s)
            print(f"Reference updates: {len(ref_updates)}", flush=True)

            tiers = [
                ("moderate", 2.5, 105.0),
                ("heavy", 3.0, 210.0),
            ]
            summary: dict[str, Any] = {
                "cluster": {
                    "workers": 6,
                    "slots_per_worker": 2,
                    "replay_profile": cluster.replay_profile,
                    "pcm_bytes": E2_PCM_BYTES,
                    "reference_updates": len(ref_updates),
                    "soft_watermark_bytes": SOFT_WATERMARK_BYTES,
                    "hard_fuse_bytes": HARD_FUSE_BYTES,
                },
                "tiers": {},
            }
            for tier, mult, extra_ms in tiers:
                tier_res: dict[str, Any] = {}
                for arm_name, strat, enable_slow in (
                    ("baseline_a_swrr", "swrr", False),
                    ("baseline_b_p2c", "p2c_ewma", False),
                    ("target_c_p2c_slow", "p2c_ewma", True),
                ):
                    print(f"=== E2 [{tier}] {arm_name} (mult={mult}, +{extra_ms}ms) ===", flush=True)
                    tier_res[arm_name] = run_e2_arm(
                        bins,
                        cluster,
                        out_dir,
                        pcm_26s,
                        pcm_probe,
                        ref_updates,
                        tier=tier,
                        arm_name=arm_name,
                        strategy=strat,
                        enable_slow_migration=enable_slow,
                        multiplier=mult,
                        extra_delay_ms=extra_ms,
                    )
                i6 = check_i6_paired_comparison(
                    tier_res["baseline_a_swrr"]["_arm_i6"],
                    tier_res["baseline_b_p2c"]["_arm_i6"],
                    tier_res["target_c_p2c_slow"]["_arm_i6"],
                )
                summary["tiers"][tier] = {
                    k: {fk: fv for fk, fv in v.items() if fk != "_arm_i6"}
                    for k, v in tier_res.items()
                }
                summary["tiers"][tier]["i6"] = i6

            (out_dir / "summary.json").write_text(
                json.dumps(summary, indent=2, ensure_ascii=False), encoding="utf-8"
            )
            print(json.dumps(summary, indent=2, ensure_ascii=False))
        finally:
            cluster.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
