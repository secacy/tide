"""M4 E3：无注入 10 路真实 ASR >=30 分钟稳态误触发长跑（含多段长静音与交错说话），校验 I3 与 I2。"""

from __future__ import annotations

import argparse
from concurrent.futures import ThreadPoolExecutor
import json
from pathlib import Path
import tempfile
import threading
import time
from typing import Any
import urllib.request

from p2c_m1_eval import (
    DEFAULT_MODEL_DIR,
    DEFAULT_PCM_60S,
    GatewayInstance,
    SherpaCluster,
    build_binaries,
    extract_partial_ms,
    free_port,
    run_loadgen,
)
from p2c_m3_eval import PCM_4S_BYTES, build_i2_payload, configure_target_c
from slow_migration_check import (
    check_i2_resources,
    check_i3_no_false_triggers,
    summarize_latencies,
)

REPO_ROOT = Path(__file__).resolve().parents[2]
BYTES_PER_SEC = 32_000  # 16kHz mono S16LE


def build_interleaved_pcm_variants(out_dir: Path, speech_60s: bytes, session_seconds: int = 180) -> list[Path]:
    """构造 5 种真实中文语音 + 长静音交错变体（默认 180s，跨 9 个 640KB 段）。"""
    def sp(sec: float) -> bytes:
        n = max(3200, int(sec * BYTES_PER_SEC))
        n -= n % 2
        if n <= len(speech_60s):
            return speech_60s[:n]
        reps = (n // len(speech_60s)) + 1
        return (speech_60s * reps)[:n]

    def sil(sec: float) -> bytes:
        n = max(3200, int(sec * BYTES_PER_SEC))
        n -= n % 2
        return b"\x00" * n

    scale = session_seconds / 180.0
    patterns = [
        sp(45 * scale) + sil(45 * scale) + sp(45 * scale) + sil(45 * scale),
        sil(30 * scale) + sp(60 * scale) + sil(60 * scale) + sp(30 * scale),
        sp(30 * scale) + sil(60 * scale) + sp(30 * scale) + sil(30 * scale) + sp(30 * scale),
        sil(45 * scale) + sp(45 * scale) + sil(45 * scale) + sp(45 * scale),
        sp(60 * scale) + sil(60 * scale) + sp(60 * scale),
    ]
    paths: list[Path] = []
    for i, data in enumerate(patterns):
        p = out_dir / f"soak{session_seconds}s-v{i}.pcm"
        p.write_bytes(data)
        paths.append(p)
    return paths


def fetch_metrics_text(metrics_http: str) -> str:
    with urllib.request.urlopen(f"{metrics_http}/metrics", timeout=5.0) as resp:
        return resp.read().decode("utf-8", errors="replace")


def main() -> int:
    parser = argparse.ArgumentParser(description="M4 E3 >=30-min clean ASR soak with long silence (I3 & I2)")
    parser.add_argument(
        "--out",
        type=Path,
        default=REPO_ROOT / "docs/experiments/results/m4-e3-soak-30m-r2-2026-12-01",
    )
    parser.add_argument("--model-dir", type=Path, default=DEFAULT_MODEL_DIR)
    parser.add_argument("--concurrency", type=int, default=10, help="Concurrent ASR client lanes")
    parser.add_argument("--rounds", type=int, default=10, help="Sessions per lane (10 rounds x 180s = 30 min)")
    parser.add_argument("--session-seconds", type=int, default=180, help="Audio length per session in seconds")
    parser.add_argument("--stagger-s", type=float, default=3.0, help="Initial stagger between lanes")
    args = parser.parse_args()
    out_dir: Path = args.out
    out_dir.mkdir(parents=True, exist_ok=True)

    raw_60s = DEFAULT_PCM_60S.read_bytes()
    pcm_variants = build_interleaved_pcm_variants(out_dir, raw_60s, session_seconds=args.session_seconds)
    pcm_probe = out_dir / "probe4s.pcm"
    pcm_probe.write_bytes(raw_60s[:PCM_4S_BYTES])

    with tempfile.TemporaryDirectory(prefix="tide-m4-e3-bin-") as tmp:
        bins = build_binaries(Path(tmp))
        cluster = SherpaCluster(bins["worker"], args.model_dir, count=6, log_dir=out_dir / "workers")
        cluster.start()
        metrics_port = free_port()
        metrics_listen = f"127.0.0.1:{metrics_port}"
        gw = GatewayInstance(
            bins["gateway"],
            cluster,
            "p2c_ewma",
            out_dir / "gateway.log",
            seed=42,
            sustained_window="2s",
            cooldown="30s",
            fence_interval="250ms",
        )
        configure_target_c(gw)
        gw.extra_flags.append(f"-metrics-listen={metrics_listen}")
        try:
            gw.start()
            gw._stop_poll.set()
            if gw._poll_thread is not None:
                gw._poll_thread.join(timeout=2.0)

            soak_timeline: list[dict[str, Any]] = []
            timeline_jsonl = out_dir / "timeline_5s.jsonl"
            timeline_jsonl.write_text("", encoding="utf-8")
            stop_sample = threading.Event()
            t_start = time.monotonic()

            def light_sampler() -> None:
                while not stop_sample.is_set():
                    try:
                        snap = gw.workers_snapshot()
                        elapsed = round(time.monotonic() - t_start, 1)
                        frame = {
                            "at_s": elapsed,
                            "workers": [
                                {
                                    "worker_id": w["worker_id"],
                                    "health": w["health"],
                                    "ewma_ms": round(float(w["ewma_ms"]), 2),
                                    "active_leases": w["active_leases"],
                                    "catching_up": w["catching_up"],
                                    "decode_samples": w["decode_samples"],
                                    "admissions": w["admissions"],
                                }
                                for w in snap.get("workers", [])
                            ],
                            "health_events_count": len(snap.get("health_events", [])),
                            "slow_events_count": len(snap.get("slow_migration_events", [])),
                            "failover": snap.get("failover", {}),
                        }
                        soak_timeline.append(frame)
                        with timeline_jsonl.open("a", encoding="utf-8") as tf:
                            tf.write(json.dumps(frame) + "\n")
                    except Exception:
                        pass
                    stop_sample.wait(5.0)

            sampler_thread = threading.Thread(target=light_sampler, daemon=True)
            sampler_thread.start()

            all_reports: list[dict[str, Any]] = []
            reports_lock = threading.Lock()
            completed_rounds = 0
            total_planned = args.concurrency * args.rounds

            def run_lane(lane_id: int) -> None:
                nonlocal completed_rounds
                if args.stagger_s > 0:
                    time.sleep(lane_id * args.stagger_s)
                for r_idx in range(args.rounds):
                    pcm_path = pcm_variants[(lane_id + r_idx) % len(pcm_variants)]
                    reps = run_loadgen(
                        bins["loadgen"],
                        gw.ws_url,
                        pcm_path,
                        sessions=1,
                        interval="0s",
                        timeout=f"{max(90, args.session_seconds + 120)}s",
                    )
                    with reports_lock:
                        for rep in reps:
                            rep["lane"] = lane_id
                            rep["round"] = r_idx
                            rep["variant"] = pcm_path.name
                            all_reports.append(rep)
                        completed_rounds += 1
                        if completed_rounds % max(1, min(10, total_planned)) == 0:
                            elapsed_m = (time.monotonic() - t_start) / 60.0
                            ok_so_far = sum(1 for r in all_reports if r.get("outcome") == "completed")
                            print(
                                f"[E3 soak] {completed_rounds}/{total_planned} sessions done (ok={ok_so_far}, {elapsed_m:.1f} min)",
                                flush=True,
                            )
                            (out_dir / "progress.json").write_text(
                                json.dumps(
                                    {
                                        "completed_rounds": completed_rounds,
                                        "total_planned": total_planned,
                                        "sessions_ok": ok_so_far,
                                        "elapsed_min": round(elapsed_m, 2),
                                    },
                                    indent=2,
                                ),
                                encoding="utf-8",
                            )

            print(
                f"=== E3 Soak starting: {args.concurrency} lanes x {args.rounds} rounds x {args.session_seconds}s (~{args.rounds * args.session_seconds / 60.0:.1f} min) ===",
                flush=True,
            )
            with ThreadPoolExecutor(max_workers=args.concurrency) as pool:
                futs = [pool.submit(run_lane, i) for i in range(args.concurrency)]
                for f in futs:
                    f.result()

            duration_s = round(time.monotonic() - t_start, 2)
            stop_sample.set()
            sampler_thread.join(timeout=2.0)

            snap_post = gw.workers_snapshot()
            gw_post = gw.gateway_snapshot()
            metrics_error = ""
            try:
                metrics_text = fetch_metrics_text(f"http://{metrics_listen}")
                (out_dir / "metrics_post_soak.prom").write_text(metrics_text, encoding="utf-8")
            except Exception as exc:
                metrics_error = str(exc)

            # 结束 6 路新会话探针验证 I2。
            probe_reports = run_loadgen(
                bins["loadgen"],
                gw.ws_url,
                pcm_probe,
                sessions=6,
                interval="100ms",
                timeout="60s",
            )
            snap_end = gw.workers_snapshot()
            gw_end = gw.gateway_snapshot()

            # 构造 I3 事件集合（合并 health_events 与 slow_migration_events）。
            i3_events: list[dict[str, Any]] = []
            for e in snap_post.get("health_events", []):
                i3_events.append(
                    {
                        "kind": "health_transition",
                        "worker_id": e.get("worker_id"),
                        "from": e.get("from"),
                        "to": e.get("to"),
                        "reason": e.get("reason"),
                    }
                )
            for e in snap_post.get("slow_migration_events", []):
                i3_events.append(
                    {
                        "kind": e.get("kind"),
                        "reason": e.get("reason"),
                        "session_id": e.get("session_id"),
                    }
                )

            i3 = check_i3_no_false_triggers(i3_events)
            i2 = check_i2_resources(
                build_i2_payload(snap_end, gw_end),
                snap_end["workers"],
                [{"session_id": f"p{p.get('session')}", "outcome": p.get("outcome")} for p in probe_reports],
            )

            all_ms, sess_p95s = extract_partial_ms(all_reports)
            peak_ewma: dict[str, float] = {wid: 0.0 for wid in cluster.grpc_addrs}
            for frame in soak_timeline:
                for w in frame.get("workers", []):
                    wid = w["worker_id"]
                    peak_ewma[wid] = max(peak_ewma.get(wid, 0.0), float(w.get("ewma_ms", 0.0)))

            completed = sum(1 for r in all_reports if r.get("outcome") == "completed")
            fused = sum(1 for r in all_reports if r.get("failure_code") == "audio_backlog_exceeded")
            total_decode_samples = sum(int(w.get("decode_samples", 0)) for w in snap_post.get("workers", []))

            summary = {
                "scenario": "e3_clean_soak",
                "concurrency": args.concurrency,
                "rounds_per_lane": args.rounds,
                "session_duration_s": args.session_seconds,
                "wall_duration_seconds": duration_s,
                "wall_duration_minutes": round(duration_s / 60.0, 2),
                "sessions_total": len(all_reports),
                "sessions_completed": completed,
                "sessions_fused": fused,
                "total_decode_samples": total_decode_samples,
                "metrics_error": metrics_error,
                "workers_peak_ewma_ms": {k: round(v, 2) for k, v in peak_ewma.items()},
                "workers_end_snapshot": snap_post.get("workers", []),
                "overall_partial": summarize_latencies(all_ms),
                "per_session_p95_summary": summarize_latencies(sess_p95s),
                "health_events": snap_post.get("health_events", []),
                "slow_migration_events": snap_post.get("slow_migration_events", []),
                "failover_post_soak": snap_post.get("failover", {}),
                "gateway_post_soak": gw_post,
                "i3": i3,
                "i2": i2,
                "passed": bool(
                    i3["passed"]
                    and i2["passed"]
                    and completed == len(all_reports)
                    and fused == 0
                ),
            }
            (out_dir / "timeline_5s.json").write_text(json.dumps(soak_timeline, indent=2), encoding="utf-8")
            (out_dir / "summary.json").write_text(json.dumps(summary, indent=2, ensure_ascii=False), encoding="utf-8")
            print(json.dumps(summary, indent=2, ensure_ascii=False))
            return 0 if summary["passed"] else 1
        finally:
            gw.stop()
            cluster.stop()


if __name__ == "__main__":
    raise SystemExit(main())
