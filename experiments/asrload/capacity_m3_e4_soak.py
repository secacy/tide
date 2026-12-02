"""M3 E4 高频换场稳态与防泄漏长跑脚本：在优化后 80% 达标容量档连续压测 15 分钟并验证零泄漏。"""

from __future__ import annotations

import argparse
import json
from pathlib import Path
import tempfile
from typing import Any

from capacity_harness import (
    MockCluster,
    build_capacity_binaries,
    run_steady_stage,
)
from capacity_m1_eval import (
    GRPC_CONN_WIN,
    GRPC_WIN,
    SLO_P95_MS,
    SLO_P99_MS,
    compact_stage_row,
    ramp_for,
    shards_for,
)


def linear_slope_per_min(xs_s: list[float], ys: list[float]) -> float:
    """计算时间序列的线性回归斜率（单位：每分钟变化量），用于量化稳态漂移。"""
    n = len(xs_s)
    if n < 2:
        return 0.0
    xs_m = [x / 60.0 for x in xs_s]
    mx = sum(xs_m) / n
    my = sum(ys) / n
    num = sum((x - mx) * (y - my) for x, y in zip(xs_m, ys))
    den = sum((x - mx) ** 2 for x in xs_m)
    return round(num / den, 4) if den > 0 else 0.0


def analyze_soak_series(series: list[dict[str, Any]], ramp_s: int) -> dict[str, Any]:
    """剔除前 30s 稳态过渡段后，计算 Live Heap / RSS / Goroutine / FD 的斜率与前后半窗比值。"""
    settled = [p for p in series if float(p.get("at_s", 0.0)) >= ramp_s + 30.0]
    if len(settled) < 4:
        settled = series
    xs = [float(p["at_s"]) for p in settled]
    heaps_mib = [float(p["live_heap_bytes"]) / (1024 * 1024) for p in settled]
    rss_mib = [float(p["rss_mib"]) for p in settled]
    goros = [float(p["num_goroutine"]) for p in settled]
    fd_pts = [(float(p["at_s"]), float(p["open_fds"])) for p in settled if "open_fds" in p and p["open_fds"] >= 0]

    def half_stats(vals: list[float]) -> dict[str, float]:
        if not vals:
            return {"first_half_avg": 0.0, "second_half_avg": 0.0, "ratio": 1.0, "min": 0.0, "max": 0.0}
        mid = max(1, len(vals) // 2)
        h1 = sum(vals[:mid]) / mid
        h2 = sum(vals[mid:]) / max(1, len(vals) - mid)
        return {
            "first_half_avg": round(h1, 2),
            "second_half_avg": round(h2, 2),
            "ratio": round(h2 / h1, 4) if h1 > 0 else 1.0,
            "min": round(min(vals), 2),
            "max": round(max(vals), 2),
        }

    return {
        "settled_samples": len(settled),
        "live_heap_mib": {
            **half_stats(heaps_mib),
            "slope_mib_per_min": linear_slope_per_min(xs, heaps_mib),
        },
        "rss_mib": {
            **half_stats(rss_mib),
            "slope_mib_per_min": linear_slope_per_min(xs, rss_mib),
        },
        "goroutines": {
            **half_stats(goros),
            "slope_per_min": linear_slope_per_min(xs, goros),
        },
        "open_fds": {
            **half_stats([y for _, y in fd_pts]),
            "slope_per_min": linear_slope_per_min([x for x, _ in fd_pts], [y for _, y in fd_pts]),
        },
    }


def main() -> int:
    parser = argparse.ArgumentParser(description="M3 E4 high-churn anti-leak soak test")
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--concurrency", type=int, default=1000)
    parser.add_argument("--steady-s", type=int, default=900)
    parser.add_argument("--audio-s", type=int, default=10)
    parser.add_argument("--cancel-rate", type=float, default=0.10)
    args = parser.parse_args()

    out_dir: Path = args.out
    out_dir.mkdir(parents=True, exist_ok=True)
    ramp_s = max(ramp_for(args.concurrency, args.audio_s), 35)
    shards = shards_for(args.concurrency)

    with tempfile.TemporaryDirectory(prefix="tide-m3-e4-") as tmp:
        bins = build_capacity_binaries(Path(tmp))
        cluster = MockCluster(
            bins["mock"],
            count=6,
            log_dir=out_dir / "workers",
            enable_replay=True,
            max_concurrent_streams=4096,
            initial_window_size=GRPC_WIN,
            initial_conn_window_size=GRPC_CONN_WIN,
        )
        cluster.start()
        try:
            print(
                f"=== [E4 soak] N={args.concurrency} steady={args.steady_s}s ramp={ramp_s}s audio={args.audio_s}s cancel_rate={args.cancel_rate} shards={shards} ===",
                flush=True,
            )
            res = run_steady_stage(
                bins,
                cluster,
                out_dir / "soak",
                concurrency=args.concurrency,
                full_mode=True,
                ramp_s=ramp_s,
                steady_s=args.steady_s,
                audio_s=args.audio_s,
                cancel_rate=args.cancel_rate,
                loadgen_shards=shards,
                slo_p95_ms=SLO_P95_MS,
                slo_p99_ms=SLO_P99_MS,
                capture_pprof=False,
                grpc_initial_window_size=GRPC_WIN,
                grpc_initial_conn_window_size=GRPC_CONN_WIN,
                grpc_conns_per_worker=1,
            )
        finally:
            cluster.stop()

    series = json.loads((out_dir / "soak" / "steady_series.json").read_text(encoding="utf-8"))
    trend = analyze_soak_series(series, ramp_s)
    # 归档每 15s 降采样后的时间线，便于复算与绘图。
    timeline_15s = [p for i, p in enumerate(series) if i % 3 == 0]
    summary = {
        "experiment": "E4_high_churn_soak",
        "concurrency": args.concurrency,
        "steady_seconds": args.steady_s,
        "ramp_seconds": ramp_s,
        "audio_seconds": args.audio_s,
        "cancel_rate": args.cancel_rate,
        "compact": compact_stage_row(res),
        "baseline": res["baseline"],
        "post_gc": res["post_gc"],
        "trend": trend,
        "i1": res["i1"],
        "i2": res["i2"],
        "i3": res["i3"],
        "i4": res["i4"],
        "i5": res["i5"],
        "all_passed": res["all_passed"],
        "timeline_15s": timeline_15s,
    }
    (out_dir / "summary.json").write_text(json.dumps(summary, indent=2, ensure_ascii=False), encoding="utf-8")
    print(f"=== [E4 soak] DONE all_passed={res['all_passed']} ===", flush=True)
    print(json.dumps({"compact": summary["compact"], "trend": trend, "i5": res["i5"]}, indent=2), flush=True)
    return 0 if res["all_passed"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
