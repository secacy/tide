"""M1：E1 容量阶梯扫描（全功能生产路径 vs 精简转发路径，冻结 SLO: P95<5ms / P99<15ms）与 E2 拐点深度 pprof/trace 归因。"""

from __future__ import annotations

import argparse
import json
from pathlib import Path
import subprocess
import tempfile
import time
from typing import Any

from capacity_harness import (
    REPO_ROOT,
    MockCluster,
    build_capacity_binaries,
    collect_os_info,
    run_steady_stage,
)

# 已冻结的 Q1 SLO 门槛（不得事后放宽）。
SLO_P95_MS = 5.0
SLO_P99_MS = 15.0
GRPC_WIN = 1 << 20        # 1 MiB 单流窗口（E0-3b 实测选定）
GRPC_CONN_WIN = 8 << 20   # 8 MiB 单连接窗口


def shards_for(concurrency: int) -> int:
    """按每 ~200 路 1 个独立 loadgen 进程拆片，确保高并发下客户端不先饱和。"""
    return max(1, min(10, (concurrency + 199) // 200))


def ramp_for(concurrency: int, audio_s: int) -> int:
    """保证爬坡 >= 音频时长且每秒建连速率远低于 macOS somaxconn=128。"""
    return max(audio_s + 2, min(50, int(concurrency / 35) + 5))


def extract_pprof_tables(pprof_dir: Path, gw_bin: Path) -> dict[str, str]:
    """调用 go tool pprof 自动解析 Top 15 热点文本表，方便直接归因。"""
    specs = [
        ("cpu", "cpu.pb.gz", []),
        ("alloc_space", "allocs.pb.gz", ["-sample_index=alloc_space"]),
        ("alloc_objects", "allocs.pb.gz", ["-sample_index=alloc_objects"]),
        ("inuse_space", "heap.pb.gz", ["-sample_index=inuse_space"]),
        ("mutex", "mutex.pb.gz", ["-sample_index=delay"]),
        ("block", "block.pb.gz", ["-sample_index=delay"]),
        ("goroutine", "goroutine.pb.gz", []),
    ]
    tables: dict[str, str] = {}
    for name, fname, extra in specs:
        fpath = pprof_dir / fname
        if not fpath.exists():
            continue
        cmd = ["go", "tool", "pprof", "-top", "-nodecount=15", *extra, str(gw_bin), str(fpath)]
        proc = subprocess.run(cmd, capture_output=True, text=True, check=False)
        text = proc.stdout if proc.returncode == 0 else f"ERROR: {proc.stderr}"
        tables[name] = text
        (pprof_dir / f"top_{name}.txt").write_text(text, encoding="utf-8")
    return tables


def compact_stage_row(res: dict[str, Any]) -> dict[str, Any]:
    rd = res["runtime_diff"]
    lg = res["loadgen"]
    sr = res["steady_resources"]
    return {
        "concurrency": res["concurrency"],
        "mode": res["mode"],
        "audio_seconds": res["audio_seconds"],
        "all_passed": res["all_passed"],
        "i1": res["i1"]["passed"],
        "i2": res["i2"]["passed"],
        "i3": res["i3"]["passed"],
        "i4": res["i4"]["passed"],
        "i5": res["i5"]["passed"],
        "sessions_steady": lg["sessions_steady_window"],
        "sessions_failed": lg["sessions_failed"],
        "send_lag_p99_ms": lg["send_lag_p99_ms"],
        "internal_p95_ms": rd["internal_total_upper_p95_ms"],
        "internal_p99_ms": rd["internal_total_upper_p99_ms"],
        "client_p95_ms": lg["client_partial_p95_ms"],
        "client_p99_ms": lg["client_partial_p99_ms"],
        "alloc_rate_mb_s": rd["alloc_rate_mb_s"],
        "gc_per_min": rd["gc_cycles_per_min"],
        "gc_cpu_pct": round(rd["gc_cpu_fraction"] * 100.0, 3),
        "stw_p99_ms": rd["stw_ms"]["p99_ms"],
        "avg_heap_mib": sr["avg_live_heap_mib"],
        "heap_kib_per_sess": sr["per_session_live_heap_kib"],
        "peak_rss_mib": sr["peak_rss_mib"],
        "rss_kib_per_sess": sr["per_session_rss_kib"],
        "goroutines_per_sess": sr["per_session_goroutines"],
        "avg_gw_cpu_pct": sr["avg_gw_pcpu"],
        "loadgen_cpu_peak_pct": lg["loadgen_total_cpu_peak_pct"],
    }


def main() -> int:
    parser = argparse.ArgumentParser(description="M1 E1 capacity ladder (full vs lean) + E2 pprof attribution")
    parser.add_argument(
        "--out",
        type=Path,
        default=REPO_ROOT / "docs/experiments/results/capacity-m1-e1-e2-r2-2026-12-02",
    )
    parser.add_argument("--steady-s", type=int, default=120, help="Steady-state observation window per ladder step")
    parser.add_argument(
        "--full-ladder",
        type=str,
        default="250,500,750,1000,1250,1500,1750,2000,2500",
        help="Comma-separated concurrency steps for full production mode",
    )
    args = parser.parse_args()
    out_dir: Path = args.out
    out_dir.mkdir(parents=True, exist_ok=True)

    t_all = time.monotonic()
    progress_path = out_dir / "progress.json"
    summary: dict[str, Any] = {
        "os_info": collect_os_info(),
        "slo": {"p95_ms": SLO_P95_MS, "p99_ms": SLO_P99_MS, "stw_p99_ms": 10.0},
        "grpc_config": {"initial_window_size": GRPC_WIN, "initial_conn_window_size": GRPC_CONN_WIN, "conns_per_worker": 1},
        "e1_full_20s": [],
        "e1_full_30s_best": None,
        "e1_lean_20s": [],
        "e2_profiles": {},
    }

    def save_progress(phase: str) -> None:
        summary["last_phase"] = phase
        summary["elapsed_minutes"] = round((time.monotonic() - t_all) / 60.0, 2)
        progress_path.write_text(json.dumps(summary, indent=2, ensure_ascii=False), encoding="utf-8")

    with tempfile.TemporaryDirectory(prefix="tide-m1-bin-") as tmp:
        bins = build_capacity_binaries(Path(tmp))

        # 1. E1 全功能生产路径阶梯扫描（20s 满段，120s 稳态）。
        full_ladder = [int(x.strip()) for x in args.full_ladder.split(",") if x.strip()]
        full_cluster = MockCluster(
            bins["mock"],
            count=6,
            log_dir=out_dir / "workers-full",
            enable_replay=True,
            max_concurrent_streams=4096,
            initial_window_size=GRPC_WIN,
            initial_conn_window_size=GRPC_CONN_WIN,
        )
        full_cluster.start()
        best_full: int | None = None
        inflection_full: int | None = None
        post_inflection_steps = 0
        try:
            for n in full_ladder:
                ramp_s = ramp_for(n, 20)
                shards = shards_for(n)
                print(
                    f"=== [E1 Full 20s] N={n} (ramp={ramp_s}s, steady={args.steady_s}s, shards={shards}) ===",
                    flush=True,
                )
                res = run_steady_stage(
                    bins,
                    full_cluster,
                    out_dir / f"e1-full-20s-n{n}",
                    concurrency=n,
                    full_mode=True,
                    ramp_s=ramp_s,
                    steady_s=args.steady_s,
                    audio_s=20,
                    loadgen_shards=shards,
                    slo_p95_ms=SLO_P95_MS,
                    slo_p99_ms=SLO_P99_MS,
                    capture_pprof=False,
                    grpc_initial_window_size=GRPC_WIN,
                    grpc_initial_conn_window_size=GRPC_CONN_WIN,
                    grpc_conns_per_worker=1,
                )
                row = compact_stage_row(res)
                summary["e1_full_20s"].append(row)
                print(f"  -> {json.dumps(row)}", flush=True)
                save_progress(f"e1_full_20s_n{n}")

                if res["all_passed"]:
                    best_full = n
                else:
                    if inflection_full is None:
                        inflection_full = n
                    post_inflection_steps += 1
                    # 拐点后再多观察 1 档即停，确认恶化斜率即可。
                    if post_inflection_steps >= 2:
                        break

            # 2. Q2 验证：在全功能最高达标档补跑一组 30s 跨段保留验证最坏稳态活堆。
            if best_full is not None:
                ramp_30 = ramp_for(best_full, 30)
                print(f"=== [E1 Full 30s Cross-Segment] N={best_full} (ramp={ramp_30}s) ===", flush=True)
                res30 = run_steady_stage(
                    bins,
                    full_cluster,
                    out_dir / f"e1-full-30s-n{best_full}",
                    concurrency=best_full,
                    full_mode=True,
                    ramp_s=ramp_30,
                    steady_s=90,
                    audio_s=30,
                    loadgen_shards=shards_for(best_full),
                    slo_p95_ms=SLO_P95_MS,
                    slo_p99_ms=SLO_P99_MS,
                    capture_pprof=False,
                    grpc_initial_window_size=GRPC_WIN,
                    grpc_initial_conn_window_size=GRPC_CONN_WIN,
                    grpc_conns_per_worker=1,
                )
                summary["e1_full_30s_best"] = compact_stage_row(res30)
                print(f"  -> {json.dumps(summary['e1_full_30s_best'])}", flush=True)
                save_progress(f"e1_full_30s_n{best_full}")

            # 3. E2 拐点深度 Profile 归因（最高达标档 + 首个拐点档）。
            profile_targets: list[tuple[str, int]] = []
            if best_full is not None:
                profile_targets.append(("best_passing", best_full))
            if inflection_full is not None:
                profile_targets.append(("first_inflection", inflection_full))
            elif best_full is not None:
                profile_targets.append(("top_tested", best_full))

            for tag, n in profile_targets:
                pdir = out_dir / f"e2-profile-{tag}-n{n}"
                ramp_p = ramp_for(n, 20)
                print(f"=== [E2 Profile] {tag} N={n} (cpu=30s + trace=5s + allocs/heap/mutex/block/goroutine) ===", flush=True)
                pres = run_steady_stage(
                    bins,
                    full_cluster,
                    pdir,
                    concurrency=n,
                    full_mode=True,
                    ramp_s=ramp_p,
                    steady_s=55,
                    audio_s=20,
                    loadgen_shards=shards_for(n),
                    slo_p95_ms=SLO_P95_MS,
                    slo_p99_ms=SLO_P99_MS,
                    capture_pprof=True,
                    pprof_cpu_s=30,
                    pprof_trace_s=5,
                    grpc_initial_window_size=GRPC_WIN,
                    grpc_initial_conn_window_size=GRPC_CONN_WIN,
                    grpc_conns_per_worker=1,
                )
                tables = extract_pprof_tables(pdir / "pprof", bins["gateway"])
                summary["e2_profiles"][f"{tag}_n{n}"] = {
                    "concurrency": n,
                    "pprof_captured": pres["pprof_captured"],
                    "steady_resources": pres["steady_resources"],
                    "runtime_diff": pres["runtime_diff"],
                    "top_tables": tables,
                }
                save_progress(f"e2_profile_{tag}_n{n}")
        finally:
            full_cluster.stop()

        # 4. E1 精简转发路径对照（关闭 Failover 重放与 Fence/EWMA，量化有状态高可用的成本）。
        lean_candidates = {250, 500, 1000}
        if best_full is not None:
            lean_candidates.add(best_full)
        if inflection_full is not None:
            lean_candidates.add(inflection_full)
        lean_ladder = sorted(lean_candidates)

        lean_cluster = MockCluster(
            bins["mock"],
            count=6,
            log_dir=out_dir / "workers-lean",
            enable_replay=False,
            max_concurrent_streams=4096,
            initial_window_size=GRPC_WIN,
            initial_conn_window_size=GRPC_CONN_WIN,
        )
        lean_cluster.start()
        try:
            for n in lean_ladder:
                ramp_s = ramp_for(n, 20)
                shards = shards_for(n)
                print(
                    f"=== [E1 Lean 20s] N={n} (ramp={ramp_s}s, steady={args.steady_s}s, shards={shards}) ===",
                    flush=True,
                )
                res = run_steady_stage(
                    bins,
                    lean_cluster,
                    out_dir / f"e1-lean-20s-n{n}",
                    concurrency=n,
                    full_mode=False,
                    ramp_s=ramp_s,
                    steady_s=args.steady_s,
                    audio_s=20,
                    loadgen_shards=shards,
                    slo_p95_ms=SLO_P95_MS,
                    slo_p99_ms=SLO_P99_MS,
                    capture_pprof=False,
                    grpc_initial_window_size=GRPC_WIN,
                    grpc_initial_conn_window_size=GRPC_CONN_WIN,
                    grpc_conns_per_worker=1,
                )
                row = compact_stage_row(res)
                summary["e1_lean_20s"].append(row)
                print(f"  -> {json.dumps(row)}", flush=True)
                save_progress(f"e1_lean_20s_n{n}")
        finally:
            lean_cluster.stop()

    summary["best_full_concurrency"] = best_full
    summary["first_inflection_concurrency"] = inflection_full
    summary["elapsed_minutes"] = round((time.monotonic() - t_all) / 60.0, 2)
    (out_dir / "summary.json").write_text(
        json.dumps(summary, indent=2, ensure_ascii=False), encoding="utf-8"
    )
    print(f"=== M1 Complete in {summary['elapsed_minutes']} min: best_full={best_full}, inflection={inflection_full} ===", flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
