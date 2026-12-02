"""M2 E3 定向优化 A/B 对照脚本：在相同拐点档位重复验证每项优化收益，并支持阶梯重扫与 pprof 复检。"""

from __future__ import annotations

import argparse
import json
from pathlib import Path
import tempfile
from typing import Any

from capacity_harness import (
    REPO_ROOT,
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
    extract_pprof_tables,
    ramp_for,
    shards_for,
)


def parse_env_list(items: list[str]) -> dict[str, str]:
    out: dict[str, str] = {}
    for item in items:
        if "=" in item:
            k, v = item.split("=", 1)
            out[k.strip()] = v.strip()
    return out


def main() -> int:
    parser = argparse.ArgumentParser(description="M2 E3 targeted optimization A/B benchmark")
    parser.add_argument("--tag", type=str, required=True, help="Experiment tag, e.g. opt1-lock, opt2-alloc, opt3-gc")
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--ladder", type=str, default="1000,1250", help="Comma-separated concurrency levels")
    parser.add_argument("--repeats", type=int, default=1, help="Repeats per concurrency level")
    parser.add_argument("--steady-s", type=int, default=60, help="Steady window duration in seconds")
    parser.add_argument("--audio-s", type=int, default=20, help="Audio duration per session in seconds")
    parser.add_argument("--profile-at", type=int, default=0, help="If >0, capture pprof at this concurrency")
    parser.add_argument("--env", action="append", default=[], help="Extra env KEY=VAL for Gateway (repeatable)")
    args = parser.parse_args()

    out_dir: Path = args.out
    out_dir.mkdir(parents=True, exist_ok=True)
    extra_env = parse_env_list(args.env)
    ladder = [int(x.strip()) for x in args.ladder.split(",") if x.strip()]

    summary: dict[str, Any] = {
        "tag": args.tag,
        "extra_env": extra_env,
        "slo": {"p95_ms": SLO_P95_MS, "p99_ms": SLO_P99_MS, "stw_p99_ms": 10.0},
        "runs": [],
        "profile": None,
    }

    with tempfile.TemporaryDirectory(prefix=f"tide-m2-{args.tag}-") as tmp:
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
            for n in ladder:
                for rep in range(1, args.repeats + 1):
                    rdir = out_dir / f"n{n}-r{rep}"
                    ramp_s = ramp_for(n, args.audio_s)
                    shards = shards_for(n)
                    print(
                        f"=== [{args.tag}] N={n} rep={rep}/{args.repeats} (ramp={ramp_s}s, steady={args.steady_s}s, shards={shards}, env={extra_env}) ===",
                        flush=True,
                    )
                    res = run_steady_stage(
                        bins,
                        cluster,
                        rdir,
                        concurrency=n,
                        full_mode=True,
                        ramp_s=ramp_s,
                        steady_s=args.steady_s,
                        audio_s=args.audio_s,
                        loadgen_shards=shards,
                        slo_p95_ms=SLO_P95_MS,
                        slo_p99_ms=SLO_P99_MS,
                        capture_pprof=False,
                        grpc_initial_window_size=GRPC_WIN,
                        grpc_initial_conn_window_size=GRPC_CONN_WIN,
                        grpc_conns_per_worker=1,
                        extra_env=extra_env,
                    )
                    row = compact_stage_row(res)
                    row["repeat"] = rep
                    summary["runs"].append(row)
                    print(f"  -> {json.dumps(row)}", flush=True)

            if args.profile_at > 0:
                n = args.profile_at
                pdir = out_dir / f"profile-n{n}"
                print(f"=== [{args.tag}] Capturing pprof at N={n} ===", flush=True)
                pres = run_steady_stage(
                    bins,
                    cluster,
                    pdir,
                    concurrency=n,
                    full_mode=True,
                    ramp_s=ramp_for(n, args.audio_s),
                    steady_s=45,
                    audio_s=args.audio_s,
                    loadgen_shards=shards_for(n),
                    slo_p95_ms=SLO_P95_MS,
                    slo_p99_ms=SLO_P99_MS,
                    capture_pprof=True,
                    pprof_cpu_s=25,
                    pprof_trace_s=0,
                    grpc_initial_window_size=GRPC_WIN,
                    grpc_initial_conn_window_size=GRPC_CONN_WIN,
                    grpc_conns_per_worker=1,
                    extra_env=extra_env,
                )
                tables = extract_pprof_tables(pdir / "pprof", bins["gateway"])
                summary["profile"] = {
                    "concurrency": n,
                    "pprof_captured": pres["pprof_captured"],
                    "steady_resources": pres["steady_resources"],
                    "runtime_diff": pres["runtime_diff"],
                    "top_tables": tables,
                }
        finally:
            cluster.stop()

    (out_dir / "summary.json").write_text(
        json.dumps(summary, indent=2, ensure_ascii=False), encoding="utf-8"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
