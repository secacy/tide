"""M0 E0 环境与协议预检：验证 OS 限制、单 Mock 容量、gRPC HTTP/2 默认天花板与 100 路全功能基线 + pprof 流水线。"""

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
    collect_os_info,
    run_steady_stage,
)


def main() -> int:
    parser = argparse.ArgumentParser(description="M0 E0 environment, HTTP/2 ceiling, and 100-session baseline precheck")
    parser.add_argument(
        "--out",
        type=Path,
        default=REPO_ROOT / "docs/experiments/results/capacity-e0-precheck-2026-12-02",
    )
    args = parser.parse_args()
    out_dir: Path = args.out
    out_dir.mkdir(parents=True, exist_ok=True)

    os_info = collect_os_info()
    print(f"=== E0-1 OS Info: {json.dumps(os_info)} ===", flush=True)

    with tempfile.TemporaryDirectory(prefix="tide-e0-bin-") as tmp:
        bins = build_capacity_binaries(Path(tmp))
        report: dict[str, Any] = {"os_info": os_info}

        # E0-2：单 Mock Worker 500 路能力验证（确保 6 台总容量 >= 3000 路）。
        print("=== E0-2 Single Mock Worker 500-session capacity check ===", flush=True)
        single_mock = MockCluster(
            bins["mock"],
            count=1,
            log_dir=out_dir / "e0-2-single-mock/workers",
            enable_replay=True,
            max_concurrent_streams=2048,
            initial_window_size=1 << 20,
            initial_conn_window_size=8 << 20,
        )
        single_mock.start()
        try:
            report["e0_2_single_mock_500"] = run_steady_stage(
                bins,
                single_mock,
                out_dir / "e0-2-single-mock",
                concurrency=500,
                full_mode=True,
                ramp_s=12,
                steady_s=25,
                audio_s=10,
                loadgen_shards=2,
                grpc_initial_window_size=1 << 20,
                grpc_initial_conn_window_size=8 << 20,
            )
        finally:
            single_mock.stop()

        # E0-3a：实证 gRPC-Go 默认 MaxConcurrentStreams=100 天花板（6 台 Mock 默认参数跑 720 路）。
        print("=== E0-3a Default gRPC MaxConcurrentStreams=100 ceiling check (720 sessions) ===", flush=True)
        default_grpc_cluster = MockCluster(
            bins["mock"],
            count=6,
            log_dir=out_dir / "e0-3a-default-streams/workers",
            enable_replay=True,
            max_concurrent_streams=0,  # 保持 gRPC 默认值 (100)
        )
        default_grpc_cluster.start()
        try:
            report["e0_3a_default_grpc_streams_720"] = run_steady_stage(
                bins,
                default_grpc_cluster,
                out_dir / "e0-3a-default-streams",
                concurrency=720,
                full_mode=True,
                ramp_s=15,
                steady_s=25,
                audio_s=10,
                loadgen_shards=2,
            )
        finally:
            default_grpc_cluster.stop()

        # E0-3b：6 台 Mock 解除流数限制（4096），对比默认 64KB HTTP/2 窗口 vs 放大窗口 vs 2 连接（720 路全功能）。
        print("=== E0-3b 720-session HTTP/2 window & conn comparison (default vs 1MiB/8MiB vs 2 conns) ===", flush=True)
        cluster_def_win = MockCluster(
            bins["mock"],
            count=6,
            log_dir=out_dir / "e0-3b-default-win/workers",
            enable_replay=True,
            max_concurrent_streams=4096,
        )
        cluster_def_win.start()
        try:
            report["e0_3b_720_default_window"] = run_steady_stage(
                bins,
                cluster_def_win,
                out_dir / "e0-3b-default-win",
                concurrency=720,
                full_mode=True,
                ramp_s=15,
                steady_s=30,
                audio_s=20,
                loadgen_shards=2,
            )
        finally:
            cluster_def_win.stop()

        cluster_tuned_win = MockCluster(
            bins["mock"],
            count=6,
            log_dir=out_dir / "e0-3b-tuned-win/workers",
            enable_replay=True,
            max_concurrent_streams=4096,
            initial_window_size=1 << 20,
            initial_conn_window_size=8 << 20,
        )
        cluster_tuned_win.start()
        try:
            report["e0_3b_720_tuned_window_1conn"] = run_steady_stage(
                bins,
                cluster_tuned_win,
                out_dir / "e0-3b-tuned-win-1conn",
                concurrency=720,
                full_mode=True,
                ramp_s=15,
                steady_s=30,
                audio_s=20,
                loadgen_shards=2,
                grpc_initial_window_size=1 << 20,
                grpc_initial_conn_window_size=8 << 20,
                grpc_conns_per_worker=1,
            )
            report["e0_3b_720_tuned_window_2conns"] = run_steady_stage(
                bins,
                cluster_tuned_win,
                out_dir / "e0-3b-tuned-win-2conns",
                concurrency=720,
                full_mode=True,
                ramp_s=15,
                steady_s=30,
                audio_s=20,
                loadgen_shards=2,
                grpc_initial_window_size=1 << 20,
                grpc_initial_conn_window_size=8 << 20,
                grpc_conns_per_worker=2,
            )
            # E0-4：100 路全功能生产路径基线 + pprof 自动化抓取流水线验证（供 Q1 定标）。
            print("=== E0-4 100-session full-mode baseline + pprof pipeline check ===", flush=True)
            report["e0_4_baseline_100_full"] = run_steady_stage(
                bins,
                cluster_tuned_win,
                out_dir / "e0-4-baseline-100-full",
                concurrency=100,
                full_mode=True,
                ramp_s=10,
                steady_s=30,
                audio_s=20,
                loadgen_shards=1,
                capture_pprof=True,
                pprof_cpu_s=10,
                pprof_trace_s=2,
                grpc_initial_window_size=1 << 20,
                grpc_initial_conn_window_size=8 << 20,
                grpc_conns_per_worker=1,
            )
        finally:
            cluster_tuned_win.stop()

    (out_dir / "summary.json").write_text(
        json.dumps(report, indent=2, ensure_ascii=False), encoding="utf-8"
    )
    print(json.dumps(report, indent=2, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
