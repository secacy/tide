"""M4 E6：真实 macOS OS 级限速（taskpolicy -b + Background QoS E-core CPU 竞争）对照实验（Baseline A vs Target C）。"""

from __future__ import annotations

import argparse
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import threading
import time
from typing import Any

from p2c_m1_eval import (
    DEFAULT_MODEL_DIR,
    DEFAULT_PCM_60S,
    GatewayInstance,
    SherpaCluster,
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
from p2c_m3_eval import PCM_4S_BYTES, build_i2_payload, configure_target_c
from slow_migration_check import (
    check_i1_correctness,
    check_i2_resources,
    check_i4_anti_oscillation,
    summarize_latencies,
)

REPO_ROOT = Path(__file__).resolve().parents[2]
E6_MIX_PCM_BYTES = 480_000  # 15s 真实语音（用于混合滚动波）

# 在 Background QoS (taskpolicy -b) 内纯占用 E-core CPU 时间片的无 I/O 自旋脚本。
_CPU_BURNER_CODE = """
import math, time
x = 1.0001
while True:
    for _ in range(200000):
        x = math.sin(x) * math.cos(x) + 1.0001
"""


def get_host_cpu_topology() -> dict[str, Any]:
    """读取本机 macOS CPU 性能核/能效核拓扑，用于如实标注单机实验边界。"""
    def sysctl_int(key: str) -> int | None:
        p = subprocess.run(["sysctl", "-n", key], capture_output=True, text=True, check=False)
        if p.returncode != 0:
            return None
        try:
            return int(p.stdout.strip())
        except ValueError:
            return None

    return {
        "ncpu": sysctl_int("hw.ncpu"),
        "perf_cores": sysctl_int("hw.perflevel0.physicalcpu"),
        "efficiency_cores": sysctl_int("hw.perflevel1.physicalcpu"),
    }


def sample_worker_ps(pids: list[int]) -> dict[int, dict[str, Any]]:
    """采样各 Worker 进程的实时 CPU% 与调度优先级（ps）。"""
    if not pids:
        return {}
    pid_arg = ",".join(str(p) for p in pids)
    proc = subprocess.run(
        ["ps", "-o", "pid=,pcpu=,pri=,ni=,state=", "-p", pid_arg],
        capture_output=True,
        text=True,
        check=False,
    )
    out: dict[int, dict[str, Any]] = {}
    for line in proc.stdout.splitlines():
        parts = line.split()
        if len(parts) < 5:
            continue
        try:
            pid = int(parts[0])
            out[pid] = {
                "pcpu": float(parts[1]),
                "pri": int(parts[2]),
                "ni": int(parts[3]),
                "state": parts[4],
            }
        except ValueError:
            continue
    return out


class BackgroundECoreContention:
    """在 macOS Background QoS（仅限 E-cores）内拉起 CPU 竞争进程，压制同 QoS 下的受限 Worker。"""

    def __init__(self, count: int):
        self.count = count
        self.procs: list[subprocess.Popen[str]] = []

    def start(self) -> None:
        for _ in range(self.count):
            p = subprocess.Popen(
                ["taskpolicy", "-b", sys.executable, "-c", _CPU_BURNER_CODE],
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
                text=True,
            )
            self.procs.append(p)

    def stop(self) -> None:
        for p in self.procs:
            if p.poll() is None:
                p.terminate()
        for p in self.procs:
            try:
                p.wait(timeout=3)
            except subprocess.TimeoutExpired:
                p.kill()
                p.wait(timeout=2)
        self.procs.clear()


def apply_taskpolicy_bg(pid: int, background: bool) -> None:
    """使用 macOS 原生 taskpolicy -b/-B 动态切换进程至/退出 Background QoS。"""
    flag = "-b" if background else "-B"
    subprocess.run(["taskpolicy", flag, "-p", str(pid)], check=True)


def run_e6_arm(
    bins: dict[str, Path],
    cluster: SherpaCluster,
    out_dir: Path,
    pcm_long: Path,
    pcm_wave: Path,
    pcm_probe: Path,
    ref_long: list[dict[str, Any]],
    ref_wave: list[dict[str, Any]],
    *,
    arm_name: str,
    strategy: str,
    enable_slow_migration: bool,
    burners_count: int,
    wave_interval: str = "1200ms",
) -> dict[str, Any]:
    """执行 E6 单臂：对目标 Worker 施加真实 taskpolicy -b + E-core 竞争，运行存量长流 + 滚动新流混合负载。"""
    cluster.clear_all_slow()
    arm_dir = out_dir / f"e6-{arm_name}"
    arm_dir.mkdir(parents=True, exist_ok=True)

    gw = GatewayInstance(
        bins["gateway"],
        cluster,
        strategy,
        arm_dir / "gateway.log",
        seed=42,
        sustained_window="2s",
        cooldown="45s",
        fence_interval="250ms",
    )
    if enable_slow_migration:
        configure_target_c(gw)
    else:
        gw.extra_flags.extend(
            [
                f"-slow-backlog-hard-bytes={HARD_FUSE_BYTES}",
                f"-slow-backlog-soft-bytes={SOFT_WATERMARK_BYTES}",
            ]
        )

    gw.start()
    burners = BackgroundECoreContention(burners_count)
    throttled_idx = -1
    throttled_pid = 0
    throttled_worker_id = ""
    throttled_at_s = 0.0
    ps_samples: list[dict[str, Any]] = []
    stop_ps = threading.Event()

    def ps_sampler() -> None:
        pids = [p.pid for p in cluster.procs]
        while not stop_ps.is_set():
            snap = sample_worker_ps(pids)
            by_wid = {
                cluster.grpc_addrs[i]: snap.get(cluster.procs[i].pid, {})
                for i in range(cluster.count)
            }
            ps_samples.append({"at_s": round(time.monotonic() - gw.t0, 3), "workers": by_wid})
            stop_ps.wait(1.0)

    ps_thread = threading.Thread(target=ps_sampler, daemon=True)
    ps_thread.start()

    try:
        # Phase 1：启动 10 路 26s 存量长流；运行 3.5s 稳态后，对承载 2 路的 Worker 施加真实 OS taskpolicy -b + E-core 竞争。
        def throttle_loaded_worker() -> None:
            nonlocal throttled_idx, throttled_pid, throttled_worker_id, throttled_at_s
            time.sleep(3.5)
            snap = gw.workers_snapshot()
            chosen = 0
            for i, addr in enumerate(cluster.grpc_addrs):
                w = next((x for x in snap["workers"] if x["worker_id"] == addr), None)
                if w is not None and int(w.get("active_leases", 0)) >= 2:
                    chosen = i
                    break
            throttled_idx = chosen
            throttled_pid = cluster.procs[chosen].pid
            throttled_worker_id = cluster.grpc_addrs[chosen]
            throttled_at_s = round(time.monotonic() - gw.t0, 3)
            burners.start()
            apply_taskpolicy_bg(throttled_pid, True)

        t_throt = threading.Thread(target=throttle_loaded_worker, daemon=True)
        t_throt.start()
        long_reports = run_loadgen_transcript(
            bins["loadgen"], gw.ws_url, pcm_long, sessions=10, interval="60ms"
        )
        t_throt.join()

        # Phase 2：保持 OS 级 taskpolicy -b 限速不解除，连续注入 12 路 15s 滚动新流（测试新流避慢 + 混合负载）。
        adm_before_wave = admissions_map(gw.workers_snapshot())
        wave_reports = run_loadgen_transcript(
            bins["loadgen"], gw.ws_url, pcm_wave, sessions=12, interval=wave_interval
        )
        adm_after_wave = admissions_map(gw.workers_snapshot())

        snap_post = gw.workers_snapshot()
        gw_post = gw.gateway_snapshot()

        # 恢复正常 QoS 并停止竞争进程，执行 6 路探针验证 I2。
        if throttled_pid > 0:
            apply_taskpolicy_bg(throttled_pid, False)
        burners.stop()
        stop_ps.set()
        ps_thread.join(timeout=2.0)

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

        # 汇总各 Worker 在限速窗口内的峰值 EWMA 与平均 CPU%。
        peak_ewma: dict[str, float] = {wid: 0.0 for wid in cluster.grpc_addrs}
        for frame in gw.timeline:
            if float(frame.get("at_s", 0.0)) < throttled_at_s:
                continue
            for w in frame.get("workers", []):
                wid = w["worker_id"]
                peak_ewma[wid] = max(peak_ewma.get(wid, 0.0), float(w.get("ewma_ms", 0.0)))

        cpu_vals: dict[str, list[float]] = {wid: [] for wid in cluster.grpc_addrs}
        for s in ps_samples:
            if float(s["at_s"]) < throttled_at_s:
                continue
            for wid, info in s["workers"].items():
                if "pcpu" in info:
                    cpu_vals[wid].append(float(info["pcpu"]))
        avg_cpu = {
            wid: round(sum(vals) / len(vals), 1) if vals else 0.0
            for wid, vals in cpu_vals.items()
        }

        long_ms, long_sess_p95 = extract_partial_ms(long_reports)
        wave_ms, wave_sess_p95 = extract_partial_ms(wave_reports)
        all_ms = long_ms + wave_ms

        wave_adm_delta = {
            k: adm_after_wave.get(k, 0) - adm_before_wave.get(k, 0) for k in adm_after_wave
        }
        wave_slow_adm = wave_adm_delta.get(throttled_worker_id, 0)
        wave_total_adm = sum(wave_adm_delta.values())

        i1_long = check_i1_correctness(to_i1_sessions(long_reports, ref_key="long"), {"long": ref_long})
        i1_wave = check_i1_correctness(to_i1_sessions(wave_reports, ref_key="wave"), {"wave": ref_wave})
        i2 = check_i2_resources(
            build_i2_payload(snap_end, gw_end),
            snap_end["workers"],
            [{"session_id": f"p{p.get('session')}", "outcome": p.get("outcome")} for p in probe_reports],
        )
        slow_events = snap_post.get("slow_migration_events", [])
        i4 = check_i4_anti_oscillation(
            to_i4_events(slow_events),
            max_concurrent_slow=1,
            session_cooldown_s=30.0,
        )

        all_reports = long_reports + wave_reports
        completed = sum(1 for r in all_reports if r.get("outcome") == "completed")
        fused = sum(1 for r in all_reports if r.get("failure_code") == "audio_backlog_exceeded")

        result = {
            "arm": arm_name,
            "strategy": strategy,
            "slow_migration_enabled": enable_slow_migration,
            "os_throttle_method": f"taskpolicy -b + {burners_count} background E-core CPU burners",
            "throttled_worker": throttled_worker_id,
            "throttled_pid": throttled_pid,
            "throttled_at_s": throttled_at_s,
            "sessions_total": len(all_reports),
            "sessions_completed": completed,
            "sessions_fused": fused,
            "phase1_long_partial": summarize_latencies(long_ms),
            "phase1_long_per_session_p95_sorted_ms": [round(x, 2) for x in sorted(long_sess_p95)],
            "phase2_wave_partial": summarize_latencies(wave_ms),
            "phase2_wave_per_session_p95_sorted_ms": [round(x, 2) for x in sorted(wave_sess_p95)],
            "phase2_wave_admissions_delta": wave_adm_delta,
            "phase2_wave_slow_admissions": wave_slow_adm,
            "phase2_wave_slow_admission_ratio": round(wave_slow_adm / wave_total_adm, 4) if wave_total_adm else 0.0,
            "overall_partial": summarize_latencies(all_ms),
            "workers_peak_ewma_ms": {k: round(v, 2) for k, v in peak_ewma.items()},
            "workers_avg_pcpu_during_throttle": avg_cpu,
            "health_events": snap_post.get("health_events", []),
            "slow_migration_events": slow_events,
            "failover_post_formal": snap_post.get("failover", {}),
            "i1_long": i1_long,
            "i1_wave": i1_wave,
            "i2": i2,
            "i4": i4,
        }
        (arm_dir / "reports_long.json").write_text(json.dumps(long_reports, indent=2, ensure_ascii=False), encoding="utf-8")
        (arm_dir / "reports_wave.json").write_text(json.dumps(wave_reports, indent=2, ensure_ascii=False), encoding="utf-8")
        (arm_dir / "ps_samples.json").write_text(json.dumps(ps_samples, indent=2), encoding="utf-8")
        (arm_dir / "timeline.json").write_text(json.dumps(gw.timeline, indent=2), encoding="utf-8")
        (arm_dir / "summary.json").write_text(json.dumps(result, indent=2, ensure_ascii=False), encoding="utf-8")
        return result
    finally:
        stop_ps.set()
        if throttled_pid > 0:
            try:
                apply_taskpolicy_bg(throttled_pid, False)
            except Exception:
                pass
        burners.stop()
        gw.stop()


def main() -> int:
    parser = argparse.ArgumentParser(description="M4 E6 real macOS taskpolicy -b OS throttling eval")
    parser.add_argument(
        "--out",
        type=Path,
        default=REPO_ROOT / "docs/experiments/results/m4-e6-os-throttle-2026-12-01",
    )
    parser.add_argument("--model-dir", type=Path, default=DEFAULT_MODEL_DIR)
    parser.add_argument("--burners", type=int, default=24, help="Background QoS E-core CPU contention processes")
    parser.add_argument("--wave-interval", type=str, default="1200ms", help="Arrival interval for Phase 2 wave")
    args = parser.parse_args()
    out_dir: Path = args.out
    out_dir.mkdir(parents=True, exist_ok=True)

    raw_pcm = DEFAULT_PCM_60S.read_bytes()
    pcm_long = out_dir / "speech26s.pcm"
    pcm_wave = out_dir / "speech15s.pcm"
    pcm_probe = out_dir / "probe4s.pcm"
    pcm_long.write_bytes(raw_pcm[:E2_PCM_BYTES])
    pcm_wave.write_bytes(raw_pcm[:E6_MIX_PCM_BYTES])
    pcm_probe.write_bytes(raw_pcm[:PCM_4S_BYTES])

    topo = get_host_cpu_topology()
    with tempfile.TemporaryDirectory(prefix="tide-m4-e6-bin-") as tmp:
        bins = build_binaries(Path(tmp))
        cluster = SherpaCluster(bins["worker"], args.model_dir, count=6, log_dir=out_dir / "workers")
        cluster.start()
        try:
            print(f"=== Host topology: {topo}, burners={args.burners} ===", flush=True)
            print("=== Collecting clean references (26s, 15s) ===", flush=True)
            ref_long = collect_clean_reference(bins, cluster, out_dir / "ref-26s", pcm_long)
            ref_wave = collect_clean_reference(bins, cluster, out_dir / "ref-15s", pcm_wave)

            print("=== E6 Baseline A (swrr, no slow migration) ===", flush=True)
            arm_a = run_e6_arm(
                bins,
                cluster,
                out_dir,
                pcm_long,
                pcm_wave,
                pcm_probe,
                ref_long,
                ref_wave,
                arm_name="baseline_a_swrr",
                strategy="swrr",
                enable_slow_migration=False,
                burners_count=args.burners,
                wave_interval=args.wave_interval,
            )

            print("=== E6 Target C (p2c_ewma + slow_migration) ===", flush=True)
            arm_c = run_e6_arm(
                bins,
                cluster,
                out_dir,
                pcm_long,
                pcm_wave,
                pcm_probe,
                ref_long,
                ref_wave,
                arm_name="target_c_p2c_slow",
                strategy="p2c_ewma",
                enable_slow_migration=True,
                burners_count=args.burners,
                wave_interval=args.wave_interval,
            )

            summary = {
                "host_topology": topo,
                "burners_count": args.burners,
                "cluster": {
                    "workers": 6,
                    "slots_per_worker": 2,
                    "replay_profile": cluster.replay_profile,
                    "soft_watermark_bytes": SOFT_WATERMARK_BYTES,
                    "hard_fuse_bytes": HARD_FUSE_BYTES,
                },
                "baseline_a_swrr": arm_a,
                "target_c_p2c_slow": arm_c,
            }
            (out_dir / "summary.json").write_text(
                json.dumps(summary, indent=2, ensure_ascii=False), encoding="utf-8"
            )
            print(json.dumps(summary, indent=2, ensure_ascii=False))
            return 0
        finally:
            cluster.stop()


if __name__ == "__main__":
    raise SystemExit(main())
