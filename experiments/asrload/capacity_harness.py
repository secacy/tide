"""Tide Mock 网关极限压测公共编排底座（M0–M4 复用：多进程 Mock 集群、Gateway 观测/pprof 与多分片 loadgen）。"""

from __future__ import annotations

import json
import os
from pathlib import Path
import socket
import subprocess
import threading
import time
import urllib.request
from typing import Any

from gateway_capacity_check import (
    check_i1_validity,
    check_i2_integrity,
    check_i3_latency,
    check_i4_runtime,
    check_i5_zero_leak,
    diff_runtime_metrics,
)

REPO_ROOT = Path(__file__).resolve().parents[2]
MOCK_REPLAY_PROFILE = "1" * 64  # 合法 64 位 SHA256 hex，满足 Gateway 生产校验契约
SEGMENT_BYTES = 640_000         # 20s @ 16kHz mono S16LE
MAX_AUDIO_BYTES = 19_200_000    # 600s


def free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


def http_get_json(url: str, timeout: float = 10.0) -> Any:
    with urllib.request.urlopen(url, timeout=timeout) as resp:
        return json.loads(resp.read().decode("utf-8"))


def http_post_json(url: str, timeout: float = 15.0) -> Any:
    req = urllib.request.Request(url, data=b"", method="POST")
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return json.loads(resp.read().decode("utf-8"))


def http_download(url: str, dest: Path, timeout: float = 60.0) -> bool:
    try:
        with urllib.request.urlopen(url, timeout=timeout) as resp:
            dest.write_bytes(resp.read())
        return True
    except Exception:
        return False


def wait_http_ok(url: str, deadline_s: float = 15.0) -> None:
    end = time.monotonic() + deadline_s
    last_err = None
    while time.monotonic() < end:
        try:
            with urllib.request.urlopen(url, timeout=1.0) as resp:
                if resp.status == 200:
                    return
        except Exception as exc:
            last_err = exc
        time.sleep(0.05)
    raise RuntimeError(f"timeout waiting for {url}: {last_err}")


def build_capacity_binaries(bin_dir: Path) -> dict[str, Path]:
    """编译 Mock Worker、Gateway 与 v2-loadgen 三个独立二进制。"""
    bin_dir.mkdir(parents=True, exist_ok=True)
    mock_bin = bin_dir / "mock-asr-worker"
    gateway_bin = bin_dir / "gateway"
    loadgen_bin = bin_dir / "v2-loadgen"
    subprocess.run(["go", "build", "-o", str(mock_bin), "./cmd/asr-worker"], cwd=REPO_ROOT, check=True)
    subprocess.run(["go", "build", "-o", str(gateway_bin), "./cmd/gateway"], cwd=REPO_ROOT, check=True)
    subprocess.run(["go", "build", "-o", str(loadgen_bin), "./cmd/v2-loadgen"], cwd=REPO_ROOT, check=True)
    return {"mock": mock_bin, "gateway": gateway_bin, "loadgen": loadgen_bin}


def sample_proc_ps(pids: list[int]) -> dict[int, dict[str, float]]:
    """采样进程 CPU% 与 RSS（MiB）。"""
    alive = [p for p in pids if p > 0]
    if not alive:
        return {}
    proc = subprocess.run(
        ["ps", "-o", "pid=,pcpu=,rss=", "-p", ",".join(str(p) for p in alive)],
        capture_output=True,
        text=True,
        check=False,
    )
    out: dict[int, dict[str, float]] = {}
    for line in proc.stdout.splitlines():
        parts = line.split()
        if len(parts) < 3:
            continue
        try:
            pid = int(parts[0])
            out[pid] = {
                "pcpu": float(parts[1]),
                "rss_mib": round(int(parts[2]) / 1024.0, 2),
            }
        except ValueError:
            continue
    return out


def count_open_fds(pid: int) -> int | None:
    """使用 lsof 统计目标进程打开的文件描述符数量（用于 I5 零泄漏检查）。"""
    proc = subprocess.run(["lsof", "-n", "-P", "-p", str(pid)], capture_output=True, text=True, check=False)
    if proc.returncode != 0:
        return None
    lines = [ln for ln in proc.stdout.splitlines() if ln.strip()]
    return max(0, len(lines) - 1)


def collect_os_info() -> dict[str, Any]:
    """采集宿主机 OS 限制、CPU 拓扑与 Go 版本，用于 E0 报告与边界标注。"""
    def run_out(cmd: list[str]) -> str:
        p = subprocess.run(cmd, capture_output=True, text=True, check=False)
        return p.stdout.strip()

    import resource
    soft_nofile, hard_nofile = resource.getrlimit(resource.RLIMIT_NOFILE)
    return {
        "go_version": run_out(["go", "version"]),
        "ncpu": run_out(["sysctl", "-n", "hw.ncpu"]),
        "perf_cores": run_out(["sysctl", "-n", "hw.perflevel0.physicalcpu"]),
        "efficiency_cores": run_out(["sysctl", "-n", "hw.perflevel1.physicalcpu"]),
        "memsize_gib": round(int(run_out(["sysctl", "-n", "hw.memsize"]) or "0") / (1024**3), 1),
        "rlimit_nofile_soft": soft_nofile,
        "rlimit_nofile_hard": hard_nofile,
        "portrange_first": run_out(["sysctl", "-n", "net.inet.ip.portrange.first"]),
        "portrange_last": run_out(["sysctl", "-n", "net.inet.ip.portrange.last"]),
        "somaxconn": run_out(["sysctl", "-n", "kern.ipc.somaxconn"]),
    }


class MockCluster:
    """管理 N 个独立 Mock ASR Worker 进程，支持 Replay 与非 Replay 两种对照模式。"""

    def __init__(
        self,
        mock_bin: Path,
        count: int,
        log_dir: Path,
        *,
        enable_replay: bool = True,
        response_delay: str = "0s",
        processing_delay: str = "0s",
        partial_every: str = "500ms",
        max_concurrent_streams: int = 4096,
        initial_window_size: int = 0,
        initial_conn_window_size: int = 0,
    ):
        self.mock_bin = mock_bin
        self.count = count
        self.log_dir = log_dir
        self.enable_replay = enable_replay
        self.response_delay = response_delay
        self.processing_delay = processing_delay
        self.partial_every = partial_every
        self.max_concurrent_streams = max_concurrent_streams
        self.initial_window_size = initial_window_size
        self.initial_conn_window_size = initial_conn_window_size
        self.procs: list[subprocess.Popen[str]] = []
        self.grpc_addrs: list[str] = []
        self.debug_urls: list[str] = []

    def start(self) -> None:
        self.log_dir.mkdir(parents=True, exist_ok=True)
        for i in range(self.count):
            gport = free_port()
            dport = free_port()
            gaddr = f"127.0.0.1:{gport}"
            daddr = f"127.0.0.1:{dport}"
            log_f = (self.log_dir / f"mock-{i}.log").open("w", encoding="utf-8")
            cmd = [
                str(self.mock_bin),
                f"-listen={gaddr}",
                f"-debug-listen={daddr}",
                f"-response-delay={self.response_delay}",
                f"-processing-delay={self.processing_delay}",
                f"-partial-every={self.partial_every}",
                f"-grpc-max-concurrent-streams={self.max_concurrent_streams}",
            ]
            if self.initial_window_size > 0:
                cmd.append(f"-grpc-initial-window-size={self.initial_window_size}")
            if self.initial_conn_window_size > 0:
                cmd.append(f"-grpc-initial-conn-window-size={self.initial_conn_window_size}")
            if self.enable_replay:
                cmd.extend(
                    [
                        "-enable-replay",
                        f"-replay-profile={MOCK_REPLAY_PROFILE}",
                        f"-segment-audio-bytes={SEGMENT_BYTES}",
                        f"-max-audio-bytes={MAX_AUDIO_BYTES}",
                    ]
                )
            else:
                cmd.append("-result-input-anchors")
            p = subprocess.Popen(cmd, stdout=subprocess.DEVNULL, stderr=log_f, text=True)
            self.procs.append(p)
            self.grpc_addrs.append(gaddr)
            self.debug_urls.append(f"http://{daddr}/debug/mock")
        for url in self.debug_urls:
            wait_http_ok(url, deadline_s=15.0)

    def stats(self) -> list[dict[str, Any]]:
        out = []
        ps = sample_proc_ps([p.pid for p in self.procs])
        for i, url in enumerate(self.debug_urls):
            st = http_get_json(url)
            st["worker_id"] = self.grpc_addrs[i]
            st["pid"] = self.procs[i].pid
            st.update(ps.get(self.procs[i].pid, {}))
            out.append(st)
        return out

    def stop(self) -> None:
        for p in self.procs:
            if p.poll() is None:
                p.terminate()
        for p in self.procs:
            try:
                p.wait(timeout=8)
            except subprocess.TimeoutExpired:
                p.kill()
                p.wait(timeout=5)
        self.procs.clear()


class CapacityGateway:
    """管理被测 Gateway 进程，暴露运行时指标、pprof 抓取、RSS/CPU 与 FD 观测。"""

    def __init__(
        self,
        gateway_bin: Path,
        cluster: MockCluster,
        log_path: Path,
        *,
        full_mode: bool = True,
        max_sessions: int = 4096,
        max_handshakes: int = 1024,
        worker_capacity: int = 1024,
        global_replay_bytes: int = 3 * 1024 * 1024 * 1024,  # 3 GiB，避免预算上限挡住真实运行时拐点
        enable_pprof: bool = True,
        mutex_fraction: int = 5,
        block_rate: int = 10000,
        grpc_initial_window_size: int = 0,
        grpc_initial_conn_window_size: int = 0,
        grpc_conns_per_worker: int = 1,
        extra_env: dict[str, str] | None = None,
    ):
        self.gateway_bin = gateway_bin
        self.cluster = cluster
        self.log_path = log_path
        self.full_mode = full_mode
        self.max_sessions = max_sessions
        self.max_handshakes = max_handshakes
        self.worker_capacity = worker_capacity
        self.global_replay_bytes = global_replay_bytes
        self.enable_pprof = enable_pprof
        self.mutex_fraction = mutex_fraction
        self.block_rate = block_rate
        self.grpc_initial_window_size = grpc_initial_window_size
        self.grpc_initial_conn_window_size = grpc_initial_conn_window_size
        self.grpc_conns_per_worker = grpc_conns_per_worker
        self.extra_env = extra_env or {}

        self.port = free_port()
        self.metrics_port = free_port()
        self.pprof_port = free_port() if enable_pprof else 0
        self.listen = f"127.0.0.1:{self.port}"
        self.ws_url = f"ws://{self.listen}/v2/asr"
        self.base_http = f"http://{self.listen}"
        self.pprof_http = f"http://127.0.0.1:{self.pprof_port}" if enable_pprof else ""
        self.proc: subprocess.Popen[str] | None = None

    def start(self) -> None:
        self.log_path.parent.mkdir(parents=True, exist_ok=True)
        log_f = self.log_path.open("w", encoding="utf-8")
        cmd = [
            str(self.gateway_bin),
            f"-listen={self.listen}",
            f"-metrics-listen=127.0.0.1:{self.metrics_port}",
            "-enable-v2",
            "-enable-debug-gc",
            f"-max-sessions={self.max_sessions}",
            f"-v2-max-handshakes={self.max_handshakes}",
            f"-workers={','.join(self.cluster.grpc_addrs)}",
        ]
        if self.enable_pprof:
            cmd.extend(
                [
                    f"-pprof-listen=127.0.0.1:{self.pprof_port}",
                    f"-mutex-profile-fraction={self.mutex_fraction}",
                    f"-block-profile-rate={self.block_rate}",
                ]
            )
        if self.grpc_initial_window_size > 0:
            cmd.append(f"-grpc-initial-window-size={self.grpc_initial_window_size}")
        if self.grpc_initial_conn_window_size > 0:
            cmd.append(f"-grpc-initial-conn-window-size={self.grpc_initial_conn_window_size}")
        if self.grpc_conns_per_worker > 1:
            cmd.append(f"-grpc-conns-per-worker={self.grpc_conns_per_worker}")

        if self.full_mode:
            cmd.extend(
                [
                    "-enable-worker-failover",
                    "-worker-strategy=p2c_ewma",
                    "-adaptive-seed=42",
                    f"-worker-capacity={self.worker_capacity}",
                    f"-replay-profile={MOCK_REPLAY_PROFILE}",
                    f"-replay-segment-bytes={SEGMENT_BYTES}",
                    f"-replay-max-audio-bytes={MAX_AUDIO_BYTES}",
                    f"-replay-global-bytes={self.global_replay_bytes}",
                    "-replay-fence-interval=250ms",
                    "-enable-slow-migration",
                    "-slow-abs-threshold-ms=120",
                    "-slow-relative-ratio=2.0",
                    "-slow-sustained-window=2s",
                    "-slow-drain-debounce=2s",
                ]
            )
        else:
            cmd.append("-worker-strategy=round_robin")

        env = os.environ.copy()
        env.update(self.extra_env)
        self.proc = subprocess.Popen(cmd, stdout=log_f, stderr=log_f, text=True, env=env)
        wait_http_ok(f"{self.base_http}/healthz", deadline_s=15.0)

    def runtime_snapshot(self) -> dict[str, Any]:
        return http_get_json(f"{self.base_http}/debug/runtime")

    def workers_snapshot(self) -> dict[str, Any]:
        return http_get_json(f"{self.base_http}/debug/workers")

    def gateway_snapshot(self) -> dict[str, Any]:
        return http_get_json(f"{self.base_http}/debug/gateway")

    def force_gc(self) -> dict[str, Any]:
        return http_post_json(f"{self.base_http}/debug/gc")

    def capture_pprof(self, out_dir: Path, *, cpu_seconds: int = 30, trace_seconds: int = 0) -> dict[str, bool]:
        """在稳态窗口中段自动抓取全套 pprof（含可选 5s trace）。"""
        if not self.pprof_http:
            return {}
        out_dir.mkdir(parents=True, exist_ok=True)
        results: dict[str, bool] = {}
        # CPU profile 与瞬时堆/锁/阻塞/Goroutine 并发或顺序抓取。
        results["cpu"] = http_download(
            f"{self.pprof_http}/debug/pprof/profile?seconds={cpu_seconds}",
            out_dir / "cpu.pb.gz",
            timeout=cpu_seconds + 20.0,
        )
        for kind in ("allocs", "heap", "mutex", "block", "goroutine"):
            results[kind] = http_download(
                f"{self.pprof_http}/debug/pprof/{kind}",
                out_dir / f"{kind}.pb.gz",
                timeout=30.0,
            )
        if trace_seconds > 0:
            results["trace"] = http_download(
                f"{self.pprof_http}/debug/pprof/trace?seconds={trace_seconds}",
                out_dir / "trace.out",
                timeout=trace_seconds + 20.0,
            )
        return results

    def stop(self) -> None:
        if self.proc is not None and self.proc.poll() is None:
            self.proc.terminate()
            try:
                self.proc.wait(timeout=15)
            except subprocess.TimeoutExpired:
                self.proc.kill()
                self.proc.wait(timeout=5)


def run_loadgen_shards(
    loadgen_bin: Path,
    ws_url: str,
    out_dir: Path,
    *,
    concurrency: int,
    shards: int,
    ramp_s: int,
    steady_s: int,
    audio_s: int = 20,
    cancel_rate: float = 0.0,
    seed: int = 42,
) -> dict[str, Any]:
    """将目标并发拆分到多个独立 v2-loadgen 进程并行运行并汇总结果。"""
    out_dir.mkdir(parents=True, exist_ok=True)
    shards = max(1, min(shards, concurrency))
    base = concurrency // shards
    rem = concurrency % shards

    procs: list[tuple[subprocess.Popen[str], Path]] = []
    for i in range(shards):
        n = base + (1 if i < rem else 0)
        mport = free_port()
        sum_path = out_dir / f"loadgen-shard-{i}.json"
        log_f = (out_dir / f"loadgen-shard-{i}.log").open("w", encoding="utf-8")
        cmd = [
            str(loadgen_bin),
            f"-url={ws_url}",
            f"-metrics-listen=127.0.0.1:{mport}",
            f"-steady-concurrency={n}",
            f"-ramp-duration={ramp_s}s",
            f"-steady-duration={steady_s}s",
            f"-audio-seconds={audio_s}",
            f"-timeout={max(60, audio_s + 40)}s",
            "-start-delay=0s",
            "-scrape-linger=0s",
            "-result-latencies",
            f"-cancel-rate={cancel_rate}",
            f"-seed={seed + i * 1009}",
            f"-summary-out={sum_path}",
            "-quiet",
        ]
        p = subprocess.Popen(cmd, stdout=subprocess.DEVNULL, stderr=log_f, text=True)
        procs.append((p, sum_path))

    # 汇总各分片 CPU 并等待所有分片结束。
    shard_pids = [p.pid for p, _ in procs]
    cpu_peaks: list[float] = []
    while any(p.poll() is None for p, _ in procs):
        ps = sample_proc_ps(shard_pids)
        if ps:
            cpu_peaks.append(round(sum(v["pcpu"] for v in ps.values()), 1))
        time.sleep(1.0)

    shard_summaries: list[dict[str, Any]] = []
    for p, sum_path in procs:
        p.wait()
        if sum_path.exists():
            shard_summaries.append(json.loads(sum_path.read_text(encoding="utf-8")))

    # 合并多进程指标（对分位数取各分片保守最大值，确保不低估尾延迟）。
    failure_breakdown: dict[str, int] = {}
    for s in shard_summaries:
        for k, v in (s.get("failure_breakdown") or {}).items():
            failure_breakdown[k] = failure_breakdown.get(k, 0) + int(v)

    def conservative_max(field: str, sub: str) -> float:
        vals = [
            float((s.get(field) or {}).get(sub))
            for s in shard_summaries
            if (s.get(field) or {}).get(sub) is not None
        ]
        return round(max(vals), 3) if vals else 0.0

    return {
        "shards": shards,
        "loadgen_total_cpu_peak_pct": max(cpu_peaks) if cpu_peaks else 0.0,
        "sessions_total": sum(int(s.get("sessions_total", 0)) for s in shard_summaries),
        "sessions_steady_window": sum(int(s.get("sessions_steady_window", 0)) for s in shard_summaries),
        "sessions_completed": sum(int(s.get("sessions_completed", 0)) for s in shard_summaries),
        "sessions_planned_canceled": sum(int(s.get("sessions_planned_canceled", 0)) for s in shard_summaries),
        "sessions_failed": sum(int(s.get("sessions_failed", 0)) for s in shard_summaries),
        "seq_errors": sum(int(s.get("seq_errors", 0)) for s in shard_summaries),
        "failure_breakdown": failure_breakdown,
        "send_lag_p50_ms": conservative_max("chunk_send_lag_ms", "p50_ms"),
        "send_lag_p95_ms": conservative_max("chunk_send_lag_ms", "p95_ms"),
        "send_lag_p99_ms": conservative_max("chunk_send_lag_ms", "p99_ms"),
        "send_lag_max_ms": conservative_max("chunk_send_lag_ms", "max_ms"),
        "session_max_send_lag_p99_ms": conservative_max("send_lag_ms", "p99_ms"),
        "client_partial_p50_ms": conservative_max("audio_partial_ms", "p50_ms"),
        "client_partial_p95_ms": conservative_max("audio_partial_ms", "p95_ms"),
        "client_partial_p99_ms": conservative_max("audio_partial_ms", "p99_ms"),
        "client_partial_p999_ms": conservative_max("audio_partial_ms", "p999_ms"),
        "client_partial_max_ms": conservative_max("audio_partial_ms", "max_ms"),
        "end_to_completed_p99_ms": conservative_max("end_to_completed_ms", "p99_ms"),
        "shard_details": shard_summaries,
    }


def run_steady_stage(
    bins: dict[str, Path],
    cluster: MockCluster,
    out_dir: Path,
    *,
    concurrency: int,
    full_mode: bool,
    ramp_s: int = 20,
    steady_s: int = 120,
    audio_s: int = 20,
    loadgen_shards: int = 2,
    cancel_rate: float = 0.0,
    slo_p95_ms: float = 10.0,
    slo_p99_ms: float = 25.0,
    capture_pprof: bool = False,
    pprof_cpu_s: int = 30,
    pprof_trace_s: int = 0,
    grpc_initial_window_size: int = 0,
    grpc_initial_conn_window_size: int = 0,
    grpc_conns_per_worker: int = 1,
    extra_env: dict[str, str] | None = None,
) -> dict[str, Any]:
    """执行单个完整压测档位：基线快照 -> 爬坡 -> 稳态采样/pprof -> 排空 + GC -> 离线校验 I1–I5。"""
    out_dir.mkdir(parents=True, exist_ok=True)
    gw = CapacityGateway(
        bins["gateway"],
        cluster,
        out_dir / "gateway.log",
        full_mode=full_mode,
        max_sessions=max(4096, concurrency * 2),
        max_handshakes=max(1024, concurrency),
        worker_capacity=max(512, concurrency),
        enable_pprof=True,
        grpc_initial_window_size=grpc_initial_window_size,
        grpc_initial_conn_window_size=grpc_initial_conn_window_size,
        grpc_conns_per_worker=grpc_conns_per_worker,
        extra_env=extra_env,
    )
    gw.start()
    try:
        # 0. 短预热会话：触发 gRPC Lazy Dial 建好全部 Worker 长连接并排空，避免冷启动连接池被 I5 误判为 FD/Goroutine 泄漏。
        warmup_n = max(6, len(cluster.grpc_addrs) * 2)
        run_loadgen_shards(
            bins["loadgen"],
            gw.ws_url,
            out_dir / "warmup",
            concurrency=warmup_n,
            shards=1,
            ramp_s=0,
            steady_s=2,
            audio_s=1,
        )
        warm_deadline = time.monotonic() + 10.0
        while time.monotonic() < warm_deadline:
            if int(gw.gateway_snapshot().get("active_sessions", 0)) == 0:
                break
            time.sleep(0.1)
        time.sleep(0.5)

        # 1. 基线快照（预热连接池建好且触发两次 GC 后采集空载基线）。
        base_rt = gw.force_gc()
        gw_pid = gw.proc.pid if gw.proc else 0
        base_ps = sample_proc_ps([gw_pid]).get(gw_pid, {})
        base_fds = count_open_fds(gw_pid)
        baseline = {
            "num_goroutine": base_rt["num_goroutine"],
            "live_heap_bytes": base_rt["live_heap_bytes"],
            "rss_mib": base_ps.get("rss_mib", 0.0),
            "open_fds": base_fds,
        }

        # 2. 后台监测稳态起止快照、周期采样（RSS / Live Heap / Goroutine / CPU）与可选 pprof。
        steady_start_rt: dict[str, Any] = {}
        steady_end_rt: dict[str, Any] = {}
        steady_series: list[dict[str, Any]] = []
        pprof_status: dict[str, bool] = {}
        stop_bg = threading.Event()

        def monitor_steady() -> None:
            nonlocal steady_start_rt, steady_end_rt, pprof_status
            t0 = time.monotonic()
            # 等爬坡完成进入稳态窗口。
            if stop_bg.wait(ramp_s):
                return
            steady_start_rt = gw.runtime_snapshot()
            pprof_done = False
            steady_deadline = t0 + ramp_s + steady_s
            pprof_trigger = t0 + ramp_s + min(15.0, max(5.0, steady_s * 0.2))

            sample_idx = 0
            while not stop_bg.is_set() and time.monotonic() < steady_deadline:
                now_m = time.monotonic()
                try:
                    rt = gw.runtime_snapshot()
                    g_snap = gw.gateway_snapshot()
                    ps = sample_proc_ps([gw_pid]).get(gw_pid, {})
                    row_s: dict[str, Any] = {
                        "at_s": round(now_m - t0, 1),
                        "active_sessions": g_snap.get("active_sessions", 0),
                        "num_goroutine": rt["num_goroutine"],
                        "live_heap_bytes": rt["live_heap_bytes"],
                        "rss_mib": ps.get("rss_mib", 0.0),
                        "gw_pcpu": ps.get("pcpu", 0.0),
                    }
                    # 每 3 个采样点（约 15s）采集一次 FD，避免高频 lsof 开销。
                    if sample_idx % 3 == 0:
                        row_s["open_fds"] = count_open_fds(gw_pid)
                    steady_series.append(row_s)
                    sample_idx += 1
                except Exception:
                    pass
                if capture_pprof and not pprof_done and now_m >= pprof_trigger:
                    pprof_done = True
                    pprof_status = gw.capture_pprof(
                        out_dir / "pprof",
                        cpu_seconds=min(pprof_cpu_s, max(5, int(steady_deadline - now_m - 3))),
                        trace_seconds=pprof_trace_s,
                    )
                stop_bg.wait(5.0)
            try:
                steady_end_rt = gw.runtime_snapshot()
            except Exception:
                pass

        mon_t = threading.Thread(target=monitor_steady, daemon=True)
        mon_t.start()

        lg = run_loadgen_shards(
            bins["loadgen"],
            gw.ws_url,
            out_dir / "loadgen",
            concurrency=concurrency,
            shards=loadgen_shards,
            ramp_s=ramp_s,
            steady_s=steady_s,
            audio_s=audio_s,
            cancel_rate=cancel_rate,
        )
        stop_bg.set()
        mon_t.join(timeout=60.0)
        if not steady_start_rt:
            steady_start_rt = base_rt
        if not steady_end_rt:
            steady_end_rt = gw.runtime_snapshot()

        mock_stats = cluster.stats()
        workers_post = gw.workers_snapshot() if full_mode else {}

        # 3. 优雅收尾排空 + 触发 GC 验收 I5 零泄漏。
        drain_deadline = time.monotonic() + 15.0
        while time.monotonic() < drain_deadline:
            gs = gw.gateway_snapshot()
            if int(gs.get("active_sessions", 0)) == 0:
                break
            time.sleep(0.25)
        time.sleep(2.0)
        post_gc_rt = gw.force_gc()
        post_gw = gw.gateway_snapshot()
        post_workers = gw.workers_snapshot() if full_mode else {}
        post_failover = post_workers.get("failover", {})
        post_ps = sample_proc_ps([gw_pid]).get(gw_pid, {})
        post_fds = count_open_fds(gw_pid)
        post_gc_snap = {
            "active_sessions": post_gw.get("active_sessions", 0),
            "replay_bytes": post_failover.get("replay_bytes", 0),
            "active_migrations": post_failover.get("active_migrations", 0),
            "slow_migrations_active": post_failover.get("slow_migrations_active", 0),
            "num_goroutine": post_gc_rt["num_goroutine"],
            "live_heap_bytes": post_gc_rt["live_heap_bytes"],
            "rss_mib": post_ps.get("rss_mib", 0.0),
            "open_fds": post_fds,
        }

        rt_diff = diff_runtime_metrics(steady_start_rt, steady_end_rt)
        health_events = workers_post.get("health_events", [])
        slow_events = workers_post.get("slow_migration_events", [])
        slow_degraded_count = sum(1 for e in health_events if e.get("to") == "slow_degraded")
        slow_mig_count = sum(
            1
            for e in slow_events
            if e.get("kind") == "migration_started" and str(e.get("reason", "")).startswith("slow")
        )

        i1 = check_i1_validity(lg["send_lag_p99_ms"], mock_stats)
        i2 = check_i2_integrity(
            lg["sessions_steady_window"],
            lg["sessions_completed"],
            lg["sessions_planned_canceled"],
            lg["sessions_failed"],
            lg["seq_errors"],
            slow_degraded_count,
            slow_mig_count,
        )
        i3 = check_i3_latency(
            rt_diff,
            slo_p95_ms=slo_p95_ms,
            slo_p99_ms=slo_p99_ms,
            client_partial_p95_ms=lg["client_partial_p95_ms"],
            client_partial_p99_ms=lg["client_partial_p99_ms"],
        )
        heap_series = [int(x["live_heap_bytes"]) for x in steady_series]
        i4 = check_i4_runtime(rt_diff, heap_series)
        i5 = check_i5_zero_leak(baseline, post_gc_snap)

        peak_rss = max((float(x["rss_mib"]) for x in steady_series), default=0.0)
        avg_heap_mib = (
            round(sum(heap_series) / len(heap_series) / (1024 * 1024), 2) if heap_series else 0.0
        )
        peak_goroutines = max((int(x["num_goroutine"]) for x in steady_series), default=0)
        avg_gw_cpu = (
            round(sum(float(x["gw_pcpu"]) for x in steady_series) / len(steady_series), 1)
            if steady_series
            else 0.0
        )

        result = {
            "concurrency": concurrency,
            "mode": "full_failover_p2c" if full_mode else "lean_forward",
            "audio_seconds": audio_s,
            "ramp_seconds": ramp_s,
            "steady_seconds": steady_s,
            "grpc_config": {
                "initial_window_size": grpc_initial_window_size,
                "initial_conn_window_size": grpc_initial_conn_window_size,
                "conns_per_worker": grpc_conns_per_worker,
            },
            "extra_env": extra_env or {},
            "baseline": baseline,
            "post_gc": post_gc_snap,
            "steady_resources": {
                "peak_rss_mib": peak_rss,
                "avg_live_heap_mib": avg_heap_mib,
                "per_session_live_heap_kib": round((avg_heap_mib * 1024.0) / max(1, concurrency), 1),
                "per_session_rss_kib": round(((peak_rss - baseline["rss_mib"]) * 1024.0) / max(1, concurrency), 1),
                "peak_goroutines": peak_goroutines,
                "per_session_goroutines": round((peak_goroutines - baseline["num_goroutine"]) / max(1, concurrency), 2),
                "avg_gw_pcpu": avg_gw_cpu,
            },
            "runtime_diff": rt_diff,
            "loadgen": {k: v for k, v in lg.items() if k != "shard_details"},
            "mock_workers": mock_stats,
            "pprof_captured": pprof_status,
            "i1": i1,
            "i2": i2,
            "i3": i3,
            "i4": i4,
            "i5": i5,
            "all_passed": all(x["passed"] for x in (i1, i2, i3, i4, i5)),
        }
        (out_dir / "steady_series.json").write_text(json.dumps(steady_series, indent=2), encoding="utf-8")
        (out_dir / "summary.json").write_text(json.dumps(result, indent=2, ensure_ascii=False), encoding="utf-8")
        return result
    finally:
        gw.stop()
