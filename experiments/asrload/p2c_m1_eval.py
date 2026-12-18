"""M1 真实 6x2 Sherpa 集群对照实验：E1（A vs B vs D）、E5（真/假恢复）与存量失败对照。"""

from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
import socket
import subprocess
import sys
import tempfile
import threading
import time
import urllib.request
from typing import Any

from slow_migration_check import (
    check_i2_resources,
    check_i5_recovery,
    percentile,
    summarize_latencies,
)

REPO_ROOT = Path(__file__).resolve().parents[2]
DEFAULT_MODEL_DIR = Path(
    os.environ.get("TIDE_SHERPA_MODEL_DIR")
    or (REPO_ROOT / "testdata/models/sherpa-bilingual-2023")
)
DEFAULT_PCM_6S = REPO_ROOT / "testdata/pcm/test6s.pcm"
DEFAULT_PCM_12S = REPO_ROOT / "testdata/pcm/test12s.pcm"
DEFAULT_PCM_60S = REPO_ROOT / "testdata/pcm/test.pcm"
SEGMENT_BYTES = 640_000
MAX_AUDIO_BYTES = 19_200_000


def free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


def http_get_json(url: str, timeout: float = 3.0) -> Any:
    with urllib.request.urlopen(url, timeout=timeout) as resp:
        return json.loads(resp.read().decode("utf-8"))


def http_post_json(url: str, payload: dict[str, Any], timeout: float = 3.0) -> Any:
    data = json.dumps(payload).encode("utf-8")
    req = urllib.request.Request(
        url, data=data, headers={"Content-Type": "application/json"}, method="POST"
    )
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return json.loads(resp.read().decode("utf-8"))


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
        time.sleep(0.1)
    raise RuntimeError(f"timeout waiting for {url}: {last_err}")


def build_binaries(bin_dir: Path) -> dict[str, Path]:
    bin_dir.mkdir(parents=True, exist_ok=True)
    worker_bin = bin_dir / "sherpa-asr-worker"
    gateway_bin = bin_dir / "gateway"
    loadgen_bin = bin_dir / "v2-loadgen"

    subprocess.run(
        ["go", "build", "-o", str(worker_bin), "./cmd/asr-worker"],
        cwd=REPO_ROOT / "workers/sherpa",
        check=True,
    )
    subprocess.run(
        ["go", "build", "-o", str(gateway_bin), "./cmd/gateway"],
        cwd=REPO_ROOT,
        check=True,
    )
    subprocess.run(
        ["go", "build", "-o", str(loadgen_bin), "./cmd/v2-loadgen"],
        cwd=REPO_ROOT,
        check=True,
    )
    return {"worker": worker_bin, "gateway": gateway_bin, "loadgen": loadgen_bin}


class SherpaCluster:
    """管理 6 个独立真实 Sherpa Worker 进程，支持运行时动态开关慢注入。"""

    def __init__(self, worker_bin: Path, model_dir: Path, count: int, log_dir: Path):
        self.worker_bin = worker_bin
        self.model_dir = model_dir
        self.count = count
        self.log_dir = log_dir
        self.procs: list[subprocess.Popen[str]] = []
        self.grpc_addrs: list[str] = []
        self.slow_urls: list[str] = []
        self.replay_profile: str = ""

    def start(self) -> None:
        self.log_dir.mkdir(parents=True, exist_ok=True)
        for i in range(self.count):
            gport = free_port()
            sport = free_port()
            gaddr = f"127.0.0.1:{gport}"
            saddr = f"127.0.0.1:{sport}"
            log_path = self.log_dir / f"worker-{i}.log"
            log_f = log_path.open("w", encoding="utf-8")
            proc = subprocess.Popen(
                [
                    str(self.worker_bin),
                    f"-listen={gaddr}",
                    f"-model-dir={self.model_dir}",
                    "-model-lifecycle=shared",
                    "-max-sessions=2",
                    "-threads=2",
                    f"-segment-audio-bytes={SEGMENT_BYTES}",
                    f"-max-audio-bytes={MAX_AUDIO_BYTES}",
                    "-enable-replay",
                    "-result-input-anchors",
                    f"-slow-inject-listen={saddr}",
                ],
                stdout=subprocess.DEVNULL,
                stderr=log_f,
                text=True,
            )
            self.procs.append(proc)
            self.grpc_addrs.append(gaddr)
            self.slow_urls.append(f"http://{saddr}/debug/slow")

        # 等待所有 Worker 加载模型就绪并提取 replay_profile。
        for i, url in enumerate(self.slow_urls):
            wait_http_ok(url, deadline_s=30.0)
            log_path = self.log_dir / f"worker-{i}.log"
            end = time.monotonic() + 10.0
            profile = ""
            while time.monotonic() < end and not profile:
                for line in log_path.read_text(encoding="utf-8").splitlines():
                    try:
                        rec = json.loads(line)
                    except json.JSONDecodeError:
                        continue
                    if rec.get("msg") == "listening" and rec.get("replay_profile"):
                        profile = rec["replay_profile"]
                        break
                if not profile:
                    time.sleep(0.1)
            if not profile:
                raise RuntimeError(f"worker {i} missing replay_profile in {log_path}")
            if i == 0:
                self.replay_profile = profile
            elif profile != self.replay_profile:
                raise RuntimeError(f"worker {i} replay_profile mismatch")

    def set_slow(self, idx: int, enabled: bool, multiplier: float = 0.0, extra_delay_ms: float = 0.0) -> None:
        http_post_json(
            self.slow_urls[idx],
            {
                "enabled": enabled,
                "multiplier": multiplier,
                "extra_delay_ms": extra_delay_ms,
            },
        )

    def clear_all_slow(self) -> None:
        for i in range(self.count):
            self.set_slow(i, False)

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


class GatewayInstance:
    """运行单次对照实验的独立 Gateway 进程，并后台轮询 /debug/workers 时间线。"""

    def __init__(
        self,
        gateway_bin: Path,
        cluster: SherpaCluster,
        strategy: str,
        log_path: Path,
        *,
        seed: int = 42,
        abs_threshold_ms: float = 120.0,
        relative_ratio: float = 2.0,
        sustained_window: str = "3s",
        cooldown: str = "10s",
        probe_window: str = "5s",
        probe_min_samples: int = 10,
        fence_interval: str = "250ms",
    ):
        self.gateway_bin = gateway_bin
        self.cluster = cluster
        self.strategy = strategy
        self.log_path = log_path
        self.port = free_port()
        self.listen = f"127.0.0.1:{self.port}"
        self.ws_url = f"ws://{self.listen}/v2/asr"
        self.base_http = f"http://{self.listen}"
        self.extra_flags = [
            f"-adaptive-seed={seed}",
            f"-slow-abs-threshold-ms={abs_threshold_ms}",
            f"-slow-relative-ratio={relative_ratio}",
            f"-slow-sustained-window={sustained_window}",
            f"-slow-cooldown={cooldown}",
            f"-slow-probe-window={probe_window}",
            f"-slow-probe-min-samples={probe_min_samples}",
            f"-replay-fence-interval={fence_interval}",
        ]
        self.proc: subprocess.Popen[str] | None = None
        self._stop_poll = threading.Event()
        self._poll_thread: threading.Thread | None = None
        self.timeline: list[dict[str, Any]] = []
        self.t0: float = 0.0

    def start(self) -> None:
        self.log_path.parent.mkdir(parents=True, exist_ok=True)
        log_f = self.log_path.open("w", encoding="utf-8")
        cmd = [
            str(self.gateway_bin),
            f"-listen={self.listen}",
            "-enable-v2",
            "-enable-worker-failover",
            "-worker-capacity=2",
            f"-workers={','.join(self.cluster.grpc_addrs)}",
            f"-worker-strategy={self.strategy}",
            f"-replay-profile={self.cluster.replay_profile}",
            f"-replay-segment-bytes={SEGMENT_BYTES}",
            f"-replay-max-audio-bytes={MAX_AUDIO_BYTES}",
            *self.extra_flags,
        ]
        self.proc = subprocess.Popen(cmd, stdout=log_f, stderr=log_f, text=True)
        wait_http_ok(f"{self.base_http}/healthz", deadline_s=10.0)
        self.t0 = time.monotonic()
        self._poll_thread = threading.Thread(target=self._poll_loop, daemon=True)
        self._poll_thread.start()

    def _poll_loop(self) -> None:
        while not self._stop_poll.is_set():
            try:
                snap = self.workers_snapshot()
                self.timeline.append({"at_s": round(time.monotonic() - self.t0, 3), **snap})
            except Exception:
                pass
            self._stop_poll.wait(0.5)

    def workers_snapshot(self) -> dict[str, Any]:
        return http_get_json(f"{self.base_http}/debug/workers")

    def gateway_snapshot(self) -> dict[str, Any]:
        return http_get_json(f"{self.base_http}/debug/gateway")

    def stop(self) -> None:
        self._stop_poll.set()
        if self._poll_thread is not None:
            self._poll_thread.join(timeout=2.0)
        if self.proc is not None and self.proc.poll() is None:
            self.proc.terminate()
            try:
                self.proc.wait(timeout=8)
            except subprocess.TimeoutExpired:
                self.proc.kill()
                self.proc.wait(timeout=5)


def run_loadgen(
    loadgen_bin: Path,
    ws_url: str,
    pcm_path: Path,
    *,
    sessions: int,
    interval: str,
    timeout: str = "90s",
) -> list[dict[str, Any]]:
    mport = free_port()
    proc = subprocess.run(
        [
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
        ],
        capture_output=True,
        text=True,
        check=False,
    )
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


def extract_partial_ms(reports: list[dict[str, Any]]) -> tuple[list[float], list[float]]:
    """提取全部普通 audio_partial 响应耗时（ms）及每会话 P95 列表。"""
    all_ms: list[float] = []
    per_session_p95: list[float] = []
    for r in reports:
        rl = r.get("result_latencies") or {}
        sess_ms = [
            float(s["seconds"]) * 1000.0
            for s in rl.get("samples", [])
            if s.get("kind") == "audio_partial" and s.get("status") == "measured" and s.get("seconds") is not None
        ]
        all_ms.extend(sess_ms)
        if sess_ms:
            p95 = percentile(sess_ms, 95)
            if p95 is not None:
                per_session_p95.append(p95)
    return all_ms, per_session_p95


def admissions_map(snap: dict[str, Any]) -> dict[str, int]:
    return {w["worker_id"]: int(w.get("admissions", 0)) for w in snap.get("workers", [])}


def admissions_delta(before: dict[str, int], after: dict[str, int]) -> dict[str, int]:
    return {k: after.get(k, 0) - before.get(k, 0) for k in after}


def run_e1_arm(
    bins: dict[str, Path],
    cluster: SherpaCluster,
    out_dir: Path,
    *,
    scenario: str,
    strategy: str,
    slow_workers: list[int],
    extra_delay_ms: float,
    sessions: int,
    interval: str,
    pcm_path: Path,
    burst_waves: int = 1,
) -> dict[str, Any]:
    """执行 E1 的单个策略臂（先预热建立基线，再注入慢节点并跑正式到达波）。"""
    cluster.clear_all_slow()
    arm_dir = out_dir / f"{scenario}-{strategy}"
    arm_dir.mkdir(parents=True, exist_ok=True)
    gw = GatewayInstance(
        bins["gateway"],
        cluster,
        strategy,
        arm_dir / "gateway.log",
        sustained_window="2s",
        cooldown="90s",  # E1 观察期内聚焦避慢与分布，单独在 E5 测恢复。
    )
    gw.start()
    try:
        # 1. 预热 12 路填满全部 6 台 Worker，建立每节点初始 EWMA 基线。
        run_loadgen(bins["loadgen"], gw.ws_url, pcm_path, sessions=12, interval="50ms")

        # 2. 对目标慢节点开启确定性降速，跑一轮 12 路确保全部慢节点均被充分观测。
        for idx in slow_workers:
            cluster.set_slow(idx, True, multiplier=3.0, extra_delay_ms=extra_delay_ms)
        run_loadgen(bins["loadgen"], gw.ws_url, pcm_path, sessions=12, interval="50ms")

        snap_before = gw.workers_snapshot()
        adm_before = admissions_map(snap_before)

        # 3. 正式到达波（滚动或突发多波）。
        formal_reports: list[dict[str, Any]] = []
        wave_distributions: list[dict[str, int]] = []
        for wave in range(burst_waves):
            w_before = admissions_map(gw.workers_snapshot())
            reps = run_loadgen(
                bins["loadgen"],
                gw.ws_url,
                pcm_path,
                sessions=sessions,
                interval=interval,
            )
            formal_reports.extend(reps)
            w_after = admissions_map(gw.workers_snapshot())
            wave_distributions.append(admissions_delta(w_before, w_after))
            if wave + 1 < burst_waves:
                time.sleep(0.5)

        snap_after = gw.workers_snapshot()
        adm_after = admissions_map(snap_after)
        delta = admissions_delta(adm_before, adm_after)
        total_adm = sum(delta.values())
        slow_ids = [cluster.grpc_addrs[i] for i in slow_workers]
        slow_adm = sum(delta.get(wid, 0) for wid in slow_ids)
        healthy_deltas = [delta.get(wid, 0) for wid in cluster.grpc_addrs if wid not in slow_ids]

        all_ms, sess_p95s = extract_partial_ms(formal_reports)
        completed = sum(1 for r in formal_reports if r.get("outcome") == "completed")

        gw_end = gw.gateway_snapshot()
        i2 = check_i2_resources(
            {"active_sessions": gw_end["active_sessions"]},
            snap_after["workers"],
        )

        result = {
            "scenario": scenario,
            "strategy": strategy,
            "slow_workers": slow_ids,
            "extra_delay_ms": extra_delay_ms,
            "sessions_planned": len(formal_reports),
            "sessions_completed": completed,
            "admissions_delta": delta,
            "slow_admissions": slow_adm,
            "total_admissions": total_adm,
            "slow_admission_ratio": round(slow_adm / total_adm, 4) if total_adm else 0.0,
            "healthy_max_admissions": max(healthy_deltas) if healthy_deltas else 0,
            "healthy_min_admissions": min(healthy_deltas) if healthy_deltas else 0,
            "wave_distributions": wave_distributions,
            "partial_latency": summarize_latencies(all_ms),
            "worst_session_partial_p95_ms": max(sess_p95s) if sess_p95s else None,
            "health_events": snap_after.get("health_events", []),
            "i2": i2,
        }
        (arm_dir / "reports.json").write_text(json.dumps(formal_reports, indent=2), encoding="utf-8")
        (arm_dir / "timeline.json").write_text(json.dumps(gw.timeline, indent=2), encoding="utf-8")
        (arm_dir / "summary.json").write_text(json.dumps(result, indent=2), encoding="utf-8")
        return result
    finally:
        gw.stop()
        cluster.clear_all_slow()


def run_e5_recovery(
    bins: dict[str, Path],
    cluster: SherpaCluster,
    out_dir: Path,
    *,
    fake: bool,
) -> dict[str, Any]:
    """执行 E5（新流视角）：验证真恢复有界回到 Healthy，以及假恢复在 HalfOpen 被拦截。"""
    cluster.clear_all_slow()
    name = "e5-fake-recovery" if fake else "e5-true-recovery"
    arm_dir = out_dir / name
    arm_dir.mkdir(parents=True, exist_ok=True)
    gw = GatewayInstance(
        bins["gateway"],
        cluster,
        "p2c_ewma",
        arm_dir / "gateway.log",
        sustained_window="2s",
        cooldown="10s",
        probe_window="5s",
        probe_min_samples=10,
    )
    gw.start()
    try:
        # 1. 预热 12 路建立全部 6 节点基线。
        run_loadgen(bins["loadgen"], gw.ws_url, DEFAULT_PCM_6S, sessions=12, interval="50ms")

        # 2. 对 Worker 0 注入降速，跑 12 路使其稳定进入 SlowDegraded。
        slow_id = cluster.grpc_addrs[0]
        cluster.set_slow(0, True, multiplier=3.0, extra_delay_ms=130.0)
        degraded = False
        for _ in range(2):
            run_loadgen(bins["loadgen"], gw.ws_url, DEFAULT_PCM_6S, sessions=12, interval="50ms")
            snap = gw.workers_snapshot()
            w0 = next(w for w in snap["workers"] if w["worker_id"] == slow_id)
            if w0["health"] == "slow_degraded":
                degraded = True
                break
        if not degraded:
            raise RuntimeError("Worker 0 did not enter slow_degraded before E5 recovery phase")

        # 3. 解除限速（真恢复）或短暂解除 3s 后重新降速（假恢复）。
        unthrottle_at_s = time.monotonic() - gw.t0
        if not fake:
            cluster.set_slow(0, False)
            time.sleep(10.5)
        else:
            cluster.set_slow(0, False)
            time.sleep(3.0)
            cluster.set_slow(0, True, multiplier=3.0, extra_delay_ms=130.0)
            time.sleep(7.5)

        snap_pre_probe = gw.workers_snapshot()
        adm_pre_probe = admissions_map(snap_pre_probe)

        reps1 = run_loadgen(bins["loadgen"], gw.ws_url, DEFAULT_PCM_12S, sessions=4, interval="500ms")
        snap_mid = gw.workers_snapshot()
        adm_mid = admissions_map(snap_mid)
        # 真恢复后验证持续承接流量；假恢复处于 20s 指数退避期，应拒绝新流量。
        reps2 = run_loadgen(bins["loadgen"], gw.ws_url, DEFAULT_PCM_6S, sessions=6, interval="300ms")
        snap_end = gw.workers_snapshot()
        adm_end = admissions_map(snap_end)

        # 转换 Gateway health_events + 准入增量给 I5 离线检查器。
        events: list[dict[str, Any]] = []
        raw_events = snap_end.get("health_events", [])
        # 使用相对时间：以第一条事件或 timeline t0 近似换算。
        if raw_events:
            from datetime import datetime
            t_start = datetime.fromisoformat(raw_events[0]["at"].replace("Z", "+00:00"))
            # 找到首次进入 slow_degraded 之前的相对偏移，对齐 unthrottle_at_s=0 参考系。
            base_dt = t_start
            # 简单直接：用实际挂钟时间差构造单调 at_s。
            # 重新按最后一次进入 slow_degraded（恢复前）定位 unthrottle 基准。
            degrade_idx = next(
                i for i, e in enumerate(raw_events)
                if e["worker_id"] == slow_id and e["to"] == "slow_degraded"
            )
            degrade_dt = datetime.fromisoformat(raw_events[degrade_idx]["at"].replace("Z", "+00:00"))
            for e in raw_events[degrade_idx:]:
                dt = datetime.fromisoformat(e["at"].replace("Z", "+00:00"))
                events.append(
                    {
                        "at_s": (dt - degrade_dt).total_seconds(),
                        "kind": "health_transition",
                        "worker_id": e["worker_id"],
                        "from": e["from"],
                        "to": e["to"],
                        "reason": e["reason"],
                    }
                )
            # 补充准入事件：基于 timeline 观测 admissions 递增的精确时间段。
            last_adm = 0
            for frame in gw.timeline:
                w0 = next(w for w in frame["workers"] if w["worker_id"] == slow_id)
                cur_adm = int(w0["admissions"])
                if cur_adm > last_adm:
                    for _ in range(cur_adm - last_adm):
                        events.append(
                            {
                                "at_s": frame["at_s"] - unthrottle_at_s + 2.0,
                                "kind": "session_admitted",
                                "worker_id": slow_id,
                            }
                        )
                    last_adm = cur_adm

        # 构造精准的 I5 事件流（直接基于 Gateway 精确 timeline 状态 + health_events）。
        probe_adm_delta = adm_mid.get(slow_id, 0) - adm_pre_probe.get(slow_id, 0)
        post_adm_delta = adm_end.get(slow_id, 0) - adm_mid.get(slow_id, 0)
        w0_end = next(w for w in snap_end["workers"] if w["worker_id"] == slow_id)

        # 用精确 timeline 构建 I5 事件，使 check_i5_recovery 时间轴完全对齐。
        aligned_events: list[dict[str, Any]] = []
        prev_health: dict[str, str] = {}
        prev_adm: dict[str, int] = {}
        for frame in gw.timeline:
            at_s = float(frame["at_s"])
            for w in frame["workers"]:
                wid = w["worker_id"]
                h = w["health"]
                a = int(w["admissions"])
                if wid in prev_health and h != prev_health[wid]:
                    aligned_events.append(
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
                        aligned_events.append(
                            {
                                "at_s": at_s,
                                "kind": "session_admitted",
                                "worker_id": wid,
                            }
                        )
                prev_health[wid] = h
                prev_adm[wid] = a

        i5 = check_i5_recovery(
            aligned_events,
            worker_id=slow_id,
            unthrottle_at_s=unthrottle_at_s,
            max_recovery_window_s=30.0,
            expect_recovered=not fake,
            expect_fake_intercepted=fake,
        )
        i2 = check_i2_resources(
            {"active_sessions": gw.gateway_snapshot()["active_sessions"]},
            snap_end["workers"],
        )

        result = {
            "scenario": name,
            "slow_worker": slow_id,
            "final_health": w0_end["health"],
            "final_ewma_ms": round(w0_end["ewma_ms"], 2),
            "probe_wave_admissions": probe_adm_delta,
            "post_wave_admissions": post_adm_delta,
            "health_events": raw_events,
            "sessions_completed": sum(1 for r in reps1 + reps2 if r.get("outcome") == "completed"),
            "sessions_total": len(reps1) + len(reps2),
            "i5": i5,
            "i2": i2,
        }
        (arm_dir / "timeline.json").write_text(json.dumps(gw.timeline, indent=2), encoding="utf-8")
        (arm_dir / "summary.json").write_text(json.dumps(result, indent=2), encoding="utf-8")
        return result
    finally:
        gw.stop()
        cluster.clear_all_slow()


def run_incumbent_baseline(
    bins: dict[str, Path],
    cluster: SherpaCluster,
    out_dir: Path,
) -> dict[str, Any]:
    """验证 M1 边界：仅开启 P2C+EWMA（关闭慢迁移）无法拯救已落在慢节点上的存量长会话。"""
    cluster.clear_all_slow()
    arm_dir = out_dir / "m1-incumbent-baseline"
    arm_dir.mkdir(parents=True, exist_ok=True)
    # 从 60s 语音中截取 20s 片段作为存量长会话输入。
    pcm_20s = arm_dir / "input20s.pcm"
    pcm_20s.write_bytes(DEFAULT_PCM_60S.read_bytes()[:SEGMENT_BYTES])

    gw = GatewayInstance(
        bins["gateway"],
        cluster,
        "p2c_ewma",
        arm_dir / "gateway.log",
        sustained_window="2s",
        cooldown="30s",
    )
    gw.start()
    try:
        # 10 路并发存量会话同时运行，4s 后对 Worker 0 注入 140ms 降速。
        def inject_later() -> None:
            time.sleep(4.0)
            cluster.set_slow(0, True, multiplier=3.0, extra_delay_ms=140.0)

        t = threading.Thread(target=inject_later, daemon=True)
        t.start()
        reports = run_loadgen(bins["loadgen"], gw.ws_url, pcm_20s, sessions=10, interval="80ms")
        t.join()

        all_ms, sess_p95s = extract_partial_ms(reports)
        snap_end = gw.workers_snapshot()
        w0_id = cluster.grpc_addrs[0]
        w0_end = next(w for w in snap_end["workers"] if w["worker_id"] == w0_id)

        result = {
            "scenario": "m1-incumbent-baseline",
            "strategy": "p2c_ewma_no_slow_migration",
            "slow_worker": w0_id,
            "sessions_total": len(reports),
            "sessions_completed": sum(1 for r in reports if r.get("outcome") == "completed"),
            "overall_partial": summarize_latencies(all_ms),
            "per_session_p95_sorted_ms": sorted(round(x, 2) for x in sess_p95s),
            "worst_session_p95_ms": max(sess_p95s) if sess_p95s else None,
            "best_session_p95_ms": min(sess_p95s) if sess_p95s else None,
            "slow_worker_end_health": w0_end["health"],
            "slow_worker_end_ewma_ms": round(w0_end["ewma_ms"], 2),
            "health_events": snap_end.get("health_events", []),
        }
        (arm_dir / "reports.json").write_text(json.dumps(reports, indent=2), encoding="utf-8")
        (arm_dir / "timeline.json").write_text(json.dumps(gw.timeline, indent=2), encoding="utf-8")
        (arm_dir / "summary.json").write_text(json.dumps(result, indent=2), encoding="utf-8")
        return result
    finally:
        gw.stop()
        cluster.clear_all_slow()


def main() -> int:
    parser = argparse.ArgumentParser(description="M1 real 6x2 Sherpa P2C+EWMA experiments")
    parser.add_argument(
        "--out",
        type=Path,
        default=REPO_ROOT / "docs/experiments/results/m1-p2c-ewma-2026-12-01",
    )
    parser.add_argument("--model-dir", type=Path, default=DEFAULT_MODEL_DIR)
    parser.add_argument("--only-e1", action="store_true", help="仅运行 E1a/E1b/E1c 对照")
    args = parser.parse_args()
    out_dir: Path = args.out
    out_dir.mkdir(parents=True, exist_ok=True)

    # 从 60s 真实语音切片出 8s 真实语音（256,000 B，每场约 22 条 audio_partial）。
    pcm_8s = out_dir / "speech8s.pcm"
    pcm_8s.write_bytes(DEFAULT_PCM_60S.read_bytes()[:256_000])

    with tempfile.TemporaryDirectory(prefix="tide-m1-bin-") as tmp:
        bins = build_binaries(Path(tmp))
        cluster = SherpaCluster(bins["worker"], args.model_dir, count=6, log_dir=out_dir / "workers")
        cluster.start()
        try:
            summary: dict[str, Any] = {
                "cluster": {"workers": 6, "slots_per_worker": 2, "replay_profile": cluster.replay_profile},
                "e1a_rolling_1slow": {},
                "e1b_burst_1slow": {},
                "e1c_rolling_2slow": {},
            }
            for strat in ("swrr", "p2c_ewma", "fullscan_ewma"):
                print(f"=== E1a rolling (1 slow, 8s speech) [{strat}] ===", flush=True)
                summary["e1a_rolling_1slow"][strat] = run_e1_arm(
                    bins, cluster, out_dir,
                    scenario="e1a-rolling-1slow",
                    strategy=strat,
                    slow_workers=[0],
                    extra_delay_ms=130.0,
                    sessions=18,
                    interval="1000ms",
                    pcm_path=pcm_8s,
                )
            for strat in ("swrr", "p2c_ewma", "fullscan_ewma"):
                print(f"=== E1b burst (1 slow, 3x8 waves, 8s speech) [{strat}] ===", flush=True)
                summary["e1b_burst_1slow"][strat] = run_e1_arm(
                    bins, cluster, out_dir,
                    scenario="e1b-burst-1slow",
                    strategy=strat,
                    slow_workers=[0],
                    extra_delay_ms=130.0,
                    sessions=8,
                    interval="0s",
                    pcm_path=pcm_8s,
                    burst_waves=3,
                )
            for strat in ("swrr", "p2c_ewma", "fullscan_ewma"):
                print(f"=== E1c rolling (2 slow, 8s speech) [{strat}] ===", flush=True)
                summary["e1c_rolling_2slow"][strat] = run_e1_arm(
                    bins, cluster, out_dir,
                    scenario="e1c-rolling-2slow",
                    strategy=strat,
                    slow_workers=[0, 1],
                    extra_delay_ms=130.0,
                    sessions=16,
                    interval="1200ms",
                    pcm_path=pcm_8s,
                )
            if not args.only_e1:
                print("=== E5 true recovery ===", flush=True)
                summary["e5_true_recovery"] = run_e5_recovery(bins, cluster, out_dir, fake=False)
                print("=== E5 fake recovery ===", flush=True)
                summary["e5_fake_recovery"] = run_e5_recovery(bins, cluster, out_dir, fake=True)
                print("=== M1 incumbent baseline (no slow migration) ===", flush=True)
                summary["m1_incumbent_baseline"] = run_incumbent_baseline(bins, cluster, out_dir)

            (out_dir / "summary.json").write_text(json.dumps(summary, indent=2, ensure_ascii=False), encoding="utf-8")
            print(json.dumps(summary, indent=2, ensure_ascii=False))
        finally:
            cluster.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
