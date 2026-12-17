"""M3 E5 真实 Sherpa 12 路基线回归抽检：验证 M2 运行时优化对真实 ASR 推理与全功能高可用路径零回退。"""

from __future__ import annotations

import json
from pathlib import Path
import tempfile
import time

from capacity_harness import http_get_json, http_post_json
from p2c_m1_eval import (
    DEFAULT_MODEL_DIR,
    DEFAULT_PCM_60S,
    GatewayInstance,
    SherpaCluster,
    build_binaries,
)
from p2c_m2_eval import run_loadgen_transcript


def main() -> int:
    out_dir = Path("docs/experiments/results/capacity-m3-e5-real-asr-2026-12-03")
    out_dir.mkdir(parents=True, exist_ok=True)
    pcm_path = out_dir / "speech12s.pcm"
    pcm_path.write_bytes(DEFAULT_PCM_60S.read_bytes()[: 12 * 32000])

    with tempfile.TemporaryDirectory(prefix="tide-m3-e5-real-") as tmp:
        bins = build_binaries(Path(tmp))
        cluster = SherpaCluster(bins["worker"], DEFAULT_MODEL_DIR, 6, out_dir / "workers")
        cluster.start()
        try:
            gw = GatewayInstance(bins["gateway"], cluster, "p2c_ewma", out_dir / "gateway.log")
            gw.extra_flags.append("-enable-slow-migration")
            gw.extra_flags.append("-enable-debug-gc")
            gw.start()
            try:
                reports = run_loadgen_transcript(
                    bins["loadgen"],
                    gw.ws_url,
                    pcm_path,
                    sessions=12,
                    interval="100ms",
                    timeout="90s",
                    record_transcripts=True,
                )
                time.sleep(1.0)
                rt = http_post_json(f"{gw.base_http}/debug/gc")
                gs = http_get_json(f"{gw.base_http}/debug/gateway")
                ws = http_get_json(f"{gw.base_http}/debug/workers")
            finally:
                gw.stop()
        finally:
            cluster.stop()

    completed = [r for r in reports if r.get("outcome") == "completed"]
    transcripts: list[str] = []
    seq_ok = True
    for r in completed:
        updates = r.get("updates") or []
        prev_seq = 0
        finals: list[str] = []
        for u in updates:
            seq = int(u.get("seq", 0))
            if seq <= prev_seq:
                seq_ok = False
            prev_seq = seq
            if u.get("final"):
                finals.append(str(u.get("text", "")))
        transcripts.append("".join(finals))
    non_empty = [t for t in transcripts if t.strip()]
    unique_texts = sorted(set(non_empty))

    il = rt.get("internal_latency", {})
    up_cnt = int(il.get("ingress_to_grpc_send", {}).get("count", 0))
    dn_cnt = int(il.get("grpc_recv_to_ws_write", {}).get("count", 0))
    active = int(gs.get("active_sessions", -1))
    replay_bytes = int((ws.get("failover") or {}).get("replay_bytes", -1))

    passed = (
        len(reports) == 12
        and len(completed) == 12
        and seq_ok
        and len(non_empty) == 12
        and len(unique_texts) == 1
        and up_cnt > 0
        and dn_cnt > 0
        and active == 0
        and replay_bytes == 0
    )
    summary = {
        "experiment": "E5_real_sherpa_12stream_spot_check",
        "passed": passed,
        "sessions_total": len(reports),
        "sessions_completed": len(completed),
        "non_empty_transcripts": len(non_empty),
        "unique_transcript_count": len(unique_texts),
        "sample_transcript": unique_texts[0] if unique_texts else "",
        "uplink_samples": up_cnt,
        "downlink_samples": dn_cnt,
        "post_gc_active_sessions": active,
        "post_gc_replay_bytes": replay_bytes,
    }
    (out_dir / "summary.json").write_text(json.dumps(summary, indent=2, ensure_ascii=False), encoding="utf-8")
    print(json.dumps(summary, indent=2, ensure_ascii=False), flush=True)
    return 0 if passed else 1


if __name__ == "__main__":
    raise SystemExit(main())
