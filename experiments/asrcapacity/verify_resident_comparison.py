"""Verify the fixed crossover without loading models or trusting driver summaries."""
import argparse
import json
from pathlib import Path

from check_clock import verify_clock
from real_baseline import ATTEMPTS, CLIENT_DONE, GATEWAY_DONE, IDLE_METRICS, save
from resident_comparison import ORDER
from verify_real_baseline import (
    distribution, gauge, idle_scrapes, job_series, load, scrape_status, timestamp,
    verify_batch, within,
)


def resident_batch(batch):
    data, window = load(batch/"prometheus.json"), load(batch/"window.json")
    rows = sorted((json.loads(line) for line in (batch/"client.out").read_text().splitlines()), key=lambda r: r["session"])
    logs = [json.loads(line) for line in (batch/"worker.err").read_text().splitlines() if line.startswith("{")]
    models = [e for e in logs if e.get("msg") in ("model_created", "model_closed")]
    streams = [e for e in logs if e.get("msg") in ("stream_created", "stream_closed")]
    failures = [e for e in logs if e.get("msg") in ("model_creation_failed", "stream_creation_failed")]
    listening = [e for e in logs if e.get("msg") == "listening"]
    first, last = timestamp(rows[0]["planned_start_at"]), max(timestamp(r["finished_at"]) for r in rows)
    scrape_ok, gaps, clocks = scrape_status(data, first, last)
    idle = idle_scrapes(data, clocks.get("gateway", {}))
    rss = job_series(data["process_resident_memory_bytes"]).get("worker", {})
    worker_rss = {stamp: rss[t] for t, stamp in clocks.get("worker", {}).items() if t in rss}
    model_ok = (
        [e["msg"] for e in models] == ["model_created", "model_closed"]
        and models[0]["model_id"] == models[1]["model_id"] == 1
        and within(models[0].get("load_ms"), float("inf"))
        and within(models[1].get("close_ms"), float("inf"))
        and len(listening) == 1 and listening[0]["model_loaded"] is True
        and timestamp(models[0]["time"]) <= timestamp(listening[0]["time"]) < first
        and timestamp(models[1]["time"]) >= last
    )
    cases = []
    for i, row in enumerate(rows):
        start, end = timestamp(row["started_at"]), timestamp(row["finished_at"])
        cutoff = timestamp(rows[i+1]["started_at"]) if i+1 < len(rows) else window["end"]
        events = [e for e in streams if e.get("session_id") == row["session"]]
        paired = (
            [e["msg"] for e in events] == ["stream_created", "stream_closed"]
            and all(e["model_id"] == 1 and e["segment_id"] == 1 for e in events)
            and start <= timestamp(events[0]["time"]) <= end
            and timestamp(events[0]["time"]) <= timestamp(events[1]["time"]) < cutoff
            and within(events[0].get("create_ns"), float("inf"))
            and within(events[1].get("release_ns"), float("inf"))
        )
        closed_at = max(end, timestamp(events[-1]["time"])) if paired else end
        idle_at = next((t for t in idle if closed_at <= t < cutoff), None)
        active_rss = [v for t, v in worker_rss.items() if start <= t <= end]
        after_rss = [v for t, v in worker_rss.items() if closed_at <= t < cutoff]
        checks = {
            "complete_input": row["outcome"] == "completed" and row["final_offset"] == 640000
            and row["audio_write_samples"] == 200 and row["resume_attempts"] == row["resumes"] == 0,
            "first_text": within(row["first_text_seconds"], 2),
            "tail": within(row["end_to_completed_seconds"], .5),
            "audio_pacing": within(row["max_audio_write_lag_seconds"], .1),
            "independent_arrival": abs(timestamp(row["planned_start_at"]) - (first+i*25)) < 1e-5
            and within(row["start_lag_seconds"], float("inf")) and start <= end < cutoff,
            "stream_lifecycle": paired,
            "gateway_idle_after_close": idle_at is not None,
            "rss_observed": bool(active_rss and after_rss),
        }
        cases.append({
            "client": row, "checks": checks, "native_events": events,
            "stream_create_ms": events[0]["create_ns"]/1e6 if paired else None,
            "stream_close_ms": events[1]["release_ns"]/1e6 if paired else None,
            "first_gateway_idle_scrape": idle_at,
            "active_worker_rss_max_bytes": max(active_rss, default=None),
            "idle_worker_rss_last_bytes": after_rss[-1] if after_rss else None,
        })
    completed = sum(r["outcome"] == "completed" for r in rows)
    final = window["final"]
    clock = verify_clock(rows, window["clock_drift_seconds"])
    active = gauge(data[IDLE_METRICS[0]])
    checks = {
        "all_attempts_reported": [r["session"] for r in rows] == list(range(1,13)) and final[ATTEMPTS] == 12,
        "completed_counters": completed == final[CLIENT_DONE] == final[GATEWAY_DONE],
        "initial_idle": all(v == 0 for v in window["initial"].values()),
        "final_idle": all(final[key] == 0 for key in IDLE_METRICS),
        "single_active": bool(active) and set(active.values()) <= {0,1},
        "scrape_quality": scrape_ok, "clock_consistency": clock["passed"],
        "model_loaded_before_listening_and_closed_after_sessions": model_ok,
        "native_events_complete": len(streams) == 24 and not failures,
        "processes_exited": load(batch/"exit-codes.json") == dict.fromkeys(("client","worker","gateway","prometheus"),0),
        "all_case_checks": all(all(case["checks"].values()) for case in cases),
    }
    return {
        "passed": all(checks.values()), "checks": checks, "planned":12, "completed":completed,
        "window":window, "clock_consistency":clock, "scrape_gap_seconds":gaps,
        "model_events":models, "listening":listening, "cases":cases,
        "worker_rss_sampled_max_bytes":max(worker_rss.values(), default=None),
        "worker_rss_last_idle_bytes": cases[-1]["idle_worker_rss_last_bytes"],
        "timings": {
            "first_text_ms":distribution(r["first_text_seconds"]*1000 if r["first_text_seconds"] is not None else None for r in rows),
            "tail_ms":distribution(r["end_to_completed_seconds"]*1000 if r["end_to_completed_seconds"] is not None else None for r in rows),
            "stream_create_ms":distribution(c["stream_create_ms"] for c in cases),
            "stream_close_ms":distribution(c["stream_close_ms"] for c in cases),
            "audio_write_lag_ms":distribution(r["max_audio_write_lag_seconds"]*1000 if r["max_audio_write_lag_seconds"] is not None else None for r in rows),
        },
    }


def reconcile(root):
    conditions = load(root/"conditions.json")
    if conditions["order"] != list(ORDER) or conditions["sessions_per_batch"] != 12 or conditions["interval_seconds"] != 25 or conditions["synthetic_warmup"] is not False:
        raise ValueError("crossover conditions changed")
    identity = load(root/"identity.json")
    batches = []
    for n, mode in enumerate(ORDER, 1):
        batch = root/f"batch-{n}"
        commands = load(batch/"commands.json")
        if f"-model-lifecycle={mode}" not in commands["worker"]:
            raise ValueError("worker lifecycle differs from the crossover plan")
        result = resident_batch(batch) if mode == "resident" else verify_batch(batch)
        result.update(number=n, lifecycle=mode)
        rows = [case["client"] for case in result["cases"]]
        result["first_session"] = rows[0]
        result["following_first_text_ms"] = distribution(r["first_text_seconds"]*1000 if r["first_text_seconds"] is not None else None for r in rows[1:])
        if mode == "per-session":
            logs = [json.loads(line) for line in (batch/"worker.err").read_text().splitlines() if line.startswith("{")]
            result["listening"] = [event for event in logs if event.get("msg") == "listening"]
        data = load(batch/"prometheus.json")
        resources = {}
        for series in data["process_cpu_seconds_total"]:
            samples = [(t, float(value)) for t, value in series["values"]]
            resources[series["metric"]["job"]] = {
                "cpu_delta_seconds": samples[-1][1] - samples[0][1],
                "cpu_sample_window_seconds": samples[-1][0] - samples[0][0],
            }
        result["resources"] = resources
        batches.append(result)
    pairs = []
    for a,b in ((batches[0], batches[1]), (batches[3], batches[2])):
        base, candidate = a["timings"]["first_text_ms"]["median"], b["timings"]["first_text_ms"]["median"]
        pairs.append({
            "per_session_batch":a["number"],"resident_batch":b["number"],
            "first_text_median_reduction_ms":base-candidate,
            "first_text_median_reduction_percent":100*(base-candidate)/base,
        })
    summary = {
        "identity": identity, "conditions": conditions,
        "passed": all(batch["passed"] for batch in batches),
        "batches": batches, "pairs": pairs,
    }
    interruption = root/"interruption.json"
    if interruption.exists():
        record = load(interruption)
        reports = root/record["artifact_directory"]/"client.out"
        partial = [json.loads(line) for line in reports.read_text().splitlines()]
        if len(partial) != record["completed_reports"]:
            raise ValueError("interrupted batch report count changed")
        summary["interruption"] = record
        summary["interruption"]["client_reports"] = partial
    return summary


if __name__ == "__main__":
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("collection",type=Path)
    parser.add_argument("--output",type=Path,required=True)
    args=parser.parse_args()
    summary=reconcile(args.collection)
    save(args.output,summary)
    for batch in summary["batches"]:
        print(batch["number"],batch["lifecycle"],batch["completed"],"failed checks",[k for k,v in batch["checks"].items() if not v])
    print(summary["pairs"])
    raise SystemExit(0 if summary["passed"] else 1)
