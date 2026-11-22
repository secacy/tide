"""Reconcile the real-ASR client, native lifecycle log, and scrape evidence."""

import argparse
from collections import Counter
from datetime import datetime
import json
import math
from pathlib import Path
from statistics import median

from check_clock import verify_clock
from real_baseline import ATTEMPTS, CLIENT_DONE, GATEWAY_DONE, IDLE_METRICS, INTERVAL, SESSIONS, save

JOBS = {"gateway", "worker", "loadgen"}
MODEL_EVENTS = {"model_creation_failed", "model_created", "engine_closed"}


def load(path):
    return json.loads(path.read_text())


def timestamp(text):
    return datetime.fromisoformat(text).timestamp()


def within(value, maximum):
    return type(value) in (int, float) and math.isfinite(value) and 0 <= value <= maximum


def job_series(matrix):
    return {
        series["metric"]["job"]: {t: float(v) for t, v in series["values"]}
        for series in matrix
    }


def gauge(series):
    return {t: float(v) for t, v in series[0]["values"]} if len(series) == 1 else {}


def scrape_status(data, start, stop):
    health = job_series(data["up"])
    clocks = job_series(data["timestamp(up)"])
    gaps = {}
    for job, samples in clocks.items():
        stamps = sorted(set(samples.values()))
        gaps[job] = max((b - a for a, b in zip(stamps, stamps[1:])), default=None)
    passed = (
        set(health) == set(clocks) == JOBS
        and all(samples and all(value == 1 for value in samples.values()) for samples in health.values())
        and all(gap is not None and 0 < gap <= 3.5 for gap in gaps.values())
        and all(min(samples.values()) <= start and max(samples.values()) >= stop for samples in clocks.values())
    )
    return passed, gaps, clocks


def idle_scrapes(data, gateway_clock):
    """Return actual Gateway scrape times at which all tracked resources were empty."""
    gauges = [gauge(data[metric]) for metric in IDLE_METRICS]
    return sorted({
        stamp for t, stamp in gateway_clock.items()
        if all(samples.get(t) == 0 for samples in gauges)
    })


def worker_events(path):
    events = []
    for line in path.read_text().splitlines():
        if line.startswith("{"):
            raw = json.loads(line)
            if raw.get("msg") in MODEL_EVENTS:
                events.append(raw)
    return events


def verify_case(row, events, idle, worker_rss, cutoff, expected_start):
    start = timestamp(row["started_at"])
    finish = timestamp(row["finished_at"])
    in_slot = [event for t, event in events if start <= t < cutoff]
    native = (
        [event["msg"] for event in in_slot] == ["model_created", "engine_closed"]
        and in_slot[0]["model_id"] == in_slot[1]["model_id"]
        and within(in_slot[0].get("load_ms"), math.inf)
        and within(in_slot[1].get("close_ms"), math.inf)
        and timestamp(in_slot[0]["time"]) <= finish
        and timestamp(in_slot[0]["time"]) <= timestamp(in_slot[1]["time"])
    )
    cleaned_at = max(finish, timestamp(in_slot[-1]["time"])) if native else finish
    idle_at = next((t for t in idle if cleaned_at <= t < cutoff), None)
    active_rss = [value for t, value in worker_rss.items() if start <= t <= finish]
    idle_rss = [value for t, value in worker_rss.items() if cleaned_at <= t < cutoff]
    checks = {
        "scheduled_nonoverlap": abs(timestamp(row["planned_start_at"]) - expected_start) < 1e-5
        and within(row["start_lag_seconds"], math.inf) and start <= finish < cutoff,
        "complete_input": row["outcome"] == "completed" and row["final_offset"] == 640000
        and row["audio_write_samples"] == 200 and row["resume_attempts"] == row["resumes"] == 0,
        "first_text": within(row["first_text_seconds"], 2),
        "tail": within(row["end_to_completed_seconds"], .5),
        "audio_pacing": within(row["max_audio_write_lag_seconds"], .1),
        "model_lifecycle": native,
        "gateway_idle_after_close": idle_at is not None,
        "worker_rss_observed": bool(active_rss and idle_rss),
    }
    return {
        "client": row, "checks": checks, "native_events": in_slot,
        "load_ms": in_slot[0]["load_ms"] if native else None,
        "close_ms": in_slot[1]["close_ms"] if native else None,
        "first_gateway_idle_scrape": idle_at,
        "active_worker_rss_max_bytes": max(active_rss, default=None),
        "idle_worker_rss_last_bytes": idle_rss[-1] if idle_rss else None,
    }


def distribution(values):
    data = [value for value in values if value is not None]
    return {"samples": len(data), "min": min(data), "median": median(data), "max": max(data)} if data else {"samples": 0}


def verify_batch(batch):
    data = load(batch/"prometheus.json")
    window = load(batch/"window.json")
    rows = sorted((json.loads(line) for line in (batch/"client.out").read_text().splitlines()),
                  key=lambda row: row["session"])
    initial, final = window["initial"], window["final"]
    first = timestamp(rows[0]["planned_start_at"])
    active = gauge(data[IDLE_METRICS[0]])
    completed = sum(row["outcome"] == "completed" for row in rows)
    scrape_ok, gaps, clocks = scrape_status(data, first, max(timestamp(row["finished_at"]) for row in rows))
    idle = idle_scrapes(data, clocks.get("gateway", {}))
    rss_series = job_series(data["process_resident_memory_bytes"]).get("worker", {})
    worker_rss = {stamp: rss_series[t] for t, stamp in clocks.get("worker", {}).items()
                  if t in rss_series and 0 < rss_series[t] < math.inf}
    events = [(timestamp(event["time"]), event) for event in worker_events(batch/"worker.err")]
    model_ids = {event["model_id"] for _, event in events if event["msg"] == "model_created"}
    cases = []
    for i, row in enumerate(rows):
        cutoff = timestamp(rows[i+1]["started_at"]) if i+1 < len(rows) else window["end"]
        cases.append(verify_case(row, events, idle, worker_rss, cutoff, first + i*INTERVAL))

    clock = verify_clock(rows, window["clock_drift_seconds"])
    exits = load(batch/"exit-codes.json")
    checks = {
        "all_attempts_reported": [r["session"] for r in rows] == list(range(1, SESSIONS+1))
        and final[ATTEMPTS] == SESSIONS,
        "client_and_gateway_agree": completed == final[CLIENT_DONE] == final[GATEWAY_DONE],
        "initial_idle": all(initial[key] == 0 for key in (*IDLE_METRICS, ATTEMPTS)),
        "final_idle": all(final[key] == 0 for key in IDLE_METRICS),
        "observed_single_session_at_most": bool(active) and set(active.values()) <= {0, 1},
        "scrape_quality": scrape_ok,
        "client_clock_consistency": clock["passed"],
        "every_native_event_matched": len(events) == 2*SESSIONS and len(model_ids) == SESSIONS
        and sum(len(case["native_events"]) for case in cases) == len(events),
        "processes_exited": exits == dict.fromkeys(("client", "worker", "gateway", "prometheus"), 0),
        "all_case_checks": all(all(case["checks"].values()) for case in cases),
    }
    timings = {
        "first_text_ms": distribution(None if row["first_text_seconds"] is None else row["first_text_seconds"]*1000 for row in rows),
        "tail_ms": distribution(None if row["end_to_completed_seconds"] is None else row["end_to_completed_seconds"]*1000 for row in rows),
        "load_ms": distribution(case["load_ms"] for case in cases),
        "close_ms": distribution(case["close_ms"] for case in cases),
        "audio_write_lag_ms": distribution(None if row["max_audio_write_lag_seconds"] is None else row["max_audio_write_lag_seconds"]*1000 for row in rows),
        "arrival_lag_ms": distribution(row["start_lag_seconds"]*1000 for row in rows),
    }
    return {
        "checks": checks, "passed": all(checks.values()), "planned": SESSIONS, "completed": completed,
        "window": window, "clock_consistency": clock, "scrape_gap_seconds": gaps,
        "activity_evaluations": dict(Counter(active.values())),
        "worker_rss_samples": len(worker_rss),
        "worker_rss_initial_bytes": next((v for t, v in worker_rss.items() if t < first), None),
        "worker_rss_sampled_max_bytes": max(worker_rss.values(), default=None),
        "worker_rss_last_idle_bytes": cases[-1]["idle_worker_rss_last_bytes"],
        "timings": timings, "cases": cases,
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("collection", type=Path)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    batches = [verify_batch(args.collection/f"batch-{n}") for n in (1, 2)]
    summary = {
        "identity": load(args.collection/"identity.json"),
        "passed": all(batch["passed"] for batch in batches),
        "batches": batches,
    }
    save(args.output, summary)
    for n, batch in enumerate(batches, 1):
        failed = [name for name, passed in batch["checks"].items() if not passed]
        print(f"batch {n}: {batch['completed']}/{batch['planned']} completed, failed checks: {failed}")
    return 0 if summary["passed"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
