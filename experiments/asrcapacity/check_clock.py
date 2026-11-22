"""Verify UTC timestamps against monotonic launch delays in a loadgen report."""

import argparse
from datetime import datetime
import json
import math
from pathlib import Path


def verify_clock(rows, batch_drift):
    """Report the ordering check and maximum difference between the two clocks."""
    tolerance = batch_drift + 0.001
    valid_drift = math.isfinite(batch_drift) and 0 <= batch_drift < 0.2
    max_difference = None
    invalid_sessions = []
    for row in rows:
        try:
            planned = datetime.fromisoformat(row["planned_start_at"])
            started = datetime.fromisoformat(row["started_at"])
            finished = datetime.fromisoformat(row["finished_at"])
            run = row.get("run_started_at")
            timeline = [started, datetime.fromisoformat(run), finished] if run else [started, finished]
            if any(t.tzinfo is None for t in [planned, *timeline]):
                raise ValueError("missing UTC offset")
            lag = row["start_lag_seconds"]
            difference = abs((started - planned).total_seconds() - lag)
            if not math.isfinite(difference):
                raise ValueError("non-finite launch delay")
        except (KeyError, TypeError, ValueError):
            invalid_sessions.append(row.get("session"))
            continue
        max_difference = max(max_difference or 0, difference)
        if timeline != sorted(timeline) or difference > tolerance:
            invalid_sessions.append(row.get("session"))
    return {
        "passed": valid_drift and max_difference is not None and not invalid_sessions,
        "batch_drift_seconds": batch_drift,
        "tolerance_seconds": tolerance,
        "max_difference_seconds": max_difference,
        "invalid_sessions": invalid_sessions,
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("report", type=Path, help="v2-loadgen JSONL report")
    parser.add_argument("summary", type=Path, help="screen summary with raw_clock_drift_seconds")
    args = parser.parse_args()
    rows = [json.loads(line) for line in args.report.read_text().splitlines()]
    summary = json.loads(args.summary.read_text())
    result = verify_clock(rows, summary["raw_clock_drift_seconds"])
    print(json.dumps(result, indent=2))
    raise SystemExit(0 if result["passed"] else 1)
