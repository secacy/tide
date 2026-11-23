"""Independently reconcile every emitted result against original input writes."""
import argparse
from collections import defaultdict
import hashlib
import json
import math
from pathlib import Path

PCM_SHA = "f51ebd66caf66c5b51d58386ab9611e9653d6b9f34b0c41c810265a150e045d9"


def require(condition, message):
    if not condition:
        raise ValueError(message)


def load(path):
    return json.loads(path.read_text())


def distribution(values):
    """Nearest-rank empirical quantiles; no interpolation or zero-filled gaps."""
    if not values:
        return {"n": 0}
    values = sorted(values)
    require(all(math.isfinite(x) and x >= 0 for x in values), "invalid duration")
    return {"n": len(values), "min": values[0], "p50": values[math.ceil(.5 * len(values)) - 1],
            "p95": values[math.ceil(.95 * len(values)) - 1], "p99": values[math.ceil(.99 * len(values)) - 1],
            "max": values[-1], "mean": sum(values) / len(values)}


def expected_cases():
    cases = []
    for group in range(1, 4):
        cases.append({"name": f"control-{group:02}", "traced": False, "segment_bytes": 0})
        cases.extend({"name": f"regular-{(group-1)*4+i:02}", "traced": True, "segment_bytes": 0} for i in range(1, 5))
    cases.extend({"name": f"segmented-{i:02}", "traced": True, "segment_bytes": 320000} for i in range(1, 4))
    return cases


def indexed(events, kind, key):
    selected = [event for event in events if event["kind"] == kind]
    result = {event[key]: event for event in selected}
    require(len(result) == len(selected), f"duplicate {kind}")
    return result


def single(events, kind):
    selected = [event for event in events if event["kind"] == kind]
    require(len(selected) == 1, f"expected one {kind}")
    return selected[0]


def reconcile(summary, events, case):
    name = case["name"]
    require(summary["name"] == name and summary["traced"] == case["traced"] and summary["segment_bytes"] == case["segment_bytes"], f"case identity mismatch: {name}")
    require(summary["realtime"] and summary["input_bytes"] == 640000 and summary["completed"] and summary["final_offset"] == 640000 and summary["completion_ack_written"], f"incomplete: {name}")
    require(not summary.get("error") and not summary.get("cleanup_error") and not summary["overflow"] and summary["gateway_active"] == 0 and summary["resume_attempts"] == 0, f"unclean: {name}")
    require(summary["audio_write_samples"] == 200, f"missing original writes: {name}")
    timing = summary["result_latencies"]
    samples = timing["samples"]
    require(samples and timing["results_seen"] == len(samples) == summary["applied_seq"] and timing["dropped_results"] == timing["dropped_chunks"] == 0, f"measurement loss: {name}")
    require([int(s["seq"]) for s in samples] == list(range(1, len(samples)+1)), f"result sequence gap: {name}")
    require(all(s["status"] == "measured" and s["seconds"] is not None and math.isfinite(s["seconds"]) and s["seconds"] >= 0 for s in samples), f"missing/invalid measurements: {name}")
    finals = [s for s in samples if s["kind"].endswith("_final")]
    expected_kind = "segment_final" if case["segment_bytes"] else "input_end_final"
    require([s["kind"] for s in finals] == [expected_kind] * (2 if case["segment_bytes"] else 1), f"wrong final population: {name}")
    allowed = {"audio_partial", "segment_partial", "segment_final"} if case["segment_bytes"] else {"audio_partial", "input_end_partial", "input_end_final"}
    require(all(s["kind"] in allowed for s in samples), f"unexpected origin/final kind: {name}")
    rows = [{"case": name, "seq": int(s["seq"]), "end_offset": int(s["end_offset"]), "kind": s["kind"], "response_ms": s["seconds"] * 1000} for s in samples]
    if not case["traced"]:
        require(not events, f"untraced control has events: {name}")
        return rows, None
    require(0 < len(events) <= 50000 and all(not e["failed"] and e["at_ns"] >= 0 for e in events), f"bad events: {name}")
    require(all("start_ns" not in e or 0 <= e["start_ns"] <= e["at_ns"] for e in events), f"bad event duration: {name}")
    by_audio = {kind: indexed(events, kind, "offset") for kind in ("client.audio_write", "gateway.audio_receive", "gateway.grpc_send", "worker.audio_receive")}
    expected_offsets = set(range(0, 640000, 3200))
    for kind, mapping in by_audio.items():
        require(set(mapping) == expected_offsets and all(e["bytes"] == 3200 for e in mapping.values()), f"audio missing/duplicated: {name}/{kind}")
    by_result = {kind: indexed(events, kind, "seq") for kind in ("worker.result_send", "gateway.result_receive", "gateway.result_write", "client.result_receive")}
    for kind, mapping in by_result.items():
        require(set(mapping) == set(range(1, len(samples)+1)), f"result missing/duplicated: {name}/{kind}")
    starts = [by_audio["client.audio_write"][offset]["start_ns"] for offset in sorted(expected_offsets)]
    gaps = [b-a for a, b in zip(starts, starts[1:])]
    require(all(gap >= 0 for gap in gaps), "reversed audio writes")
    phase_names = ("client_to_gateway", "gateway_input_wait", "grpc_to_worker", "worker_response_wait", "worker_to_gateway", "gateway_output_wait", "gateway_to_client")
    for row in rows:
        seq, end = row["seq"], row["end_offset"]
        require(0 < end <= 640000 and end % 2 == 0, f"invalid anchor {name}/{seq}")
        if row["kind"].startswith("input_end_"):
            require(end == 640000, "input end anchor mismatch")
            client_write = single(events, "client.end_write")["start_ns"]
            gateway_read = single(events, "gateway.end_receive")["at_ns"]
            gateway_send = single(events, "gateway.grpc_close_send")["start_ns"]
            worker_read = single(events, "worker.end_receive")["at_ns"]
        else:
            offset = (end-1)//3200*3200
            client_write = by_audio["client.audio_write"][offset]["start_ns"]
            gateway_read = by_audio["gateway.audio_receive"][offset]["at_ns"]
            gateway_send = by_audio["gateway.grpc_send"][offset]["start_ns"]
            worker_read = by_audio["worker.audio_receive"][offset]["at_ns"]
        require(by_result["worker.result_send"][seq]["offset"] == by_result["gateway.result_receive"][seq]["offset"] == end, "anchor changed over gRPC/Gateway")
        times = [client_write, gateway_read, gateway_send, worker_read,
                 by_result["worker.result_send"][seq]["start_ns"], by_result["gateway.result_receive"][seq]["at_ns"],
                 by_result["gateway.result_write"][seq]["start_ns"], by_result["client.result_receive"][seq]["at_ns"]]
        require(all(a <= b for a, b in zip(times, times[1:])), f"reversed causal boundary: {name}/{seq}")
        phases = {phase: b-a for phase, a, b in zip(phase_names, times, times[1:])}
        response_ns = times[-1]-times[0]
        require(abs(response_ns-row["response_ms"]*1e6) <= 1, f"client duration does not match trace: {name}/{seq}")
        require(sum(phases.values()) == response_ns, "critical path does not close")
        row["phases_ns"] = phases
        row["gateway_input_ms"] = phases["gateway_input_wait"] / 1e6
        row["gateway_output_ms"] = phases["gateway_output_wait"] / 1e6
        row["gateway_internal_ms"] = row["gateway_input_ms"] + row["gateway_output_ms"]
    return rows, max(gaps)


def analyze(root):
    require(load(root / "exit.json")["returncode"] == 0, "diagnostic process failed")
    identity, conditions = load(root / "identity.json"), load(root / "data/conditions.json")
    require(identity["pcm_sha256"] == conditions["pcm_sha256"] == PCM_SHA, "input identity changed")
    cases = expected_cases()
    require(conditions["cases"] == cases, "case plan changed")
    require(conditions["chunk_bytes"] == 3200 and conditions["max_audio_write_lag_ns"] == 50000000 and conditions["max_audio_write_gap_ns"] == 250000000, "measurement conditions changed")
    rows, case_reports = [], []
    for case in cases:
        summary = load(root / f"data/{case['name']}-summary.json")
        events = load(root / f"data/{case['name']}-events.json")
        observed, gap = reconcile(summary, events, case)
        pacing = summary["max_audio_write_lag_ns"] <= conditions["max_audio_write_lag_ns"] and (gap is None or gap <= conditions["max_audio_write_gap_ns"])
        case_reports.append({"name": case["name"], "results": len(observed), "first_text_ms": summary["first_text_ns"] / 1e6,
                             "max_audio_write_lag_ms": summary["max_audio_write_lag_ns"] / 1e6,
                             "max_audio_write_gap_ms": gap / 1e6 if gap is not None else None, "pacing_valid": pacing})
        population = "segmented_traced" if case["segment_bytes"] else "regular_traced" if case["traced"] else "regular_control"
        rows.extend(dict(row, population=population) for row in observed)
    grouped = defaultdict(list)
    for row in rows:
        grouped[(row["population"], row["kind"])].append(row)
    aggregates = {}
    for (population, kind), group in sorted(grouped.items()):
        aggregates.setdefault(population, {})[kind] = {
            metric: distribution([row[metric] for row in group if metric in row])
            for metric in ("response_ms", "gateway_internal_ms", "gateway_input_ms", "gateway_output_ms")
        }
    files = sorted([root / "identity.json", root / "exit.json", root / "test.log", *root.glob("data/*.json")])
    return {"identity": identity, "conditions": conditions, "cases": case_reports, "valid_realtime_run": all(c["pacing_valid"] for c in case_reports),
            "result_samples": len(rows), "groups": aggregates, "results": rows,
            "evidence_sha256": {str(path.relative_to(root)): hashlib.sha256(path.read_bytes()).hexdigest() for path in files}}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("collection", type=Path)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    result = analyze(args.collection)
    args.output.write_text(json.dumps(result, indent=2, ensure_ascii=False) + "\n")
    print(json.dumps({"valid_realtime_run": result["valid_realtime_run"], "result_samples": result["result_samples"], "groups": result["groups"]}, indent=2))
    if not result["valid_realtime_run"]:
        raise SystemExit("pacing failed; retain data, do not report as a valid real-time run")


if __name__ == "__main__":
    main()
