#!/usr/bin/env python3
"""Independently reconcile native-only probe traces; no native dependency."""
import argparse
from collections import Counter
import hashlib
import json
from pathlib import Path
import statistics

MODES = ["solo", "reuse", "independent", "shared_serial", "shared_batch", "cancel_serial", "cancel_batch"]
INPUTS = {
    "0": (160850, "237ee4752b8a1fb41c6284ae94f2d7baf9a1fc8f28c26d3409c69e86cecbade1"),
    "1": (81600, "35d512d4a5d5a3a705f53361d4edffc0e0f49edb54a42a5ba6fe591e42019e2a"),
    "silence": (32560, "ebc2237e042e7ceaa86cd1ec3839fdcf2d5e3058cfe8458b5206e9336a55be30"),
}


def require(condition, message):
    if not condition:
        raise ValueError(message)


def digest(path):
    result = hashlib.sha256()
    with path.open("rb") as source:
        for block in iter(lambda: source.read(1024 * 1024), b""):
            result.update(block)
    return result.hexdigest()


def read(path):
    return json.loads(path.read_text())


def verify_report(report, mode):
    require(report["schema"] == "tide.multistream-probe.v1" and report["mode"] == mode, "wrong schema/mode")
    require(not report.get("failure") and report["threads_per_recognizer"] == 2, "probe failed/config changed")
    lifecycle = mode.startswith("cancel_")
    streams, calls, stages = report["streams"], report["calls"], report["stages"]
    expected_ids = {"0", "1", "2", "replacement"} if lifecycle else {"0", "1", "2"}
    require(len(streams) == len(expected_ids) and {s["id"] for s in streams} == expected_ids, "wrong/duplicate streams")
    by_id = {s["id"]: s for s in streams}
    require([s["input"] for s in streams] == ["0", "1", "silence"] + (["0"] if lifecycle else []), "wrong input order")
    for s in streams:
        total, expected_sha = INPUTS[s["input"]]
        require(s["total_samples"] == total and s["pcm_sha256"] == expected_sha, "input identity mismatch")
        canceled = lifecycle and s["id"] == "0"
        require(s["state"] == ("canceled" if canceled else "completed"), "wrong stream terminal state")
        require(s["decode_steps"] > 0 and bool(s["snapshots"]), "stream never decoded/observed")
        if canceled:
            require(16000 <= s["submitted_samples"] < total, "cancellation boundary missing")
        else:
            require(s["submitted_samples"] == total, "incomplete submitted input")
        snapshots = s["snapshots"]
        require(all(isinstance(x["text"], str) for x in snapshots), "invalid snapshot text")
        positions = [x["samples"] for x in snapshots]
        require(positions == sorted(positions) and positions[-1] == s["submitted_samples"], "snapshot position mismatch")
        require(s["text"] == snapshots[-1]["text"], "terminal text not last snapshot")
        if s["input"] == "silence":
            require(all(x["text"] == "" for x in snapshots), "speech leaked into silence")
        elif not canceled:
            require(bool(s["text"].strip()), "speech produced no text")
    kinds = Counter(c["kind"] for c in calls)
    expected_models = 3 if mode in ("solo", "independent") else 1
    require(kinds["create_model_and_stream"] == kinds["close_model"] == expected_models, "model ownership mismatch")
    require(kinds["create_model_and_stream"] + kinds["create_stream"] == len(streams), "stream creation mismatch")
    require(Counter(c["ids"][0] for c in calls if c["kind"] in ("create_stream", "create_model_and_stream")) == Counter(expected_ids), "creation identities mismatch")
    require(Counter(c["ids"][0] for c in calls if c["kind"] == "release_stream") == Counter(expected_ids), "missing/duplicate stream release")
    completed_ids = expected_ids - ({"0"} if lifecycle else set())
    require(Counter(c["ids"][0] for c in calls if c["kind"] == "finish") == Counter(completed_ids), "missing/extra finish")
    previous_end = 0
    decoded = Counter()
    submitted = Counter()
    released = set()
    ready = {}
    allowed = {"create_model_and_stream", "create_stream", "accept", "ready", "decode", "decode_batch", "result", "finish", "release_stream", "close_model"}
    for c in calls:
        require(c["kind"] in allowed, "unknown operation")
        require(type(c["start_ns"]) is int and type(c["duration_ns"]) is int and c["start_ns"] >= previous_end and c["duration_ns"] >= 0, "overlapping/invalid native timings")
        previous_end = c["start_ns"] + c["duration_ns"]
        require(c["ids"] and len(c["ids"]) == len(set(c["ids"])), "empty/duplicate call members")
        if c["kind"] == "close_model":
            continue
        require(set(c["ids"]) <= expected_ids and not (set(c["ids"]) & released), "native call after stream release/unknown id")
        if c["kind"] == "release_stream":
            released.update(c["ids"])
        if c["kind"] == "accept":
            require(len(c["ids"]) == 1 and type(c.get("samples")) is int and 0 < c["samples"] <= 1600, "invalid input chunk")
            submitted[c["ids"][0]] += c["samples"]
        if c["kind"] == "ready":
            require(type(c.get("ready")) is bool and len(c["ids"]) == 1, "missing readiness observation")
            ready[c["ids"][0]] = c["ready"]
        if c["kind"] in ("decode", "decode_batch"):
            require(all(ready.get(i) is True for i in c["ids"]), "decode without readiness")
            for i in c["ids"]:
                ready[i] = False
            decoded.update(c["ids"])
    require(decoded == Counter({s["id"]: s["decode_steps"] for s in streams}), "decode accounting mismatch")
    require(submitted == Counter({s["id"]: s["submitted_samples"] for s in streams}), "submitted chunk accounting mismatch")
    batch = mode.endswith("batch")
    require(kinds["decode"] == 0 if batch else kinds["decode_batch"] == 0, "wrong decoding policy")
    if batch:
        require(any(c["kind"] == "decode_batch" and len(c["ids"]) >= 2 for c in calls), "no actual multi-stream batch")
    if lifecycle:
        release_index = next(i for i, c in enumerate(calls) if c["kind"] == "release_stream" and c["ids"] == ["0"])
        replace_index = next(i for i, c in enumerate(calls) if c["kind"] == "create_stream" and c["ids"] == ["replacement"])
        require(release_index < replace_index, "replacement before canceled stream release")
        for survivor in ("1", "2"):
            require(any(c["kind"] in ("decode", "decode_batch") and survivor in c["ids"] for c in calls[replace_index:]), "survivor did not continue")
    require(stages[0]["name"] == "before_models" and stages[-1]["name"] == "after_cleanup", "missing lifecycle checkpoints")
    require(all(s["rss_kib"] > 0 for s in stages), "RSS missing/zero")
    for a, b in zip(stages, stages[1:]):
        require(a["at_ns"] <= b["at_ns"] and a["user_us"] <= b["user_us"] and a["system_us"] <= b["system_us"], "checkpoint clock/cpu regressed")
    timings = {}
    for kind in ("create_model_and_stream", "create_stream", "decode", "decode_batch", "release_stream", "close_model"):
        ns = [c["duration_ns"] for c in calls if c["kind"] == kind]
        timings[kind] = {"count": len(ns), "total_ns": sum(ns), "median_ns": statistics.median(ns) if ns else None, "max_ns": max(ns) if ns else None}
    return {"models": expected_models, "completed": len(completed_ids), "canceled": int(lifecycle),
            "timings": timings, "batch_sizes": dict(sorted(Counter(len(c["ids"]) for c in calls if c["kind"] == "decode_batch").items())),
            "stages": stages, "completed_text": {s["id"]:s["text"] for s in streams if s["state"] == "completed"}}


def verify(folder):
    folder = Path(folder)
    manifest = read(folder / "manifest.json")
    for name, expected in manifest.items():
        path = folder / name
        require(path.resolve().is_relative_to(folder.resolve()) and digest(path) == expected, f"artifact hash mismatch: {name}")
    frozen = read(folder / "frozen.json")
    require("conditions.json" in frozen and any(n.endswith("multistream_probe_test.go") for n in frozen), "missing frozen conditions/source")
    for name, expected in frozen.items():
        require(manifest.get(name) == expected, f"frozen input changed: {name}")
    conditions, cases = read(folder / "conditions.json"), read(folder / "slots.json")
    require(conditions["schema"] == "tide.multistream-conditions.v1" and conditions["sdk"] == "sherpa-onnx-go-macos@v1.13.8", "condition identity mismatch")
    for key, value in {"threads_per_recognizer":2, "realtime":False, "chunk_samples":1600, "leading_padding_samples":4800, "tail_padding_samples":9600, "single_native_caller":True, "case_timeout_s":90}.items():
        require(conditions.get(key) == value, f"condition changed: {key}")
    require(conditions["external_before"] == read(folder / "external-after.json"), "external identities changed")
    plan = [{"name":f"r{r}-{m}", "round":r, "mode":m, "state":"not_run"} for r in range(1,4) for m in (MODES[::-1] if r == 2 else MODES)]
    require(conditions["plan"] == plan and len(cases) == 21, "preregistered plan changed")
    reports, results = {}, {}
    for planned, case in zip(plan, cases):
        require(all(case[k] == planned[k] for k in ("name", "round", "mode")), "case order/identity changed")
        require(case["state"] == "returned" and case["exit_code"] == 0, f'case failed: {case["name"]}')
        require(0 < case["elapsed_ns"] < 90_000_000_000, "case time budget exceeded")
        for filename in ("summary.json", "process.log"):
            require(f'{case["name"]}/{filename}' in manifest, "unmanifested case artifact")
        report = read(folder / case["name"] / "summary.json")
        reports[case["name"]] = report
        results[case["name"]] = verify_report(report, case["mode"])
    comparisons = []
    for case in cases:
        baseline = {s["input"]:s for s in reports[f'r{case["round"]}-solo']["streams"]}
        for s in reports[case["name"]]["streams"]:
            if s["state"] != "completed":
                continue
            ref = baseline[s["input"]]
            comparisons.append({"case":case["name"], "stream":s["id"], "final_equal":s["text"] == ref["text"], "snapshots_equal":s["snapshots"] == ref["snapshots"]})
    return {"schema":"tide.multistream-verification.v1", "checks":{
        "processes":len(cases), "completed_streams":sum(r["completed"] for r in results.values()),
        "canceled_streams":sum(r["canceled"] for r in results.values()),
        "all_final_equal":all(c["final_equal"] for c in comparisons),
        "all_snapshots_equal":all(c["snapshots_equal"] for c in comparisons)},
        "cases":results, "comparisons":comparisons}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("folder", type=Path)
    args = parser.parse_args()
    print(json.dumps(verify(args.folder), ensure_ascii=False, indent=2))
