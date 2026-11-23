"""Reconcile and pair native Decode calls by round, thread count and prefix."""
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
    if not values:
        return {"n": 0}
    values = sorted(values)
    require(all(math.isfinite(x) for x in values), "nonfinite measurement")
    return {"n": len(values), "p50": values[math.ceil(.5*len(values))-1], "p95": values[math.ceil(.95*len(values))-1],
            "p99": values[math.ceil(.99*len(values))-1], "min": values[0], "max": values[-1], "mean": sum(values)/len(values)}


def expected_slots():
    return [{"name": f"r{r}-t{t}", "round": r, "threads": t, "order": ["fast", "realtime"] if r in (1, 4) else ["realtime", "fast"]}
            for r, threads in enumerate(([1, 2], [2, 1], [2, 1], [1, 2]), 1) for t in threads]


def validate_case(case):
    require(case["mode"] in {"warmup", "fast", "realtime"}, "bad mode")
    require(case["closed"] and not case.get("failure") and not case["overflow"], "unclean native case")
    require(0 < case["duration_ns"] < 70000000000 and case["cpu_user_us"] >= 0 and case["cpu_system_us"] >= 0, "invalid case timings")
    inputs, calls = case["inputs"], case["calls"]
    require(len(inputs) == 200 and [i["offset"] for i in inputs] == list(range(0, 640000, 3200)), "input gap/duplicate")
    require([i["planned_ns"] for i in inputs] == list(range(0, 20000000000, 100000000)), "input plan changed")
    require(all(0 <= a["start_ns"] <= b["start_ns"] for a, b in zip(inputs, inputs[1:])), "input time reversed")
    require(0 < len(calls) <= 8192 and all(c["phase"] in {"audio", "tail"} and 0 <= c["start_ns"] <= c["end_ns"] <= case["duration_ns"] for c in calls), "bad call timing/phase")
    require(all(a["end_ns"] <= b["start_ns"] for a, b in zip(calls, calls[1:])), "native calls overlap")
    kinds = {c["kind"] for c in calls}
    require(kinds == {"native.accept", "native.ready", "native.decode", "native.result"}, "unknown/missing native calls")
    accepts = [c for c in calls if c["kind"] == "native.accept"]
    require([c["prefix"] for c in accepts] == list(range(3200, 640001, 3200)) and all(c["phase"] == "audio" for c in accepts), "accept prefix mismatch")
    require(all(i["start_ns"] <= c["start_ns"] for i,c in zip(inputs,accepts)), "accept precedes input submission")
    decodes = [c for c in calls if c["kind"] == "native.decode"]
    snapshots = [(c["phase"], c["prefix"], c.get("text", "")) for c in calls if c["kind"] == "native.result"]
    require(len(decodes) == 65 and len(snapshots) == 66, "decode/snapshot count changed")
    require([(c["phase"], c["prefix"]) for c in decodes] == [s[:2] for s in snapshots[:-1]], "decode/result mapping changed")
    require([c["phase"] for c in decodes] == ["audio"]*63 + ["tail"]*2 and snapshots[-1][:2] == ("tail", 640000), "tail classification mismatch")
    require(sum(c["ready"] for c in calls if c["kind"] == "native.ready") == 65, "ready/decode mismatch")
    audio = [c for c in decodes if c["phase"] == "audio"]
    last_accepts = {c["prefix"]: c for c in accepts}
    waits = [(c["start_ns"] - last_accepts[c["prefix"]]["end_ns"])/1e6 for c in audio]
    require(all(x >= 0 for x in waits), "decode precedes submitted input")
    max_gap = max(b["start_ns"]-a["start_ns"] for a, b in zip(inputs, inputs[1:]))
    lag = max(0, max(i["start_ns"]-i["planned_ns"] for i in inputs))
    realtime = case["mode"] == "realtime"
    require(not realtime or lag == case["max_lag_ns"] and case["duration_ns"] >= 20000000000, "pacing metadata mismatch")
    report = {"mode": case["mode"], "duration_ms": case["duration_ns"]/1e6,
              "cpu_ms": (case["cpu_user_us"]+case["cpu_system_us"])/1000,
              "max_lag_ms": lag/1e6 if realtime else None, "max_gap_ms": max_gap/1e6,
              "pacing_valid": not realtime or lag <= 50000000 and max_gap <= 250000000,
              "audio_decode_ms": distribution([(c["end_ns"]-c["start_ns"])/1e6 for c in audio]),
              "tail_decode_ms": distribution([(c["end_ns"]-c["start_ns"])/1e6 for c in decodes if c["phase"] == "tail"]),
              "accept_to_decode_ms": distribution(waits),
              "decode_idle_gap_ms": distribution([(b["start_ns"]-a["end_ns"])/1e6 for a, b in zip(audio, audio[1:])])}
    return report, decodes, snapshots


def pair_cases(fast, realtime):
    f_report, f_decodes, f_snapshots = validate_case(fast)
    r_report, r_decodes, r_snapshots = validate_case(realtime)
    keys = lambda ds: [(i, d["phase"], d["prefix"]) for i, d in enumerate(ds)]
    require(keys(f_decodes) == keys(r_decodes), "paired Decode steps/prefixes differ")
    require(f_snapshots == r_snapshots, "paired snapshot sequence differs")
    pairs = []
    for step, (f, r) in enumerate(zip(f_decodes, r_decodes), 1):
        f_ns, r_ns = f["end_ns"]-f["start_ns"], r["end_ns"]-r["start_ns"]
        require(f_ns > 0 and r_ns > 0, "zero decode interval")
        pairs.append({"step": step, "phase": f["phase"], "prefix": f["prefix"],
                      "fast_ms": f_ns/1e6, "realtime_ms": r_ns/1e6, "difference_ms": (r_ns-f_ns)/1e6, "ratio": r_ns/f_ns})
    audio = [p for p in pairs if p["phase"] == "audio"]
    return {"fast": f_report, "realtime": r_report,
            "paired_audio_difference_ms": distribution([p["difference_ms"] for p in audio]),
            "paired_audio_ratio": distribution([p["ratio"] for p in audio]), "pairs": pairs}


def analyze(root):
    identity, exit_, runs = load(root/"identity.json"), load(root/"exit.json"), load(root/"runs.json")
    require(exit_["returncode"] == 0 and len(runs) == 8 and all(r["returncode"] == 0 for r in runs), "incomplete experiment slots")
    require(identity["slots"] == expected_slots() and [{k: r[k] for k in ("name", "round", "threads", "order")} for r in runs] == expected_slots(), "slot plan changed")
    require(identity["pcm_sha256"] == PCM_SHA and exit_["post_model_sha256"] == identity["model_sha256"], "input/model identity changed")
    require(hashlib.sha256((root/"input.pcm").read_bytes()).hexdigest() == PCM_SHA, "archived PCM changed")
    conditions = identity["conditions"]
    require(conditions == {"chunk_bytes":3200,"input_bytes":640000,"pre_case_idle_ms":500,"warmups_per_process":1,"max_lag_ns":50000000,"max_gap_ns":250000000,"call_limit":8192,"native_threads":[1,2]}, "conditions changed")
    pairs, reports, snapshots = [], [], {}
    grouped = defaultdict(list)
    for slot in expected_slots():
        raw = load(root/"data"/(slot["name"]+".json"))
        require(raw["schema"] == "tide.decode-cadence.v1" and raw["threads"] == slot["threads"] and raw["order"] == slot["order"] and raw["model_closed"] and not raw.get("failure"), "bad process output")
        require([c["mode"] for c in raw["cases"]] == ["warmup", *slot["order"]], "missing/reordered cases")
        warmup, _, _ = validate_case(raw["cases"][0])
        by_mode = {c["mode"]: c for c in raw["cases"][1:]}
        pair = dict(slot, **pair_cases(by_mode["fast"], by_mode["realtime"]))
        pair["warmup"] = warmup
        pairs.append(pair)
        for mode in ("fast", "realtime"):
            report, decodes, text = validate_case(by_mode[mode])
            reports.append(dict(slot, **report))
            snapshots[(slot["round"], slot["threads"], mode)] = text
            grouped[(slot["threads"], mode)].extend((d["end_ns"]-d["start_ns"])/1e6 for d in decodes if d["phase"] == "audio")
    cross = [{"round": r, "mode": m, "same_snapshots": snapshots[(r,1,m)] == snapshots[(r,2,m)]} for r in range(1,5) for m in ("fast","realtime")]
    groups = {}
    for (threads, mode), values in sorted(grouped.items()):
        cases = [r for r in reports if r["threads"] == threads and r["mode"] == mode]
        groups[f"threads_{threads}_{mode}"] = {"cases":len(cases), "audio_decode_ms":distribution(values),
            "case_audio_p50_ms":[c["audio_decode_ms"]["p50"] for c in cases], "case_cpu_ms":[c["cpu_ms"] for c in cases],
            "case_cpu_distribution_ms":distribution([c["cpu_ms"] for c in cases])}
    files = [root/"identity.json",root/"exit.json",root/"runs.json",root/"input.pcm",*sorted((root/"data").glob("*"))]
    return {"identity":identity,"exit":exit_,"valid_realtime_run":all(r["pacing_valid"] for r in reports),
            "groups":groups,"cases":reports,"paired_cases":pairs,"cross_thread_snapshots":cross,
            "evidence_sha256":{str(p.relative_to(root)):hashlib.sha256(p.read_bytes()).hexdigest() for p in files}}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("collection",type=Path)
    parser.add_argument("--output",type=Path,required=True)
    args = parser.parse_args()
    result = analyze(args.collection)
    args.output.write_text(json.dumps(result,ensure_ascii=False,indent=2)+"\n")
    print(json.dumps({"valid_realtime_run":result["valid_realtime_run"],"groups":result["groups"],"cross_thread_snapshots":result["cross_thread_snapshots"]},indent=2))
    if not result["valid_realtime_run"]:
        raise SystemExit("pacing failed; retain the complete experiment")


if __name__ == "__main__":
    main()
