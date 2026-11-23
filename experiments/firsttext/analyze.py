"""Reconstruct first-text timelines from bounded, single-clock raw events."""
import argparse
from collections import defaultdict
import hashlib
import json
from pathlib import Path


def require(condition, message):
    if not condition:
        raise ValueError(message)


def load(path):
    return json.loads(path.read_text())


def one(events, kind, **fields):
    matches = [event for event in events if event["kind"] == kind and
               all(event.get(key) == value for key,value in fields.items())]
    require(len(matches) == 1, f"expected one {kind} for {fields}, observed {len(matches)}")
    return matches[0]


def span(event):
    require("start_ns" in event, f"missing operation start: {event['kind']}")
    require(event["start_ns"] <= event["at_ns"], f"negative operation duration: {event['kind']}")
    return event["at_ns"] - event["start_ns"]


def analyze_case(folder, name, speech_start, chunk_bytes):
    summary = load(folder/f"{name}-summary.json")
    events = load(folder/f"{name}-events.json")
    require(summary["completed"] and summary["final_offset"] == summary["input_bytes"],
            f"incomplete {name}")
    require(not summary.get("error") and not summary.get("cleanup_error") and
            not summary["overflow"] and summary["gateway_active"] == 0, f"unclean {name}")
    if not summary["traced"]:
        require(not events, "untraced control contains trace data")
        return {"summary":summary}
    require(events and len(events) <= 50000, "missing or unbounded events")
    grouped = defaultdict(list)
    for event in sorted(events, key=lambda event:event["at_ns"]):
        require(event["at_ns"] >= 0 and not event["failed"], "failed/reversed event")
        if "start_ns" in event:
            span(event)
        grouped[event["kind"]].append(event)
    ranges = []
    offset = 0
    for event in sorted(grouped["client.audio_write"], key=lambda e:e["offset"]):
        require(event["offset"] == offset and 0 < event["bytes"] <= chunk_bytes, "client input gap")
        ranges.append((offset, event["bytes"]))
        offset += event["bytes"]
    require(offset == summary["input_bytes"], "wrong total input")
    for kind in ("client.source_chunk", "gateway.audio_receive", "gateway.grpc_send",
                 "worker.audio_receive", "native.accept"):
        actual = sorted((event["offset"], event["bytes"]) for event in grouped[kind])
        require(actual == ranges, f"missing or duplicated audio at {kind}")
    for kind in ("worker.result_send", "gateway.result_receive", "gateway.result_write", "client.result_receive"):
        seqs = [event["seq"] for event in grouped[kind]]
        require(seqs == list(range(1,len(seqs)+1)), f"result gap at {kind}")
    seq_sets = [{event["seq"] for event in grouped[kind]} for kind in
                ("worker.result_send", "gateway.result_receive", "gateway.result_write", "client.result_receive")]
    require(all(seqs == seq_sets[0] for seqs in seq_sets), "result delivery counts differ")
    first_native = next((event for event in grouped["native.result"] if event["nonempty"]), None)
    first_client = next((event for event in grouped["client.result_receive"] if event["nonempty"]), None)
    require(first_native is not None and first_client is not None, "missing first text")
    q = first_native["offset"]
    writes = {event["offset"]:event for event in grouped["client.audio_write"]}
    trigger = next((event for event in grouped["native.accept"] if event["offset"]+event["bytes"] == q), None)
    require(trigger is not None, "first text has no submitted input prefix")
    q_start = trigger["offset"]
    client_write = writes[q_start]
    gateway_read = one(events,"gateway.audio_receive",offset=q_start)
    grpc_send = one(events,"gateway.grpc_send",offset=q_start)
    worker_read = one(events,"worker.audio_receive",offset=q_start)
    seq = first_client["seq"]
    worker_send = one(events,"worker.result_send",seq=seq)
    gateway_result = one(events,"gateway.result_receive",seq=seq)
    gateway_write = one(events,"gateway.result_write",seq=seq)
    require(worker_send["nonempty"] and gateway_result["nonempty"], "first result changed")
    # These are successive observed boundaries, not a sum of overlapping Send durations.
    boundaries = [
        ("client_write",client_write["start_ns"]),
        ("gateway_receive",gateway_read["at_ns"]),
        ("gateway_grpc_send",grpc_send["start_ns"]),
        ("worker_receive",worker_read["at_ns"]),
        ("native_accept_start",trigger["start_ns"]),
        ("native_accept_end",trigger["at_ns"]),
        ("first_nonempty_snapshot",first_native["at_ns"]),
        ("worker_result_send",worker_send["start_ns"]),
        ("gateway_result_receive",gateway_result["at_ns"]),
        ("gateway_ws_write",gateway_write["start_ns"]),
        ("client_result_receive",first_client["at_ns"]),
    ]
    phases = []
    for (left,t0),(right,t1) in zip(boundaries,boundaries[1:]):
        require(t0 <= t1, f"reversed causal boundary: {left} -> {right}")
        phases.append({"from":left,"to":right,"ns":t1-t0})
    speech_offset = int(speech_start*2)//chunk_bytes*chunk_bytes
    speech_write = writes[speech_offset]
    ready = next((event for event in grouped["native.ready"] if event["ready"]), None)
    require(ready is not None and ready["at_ns"] <= first_native["at_ns"], "first text without Ready")
    decode = [event for event in grouped["native.decode"] if event["at_ns"] <= first_native["at_ns"]]
    tokens, token_times = first_native.get("tokens"), first_native.get("token_times")
    require(tokens and token_times and len(tokens) == len(token_times), "missing token timestamps")
    return {
        "summary":summary,"event_count":len(events),"speech_start_estimated_samples":speech_start,
        "first_ready_prefix_bytes":ready["offset"],"first_text_prefix_bytes":q,
        "first_text_prefix_audio_seconds":q/32000,
        "first_token_raw_seconds":token_times[0],
        "first_token_subtract_leading_padding_seconds":token_times[0]-.3,
        "first_snapshot":first_native["text"],"first_tokens":tokens,"first_token_times_raw":token_times,
        "speech_block_offset":speech_offset,"trigger_block_offset":q_start,
        "speech_block_send_to_text_ns":first_client["at_ns"]-speech_write["start_ns"],
        "trigger_block_send_to_text_ns":first_client["at_ns"]-client_write["start_ns"],
        "speech_block_to_trigger_block_send_ns":client_write["start_ns"]-speech_write["start_ns"],
        "initial_write_to_trigger_block_send_ns":client_write["start_ns"]-writes[0]["start_ns"],
        "run_call_to_initial_write_ns":writes[0]["start_ns"],
        "run_call_to_first_receive_ns":first_client["at_ns"],
        "pre_first_decode_calls":len(decode),
        "pre_first_decode_total_ns":sum(span(event) for event in decode),
        "critical_boundaries":dict(boundaries),"critical_phases":phases,
    }


def analyze(root):
    identity = load(root/"identity.json")
    require(load(root/"exit.json")["returncode"] == 0, "diagnostic test failed")
    conditions = load(root/"data/conditions.json")
    require(identity["pcm_sha256"] == conditions["pcm_sha256"] ==
            "f51ebd66caf66c5b51d58386ab9611e9653d6b9f34b0c41c810265a150e045d9", "wrong fixed input")
    intervals = conditions["vad_intervals_samples"]
    shifted = conditions["prefixed_vad_intervals_samples"]
    require(intervals and shifted and conditions["sample_rate"] == 16000, "missing VAD")
    speech_start = intervals[0][0]
    prefix_start = shifted[0][0]
    names = ("realtime-control","realtime-1","realtime-2","realtime-3","offline","offline-prefix-500ms")
    cases = {name:analyze_case(root/"data",name,prefix_start if "prefix" in name else speech_start,
                              conditions["chunk_bytes"]) for name in names}
    base, prefix = cases["offline"],cases["offline-prefix-500ms"]
    vad_shift = (prefix_start-speech_start)/16000
    token_shift = prefix["first_token_raw_seconds"] - base["first_token_raw_seconds"]
    return {
        "identity":identity,"conditions":conditions,"cases":cases,
        "vad_speech_start_seconds":speech_start/16000,
        "prefix_vad_shift_seconds":vad_shift,
        "prefix_token_shift_seconds":token_shift,
        "prefix_checks":{
            "vad_shift_within_64ms":abs(vad_shift-.5)<=.064,
            "token_shift_within_80ms":abs(token_shift-.5)<=.08,
        },
        "limitations":[
            "VAD onset is an estimate and has not been manually annotated",
            "token timestamps are model estimates; subtracting padding alone does not prove word alignment",
            "submitted audio prefix is not processed progress or an exact text end offset",
            "one process, one native model, real network transports; diagnostic rather than capacity evidence",
            "100ms file chunks are scheduled at their start; first chunk is immediately available",
        ],
    }


if __name__=="__main__":
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("collection",type=Path)
    parser.add_argument("--output",type=Path,required=True)
    args=parser.parse_args()
    result=analyze(args.collection)
    args.output.write_text(json.dumps(result,indent=2,ensure_ascii=False)+"\n")
    print("speech onset estimate seconds",result["vad_speech_start_seconds"])
    for name,case in result["cases"].items():
        if "trigger_block_send_to_text_ns" in case:
            print(name,"first ms",round(case["summary"]["first_text_ns"]/1e6,3),
                  "input prefix s",case["first_text_prefix_audio_seconds"],
                  "trigger write->text ms",round(case["trigger_block_send_to_text_ns"]/1e6,3))
    print("prefix checks",result["prefix_checks"])
