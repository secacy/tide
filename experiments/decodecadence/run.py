"""Collect the fixed 2x2 native Decode cadence/thread experiment."""
from datetime import datetime, timezone
import argparse
import hashlib
import json
import os
from pathlib import Path
import subprocess
import tarfile
import tempfile

ROOT = Path(__file__).resolve().parents[2]
PCM_SHA = "f51ebd66caf66c5b51d58386ab9611e9653d6b9f34b0c41c810265a150e045d9"


def digest(path):
    with path.open("rb") as file:
        return hashlib.file_digest(file, "sha256").hexdigest()


def write(path, value):
    path.write_text(json.dumps(value, ensure_ascii=False, indent=2) + "\n")


def plan():
    slots = []
    for round_, threads in enumerate(([1, 2], [2, 1], [2, 1], [1, 2]), 1):
        order = ["fast", "realtime"] if round_ in (1, 4) else ["realtime", "fast"]
        slots.extend({"name": f"r{round_}-t{thread}", "round": round_, "threads": thread, "order": order} for thread in threads)
    return slots


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--model-dir", type=Path, required=True)
    args = parser.parse_args()
    model = args.model_dir.resolve()
    expected = json.loads((ROOT / "docs/experiments/results/asr-capacity-calibration-2026-11-22/summary.json").read_text())["identity"]["model_sha256"]
    assets = {name: digest(model / name) for name in expected}
    if assets != expected:
        raise ValueError("model assets differ from the pinned baseline")
    out = Path(tempfile.mkdtemp(prefix="tide-decode-cadence-"))
    print(out, flush=True)
    with tarfile.open(ROOT / "docs/experiments/results/segmented-asr-600s-2026-10-27/collection.tar.xz") as archive:
        base = archive.extractfile("collection/base.pcm").read()
    if hashlib.sha256(base).hexdigest() != "237ee4752b8a1fb41c6284ae94f2d7baf9a1fc8f28c26d3409c69e86cecbade1":
        raise ValueError("source audio changed")
    pcm = out / "input.pcm"
    pcm.write_bytes((base * 2)[:640000])
    if digest(pcm) != PCM_SHA:
        raise ValueError("PCM changed")
    revision = subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=ROOT, text=True).strip()
    source = out / "source"
    source.mkdir()
    with (out / "source.tar").open("wb") as stream:
        subprocess.run(["git", "archive", revision, "go.mod", "go.sum", "internal", "proto", "workers/sherpa", "experiments/decodecadence", "docs/worklog/2026-11-23-decode-cadence-design.md"], cwd=ROOT, stdout=stream, check=True)
    subprocess.run(["tar", "-xf", out / "source.tar", "-C", source], check=True)
    binary = out / "decode-cadence.test"
    subprocess.run(["go", "test", "-c", "-buildvcs=false", "-o", binary, "./internal/native"], cwd=source / "workers/sherpa", check=True)
    command = [str(binary), "-test.v", "-test.run=^TestRealDecodeCadence$", "-test.timeout=75s"]
    write(out / "identity.json", {
        "git_commit": revision, "tracked_snapshot_only": True, "slots": plan(),
        "go": subprocess.check_output(["go", "version"], text=True).strip(),
        "os": subprocess.check_output(["sw_vers", "-productVersion"], text=True).strip(),
        "host": {key: subprocess.check_output(["sysctl", "-n", key], text=True).strip() for key in ("machdep.cpu.brand_string", "hw.memsize", "hw.logicalcpu")},
        "model_sha256": assets, "pcm_sha256": digest(pcm), "binary_sha256": digest(binary),
        "source_sha256": digest(out / "source.tar"), "driver_sha256": digest(Path(__file__)), "command": command,
        "conditions": {"chunk_bytes": 3200, "input_bytes": 640000, "pre_case_idle_ms": 500, "warmups_per_process": 1,
                       "max_lag_ns": 50000000, "max_gap_ns": 250000000, "call_limit": 8192, "native_threads": [1, 2]},
    })
    data = out / "data"
    data.mkdir()
    started = datetime.now(timezone.utc).isoformat()
    runs = []
    try:
        for slot in plan():
            print("starting " + slot["name"], flush=True)
            env = dict(os.environ, TIDE_SHERPA_MODEL_DIR=str(model), TIDE_DECODE_CADENCE_PCM=str(pcm),
                       TIDE_DECODE_CADENCE_THREADS=str(slot["threads"]), TIDE_DECODE_CADENCE_ORDER=",".join(slot["order"]),
                       TIDE_DECODE_CADENCE_OUTPUT=str(data / (slot["name"] + ".json")))
            with (data / (slot["name"] + ".log")).open("w") as log:
                try:
                    code = subprocess.run(command, env=env, stdout=log, stderr=subprocess.STDOUT, timeout=85).returncode
                except subprocess.TimeoutExpired:
                    code = -1
            runs.append(dict(slot, returncode=code))
            write(out / "runs.json", runs)
            print("finished " + slot["name"] + " returncode=" + str(code), flush=True)
    finally:
        write(out / "exit.json", {"returncode": 0 if len(runs) == 8 and all(r["returncode"] == 0 for r in runs) else 1,
                                 "started_at_utc": started, "finished_at_utc": datetime.now(timezone.utc).isoformat(),
                                 "post_model_sha256": {name: digest(model / name) for name in expected}})
    raise SystemExit(load_exit(out))


def load_exit(out):
    return json.loads((out / "exit.json").read_text())["returncode"]


if __name__ == "__main__":
    main()
