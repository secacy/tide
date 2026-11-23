"""Freeze and collect the preregistered real-model per-result latency diagnostic."""
import argparse
from datetime import datetime, timezone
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
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def write(path, value):
    path.write_text(json.dumps(value, indent=2, ensure_ascii=False) + "\n")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--model-dir", type=Path, required=True)
    args = parser.parse_args()
    model = args.model_dir.resolve()
    baseline = json.loads((ROOT / "docs/experiments/results/asr-capacity-calibration-2026-11-22/summary.json").read_text())["identity"]
    assets = {name: digest(model / name) for name in baseline["model_sha256"]}
    if assets != baseline["model_sha256"]:
        raise ValueError("ASR assets differ from existing baseline")
    out = Path(tempfile.mkdtemp(prefix="tide-result-latency-"))
    print(out, flush=True)
    with tarfile.open(ROOT / "docs/experiments/results/segmented-asr-600s-2026-10-27/collection.tar.xz") as archive:
        base = archive.extractfile("collection/base.pcm").read()
    if hashlib.sha256(base).hexdigest() != "237ee4752b8a1fb41c6284ae94f2d7baf9a1fc8f28c26d3409c69e86cecbade1":
        raise ValueError("source audio changed")
    pcm = out / "input.pcm"
    pcm.write_bytes((base * 2)[:640000])
    if digest(pcm) != PCM_SHA:
        raise ValueError("fixed PCM changed")
    revision = subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=ROOT, text=True).strip()
    source = out / "source"
    source.mkdir()
    with (out / "source.tar").open("wb") as stream:
        subprocess.run(["git", "archive", revision, "go.mod", "go.sum", "cmd", "internal", "proto", "workers/sherpa", "experiments/resultlatency"], cwd=ROOT, stdout=stream, check=True)
    subprocess.run(["tar", "-xf", out / "source.tar", "-C", source], check=True)
    binary = out / "result-latency.test"
    subprocess.run(["go", "test", "-c", "-buildvcs=false", "-o", binary, "./cmd/asr-worker"], cwd=source / "workers/sherpa", check=True)
    command = [str(binary), "-test.v", "-test.run=^TestRealResultLatencyDiagnostic$", "-test.timeout=540s"]
    write(out / "identity.json", {
        "git_commit": revision, "tracked_snapshot_only": True,
        "go": subprocess.check_output(["go", "version"], text=True).strip(),
        "os": subprocess.check_output(["sw_vers", "-productVersion"], text=True).strip(),
        "host": {key: subprocess.check_output(["sysctl", "-n", key], text=True).strip() for key in ("machdep.cpu.brand_string", "hw.memsize", "hw.logicalcpu")},
        "model_sha256": assets, "pcm_sha256": digest(pcm), "source_sha256": digest(out / "source.tar"),
        "binary_sha256": digest(binary), "driver_sha256": digest(Path(__file__)), "command": command,
    })
    env = dict(os.environ, TIDE_RESULT_LATENCY_OUTPUT=str(out / "data"), TIDE_RESULT_LATENCY_PCM=str(pcm), TIDE_SHERPA_MODEL_DIR=str(model))
    started = datetime.now(timezone.utc).isoformat()
    code = -1
    try:
        with (out / "test.log").open("w") as log:
            code = subprocess.run(command, env=env, stdout=log, stderr=subprocess.STDOUT, timeout=550).returncode
    finally:
        write(out / "exit.json", {"returncode": code, "started_at_utc": started, "finished_at_utc": datetime.now(timezone.utc).isoformat()})
    print((out / "test.log").read_text(), flush=True)
    raise SystemExit(code)


if __name__ == "__main__":
    main()
