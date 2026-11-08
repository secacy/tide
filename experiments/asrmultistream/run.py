#!/usr/bin/env python3
"""Run the preregistered 21 native-only cases; never replace a failed slot."""
import argparse
import hashlib
import importlib.util
import json
import os
from pathlib import Path
import platform
import shutil
import subprocess
import time

ROOT = Path(__file__).resolve().parents[2]
MODES = ["solo", "reuse", "independent", "shared_serial", "shared_batch", "cancel_serial", "cancel_batch"]


def sha(path):
    digest = hashlib.sha256()
    with Path(path).open("rb") as source:
        for block in iter(lambda: source.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def write(path, value):
    path.write_text(json.dumps(value, ensure_ascii=False, indent=2) + "\n")


def slots():
    return [{"name": f"r{r}-{mode}", "round": r, "mode": mode, "state": "not_run"}
            for r in range(1, 4) for mode in (MODES[::-1] if r == 2 else MODES)]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--model-dir", type=Path, required=True)
    parser.add_argument("--binary", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    out, model, binary = args.output.resolve(), args.model_dir.resolve(), args.binary.resolve()
    out.mkdir()  # Refuse overwrite, including a previous partial run.
    spec = importlib.util.spec_from_file_location("pinned_assets", ROOT / "experiments/asrprobe/fetch_assets.py")
    assets = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(assets)
    external = {str(model / name): expected for name, expected in assets.ASSETS.items()}
    for path, expected in external.items():
        if sha(path) != expected:
            raise ValueError(f"pinned input/model mismatch: {path}")
    module_cache = Path(subprocess.check_output(["go", "env", "GOMODCACHE"], cwd=ROOT, text=True).strip())
    sdk = module_cache / "github.com/k2-fsa/sherpa-onnx-go-macos@v1.13.8"
    sdk_paths = [sdk / "sherpa_onnx.go", sdk / "c-api.h", sdk / "go.mod"]
    sdk_paths += sorted((sdk / "lib/aarch64-apple-darwin").glob("*.dylib"))
    if len(sdk_paths) != 6:
        raise ValueError("expected pinned SDK source/header/module and three arm64 dylibs")
    external.update({str(path): sha(path) for path in sdk_paths})
    external[str(binary)] = sha(binary)
    source_paths = set()
    for pattern in ["workers/sherpa/internal/native/*.go", "internal/realasr/*.go", "proto/tide/asr/v1/*.go", "experiments/asrmultistream/*.py"]:
        source_paths.update(ROOT.glob(pattern))
    source_paths.update(ROOT / p for p in ["go.mod", "go.sum", "workers/sherpa/go.mod", "workers/sherpa/go.sum", "experiments/asrprobe/model-assets.json"])
    for path in sorted(source_paths):
        target = out / "sources" / path.relative_to(ROOT)
        target.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(path, target)
        external[str(path)] = sha(path)
    for path in sdk_paths[:3]:
        target = out / "sources/sdk" / path.name
        target.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(path, target)
    conditions = {
        "schema": "tide.multistream-conditions.v1", "sdk": "sherpa-onnx-go-macos@v1.13.8",
        "git_head": subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=ROOT, text=True).strip(),
        "platform": platform.platform(), "machine": platform.machine(),
        "go_version": subprocess.check_output(["go", "version"], text=True).strip(),
        "build_info": subprocess.check_output(["go", "version", "-m", str(binary)], text=True),
        "threads_per_recognizer": 2, "realtime": False, "chunk_samples": 1600,
        "leading_padding_samples": 4800, "tail_padding_samples": 9600,
        "single_native_caller": True, "case_timeout_s": 90,
        "plan": slots(), "external_before": external,
    }
    if "-race=true" in conditions["build_info"]:
        raise ValueError("measurement binary must be non-race")
    write(out / "conditions.json", conditions)
    # Immutable source identity precedes all recognition.
    frozen = {str(p.relative_to(out)): sha(p) for p in sorted(out.rglob("*")) if p.is_file()}
    write(out / "frozen.json", frozen)
    cases = slots()
    write(out / "slots.json", cases)
    for case in cases:
        folder = out / case["name"]
        folder.mkdir()
        case["state"] = "running"
        write(out / "slots.json", cases)
        env = dict(os.environ, TIDE_MULTISTREAM_MODE=case["mode"], TIDE_MULTISTREAM_OUTPUT=str(folder), TIDE_SHERPA_MODEL_DIR=str(model))
        start = time.monotonic_ns()
        try:
            with (folder / "process.log").open("xb") as log:
                proc = subprocess.run([str(binary), "-test.run=^TestRealMultistreamFeasibility$", "-test.v", "-test.timeout=80s"],
                                      env=env, stdout=log, stderr=subprocess.STDOUT, timeout=90, check=False)
            case["exit_code"] = proc.returncode
            case["state"] = "returned" if proc.returncode == 0 else "failed"
        except subprocess.TimeoutExpired:
            case["exit_code"], case["state"] = None, "timeout"
        case["elapsed_ns"] = time.monotonic_ns() - start
        write(out / "slots.json", cases)
        print(case["name"], case["state"], f'{case["elapsed_ns"]/1e9:.3f}s', flush=True)
    after = {path: sha(path) for path in external}
    write(out / "external-after.json", after)
    artifacts = {str(p.relative_to(out)): sha(p) for p in sorted(out.rglob("*")) if p.is_file()}
    write(out / "manifest.json", artifacts)
    if after != external:
        raise ValueError("source/model/SDK/binary changed during collection")
    spec = importlib.util.spec_from_file_location("verify_multistream", Path(__file__).with_name("verify.py"))
    verifier = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(verifier)
    result = verifier.verify(out)
    write(out / "verified.json", result)
    print(json.dumps(result["checks"], ensure_ascii=False), flush=True)


if __name__ == "__main__":
    main()
