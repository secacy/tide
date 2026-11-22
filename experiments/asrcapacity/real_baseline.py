"""Collect the two pre-registered real-ASR batches on macOS."""

import argparse
from contextlib import contextmanager, ExitStack
import hashlib
import json
from pathlib import Path
import subprocess
import tarfile
import tempfile
import time
from urllib.parse import urlencode
from urllib.request import urlopen

ROOT = Path(__file__).resolve().parents[2]
RESULTS = ROOT / "docs/experiments/results"
PORT = 19090
SESSIONS = 12
INTERVAL = 25
IDLE_METRICS = (
    "tide_gateway_active_sessions",
    "tide_gateway_v2_audio_buffer_bytes",
    "tide_gateway_v2_audio_buffer_chunks",
    "tide_gateway_v2_result_buffer_entries",
)
ATTEMPTS = "tide_loadgen_v2_attempts_total"
CLIENT_DONE = "tide_loadgen_v2_completed_total"
GATEWAY_DONE = 'tide_gateway_v2_sessions_ended_total{outcome="completed"}'
METRICS = (
    "up", "timestamp(up)", "process_resident_memory_bytes", "process_cpu_seconds_total",
    "go_goroutines", "go_memstats_heap_alloc_bytes",
    "go_gc_duration_seconds_count", "go_gc_duration_seconds_sum",
    ATTEMPTS, CLIENT_DONE, GATEWAY_DONE, "tide_gateway_entry_rejections_total",
    *IDLE_METRICS,
)


def save(path, value):
    path.write_text(json.dumps(value, indent=2, ensure_ascii=False) + "\n")


def capture(*command):
    return subprocess.check_output(command, text=True).strip()


def sha(path):
    with path.open("rb") as file:
        return hashlib.file_digest(file, "sha256").hexdigest()


def read(path):
    with urlopen(f"http://127.0.0.1:{PORT}/{path}", timeout=3) as response:
        return response.read()


def query(expression, start=None, end=None):
    params = {"query": expression}
    endpoint = "query"
    if start is not None:
        endpoint = "query_range"
        params.update(start=start, end=end, step=1)
    payload = json.loads(read(f"api/v1/{endpoint}?{urlencode(params)}"))
    if payload["status"] != "success":
        raise RuntimeError(payload)
    return payload["data"]["result"]


def instant(expression):
    series = query(expression)
    return float(series[0]["value"][1]) if len(series) == 1 else None


def wait_until(observe, timeout):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            result = observe()
            if result:
                return result
        except OSError:
            pass
        time.sleep(0.2)
    raise RuntimeError("timed out waiting for experiment observation")


def freeze(root, prometheus, model):
    calibration = json.loads(
        (RESULTS / "asr-capacity-calibration-2026-11-22/summary.json").read_text()
    )["identity"]
    model_hashes = {name: sha(model / name) for name in calibration["model_sha256"]}
    if model_hashes != calibration["model_sha256"]:
        raise ValueError("model assets differ from the R0 calibration")

    audio_archive = RESULTS / "segmented-asr-600s-2026-10-27/collection.tar.xz"
    with tarfile.open(audio_archive) as archive:
        base_pcm = archive.extractfile("collection/base.pcm").read()
    if hashlib.sha256(base_pcm).hexdigest() != "237ee4752b8a1fb41c6284ae94f2d7baf9a1fc8f28c26d3409c69e86cecbade1":
        raise ValueError("unexpected source audio")
    pcm = root / "input.pcm"
    pcm.write_bytes((base_pcm * 2)[:640000])
    if pcm.stat().st_size != calibration["input_bytes"] or sha(pcm) != calibration["input_sha256"]:
        raise ValueError("input differs from the R0 calibration")

    revision = capture("git", "-C", ROOT, "rev-parse", "HEAD")
    frozen = root / "source"
    frozen.mkdir()
    source_paths = ("go.mod", "go.sum", "cmd", "internal", "proto", "workers/sherpa", "observability/prometheus.yml")
    snapshot = root / "source.tar"
    with snapshot.open("wb") as file:
        subprocess.run(["git", "archive", revision, *source_paths], cwd=ROOT, stdout=file, check=True)
    subprocess.run(["tar", "-xf", snapshot, "-C", frozen], check=True)
    bins = root / "bin"
    bins.mkdir()
    subprocess.run(["go", "build", "-buildvcs=false", "-o", bins, "./cmd/gateway", "./cmd/v2-loadgen"],
                   cwd=frozen, check=True)
    subprocess.run(["go", "build", "-buildvcs=false", "-o", bins/"sherpa-worker", "./cmd/asr-worker"],
                   cwd=frozen/"workers/sherpa", check=True)

    native_build = capture("go", "version", "-m", bins/"sherpa-worker")
    if "sherpa-onnx-go-macos\tv1.13.8\t" not in native_build or "-race=true" in native_build:
        raise ValueError("unexpected native dependency or build mode")
    save(root / "identity.json", {
        "git_commit": revision,
        "go": capture("go", "version"),
        "os": capture("sw_vers", "-productVersion"),
        "host": {key: capture("sysctl", "-n", key) for key in ("machdep.cpu.brand_string", "hw.memsize", "hw.logicalcpu")},
        "native_build": native_build,
        "prometheus_version": capture(prometheus, "--version").splitlines()[0],
        "prometheus_sha256": sha(prometheus),
        "prometheus_config_sha256": sha(frozen/"observability/prometheus.yml"),
        "input_bytes": pcm.stat().st_size,
        "input_sha256": sha(pcm),
        "model_sha256": model_hashes,
        "binaries": {path.name: sha(path) for path in bins.iterdir()},
        "driver_sha256": sha(Path(__file__)),
        "planned_batches": 2,
        "sessions_per_batch": SESSIONS,
        "interval_seconds": INTERVAL,
    })


def collect(root, batch_number, prometheus, model, lifecycle="per-session"):
    batch = root / f"batch-{batch_number}"
    batch.mkdir()
    bins = root / "bin"
    commands = {}
    exits = {}

    @contextmanager
    def launch(name, command):
        commands[name] = list(map(str, command))
        save(batch/"commands.json", commands)
        with (batch/f"{name}.out").open("w") as stdout, (batch/f"{name}.err").open("w") as stderr:
            process = subprocess.Popen(command, stdout=stdout, stderr=stderr)
            try:
                yield process
            finally:
                if process.poll() is None:
                    process.terminate()
                    try:
                        process.wait(timeout=10)
                    except subprocess.TimeoutExpired:
                        process.kill()
                        process.wait()
                exits[name] = process.returncode
                save(batch/"exit-codes.json", exits)

    def settled_rows(client):
        report = (batch/"client.out").read_bytes()
        lines = report.splitlines()
        if len(lines) >= SESSIONS and report.endswith(b"\n"):
            return lines
        if client.poll() is not None:
            raise RuntimeError(f"client exited with only {len(lines)} reports")
        return None

    print(f"batch {batch_number} ({lifecycle}) starting", flush=True)
    with ExitStack() as stack:
        stack.enter_context(launch("prometheus", [
            prometheus, "--config.file", root/"source/observability/prometheus.yml",
            f"--web.listen-address=127.0.0.1:{PORT}", "--storage.tsdb.path", batch/"tsdb",
        ]))
        stack.enter_context(launch("gateway", [
            bins/"gateway", "-workers=127.0.0.1:50051", "-enable-v2",
            "-worker-strategy=round_robin", "-max-pending-audio-bytes=0", "-metrics-listen=127.0.0.1:9091",
        ]))
        stack.enter_context(launch("worker", [
            bins/"sherpa-worker", "-model-dir", model, f"-model-lifecycle={lifecycle}", "-threads=2", "-max-audio-bytes=960000",
            "-segment-audio-bytes=0", "-listen=127.0.0.1:50051", "-metrics-listen=127.0.0.1:9093",
        ]))
        wait_until(lambda: read("-/ready"), 14)
        wait_until(lambda: instant('up{job="worker"}') == instant('up{job="gateway"}') == 1, 14)
        client = stack.enter_context(launch("client", [
            bins/"v2-loadgen", f"-sessions={SESSIONS}", f"-interval={INTERVAL}s", "-start-delay=8s",
            "-timeout=60s", "-scrape-linger=15s", "-pcm", root/"input.pcm",
        ]))
        wait_until(lambda: instant('up{job="loadgen"}') == 1 and instant(ATTEMPTS) == 0, 14)
        initial = {metric: instant(metric) for metric in (*IDLE_METRICS, ATTEMPTS)}
        begin = time.time()
        mono = time.monotonic()
        print(f"batch {batch_number} ({lifecycle}) zero observation captured", flush=True)
        wait_until(lambda: settled_rows(client), (SESSIONS-1)*INTERVAL + 75)
        time.sleep(4)
        end = time.time()
        drift = abs((end - begin) - (time.monotonic() - mono))
        save(batch/"prometheus.json", {metric: query(metric, begin, end) for metric in METRICS})
        final = {metric: instant(metric) for metric in (*IDLE_METRICS, ATTEMPTS, CLIENT_DONE, GATEWAY_DONE)}
        save(batch/"window.json", {
            "start": begin, "end": end, "clock_drift_seconds": drift, "initial": initial, "final": final,
        })
        client.wait(timeout=18)
    print(f"batch {batch_number} ({lifecycle}) collection written", flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--prometheus", type=Path, required=True)
    parser.add_argument("--model-dir", type=Path, required=True)
    args = parser.parse_args()
    prometheus = args.prometheus.resolve()
    model = args.model_dir.resolve()
    root = Path(tempfile.mkdtemp(prefix="tide-capacity-real-"))
    print(root, flush=True)
    freeze(root, prometheus, model)
    for batch in (1, 2):
        collect(root, batch, prometheus, model)


if __name__ == "__main__":
    main()
