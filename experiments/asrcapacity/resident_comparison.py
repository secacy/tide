"""Run the fixed per-session/resident, resident/per-session crossover."""
import argparse
from pathlib import Path
import tempfile

from real_baseline import collect, freeze, save, sha

ORDER = ("per-session", "resident", "resident", "per-session")

def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--prometheus", type=Path, required=True)
    parser.add_argument("--model-dir", type=Path, required=True)
    args = parser.parse_args()
    root = Path(tempfile.mkdtemp(prefix="tide-resident-comparison-"))
    print(root, flush=True)
    freeze(root, args.prometheus.resolve(), args.model_dir.resolve())
    save(root/"conditions.json", {
        "order": ORDER, "sessions_per_batch": 12, "interval_seconds": 25,
        "source": "fixed 20-second 640000-byte PCM", "synthetic_warmup": False,
        "driver_sha256": sha(Path(__file__)),
    })
    for number, mode in enumerate(ORDER, 1):
        collect(root, number, args.prometheus.resolve(), args.model_dir.resolve(), mode)

if __name__ == "__main__":
    main()
