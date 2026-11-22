"""Regression checks for lifecycle reconciliation, using archived sampling data."""
from datetime import datetime, timezone
import json
from pathlib import Path
import tarfile
import tempfile
import unittest

from verify_resident_comparison import resident_batch

ARCHIVE = Path(__file__).resolve().parents[2] / "docs/experiments/results/asr-capacity-real-baseline-2026-11-22/collection.tar.xz"


class ResidentEvidenceTest(unittest.TestCase):
    def setUp(self):
        self.folder = tempfile.TemporaryDirectory()
        self.addCleanup(self.folder.cleanup)
        self.batch = Path(self.folder.name)
        with tarfile.open(ARCHIVE) as archive:
            for name in ("client.out", "worker.err", "prometheus.json", "window.json", "exit-codes.json"):
                (self.batch/name).write_bytes(archive.extractfile("batch-1/"+name).read())
        rows = [json.loads(line) for line in (self.batch/"client.out").read_text().splitlines()]
        first = datetime.fromisoformat(rows[0]["planned_start_at"]).timestamp()
        last = datetime.fromisoformat(rows[-1]["finished_at"]).timestamp()
        stamp = lambda t: datetime.fromtimestamp(t, timezone.utc).isoformat()
        raw = [json.loads(line) for line in (self.batch/"worker.err").read_text().splitlines() if line.startswith("{")]
        self.events = [
            dict(msg="model_created", model_id=1, time=stamp(first-1), load_ms=600),
            dict(msg="listening", time=stamp(first-.5), model_loaded=True),
        ]
        for e in raw:
            if e["msg"] == "model_created":
                self.events.append(dict(msg="stream_created",model_id=1,session_id=e["model_id"],segment_id=1,time=e["time"],create_ns=100000))
            elif e["msg"] == "engine_closed":
                self.events.append(dict(msg="stream_closed",model_id=1,session_id=e["model_id"],segment_id=1,time=e["time"],release_ns=100000))
        self.events.append(dict(msg="model_closed",model_id=1,time=stamp(last+1),close_ms=5))

    def verify(self):
        (self.batch/"worker.err").write_text("".join(json.dumps(e)+"\n" for e in self.events))
        return resident_batch(self.batch)

    def test_consistent_evidence(self):
        self.assertTrue(self.verify()["passed"])

    def test_model_closed_before_final_session(self):
        self.events[-1]["time"] = self.events[1]["time"]
        self.assertFalse(self.verify()["checks"]["model_loaded_before_listening_and_closed_after_sessions"])

    def test_missing_stream_close(self):
        self.events = [e for e in self.events if not (e["msg"]=="stream_closed" and e["session_id"]==5)]
        result = self.verify()
        self.assertFalse(result["passed"])
        self.assertFalse(result["cases"][4]["checks"]["stream_lifecycle"])

    def test_wrong_stream_identity(self):
        self.events[3]["session_id"] = 100
        self.assertFalse(self.verify()["passed"])


if __name__ == "__main__":
    unittest.main()
