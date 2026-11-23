"""Reject broken timing evidence while preserving an informative prefix mismatch."""
import json
from pathlib import Path
import shutil
import tempfile
import unittest

import analyze


class FirstTextEvidenceTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        # Runtime evidence is supplied explicitly; tests never load native models.
        import os
        cls.fixture = os.environ.get("TIDE_FIRST_TEXT_FIXTURE")
        if not cls.fixture:
            raise unittest.SkipTest("set TIDE_FIRST_TEXT_FIXTURE for captured-event tests")

    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        shutil.copytree(Path(self.fixture)/"data", self.root/"data")
        for name in ("identity.json","exit.json"):
            shutil.copyfile(Path(self.fixture)/name,self.root/name)

    def mutate(self, operation):
        path=self.root/"data/realtime-1-events.json"
        events=json.loads(path.read_text())
        operation(events)
        path.write_text(json.dumps(events))

    def test_replay_keeps_prefix_mismatch(self):
        result=analyze.analyze(self.root)
        self.assertEqual(result["cases"]["realtime-1"]["first_text_prefix_bytes"],35200)
        self.assertFalse(result["prefix_checks"]["token_shift_within_80ms"])

    def test_missing_audio_event(self):
        self.mutate(lambda events: events.remove(next(e for e in events if e["kind"]=="worker.audio_receive")))
        with self.assertRaisesRegex(ValueError,"missing or duplicated audio"):
            analyze.analyze(self.root)

    def test_reversed_critical_boundary(self):
        def change(events):
            event=next(e for e in events if e["kind"]=="gateway.audio_receive" and e["offset"]==32000)
            event["at_ns"]=0
        self.mutate(change)
        with self.assertRaisesRegex(ValueError,"reversed causal boundary"):
            analyze.analyze(self.root)

    def test_missing_client_result(self):
        self.mutate(lambda events: events.remove(next(e for e in events if e["kind"]=="client.result_receive")))
        with self.assertRaises(ValueError):
            analyze.analyze(self.root)


if __name__=="__main__":
    unittest.main()
