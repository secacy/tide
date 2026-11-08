import copy
import unittest

from verify import INPUTS, verify_report


def fixture():
    calls, streams = [], []

    def call(kind, ids, **extra):
        calls.append(dict(kind=kind, ids=ids, start_ns=len(calls)*10, duration_ns=1, **extra))

    for i, (name, (total, sha)) in enumerate(INPUTS.items()):
        sid = str(i)
        call("create_model_and_stream" if i == 0 else "create_stream", [sid])
        for offset in range(0, total, 1600):
            call("accept", [sid], samples=min(1600, total-offset))
        call("finish", [sid])
        call("ready", [sid], ready=True)
        call("decode", [sid])
        text = "" if name == "silence" else "speech"+name
        streams.append(dict(id=sid, input=name, pcm_sha256=sha, total_samples=total,
                            submitted_samples=total, decode_steps=1, state="completed",
                            text=text, snapshots=[dict(samples=total, text=text)]))
    for s in streams:
        call("release_stream", [s["id"]])
    call("close_model", ["0"])
    return dict(schema="tide.multistream-probe.v1", mode="shared_serial", threads_per_recognizer=2,
                calls=calls, streams=streams, stages=[dict(name=name, at_ns=i, rss_kib=10,
                user_us=i, system_us=i) for i, name in enumerate(("before_models", "after_cleanup"))])


class ReconciliationTests(unittest.TestCase):
    def test_valid_trace(self):
        result = verify_report(fixture(), "shared_serial")
        self.assertEqual((result["completed"], result["models"]), (3, 1))

    def reject(self, mutate):
        report = copy.deepcopy(fixture())
        mutate(report)
        with self.assertRaises(ValueError):
            verify_report(report, "shared_serial")

    def test_missing_release(self):
        self.reject(lambda r: r["calls"].__setitem__(slice(None), [c for c in r["calls"] if not (c["kind"] == "release_stream" and c["ids"] == ["1"])]))

    def test_early_release(self):
        self.reject(lambda r: r["calls"][1].update(kind="release_stream"))

    def test_wrong_input(self):
        self.reject(lambda r: r["streams"][0].update(pcm_sha256="0"*64))

    def test_incomplete_audio(self):
        self.reject(lambda r: r["streams"][0].update(submitted_samples=1600))

    def test_forged_chunk_accounting(self):
        self.reject(lambda r: next(c for c in r["calls"] if c["kind"] == "accept").update(samples=1598))

    def test_decode_without_ready(self):
        self.reject(lambda r: next(c for c in r["calls"] if c["kind"] == "ready").update(ready=False))

    def test_speech_contamination_of_silence(self):
        def mutate(r):
            r["streams"][2]["text"] = "speech"
            r["streams"][2]["snapshots"][0]["text"] = "speech"
        self.reject(mutate)

    def test_native_timing_overlap(self):
        self.reject(lambda r: r["calls"][0].update(duration_ns=1000))

    def test_missing_model_close(self):
        self.reject(lambda r: r["calls"].pop())

    def test_false_zero_rss(self):
        self.reject(lambda r: r["stages"][0].update(rss_kib=0))


if __name__ == "__main__":
    unittest.main()
