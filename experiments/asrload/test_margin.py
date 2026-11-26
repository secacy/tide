import json
import math
from pathlib import Path
import tempfile
import unittest

from analyze import quantiles
from margin import bracket, collection_root, delta_histogram, describe, histogram, phase_review


class HistogramTests(unittest.TestCase):
    def test_both_registered_archive_layouts(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            with self.assertRaises(ValueError): collection_root(root)
            (root/'collection').mkdir(); (root/'collection/manifest.json').write_text('{}')
            self.assertEqual(collection_root(root), root/'collection')
            (root/'manifest.json').write_text('{}')
            self.assertEqual(collection_root(root), root)

    def test_reset_bad_buckets_and_partial_series_are_rejected(self):
        a = {'count': 10, 'sum': 1, 'buckets': {.1: 5, math.inf: 10}}
        b = {'count': 9, 'sum': 2, 'buckets': {.1: 4, math.inf: 9}}
        with self.assertRaises(ValueError): delta_histogram(a, b)
        b = {'count': 11, 'sum': 2, 'buckets': {.1: 4, math.inf: 11}}
        with self.assertRaises(ValueError): delta_histogram(a, b)
        with self.assertRaises(ValueError): histogram({'x_count{command="ready"}': 2}, 'x', 'ready')

    def test_new_complete_family_zero_delta_and_bucket_uncertainty(self):
        h = {'count': 20, 'sum': .4, 'buckets': {.01: 10, .05: 20, math.inf: 20}}
        new = delta_histogram(None, h); out = describe(new)
        self.assertEqual(out['mean_seconds'], .02)
        self.assertEqual(out['p95_bucket_seconds'], [.01, .05])
        self.assertAlmostEqual(out['p95_estimate_seconds'], .046)
        self.assertIsNone(describe(delta_histogram(h, h))['mean_seconds'])
        h = {'count': 1, 'sum': 6, 'buckets': {5: 0, math.inf: 1}}
        self.assertIsNone(describe(h)['p95_estimate_seconds'])

    def test_complete_scrape_must_precede_phase(self):
        raw = [{'wall_ns': 9_000_000_000, 'span_ns': 100000000}, {'wall_ns': 9_900_000_000, 'span_ns': 200000000}, {'wall_ns': 21_000_000_000, 'span_ns': 0}]
        self.assertEqual(bracket(raw, 10, 20, 22), (0, 2))
        with self.assertRaises(ValueError): bracket(raw[1:], 10, 20, 22)


class PhaseEvidenceTests(unittest.TestCase):
    def fixture(self, root):
        candidate = root/'candidate'; (candidate/'metrics').mkdir(parents=True); (candidate/'cases').mkdir()
        raw = []
        for i, wall in enumerate((9, 15, 21)):
            scrapes = []
            for target in ('worker-00', 'worker-01'):
                path = f'{i}-{target}.prom'; scrapes.append({'target': target, 'file': path})
                count = i+10
                lines = ['process_start_time_seconds 1', f'process_cpu_seconds_total {i}',
                         'tide_asr_executor_sessions 0', 'tide_asr_executor_queued_commands 0',
                         'tide_asr_executor_running_commands 0', 'tide_asr_executor_retained_sample_bytes 0']
                for kind in ('queue', 'execution'):
                    for command in ('accept', 'ready', 'decode_snapshot'):
                        prefix = f'tide_asr_executor_{kind}_seconds'
                        lines += [f'{prefix}_bucket{{command="{command}",le="0.05"}} {count}',
                                  f'{prefix}_bucket{{command="{command}",le="+Inf"}} {count}',
                                  f'{prefix}_sum{{command="{command}"}} {count*.02}',
                                  f'{prefix}_count{{command="{command}"}} {count}']
                (candidate/'metrics'/path).write_text('\n'.join(lines)+'\n')
            raw.append({'wall_ns': wall*1000000000, 'elapsed_ns': wall*1000000000, 'span_ns': 1000, 'scrapes': scrapes})
        samples = [{'seq': '1', 'end_offset': '3200', 'kind': 'audio_partial', 'status': 'measured', 'seconds': .11}]
        (candidate/'cases/x.json').write_text(json.dumps({'client': {'ResultLatencies': {'samples': samples}}}))
        phase = {'name': 'wave-1', 'planned_at': '1970-01-01T00:00:10Z', 'finished_at': '1970-01-01T00:00:20Z', 'idle_finished_at': '1970-01-01T00:00:22Z'}
        saved = {'passed': False, 'reasons': ['case_failed:x'], 'measurement': {'valid': True}, 'cases': [{'id': 'x', 'passed': False, 'reasons': ['ordinary_response_slo'], 'audio_write_lag_seconds': .001, 'response_seconds': {'audio_partial': quantiles([.11])}}]}
        return candidate, phase, saved, raw

    def test_failure_and_different_denominators_are_retained(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp); _, phase, saved, raw = self.fixture(root)
            out = phase_review(root, phase, saved, raw)
            self.assertFalse(out['original_passed']); self.assertEqual(len(out['slow_results_over_100ms']), 1)
            self.assertEqual(out['pooled_commands']['ready']['queue']['count'], 4)
            self.assertEqual(out['cases'][0]['partial']['count'], 1)

    def test_missing_worker_and_interior_counter_reset_are_not_hidden(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp); candidate, phase, saved, raw = self.fixture(root)
            raw[1]['scrapes'].pop()
            with self.assertRaisesRegex(ValueError, 'missing worker'): phase_review(root, phase, saved, raw)
            raw[1]['scrapes'].append({'target': 'worker-01', 'file': '1-worker-01.prom'})
            path = candidate/'metrics/1-worker-00.prom'
            path.write_text(path.read_text().replace(' 11\n', ' 2\n'))
            with self.assertRaises(ValueError): phase_review(root, phase, saved, raw)

    def test_slow_command_window_does_not_invent_a_result_identity(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp); candidate, phase, saved, raw = self.fixture(root)
            path = candidate/'metrics/2-worker-00.prom'
            path.write_text(path.read_text().replace('tide_asr_executor_execution_seconds_bucket{command="decode_snapshot",le="0.05"} 12',
                'tide_asr_executor_execution_seconds_bucket{command="decode_snapshot",le="0.05"} 11'))
            out = phase_review(root, phase, saved, raw)
            self.assertEqual(len(out['commands_over_50ms_windows']), 1)
            window = out['commands_over_50ms_windows'][0]
            self.assertEqual(window['count'], 1); self.assertEqual(window['nearby_slow_results'], [])


if __name__ == '__main__': unittest.main()
