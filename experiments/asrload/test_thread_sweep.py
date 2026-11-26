import json
from pathlib import Path
import tempfile
import unittest

from thread_sweep import COUNTS, ORDER, compare, resource_summary


class ThreadSweepTests(unittest.TestCase):
    def fixture(self, root):
        resources=root/'candidate/resources';resources.mkdir(parents=True)
        rows=[]
        for n in range(3):
            scrapes=[]
            for i in range(2):
                name=f'{n}-{i}.prom'
                (resources/name).write_text(f'process_resident_memory_bytes 1048576\nprocess_cpu_seconds_total {n*.1}\n')
                scrapes.append({'target':f'worker-{i:02d}','file':name})
            rows.append({'elapsed_ns':n*500_000_000,'wall_ns':1_000_000_000+n*500_000_000,'span_ns':10_000_000,'scrapes':scrapes})
        directory=root/'candidate/worker-00';directory.mkdir()
        (directory/'formal-000.json').write_text(json.dumps({'epoch':'1970-01-01T00:00:01Z','events':[{'kind':'audio','At':100_000_000},{'kind':'send','At':900_000_000}]}))
        (resources/'samples.jsonl').write_text(''.join(json.dumps(r)+'\n' for r in rows))
        return resources,rows

    def test_resource_window_cpu_delta_and_sampled_rss(self):
        with tempfile.TemporaryDirectory() as d:
            root=Path(d);self.fixture(root);out=resource_summary(root)
            self.assertTrue(out['valid'],out['errors']);self.assertEqual(out['rss_sampled_peak_mib'],2)
            self.assertAlmostEqual(out['cpu_core_equivalents'],.4)

    def test_sampling_gap_reset_missing_metric_and_unbracketed_wave_fail(self):
        for fault in ('gap','reset','missing','unbracketed','scrape'):
            with self.subTest(fault=fault),tempfile.TemporaryDirectory() as d:
                root=Path(d);resources,rows=self.fixture(root)
                if fault=='gap':rows[-1]['elapsed_ns']=4_000_000_000;rows[-1]['wall_ns']=5_000_000_000
                elif fault=='reset':(resources/'2-0.prom').write_text('process_resident_memory_bytes 1\nprocess_cpu_seconds_total 0\n');(resources/'2-1.prom').write_text('process_resident_memory_bytes 1\nprocess_cpu_seconds_total 0\n')
                elif fault=='missing':(resources/'0-0.prom').write_text('process_resident_memory_bytes 1\n')
                elif fault=='unbracketed':rows[0]['span_ns']=200_000_000
                else:rows[1]['scrapes'][0]['error']='connection closed'
                (resources/'samples.jsonl').write_text(''.join(json.dumps(r)+'\n' for r in rows))
                self.assertFalse(resource_summary(root)['valid'])

    def points(self):
        points={}
        for name,threads in ORDER:
            q={'p50':.04,'p95':.08 if threads==2 else .06,'p99':.09,'max':.1}
            points[name]={'threads':threads,'formal_command_counts':COUNTS,'valid':True,'pacing_valid':True,'mechanism_valid':True,'resources':{'valid':True},'response_slo_passed':True,'distributions':{'partial':{'end_to_end_seconds':q}}}
        return points

    def test_reverse_order_pairs_and_invalid_point_are_preserved(self):
        points=self.points();points['one-2']['pacing_valid']=False
        pairs=compare(points)['pairs'];self.assertEqual([(p['baseline'],p['candidate']) for p in pairs],[('two-1','one-1'),('two-1','four-1'),('two-2','one-2'),('two-2','four-2')])
        self.assertAlmostEqual(pairs[0]['partial']['p95']['change_seconds'],-.02)
        self.assertFalse(pairs[2]['eligible'])
        points=self.points();points['four-1']['threads']=2
        with self.assertRaises(ValueError):compare(points)
        points=self.points();del points['two-2']
        with self.assertRaises(ValueError):compare(points)
