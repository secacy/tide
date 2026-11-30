import json
from pathlib import Path
import tempfile
import unittest
from resource_phase_run import phase_summary

class PhaseSummaryTests(unittest.TestCase):
    def write(self,root,row):
        p=root/'operations.jsonl';p.write_text(json.dumps(row)+'\n');return p
    def row(self):
        tasks=[dict(target=str(i),dispatched_ns=0,started_ns=0,finished_ns=400_000_000,phases=[dict(name='read',begin_ns=0,end_ns=400_000_000,failed=False)]) for i in range(8)]
        tasks.append(dict(target='rss',dispatched_ns=0,started_ns=0,finished_ns=600_000_000,phases=[dict(name='rss_query',begin_ns=0,end_ns=600_000_000,failed=False)]))
        return dict(begin_ns=0,end_ns=610_000_000,coordination_ns=10_000_000,tasks=tasks)
    def test_parallel_durations_and_coordination_not_summed(self):
        with tempfile.TemporaryDirectory() as d:
            q=phase_summary(self.write(Path(d),self.row()));self.assertEqual(q['sample_span_seconds']['max'],.61);self.assertEqual(q['coordination_seconds']['max'],.01);self.assertEqual(len(q['operations_over_250ms']),9)
    def test_bad_timings_and_missing_tasks_rejected(self):
        for kind in ('order','coordination','denominator'):
            with self.subTest(kind=kind),tempfile.TemporaryDirectory() as d:
                row=self.row()
                if kind=='order':row['tasks'][0]['phases'][0]['end_ns']=900_000_000
                if kind=='coordination':row['coordination_ns']=0
                if kind=='denominator':row['tasks'].pop()
                with self.assertRaises(ValueError):phase_summary(self.write(Path(d),row))
if __name__=='__main__':unittest.main()
