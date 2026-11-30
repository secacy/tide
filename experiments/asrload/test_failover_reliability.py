from collections import Counter
import math
import unittest
from failover_reliability import METRICS, distribution, fingerprint, plan, summarize, wilson


class ReliabilityTests(unittest.TestCase):
    def setUp(self):
        self.plan = plan()

    def row(self, index=0, outcome='success'):
        return dict(id=self.plan['trials'][index]['id'], outcome=outcome,
                    **({} if outcome == 'success' else {'reason': 'injected_failure'}),
                    healthy_pass=True, pacing_pass=True, window_matched=True,
                    timings={k: dict(status='measured', seconds=.5) for k in METRICS})

    def report(self, rows):
        return summarize(self.plan, dict(plan_sha256=fingerprint(self.plan), trials=rows))

    def test_balanced_independent_schedule(self):
        p = self.plan
        self.assertEqual(len(p['trials']), 400)
        self.assertEqual(len({r['id'] for r in p['trials']}), 400)
        self.assertEqual(set(Counter((r['fault'], r['window']) for r in p['trials']).values()), {50})
        self.assertTrue(all(0 < r['position_fraction'] < 1 for r in p['trials']))
        self.assertEqual(p, plan())
        self.assertNotEqual(p['trials'], plan(p['seed']+1)['trials'])

    def test_failures_do_not_stop_or_disappear(self):
        result = self.report([self.row(0, 'failure'), self.row(1), self.row(2, 'invalid')])
        g = result['groups']['all']
        self.assertEqual(g['outcomes'], dict(success=1, failure=1, invalid=1))
        self.assertEqual(g['recovery_success_rate'], .5)
        self.assertEqual(g['service_quality_rate_per_executed'], 1/3)
        self.assertEqual(g['missing'], 397)
        self.assertFalse(result['complete'])
        self.assertEqual(g['conditional_success_timings']['catchup_seconds']['count'], 1)

    def test_health_or_window_failure_kept_separate_from_recovery(self):
        a, b = self.row(0), self.row(1)
        a['healthy_pass'] = False
        b['window_matched'] = False
        g = self.report([a, b])['groups']['all']
        self.assertEqual(g['recovery_success_rate'], 1)
        self.assertEqual(g['service_quality_successes'], 0)
        self.assertEqual(g['unmatched_windows'], 1)
        self.assertEqual(g['conditional_success_timings']['catchup_seconds']['count'], 1)

    def test_unknown_duplicate_and_changed_plan_rejected(self):
        for rows in ([self.row(), self.row()], [dict(self.row(), id='unknown')]):
            with self.assertRaises(ValueError): self.report(rows)
        with self.assertRaises(ValueError):
            summarize(self.plan, dict(plan_sha256='wrong', trials=[]))

    def test_silence_is_not_zero_result_latency(self):
        row = self.row()
        row['timings']['first_new_result_seconds'] = dict(status='not_applicable', reason='silence')
        metric = self.report([row])['groups']['all']['conditional_success_timings']['first_new_result_seconds']
        self.assertEqual(metric['count'], 0)
        self.assertIsNone(metric['p95'])
        self.assertEqual(metric['statuses'], {'not_applicable': 1})

    def test_invalid_values_and_unreasoned_missing_rejected(self):
        for value in (math.nan, math.inf, -.1, True):
            row = self.row()
            row['timings']['catchup_seconds']['seconds'] = value
            with self.assertRaises(ValueError): self.report([row])
        for observation in (dict(status='missing'), dict(status='failed', reason='timeout', seconds=0)):
            row = self.row(); row['timings']['catchup_seconds'] = observation
            with self.assertRaises(ValueError): self.report([row])

    def test_failure_and_quality_schema_cannot_be_implicit(self):
        for row in (dict(self.row(), healthy_pass=1), dict(self.row(0, 'failure'), reason='')):
            with self.assertRaises(ValueError): self.report([row])
        row = self.row(); row['timings']['catchup_seconds'] = dict(status='missing', reason='lost')
        with self.assertRaises(ValueError): self.report([row])

    def test_complete_requires_all_planned_ids(self):
        result = self.report([self.row(i) for i in range(400)])
        self.assertTrue(result['complete'])
        self.assertEqual(result['missing_ids'], [])
        self.assertEqual(result['groups']['kill']['planned'], 200)
        self.assertEqual(result['groups']['stop/resume']['executed'], 50)

    def test_quantiles_and_interval_not_false_certainty(self):
        self.assertEqual(distribution(list(range(1, 101)))['p95'], 95)
        self.assertIsNone(wilson(0, 0))
        low, high = wilson(100, 100)
        self.assertLess(low, .97)
        self.assertAlmostEqual(high, 1)
        self.assertAlmostEqual(wilson(50, 100)[0], 1-wilson(50, 100)[1])
        with self.assertRaises(ValueError): distribution([1, '2'])


if __name__ == '__main__':
    unittest.main()
