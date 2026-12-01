import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch
from reliability_finalize import append_if_unchanged,checked_path,group_summary,await_seal,verify_raw
from run import sha,save
from failover_reliability import plan,fingerprint

class FinalAssessmentSafetyTests(unittest.TestCase):
    def test_prefix_requires_same_rows_records_and_review_code(self):
        from reliability_finalize import checked_prefix
        with tempfile.TemporaryDirectory() as d:
            p=Path(d);record=dict(id='a',evidence_valid=True)
            (p/'rows.jsonl').write_text(json.dumps(dict(id='a',record=record))+'\n')
            save(p/'prefix.json',dict(rows_file='rows.jsonl',rows_sha256=sha(p/'rows.jsonl'),review_sha256='fixed',count=1))
            self.assertEqual(len(checked_prefix(p/'prefix.json',[record],'fixed')),1)
            with self.assertRaises(ValueError):checked_prefix(p/'prefix.json',[record],'changed')
            with self.assertRaises(ValueError):checked_prefix(p/'prefix.json',[dict(id='b')],'fixed')
            (p/'rows.jsonl').write_text('changed')
            with self.assertRaises(ValueError):checked_prefix(p/'prefix.json',[record],'fixed')
    def test_invalid_measurements_stay_unresolved_in_observed_bounds(self):
        from reliability_finalize import outcome_coverage
        result=outcome_coverage(dict(executed=10,invalid=2,node_successes=7,session_successes=15))
        self.assertEqual(result['valid_nodes'],8)
        self.assertEqual(result['node_observed_bounds'],[.7,.9])
        self.assertEqual(result['session_observed_bounds'],[.75,.95])
        with self.assertRaises(ValueError):outcome_coverage(dict(executed=10,invalid=2,node_successes=9,session_successes=18))
    def test_user_document_change_is_not_overwritten(self):
        with tempfile.TemporaryDirectory() as d:
            p=Path(d)/'log.md';p.write_text('original');expected=sha(p);p.write_text('user edit')
            self.assertFalse(append_if_unchanged(p,expected,'append'));self.assertEqual(p.read_text(),'user edit')
            self.assertTrue(append_if_unchanged(p,sha(p),'\nappend'));self.assertEqual(p.read_text(),'user edit\nappend')
    def test_manifest_path_escape_rejected(self):
        with tempfile.TemporaryDirectory() as d:
            p=Path(d)
            with self.assertRaises(ValueError):checked_path(p,'../outside')
            self.assertEqual(checked_path(p,'inner'),p/'inner')
    def test_paused_batch_remains_paused_without_starting_anything(self):
        with tempfile.TemporaryDirectory() as d:
            p=Path(d);stop=dict(reason='resource_evidence_invalid');save(p/'stop.json',stop);save(p/'manifest.json',{})
            with patch('reliability_finalize.subprocess.run') as run:
                self.assertEqual(await_seal(p,poll=0)[0],stop);run.assert_not_called()
    def test_statuses_and_censored_samples_not_filled_with_zero(self):
        row=dict(record=dict(sessions=[dict(variant=v,success=False,stages={}) for v in (0,6)],quality_reasons=['failed'],control_reasons=[],window_matched=True),
                 user_updates=[dict(variant=0,status='failed_without_restored_text'),dict(variant=6,status='right_censored_ambiguous_origin',origin_ambiguous=True,fault_to_restored_update_seconds_interval=[.1,None])],detection_reasons=['execution_fence_timeout'])
        q=group_summary([row]);self.assertEqual(q['user_updates']['count'],2);self.assertEqual(q['user_updates']['fault_to_restored']['count'],0)
        self.assertEqual(q['user_updates']['statuses']['right_censored_ambiguous_origin'],1);self.assertEqual(q['failed_session_updates']['count'],2)
        self.assertEqual(q['detection_reasons'],{'execution_fence_timeout':1});self.assertEqual(q['fault_quality_passes'],0)
    def test_frozen_manifest_and_duplicate_attempts_checked(self):
        with tempfile.TemporaryDirectory() as d:
            p=Path(d)
            for f in ('source','tools','bin'):(p/f).mkdir();(p/f/'f').write_bytes(b'fixed')
            (p/'input.pcm').write_bytes(b'pcm')
            identity=dict(source_sha256={'f':sha(p/'source/f')},tools_sha256={'f':sha(p/'tools/f')},binaries={'f':sha(p/'bin/f')},input_sha256=sha(p/'input.pcm'))
            save(p/'identity.json',identity);s=plan();save(p/'schedule.json',s);save(p/'conditions.json',{'plan_sha256':fingerprint(s)})
            save(p/'attempts.json',[dict(name='a')]);save(p/'manifest.json',{'input.pcm':sha(p/'input.pcm')})
            self.assertTrue(verify_raw(p)['frozen_identity'])
            save(p/'attempts.json',[dict(name='a'),dict(name='a')])
            with self.assertRaisesRegex(ValueError,'repeated'):verify_raw(p)
            save(p/'attempts.json',[]);(p/'input.pcm').write_bytes(b'changed')
            with self.assertRaisesRegex(ValueError,'measurement file changed'):verify_raw(p)

class ReportDisclosureTests(unittest.TestCase):
    def test_incomplete_report_cannot_claim_full_assessment(self):
        from reliability_finalize import render
        from reliability_report import summarize
        schedule=plan();original=summarize(schedule,[])
        post=dict(complete=False,nodes=0,groups={k:group_summary([]) for k in original['groups']})
        soak=dict(passed=True,common_ready_to_eof_seconds=1819.5,initial_rpc_session_hours=5.05,unexpected_migrations=0,fence_wait_seconds=dict(p95=.01,p99=.02))
        text=render(original,post,soak,dict(formal_complete=False),'artifacts/example')
        self.assertIn('未完成',text);self.assertIn('0/400',text);self.assertIn('N/A',text)
        self.assertNotIn('固定故障计划和离线复算完成。',text)

class PriorEvidenceTests(unittest.TestCase):
    def test_sidecar_cannot_silently_change_verified_observation(self):
        import io,tarfile
        from reliability_finalize import prior_evidence
        with tempfile.TemporaryDirectory() as d:
            root=Path(d)
            for n in ('reliability-soak-1820s-2026-11-30','reliability-full-capacity-2026-11-30'):
                p=root/'docs/experiments/results'/n;p.mkdir(parents=True)
                data=json.dumps(dict(passed=True)).encode()
                with tarfile.open(p/'collection.tar.xz','w:xz') as tf:
                    info=tarfile.TarInfo('collection/summary.json');info.size=len(data);tf.addfile(info,io.BytesIO(data))
                save(p/'archive.json',dict(sha256=sha(p/'collection.tar.xz')));save(p/'verification.json',dict(recomputation=True));save(p/'summary.json',dict(passed=True))
            self.assertEqual(len(prior_evidence(root)),2)
            save(p/'summary.json',dict(passed=False))
            with self.assertRaisesRegex(ValueError,'sidecar'):prior_evidence(root)

class StageRatioTests(unittest.TestCase):
    def test_detection_fraction_uses_each_session_bounds(self):
        s=dict(detection_seconds_interval=[.4,.6],detection_to_selection_seconds=.05,selection_to_ready_seconds=.05,ready_to_caught_seconds=.1)
        row=dict(record=dict(sessions=[dict(variant=v,success=True,stages=s) for v in (0,6)],quality_reasons=[],control_reasons=[],window_matched=True),user_updates=[dict(variant=v,status='no_new_text') for v in (0,6)],detection_reasons=['execution_fence_timeout']*2)
        q=group_summary([row])['detection_fraction']
        self.assertEqual(q['count'],2);self.assertAlmostEqual(q['p50'][0],2/3);self.assertAlmostEqual(q['p50'][1],.75)

if __name__=='__main__':unittest.main()
