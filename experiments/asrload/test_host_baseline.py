import unittest
import json
from pathlib import Path
import tempfile
from host_baseline import choose,make_plan,verify_resume,verify_reused_point,sha

class HostBaselineTests(unittest.TestCase):
    def test_headroom_selection_and_quality_failure(self):
        rows=[{'streams_per_worker':s,'qualified':True,'worst_p95_seconds':p}for s,p in [(2,.05),(3,.07),(4,.09)]]
        self.assertEqual(choose(rows),3)
        rows[1]['qualified']=False
        self.assertEqual(choose(rows),2)
        for r in rows:r['qualified']=False
        self.assertIsNone(choose(rows))
    def test_plan_bounds_and_arrival_load(self):
        for workers in (1,2,8,16):
            for streams in (2,3,4):
                p=make_plan(workers,streams,True);n=workers*streams
                self.assertEqual(len(p['phases'][0]['jobs']),n)
                self.assertEqual(len(p['phases'][-2]['jobs']),n)
                self.assertEqual(p['phases'][-2]['jobs'][0]['seconds'],120)
        for w,s in [(0,2),(17,2),(2,5)]:
            with self.assertRaises(ValueError):make_plan(w,s)

    def test_resume_checks_identity_before_any_new_measurement(self):
        with tempfile.TemporaryDirectory() as d:
            root=Path(d);model=root/'model';model.mkdir()
            files=['input.pcm','bin/driver','bin/worker','source/main.go','references/20.json','model/weights']
            for name in files:
                p=root/name;p.parent.mkdir(exist_ok=True);p.write_text(name)
            identity={'input_sha256':sha(root/'input.pcm'),'binaries':{n:sha(root/'bin'/n)for n in ('driver','worker')},'source_sha256':{'main.go':sha(root/'source/main.go')},'model_sha256':{'weights':sha(model/'weights')}}
            (root/'identity.json').write_text(json.dumps(identity))
            (root/'manifest.json').write_text(json.dumps({'references/20.json':sha(root/'references/20.json')}))
            verify_resume(root,model)
            for name in files:
                p=root/name;original=p.read_bytes();p.write_bytes(b'changed')
                with self.assertRaises(ValueError,msg=name):verify_resume(root,model)
                p.write_bytes(original)
            (root/'manifest.json').write_text('{}')
            with self.assertRaises(ValueError):verify_resume(root,model)

    def test_reanalysis_refuses_partial_or_changed_point(self):
        with tempfile.TemporaryDirectory() as d:
            root=Path(d);point=root/'point';point.mkdir();(root/'references').mkdir();(point/'references').mkdir();(point/'candidate').mkdir()
            plan=make_plan(2,2)
            (point/'plan.json').write_text(json.dumps(plan))
            for p in (root/'input.pcm',point/'input.pcm',root/'references/20.json',point/'references/20.json'):p.write_text('same')
            with self.assertRaises(ValueError):verify_reused_point(point,plan,root)
            (point/'candidate/completion.json').write_text('{}');verify_reused_point(point,plan,root)
            with self.assertRaises(ValueError):verify_reused_point(point,make_plan(3,2),root)
            for p in (point/'input.pcm',point/'references/20.json'):
                p.write_text('changed')
                with self.assertRaises(ValueError):verify_reused_point(point,plan,root)
                p.write_text('same')

class DynamicResourceTests(unittest.TestCase):
    def test_resource_helper_accepts_arbitrary_worker_targets(self):
        from sustained_analysis import measurements
        targets=('worker-00','worker-01','worker-02','driver','gateway')
        raw=[{'wall_ns':i*1000000000,'elapsed_ns':i*1000000000,'span_ns':0,'scrapes':[{'target':t}for t in targets]}for i in range(4)]
        loaded=[{t:{'process_resident_memory_bytes':1048576,'process_cpu_seconds_total':i}for t in targets}for i in range(4)]
        r=measurements(raw,loaded,1,2,targets)
        self.assertTrue(r['valid']);self.assertEqual(r['resources']['workers']['rss_peak_mib'],3)
        self.assertEqual(r['resources']['workers']['cpu_core_equivalents'],3)

if __name__=='__main__':unittest.main()
