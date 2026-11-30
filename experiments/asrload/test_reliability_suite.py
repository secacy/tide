import io
import json
from pathlib import Path
import tarfile
import tempfile
import unittest
from unittest.mock import patch
from reliability_suite import point_plan,extract,verify_identity,seal_pair
from run import save,sha

class SuiteSafetyTests(unittest.TestCase):
    def test_matched_points_preserve_random_window_and_observation(self):
        t=dict(id='stop-end-003',fault='stop',window='end',position_fraction=.372)
        a,b=point_plan(t,False),point_plan(t,True)
        self.assertNotEqual(a['name'],b['name']);self.assertEqual(a['evaluation']['position_fraction'],b['evaluation']['position_fraction'])
        self.assertEqual(a['evaluation']['trial_id'],b['evaluation']['trial_id']);self.assertTrue(a['observe_commands']);self.assertTrue(b['observe_pacing'])
    def test_unsafe_and_link_archive_members_rejected(self):
        for name,link in (('../escape',False),('symlink',True)):
            with self.subTest(name=name),tempfile.TemporaryDirectory() as d:
                root=Path(d);archive=root/'pair.tar.xz'
                with tarfile.open(archive,'w:xz') as tf:
                    m=tarfile.TarInfo(name)
                    if link:m.type=tarfile.SYMTYPE;m.linkname='../escape';tf.addfile(m)
                    else:m.size=1;tf.addfile(m,io.BytesIO(b'x'))
                out=root/'out';out.mkdir()
                with self.assertRaises(ValueError):extract(archive,out)
                self.assertFalse((root/'escape').exists())
    def test_archive_recomputation_failure_never_deletes_originals(self):
        with tempfile.TemporaryDirectory() as d:
            root=Path(d);trial=dict(id='kill-mid-000',fault='kill',window='mid',position_fraction=.5)
            for b in (False,True):
                p=root/point_plan(trial,b)['name'];p.mkdir();(p/'raw.json').write_text('retained')
            (root/'input.pcm').write_bytes(b'pcm');(root/'references').mkdir();save(root/'schedule.json',dict(trials=[trial]))
            with patch('reliability_suite.verify_pair',side_effect=ValueError('recompute mismatch')):
                with self.assertRaises(ValueError):seal_pair(root,trial,dict(id=trial['id']))
            for b in (False,True):self.assertEqual((root/point_plan(trial,b)['name']/'raw.json').read_text(),'retained')
            self.assertTrue((root/'pairs'/(trial['id']+'.tar.xz')).exists())
    def test_frozen_model_and_binary_drift_stops(self):
        with tempfile.TemporaryDirectory() as d:
            root=Path(d);model=root/'model';model.mkdir();(model/'weight').write_bytes(b'm')
            for folder in ('source','bin','tools'):(root/folder).mkdir();(root/folder/'f').write_bytes(b'fixed')
            (root/'input.pcm').write_bytes(b'pcm')
            identity=dict(source_sha256={'f':sha(root/'source/f')},binaries={'f':sha(root/'bin/f')},tools_sha256={'f':sha(root/'tools/f')},model_sha256={'weight':sha(model/'weight')},input_sha256=sha(root/'input.pcm'))
            save(root/'identity.json',identity);self.assertEqual(verify_identity(root,model),identity)
            (root/'bin/f').write_bytes(b'changed')
            with self.assertRaises(ValueError):verify_identity(root,model)
if __name__=='__main__':unittest.main()
