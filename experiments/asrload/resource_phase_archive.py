"""Archive a single real collector diagnosis with its failed SLOs unchanged."""
import argparse
import json
from pathlib import Path
import shutil
import subprocess
import sys
import tarfile
import tempfile
from run import save,sha
from reliability_suite import extract

VERIFY='''import json,sys,hashlib
from pathlib import Path
root=Path(__file__).resolve().parent
sys.path.insert(0,str(root/'tools'))
from loaded_failover import analyze_case
from resource_phase_run import phase_summary
sha=lambda p:hashlib.sha256(p.read_bytes()).hexdigest()
for n,h in json.loads((root/'manifest.json').read_text()).items():
 p=root/n;assert p.resolve().is_relative_to(root);assert sha(p)==h,n
identity=json.loads((root/'identity.json').read_text())
for k,d in (('source_sha256','source'),('tools_sha256','tools')):
 for n,h in identity[k].items():assert sha(root/d/n)==h,n
post=json.loads((root/'postcheck.json').read_text());assert post['binaries']==identity['binaries'];assert post['model_sha256']==identity['model_sha256']
s=json.loads((root/'summary.json').read_text())
assert analyze_case(root/'phase-normal')==s['assessment']
assert phase_summary(root/'phase-normal/resources/operation-timings.jsonl')==s['operations']
assert not json.loads((root/'phase-normal/signals.json').read_text())
print(json.dumps({'raw_hashes':True,'source_identity':True,'moved_recomputation':True,'new_faults':0,'slo_passed':s['assessment']['passed']}))
'''

def seal(root,out):
    out.mkdir();archive=out/'collection.tar.xz'
    with tempfile.TemporaryDirectory(prefix='tide-phase-seal-') as d:
        staging=Path(d).resolve()/'collection'
        shutil.copytree(root,staging,ignore=shutil.ignore_patterns('bin','__pycache__'))
        (staging/'verify.py').write_text(VERIFY)
        with tarfile.open(archive,'w:xz',preset=3) as tf:tf.add(staging,arcname='collection')
    save(out/'archive.json',dict(sha256=sha(archive),bytes=archive.stat().st_size,new_faults=0))
    for n in ('summary.json','identity.json','plan.json','postcheck.json'):shutil.copy2(root/n,out/n)
    with tempfile.TemporaryDirectory(prefix='tide-phase-moved-') as d:
        moved=Path(d).resolve();extract(archive,moved)
        result=subprocess.check_output([sys.executable,str(moved/'collection/verify.py')],env=__import__('os').environ|{'PYTHONDONTWRITEBYTECODE':'1'})
        (out/'verification.json').write_bytes(result)

def main():
    p=argparse.ArgumentParser(description=__doc__);p.add_argument('--root',type=Path,required=True);p.add_argument('--output',type=Path,required=True)
    a=p.parse_args();seal(a.root.resolve(),a.output.resolve())
if __name__=='__main__':main()
