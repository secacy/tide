"""Seal continuous no-injection evidence, preserving the observed result."""
import argparse
import json
from pathlib import Path
import shutil
import subprocess
import sys
import tarfile
import tempfile
from run import save,sha
from loaded_failover import manifest
from reliability_suite import extract

VERIFY='''import hashlib,json,sys
from pathlib import Path
root=Path(__file__).resolve().parent
sys.path.insert(0,str(root/'tools'))
from reliability_soak import analyze
sha=lambda p:hashlib.sha256(p.read_bytes()).hexdigest()
for n,h in json.loads((root/'manifest.json').read_text()).items():
 p=root/n;assert p.resolve().is_relative_to(root),n;assert sha(p)==h,n
identity=json.loads((root/'identity.json').read_text())
for n,h in identity['source_sha256'].items():assert sha(root/'source'/n)==h,n
for n,h in identity['tools_sha256'].items():assert sha(root/'tools'/n)==h,n
assert sha(root/'input.pcm')==identity['input_sha256']
post=json.loads((root/'postcheck.json').read_text())
assert post['model_sha256']==identity['model_sha256']
assert post['binaries']==identity['binaries']
assert analyze(root)==json.loads((root/'summary.json').read_text())
print(json.dumps({'raw_hashes':True,'source_and_tool_identity':True,'moved_recomputation':True,'new_model_runs':0}))
'''


def seal(root,out):
    out.mkdir()
    # Never overwrite an original manifest made by the measurement runner.
    shutil.copy2(root/'manifest.json',root/'measurement-manifest.json')
    (root/'verify.py').write_text(VERIFY);manifest(root)
    subprocess.run([sys.executable,str(root/'verify.py')],check=True,env=__import__('os').environ|{'PYTHONDONTWRITEBYTECODE':'1'})
    archive=out/'collection.tar.xz'
    def keep(m):
        parts=Path(m.name).parts
        return None if '__pycache__' in parts or len(parts)>1 and parts[1]=='bin' else m
    with tarfile.open(archive,'w:xz',preset=3) as tf:tf.add(root,arcname='collection',filter=keep)
    save(out/'archive.json',dict(sha256=sha(archive),bytes=archive.stat().st_size,independent_faults=0))
    for name in ('summary.json','plan.json','identity.json','postcheck.json','driver-exit.json'):shutil.copy2(root/name,out/name)
    with tempfile.TemporaryDirectory(prefix='tide-soak-independent-') as d:
        moved=Path(d).resolve();extract(archive,moved)
        result=subprocess.check_output([sys.executable,str(moved/'collection/verify.py')],env=__import__('os').environ|{'PYTHONDONTWRITEBYTECODE':'1'})
        (out/'verification.json').write_bytes(result)


def main():
    p=argparse.ArgumentParser(description=__doc__);p.add_argument('--root',type=Path,required=True);p.add_argument('--output',type=Path,required=True)
    a=p.parse_args();seal(a.root.resolve(),a.output.resolve())
if __name__=='__main__':main()
