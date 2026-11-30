"""Seal fixed evaluation pilots, including failures and execution-policy deviations."""
import argparse
import hashlib
import json
from pathlib import Path
import shutil
import subprocess
import sys
import tarfile
import tempfile

from run import save,sha
from loaded_failover import manifest
from evaluation_run import evidence_failures

VERIFY = '''import hashlib,json,sys
from pathlib import Path
root=Path(__file__).resolve().parent
sys.path.insert(0,str(root/'tools'));sys.path.insert(0,str(root/'offline-tools'));sys.path.insert(0,str(root/'post-tools'))
from loaded_failover import analyze_case
from evaluation_analysis import stage_analysis,matched_healthy
sha=lambda p:hashlib.sha256(p.read_bytes()).hexdigest()
identity=json.loads((root/'identity.json').read_text())
for name,value in identity['source_sha256'].items():assert sha(root/'source'/name)==value,name
for name,value in identity['tools_sha256'].items():assert sha(root/'tools'/name)==value,name
for name,value in json.loads((root/'manifest.json').read_text()).items():
 p=root/name;assert p.resolve().is_relative_to(root),name;assert sha(p)==value,name
post=json.loads((root/'postcheck.json').read_text())
assert post['model_post_sha256']==identity['model_sha256']
assert post['binary_post_sha256']==identity['binaries']
for name,value in post['post_tools_sha256'].items():assert sha(root/'post-tools'/name)==value,name
rows=json.loads((root/'summary.json').read_text())
for row in rows:
 assert analyze_case(root/row['name'])==row['analysis'],row['name']
 assert stage_analysis(root/row['name'])==row['stages'],row['name']
assert matched_healthy(root,'pilot-resume-stop','pilot-resume-control')==json.loads((root/'matched-healthy.json').read_text())
assert rows[0]['analysis']['passed']==False
assert 'resource_timing_invalid' in rows[0]['analysis']['reasons']
print(json.dumps({'recomputation':True,'points':len(rows),'first_failure_preserved':True,'new_model_runs':0}))
'''


def seal(root,destination,model,execution_log):
    destination.mkdir()
    identity=json.loads((root/'identity.json').read_text())
    for name,value in identity['source_sha256'].items():
        if sha(root/'source'/name)!=value:raise ValueError('frozen source changed')
    models={name:sha(model/name) for name in identity['model_sha256']}
    binaries={name:sha(root/'bin'/name) for name in identity['binaries']}
    if models!=identity['model_sha256'] or binaries!=identity['binaries']:raise ValueError('model/binary identity changed')
    if not (root/'measurement-manifest.json').exists():shutil.copy2(root/'manifest.json',root/'measurement-manifest.json')
    post=root/'post-tools';post.mkdir()
    for source in Path(__file__).parent.glob('*.py'):shutil.copy2(source,post/source.name)
    save(root/'postcheck.json',dict(model_post_sha256=models,binary_post_sha256=binaries,
                                  post_tools_sha256={p.name:sha(p) for p in post.iterdir() if p.is_file()}))
    rows=json.loads((root/'summary.json').read_text());first=next((i for i,row in enumerate(rows) if evidence_failures(row)),None)
    save(root/'policy-audit.json',dict(first_evidence_failure=rows[first]['name'] if first is not None else None,
         points_started_after_evidence_failure=[r['name'] for r in rows[first+1:]] if first is not None else [],
         original_stop_preserved=True,corrected_gate_evidence_failures=evidence_failures(rows[first]) if first is not None else []))
    shutil.copy2(execution_log,root/'execution.log');(root/'verify.py').write_text(VERIFY)
    manifest(root)
    subprocess.run([sys.executable,str(root/'verify.py')],check=True,env=__import__('os').environ|{'PYTHONDONTWRITEBYTECODE':'1'})
    archive=destination/'collection.tar.xz'
    def keep(info):
        parts=Path(info.name).parts
        return None if '__pycache__' in parts or len(parts)>1 and parts[1]=='bin' else info
    with tarfile.open(archive,'w:xz',preset=6) as tf:tf.add(root,arcname='collection',filter=keep)
    save(destination/'archive.json',dict(sha256=sha(archive),bytes=archive.stat().st_size,new_independent_node_faults=2,formal_400_samples=0))
    for name in ('summary.json','plans.json','matched-healthy.json','policy-audit.json','identity.json','postcheck.json','stop.json'):
        shutil.copy2(root/name,destination/name)
    verify_moved(archive,destination)

def verify_moved(archive,destination):
    with tempfile.TemporaryDirectory(prefix='tide-pilot-independent-') as directory:
        moved=Path(directory).resolve()
        with tarfile.open(archive) as tf:
            for member in tf:
                path=moved/member.name
                if not path.resolve().is_relative_to(moved) or member.issym() or member.islnk():raise ValueError('unsafe archive member')
                if member.isdir():path.mkdir(parents=True,exist_ok=True)
                elif member.isfile():path.parent.mkdir(parents=True,exist_ok=True);path.write_bytes(tf.extractfile(member).read())
        output=subprocess.check_output([sys.executable,str(moved/'collection/verify.py')],env=__import__('os').environ|{'PYTHONDONTWRITEBYTECODE':'1'})
        (destination/'verification.json').write_bytes(output)


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--root',type=Path,required=True);p.add_argument('--output',type=Path,required=True)
    p.add_argument('--model-dir',type=Path,required=True);p.add_argument('--execution-log',type=Path,required=True)
    a=p.parse_args();seal(a.root.resolve(),a.output.resolve(),a.model_dir.resolve(),a.execution_log.resolve())


if __name__=='__main__':main()
