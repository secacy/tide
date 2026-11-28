"""Finite same-host shared-Worker screening, not a sustained capacity result."""
import argparse
import json
import os
from pathlib import Path
import shutil
import subprocess
import tarfile

from analyze import summarize
from boundary import ARCHIVE_SHA
from run import ROOT,freeze,save,sha


def classify(row):
    quality=row['sampling']['valid'] and not any(r=='memory_guard' or r.startswith(('pacing_failed:','invalid_result_measurements:')) for r in row['reasons'])
    own=all(s['response_seconds'].get('audio_partial',{}).get('p95',float('inf'))<=.1 and
            s['response_seconds'].get('audio_partial',{}).get('p99',float('inf'))<=.2 and
            s['response_seconds'].get('input_end_final',{}).get('max',float('inf'))<=.5
            for s in row['per_session'])
    return {'quality_valid':quality,'every_session_slo_passed':bool(row['per_session']) and own,
            'short_point_passed':quality and row['passed'] and bool(row['per_session']) and own}


def analyze(root):
    root=Path(root);reference=json.loads((root/'reference.json').read_text());rows=[]
    for item in json.loads((root/'attempts.json').read_text()):
        if item['state']!='returned':break
        row=summarize(root/item['point'],reference)
        rows.append({'workers':item['workers'],'point':item['point'],**row,**classify(row)})
    return rows


def main():
    parser=argparse.ArgumentParser(description=__doc__);parser.add_argument('--model-dir',type=Path,required=True);parser.add_argument('--output',type=Path,required=True);args=parser.parse_args()
    root=args.output.resolve();root.mkdir();model=args.model_dir.resolve()
    save(root/'conditions.json',{'workers':list(range(1,9)),'streams_per_model':4,'threads_per_model':2,'input_seconds':20,
         'stop':'first failed short point or invalid quality; no replacement','scope':'client+Gateway combined, independent CLI Workers, all on same host; screening only'})
    freeze(root,model);tools=root/'tools';tools.mkdir()
    for p in Path(__file__).parent.glob('*.py'):shutil.copy2(p,tools/p.name)
    archive=ROOT/'docs/experiments/results/multistream-screen-2026-11-23/collection.tar.xz'
    if sha(archive)!=ARCHIVE_SHA:raise ValueError('reference archive changed')
    with tarfile.open(archive) as tar:reference=json.load(tar.extractfile('collection/screen/reference.json'))
    save(root/'reference.json',reference);save(root/'reference-identity.json',{'archive_sha256':ARCHIVE_SHA,'member':'collection/screen/reference.json'})
    attempts=[];stop={'reason':'all_requested_short_points_passed'}
    for workers in range(1,9):
        n=workers*4;point=f'w{workers:02d}-n{n:02d}'
        item={'workers':workers,'streams':n,'point':point,'state':'running'};attempts.append(item);save(root/'attempts.json',attempts)
        env=os.environ|{'TIDE_MULTISTREAM_OUTPUT':str(root/point),'TIDE_MULTISTREAM_MODE':'shared','TIDE_MULTISTREAM_STREAMS':str(n),
            'TIDE_MULTISTREAM_WORKERS':str(workers),'TIDE_MULTISTREAM_PCM':str(root/'input.pcm'),'TIDE_SHERPA_MODEL_DIR':str(model),'TIDE_SHERPA_WORKER_BIN':str(root/'bin/worker')}
        print('running',point,flush=True)
        try:
            with (root/(point+'.log')).open('x') as log:
                p=subprocess.run([str(root/'bin/driver'),'-test.run=^TestRealMultistreamLoad$','-test.v','-test.timeout=150s'],env=env,stdout=log,stderr=subprocess.STDOUT,timeout=170)
            item.update(state='returned' if p.returncode==0 else 'failed',exit_code=p.returncode)
        except subprocess.TimeoutExpired:item.update(state='timeout',exit_code=None)
        save(root/'attempts.json',attempts)
        if item['state']!='returned':stop={'reason':'infrastructure_failure','point':point};break
        rows=analyze(root);save(root/'summary.json',rows);r=rows[-1]
        print(json.dumps({k:r[k]for k in ('point','completed','short_point_passed','quality_valid','resources')}),flush=True)
        if not r['short_point_passed']:
            stop={'reason':'short_slo_or_business_failure' if r['quality_valid'] else 'invalid_quality_or_resource_guard','point':point};break
    save(root/'stop.json',stop)
    save(root/'manifest.json',{str(p.relative_to(root)):sha(p) for p in root.rglob('*') if p.is_file() and p.name!='manifest.json'})


if __name__=='__main__':main()
