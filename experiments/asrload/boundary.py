"""Repeat the preregistered 4..8 boundary and paired 8-stream deployments."""
import argparse
import json
import os
from pathlib import Path
import shutil
import subprocess
import tarfile

from analyze import summarize
from run import ROOT, freeze, save, sha

ARCHIVE_SHA='0af1fd548126e9fda7f175ba2a90595e015c8e537ea2c6d7cac7534e37cc11c8'
ORDERS=((4,5,6,7,8),(8,7,6,5,4),(6,4,8,5,7))


def jobs():
    out=[]
    for repeat,order in enumerate(ORDERS,1):
        for n in order:
            out.append({'phase':'boundary','repeat':repeat,'streams':n,'mode':'shared','workers':1,'topology':'one-model',
                        'point':f'boundary-r{repeat}-n{n:02d}'})
    for repeat,order in enumerate((('resident-8','shared-1','shared-2'),('shared-2','shared-1','resident-8')),1):
        for topology in order:
            mode='resident' if topology=='resident-8' else 'shared'
            workers={'resident-8':8,'shared-1':1,'shared-2':2}[topology]
            out.append({'phase':'deployment','repeat':repeat,'streams':8,'mode':mode,'workers':workers,'topology':topology,
                        'point':f'deployment-r{repeat}-{topology}'})
    return out


def score(root,reference,job):
    row=summarize(root/job['point'],reference)
    worst=max((s['response_seconds'].get('audio_partial',{}).get('p95',float('inf')) for s in row['per_session']),default=float('inf'))
    row.update({k:job[k] for k in ('phase','repeat','point','topology','workers')})
    row['worst_stream_partial_p95_seconds']=worst
    row['all_stream_p95_passed']=worst<=.1
    return row


def aggregate(rows):
    groups={}
    for row in rows:
        key=(row['phase'],row['topology'],row['streams'])
        groups.setdefault(key,[]).append(row)
    out=[]
    for (phase,topology,n),waves in groups.items():
        expected=3 if phase=='boundary' else 2
        p95=[r['response_seconds'].get('audio_partial',{}).get('p95') for r in waves]
        out.append({'phase':phase,'topology':topology,'streams':n,'waves':len(waves),'expected_waves':expected,
            'passing_waves':sum(r['passed'] for r in waves),
            'fair_passing_waves':sum(r['passed'] and r['all_stream_p95_passed'] for r in waves),
            'all_waves_recommended':len(waves)==expected and all(r['passed'] and r['all_stream_p95_passed'] for r in waves),
            'partial_p95_seconds_by_wave':p95,'worst_stream_p95_seconds_by_wave':[r['worst_stream_partial_p95_seconds'] for r in waves],
            'worker_rss_peak_mib_by_wave':[r['resources'].get('workers',{}).get('rss_peak_mib') for r in waves],
            'worker_cpu_core_equivalents_by_wave':[r['resources'].get('workers',{}).get('cpu_core_equivalents') for r in waves],
            'reasons_by_wave':[r['reasons'] for r in waves]})
    return out


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--model-dir',required=True,type=Path);parser.add_argument('--output',required=True,type=Path)
    args=parser.parse_args();out=args.output.resolve();out.mkdir();model=args.model_dir.resolve()
    plan=jobs()
    save(out/'conditions.json',{'jobs':plan,'input_seconds':20,'warmup':'one full fast wave; fresh Worker processes per point','threads_per_model':2,
        'primary_gate':'unchanged from screen: complete/hash/snapshots/cleanup/pacing/sampling, partial P95<=100ms/P99<=200ms, final P95<=500ms',
        'recommendation_gate':'all registered waves pass primary gate and every stream partial P95<=100ms',
        'stopping':'run all preregistered points despite SLO failures; stop on infrastructure or measurement quality failure; no replacements',
        'rss_guard_bytes':8<<30,'scope':'repeated synchronized short waves, not continuous capacity'})
    freeze(out,model)
    toolcopy=out/'tools';toolcopy.mkdir()
    for p in Path(__file__).parent.glob('*.py'):shutil.copy2(p,toolcopy/p.name)
    source=ROOT/'docs/experiments/results/multistream-screen-2026-11-23/collection.tar.xz'
    assert sha(source)==ARCHIVE_SHA,'reference archive changed'
    with tarfile.open(source) as archive:reference=json.load(archive.extractfile('collection/screen/reference.json'))
    save(out/'reference.json',reference)
    save(out/'reference-identity.json',{'archive_sha256':ARCHIVE_SHA,'member':'collection/screen/reference.json','copied_json_sha256':sha(out/'reference.json')})
    rows=[]
    for job in plan:
        name=job['point'];env=os.environ|{'TIDE_MULTISTREAM_OUTPUT':str(out/name),'TIDE_MULTISTREAM_MODE':job['mode'],
            'TIDE_MULTISTREAM_STREAMS':str(job['streams']),'TIDE_MULTISTREAM_WORKERS':str(job['workers']) if job['mode']=='shared' else '',
            'TIDE_MULTISTREAM_PCM':str(out/'input.pcm'),'TIDE_SHERPA_MODEL_DIR':str(model),'TIDE_SHERPA_WORKER_BIN':str(out/'bin/worker')}
        print('running '+name,flush=True)
        with (out/(name+'.log')).open('w') as log:
            result=subprocess.run([str(out/'bin/driver'),'-test.run=^TestRealMultistreamLoad$','-test.v','-test.timeout=150s'],env=env,stdout=log,stderr=subprocess.STDOUT,timeout=170)
        if result.returncode:
            save(out/'failure.json',{'job':job,'infrastructure_exit':result.returncode});raise RuntimeError(name+' failed; no replacement')
        row=score(out,reference,job);rows.append(row);save(out/'summary.json',rows);save(out/'aggregate.json',aggregate(rows))
        print(json.dumps({k:row[k] for k in ('point','passed','all_stream_p95_passed','worst_stream_partial_p95_seconds','reasons','response_seconds','resources')}),flush=True)
        if not row['sampling']['valid']:
            save(out/'failure.json',{'job':job,'measurement_quality_failed':True});raise RuntimeError('measurement quality failed; no replacement')
    save(out/'completed.json',{'jobs':len(rows),'no_replacement':True})
    save(out/'manifest.json',{str(p.relative_to(out)):sha(p) for p in out.rglob('*') if p.is_file() and p.name!='manifest.json'})

if __name__=='__main__':main()
