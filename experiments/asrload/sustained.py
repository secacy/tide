"""Freeze and collect same-instance candidate reuse, open arrivals and segmentation."""
import argparse
import os
from pathlib import Path
import shutil
import subprocess

from run import freeze, save, sha
from sustained_analysis import analyze


def phase(name,durations,offsets=None,realtime=True):
    offsets=offsets or [0]*len(durations)
    return {'name':name,'realtime':realtime,'jobs':[{'id':f'{name}-{i:03d}','seconds':n,'offset_seconds':at} for i,(n,at) in enumerate(zip(durations,offsets))]}


def plan(pilot=False):
    phases=[phase('warmup',[20]*8,realtime=False)]
    if pilot:phases.append(phase('pilot',[4]*8))
    else:
        phases += [phase(f'wave-{i}',[20]*8) for i in range(1,6)]
        phases += [phase('arrivals',[(20,40,20)[i%3] for i in range(40)],[4*i for i in range(40)]),phase('long',[120]*8),phase('probe',[20]*8)]
    return {'phases':phases,'idle_seconds':3 if pilot else 5,'worker_count':2,'streams_per_worker':4,
        'segment_bytes':640000,'whole_audio_bytes':3840000,'threads':2,'pilot':pilot,
        'ordinary_partial_p95_seconds':.1,'ordinary_partial_p99_seconds':.2,'each_stream_partial_p95_seconds':.1,
        'flush_p95_seconds':.5,'end_to_completed_p95_seconds':.5,'source_budget_bytes':1<<20,'source_budget_chunks':256,
        'quality':'launch/write<=50ms, read gap<=250ms; sample gap<=2s/span<=250ms/drift<=100ms; complete finite targets',
        'scope':'one finite same-instance candidate observation, no production capacity claim'}


def main():
    parser=argparse.ArgumentParser(description=__doc__);parser.add_argument('--model-dir',type=Path,required=True);parser.add_argument('--output',type=Path,required=True);parser.add_argument('--pilot',action='store_true')
    args=parser.parse_args();out=args.output.resolve();out.mkdir();model=args.model_dir.resolve()
    save(out/'plan.json',plan(args.pilot));freeze(out,model)
    tools=out/'tools';tools.mkdir()
    for p in Path(__file__).parent.glob('*.py'):shutil.copy2(p,tools/p.name)
    env=os.environ|{'TIDE_SOAK_PCM':str(out/'input.pcm'),'TIDE_SHERPA_MODEL_DIR':str(model),'TIDE_SHERPA_WORKER_BIN':str(out/'bin/worker')}
    commands=[('references','^TestRealSustainedReferences$',env|{'TIDE_SOAK_REFERENCE_OUTPUT':str(out/'references')}),
              ('candidate','^TestRealMultistreamSustained$',env|{'TIDE_SOAK_OUTPUT':str(out/'candidate'),'TIDE_SOAK_PLAN':str(out/'plan.json')})]
    for name,test,environment in commands:
        print('running '+name,flush=True)
        with (out/(name+'.log')).open('w') as log:
            result=subprocess.run([str(out/'bin/driver'),'-test.run='+test,'-test.v','-test.timeout=18m'],env=environment,stdout=log,stderr=subprocess.STDOUT,timeout=1100)
        if result.returncode:
            save(out/'failure.json',{'process':name,'exit_code':result.returncode,'no_replacement':True});raise RuntimeError(name+' failed; preserve all evidence')
    summary=analyze(out);save(out/'summary.json',summary)
    print({'passed':summary['passed'],'reasons':summary['reasons'],'phases':[(p['name'],p['passed'],p['reasons']) for p in summary['phases']]},flush=True)
    save(out/'manifest.json',{str(p.relative_to(out)):sha(p) for p in out.rglob('*') if p.is_file() and p.name!='manifest.json'})

if __name__=='__main__':main()
