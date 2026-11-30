"""One preregistered real-load collector diagnosis; never a formal fault sample."""
import argparse
import json
import os
from pathlib import Path
import shutil
import subprocess
import time
from analyze import quantiles
from run import freeze,save,sha
from loaded_failover import analyze_case,manifest


def phase_summary(path):
    rows=[json.loads(s) for s in path.read_text().splitlines()];groups={};slow=[]
    for index,r in enumerate(rows):
        if len(r['tasks'])!=9:raise ValueError('diagnostic task denominator')
        latest=r['begin_ns']
        for task in r['tasks']:
            if not r['begin_ns']<=task['dispatched_ns']<=task['started_ns']<=task['finished_ns']<=r['end_ns']:raise ValueError('task timing order')
            latest=max(latest,task['finished_ns'])
            for p in task['phases']:
                if not task['started_ns']<=p['begin_ns']<=p['end_ns']<=task['finished_ns']:raise ValueError('phase timing order')
                seconds=(p['end_ns']-p['begin_ns'])/1e9;key=task['target']+'/'+p['name'];groups.setdefault(key,[]).append(seconds)
                if seconds>.25:slow.append(dict(sample=index,target=task['target'],phase=p['name'],seconds=seconds))
        if r['coordination_ns']!=r['end_ns']-latest:raise ValueError('coordination arithmetic')
    return dict(samples=len(rows),sample_span_seconds=quantiles([(r['end_ns']-r['begin_ns'])/1e9 for r in rows]),
                coordination_seconds=quantiles([r['coordination_ns']/1e9 for r in rows]),phases_seconds={k:quantiles(v) for k,v in groups.items()},
                operations_over_250ms=slow,new_faults=0,scope='independent no-fault diagnostic; per-operation durations share one monotonic clock; parallel phases are not summed')


def run(root,model,references,window='mid',position=.4):
    if window not in ('mid','boundary','end','resume') or not 0<position<1:
        raise ValueError('invalid diagnostic window/position')
    root.mkdir();freeze(root,model)
    tools=root/'tools';tools.mkdir()
    for p in Path(__file__).parent.glob('*.py'):shutil.copy2(p,tools/p.name)
    shutil.copytree(references,root/'references');save(root/'reference-origin.json',dict(path=str(references),sha256={p.name:sha(p) for p in references.iterdir() if p.is_file()}))
    plan=dict(name='phase-normal',workers=6,enabled=True,window=window,fault='stop',observe_commands=True,observe_pacing=True,resource_mode='phase-diagnostic',evaluation=dict(trial_id='phase-normal',sessions=10,position_fraction=position,baseline=True))
    save(root/'plan.json',plan)
    env=os.environ|{'TIDE_LOADED_PCM':str(root/'input.pcm'),'TIDE_SHERPA_MODEL_DIR':str(model),'TIDE_SHERPA_WORKER_BIN':str(root/'bin/worker'),'TIDE_LOADED_PLAN':str(root/'plan.json'),'TIDE_LOADED_OUTPUT':str(root/'phase-normal')}
    try:
        for name,args in (('worker',['-help']),('driver',['-test.list=^TestRealLoadedFailover$'])):
            started=time.monotonic();p=subprocess.run([str(root/'bin'/name),*args],capture_output=True,text=True,timeout=60)
            save(root/(name+'-launch.json'),dict(exit=p.returncode,seconds=time.monotonic()-started))
            if p.returncode:raise RuntimeError('binary preparation failed')
        with (root/'execution.log').open('w') as log:
            p=subprocess.run([str(root/'bin/driver'),'-test.run=^TestRealLoadedFailover$','-test.v','-test.timeout=9m'],env=env,stdout=log,stderr=subprocess.STDOUT,timeout=560)
        save(root/'driver-exit.json',dict(exit=p.returncode))
        result=dict(driver_exit=p.returncode)
        for key,fn in (('assessment',lambda:analyze_case(root/'phase-normal')),('operations',lambda:phase_summary(root/'phase-normal/resources/operation-timings.jsonl'))):
            try:result[key]=fn()
            except Exception as e:result[key+'_error']=repr(e)
        identity=json.loads((root/'identity.json').read_text());post={n:sha(model/n) for n in identity['model_sha256']}
        save(root/'postcheck.json',dict(model_sha256=post,binaries={n:sha(root/'bin'/n) for n in identity['binaries']}))
        if post!=identity['model_sha256']:raise ValueError('model drift')
        save(root/'summary.json',result);print(json.dumps(dict(driver_exit=p.returncode,assessment_passed=result.get('assessment',{}).get('passed'),operations_over_250ms=result.get('operations',{}).get('operations_over_250ms'))),flush=True)
    finally:manifest(root)


def main():
    p=argparse.ArgumentParser(description=__doc__);p.add_argument('--output',type=Path,required=True);p.add_argument('--model-dir',type=Path,required=True);p.add_argument('--references',type=Path,required=True)
    p.add_argument('--window',choices=('mid','boundary','end','resume'),default='mid');p.add_argument('--position',type=float,default=.4)
    a=p.parse_args();run(a.output.resolve(),a.model_dir.resolve(),a.references.resolve(),a.window,a.position)
if __name__=='__main__':main()
