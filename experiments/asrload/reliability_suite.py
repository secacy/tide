"""Fixed 400-node schedule with paired controls, fail-closed evidence, and sealed raw pairs.

No replacement/retry of an attempted point. A paused batch can only continue at an
unattempted point after an external cause is resolved and its identity is checked.
"""
import argparse
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tarfile
import tempfile
import time

from run import freeze,save,sha
from failover_reliability import plan,fingerprint
from loaded_failover import analyze_case,manifest,canonical_ws,canonical_ref
from evaluation_analysis import stage_analysis,matched_healthy
from evaluation_run import evidence_failures
from reliability_report import effective_gap,summarize


def atomic(path,value):
    temp=path.with_suffix(path.suffix+'.tmp');save(temp,value);temp.replace(path)


def verify_identity(root,model):
    identity=json.loads((root/'identity.json').read_text())
    for key,folder in (('source_sha256','source'),('binaries','bin'),('tools_sha256','tools')):
        for name,digest in identity[key].items():
            if sha(root/folder/name)!=digest:raise ValueError('identity drift '+folder+'/'+name)
    if sha(root/'input.pcm')!=identity['input_sha256']:raise ValueError('input drift')
    if {n:sha(model/n) for n in identity['model_sha256']}!=identity['model_sha256']:raise ValueError('model drift')
    return identity


def point_plan(trial,baseline):
    name=trial['id']+('-control' if baseline else '-fault')
    return dict(name=name,workers=6,enabled=True,window=trial['window'],fault=trial['fault'],observe_commands=True,observe_pacing=True,
                evaluation=dict(trial_id=trial['id'],sessions=10,position_fraction=trial['position_fraction'],baseline=baseline))


def result_record(root,trial,fault,control):
    path=root/fault['name'];stages=fault['stages'];a=fault['analysis'];run=json.loads((path/'run.json').read_text())
    signals=json.loads((path/'signals.json').read_text());signal=next(s for s in signals if s['name'] in ('KILL','STOP'))
    rows=next(p['rows'] for p in json.loads((path/'phases.json').read_text()) if p['name']=='formal')
    cpath=root/control['name'];crun=json.loads((cpath/'run.json').read_text());marker=dict(begin_ns=crun['evaluation_marker_ns'],end_ns=crun['evaluation_marker_ns'])
    crows=next(p['rows'] for p in json.loads((cpath/'phases.json').read_text()) if p['name']=='formal')
    sessions=[]
    for v in (0,6):
        row=next(r for r in rows if r['variant']==v);c=row['client'];msgs=row['messages'] or []
        reference=json.loads((root/'references'/f'v{v:02d}-s{row["seconds"]}.json').read_text())
        success=not row.get('error') and c['Completed'] and c['CompletionAckWritten'] and c['FinalOffset']==row['seconds']*32000 and c['AppliedSeq']==len(msgs) and [canonical_ws(m) for m in msgs]==[canonical_ref(r) for r in reference['results']]
        stage=next(s for s in stages['victims'] if s['variant']==v)
        sessions.append(dict(variant=v,success=bool(success and stage.get('caught_seconds_interval') is not None),failure_code=row.get('failure_code'),error=row.get('error'),updates=effective_gap(row,signal),
                             control_updates=effective_gap(next(r for r in crows if r['variant']==v),marker),stages=stage))
    evidence=evidence_failures(fault)+evidence_failures(control)
    record=dict(id=trial['id'],fault=trial['fault'],window=trial['window'],window_matched=stages['window_matched'] and control['stages']['window_matched'],evidence_valid=not evidence,evidence_failures=evidence,
                sessions=sessions,node_success=all(s['success'] for s in sessions),service_quality_pass=a['passed'] and control['analysis']['passed'] and stages['window_matched'] and control['stages']['window_matched'],quality_reasons=a['reasons'],control_reasons=control['analysis']['reasons'])
    for key in ('detection_seconds_interval','ready_seconds_interval','caught_seconds_interval'):
        pairs=[s['stages'].get(key) for s in sessions]
        # First detected node vs all victims Ready/caught. Endpoints remain bounds.
        operation=min if key=='detection_seconds_interval' else max
        record[key]=[operation(p[i] for p in pairs) for i in (0,1)] if all(p is not None for p in pairs) else None
    try:record['healthy_comparison']=matched_healthy(root,fault['name'],control['name'])
    except ValueError as error:record['healthy_comparison_unavailable']=str(error)
    return record


def extract(archive,destination):
    destination=destination.resolve()
    with tarfile.open(archive) as tf:
        for m in tf:
            p=destination/m.name
            if not p.resolve().is_relative_to(destination) or not (m.isdir() or m.isfile()):raise ValueError('unsafe raw archive')
            if m.isdir():p.mkdir(parents=True,exist_ok=True)
            else:p.parent.mkdir(parents=True,exist_ok=True);p.write_bytes(tf.extractfile(m).read())


def verify_pair(root,record):
    trial=next(t for t in json.loads((root/'schedule.json').read_text())['trials'] if t['id']==record['id'])
    observations=[]
    for baseline in (False,True):
        name=point_plan(trial,baseline)['name'];p=root/name
        stored=json.loads((p/'assessment.json').read_text())
        if analyze_case(p)!=stored['analysis'] or stage_analysis(p)!=stored['stages']:raise ValueError('offline assessment mismatch '+name)
        observations.append(stored)
    if result_record(root,trial,*observations)!=record:raise ValueError('offline paired record mismatch')


def seal_pair(root,trial,record):
    archive=root/'pairs'/(trial['id']+'.tar.xz');archive.parent.mkdir(exist_ok=True)
    if archive.exists():raise ValueError('pair already sealed')
    # Manifest covers every raw member plus analysis, independently of the tar digest.
    names=[point_plan(trial,b)['name'] for b in (False,True)]
    files={}
    for name in names:
        for p in (root/name).rglob('*'):
            if p.is_file():files[str(p.relative_to(root))]=sha(p)
    save(root/'pair-manifest.json',files)
    with tarfile.open(archive,'w:xz',preset=3) as tf:
        for name in names:tf.add(root/name,arcname=name)
        tf.add(root/'pair-manifest.json',arcname='pair-manifest.json')
    with tempfile.TemporaryDirectory(prefix='tide-reliability-verify-') as directory:
        moved=Path(directory).resolve();extract(archive,moved)
        shutil.copy2(root/'input.pcm',moved/'input.pcm');shutil.copytree(root/'references',moved/'references');shutil.copy2(root/'schedule.json',moved/'schedule.json')
        for n,h in json.loads((moved/'pair-manifest.json').read_text()).items():
            if sha(moved/n)!=h:raise ValueError('archive raw member drift')
        verify_pair(moved,record)
    info=dict(archive=str(archive.relative_to(root)),sha256=sha(archive),bytes=archive.stat().st_size,moved_recomputation=True)
    save(root/'pairs'/(trial['id']+'.json'),dict(record=record,archive=info))
    # Only remove this runner's unmodified raw point folders after moved verification.
    for name in names:shutil.rmtree(root/name)
    (root/'pair-manifest.json').unlink()
    return info


def launch_point(root,trial,baseline,model):
    p=point_plan(trial,baseline);name=p['name'];save(root/(name+'-plan.json'),p)
    # Written before launching; any crash leaves an explicit attempted point.
    atomic(root/'current.json',dict(id=trial['id'],name=name,state='attempting',wall_ns=time.time_ns()))
    ledger_path=root/'attempts.json'
    ledger=json.loads(ledger_path.read_text()) if ledger_path.exists() else []
    if any(r['name']==name for r in ledger):raise ValueError('attempted point cannot be relaunched')
    ledger.append(dict(name=name,id=trial['id'],baseline=baseline,state='attempting',wall_ns=time.time_ns()));atomic(ledger_path,ledger)
    env=os.environ|{'TIDE_LOADED_PCM':str(root/'input.pcm'),'TIDE_SHERPA_MODEL_DIR':str(model),'TIDE_SHERPA_WORKER_BIN':str(root/'bin/worker'),
                    'TIDE_LOADED_PLAN':str(root/(name+'-plan.json')),'TIDE_LOADED_OUTPUT':str(root/name)}
    with (root/(name+'.log')).open('w') as log:
        proc=subprocess.run([str(root/'bin/driver'),'-test.run=^TestRealLoadedFailover$','-test.v','-test.timeout=9m'],env=env,stdout=log,stderr=subprocess.STDOUT,timeout=560)
    row=dict(name=name,driver_exit=proc.returncode)
    try:row.update(analysis=analyze_case(root/name),stages=stage_analysis(root/name))
    except Exception as error:row['analysis_error']=repr(error)
    if (root/name).exists():save(root/name/'assessment.json',row);shutil.copy2(root/(name+'.log'),root/name/'driver.log')
    ledger[-1].update(state='finished',driver_exit=proc.returncode,evidence_failures=evidence_failures(row));atomic(ledger_path,ledger)
    atomic(root/'current.json',dict(id=trial['id'],name=name,state='finished',result=row))
    return row


def run(root,model,limit=400):
    root.mkdir();freeze(root,model);tools=root/'tools';tools.mkdir()
    for p in Path(__file__).parent.glob('*.py'):shutil.copy2(p,tools/p.name)
    schedule=plan();save(root/'schedule.json',schedule)
    save(root/'conditions.json',dict(planned_node_faults=400,matching_controls=400,executing_first=limit,plan_sha256=fingerprint(schedule),
         gates=dict(partial_p95=.1,partial_p99=.2,tail_p95=.5,pacing_max=.05,resource_span=.25,resource_gap=1.,clock_drift=.1),
         preparation='model-free executable launch validation before references; no counted fault samples',
         stop='evidence/identity/resource/cleanup invalid pauses; ordinary recovery or SLO failure continues; no attempted point repeated',
         budget_bytes=32<<30))
    # Execute every trial and lazy analysis import from the frozen tool directory.
    # Repository edits during the many-hour batch cannot change its interpretation.
    os.execv(sys.executable,[sys.executable,'-u',str(root/'tools/reliability_suite.py'),'--prepared',str(root),'--model-dir',str(model),'--first',str(limit)])


def execute(root,model,limit):
    if Path(__file__).resolve()!=root/'tools/reliability_suite.py':raise ValueError('prepared batch must run its frozen tools')
    if (root/'attempts.json').exists() or (root/'current.json').exists():raise ValueError('batch already attempted; explicit review required, no overwrite')
    verify_identity(root,model)
    schedule=json.loads((root/'schedule.json').read_text())
    if fingerprint(schedule)!=json.loads((root/'conditions.json').read_text())['plan_sha256']:raise ValueError('schedule drift')
    rows=[]
    try:
        for binary,args in (('worker',['-help']),('driver',['-test.list=^TestRealLoadedFailover$'])):
            started=time.monotonic();p=subprocess.run([str(root/'bin'/binary),*args],capture_output=True,text=True,timeout=60)
            save(root/(binary+'-launch-preflight.json'),dict(seconds=time.monotonic()-started,exit=p.returncode,stdout=p.stdout,stderr=p.stderr))
            if p.returncode:raise RuntimeError('binary launch validation failed')
        env=os.environ|{'TIDE_LOADED_PCM':str(root/'input.pcm'),'TIDE_SHERPA_MODEL_DIR':str(model),'TIDE_SHERPA_WORKER_BIN':str(root/'bin/worker'),'TIDE_EVALUATION_REFERENCE_SESSIONS':'12','TIDE_LOADED_REFERENCES':str(root/'references')}
        with (root/'references.log').open('w') as log:subprocess.run([str(root/'bin/driver'),'-test.run=^TestLoadedFailoverReferences$','-test.v','-test.timeout=6m'],env=env,stdout=log,stderr=subprocess.STDOUT,timeout=380,check=True)
        for trial in schedule['trials'][:limit]:
            verify_identity(root,model)
            size=sum(p.stat().st_size for p in root.rglob('*') if p.is_file())
            if size>32<<30 or shutil.disk_usage(root).free<16<<30:raise RuntimeError('batch disk budget')
            observations=[]
            # Balanced alternating pair order, independent clean topology each point.
            order=(False,True) if len(rows)%2==0 else (True,False)
            for baseline in order:
                print(json.dumps(dict(id=trial['id'],baseline=baseline,state='running')),flush=True)
                result=launch_point(root,trial,baseline,model);observations.append(result)
                invalid=evidence_failures(result)
                if invalid:
                    atomic(root/'stop.json',dict(reason='evidence failure; paused without replacement',trial=trial['id'],point=result['name'],evidence_failures=invalid));return
                verify_identity(root,model)
            fault=next(r for r in observations if r['name'].endswith('-fault'));control=next(r for r in observations if r['name'].endswith('-control'))
            record=result_record(root,trial,fault,control);seal_pair(root,trial,record);rows.append(record)
            atomic(root/'observations.json',rows);atomic(root/'summary.json',summarize(schedule,rows,confidence=False))
            print(json.dumps(dict(id=trial['id'],completed=len(rows),node_success=record['node_success'],service_quality=record['service_quality_pass'])),flush=True)
        atomic(root/'summary.json',summarize(schedule,rows))
        atomic(root/'stop.json',dict(reason='fixed requested schedule completed',executed_node_faults=len(rows),formal_complete=len(rows)==400))
    except Exception as error:
        atomic(root/'stop.json',dict(reason='infrastructure or analysis exception; paused without replacement',error=repr(error),executed_pairs=len(rows)));raise
    finally:manifest(root)


def main():
    p=argparse.ArgumentParser(description=__doc__);p.add_argument('--output',type=Path);p.add_argument('--prepared',type=Path);p.add_argument('--model-dir',type=Path,required=True)
    p.add_argument('--first',type=int,default=400,help='predeclared prefix only, never a replacement schedule')
    a=p.parse_args()
    if not 1<=a.first<=400:raise ValueError('fixed schedule prefix range')
    if bool(a.output)==bool(a.prepared):raise ValueError('choose new output or frozen prepared execution')
    if a.prepared:execute(a.prepared.resolve(),a.model_dir.resolve(),a.first)
    else:run(a.output.resolve(),a.model_dir.resolve(),a.first)

if __name__=='__main__':main()
