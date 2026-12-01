"""Preregister ONE authorized new ID; never rerun the failed pre-injection ID."""
import argparse
import os
from pathlib import Path
import shutil
import subprocess
import sys
import time

from failover_reliability import fingerprint
from reliability_continue import frozen,load,save


def extend(base,original,failed):
    old=next(t for t in base['trials'] if t['id']==failed)
    ids={t['id'] for t in base['trials']}
    candidate=next(t for t in original['trials'] if (t['fault'],t['window'])==(old['fault'],old['window']) and t['id'] not in ids)
    trial=dict(candidate,id=old['fault']+'-'+old['window']+'-reserve-001')
    if trial['id'] in ids:raise ValueError('reserve ID already present')
    result=dict(base,trials=[*base['trials'],trial],source_order=dict(base['source_order']))
    result['source_order'][trial['id']]=original['trials'].index(candidate)
    return result,trial,candidate['id']


def prepare(source,root,model):
    if root.exists():raise ValueError('destination exists')
    f=frozen(source);f.suite.verify_identity(source,model)
    for n,h in load(source/'manifest.json').items():
        if f.run.sha(source/n)!=h:raise ValueError('source scene changed')
    stop=load(source/'stop.json');failed='kill-end-034'
    if stop.get('point')!=failed+'-fault' or stop.get('reason')!='evidence failure; paused without replacement':raise ValueError('unreviewed source stop')
    path=source/(failed+'-fault')
    if load(path/'signals.json') or load(path/'run.json')['trigger_ns']!=0:raise ValueError('failed point may have injected')
    ledger=load(source/'attempts.json')
    if any(r['state']!='finished' for r in ledger):raise ValueError('unfinished attempted point')
    processes=subprocess.check_output(['/bin/ps','-axo','command='],text=True).splitlines()
    if any(line.startswith(str(source/'bin'/n)+' ') for line in processes for n in ('driver','worker')):raise ValueError('native process still live')
    base=load(source/'schedule.json');original=load(source/load(source/'rescope.json')['original_schedule'])
    schedule,trial,candidate=extend(base,original,failed)
    shutil.copytree(source,root,ignore=shutil.ignore_patterns('__pycache__'))
    history=root/'history'/('reserve-'+str(time.time_ns()));history.mkdir(parents=True)
    for n in ('schedule.json','conditions.json','summary.json','stop.json','manifest.json','current.json'):shutil.move(root/n,history/n)
    save(root/'schedule.json',schedule)
    cfg=load(history/'conditions.json');cfg.update(plan_sha256=fingerprint(schedule),planned_node_faults=160,planned_slots=161,matching_controls=161,executing_first=161);save(root/'conditions.json',cfg)
    save(root/'reserve.json',dict(authorized_extra_trials=1,target_actual_faults=160,failed_id=failed,reserve_id=trial['id'],
        base_schedule=str((history/'schedule.json').relative_to(root)),base_sha256=fingerprint(base),new_sha256=fingerprint(schedule),
        candidate_original_id=candidate,source_manifest_sha256=f.run.sha(source/'manifest.json'),
        failed_signal_sha256=f.run.sha(path/'signals.json'),failed_run_sha256=f.run.sha(path/'run.json'),
        selection='first previously unselected original trial in same stratum; new ID; appended; failed attempt retained',
        authorization='user explicitly retained failed point and authorized one preregistered new ID to reach 160 actual faults'))
    records=load(root/'observations.json');summary=f.report.summarize(schedule,records,confidence=False)
    summary['continuation_disclosure']=dict(unavailable_controls=[r['id'] for r in records if r.get('control_evidence_valid') is False],uncertain_faults=[r['id'] for r in records if r.get('outcome_uncertain')],measurement_version_unchanged=True);save(root/'summary.json',summary)
    ctl=root/'controller'/('reserve-'+str(time.time_ns()));ctl.mkdir(parents=True)
    for n in ('reliability_continue.py','reliability_reserve.py'):shutil.copy2(Path(__file__).with_name(n),ctl/n)
    save(ctl/'identity.json',dict(source=str(source),controller_sha256=f.run.sha(ctl/'reliability_continue.py'),reserve_sha256=f.run.sha(root/'reserve.json'),measurement_identity=load(root/'identity.json')))
    os.execv(sys.executable,[sys.executable,'-u',str(ctl/'reliability_continue.py'),'execute','--root',str(root),'--model-dir',str(model)])


if __name__=='__main__':
    p=argparse.ArgumentParser(description=__doc__)
    for n in ('source','root','model-dir'):p.add_argument('--'+n,type=Path,required=True)
    a=p.parse_args();prepare(a.source.resolve(),a.root.resolve(),a.model_dir.resolve())
