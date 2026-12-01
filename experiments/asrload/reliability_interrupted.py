"""Preserve a user-exit scene and continue only never-attempted points."""
import argparse
import os
from pathlib import Path
import shutil
import subprocess
import sys
import time

from reliability_continue import frozen,load,save


def mark_interrupted(ledger,current):
    result=[dict(r) for r in ledger]
    own=[r for r in result if r['name']==current['name']]
    if len(own)!=1 or own[0]['state']!='attempting' or current['state']!='attempting':raise ValueError('not a unique interrupted attempt')
    own[0].update(state='interrupted',interruption='user exited; actual injection unproven; never relaunch')
    return result


def prepare(source,root,model):
    if root.exists() or (source/'stop.json').exists():raise ValueError('destination exists or source is a different stopped case')
    f=frozen(source);f.suite.verify_identity(source,model)
    current=load(source/'current.json');ledger=load(source/'attempts.json')
    revised=mark_interrupted(ledger,current)
    processes=subprocess.check_output(['/bin/ps','-axo','command='],text=True).splitlines()
    if any(line.startswith(str(source/'bin'/n)+' ') for line in processes for n in ('driver','worker')):raise ValueError('native task still live')
    if any('python' in line and str(source/'controller') in line for line in processes):raise ValueError('controller still live')
    # No final manifest exists after a hard exit. Freeze every available byte;
    # verify prior sealed receipts and identity rather than inventing completion.
    scene={str(p.relative_to(source)):f.run.sha(p) for p in source.rglob('*') if p.is_file() and '__pycache__' not in p.parts}
    for record in load(source/'observations.json'):
        receipt=load(source/'pairs'/(record['id']+'.json'))
        if receipt['record']!=record or f.run.sha(source/receipt['archive']['archive'])!=receipt['archive']['sha256']:raise ValueError('sealed pair changed')
    shutil.copytree(source,root,ignore=shutil.ignore_patterns('__pycache__'))
    for n,h in scene.items():
        if f.run.sha(root/n)!=h:raise ValueError('scene changed while copying')
    history=root/'history'/('user-exit-'+str(time.time_ns()));history.mkdir(parents=True)
    save(history/'source-scene-manifest.json',scene)
    for n in ('current.json','attempts.json'):shutil.move(root/n,history/n)
    save(root/'attempts.json',revised)
    save(root/'interruption.json',dict(source=str(source),point=current['name'],trial=current['id'],
        cause='user confirmed application exit',source_scene_manifest=str((history/'source-scene-manifest.json').relative_to(root)),
        injection_status='unknown',raw_results_incomplete=True,attempt_will_not_repeat=True,new_reserve_authorized=False))
    ctl=root/'controller'/('user-exit-'+str(time.time_ns()));ctl.mkdir(parents=True)
    for n in ('reliability_continue.py','reliability_interrupted.py'):shutil.copy2(Path(__file__).with_name(n),ctl/n)
    save(ctl/'identity.json',dict(controller_sha256=f.run.sha(ctl/'reliability_continue.py'),measurement_identity=load(root/'identity.json'),
        interruption_sha256=f.run.sha(root/'interruption.json'),semantics='preserve interrupted raw scene; no attempted ID repeated'))
    os.execv(sys.executable,[sys.executable,'-u',str(ctl/'reliability_continue.py'),'execute','--root',str(root),'--model-dir',str(model)])


if __name__=='__main__':
    p=argparse.ArgumentParser(description=__doc__)
    for n in ('source','root','model-dir'):p.add_argument('--'+n,type=Path,required=True)
    a=p.parse_args();prepare(a.source.resolve(),a.root.resolve(),a.model_dir.resolve())
