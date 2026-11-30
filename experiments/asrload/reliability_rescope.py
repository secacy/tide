"""Apply an authorized, outcome-independent reduction of a sealed fault schedule.

Keep the first N trials in each stratum in the ORIGINAL randomized order.
Reject the change if it would discard any attempted point. Measurement source,
binaries, input, thresholds and original trial positions are never changed.
"""
import argparse
from collections import Counter
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import time

from failover_reliability import fingerprint
from reliability_continue import frozen, load, pending, save


def reduced_schedule(original, ledger, per_stratum=20):
    if per_stratum != 20:
        raise ValueError('only the authorized 8 x 20 reduction is supported')
    counts=Counter(); trials=[]; order={}
    for i,t in enumerate(original['trials']):
        key=(t['fault'],t['window'])
        if counts[key]<per_stratum:
            trials.append(dict(t));order[t['id']]=i;counts[key]+=1
    expected={(f,w):per_stratum for f in ('kill','stop') for w in ('mid','boundary','end','resume')}
    if counts!=expected:raise ValueError('source lacks balanced strata')
    result=dict(original,trials=trials,source_order=order)
    pending(result,ledger) # Refuse exclusion of ANY attempted point, regardless of outcome.
    return result


def prepare(source,root,model):
    if root.exists():raise ValueError('destination exists')
    f=frozen(source);f.suite.verify_identity(source,model)
    for n,h in load(source/'manifest.json').items():
        if f.run.sha(source/n)!=h:raise ValueError('source scene changed: '+n)
    request=load(source/'operator-rescope-request.json')
    if request.get('authorized_total')!=160 or request.get('per_stratum')!=20:raise ValueError('missing authorization')
    rows=subprocess.check_output(['/bin/ps','-axo','command='],text=True).splitlines()
    if any(line.startswith(str(source/'bin'/n)+' ') for line in rows for n in ('driver','worker')):raise ValueError('native measurement still running')
    original=load(source/'schedule.json');ledger=load(source/'attempts.json')
    if any(r['state']!='finished' for r in ledger):raise ValueError('unfinished attempt requires review')
    schedule=reduced_schedule(original,ledger)
    records=load(source/'observations.json')
    if {r['id'] for r in records}!={r['id'] for r in ledger}:raise ValueError('unsealed attempted trial')
    shutil.copytree(source,root,ignore=shutil.ignore_patterns('__pycache__'))
    history=root/'history'/('rescope-'+str(time.time_ns()));history.mkdir(parents=True)
    for name in ('schedule.json','conditions.json','summary.json','stop.json','manifest.json','current.json'):
        shutil.move(root/name,history/name)
    save(root/'schedule.json',schedule)
    conditions=load(history/'conditions.json')
    conditions.update(planned_node_faults=160,matching_controls=160,executing_first=160,plan_sha256=fingerprint(schedule))
    save(root/'conditions.json',conditions)
    save(root/'rescope.json',dict(authorized_total=160,per_stratum=20,source=str(source),
        source_manifest_sha256=f.run.sha(source/'manifest.json'),original_schedule=str((history/'schedule.json').relative_to(root)),
        original_schedule_sha256=fingerprint(original),new_schedule_sha256=fingerprint(schedule),
        retained_attempts=len(ledger),retained_records=len(records),selection='first 20 per stratum in original randomized order; independent of outcomes',
        source_order_preserved=True,measurement_version_unchanged=True))
    summary=f.report.summarize(schedule,records,confidence=False)
    summary['continuation_disclosure']=dict(unavailable_controls=[r['id'] for r in records if r.get('control_evidence_valid') is False],
        uncertain_faults=[r['id'] for r in records if r.get('outcome_uncertain')],measurement_version_unchanged=True)
    save(root/'summary.json',summary)
    ctl=root/'controller'/('rescope-'+str(time.time_ns()));ctl.mkdir(parents=True)
    shutil.copy2(Path(__file__).with_name('reliability_continue.py'),ctl/'reliability_continue.py')
    shutil.copy2(Path(__file__),ctl/'reliability_rescope.py')
    save(ctl/'identity.json',dict(source=str(source),source_manifest_sha256=f.run.sha(source/'manifest.json'),
        controller_sha256=f.run.sha(ctl/'reliability_continue.py'),measurement_identity=load(root/'identity.json'),
        rescope_sha256=f.run.sha(root/'rescope.json'),semantics='authorized 160; same measurements; attempted points never repeated'))
    os.execv(sys.executable,[sys.executable,'-u',str(ctl/'reliability_continue.py'),'execute','--root',str(root),'--model-dir',str(model)])


if __name__=='__main__':
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--source',type=Path,required=True);p.add_argument('--root',type=Path,required=True);p.add_argument('--model-dir',type=Path,required=True)
    a=p.parse_args();prepare(a.source.resolve(),a.root.resolve(),a.model_dir.resolve())
