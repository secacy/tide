"""Pending-only continuation using the ORIGINAL frozen measurement tools/binaries.

Orchestration/normalization has its own identity. Failed or uncertain attempts
are never relaunched; an unusable control stays explicitly unavailable.
"""
import argparse
import importlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import time
import types


def load(p):return json.loads(p.read_text())
def save(p,x):p.write_text(json.dumps(x,indent=2,ensure_ascii=False,allow_nan=False)+'\n')
def atomic(p,x):
    q=p.with_suffix(p.suffix+'.tmp');save(q,x);q.replace(p)


def pending(schedule,ledger):
    names=[r['name'] for r in ledger]
    if len(names)!=len(set(names)):raise ValueError('duplicate attempt')
    expected={t['id']+suffix:(t['id'],baseline) for t in schedule['trials'] for suffix,baseline in (('-fault',False),('-control',True))}
    if not set(names)<=set(expected):raise ValueError('unknown attempt')
    if any((r.get('id'),r.get('baseline'))!=expected[r['name']] for r in ledger):raise ValueError('attempt identity mismatch')
    return set(expected)-set(names)


def frozen(root):
    sys.path.insert(0,str(root/'tools'))
    return types.SimpleNamespace(suite=importlib.import_module('reliability_suite'),report=importlib.import_module('reliability_report'),
        run=importlib.import_module('run'),loaded=importlib.import_module('loaded_failover'),stages=importlib.import_module('evaluation_analysis'),gate=importlib.import_module('evaluation_run'))


def fault_only(root,trial,a,control_state,f):
    """Valid fault evidence is usable for recovery, not for a missing comparison."""
    path=root/a['name'];phases=load(path/'phases.json');formal=next(p['rows'] for p in phases if p['name']=='formal');signal=next(s for s in load(path/'signals.json') if s['name'] in ('KILL','STOP'))
    sessions=[]
    for v in (0,6):
        row=next(r for r in formal if r['variant']==v);c=row['client'];messages=row['messages'] or []
        ref=load(root/'references'/f'v{v:02d}-s{row["seconds"]}.json')
        stage=next(s for s in a['stages']['victims'] if s['variant']==v)
        ok=not row.get('error') and c['Completed'] and c['CompletionAckWritten'] and c['FinalOffset']==row['seconds']*32000 and c['AppliedSeq']==len(messages) and [f.loaded.canonical_ws(m) for m in messages]==[f.loaded.canonical_ref(r) for r in ref['results']] and stage.get('caught_seconds_interval') is not None
        sessions.append(dict(variant=v,success=bool(ok),failure_code=row.get('failure_code'),error=row.get('error'),stages=stage,
            updates=f.report.effective_gap(row,signal),control_updates=dict(status='missing',reason='original control evidence invalid; never replaced')))
    r=dict(id=trial['id'],fault=trial['fault'],window=trial['window'],window_matched=a['stages']['window_matched'],evidence_valid=True,
        evidence_failures=[],sessions=sessions,node_success=all(s['success'] for s in sessions),service_quality_pass=False,
        quality_reasons=a['analysis']['reasons'],control_reasons=['control_evidence_invalid'],control_evidence_valid=False,
        control_original_state=control_state,healthy_comparison_unavailable='original failed control; no replacement or fabricated marker')
    for k in ('detection_seconds_interval','ready_seconds_interval','caught_seconds_interval'):
        values=[s['stages'].get(k) for s in sessions];op=min if k=='detection_seconds_interval' else max
        r[k]=[op(v[i] for v in values) for i in (0,1)] if all(v is not None for v in values) else None
    return r


def uncertain(trial,reason):
    return dict(id=trial['id'],fault=trial['fault'],window=trial['window'],window_matched=False,evidence_valid=False,evidence_failures=[reason],
        sessions=[dict(variant=v,success=False,stages={},failure_code=None,updates=dict(status='missing',reason=reason)) for v in (0,6)],
        node_success=False,outcome_uncertain=True,service_quality_pass=False,quality_reasons=[reason],control_reasons=['comparison_unavailable'])


def special_seal(root,trial,record,f):
    """Seal unavailable comparisons without pretending they pass legacy verify_pair."""
    import tarfile,tempfile
    archive=root/'pairs'/(trial['id']+'.tar.xz')
    if archive.exists():raise ValueError('archive exists')
    files={}
    for mode in ('fault','control'):
        d=root/(trial['id']+'-'+mode)
        if not d.exists():d.mkdir();save(d/'orchestration-note.json',dict(raw_missing=True,never_recreated=True))
        for p in d.rglob('*'):
            if p.is_file():files[str(p.relative_to(root))]=f.run.sha(p)
    save(root/'partial-pair-manifest.json',files)
    with tarfile.open(archive,'w:xz',preset=3) as tf:
        for mode in ('fault','control'):tf.add(root/(trial['id']+'-'+mode),arcname=trial['id']+'-'+mode)
        tf.add(root/'partial-pair-manifest.json',arcname='partial-pair-manifest.json')
    with tempfile.TemporaryDirectory(prefix='tide-partial-pair-') as d:
        moved=Path(d).resolve();f.suite.extract(archive,moved)
        for name,h in load(moved/'partial-pair-manifest.json').items():
            if f.run.sha(moved/name)!=h:raise ValueError('partial raw hash changed')
        if record['evidence_valid']:
            shutil.copy2(root/'input.pcm',moved/'input.pcm');shutil.copytree(root/'references',moved/'references')
            name=trial['id']+'-fault';stored=load(moved/name/'assessment.json')
            if f.loaded.analyze_case(moved/name)!=stored['analysis'] or f.stages.stage_analysis(moved/name)!=stored['stages']:raise ValueError('fault recomputation mismatch')
            if fault_only(moved,trial,stored,record['control_original_state'],f)!=record:raise ValueError('partial normalization mismatch')
    save(root/'pairs'/(trial['id']+'.json'),dict(record=record,archive=dict(archive=str(archive.relative_to(root)),sha256=f.run.sha(archive),bytes=archive.stat().st_size,moved_recomputation=True),verification_mode='valid_fault_unavailable_control' if record['evidence_valid'] else 'uncertain_attempt_raw_hash_only'))
    (root/'partial-pair-manifest.json').unlink()


def verify_cleanup_review(source,stop,review,sha):
    """Permit an exceptional handoff only with a hash-bound, sealed scene review."""
    if review is None:raise ValueError('source exception needs cleanup review')
    note=load(review)
    if note.get('reason')!='missing_model_before_next_attempt' or note.get('source_manifest_sha256')!=sha(source/'manifest.json') or note.get('stop_sha256')!=sha(source/'stop.json'):
        raise ValueError('cleanup review does not bind this exception scene')
    if stop.get('error')!="FileNotFoundError(2, 'No such file or directory')":raise ValueError('unreviewed exception kind')
    ledger=load(source/'attempts.json');records=load(source/'observations.json')
    if any(r['state']!='finished' for r in ledger) or {r['id'] for r in ledger}!={r['id'] for r in records}:
        raise ValueError('exception scene has unfinished/unsealed attempts')


def prepare(source,root,model,cleanup_review=None):
    if root.exists():raise ValueError('continuation destination exists')
    f=frozen(source);f.suite.verify_identity(source,model)
    for n,h in load(source/'manifest.json').items():
        if f.run.sha(source/n)!=h:raise ValueError('source scene changed')
    # A timeout may orphan processes; it requires explicit cleanup review, not auto continuation.
    stop=load(source/'stop.json')
    if stop.get('error'):verify_cleanup_review(source,stop,cleanup_review,f.run.sha)
    active=subprocess.check_output(['/bin/ps','-axo','command='],text=True)
    if any(str(source/'bin'/n) in line for line in active.splitlines() for n in ('driver','worker')):raise ValueError('source experiment process still exists')
    shutil.copytree(source,root,ignore=shutil.ignore_patterns('__pycache__'))
    history=root/'history'/('resume-'+str(time.time_ns()));history.mkdir(parents=True)
    if cleanup_review is not None:shutil.copy2(cleanup_review,history/'cleanup-review.json')
    for name in ('stop.json','manifest.json','current.json'):
        if (root/name).exists():shutil.move(root/name,history/('previous-'+name))
    ctl=root/'controller'/('resume-'+str(time.time_ns()));ctl.mkdir(parents=True)
    shutil.copy2(Path(__file__),ctl/'reliability_continue.py')
    save(ctl/'identity.json',dict(source=str(source),source_manifest_sha256=f.run.sha(source/'manifest.json'),controller_sha256=f.run.sha(ctl/'reliability_continue.py'),measurement_identity=load(root/'identity.json'),semantics='original measurement programs; pending points only; unavailable controls never replaced'))
    os.execv(sys.executable,[sys.executable,'-u',str(ctl/'reliability_continue.py'),'execute','--root',str(root),'--model-dir',str(model)])


def execute(root,model):
    f=frozen(root);ctl=load(Path(__file__).resolve().parent/'identity.json')
    if f.run.sha(Path(__file__))!=ctl['controller_sha256']:raise ValueError('controller drift')
    if ctl.get('rescope_sha256') and f.run.sha(root/'rescope.json')!=ctl['rescope_sha256']:raise ValueError('rescope authorization drift')
    if ctl.get('reserve_sha256') and f.run.sha(root/'reserve.json')!=ctl['reserve_sha256']:raise ValueError('reserve authorization drift')
    if ctl.get('interruption_sha256') and f.run.sha(root/'interruption.json')!=ctl['interruption_sha256']:raise ValueError('interruption review drift')
    if (root/'stop.json').exists():raise ValueError('already stopped; preserve and create reviewed continuation')
    f.suite.verify_identity(root,model)
    schedule=load(root/'schedule.json');records=load(root/'observations.json');done={r['id'] for r in records}
    try:
        for n,args in (('worker',['-help']),('driver',['-test.list=^TestRealLoadedFailover$'])):
            subprocess.run([str(root/'bin'/n),*args],stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL,timeout=60,check=True)
        for index,trial in enumerate(schedule['trials']):
            if trial['id'] in done:continue
            available=pending(schedule,load(root/'attempts.json'))
            order_index=schedule.get('source_order',{}).get(trial['id'],index)
            for baseline in ((False,True) if order_index%2==0 else (True,False)):
                name=f.suite.point_plan(trial,baseline)['name']
                if name not in available:continue
                f.suite.verify_identity(root,model)
                if shutil.disk_usage(root).free<16<<30 or sum(p.stat().st_size for p in root.rglob('*') if p.is_file())>32<<30:raise ValueError('disk budget')
                print(json.dumps(dict(id=trial['id'],baseline=baseline,state='running_pending_only')),flush=True)
                row=f.suite.launch_point(root,trial,baseline,model)
                failures=f.gate.evidence_failures(row)
                if failures:
                    atomic(root/'stop.json',dict(reason='evidence failure; paused without replacement',trial=trial['id'],point=name,evidence_failures=failures));return
            observations={}
            for mode in ('fault','control'):
                p=root/(trial['id']+'-'+mode)/'assessment.json'
                observations[mode]=load(p) if p.exists() else dict(name=trial['id']+'-'+mode,driver_exit=None,analysis_error='attempt outcome uncertain')
            a,b=observations['fault'],observations['control']
            if f.gate.evidence_failures(a):r=uncertain(trial,'fault evidence invalid; attempted point never repeated')
            elif f.gate.evidence_failures(b):r=fault_only(root,trial,a,b,f)
            else:r=f.suite.result_record(root,trial,a,b)
            if r.get('control_evidence_valid') is False or r.get('outcome_uncertain'):special_seal(root,trial,r,f)
            else:f.suite.seal_pair(root,trial,r)
            records.append(r);done.add(trial['id']);atomic(root/'observations.json',records)
            summary=f.report.summarize(schedule,records,confidence=False)
            summary['continuation_disclosure']=dict(unavailable_controls=[r['id'] for r in records if r.get('control_evidence_valid') is False],uncertain_faults=[r['id'] for r in records if r.get('outcome_uncertain')],measurement_version_unchanged=True)
            atomic(root/'summary.json',summary)
            print(json.dumps(dict(id=trial['id'],sealed=len(records),node_success=r['node_success'],control_evidence_valid=r.get('control_evidence_valid',True))),flush=True)
        atomic(root/'stop.json',dict(reason='scheduled slots processed; injection count and missing comparisons require final audit',slots=len(records),formal_complete=False))
    except BaseException as e:
        if not (root/'stop.json').exists():atomic(root/'stop.json',dict(reason='continuation exception; preserve scene',error=repr(e)))
        raise
    finally:f.loaded.manifest(root)


def main():
    p=argparse.ArgumentParser(description=__doc__);p.add_argument('command',choices=('prepare','execute'));p.add_argument('--source',type=Path);p.add_argument('--root',type=Path,required=True);p.add_argument('--model-dir',type=Path,required=True);p.add_argument('--cleanup-review',type=Path)
    a=p.parse_args()
    if a.command=='prepare':prepare(a.source.resolve(),a.root.resolve(),a.model_dir.resolve(),a.cleanup_review)
    else:execute(a.root.resolve(),a.model_dir.resolve())
if __name__=='__main__':main()
