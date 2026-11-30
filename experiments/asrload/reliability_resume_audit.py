"""Read-only pause diagnosis and remaining-point audit. Never launches a trial."""
import argparse
from collections import Counter
import json
from pathlib import Path
from run import save,sha


def load(p):return json.loads(p.read_text())


def remaining(schedule,ledger):
    expected={t['id']+suffix:(t['id'],baseline) for t in schedule['trials'] for suffix,baseline in (('-fault',False),('-control',True))}
    seen={}
    for row in ledger:
        name=row['name']
        if name not in expected or name in seen:raise ValueError('unknown/duplicate attempted point')
        if (row['id'],row['baseline'])!=expected[name]:raise ValueError('attempt identity mismatch')
        seen[name]=row
    pending=[dict(name=name,id=trial,baseline=baseline) for name,(trial,baseline) in expected.items() if name not in seen]
    failed=[r['name'] for r in ledger if r['state']!='finished' or r.get('driver_exit')!=0 or r.get('evidence_failures')]
    return dict(attempted=len(seen),pending=pending,pending_faults=sum(not p['baseline'] for p in pending),
                pending_controls=sum(p['baseline'] for p in pending),failed_or_uncertain_do_not_repeat=failed)


def diagnose(point):
    rows=[json.loads(s) for s in (point/'resources/samples.jsonl').read_text().splitlines()]
    bad=[]
    for i,r in enumerate(rows):
        gap=(r['elapsed_ns']-rows[i-1]['elapsed_ns'])/1e9 if i else None
        drift=abs(r['wall_ns']-rows[0]['wall_ns']-(r['elapsed_ns']-rows[0]['elapsed_ns']))/1e9
        if r['span_ns']>250_000_000 or gap is not None and gap>1 or drift>.1:
            writes=[]
            for s in r['scrapes']:
                if s.get('file'):
                    writes.append(dict(target=s['target'],start_seconds=(s['at_ns']-r['elapsed_ns'])/1e9,
                        file_mtime_relative_seconds=((point/'resources'/s['file']).stat().st_mtime_ns-r['wall_ns'])/1e9,error=s.get('error')))
            timeline=point/'client-status-timeline.json';overlap=[]
            if timeline.exists():
                events=load(timeline).get('records') or []
                overlap=[e for e in events if e['start_ns']<r['elapsed_ns']+r['span_ns'] and e['at_ns']>r['elapsed_ns']]
            bad.append(dict(sample=i,span_seconds=r['span_ns']/1e9,gap_seconds=gap,wall_monotonic_drift_seconds=drift,
                            http_files=writes,overlapping_status_requests=len(overlap)))
    return dict(invalid_samples=bad,scope='file mtime is supporting wall-clock evidence, not per-operation monotonic timing',
        conclusion='HTTP file modification timestamps are early; precise write/close completion, RSS subprocess and collector scheduling remain unresolved',
        missing_evidence=['RSS subprocess begin/end','each HTTP response/body/file-write end','collector wait completion before goroutine rescheduling'])


def audit(root):
    # Verify the original manifest without modifying or re-sealing the scene.
    for name,digest in load(root/'manifest.json').items():
        p=root/name
        if not p.resolve().is_relative_to(root.resolve()) or sha(p)!=digest:raise ValueError('measurement manifest changed: '+name)
    identity=load(root/'identity.json')
    for key,folder in (('source_sha256','source'),('tools_sha256','tools'),('binaries','bin')):
        for name,digest in identity[key].items():
            if sha(root/folder/name)!=digest:raise ValueError('frozen identity changed: '+name)
    records=load(root/'observations.json');schedule=load(root/'schedule.json');ledger=load(root/'attempts.json')
    if [r['id'] for r in records]!=[r['id'] for r in schedule['trials'][:len(records)]]:raise ValueError('sealed prefix changed')
    for r in records:
        receipt=load(root/'pairs'/(r['id']+'.json'))
        if receipt['record']!=r or sha(root/receipt['archive']['archive'])!=receipt['archive']['sha256']:raise ValueError('sealed pair changed')
    stop=load(root/'stop.json');point=root/stop['point']
    return dict(manifest_and_frozen_identity_valid=True,sealed_pairs=len(records),node_successes=sum(r['node_success'] for r in records),
                quality_passes=sum(r['service_quality_pass'] for r in records),stop=stop,
                point_audit=remaining(schedule,ledger),diagnosis=diagnose(point),
                may_resume_now=False,resume_blocker='historical cause unresolved; immutable pending-only orchestration not yet implemented',
                rules=['never repeat failed/uncertain points','keep missing controls explicit','do not overwrite old stop/manifest',
                       'unchanged measurement binaries/tools required to continue this cohort','collector changes require a separate cohort'])


def main():
    p=argparse.ArgumentParser(description=__doc__);p.add_argument('--root',type=Path,required=True);p.add_argument('--output',type=Path,required=True)
    a=p.parse_args()
    if a.output.exists():raise ValueError('audit output exists; no overwrite')
    save(a.output,audit(a.root.resolve()))
if __name__=='__main__':main()
