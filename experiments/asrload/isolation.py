"""Validate real eight-stream stop/retention and original-RPC recovery isolation."""
import argparse
import hashlib
import json
import math
import os
from pathlib import Path
import shutil
import subprocess

from analyze import metrics,quantiles,timestamp
from pacing_analysis import timeline,timeline_data
from run import freeze,save,sha
from sustained_analysis import measurements,summarize_case,TARGETS,ZERO_METRICS,BUFFER_METRICS

PHASES=('warmup','baseline','stop','resume','probe')
PERFORMANCE={'ordinary_response_slo','flush_response_slo','completion_tail_slo','pacing'}


def pcm_variant(base,variant,seconds):
    at=variant*32000%len(base);rotated=base[at:]+base[:at]
    return (rotated*((seconds*32000+len(base)-1)//len(base)))[:seconds*32000]


def match_rpc(rpc,inputs):
    n=rpc['audio_bytes']
    found=[key for key,pcm in inputs.items() if 0<n<=len(pcm) and hashlib.sha256(pcm[:n]).hexdigest()==rpc['audio_sha256']]
    if len(found)!=1:raise ValueError('ambiguous or missing RPC/input identity')
    return found[0]


def fault_windows(cases,at):
    result={}
    for name,left,right in (('before',at-5e9,at),('during',at,at+5e9),('after',at+5e9,at+15e9)):
        values=[]
        for row in cases:
            by_seq={str(a['seq']):a['at_ns'] for a in row['arrivals']}
            for s in row['client']['ResultLatencies']['samples']:
                if s['kind']=='audio_partial' and s['status']=='measured' and s['seconds'] is not None and math.isfinite(s['seconds']) and s['seconds']>=0 and left<=by_seq.get(s['seq'],-math.inf)<right:values.append(s['seconds'])
        q=quantiles(values)
        result[name]={'partial':q,'passed':bool(q['count']) and q['p95']<=.1 and q['p99']<=.2}
    return result


def stop_control_valid(ph):
    held=ph['held'];released=ph['released'];delay=(ph['reusable_ns']-ph['fault_at_ns'])/1e9
    return (held['snapshot']['ActiveSessions']==8 and held['leases']==0 and ph['held_native']==8
            and released['snapshot']['ActiveSessions']==7 and released['leases']==1 and ph['released_native']==7
            and ph['client_exited_ns']>=ph['fault_at_ns'] and 9.5<=delay<=12.5)


def proxy_control_valid(proxy):
    return (proxy['Connections']==2 and proxy['Refused']>=1 and 0<proxy['CutAt']<=proxy['ReadyAt']<=proxy['FreshResultAt']
            and 2<=(proxy['ReadyAt']-proxy['CutAt'])/1e9<=5)


def recovery_timeline(path,case):
    # Replay is legitimate, but must not replace the initial write timestamp.
    # Preserve raw evidence; only this analysis view selects first attempts.
    data=json.loads(Path(path).read_text());seen=set();records=[];replayed=0
    for event in data['records']:
        if event['kind']=='client.audio_write':
            if event['offset'] in seen:replayed+=1;continue
            seen.add(event['offset'])
        records.append(event)
    result=timeline_data(dict(data,records=records),case,True)
    result['replayed_audio_writes']=replayed
    return result


def analyze(root):
    root=Path(root);out=root/'candidate';base=(root/'input.pcm').read_bytes()
    phases=json.loads((out/'phases.json').read_text());refs={p.stem:json.loads(p.read_text()) for p in (root/'references').glob('*.json')}
    raw=[json.loads(line) for line in (out/'metrics/samples.jsonl').read_text().splitlines()]
    loaded=[{s['target']:metrics(out/'metrics'/s['file']) for s in row['scrapes'] if not s.get('error')} for row in raw]
    rpcs=[json.loads(line) for line in (out/'rpc.jsonl').read_text().splitlines()]
    reports=[];errors=[];latency_passed=True;pacing_passed=True
    if [p['name'] for p in phases]!=list(PHASES):errors.append('phase_coverage')
    expected_files=[];previous=0
    for ph in phases:
        name=ph['name'];count=9 if name=='stop' else 8;seconds=20 if name in ('warmup','probe') else 40
        rows=[json.loads((out/'cases'/f'{name}-{i:03d}.json').read_text()) for i in range(count)]
        expected_files += [f'{name}-{i:03d}.json' for i in range(count)]
        inputs={row['id']:pcm_variant(base,row['variant'],row['seconds']) for row in rows}
        problems=[];case_reports=[];mapping={};healthy=[]
        if ph['rpc_before']!=previous or ph['rpc_after']-ph['rpc_before']!=count:problems.append('rpc_count_or_interval')
        previous=ph['rpc_after']
        if ph['returned_leases']!=8 or ph['active_after_idle']!=0:problems.append('phase_cleanup')
        selected=rpcs[ph['rpc_before']:ph['rpc_after']]
        for record in selected:
            try:key=match_rpc(record['rpc'],inputs)
            except ValueError:problems.append('rpc_identity');continue
            if key in mapping:problems.append('duplicate_rpc_for_case')
            mapping[key]=record
        if set(mapping)!=set(inputs):problems.append('rpc_case_coverage')
        for index,row in enumerate(rows):
            expected_seconds=20 if index==8 else seconds
            if row['id']!=f'{name}-{index:03d}' or row['variant']!=index or row['seconds']!=expected_seconds or row['phase']!=name:problems.append('case_plan')
            ref=refs[f"{index}-{expected_seconds}"];client=row['client'];samples=(client['ResultLatencies'] or {}).get('samples',[])
            if [a['seq'] for a in row['arrivals']]!=list(range(1,len(row['messages'])+1)):problems.append('arrival_denominator')
            canceled=name=='stop' and index==0;recovering=name=='resume' and index==0
            if canceled:
                ok=row['canceled'] and not client['Completed'] and not client['CompletionAckWritten'] and row['source_closes']==1 and 0<row['source_bytes']<1280000 and row['messages']==ref[:len(row['messages'])]
                if not ok:problems.append('canceled_client_contract')
                l=client['ResultLatencies'] or {}
                trace=json.loads((out/'timeline'/(row['id']+'.json')).read_text())
                writes=[e for e in trace['records'] if e['kind']=='client.audio_write']
                if l.get('results_seen')!=len(row['messages']) or l.get('dropped_results') or l.get('dropped_chunks') or trace['dropped'] or [e['offset'] for e in writes]!=list(range(0,len(writes)*3200,3200)):problems.append('canceled_measurement_prefix')
                q={'id':row['id'],'expected_cancellation':True,'prefix_results':len(row['messages'])}
            else:
                q,_=summarize_case(row,ref)
                if set(q['reasons'])-PERFORMANCE:problems.append('case_integrity:'+row['id'])
                timing=recovery_timeline(out/'timeline'/(row['id']+'.json'),row) if recovering else timeline(out/'timeline'/(row['id']+'.json'),row,name!='warmup')
                if not timing['valid']:problems.append('timeline:'+row['id'])
                if name!='warmup' and not recovering:
                    latency_passed &= not any(r in q['reasons'] for r in PERFORMANCE-{'pacing'})
                    pacing_passed &= 'pacing' not in q['reasons']
                    for kinds in q['segment_windows'].values():
                        a=kinds.get('audio_partial',{})
                        latency_passed &= bool(a.get('count')) and a['p95']<=.1 and a['p99']<=.2
                q['expected_recovery_disturbance']=recovering
            if not canceled and row['canceled']:problems.append('unexpected_cancellation')
            if client['ResumedConnections']!=(1 if recovering else 0):problems.append('unexpected_recovery_count')
            if recovering and not 1<=client['ResumeAttempts']<=8:problems.append('recovery_budget')
            if not recovering and client['ResumeAttempts']!=0:problems.append('unrelated_retry')
            if len(samples)!=len(row['messages']) or any(s['status']!='measured' or s['seconds'] is None for s in samples):problems.append('result_measurements')
            record=mapping.get(row['id'])
            if record:
                rpc=record['rpc'];expected=[{'segment_id':r['segmentId'],'text':r.get('text',''),'final':r.get('isFinal',False),'has_progress':False} for r in ref]
                if canceled:
                    if rpc['terminal']!='Canceled' or rpc['half_closed'] or any(r['final'] for r in rpc['results']) or rpc['results']!=expected[:len(rpc['results'])]:problems.append('canceled_rpc_contract')
                elif rpc['terminal']!='EOF' or not rpc['half_closed'] or rpc['audio_bytes']!=len(inputs[row['id']]) or rpc['results']!=expected:problems.append('normal_rpc_contract')
                q['worker']=record['worker']
            case_reports.append(q)
            if 1<=index<=7 and name in ('baseline','stop','resume'):healthy.append(row)
        near=fault_windows(healthy,ph['fault_at_ns']) if healthy else {}
        if name in ('baseline','stop','resume') and not all(w['passed'] for w in near.values()):latency_passed=False
        measured=measurements(raw,loaded,timestamp(ph['planned_at']),timestamp(ph['finished_at']),TARGETS+('gateway',))
        idle=[(r,m) for r,m in zip(raw,loaded) if timestamp(ph['idle_finished_at'])-2<=r['wall_ns']/1e9<=timestamp(ph['idle_finished_at'])]
        idle_ok=len(idle)>=3 and all(r['gateway']['ActiveSessions']==0 and all(all(m.get(t,{}).get(k)==0 for k in ZERO_METRICS) for t in TARGETS[:2]) and all(m.get('gateway',{}).get(k)==0 for k in BUFFER_METRICS) for r,m in idle)
        if not idle_ok:problems.append('idle_resources')
        victim=mapping.get(f'{name}-000',{}).get('worker')
        groups={'same_model':[],'other_model':[]}
        for c in case_reports:
            if c['id'] in [r['id'] for r in healthy] and 'worker' in c:groups['same_model' if c['worker']==victim else 'other_model'].append(c['id'])
        if healthy and [len(groups[k]) for k in ('same_model','other_model')]!=[3,4]:problems.append('worker_distribution')
        if name=='stop':
            if not stop_control_valid(ph):problems.append('stop_retention_or_reuse')
            if mapping.get('stop-008',{}).get('worker')!=victim:problems.append('replacement_wrong_worker')
        if name=='resume':
            proxy=ph['proxy']
            if not proxy_control_valid(proxy):problems.append('proxy_recovery_contract')
        reports.append({'name':name,'cases':case_reports,'integrity_valid':not problems,'errors':sorted(set(problems)),
                        'healthy_groups':groups,'fault_windows':near,'measurement':measured,'idle_zero_verified':idle_ok,
                        'control':ph})
        errors += [name+':'+r for r in problems]
    if sorted(expected_files)!=sorted(p.name for p in (out/'cases').glob('*.json')):errors.append('case_file_coverage')
    completion=json.loads((out/'completion.json').read_text());guard=json.loads((out/'guard.json').read_text())
    if len(rpcs)!=41 or completion!={'archived_rpcs':41,'retained_traces':0,'active':0} or guard['memory_guard']:errors.append('final_cleanup')
    ready=json.loads((out/'gateway/ready.json').read_text());client_meta=json.loads((out/'client-meta.json').read_text());worker_meta=json.loads((out/'workers-meta.json').read_text())
    pids=[ready['pid'],client_meta['pid']]+[w['pid'] for w in worker_meta]
    if len(pids)!=4 or len(set(pids))!=4 or ready['max_sessions']!=8 or ready['streams_per_worker']!=4:errors.append('process_configuration')
    models=[]
    for i in range(2):
        events=[]
        for line in (out/f'worker-{i:02d}/server.log').read_text().splitlines():
            try:events.append(json.loads(line))
            except json.JSONDecodeError:pass
        counts={k:sum(e.get('msg')==k for e in events) for k in ('model_created','model_closed')};models.append(counts)
        if counts!={'model_created':1,'model_closed':1}:errors.append('model_lifetime')
        starts=[e for e in events if e.get('msg')=='listening']
        if len(starts)!=1 or any(e.get('max_sessions')!=4 or e.get('threads')!=2 or e.get('fuse_accept_ready') is not False for e in starts):errors.append('worker_configuration')
    quality=all(p['measurement']['valid'] for p in reports)
    return {'integrity_valid':not errors,'errors':sorted(set(errors)),'healthy_latency_slo_passed':bool(latency_passed),'healthy_pacing_passed':bool(pacing_passed),
            'sampling_valid':quality,'passed':not errors and latency_passed and pacing_passed and quality,'models':models,'process_pids':pids,'phases':reports,
            'scope':'one ordered real-model isolation observation; client stop retains RPC until recovery expiry; recovery target timing is kept separate from healthy peers'}


def main():
    parser=argparse.ArgumentParser(description=__doc__);parser.add_argument('--model-dir',type=Path,required=True);parser.add_argument('--output',type=Path,required=True);args=parser.parse_args()
    root=args.output.resolve();root.mkdir();freeze(root,args.model_dir.resolve());tools=root/'tools';tools.mkdir()
    for p in Path(__file__).parent.glob('*.py'):shutil.copy2(p,tools/p.name)
    save(root/'plan.json',{'streams_per_worker':4,'order':list(PHASES),'stop_after_offset':160000,'outage_seconds':2,'resume_window_seconds':10,'no_replacement':True})
    base=(root/'input.pcm').read_bytes();assert len({hashlib.sha256(pcm_variant(base,i,40)[:3200]).hexdigest() for i in range(9)})==9
    env=os.environ|{'TIDE_SOAK_PCM':str(root/'input.pcm'),'TIDE_SHERPA_MODEL_DIR':str(args.model_dir.resolve()),'TIDE_SHERPA_WORKER_BIN':str(root/'bin/worker'),'TIDE_SOAK_PLAN':str(root/'plan.json')}
    for name,test,extra in (('references','TestRealIsolationReferences',{'TIDE_ISOLATION_REFERENCES':str(root/'references')}),('candidate','TestRealMultistreamIsolation',{'TIDE_ISOLATION_OUT':str(root/'candidate')})):
        print('running '+name,flush=True)
        with (root/(name+'.log')).open('w') as log:
            result=subprocess.run([str(root/'bin/driver'),'-test.run=^'+test+'$','-test.v','-test.timeout=6m'],env=env|extra,stdout=log,stderr=subprocess.STDOUT,timeout=380)
        if result.returncode:save(root/'failure.json',{'process':name,'exit_code':result.returncode});raise RuntimeError('preserve failed run: '+name)
    p=analyze(root);save(root/'summary.json',p);save(root/'manifest.json',{str(p.relative_to(root)):sha(p) for p in root.rglob('*') if p.is_file() and p.name!='manifest.json'})
    print({k:p[k] for k in ('integrity_valid','errors','healthy_latency_slo_passed','healthy_pacing_passed','sampling_valid','passed')},flush=True)


if __name__=='__main__':main()
