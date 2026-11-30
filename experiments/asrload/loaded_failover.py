"""Bounded loaded failover: preregistered gates, real signals and offline audit."""
import argparse
import hashlib
import json
import math
import os
import re
from pathlib import Path
import shutil
import subprocess

from analyze import quantiles, metrics, PCM_SHA
from run import freeze, save, sha
from worker_failover import canonical_ws, canonical_ref, canonical_rpc, signal_rows

WINDOWS=('mid','boundary','second','end','resume')
def plans():
    rows=[dict(name=f'normal-w{n}',workers=n,enabled=True,window='',fault='') for n in (6,5)]
    rows += [dict(name=f'control-mid-{f}',workers=6,enabled=False,window='mid',fault=f) for f in ('kill','stop')]
    rows += [dict(name=f'enabled-{w}-{f}',workers=6,enabled=True,window=w,fault=f) for w in WINDOWS for f in ('kill','stop')]
    return rows

def load(p):return json.loads(p.read_text())
def lines(p):return [json.loads(s) for s in p.read_text().splitlines() if s]
def worker_log_lines(path,command_mode=False,allow_killed=False):
    if not command_mode:return lines(path)
    rows=[];envelope=[]
    for line in path.read_text().splitlines():
        if not line:continue
        if line.startswith('{'):rows.append(json.loads(line))
        elif line=='=== RUN   TestLoadedCommandWorkerChild' or line=='PASS' or re.fullmatch(r'--- PASS: TestLoadedCommandWorkerChild \([0-9.]+s\)',line):envelope.append(line)
        else:raise ValueError('unknown diagnostic Worker log line')
    if allow_killed and envelope==['=== RUN   TestLoadedCommandWorkerChild']:return rows
    if len(envelope)!=3 or envelope[0]!='=== RUN   TestLoadedCommandWorkerChild' or envelope[-1]!='PASS' or not envelope[1].startswith('--- PASS:'):raise ValueError('incomplete diagnostic Worker envelope')
    return rows

def pcm_for(base,v,seconds):return ((base[v*32000:]+base[:v*32000])*math.ceil(seconds/20))[:seconds*32000]
def threshold_interval(rows,field,n,signal):
    previous=None
    for r in rows:
        if r.get('error'):continue
        if r['state']['failover'][field]>=n:
            if previous is None:return None
            return [(previous['begin_ns']-signal['end_ns'])/1e9,(r['end_ns']-signal['begin_ns'])/1e9]
        previous=r
    return None

def distribution(s):
    counts=[0]*6;seen=set()
    if s['gateway']['ActiveSessions']!=10:return False
    for b in s['bindings'] or []:
        if b['phase']!='formal' or b['terminal'] or not b['ready']:continue
        v=b['variant']
        if v not in range(10) or v in seen or ((v in (0,6)) and b['worker']!=0):return False
        seen.add(v);counts[b['worker']]+=1
    return len(seen)==10 and counts==[2,2,2,2,1,1]

def resource_summary(path,plan,signal):
    raw=lines(path/'resources/samples.jsonl');reasons=[];points=[];expected={'driver','gateway'}|{f'worker-{i:02d}' for i in range(plan['workers'])}
    if plan.get('diagnostic'):expected.add('collector')
    for r in raw:
        scrapes=r['scrapes'];point={}
        if {s['target'] for s in scrapes}!=expected or len(scrapes)!=len(expected):reasons.append('resource_targets')
        for s in scrapes:
            unavailable=s['target']=='worker-00' and signal and s['at_ns']>=signal['begin_ns']
            if s.get('error'):
                if not(unavailable and s['error']=='expected_unavailable_after_injection' and not s['file']):reasons.append('resource_scrape_error')
                continue
            if unavailable:reasons.append('source_scraped_after_injection')
            m=metrics(path/'resources'/s['file']);point[s['target']]=m
            if any(not math.isfinite(m.get(k,math.nan)) or m[k]<0 for k in ('process_resident_memory_bytes','process_cpu_seconds_total')):reasons.append('process_metrics_missing')
        points.append(point)
    gaps=[(b['elapsed_ns']-a['elapsed_ns'])/1e9 for a,b in zip(raw,raw[1:])];spans=[r['span_ns']/1e9 for r in raw]
    drift=max((abs(r['wall_ns']-raw[0]['wall_ns']-(r['elapsed_ns']-raw[0]['elapsed_ns']))/1e9 for r in raw),default=math.inf)
    if not gaps or any(not 0<x<=1 for x in gaps) or any(not 0<=x<=.25 for x in spans) or drift>.1:reasons.append('resource_timing_invalid')
    result={}
    for key in sorted(expected):
        ps=[(r,p[key]) for r,p in zip(raw,points) if key in p]
        if len(ps)<2:reasons.append('resource_window_missing');continue
        duration=(ps[-1][0]['elapsed_ns']-ps[0][0]['elapsed_ns'])/1e9;cpu=[p.get('process_cpu_seconds_total',math.nan) for _,p in ps]
        if duration<=0 or any(b<a for a,b in zip(cpu,cpu[1:])):reasons.append('resource_counter_invalid')
        result[key]={'rss_peak_mib':max(p.get('process_resident_memory_bytes',0) for _,p in ps)/2**20,'cpu_core_equivalents':(cpu[-1]-cpu[0])/duration if duration>0 else None,'window_seconds':duration}
    for r in raw:
        rss=r.get('os_worker_rss_bytes') or []
        if len(rss)!=plan['workers'] or any(v<0 and not(i==0 and signal and r['elapsed_ns']+r['span_ns']>=signal['begin_ns']) for i,v in enumerate(rss)):reasons.append('os_rss_missing')
    sum_rss=max((sum(max(0,v) for v in r.get('os_worker_rss_bytes',[])) for r in raw),default=0)
    return {'valid':not reasons,'rows':len(raw),'max_gap_seconds':max(gaps,default=None),'max_span_seconds':max(spans,default=None),'clock_drift_seconds':drift,'worker_observed_sum_rss_peak_mib':sum_rss/2**20,'processes':result},reasons

def analyze_row(row,reference,healthy,realtime,signal,caught):
    reasons=[];c=row['client'];msgs=row['messages'] or [];expected=[canonical_ref(r) for r in reference['results']]
    completed=not row.get('error') and c['Completed'] and c['CompletionAckWritten'] and c['FinalOffset']==row['seconds']*32000 and c['AppliedSeq']==len(msgs)
    actual=[canonical_ws(m) for m in msgs]
    if completed:
        if actual!=expected:reasons.append('transcript_mismatch')
    elif actual!=expected[:len(actual)]:reasons.append('failed_transcript_not_reference_prefix')
    if [int(m['seq']) for m in msgs]!=list(range(1,len(msgs)+1)):reasons.append('noncontiguous_seq')
    if row['source_closes']!=1 or completed and row['source_bytes']!=row['seconds']*32000:reasons.append('source_ownership')
    if healthy and not completed:reasons.append('required_completion')
    if reference['terminal']!='EOF' or reference.get('error'):reasons.append('invalid_reference')
    l=c['ResultLatencies'] or {};samples=l.get('samples') or [];groups={};windows={};wall_windows={};values=[]
    if l.get('results_seen')!=len(msgs) or len(samples)!=len(msgs) or len(row['arrival_ns'])!=len(msgs) or l.get('dropped_chunks') or l.get('dropped_results'):reasons.append('measurement_counts')
    for s,at in zip(samples,row['arrival_ns']):
        v=s.get('seconds')
        if s['status']!='measured' or v is None or not math.isfinite(v) or v<0:reasons.append('unmeasured_result');continue
        groups.setdefault(s['kind'],[]).append(v)
        if s['kind']=='audio_partial':
            values.append(v);windows.setdefault(str((max(1,int(s['end_offset']))-1)//640000),[]).append(v)
            if signal:
                delta=(at-signal['end_ns'])/1e9
                for name,lo,hi in [('before',-5,0),('after_0_5',0,5),('after_5_15',5,15)]:
                    if lo<=delta<hi:wall_windows.setdefault(name,[]).append(v)
                if caught and signal['begin_ns']<=at<=signal['begin_ns']+caught[1]*1e9:wall_windows.setdefault('recovery',[]).append(v)
    q={k:quantiles(v) for k,v in groups.items()};w={k:quantiles(v) for k,v in windows.items()};ww={k:quantiles(wall_windows.get(k,[])) for k in ('before','after_0_5','after_5_15','recovery')} if signal else {}
    if healthy and realtime:
        if not values or any(x['count'] and (x['p95']>.1 or x['p99']>.2) for x in [quantiles(values),*w.values(),*ww.values()]):reasons.append('partial_slo')
        if any(x['p95']>.5 for k,x in q.items() if k!='audio_partial') or row['end_to_completed_seconds'] is None or row['end_to_completed_seconds']>.5:reasons.append('flush_slo')
    exempt=signal and row['phase']=='formal' and row['variant']==0 and row.get('network_recovery',False)
    if realtime and not exempt and (row['start_lag_seconds']>.05 or c['Timings']['MaxAudioWriteLag']>50_000_000 or row['read_gap_seconds']>.25):reasons.append('pacing')
    return {'variant':row['variant'],'seconds':row['seconds'],'completed':completed,'error':row.get('error'),'updates':len(msgs),'finals':sum(m['isFinal'] for m in msgs),'response_seconds':q,'audio_windows':w,'fault_windows':ww,'max_audio_write_lag_seconds':c['Timings']['MaxAudioWriteLag']/1e9,'end_to_completed_seconds':row['end_to_completed_seconds'],'reasons':reasons}

def analyze_case(path):
    path=Path(path);run=load(path/'run.json');plan=run['plan'];evaluation=plan.get('evaluation') or {};baseline=bool(evaluation.get('baseline'));sessions=evaluation.get('sessions',10);fault=bool(plan['fault']) and not baseline;expected_capacity_failure=bool(evaluation) and sessions==12 and fault;enabled=plan['enabled'];phases=load(path/'phases.json');states=load(path/'states.json');signals=signal_rows(load(path/'signals.json'));log=load(path/'gateway/rpc.json');events=log['events'];bindings=load(path/'gateway/bindings.json');reasons=[];signal=None
    if any(r.get('error') for r in states):reasons.append('status_observation_error')
    if log['dropped'] or log.get('limit')!=65536 or log.get('max_bytes')!=64<<20:reasons.append('rpc_capture_budget')
    injections=[s for s in signals if s['name'] in ('KILL','STOP')]
    if len(injections)!=int(fault):reasons.append('signal_count')
    if injections:signal=injections[0]
    if any(s.get('error') or s['fallback'] for s in signals):reasons.append('signal_error')
    if fault and not (full_distribution(run['injection_status']) if sessions==12 else distribution(run['injection_status'])):reasons.append('initial_distribution')
    if fault and plan['fault']=='kill' and not load(path/'source-exit.json')['sigkill']:reasons.append('not_sigkill')
    if fault and plan['fault']=='stop':
        if [s['name'] for s in signals]!=['STOP','CONT'] or not 15<=((signals[-1]['begin_ns']-signal['end_ns'])/1e9)<=15.1:reasons.append('stop_duration')
    if not fault and signals:reasons.append('unexpected_signal')
    pids=run['worker_pids']+[run['gateway_pid'],run['driver_pid']]
    if len(set(pids))!=plan['workers']+2:reasons.append('process_topology')
    gate=load(path/'gateway/gate.json')
    if plan['window'] in ('boundary','end'):
        if not gate or gate.get('error') or not 0<gate['EndNS']-gate['BeginNS']<=50_000_000:reasons.append('gate_window')
    detected=threshold_interval(states,'Started',1,signal) if signal and enabled else None
    caught=threshold_interval(states,'CaughtUp',2,signal) if signal and enabled else None
    if signal and enabled:
        if expected_capacity_failure:
            if detected is None or caught is not None:reasons.append('full_pool_failure_not_observed')
        elif detected is None or caught is None:reasons.append('missing_cohort_recovery')
        elif caught[1]-detected[0]>10:reasons.append('migration_budget_not_proven')
    phase_results=[]
    for ph in phases:
        name=ph['name'];realtime=name!='probe';own=[]
        for row in ph['rows']:
            if plan['window']=='resume' and name=='formal' and row['variant']==0:row['network_recovery']=True
            healthy=name!='formal' or row['variant'] not in (0,6)
            required=healthy or (enabled and not expected_capacity_failure)
            analysis_signal=signal if signal else ({'begin_ns':run['evaluation_marker_ns'],'end_ns':run['evaluation_marker_ns']} if baseline else None)
            result=analyze_row(row,load(path.parent/f'references/v{row["variant"]:02d}-s{row["seconds"]}.json'),required and (healthy or not fault),realtime,analysis_signal if name=='formal' else None,caught)
            if required and not result['completed']:result['reasons'].append('required_completion')
            if expected_capacity_failure and name=='formal' and not healthy:
                if result['completed'] or row.get('failure_code')!='migration_exhausted':result['reasons'].append('missing_public_capacity_failure')
            resume=row['client']['ResumedConnections'];attempts=row['client']['ResumeAttempts']
            if name=='formal' and plan['window']=='resume' and row['variant']==0:
                if resume!=1:result['reasons'].append('resume_not_one')
            elif resume or attempts:result['reasons'].append('unexpected_client_resume')
            own.append(result)
        if sorted(r['variant'] for r in own)!=list(range(10 if name=='probe' and evaluation and fault else sessions)):reasons.append('phase_denominator:'+name)
        for r in own:reasons += [f'{name}/v{r["variant"]}:{e}' for e in r['reasons']]
        final=ph['final'];fo=final['failover'];expected=10 if plan['workers']==5 or fault and (enabled or name=='probe') else 12
        if final['gateway']['ActiveSessions'] or fo['ReplayBytes'] or fo['ActiveMigrations'] or final['leases']!=expected:reasons.append('phase_cleanup:'+name)
        if (fo['Started'],fo['CaughtUp'])!=((2,0) if expected_capacity_failure else ((2,2) if fault and enabled else (0,0))):reasons.append('migration_count:'+name)
        phase_results.append({'name':name,'cases':own,'final':final})
    needed={'formal','probe'} if evaluation else ({'normal-long','probe'} if not fault else {'formal','probe'})
    if not fault and plan['workers']==6 and not evaluation:needed.add('normal-mixed')
    if {p['name'] for p in phases}!=needed:reasons.append('phases_not_all_executed')
    if run['stop_reason']:reasons.append('runtime_gate:'+run['stop_reason'])
    if run['sampling_error']!='<nil>':reasons.append('sampling_runtime_error')
    # Every physical RPC is matched by an actual first chunk fingerprint; replay
    # ranges and every update are checked against the corresponding reference.
    allrpcs={}
    for e in events:allrpcs.setdefault((e['worker'],e['rpc']),[]).append(e)
    bmap={(b['worker'],b['rpc']):b for b in bindings};rpc_summary=[];fence_values=[];migrations=[];base_pcm=(path.parent/'input.pcm').read_bytes()
    if set(allrpcs)!=set(bmap):reasons.append('binding_denominator')
    rowmap={(p['name'],r['variant']):r for p in phases for r in p['rows']};rpc_by_case={}
    for key,evs in sorted(allrpcs.items()):
        b=bmap[key];v=b['variant'];phase=b['phase'];row=rowmap.get((phase,v))
        if row is None:reasons.append('unmatched_rpc');continue
        rpc_by_case.setdefault((phase,v),[]).append((b,evs));audio=pcm_for(base_pcm,v,row['seconds']);start=[e['request']['start'] for e in evs if e['kind']=='send_begin' and e.get('request',{}).get('start')];base=start[0].get('base_offset',0) if start else 0;cursor=base;ready=[e for e in evs if e.get('response',{}).get('ready')];pending={};waits=[];results=[];revision={}
        if enabled:
            if len(start)!=1 or len(ready)!=1 or start[0]['profile']!=run['profile'] or ready[0]['response']['ready'].get('profile')!=run['profile'] or ready[0]['response']['ready'].get('base_offset',0)!=base or ready[0]['response']['ready'].get('segment_bytes')!=640000 or ready[0]['response']['ready'].get('max_audio_bytes')!=19200000:reasons.append('ready_contract')
        elif start or ready:reasons.append('control_unexpected_replay')
        for e in evs:
            if e['kind']=='send_begin' and e.get('bytes',0)>0 and enabled and ready and e['at_ns']<ready[0]['at_ns']:reasons.append('audio_before_ready')
            if e['kind']=='send_end' and e.get('bytes',0)>0 and not e.get('error'):
                off=e.get('offset',0);n=e['bytes']
                if off!=cursor or e['sha256']!=hashlib.sha256(audio[off:off+n]).hexdigest():reasons.append('rpc_audio_mismatch')
                cursor+=n
            f=e.get('request',{}).get('fence')
            if e['kind']=='send_begin' and f:pending[f['id']]=(e['at_ns'],f.get('end_offset',0))
            r=e.get('response') or {}
            if r.get('fence_ack'):
                a=r['fence_ack'];old=pending.pop(a['id'],None)
                if old is None or old[1]!=a.get('end_offset',0):reasons.append('fence_pair')
                else:waits.append((e['at_ns']-old[0])/1e9)
            if r.get('segment_id'):
                results.append(r)
                if enabled:
                    seg=r['segment_id'];rev=r.get('revision',0)
                    if rev!=revision.get(seg,0)+1:reasons.append('revision_order')
                    revision[seg]=rev
        damaged=fault and phase=='formal' and b['worker']==0
        reference=load(path.parent/f'references/v{v:02d}-s{row["seconds"]}.json');expected=[canonical_ref(r) for r in reference['results'] if int(r['segment'])>base//640000];got=[canonical_rpc(r) for r in results]
        if damaged:
            if got!=expected[:len(got)]:reasons.append('source_result_prefix')
        elif got!=expected or cursor!=len(audio) or not any(e['kind']=='terminal' and e.get('error')=='EOF' for e in evs):reasons.append('rpc_complete_reference')
        if pending and not damaged:reasons.append('unpaired_healthy_fence')
        if enabled and not waits and not damaged:reasons.append('no_execution_fence')
        fence_values+=waits;rpc_summary.append({'worker':key[0],'rpc':key[1],'phase':phase,'variant':v,'base':base,'audio_bytes':cursor-base,'updates':len(results),'fence_seconds':quantiles(waits)})
    for (phase,v),calls in rpc_by_case.items():
        victim=fault and phase=='formal' and v in (0,6)
        if len(calls)!=(2 if victim and enabled and not expected_capacity_failure else 1):reasons.append('rpc_per_case')
        if victim and enabled and not expected_capacity_failure:
            initial=[(b,es) for b,es in calls if b['worker']==0];targets=[(b,es) for b,es in calls if b['worker']!=0]
            if len(initial)!=1 or len(targets)!=1:reasons.append('replacement_topology');continue
            b,es=targets[0];base=b['base'];old=[e['response'] for e in initial[0][1] if e.get('response',{}).get('segment_id') and int(e['response']['segment_id'])>base//640000];new=[e['response'] for e in es if e.get('response',{}).get('segment_id')]
            if new[:len(old)]!=old:reasons.append('replay_prefix_changed')
            if v==0 and base!={'mid':0,'boundary':0,'second':640000,'end':1280000,'resume':0}[plan['window']]:reasons.append('checkpoint_not_expected')
            frontier=max((r.get('input_anchor',{}).get('end_offset',0) for r in old),default=base);row=rowmap[(phase,v)];target_results={canonical_rpc(r) for r in new};eligible=[at for m,at in zip(row['messages'],row['arrival_ns']) if m['text'] and canonical_ws(m) in target_results and int(m['inputAnchor']['endOffset'])>frontier]
            migrations.append({'variant':v,'target_worker':b['worker'],'base':base,'old_result_frontier':frontier,'new_text_seconds_interval':[(min(eligible)-signal['end_ns'])/1e9,(min(eligible)-signal['begin_ns'])/1e9] if eligible else None,'completed_observed_by_seconds_upper':(row['finished_ns']-signal['begin_ns'])/1e9})
    if fault and enabled and not expected_capacity_failure and sorted(m['variant'] for m in migrations)!=[0,6]:reasons.append('migration_victim_denominator')
    if plan['window']=='resume':
        proxy=load(path/'proxy.json')
        if not proxy['same_identity'] or not proxy['ready_ns'] or (not evaluation and plan.get('overlap')!='controlled' and proxy['ready_ns']-proxy['cut_ns']<5e9):reasons.append('resume_identity_or_duration')
    warm=load(path/'warmup.json')
    if len(warm)!=sessions:reasons.append('warmup_denominator')
    for i,r in enumerate(warm):
        ref=load(path.parent/f'references/v{i:02d}-s20.json')
        if r['terminal']!='EOF' or [canonical_ref(x) for x in r['results']]!=[canonical_ref(x) for x in ref['results']]:reasons.append('warmup_reference')
    for i in range(plan['workers']):
        logs=worker_log_lines(path/f'worker-{i:02d}/server.log',plan.get('observe_commands',False),allow_killed=bool(i==0 and fault and plan['fault']=='kill'));closed=not(i==0 and plan['fault']=='kill' and fault)
        if sum(r.get('msg')=='model_created' for r in logs)!=1 or sum(r.get('msg')=='model_closed' for r in logs)!=int(closed):reasons.append('model_lifecycle')
        if closed:
            m=metrics(path/f'worker-{i:02d}/final-idle.prom')
            if any(m.get('tide_asr_executor_'+x)!=0 for x in ('sessions','queued_commands','running_commands','retained_sample_bytes')):reasons.append('native_not_idle')
    res,rs=resource_summary(path,plan,signal);reasons+=rs
    return {'plan':plan,'passed':not reasons,'reasons':sorted(set(reasons)),'phases':phase_results,'rpcs':rpc_summary,'fence_seconds':quantiles(fence_values),'detected_seconds_interval':detected,'all_caught_up_seconds_interval':caught,'migrations':migrations,'resources':res}


def diagnose_normal(path):
    """Facts available in the stopped normal run; no inferred per-chunk timing."""
    path=Path(path);phases=load(path/'phases.json');raw=lines(path/'resources/samples.jsonl')
    ordinary=[];per_case=[];windows=[]
    for ph in phases:
        if ph['name']!='normal-long':continue
        for row in ph['rows']:
            samples=row['client']['ResultLatencies']['samples'];values=[s['seconds'] for s in samples if s['kind']=='audio_partial' and s['status']=='measured'];ordinary+=values
            own={}
            for sample in samples:
                if sample['kind']=='audio_partial' and sample['status']=='measured':own.setdefault((max(1,int(sample['end_offset']))-1)//640000,[]).append(sample['seconds'])
            windows += [quantiles(v) for v in own.values()]
            per_case.append({'variant':row['variant'],'completed':row['client']['Completed'],'write_samples':row['client']['Timings']['AudioWriteSamples'],'max_write_lag_seconds':row['client']['Timings']['MaxAudioWriteLag']/1e9,'start_lag_seconds':row['start_lag_seconds'],'max_read_gap_seconds':row['read_gap_seconds'],'partial_seconds':quantiles(values)})
    gc={}
    for target in ('driver','gateway'):
        rows=[]
        for sample in raw:
            scrape=next(s for s in sample['scrapes'] if s['target']==target)
            if not scrape.get('error'):rows.append(metrics(path/'resources'/scrape['file']))
        if rows:
            key='go_gc_duration_seconds{quantile="1"}'
            gc[target]={'max_exported_gc_pause_seconds':max(r.get(key,0) for r in rows),'gc_count_delta':rows[-1]['go_gc_duration_seconds_count']-rows[0]['go_gc_duration_seconds_count'],'allocation_rate_mib_per_second':(rows[-1]['go_memstats_alloc_bytes_total']-rows[0]['go_memstats_alloc_bytes_total'])/((raw[-1]['elapsed_ns']-raw[0]['elapsed_ns'])/1e9)/2**20}
    return {'per_case':per_case,'pooled_ordinary_seconds':quantiles(ordinary),'worst_case_p95_seconds':max(r['partial_seconds']['p95'] for r in per_case),'worst_audio_window_p95_seconds':max(r['p95'] for r in windows),'max_audio_window_p99_seconds':max(r['p99'] for r in windows),'go_observation':gc,'limitation':'No client per-chunk planned/read/write trace was captured. Maximum scheduling lag cannot be localized to a specific chunk or causally attributed to sampling, GC, or OS scheduling. No replacement measurement.'}

def manifest(root):save(root/'manifest.json',{str(p.relative_to(root)):sha(p) for p in root.rglob('*') if p.is_file() and p.name!='manifest.json' and 'bin' not in p.relative_to(root).parts and '__pycache__' not in p.parts})
def verify(root):
    identity=load(root/'identity.json')
    for name,h in identity['source_sha256'].items():assert sha(root/'source'/name)==h,name
    for name,h in identity['tools_sha256'].items():assert sha(root/'tools'/name)==h,name
    for name,h in load(root/'manifest.json').items():assert sha(root/name)==h,name
    if (root/'offline-tools.json').exists():
        for name,h in load(root/'offline-tools.json').items():assert sha(root/'offline-tools'/name)==h,name
    assert sha(root/'input.pcm')==PCM_SHA
    results=[analyze_case(root/p['name']) for p in plans() if (root/p['name']/'run.json').exists()]
    assert results==load(root/'summary.json'),'recomputation differs'
    if (root/'normal-diagnostic.json').exists():assert diagnose_normal(root/'normal-w6')==load(root/'normal-diagnostic.json'),'normal diagnostic differs'
    return results

def main():
    p=argparse.ArgumentParser(description=__doc__);p.add_argument('--output',type=Path,required=True);p.add_argument('--model-dir',type=Path);p.add_argument('--verify',action='store_true');a=p.parse_args();root=a.output.resolve()
    if a.verify:print(json.dumps(verify(root),ensure_ascii=False));return
    if a.model_dir is None:p.error('--model-dir required')
    root.mkdir();save(root/'plans.json',plans());freeze(root,a.model_dir.resolve());tools=root/'tools';tools.mkdir()
    for f in Path(__file__).parent.glob('*.py'):shutil.copy2(f,tools/f.name)
    env=os.environ|{'TIDE_LOADED_PCM':str(root/'input.pcm'),'TIDE_SHERPA_MODEL_DIR':str(a.model_dir.resolve()),'TIDE_SHERPA_WORKER_BIN':str(root/'bin/worker')};results=[]
    try:
        print('running independent references',flush=True)
        with (root/'references.log').open('w') as log:subprocess.run([str(root/'bin/driver'),'-test.run=^TestLoadedFailoverReferences$','-test.v','-test.timeout=5m'],env=env|{'TIDE_LOADED_REFERENCES':str(root/'references')},stdout=log,stderr=subprocess.STDOUT,check=True,timeout=320)
        for plan in plans():
            name=plan['name'];save(root/(name+'-plan.json'),plan);print('running '+name,flush=True)
            with (root/(name+'.log')).open('w') as log:
                proc=subprocess.run([str(root/'bin/driver'),'-test.run=^TestRealLoadedFailover$','-test.v','-test.timeout=9m'],env=env|{'TIDE_LOADED_PLAN':str(root/(name+'-plan.json')),'TIDE_LOADED_OUTPUT':str(root/name)},stdout=log,stderr=subprocess.STDOUT,timeout=560)
            try:row=analyze_case(root/name)
            except Exception as e:row={'plan':plan,'passed':False,'analysis_error':repr(e)}
            results.append(row);save(root/'summary.json',results);print(json.dumps({'name':name,'driver_exit':proc.returncode,'passed':row['passed'],'reasons':row.get('reasons'),'analysis_error':row.get('analysis_error')},ensure_ascii=False),flush=True)
            if proc.returncode or not row['passed']:
                save(root/'stop.json',{'name':name,'driver_exit':proc.returncode,'reason':'first failed gate; no replacement','not_started':[v['name'] for v in plans()[len(results):]]});break
            if sum(f.stat().st_size for f in root.rglob('*') if f.is_file() and 'bin' not in f.parts)>8<<30:raise RuntimeError('archive output guard')
        else:save(root/'stop.json',{'reason':'fixed plan completed'})
    finally:manifest(root)



def full_distribution(s):
    if s['gateway']['ActiveSessions']!=12:return False
    seen=set();counts=[0]*6
    for b in s['bindings'] or []:
        if b['phase']!='formal' or b['terminal'] or not b['ready']:continue
        v=b['variant'];w=b['worker']
        if v not in range(12) or w not in range(6) or v in seen or w!=v%6:return False
        seen.add(v);counts[w]+=1
    return len(seen)==12 and counts==[2]*6

if __name__=='__main__':main()
