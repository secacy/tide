"""Freeze, run and independently verify the four preregistered real fault cases."""
import argparse
import hashlib
import json
import math
import os
from pathlib import Path
import shutil
import subprocess

from analyze import quantiles, metrics, PCM_SHA
from run import freeze, save, sha

MODES=('legacy-normal','replay-normal','replay-kill','replay-stop-cont')

def load(p):return json.loads(p.read_text())
def lines(p):return [json.loads(x) for x in p.read_text().splitlines() if x]
def signal_rows(value):
    # Go's nil slice is JSON null in a normal case. Preserve zero attempts.
    if value is None:return []
    if not isinstance(value,list):raise ValueError('signals must be a list or null')
    return value

def interval(states, field, signal):
    """Bracket a counter transition; HTTP reads and signal each have uncertainty."""
    old=None
    for r in states:
        if r.get('error'):continue
        if r['state']['failover'][field]:
            if old is None:return None
            return [max(0,(old['begin_ns']-signal['end_ns'])/1e9),
                    (r['end_ns']-signal['begin_ns'])/1e9]
        old=r
    return None

def canonical_ws(r):
    a=r.get('inputAnchor') or {}
    return (r['segmentId'],r['text'],r['isFinal'],int(a.get('endOffset',-1)),a.get('origin'))
def canonical_ref(r):return (r['segment'],r['text'],r['final'],r['end'],r['origin'])
def canonical_rpc(r):
    a=r.get('input_anchor') or {}
    return (r.get('segment_id',''),r.get('text',''),r.get('is_final',False),a.get('end_offset',-1),
            {1:'AUDIO_CHUNK',2:'SEGMENT_END',3:'INPUT_END'}.get(a.get('origin')))

def resources(path, signal):
    rows=lines(path/'resources/samples.jsonl');reasons=[];loaded=[]
    for r in rows:
        names=[s['target'] for s in r['scrapes']]
        if set(names)!={'driver','gateway','source','target'} or len(names)!=4:reasons.append('scrape_target_set')
        point={}
        for s in r['scrapes']:
            expected=s['target']=='source' and signal and s['at_ns']>=signal['begin_ns']
            if s.get('error'):
                if not(expected and s['error']=='expected_unavailable_after_injection' and not s['file']):reasons.append('scrape_failed')
                continue
            if expected:reasons.append('source_scraped_after_fault')
            m=metrics(path/'resources'/s['file']);point[s['target']]=m
            for key in ['process_resident_memory_bytes','process_cpu_seconds_total']:
                if not math.isfinite(m.get(key,math.nan)) or m[key]<0:reasons.append('missing_process_metrics')
        loaded.append(point)
    gaps=[(b['elapsed_ns']-a['elapsed_ns'])/1e9 for a,b in zip(rows,rows[1:])]
    spans=[r['span_ns']/1e9 for r in rows]
    drift=max((abs(r['wall_ns']-rows[0]['wall_ns']-(r['elapsed_ns']-rows[0]['elapsed_ns']))/1e9 for r in rows),default=math.inf)
    if not gaps or any(not 0<g<=1 for g in gaps) or any(not 0<=s<=.25 for s in spans) or drift>.1:reasons.append('sampling_timing')
    summary={}
    for key in ['driver','gateway','source','target']:
        selected=[(r,p[key]) for r,p in zip(rows,loaded) if key in p]
        if len(selected)<2:reasons.append('missing_resource_window');continue
        duration=(selected[-1][0]['elapsed_ns']-selected[0][0]['elapsed_ns'])/1e9
        cpu=[p.get('process_cpu_seconds_total',math.nan) for _,p in selected]
        if duration<=0 or any(b<a for a,b in zip(cpu,cpu[1:])):reasons.append('invalid_cpu_window')
        summary[key]={'rss_peak_mib':max(p.get('process_resident_memory_bytes',0) for _,p in selected)/2**20,
                      'cpu_core_equivalents':(cpu[-1]-cpu[0])/duration if duration>0 else None,'window_seconds':duration,
                      'goroutines_peak':max(p.get('go_goroutines',0) for _,p in selected)}
    return {'rows':len(rows),'max_gap_seconds':max(gaps,default=None),'max_span_seconds':max(spans,default=None),
            'clock_drift_seconds':drift,'valid':not reasons,'resources':summary},reasons

def analyze_case(path):
    path=Path(path);run=load(path/'run.json');mode=run['mode'];fault=mode in MODES[2:]
    clients=load(path/'clients.json');states=load(path/'states.json');signals=signal_rows(load(path/'signals.json'));log=load(path/'gateway/rpc.json');events=log['events'];reasons=[]
    fail=lambda reason:reasons.append(reason)
    if log['dropped']:fail('dropped_rpc_events')
    injected=[s for s in signals if s['name'] in ('KILL','STOP')];signal=injected[0] if len(injected)==1 else None
    if (fault and len(injected)!=1) or (not fault and signals) or any(s.get('error') or s['fallback'] for s in signals):fail('signal_contract')
    if mode=='replay-kill' and not load(path/'source-exit.json')['sigkill']:fail('not_actual_sigkill')
    if mode=='replay-stop-cont' and [s['name'] for s in signals]!=['STOP','CONT']:fail('stop_cont_order')
    if len({run[k] for k in ['source_pid','target_pid','gateway_pid','driver_pid']})!=4:fail('not_split_processes')
    normal=not fault;own=[];recovery={}
    detected=interval(states,'Started',signal) if signal else None
    caught=interval(states,'CaughtUp',signal) if signal else None
    if mode=='replay-stop-cont' and caught and len(signals)==2 and signals[1]['begin_ns']<signal['begin_ns']+caught[1]*1e9:fail('continued_before_catchup_observed')
    if fault and (not detected or not caught or caught[1]>13):fail('migration_not_observed')
    if detected and caught and caught[1]-detected[0]>10:fail('migration_budget_exceeded')
    for i,row in enumerate(clients):
        ref=load(path/f'reference-{i}.json');expected=[canonical_ref(r) for r in ref['results']];messages=row['messages'];c=row['client']
        if ref['terminal']!='EOF' or ref.get('error') or sum(r['final'] for r in ref['results'])!=2:fail(f'reference_invalid:{i}')
        if [canonical_ws(r) for r in messages]!=expected:fail(f'reference_mismatch:{i}')
        if [int(r['seq']) for r in messages]!=list(range(1,len(messages)+1)):fail(f'seq_mismatch:{i}')
        if row.get('error') or not c['Completed'] or not c['CompletionAckWritten'] or c['FinalOffset']!=960000 or c['AppliedSeq']!=len(messages) or c['ResumeAttempts'] or c['ResumedConnections']:fail(f'client_incomplete:{i}')
        if row['source_bytes']!=960000 or row['source_closes']!=1:fail(f'source_ownership:{i}')
        if c['Timings']['MaxAudioWriteLag']>50_000_000 or row['read_gap_seconds']>.25:fail(f'pacing_failed:{i}')
        lat=c['ResultLatencies'] or {};samples=lat.get('samples') or [];groups={};windows={};during=[]
        if lat.get('results_seen')!=len(messages) or len(samples)!=len(messages) or lat.get('dropped_results') or lat.get('dropped_chunks') or len(row['arrival_ns'])!=len(messages):fail(f'latency_count:{i}')
        for s,at in zip(samples,row['arrival_ns']):
            value=s.get('seconds');kind=s['kind']
            if s['status']!='measured' or value is None or not math.isfinite(value) or value<0:fail(f'latency_invalid:{i}');continue
            groups.setdefault(kind,[]).append(value)
            if kind=='audio_partial':
                windows.setdefault(int(s['end_offset'])//640000,[]).append(value)
                if signal and caught and signal['begin_ns']<=at<=signal['end_ns']+caught[1]*1e9:during.append(value)
        q={k:quantiles(v) for k,v in groups.items()};w={str(k):quantiles(v) for k,v in windows.items()}
        if normal or i==1:
            ordinary=q.get('audio_partial',{})
            if not ordinary.get('count') or ordinary['p95']>.1 or ordinary['p99']>.2 or any(x['p95']>.1 or x['p99']>.2 for x in w.values()):fail(f'healthy_or_normal_partial_slo:{i}')
            if any(v['p95']>.5 for k,v in q.items() if k!='audio_partial') or (row['end_to_completed_seconds'] or math.inf)>.5:fail(f'normal_flush_slo:{i}')
            if during and (quantiles(during)['p95']>.1 or quantiles(during)['p99']>.2):fail('healthy_recovery_window_slo')
        own.append({'id':row['id'],'completed':c['Completed'],'updates':len(messages),'finals':sum(r['isFinal'] for r in messages),
                    'response_seconds':q,'audio_window_seconds':w,'recovery_window_partial_seconds':quantiles(during),
                    'max_send_lag_seconds':c['Timings']['MaxAudioWriteLag']/1e9,'end_to_completed_seconds':row['end_to_completed_seconds']})
    # Rebuild every physical RPC's actual payload range/hash from captured Send.
    pcm=(path.parent/'input.pcm').read_bytes();audio=[(pcm*2)[:960000],((pcm[32000:]+pcm[:32000])*2)[:960000]]
    rpcs={};fence_wait=[];unpaired=[]
    for e in events:rpcs.setdefault((e['worker'],e['rpc']),[]).append(e)
    if set(rpcs)!=({(0,1),(1,1),(1,2)} if fault else {(0,1),(1,1)}):fail('rpc_topology')
    rpc_summary=[]
    for key,evs in sorted(rpcs.items()):
        migration=key==(1,2);index=0 if key[0]==0 or migration else 1;start=[e['request']['start'] for e in evs if e['kind']=='send_begin' and e.get('request',{}).get('start')];base=start[0].get('base_offset',0) if start else 0
        enabled=mode!='legacy-normal'
        ready=[e for e in evs if e.get('response',{}).get('ready')];fences={};wait=[];cursor=base;revisions={};results=[]
        if enabled:
            if len(start)!=1 or len(ready)!=1 or start[0]['profile']!=run['profile'] or ready[0]['response']['ready']['profile']!=run['profile'] or start[0].get('segment_bytes')!=640000 or ready[0]['response']['ready'].get('max_audio_bytes')!=19200000:fail(f'ready_contract:{key}')
            if ready and (ready[0]['response']['ready'].get('base_offset',0)!=base or any(e['kind']=='send_begin' and e.get('bytes',0)>0 and e['at_ns']<ready[0]['at_ns'] for e in evs)):fail(f'data_before_ready_or_bad_base:{key}')
            if migration and base!=0:fail('unexpected_migration_checkpoint')
        elif start or ready:fail('legacy_protocol_changed')
        for e in evs:
            if e['kind']=='send_end' and e.get('bytes',0)>0 and not e.get('error'):
                n=e['bytes'];offset=e.get('offset',0)
                if offset!=cursor or e['sha256']!=hashlib.sha256(audio[index][offset:offset+n]).hexdigest():fail(f'input_hash_or_range:{key}')
                cursor+=n
            f=e.get('request',{}).get('fence')
            if e['kind']=='send_begin' and f:fences[f['id']]=(e['at_ns'],f.get('end_offset',0))
            r=e.get('response') or {}
            if r.get('fence_ack'):
                ack=r['fence_ack'];sent=fences.pop(ack['id'],None)
                if sent is None or sent[1]!=ack.get('end_offset',0):fail(f'fence_pair:{key}')
                else:wait.append((e['at_ns']-sent[0])/1e9)
            if r.get('segment_id'):
                results.append(r)
                if enabled:
                    seg=r['segment_id'];rev=r.get('revision',0)
                    if rev!=revisions.get(seg,0)+1:fail(f'revision_order:{key}')
                    revisions[seg]=rev
        if enabled and not wait:fail(f'no_fence_ack:{key}')
        if fences:
            if not(fault and key==(0,1)):fail(f'unpaired_live_fence:{key}')
            unpaired.append({'worker':key[0],'rpc':key[1],'fences':len(fences)})
        if wait and max(wait)>=3:fail(f'fence_timeout_in_normal_operation:{key}')
        fence_wait+=wait
        if not(fault and key==(0,1)):
            if cursor!=960000 or [canonical_rpc(r) for r in results]!=[canonical_ref(r) for r in load(path/f'reference-{index}.json')['results']] or not any(e['kind']=='terminal' and e.get('error')=='EOF' for e in evs):fail(f'rpc_reference_or_terminal:{key}')
        if migration:
            old=[e['response'] for e in rpcs.get((0,1),[]) if e.get('response',{}).get('segment_id')];frontier=max((r.get('input_anchor',{}).get('end_offset',0) for r in old),default=0)
            target_set={canonical_rpc(r) for r in results};v=clients[0]
            eligible=[at for r,at in zip(v['messages'],v['arrival_ns']) if canonical_ws(r) in target_set and int(r['inputAnchor']['endOffset'])>frontier and r['text']]
            if not eligible:fail('no_new_effective_result')
            recovery={'detection_seconds_interval':detected,'caught_up_seconds_interval':caught,
                      'catchup_after_detection_seconds_interval':[max(0,caught[0]-detected[1]),caught[1]-detected[0]] if caught and detected else None,
                      'new_effective_result_seconds_interval':[(min(eligible)-signal['end_ns'])/1e9,(min(eligible)-signal['begin_ns'])/1e9] if eligible else None,
                      'old_result_frontier':frontier,'target_base':base,'target_total_audio_bytes':cursor-base,
                      'overlap_with_old_successful_sends_bytes':max(0,min(cursor,max((e.get('offset',0)+e.get('bytes',0) for e in rpcs[(0,1)] if e['kind']=='send_end' and not e.get('error')),default=0))-base),
                      'target_open_to_ready_seconds':(ready[0]['at_ns']-evs[0]['at_ns'])/1e9 if ready else None}
        rpc_summary.append({'worker':key[0],'rpc':key[1],'base':base,'audio_bytes':cursor-base,'updates':len(results),'fence_seconds':quantiles(wait)})
    if fault:
        source_results=[e['response'] for e in rpcs.get((0,1),[]) if e.get('response',{}).get('segment_id')]
        target_results=[e['response'] for e in rpcs.get((1,2),[]) if e.get('response',{}).get('segment_id')]
        if target_results[:len(source_results)]!=source_results:fail('replayed_revision_prefix_mismatch')
    final=run['final'];fo=final['failover']
    if run['cleanup_error']!='<nil>' or run['sampling_error']!='<nil>' or final['gateway']['ActiveSessions'] or fo['ReplayBytes'] or fo['ActiveMigrations'] or final['leases']!=(2 if fault else 4):fail('cleanup_or_quarantine')
    if (fo['Started'],fo['Attempts'],fo['CaughtUp'])!=((1,1,1) if fault else (0,0,0)):fail('migration_count')
    for i in range(2):
        eventslog=lines(path/f'worker-{i}/server.log')
        if sum(r.get('msg')=='model_created' for r in eventslog)!=1:fail(f'model_lifecycle:{i}')
        expectedclosed=not(i==0 and mode=='replay-kill')
        if sum(r.get('msg')=='model_closed' for r in eventslog)!=int(expectedclosed):fail(f'model_close:{i}')
        if expectedclosed:
            m=metrics(path/f'worker-{i}/final-idle.prom')
            if any(m.get('tide_asr_executor_'+k)!=0 for k in ['sessions','queued_commands','running_commands','retained_sample_bytes']):fail(f'native_not_idle:{i}')
    sampling,rs=resources(path,signal);reasons+=rs
    return {'mode':mode,'passed':not reasons,'reasons':sorted(set(reasons)),'clients':own,'recovery':recovery,'rpcs':rpc_summary,
            'peak_observed_replay_bytes':max((r['state']['failover']['ReplayBytes'] for r in states if not r.get('error')),default=0),
            'execution_fence_seconds':quantiles(fence_wait),'fault_interrupted_fences':unpaired,'final':final,'sampling':sampling}

def verify(out):
    identity=load(out/'identity.json')
    for name,value in identity['source_sha256'].items():assert sha(out/'source'/name)==value, name
    for name,value in identity['tools_sha256'].items():assert sha(out/'tools'/name)==value,name
    assert sha(out/'input.pcm')==PCM_SHA
    if (out/'analysis-correction.json').exists():
        for name,value in load(out/'analysis-correction.json')['tools_sha256'].items():assert sha(out/'analysis-tools'/name)==value,name
    if (out/'offline-analysis.json').exists():
        for name,value in load(out/'offline-analysis.json')['tools_sha256'].items():assert sha(out/'offline-tools'/name)==value,name
    if (out/'manifest.json').exists():
        for name,value in load(out/'manifest.json').items():assert sha(out/name)==value,name
    results=[analyze_case(out/m) for m in MODES if (out/m/'run.json').exists()]
    assert results==load(out/'summary.json'),'offline recomputation differs'
    return results

def main():
    p=argparse.ArgumentParser(description=__doc__);p.add_argument('--model-dir',type=Path);p.add_argument('--output',type=Path,required=True);p.add_argument('--verify',action='store_true');p.add_argument('--continue-collection',action='store_true',help='Reanalyze preserved cases with corrected offline tools and run only cases never started');a=p.parse_args();out=a.output.resolve()
    if a.verify:print(json.dumps(verify(out),ensure_ascii=False));return
    if a.model_dir is None:p.error('--model-dir is required for collection')
    if not a.continue_collection:out.mkdir()
    if not a.continue_collection:save(out/'conditions.json',{'modes':MODES,'source_workers':2,'slots_each':2,'seconds':30,'segment_bytes':640000,'signal_anchor_bytes':256000,'fence_interval_seconds':.5,'fence_timeout_seconds':3,'migration_budget_seconds':10,'healthy_partial_p95_seconds':.1,'healthy_partial_p99_seconds':.2,'metrics_interval_seconds':.25,'state_interval_seconds':.02,'scope':'small-topology correctness and timing observations, no recovery percentile or capacity claim'})
    if not a.continue_collection:freeze(out,a.model_dir.resolve())
    if a.continue_collection:
        identity=load(out/'identity.json')
        for name,value in identity['source_sha256'].items():assert sha(out/'source'/name)==value,name
        for name,value in identity['binaries'].items():assert sha(out/'bin'/name)==value,name
        for name,value in identity['tools_sha256'].items():assert sha(out/'tools'/name)==value,name
        for name,value in identity['model_sha256'].items():assert sha(a.model_dir.resolve()/name)==value,name
        assert sha(out/'input.pcm')==identity['input_sha256']==PCM_SHA
        assert tuple(load(out/'conditions.json')['modes'])==MODES
    tools=out/('analysis-tools' if a.continue_collection else 'tools');tools.mkdir()
    if a.continue_collection:
        shutil.copy2(out/'summary.json',out/'first-collection-summary.json');shutil.copy2(out/'stop.json',out/'first-collection-stop.json')
        save(out/'analysis-correction.json',{'reason':'Go nil empty signals encoded as null; offline analyzer now accepts no signals. No product/load changes or case replacement.','tools_sha256':{p.name:sha(p) for p in Path(__file__).parent.glob('*.py')}})
    for file in Path(__file__).parent.glob('*.py'):shutil.copy2(file,tools/file.name)
    results=[]
    for mode in MODES:
        env=os.environ|{'TIDE_FAULT_OUTPUT':str(out/mode),'TIDE_FAULT_MODE':mode,'TIDE_FAULT_PCM':str(out/'input.pcm'),'TIDE_SHERPA_MODEL_DIR':str(a.model_dir.resolve()),'TIDE_SHERPA_WORKER_BIN':str(out/'bin/worker')}
        if (out/mode).exists():
            if not a.continue_collection:raise RuntimeError('refuse to overwrite existing case')
            row=analyze_case(out/mode);results.append(row);save(out/'summary.json',results)
            if not row['passed']:raise RuntimeError('existing case still fails; do not replace')
            print('reanalyzed preserved '+mode,flush=True);continue
        print('running '+mode,flush=True)
        with (out/(mode+'.log')).open('w') as log:
            proc=subprocess.run([str(out/'bin/driver'),'-test.run=^TestRealWorkerFailover$','-test.v','-test.timeout=140s'],env=env,stdout=log,stderr=subprocess.STDOUT,timeout=155)
        if (out/mode/'run.json').exists():
            try:row=analyze_case(out/mode)
            except Exception as e:row={'mode':mode,'passed':False,'analysis_error':repr(e)}
        else:row={'mode':mode,'passed':False,'missing_run':True}
        row['driver_exit']=proc.returncode
        # Keep summary as the pure analysis result; process failures separately.
        results.append({k:v for k,v in row.items() if k!='driver_exit'});save(out/'summary.json',results)
        print(json.dumps(row,ensure_ascii=False),flush=True)
        if proc.returncode or not row['passed']:
            save(out/'stop.json',{'mode':mode,'driver_exit':proc.returncode,'reason':'first_invalid_case; preserved without replacement'});break
    else:save(out/'stop.json',{'reason':'four_fixed_cases_completed'})
    save(out/'manifest.json',{str(f.relative_to(out)):sha(f) for f in out.rglob('*') if f.is_file() and 'bin' not in f.relative_to(out).parts and f.name!='manifest.json'})

if __name__=='__main__':main()
