"""Freeze, run and independently analyze bounded continuous voice/silence sessions."""
import argparse
import hashlib
import json
import math
import os
from pathlib import Path
import shutil
import subprocess
import time

from analyze import quantiles,metrics
from run import freeze,save,sha
from loaded_failover import manifest,worker_log_lines

SEGMENT=640000
PATTERN='voice9-alternating-silence6-of15-v1'


def silence(segment,variant):
    phase=segment%15
    return 9<=phase<12 and variant%2==0 or phase>=12 and variant%2==1


def pcm_digest(base,variant,offset,count):
    h=hashlib.sha256();end=offset+count
    while offset<end:
        n=min(3200,end-offset,SEGMENT-offset%SEGMENT)
        if silence(offset//SEGMENT,variant):data=bytes(n)
        else:
            start=(offset+variant*32000)%len(base)
            data=base[start:min(start+n,len(base))]+base[:max(0,start+n-len(base))]
        h.update(data);offset+=n
    return h.hexdigest()


def expected_updates(refs,variant,segments):
    for segment in range(segments):
        reference=refs['silence'] if silence(segment,variant) else refs[variant]
        for r in reference:
            yield (str(segment+1),r['text'],r['final'],segment*SEGMENT+r['end'],r['origin'])


def canonical(m):
    a=m.get('inputAnchor') or {}
    return (m['segmentId'],m['text'],m['isFinal'],int(a.get('endOffset',-1)),a.get('origin'))


def parse_metrics(data):
    return {line.split()[0]:float(line.split()[1]) for line in data.splitlines() if line and not line.startswith('#')}


def analyze(root):
    root=Path(root);point=root/'candidate';run=json.loads((point/'run.json').read_text())
    seconds=run['seconds'];base=(root/'input.pcm').read_bytes();total=seconds*32000;reasons=[];refs={}
    if run['pattern']!=PATTERN or seconds<60 or seconds>1820 or seconds%20:raise ValueError('wrong long evaluation contract')
    for v in range(10):
        r=json.loads((point/'references'/f'voice-{v:02d}.json').read_text())
        if r['terminal']!='EOF' or r.get('error') or r['input_bytes']!=SEGMENT:raise ValueError('invalid voiced reference')
        refs[v]=r['results']
    for v in range(6):
        r=json.loads((point/'references'/f'silence-{v:02d}.json').read_text())
        if r['terminal']!='EOF' or r.get('error') or r['input_bytes']!=SEGMENT:raise ValueError('invalid silent reference')
        if 'silence' in refs and [(a['segment'],a['text'],a['final'],a['end'],a['origin']) for a in refs['silence']]!=[(a['segment'],a['text'],a['final'],a['end'],a['origin']) for a in r['results']]:raise ValueError('silent reference mismatch')
        refs['silence']=r['results']
    clients=json.loads((point/'clients.json').read_text());cases=[]
    if sorted(r['variant'] for r in clients)!=list(range(10)):raise ValueError('long client denominator')
    for row in clients:
        v=row['variant'];result=row['client'];messages=row['messages'];samples=(result['ResultLatencies'] or {}).get('samples') or []
        completed=not row.get('error') and result['Completed'] and result['CompletionAckWritten'] and result['FinalOffset']==total
        if not completed:reasons.append(f'incomplete:{v}')
        if not 0<=row['source_bytes']<=total:raise ValueError('source byte budget')
        if row['source_bytes']!=total or row['source_sha256']!=pcm_digest(base,v,0,row['source_bytes']) or row['source_closes']!=1:reasons.append(f'source:{v}')
        if [canonical(m) for m in messages]!=list(expected_updates(refs,v,seconds//20)):reasons.append(f'transcript:{v}')
        if [int(m['seq']) for m in messages]!=list(range(1,len(messages)+1)) or result['AppliedSeq']!=len(messages):reasons.append(f'sequence:{v}')
        measured=result['ResultLatencies'] or {}
        if row['observation_drops'] or measured.get('dropped_chunks') or measured.get('dropped_results') or measured.get('results_seen')!=len(messages) or len(samples)!=len(messages):reasons.append(f'measurement_budget:{v}')
        kinds={};windows={}
        for s in samples:
            if s['status']!='measured' or s['seconds'] is None or not math.isfinite(s['seconds']) or s['seconds']<0:reasons.append(f'missing_timing:{v}');continue
            kinds.setdefault(s['kind'],[]).append(s['seconds'])
            if s['kind']=='audio_partial':windows.setdefault((int(s['end_offset'])-1)//SEGMENT,[]).append(s['seconds'])
        distributions={k:quantiles(values) for k,values in kinds.items()};w={str(k):quantiles(values) for k,values in windows.items()}
        for key,q in distributions.items():
            if key=='audio_partial' and (q['p95']>.1 or q['p99']>.2) or key!='audio_partial' and q['p95']>.5:reasons.append(f'latency_slo:{v}')
        if any(q['p95']>.1 or q['p99']>.2 for q in w.values()):reasons.append(f'local_slo:{v}')
        if result['Timings']['MaxAudioWriteLag']>50_000_000:reasons.append(f'pacing:{v}')
        cases.append(dict(variant=v,completed=completed,updates=len(messages),finals=sum(m['isFinal'] for m in messages),
                          response_seconds=distributions,audio_windows=w,silent_seconds=sum(silence(s,v) for s in range(seconds//20))*20,
                          max_audio_write_lag_seconds=result['Timings']['MaxAudioWriteLag']/1e9,error=row.get('error')))
    final=json.loads((point/'gateway/final.json').read_text());fo=final['failover'];trace=final['trace']
    if fo['Started'] or fo['Attempts'] or fo['CaughtUp']:reasons.append('unexpected_migration')
    if final['dropped'] or trace['dropped']:reasons.append('rpc_capture_budget')
    if run['final_error']!='<nil>' or run['context_error']!='<nil>' or run['final']['leases']!=12:reasons.append('logical_cleanup')
    if any(final['gateway'][k] for k in ('ActiveSessions',)) or fo['ReplayBytes'] or fo['ActiveMigrations']:reasons.append('retained_resources')
    collector=json.loads((point/'collector.json').read_text())
    if collector['error']!='<nil>':reasons.append('collector_failure')
    first_hash={hashlib.sha256((base[v*32000:]+base[:v*32000])[:3200]).hexdigest():v for v in range(10)}
    if len(first_hash)!=10:raise ValueError('ambiguous initial source identity')
    seen=set();fences=[];ready=[];terminal=[];exposure=0
    for rpc in final['rpcs']:
        v=first_hash.get(rpc['first_chunk_sha256'])
        if v is None or v in seen or rpc['base']!=0:reasons.append('rpc_identity_or_replacement');continue
        seen.add(v)
        if rpc['profile']!=run['profile'] or rpc['max_audio_bytes']!=total or rpc['segment_bytes']!=SEGMENT or rpc['max_chunk_bytes']!=3200:reasons.append('rpc_ready_contract')
        if not 0<=rpc['bytes']<=total:raise ValueError('rpc byte budget')
        if not 0<=rpc['opened_ns']<=rpc['ready_ns']<rpc['terminal_ns']:reasons.append('rpc_time_order')
        if rpc['bytes']!=total or rpc['chunks']!=seconds*10 or rpc['sha256']!=pcm_digest(base,v,0,rpc['bytes']) or not rpc['ready'] or rpc['terminal']!='EOF':reasons.append('rpc_audio_or_terminal')
        if rpc['pending_fences'] or rpc['fence_count']!=rpc['fence_sent'] or len(rpc.get('fence_seconds',[]))!=rpc['fence_count']:reasons.append('fence_coverage')
        values=rpc.get('fence_seconds') or []
        if not values or any(not math.isfinite(v) or v<0 for v in values):reasons.append('fence_measurements')
        fences+=values;ready.append(rpc['ready_ns']);terminal.append(rpc['terminal_ns']);exposure+=(rpc['terminal_ns']-rpc['ready_ns'])/1e9
    if seen!=set(range(10)) or len(final['rpcs'])!=10:reasons.append('rpc_denominator')
    bound={(int(e['worker_id']),e['rpc']) for e in trace['events'] or [] if e['kind']=='replay.rpc_bound'}
    if bound!={(r['worker'],r['rpc']) for r in final['rpcs']}:reasons.append('stage_rpc_binding')
    if any(not e.get('reason') for e in trace['events'] or [] if e['kind']=='replay.detected'):reasons.append('unknown_detection_cause')
    common=(min(terminal)-max(ready))/1e9 if len(ready)==10 else None
    if seconds>=1800 and (common is None or common<1800):reasons.append('common_activity_under_30_minutes')
    resources={};rows=0;previous=None;first_wall=None;max_span=0;max_gap=0;active_counts=[]
    with (point/'resources.jsonl').open() as stream:
        for line in stream:
            r=json.loads(line);rows+=1;span=(r['EndNS']-r['BeginNS'])/1e9;max_span=max(max_span,span)
            if r.get('error') or span<0 or span>.25:reasons.append('resource_evidence')
            if previous is not None:
                gap=(r['BeginNS']-previous)/1e9;max_gap=max(max_gap,gap)
                if not 0<gap<=2:reasons.append('resource_gap')
            previous=r['BeginNS']
            if first_wall is None:first_wall=r['wall_ns']-r['BeginNS']
            if abs(r['wall_ns']-r['BeginNS']-first_wall)>.1e9:reasons.append('clock_drift')
            active_counts.append(r['state']['gateway']['ActiveSessions'])
            if len(r['os_rss'])!=6 or any(v<0 for v in r['os_rss']):reasons.append('os_rss')
            targets={'driver','gateway'}|{f'worker-{i:02d}' for i in range(6)}
            if len(r['scrapes'])!=8 or {s['target'] for s in r['scrapes']}!=targets:reasons.append('resource_target_coverage')
            if r['state']['dropped'] or r['state']['trace']['dropped']:reasons.append('resource_capture_budget')
            for scrape in r['scrapes']:
                if not r['BeginNS']<=scrape['BeginNS']<=scrape['EndNS']<=r['EndNS']:reasons.append('scrape_time_order')
                if scrape.get('error'):reasons.append('resource_scrape');continue
                m=parse_metrics(scrape['data']);target=scrape['target'];series=resources.setdefault(target,[])
                series.append((r['BeginNS'],m))
    if rows<2 or set(resources)!=({'driver','gateway'}|{f'worker-{i:02d}' for i in range(6)}):reasons.append('resource_coverage')
    resource_summary={}
    for name,series in resources.items():
        duration=(series[-1][0]-series[0][0])/1e9
        rss=[m.get('process_resident_memory_bytes',math.nan) for _,m in series]
        cpu=[m.get('process_cpu_seconds_total',math.nan) for _,m in series]
        if any(not math.isfinite(v) or v<0 for v in rss+cpu) or any(b<a for a,b in zip(cpu,cpu[1:])):reasons.append('process_counters')
        resource_summary[name]=dict(rss_first_mib=rss[0]/2**20,rss_last_mib=rss[-1]/2**20,rss_peak_mib=max(rss)/2**20,
                                    cpu_core_equivalents=(cpu[-1]-cpu[0])/duration if duration>0 else None)
    for i in range(6):
        logs=worker_log_lines(point/f'worker-{i:02d}/server.log')
        if sum(r.get('msg')=='model_created' for r in logs)!=1 or sum(r.get('msg')=='model_closed' for r in logs)!=1:reasons.append('model_lifecycle')
        m=metrics(point/f'worker-{i:02d}/final-idle.prom')
        if any(m.get('tide_asr_executor_'+key)!=0 for key in ('sessions','queued_commands','running_commands','retained_sample_bytes')):reasons.append('native_cleanup')
    return dict(passed=not reasons,reasons=sorted(set(reasons)),seconds=seconds,cases=cases,
                unexpected_migrations=fo['Started'],detection_reasons=[e.get('reason','unknown') for e in trace['events'] or [] if e['kind']=='replay.detected'],
                common_ready_to_eof_seconds=common,initial_rpc_session_hours=exposure/3600,client_session_hours=sum(max(0,r['finished_ns']-r['started_ns']) for r in clients)/1e9/3600,fence_wait_seconds=quantiles(fences),
                resources=dict(rows=rows,max_span_seconds=max_span,max_gap_seconds=max_gap,processes=resource_summary),
                interpretation='no deliberate injection; any migration is investigated as unexpected, not automatically attributed to a detector bug')


def run(root,model,seconds,frozen=None):
    root.mkdir()
    if frozen is None:freeze(root,model)
    else:
        for name in ('source','bin'):shutil.copytree(frozen/name,root/name)
        for name in ('input.pcm','identity.json'):shutil.copy2(frozen/name,root/name)
    if frozen is not None:
        identity=json.loads((root/'identity.json').read_text())
        for group,folder in (('source_sha256','source'),('binaries','bin')):
            for name,value in identity[group].items():
                if sha(root/folder/name)!=value:raise ValueError('frozen identity differs: '+folder+'/'+name)
        if sha(root/'input.pcm')!=identity['input_sha256'] or {name:sha(model/name) for name in identity['model_sha256']}!=identity['model_sha256']:
            raise ValueError('model/input identity differs')
        save(root/'build-origin.json',identity)
    tools=root/'tools';tools.mkdir()
    for source in Path(__file__).parent.glob('*.py'):shutil.copy2(source,tools/source.name)
    identity=json.loads((root/'identity.json').read_text());identity['tools_sha256']={p.name:sha(p) for p in tools.glob('*.py')};save(root/'identity.json',identity)
    save(root/'plan.json',dict(seconds=seconds,sessions=10,workers=6,streams_per_model=2,threads=2,pattern=PATTERN,
                              sample_interval_seconds=1,sample_span_limit_seconds=.25,sample_gap_limit_seconds=2))
    env=os.environ|{'TIDE_LOADED_PCM':str(root/'input.pcm'),'TIDE_SHERPA_MODEL_DIR':str(model),
                    'TIDE_SHERPA_WORKER_BIN':str(root/'bin/worker'),'TIDE_RELIABILITY_SOAK_OUTPUT':str(root/'candidate'),
                    'TIDE_RELIABILITY_SOAK_SECONDS':str(seconds)}
    binary_root=(frozen/'bin') if frozen is not None else root/'bin'
    save(root/'execution-binaries.json',dict(directory=str(binary_root),sha256={n:sha(binary_root/n) for n in ('worker','driver')}))
    env['TIDE_SHERPA_WORKER_BIN']=str(binary_root/'worker')
    try:
        started=time.monotonic()
        help_run=subprocess.run([str(binary_root/'worker'),'-help'],capture_output=True,text=True,timeout=60)
        save(root/'binary-launch-preflight.json',dict(exit=help_run.returncode,seconds=time.monotonic()-started,stdout=help_run.stdout,stderr=help_run.stderr))
        if help_run.returncode:raise RuntimeError('binary launch preflight failed')
        started=time.monotonic()
        listing=subprocess.run([str(binary_root/'driver'),'-test.list=^TestRealReliabilitySoak$'],capture_output=True,text=True,timeout=60)
        save(root/'driver-launch-preflight.json',dict(exit=listing.returncode,seconds=time.monotonic()-started,stdout=listing.stdout,stderr=listing.stderr))
        if listing.returncode or 'TestRealReliabilitySoak' not in listing.stdout:raise RuntimeError('driver launch preflight failed')
        with (root/'execution.log').open('w') as log:
            process=subprocess.run([str(binary_root/'driver'),'-test.run=^TestRealReliabilitySoak$','-test.v','-test.timeout=35m'],env=env,stdout=log,stderr=subprocess.STDOUT,timeout=2120)
        save(root/'driver-exit.json',{'exit_code':process.returncode})
        try:result=analyze(root)
        except Exception as error:result=dict(passed=False,reasons=['analysis_error'],analysis_error=repr(error))
        identity=json.loads((root/'identity.json').read_text())
        post=dict(model_sha256={name:sha(model/name) for name in identity['model_sha256']},binaries={name:sha(root/'bin'/name) for name in identity['binaries']})
        save(root/'postcheck.json',post)
        if post['model_sha256']!=identity['model_sha256'] or post['binaries']!=identity['binaries']:result['passed']=False;result['reasons'].append('identity_drift')
        save(root/'summary.json',result)
        print(json.dumps({'exit':process.returncode,'passed':result['passed'],'reasons':result['reasons']}),flush=True)
    finally:manifest(root)


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--output',type=Path,required=True);p.add_argument('--model-dir',type=Path,required=True)
    p.add_argument('--seconds',type=int,choices=(60,1820),default=1820);p.add_argument('--frozen-root',type=Path)
    a=p.parse_args();run(a.output.resolve(),a.model_dir.resolve(),a.seconds,a.frozen_root.resolve() if a.frozen_root else None)


if __name__=='__main__':main()
