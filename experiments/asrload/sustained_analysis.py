"""Validate finite same-instance runs without treating RSS residency as a leak proof."""
from collections import Counter
import hashlib
import json
import math
from pathlib import Path
from statistics import median

from analyze import metrics, quantiles, timestamp

TARGETS=('worker-00','worker-01','driver')
ZERO_METRICS=('tide_asr_executor_sessions','tide_asr_executor_queued_commands','tide_asr_executor_running_commands','tide_asr_executor_retained_sample_bytes')
BUFFER_METRICS=('tide_gateway_v2_audio_buffer_bytes','tide_gateway_v2_audio_buffer_chunks','tide_gateway_v2_result_buffer_entries')


def measurements(rows,loaded,start,end,targets=TARGETS):
    before=[i for i,r in enumerate(rows) if r['wall_ns']/1e9<=start];after=[i for i,r in enumerate(rows) if r['wall_ns']/1e9>=end]
    left=before[-1] if before else 0;right=after[0]+1 if after else len(rows)
    selected=rows[left:right];data=loaded[left:right]
    gaps=[(b['elapsed_ns']-a['elapsed_ns'])/1e9 for a,b in zip(selected,selected[1:])]
    drift=max((abs((r['wall_ns']-rows[0]['wall_ns'])-(r['elapsed_ns']-rows[0]['elapsed_ns']))/1e9 for r in selected),default=math.inf)
    valid=bool(before and after and gaps) and all(0<g<=2 for g in gaps) and all(0<=r['span_ns']<=250_000_000 for r in selected) and drift<=.1
    for r,m in zip(selected,data):
        if len(r['scrapes'])!=len(targets) or set(m)!=set(targets) or any(s.get('error') for s in r['scrapes']):valid=False
    resources={}
    groups=[('workers',tuple(t for t in targets if t.startswith('worker-'))),('driver',('driver',))]
    if 'gateway' in targets:groups.append(('gateway',('gateway',)))
    for group,targets in groups:
        required=('process_resident_memory_bytes','process_cpu_seconds_total')
        if not data or any(t not in r or any(k not in r[t] or not math.isfinite(r[t][k]) or r[t][k]<0 for k in required) for r in data for t in targets):
            valid=False;resources[group]={'missing_or_invalid_metrics':True};continue
        cpu=[sum(r[t]['process_cpu_seconds_total'] for t in targets) for r in data]
        seconds=(selected[-1]['elapsed_ns']-selected[0]['elapsed_ns'])/1e9
        if seconds<=0 or any(b<a for a,b in zip(cpu,cpu[1:])):valid=False;resources[group]={'invalid_counter_window':True};continue
        rss=[sum(r[t]['process_resident_memory_bytes'] for t in targets)/2**20 for r in data]
        resources[group]={'rss_peak_mib':max(rss),'rss_first_mib':rss[0],'rss_last_mib':rss[-1],
            'cpu_seconds':cpu[-1]-cpu[0],'cpu_core_equivalents':(cpu[-1]-cpu[0])/seconds,'window_seconds':seconds,
            'heap_peak_mib':max(sum(r[t].get('go_memstats_heap_alloc_bytes',0) for t in targets) for r in data)/2**20,
            'goroutines_peak':max(sum(r[t].get('go_goroutines',0) for t in targets) for r in data)}
    return {'valid':valid,'samples':len(selected),'max_gap_seconds':max(gaps,default=None),
        'max_span_seconds':max((r['span_ns']/1e9 for r in selected),default=None),'clock_drift_seconds':drift,'resources':resources}


def summarize_case(row,reference):
    c=row['client'];reasons=[];groups={}
    if row.get('error') or not c['Completed'] or not c['CompletionAckWritten'] or c['FinalOffset']!=row['seconds']*32000 or c['AppliedSeq']!=len(row['messages']):reasons.append('incomplete')
    if row['source_bytes']!=row['seconds']*32000 or row['source_closes']!=1:reasons.append('source_ownership')
    if row['messages']!=reference:reasons.append('snapshots_differ')
    l=c['ResultLatencies'] or {};samples=l.get('samples',[])
    if l.get('results_seen')!=len(reference) or len(samples)!=len(reference) or l.get('dropped_results') or l.get('dropped_chunks'):reasons.append('measurement_denominator')
    for i,s in enumerate(samples):
        if s['status']!='measured' or s['seconds'] is None or not math.isfinite(s['seconds']) or s['seconds']<0:reasons.append('invalid_measurement');continue
        if i>=len(reference) or s['seq']!=reference[i]['seq'] or s['end_offset']!=reference[i]['inputAnchor']['endOffset']:reasons.append('anchor_mismatch')
        groups.setdefault(s['kind'],[]).append(s['seconds'])
    distributions={k:quantiles(v) for k,v in groups.items()};a=distributions.get('audio_partial',{})
    if not a.get('count') or a.get('p95',math.inf)>.1 or a.get('p99',math.inf)>.2:reasons.append('ordinary_response_slo')
    for kind,stats in distributions.items():
        if kind!='audio_partial' and stats['p95']>.5:reasons.append('flush_response_slo')
    tail=row.get('end_to_completed_seconds')
    if tail is None or not math.isfinite(tail) or not 0<=tail<=.5:reasons.append('completion_tail_slo')
    if row['start_lag_seconds']>.05 or row['read_gap_seconds']>.25 or c['Timings']['MaxAudioWriteLag']>50_000_000:reasons.append('pacing')
    windows={}
    for sample in samples:
        if sample['status']=='measured' and sample['seconds'] is not None:
            window=(int(sample['end_offset'])-1)//640000
            windows.setdefault(str(window),{}).setdefault(sample['kind'],[]).append(sample['seconds'])
    return {'id':row['id'],'seconds':row['seconds'],'passed':not reasons,'reasons':sorted(set(reasons)),
        'response_seconds':distributions,'end_to_completed_seconds':tail,'start_lag_seconds':row['start_lag_seconds'],
        'audio_write_lag_seconds':c['Timings']['MaxAudioWriteLag']/1e9,'read_gap_seconds':row['read_gap_seconds'],
        'segment_windows':{w:{k:quantiles(v) for k,v in kinds.items()} for w,kinds in windows.items()}},groups


def analyze(root):
    root=Path(root);candidate=root/'candidate';plan=json.loads((root/'plan.json').read_text());phases=json.loads((candidate/'phases.json').read_text())
    worker_targets=tuple(f'worker-{i:02d}' for i in range(plan.get('worker_count',2)))
    sample_targets=worker_targets+('driver','gateway') if plan.get('split_gateway') else worker_targets+('driver',)
    gateway_target='gateway' if plan.get('split_gateway') else 'driver'
    references={p.stem:json.loads(p.read_text()) for p in (root/'references').glob('*.json')}
    raw=[json.loads(s) for s in (candidate/'metrics/samples.jsonl').read_text().splitlines()]
    loaded=[{s['target']:metrics(candidate/'metrics'/s['file']) for s in r['scrapes'] if not s.get('error')} for r in raw]
    reasons=[];reports=[];expected_rpc=Counter();base=(root/'input.pcm').read_bytes();expected_cases=[]
    if [p['name'] for p in phases]!=[p['name'] for p in plan['phases']]:reasons.append('phase_plan_mismatch')
    for spec,record in zip(plan['phases'],phases):
        problems=[];cases=[];groups={};realtime=spec['realtime']
        for job in spec['jobs']:
            expected_cases.append(job['id']+'.json');row=json.loads((candidate/'cases'/(job['id']+'.json')).read_text())
            if row['phase']!=spec['name'] or row['seconds']!=job['seconds'] or abs(timestamp(row['planned_at'])-timestamp(record['planned_at'])-job['offset_seconds'])>.00001:problems.append('arrival_plan_mismatch')
            case,own=summarize_case(row,references[str(job['seconds'])]);cases.append(case)
            if realtime and not case['passed']:problems.append('case_failed:'+job['id'])
            if not realtime and any(r not in ('ordinary_response_slo','flush_response_slo','completion_tail_slo','pacing') for r in case['reasons']):problems.append('warmup_integrity')
            for k,v in own.items():groups.setdefault(k,[]).extend(v)
            pcm=(base*((job['seconds']+19)//20))[:job['seconds']*32000];expected_rpc[(len(pcm),hashlib.sha256(pcm).hexdigest())]+=1
        measure=measurements(raw,loaded,timestamp(record['planned_at']),timestamp(record['finished_at']),sample_targets)
        if not measure['valid']:problems.append('sampling_invalid')
        if record['cleanup_error'] or record['returned_leases']!=plan.get('worker_count',2)*plan.get('streams_per_worker',4) or record['active_after_idle']!=0 or record['memory_guard']:problems.append('cleanup_or_guard')
        idle=[(r,m) for r,m in zip(raw,loaded) if timestamp(record['idle_finished_at'])-2<=r['wall_ns']/1e9<=timestamp(record['idle_finished_at'])]
        idle_ok=len(idle)>=3 and all(r['gateway']['ActiveSessions']==0 and all(t in m and all(m[t].get(k)==0 for k in ZERO_METRICS) for t in worker_targets) and gateway_target in m and all(m[gateway_target].get(k)==0 for k in BUFFER_METRICS) for r,m in idle)
        if not idle_ok:problems.append('idle_not_zero')
        idle_stats={}
        idle_groups=[('workers',worker_targets),('driver',('driver',))]
        if gateway_target=='gateway':idle_groups.append(('gateway',('gateway',)))
        for label,targets in idle_groups:
            idle_stats[label]={name:median(sum(m.get(t,{}).get(metric,0) for t in targets) for _,m in idle)/scale if idle else None for name,metric,scale in [('rss_mib','process_resident_memory_bytes',2**20),('heap_mib','go_memstats_heap_alloc_bytes',2**20),('goroutines','go_goroutines',1)]}
        active=[r for r in raw if timestamp(record['planned_at'])<=r['wall_ns']/1e9<=timestamp(record['finished_at'])]
        report={'name':spec['name'],'realtime':realtime,'attempts':len(cases),'passed':not problems,'reasons':sorted(set(problems)),
            'response_seconds':{k:quantiles(v) for k,v in groups.items()},'cases':cases,'measurement':measure,'idle':idle_stats,'idle_zero_verified':idle_ok,
            'active_peak':max((r['gateway']['ActiveSessions'] for r in active),default=0),
            'worst_stream_partial_p95_seconds':max((c['response_seconds'].get('audio_partial',{}).get('p95',0) for c in cases),default=None)}
        reports.append(report)
        if problems:reasons.append('phase_failed:'+spec['name'])
    if sorted(expected_cases)!=sorted(p.name for p in (candidate/'cases').glob('*.json')):reasons.append('case_plan_mismatch')
    records=[json.loads(s) for s in (candidate/'rpc.jsonl').read_text().splitlines()];actual_rpc=Counter()
    for record in records:
        rpc=record['rpc'];actual_rpc[(rpc['audio_bytes'],rpc['audio_sha256'])]+=1
        if not rpc['half_closed'] or rpc['terminal']!='EOF' or any(r['has_progress'] for r in rpc['results']):reasons.append('rpc_terminal_or_contract')
        seconds=rpc['audio_bytes']//32000
        expected=[{'segment_id':r['segmentId'],'text':r['text'],'final':r['isFinal'],'has_progress':False} for r in references.get(str(seconds),[])]
        if rpc['results']!=expected:reasons.append('rpc_snapshot_mismatch')
    if actual_rpc!=expected_rpc:reasons.append('rpc_audio_multiset_mismatch')
    completion=json.loads((candidate/'completion.json').read_text())
    if completion['archived_rpcs']!=sum(expected_rpc.values()) or completion['retained_traces']!=0 or completion['active']!=0 or completion['memory_guard']:reasons.append('final_cleanup')
    models=[]
    for i in range(plan.get('worker_count',2)):
        events=[]
        for line in (candidate/f'worker-{i:02d}/server.log').read_text().splitlines():
            try:events.append(json.loads(line))
            except json.JSONDecodeError:pass
        counts={kind:sum(e.get('msg')==kind for e in events) for kind in ('model_created','model_closed')};models.append(counts)
        if counts!={'model_created':1,'model_closed':1}:reasons.append('model_lifetime')
    return {'passed':not reasons,'reasons':sorted(set(reasons)),'pilot':plan['pilot'],'phases':reports,'models':models,'rpc_count':len(records),
        'formal_attempts':sum(r['attempts'] for r in reports if r['realtime']),
        'scope':'one finite candidate run; model RSS residency is reported separately from released logical resources'}
