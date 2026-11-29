"""Offline-only review of the pinned loaded-failover failure; no model execution."""
import argparse
import hashlib
import tarfile
import json
import re
from pathlib import Path
from run import save,sha
from worker_failover import canonical_rpc,canonical_ws
from isolation_tail import first_events,command_delta,counter_delta
from pacing_analysis import decompose
from analyze import metrics

SOURCE='loaded-failover-validation-2026-11-29'
ARCHIVE_SHA='8ea4a1f67d7c372c989c02038f3b62e4c513a84ad175df5d433306c60225ff6f'


def linked_result(row,timeline,sample,binding,events):
    """Compare causal durations only; RPC and client epochs are unrelated."""
    seq=int(sample['seq']);message=row['messages'][seq-1]
    if int(message['seq'])!=seq or sample['kind']!='audio_partial':raise ValueError('result identity')
    end=int(sample['end_offset']);chunk=(end-1)//3200*3200;first=first_events(timeline)
    pieces=decompose(*(first[(k,chunk)] for k in ('diag.source_read','client.source_chunk','client.audio_write')))
    for k in ('diag.source_read','client.source_chunk','client.audio_write'):
        if first[(k,chunk)]['failed']:raise ValueError('failed triggering input')
    callback=row['arrival_ns'][seq-1];latency=round(sample['seconds']*1e9)
    arrival=pieces['write_start_ns']+latency # Reconstruct recorded receive time from its measured duration.
    if callback+2<arrival:raise ValueError('callback precedes recorded receive')
    own=[e for e in events if (e['worker'],e['rpc'])==(binding['worker'],binding['rpc'])]
    received=[e for e in own if e['kind']=='recv' and canonical_rpc(e.get('response') or {})==canonical_ws(message)]
    starts=[e for e in own if e['kind']=='send_begin' and e.get('bytes',0)>0 and e.get('offset',0)+e['bytes']==end]
    ends=[e for e in own if e['kind']=='send_end' and e.get('bytes',0)>0 and e.get('offset',0)+e['bytes']==end and not e.get('error')]
    if len(received)!=1 or len(starts)!=1 or len(ends)!=1:raise ValueError('ambiguous RPC match')
    begin,done,recv=starts[0]['at_ns'],ends[0]['at_ns'],received[0]['at_ns']
    interval=recv-begin
    if interval<0 or done<begin or latency<interval:raise ValueError('inconsistent causal durations')
    return {'id':row['id'],'variant':row['variant'],'seq':seq,'end_offset':end,'worker':binding['worker'],'rpc':binding['rpc'],
            'latency_ns':latency,'arrival_ns':arrival,'callback_after_receive_ns':callback-arrival,'client':pieces,'gateway_send_begin_to_recv_ns':interval,
            'grpc_send_call_ns':done-begin,'send_return_to_recv_ns':recv-done,'send_overlaps_recv':done>recv,
            'outside_gateway_rpc_interval_ns':latency-interval,
            'scope':'duration residual combines client/Gateway ingress and egress; not one-way transport or pure Gateway cost'}


def intersections(records,start,end):
    return [{'kind':e['kind'],'start_ns':e['start_ns'],'end_ns':e['at_ns'],'overlap_ns':min(end,e['at_ns'])-max(start,e['start_ns'])}
            for e in records if min(end,e['at_ns'])>max(start,e['start_ns'])]


def metric_bracket(point,start,end,worker):
    raw=[json.loads(s) for s in (point/'resources/samples.jsonl').read_text().splitlines()]
    before=[r for r in raw if r['elapsed_ns']+r['span_ns']<=start];after=[r for r in raw if r['elapsed_ns']>=end]
    if not before or not after:raise ValueError('missing metric bracket')
    a,b=before[-1],after[0];result={}
    for target in ['driver','gateway',f'worker-{worker:02d}']:
        def read(row):
            s=next(s for s in row['scrapes'] if s['target']==target)
            if s.get('error'):raise ValueError('unavailable metric bracket')
            return metrics(point/'resources'/s['file'])
        x,y=read(a),read(b)
        item={'cpu_seconds':counter_delta(x,y,'process_cpu_seconds_total'),'gc_pause_seconds':counter_delta(x,y,'go_gc_duration_seconds_sum'),'allocated_bytes':counter_delta(x,y,'go_memstats_alloc_bytes_total')}
        if target.startswith('worker'):
            commands=sorted(set(re.findall(r'command="([^"]+)"','\n'.join(y))))
            item['commands']={c:{k:command_delta(x,y,c,k) for k in ('queue','execution')} for c in commands}
        result[target]=item
    return {'begin_ns':a['elapsed_ns'],'end_ns':b['elapsed_ns']+b['span_ns'],'targets':result,'scope':'aggregate metric bracket contains other work; not per-result attribution'}


def analyze(root):
    root=Path(root);summary=json.loads((root/'summary.json').read_text());linked=[];late=[];target_point=root/'enabled-end-stop'
    for report in summary:
        plan=report['plan']
        if not plan['fault']:continue
        point=root/plan['name'];events=json.loads((point/'gateway/rpc.json').read_text())['events'];bindings=json.loads((point/'gateway/bindings.json').read_text())
        formal=next(p for p in json.loads((point/'phases.json').read_text()) if p['name']=='formal')
        for row in formal['rows']:
            timeline=json.loads((point/'timeline'/(row['id']+'.json')).read_text())
            if point==target_point:
                first=first_events(timeline)
                for (kind,offset),w in first.items():
                    if kind!='client.audio_write':continue
                    d=decompose(first[('diag.source_read',offset)],first[('client.source_chunk',offset)],w)
                    if d['write_lag_ns']>50_000_000:late.append({'id':row['id'],**d})
            if row['variant'] in (0,6):continue
            own=[b for b in bindings if b['phase']=='formal' and b['variant']==row['variant']]
            if len(own)!=1:raise ValueError('healthy RPC ownership')
            for sample in row['client']['ResultLatencies']['samples']:
                if sample['kind']!='audio_partial':continue
                if sample['status']!='measured':raise ValueError('unmeasured healthy partial')
                d=linked_result(row,timeline,sample,own[0],events);d['point']=plan['name'];linked.append(d)
    slow=[d for d in linked if d['latency_ns']>100_000_000]
    for d in slow:
        d['same_input_counterparts']=[{k:r[k] for k in ('point','latency_ns','gateway_send_begin_to_recv_ns','outside_gateway_rpc_interval_ns','grpc_send_call_ns')} for r in linked if r['variant']==d['variant'] and r['seq']==d['seq'] and r['end_offset']==d['end_offset'] and r['point']!=d['point']]
        d['metric_bracket']=metric_bracket(root/d['point'],d['client']['write_start_ns'],d['arrival_ns'],d['worker'])
    runtime=json.loads((target_point/'runtime-analysis.json').read_text());signal=json.loads((target_point/'signals.json').read_text())[0]
    resources=json.loads((target_point/'client-resource-timeline.json').read_text());states=json.loads((target_point/'client-status-timeline.json').read_text())
    for d in late:
        r=next(r for r in runtime['late_chunks'] if r['case']==d['id'] and r['offset']==d['offset'])
        if not r['read_log_matches_timeline']:raise ValueError('runtime mismatch')
        d.update(stw_overlap_ns=r['stw_overlap_ns'],source_intervals=r['source_intervals_near_lag'],writer_intervals=r['writer_intervals_near_lag'],before_fault=d['write_end_ns']<signal['begin_ns'],
                 resource_intersections=intersections(resources['records'],d['plan_ns'],d['write_end_ns']),status_intersections=intersections(states['records'],d['plan_ns'],d['write_end_ns']))
    return {'healthy_partial_count':len(linked),'slow_healthy_partials':slow,'late_chunks':late,'fault_begin_ns':signal['begin_ns'],
            'runtime_max_stw_ns':runtime['max_stw_ns'],'runtime_trace_end_process_ns':runtime['trace_end_ns']-runtime['trace_minus_process_epoch_ns'],
            'limits':['no Worker command trace in this collection','no Gateway epoch; durations only','runtime snapshot does not cover later healthy result','matched-input comparisons are descriptive, not randomized controls','original failed point stays failed']}


def validate_source(archive,collection):
    if sha(archive)!=ARCHIVE_SHA:raise ValueError('wrong source archive')
    with tarfile.open(archive) as tf:
        if hashlib.sha256(tf.extractfile('collection/manifest.json').read()).hexdigest()!=sha(collection/'manifest.json'):raise ValueError('wrong extracted manifest')
    for n,h in json.loads((collection/'manifest.json').read_text()).items():
        if sha(collection/n)!=h:raise ValueError('source manifest mismatch: '+n)


def main():
    p=argparse.ArgumentParser(description=__doc__);p.add_argument('--archive',type=Path,required=True);p.add_argument('--collection',type=Path,required=True);p.add_argument('--output',type=Path,required=True);a=p.parse_args()
    validate_source(a.archive,a.collection)
    save(a.output,analyze(a.collection))

if __name__=='__main__':main()
