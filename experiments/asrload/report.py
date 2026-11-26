"""Add histogram diagnostics to an already collected screening, without changing gates."""
import argparse
import json
import math
from pathlib import Path
import re

from analyze import metrics, timestamp


def histogram_quantile(buckets, p):
    """Prometheus-style linear interpolation; an estimate, not raw quantiles."""
    ordered=sorted(buckets)
    if not ordered or ordered[-1][1]<=0:return None
    rank=ordered[-1][1]*p;previous_bound=previous_count=0
    for bound,count in ordered:
        if count>=rank:
            if math.isinf(bound):return previous_bound
            if count==previous_count:return bound
            return previous_bound+(bound-previous_bound)*(rank-previous_count)/(count-previous_count)
        previous_bound,previous_count=bound,count
    return None


def executor(point):
    run=json.loads((point/'run.json').read_text())
    raw=[json.loads(s) for s in (point/'metrics/samples.jsonl').read_text().splitlines()]
    before=[r for r in raw if r['wall_ns']/1e9<=timestamp(run['planned_at'])]
    after=[r for r in raw if r['wall_ns']/1e9>=timestamp(run['finished_at'])]
    if not before or not after:return {}
    ends=[]
    for row in [before[-1],after[0]]:
        total={}
        for s in row['scrapes']:
            if s['target'].startswith('worker-') and not s.get('error'):
                for k,v in metrics(point/'metrics'/s['file']).items():total[k]=total.get(k,0)+v
        ends.append(total)
    out={}
    for prefix in ['tide_asr_executor_queue_seconds','tide_asr_executor_execution_seconds']:
        commands={}
        for key,end in ends[1].items():
            if key.startswith(prefix+'_bucket{'):
                command=re.search(r'command="([^"]+)"',key);bound=re.search(r'le="([^"]+)"',key)
                if command and bound:commands.setdefault(command[1],[]).append((float(bound[1]),end-ends[0].get(key,0)))
        out[prefix]={name:{'count':max(v for _,v in bins),'p95_estimate_seconds':histogram_quantile(bins,.95),'p99_estimate_seconds':histogram_quantile(bins,.99)} for name,bins in commands.items()}
    return out


def runtime_diagnostics(point):
    """Counters use the bracketed wave; GC maxima also include recent warmup."""
    run=json.loads((point/'run.json').read_text())
    raw=[json.loads(s) for s in (point/'metrics/samples.jsonl').read_text().splitlines()]
    before=[i for i,r in enumerate(raw) if r['wall_ns']/1e9<=timestamp(run['planned_at'])]
    after=[i for i,r in enumerate(raw) if r['wall_ns']/1e9>=timestamp(run['finished_at'])]
    if not before or not after:return {}
    rows=raw[before[-1]:after[0]+1]
    samples=[{s['target']:metrics(point/'metrics'/s['file']) for s in r['scrapes'] if not s.get('error')} for r in rows]
    seconds=(rows[-1]['elapsed_ns']-rows[0]['elapsed_ns'])/1e9
    out={}
    for label,targets in [('workers',[k for k in samples[0] if k.startswith('worker-')]),('driver',['driver'])]:
        values={}
        for metric,name in [('go_memstats_alloc_bytes_total','allocated_bytes'),('go_gc_duration_seconds_count','gc_cycles')]:
            values[name]=sum(samples[-1][t][metric]-samples[0][t][metric] for t in targets) if all(t in sample and metric in sample[t] for sample in samples for t in targets) else None
        values['allocation_mib_per_second']=values['allocated_bytes']/2**20/seconds if values['allocated_bytes'] is not None else None
        gc=[sample[t]['go_gc_duration_seconds{quantile="1"}'] for sample in samples for t in targets if t in sample and 'go_gc_duration_seconds{quantile="1"}' in sample[t]]
        values['recent_gc_pause_max_seconds_including_warmup']=max(gc) if gc else None
        out[label]=values
    return out


def main():
    parser=argparse.ArgumentParser(description=__doc__);parser.add_argument('collection',type=Path);args=parser.parse_args()
    rows=json.loads((args.collection/'summary.json').read_text())
    for row in rows:
        if 'passed' in row:
            point=args.collection/row.get('point',f"{row['streams']:02d}-{row['mode']}")
            row['executor_histograms']=executor(point)
            row['runtime_diagnostics']=runtime_diagnostics(point)
    (args.collection/'report.json').write_text(json.dumps(rows,indent=2)+'\n')
    for row in rows:
        if 'passed' not in row:print(row['streams'],row['mode'],row);continue
        partial=row['response_seconds'].get('audio_partial',{})
        tail=row['response_seconds'].get('input_end_final',{})
        rss=row['resources'].get('workers',{}).get('rss_peak_mib')
        cores=row['resources'].get('workers',{}).get('cpu_core_equivalents')
        print(row['streams'],row['mode'],'PASS' if row['passed'] else row['reasons'],
              'partial P95/P99 ms',*(round(partial.get(p,0)*1000,2) for p in ['p95','p99']),
              'tail max ms',round(tail.get('max',0)*1000,2),'RSS MiB',round(rss or 0,1),'CPU cores',round(cores or 0,2))

if __name__=='__main__':main()
