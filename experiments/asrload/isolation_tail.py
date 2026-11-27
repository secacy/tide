"""Offline diagnosis of the pinned isolation collection; never starts ASR."""
import argparse
import bisect
import calendar
from datetime import datetime
import hashlib
import json
import math
from pathlib import Path
import re
import shutil
import subprocess
import sys
import tarfile

from analyze import metrics
from margin import histogram,delta_histogram
from pacing_analysis import decompose
from run import save,sha

ARCHIVE_SHA='671d7f437de21e9bd214d49859f961ebbb35a0d3831988128091ae2cdc677e00'
TARGETS=('worker-00','worker-01','gateway','driver')
PAD_NS=1_000_000


def wall_ns(value):
    m=re.fullmatch(r'(.+:\d\d)(?:\.(\d{1,9}))?(Z|[+-]\d\d:\d\d)',value)
    if not m:raise ValueError('invalid wall timestamp')
    dt=datetime.fromisoformat(m[1]+m[3].replace('Z','+00:00'))
    return calendar.timegm(dt.utctimetuple())*10**9+int((m[2] or '').ljust(9,'0'))


def calibrate(anchors):
    points=sorted(set((a['mono_ns'],a['wall_ns']) for a in anchors))
    if len(points)<2 or any(a[0]>=b[0] or a[1]>b[1] for a,b in zip(points,points[1:])):raise ValueError('inconsistent clock anchors')
    offsets=[w-m for m,w in points];drift=max(offsets)-min(offsets)
    if drift>5_000_000:raise ValueError('clock offset variation exceeds registered quality bound')
    return {'points':[list(p) for p in points],'anchors':anchors,'offset_variation_ns':drift,'max_anchor_gap_ns':max(b[0]-a[0] for a,b in zip(points,points[1:])),'association_padding_ns':PAD_NS}


def to_wall(clock,mono):
    points=clock['points'];i=bisect.bisect_right([p[0] for p in points],mono)-1
    if i<0 or mono>points[-1][0]:raise ValueError('no clock extrapolation')
    if mono==points[i][0]:return points[i][1]
    a,b=points[i],points[i+1]
    return a[1]+(b[1]-a[1])*(mono-a[0])//(b[0]-a[0])


def first_events(trace):
    result={}
    if trace['dropped']:raise ValueError('trace budget exhausted')
    for event in trace['records']:
        if event['kind'] not in ('diag.source_read','client.source_chunk','client.audio_write'):continue
        key=(event['kind'],event['offset'])
        if key in result:
            if event['kind']!='client.audio_write':raise ValueError('duplicate source event')
            continue
        result[key]=event
    return result


def result_detail(row,trace,sample):
    offset=int(sample['end_offset']);chunk=(offset-1)//3200*3200;events=first_events(trace)
    group=[events[(kind,chunk)] for kind in ('diag.source_read','client.source_chunk','client.audio_write')]
    if any(e['failed'] or e['bytes']!=3200 for e in group):raise ValueError('invalid trigger events')
    pieces=decompose(*group);received=next(e['at_ns'] for e in row['arrivals'] if str(e['seq'])==sample['seq'])
    latency=received-pieces['write_start_ns']
    if abs(latency-round(sample['seconds']*1e9))>2:raise ValueError('latency/arrival/write mismatch')
    return {'id':row['id'],'phase':row['phase'],'variant':row['variant'],'seq':sample['seq'],'end_offset':offset,
            'input_prefix_seconds':offset/32000,'received_ns':received,'latency_ns':latency,'client':pieces,
            'write_return_to_receive_ns':received-pieces['write_end_ns'],
            'write_interval_overlaps_receive':pieces['write_end_ns']>received}


def bracket(raw,start,end):
    lo=[i for i,r in enumerate(raw) if r['wall_ns']+r['span_ns']<=start-PAD_NS]
    hi=[i for i,r in enumerate(raw) if r['wall_ns']>=end+PAD_NS]
    if not lo or not hi or lo[-1]>=hi[0]:raise ValueError('missing complete metric bracket')
    return lo[-1],hi[0]


def counter_delta(before,after,key):
    a,b=before[key],after[key]
    if not math.isfinite(a) or not math.isfinite(b) or not 0<=a<=b:raise ValueError('invalid or reset counter: '+key)
    return b-a


def command_delta(before,after,command,kind):
    family='tide_asr_executor_'+kind+'_seconds'
    h=histogram(after,family,command)
    if h is None:return None
    delta=delta_histogram(histogram(before,family,command),h)
    return {'count':delta['count'],'sum_seconds':delta['sum'],
            'over_50ms':delta['count']-delta['buckets'][.05],
            'over_100ms':delta['count']-delta['buckets'][.1]}


def metric_context(raw,loaded,lo,hi):
    seconds=(raw[hi]['elapsed_ns']-raw[lo]['elapsed_ns'])/1e9
    out={}
    for target in TARGETS:
        a,b=loaded[lo][target],loaded[hi][target]
        if a['process_start_time_seconds']!=b['process_start_time_seconds']:raise ValueError('process restarted')
        item={'cpu_seconds':counter_delta(a,b,'process_cpu_seconds_total'),
              'go_stw_seconds':counter_delta(a,b,'go_gc_duration_seconds_sum'),
              'go_gc_cycles':counter_delta(a,b,'go_gc_duration_seconds_count'),
              'allocated_bytes':counter_delta(a,b,'go_memstats_alloc_bytes_total'),
              'rss_before_bytes':a['process_resident_memory_bytes'],'rss_after_bytes':b['process_resident_memory_bytes']}
        item['cpu_core_equivalents']=item['cpu_seconds']/seconds;item['allocation_mib_per_second']=item['allocated_bytes']/2**20/seconds
        if target.startswith('worker'):
            commands=sorted(set(re.findall(r'command="([^"]+)"','\n'.join(b))))
            item['commands']={command:{kind:command_delta(a,b,command,kind) for kind in ('queue','execution')} for command in commands}
            item['sampled_state']={key:{'min':min(v[target][key] for v in loaded[lo:hi+1]),'max':max(v[target][key] for v in loaded[lo:hi+1])} for key in ('tide_asr_executor_sessions','tide_asr_executor_queued_commands','tide_asr_executor_running_commands')}
        out[target]=item
    return {'sample_indices':[lo,hi],'wall_bounds_ns':[raw[lo]['wall_ns'],raw[hi]['wall_ns']+raw[hi]['span_ns']],
            'window_seconds':seconds,'targets':out}


def analyze(root):
    root=Path(root);out=root/'candidate';summary=json.loads((root/'summary.json').read_text())
    if not summary['integrity_valid']:raise ValueError('use corrected integrity-checked collection')
    rows={p.stem:json.loads(p.read_text()) for p in sorted((out/'cases').glob('*.json'))}
    traces={key:json.loads((out/'timeline'/(key+'.json')).read_text()) for key in rows}
    anchors=[{'mono_ns':0,'wall_ns':wall_ns(json.loads((out/'client-meta.json').read_text())['epoch']),'event':'epoch'}]
    for key,row in rows.items():
        first=next((i for i,m in enumerate(row['messages']) if m['text']),None)
        if first is not None:anchors.append({'mono_ns':row['arrivals'][first]['at_ns'],'wall_ns':wall_ns(row['client']['Timings']['FirstTextAt']),'event':key+':first_text'})
        end=next((e for e in traces[key]['records'] if e['kind']=='client.end_write' and not e['failed']),None)
        if end:anchors.append({'mono_ns':end['start_ns'],'wall_ns':wall_ns(row['client']['Timings']['EndWriteStartedAt']),'event':key+':end_write'})
    clock=calibrate(anchors)
    raw=[json.loads(line) for line in (out/'metrics/samples.jsonl').read_text().splitlines()]
    loaded=[]
    for row in raw:
        if len(row['scrapes'])!=4 or {s['target'] for s in row['scrapes']}!=set(TARGETS) or any(s.get('error') for s in row['scrapes']):raise ValueError('invalid scrape targets')
        loaded.append({s['target']:metrics(out/'metrics'/s['file']) for s in row['scrapes']})
    drift=max(r['wall_ns']-r['elapsed_ns'] for r in raw)-min(r['wall_ns']-r['elapsed_ns'] for r in raw)
    if drift>5_000_000 or any(not 0<b['elapsed_ns']-a['elapsed_ns']<=2_000_000_000 for a,b in zip(raw,raw[1:])):raise ValueError('invalid metric clocks')
    worker_for={c['id']:c['worker'] for phase in summary['phases'] for c in phase['cases']}
    all_results=[];slow=[]
    for key,row in rows.items():
        if row['phase']=='warmup' or row['role'] in ('stop_target','recovery_target'):continue
        for sample in row['client']['ResultLatencies']['samples']:
            if sample['kind']!='audio_partial':continue
            if sample['status']!='measured':raise ValueError('unmeasured sample')
            detail=result_detail(row,traces[key],sample);detail['worker']=worker_for[key];all_results.append(detail)
            if detail['latency_ns']>100_000_000:slow.append(detail)
    for d in slow:
        start,end=to_wall(clock,d['client']['write_start_ns']),to_wall(clock,d['received_ns'])
        d['wall_interval_ns']=[start,end];lo,hi=bracket(raw,start,end);d['metric_context']=metric_context(raw,loaded,lo,hi)
        comparisons=[]
        for phase in ('baseline','stop','resume'):
            other=rows.get(f"{phase}-{d['variant']:03d}")
            if other is None or other['id']==d['id'] or other['role'] in ('stop_target','recovery_target'):continue
            sample=next((s for s in other['client']['ResultLatencies']['samples'] if s['seq']==d['seq'] and int(s['end_offset'])==d['end_offset'] and s['kind']=='audio_partial'),None)
            if sample is None:raise ValueError('missing same-input counterpart')
            match=result_detail(other,traces[other['id']],sample);match['worker']=worker_for[other['id']];comparisons.append(match)
        d['same_input_counterparts']=comparisons
    formal=[p['control'] for p in summary['phases'] if p['name']!='warmup']
    intervals=[]
    for i in range(1,len(raw)):
        if not any(raw[i-1]['wall_ns']<=wall_ns(p['finished_at']) and raw[i]['wall_ns']+raw[i]['span_ns']>=wall_ns(p['planned_at']) for p in formal):continue
        for target in TARGETS[:2]:
            commands=sorted(set(re.findall(r'command="([^"]+)"','\n'.join(loaded[i][target]))))
            for command in commands:
                for kind in ('queue','execution'):
                    delta=command_delta(loaded[i-1][target],loaded[i][target],command,kind)
                    if delta is None or not delta['over_50ms']:continue
                    previous=next(s for s in raw[i-1]['scrapes'] if s['target']==target)
                    start=raw[i-1]['wall_ns']+previous['at_ns']-raw[i-1]['elapsed_ns'];end=raw[i]['wall_ns']+raw[i]['span_ns']
                    matches=[{'id':d['id'],'seq':d['seq'],'same_worker':target==f"worker-{d['worker']:02d}"} for d in slow if start-PAD_NS<=d['wall_interval_ns'][1] and d['wall_interval_ns'][0]<=end+PAD_NS]
                    intervals.append({'sample_indices':[i-1,i],'worker':target,'command':command,'kind':kind,
                                      'wall_bounds_ns':[start,end],**delta,'overlapping_slow_results':matches})
    return {'source_integrity_valid':True,'strict_latency_failure_retained':not summary['healthy_latency_slo_passed'],
            'clock':clock,'sampler_clock_offset_variation_ns':drift,'ordinary_results_examined':len(all_results),'over_100ms_results':slow,
            'slow_command_intervals':intervals,'command_intervals_without_observed_slow_partial':sum(not x['overlapping_slow_results'] for x in intervals),
            'scope':'offline association only; metric histograms cover all streams and completed commands in broad windows. No per-request queue/decode attribution or one-way cross-process latency.'}


def main():
    parser=argparse.ArgumentParser(description=__doc__);parser.add_argument('--archive',type=Path,required=True);parser.add_argument('--output',type=Path,required=True);args=parser.parse_args()
    if sha(args.archive)!=ARCHIVE_SHA:raise ValueError('wrong pinned archive')
    root=args.output.resolve();root.mkdir();evidence=root/'evidence';evidence.mkdir()
    with tarfile.open(args.archive) as tar:tar.extractall(evidence,filter='data')
    with (root/'verify.log').open('w') as log:subprocess.run([sys.executable,str(evidence/'verify.py')],stdout=log,stderr=subprocess.STDOUT,check=True)
    tools=root/'tools';tools.mkdir()
    for name in ('isolation_tail.py','test_isolation_tail.py','analyze.py','margin.py','pacing_analysis.py','run.py'):shutil.copy2(Path(__file__).parent/name,tools/name)
    result=analyze(evidence/'formal');save(root/'review.json',result)
    save(root/'provenance.json',{'archive_sha256':ARCHIVE_SHA,'no_new_measurement':True,'tools_sha256':{p.name:sha(p) for p in tools.iterdir()}})
    save(root/'manifest.json',{str(p.relative_to(root)):sha(p) for p in root.rglob('*') if p.is_file() and p.name!='manifest.json'})
    print('results examined',result['ordinary_results_examined'],'slow partials',len(result['over_100ms_results']),'slow command intervals',len(result['slow_command_intervals']),flush=True)


if __name__=='__main__':main()
