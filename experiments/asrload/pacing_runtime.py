"""Match same-process pacing intervals to STW ranges in a parsed Go trace."""
import argparse
from bisect import bisect_left
import json
from pathlib import Path
import re
import statistics
import subprocess

TIME=re.compile(r' Time=(\d+)')
NAME=re.compile(r' Name="([^"]+)"')
ANCHOR=re.compile(r'Category="pacing.anchor" Message="case=([^ ]+) elapsed_ns=(\d+)"')
WRITE=re.compile(r'Category="pacing.write" Message="case=([^ ]+) offset=(\d+) start_ns=(\d+) end_ns=(\d+)"')
READ=re.compile(r'Category="pacing.read" Message="case=([^ ]+) offset=(\d+) start_ns=(\d+) end_ns=(\d+)"')
GID=re.compile(r' G=(\d+) ')
STATE=re.compile(r'GoID=(\d+) ([A-Za-z]+)->([A-Za-z]+) Reason="([^"]*)"')

def parse_trace(tool,raw,parsed):
    """Use the current Go trace parsed-event mode, retaining stderr on failure."""
    with Path(parsed).open('w') as output:
        subprocess.run([str(tool),'-d=parsed',str(raw)],stdout=output,stderr=subprocess.PIPE,check=True)


def overlap(a,b,c,d):return max(0,min(b,d)-max(a,c))


def wall_at_elapsed(points,elapsed):
    index=bisect_left([p['elapsed_ns'] for p in points],elapsed)
    if index<len(points) and points[index]['elapsed_ns']==elapsed:return points[index]['wall_ns']
    if index==0 or index==len(points):return None
    a,b=points[index-1],points[index]
    return a['wall_ns']+(elapsed-a['elapsed_ns'])*(b['wall_ns']-a['wall_ns'])//(b['elapsed_ns']-a['elapsed_ns'])


def intervals_near(history,start,end,before_read_end):
    out=[]
    for a,b in zip(history,history[1:]):
        if b['at_ns']-a['at_ns']>=1_000_000 and b['at_ns']>=start-200_000_000 and a['at_ns']<=end:
            out.append({'start_ns':a['at_ns'],'end_ns':b['at_ns'],'state':a['state'],'reason':a['reason'],'stack':a['stack'],
                        'before_read_overlap_ns':overlap(a['at_ns'],b['at_ns'],start,before_read_end)})
    return out


def inspect(parsed,phase):
    anchors=[];active={};ranges=[];writes={};reads={};states={};current=None;first=None;last=None;pending_location=False
    with Path(parsed).open() as file:
        for line in file:
            at=TIME.search(line)
            if not at:
                if current is not None and line.strip()=='Stack=' and current['stack']:
                    current=None
                if current is not None and ' @ ' in line:
                    pending_location=len(current['stack'])<10
                    if pending_location:current['stack'].append(line.strip().split(' @ ')[0])
                elif current is not None and current['stack'] and pending_location and re.search(r'\.go:\d+$',line.strip()):
                    current['stack'][-1]+=' ('+line.strip()+')'
                    pending_location=False
                continue
            current=None
            at=int(at[1]);first=at if first is None else min(first,at);last=at if last is None else max(last,at);anchor=ANCHOR.search(line)
            if anchor:anchors.append(at-int(anchor[2]))
            write=WRITE.search(line)
            if write:
                gid=GID.search(line);writes[(write[1],int(write[2]))]={'trace_ns':at,'writer_goroutine':int(gid[1]) if gid else None}
            read=READ.search(line)
            if read:
                gid=GID.search(line);reads[(read[1],int(read[2]))]={'trace_ns':at,'source_goroutine':int(gid[1]) if gid else None,
                    'start_ns':int(read[3]),'end_ns':int(read[4])}
            state=STATE.search(line)
            if state:
                current={'at_ns':at,'state':state[3],'reason':state[4],'stack':[]}
                states.setdefault(int(state[1]),[]).append(current)
            name=NAME.search(line)
            if name and name[1].startswith('stop-the-world'):
                if ' RangeBegin ' in line:active[name[1]]=at
                if ' RangeEnd ' in line and name[1] in active:ranges.append({'name':name[1],'start_ns':active.pop(name[1]),'end_ns':at})
    if not anchors:return {'valid_alignment':False,'reason':'no client-process anchors (expected for Gateway-only trace)',
        'stw_count':len(ranges),'max_stw_ns':max((r['end_ns']-r['start_ns'] for r in ranges),default=None),
        'interpretation':'Gateway-local ranges only; not aligned by subtracting a client epoch.'}
    shift=round(statistics.median(anchors));late=[];uncovered=[]
    for case in phase['cases']:
        for chunk in case['late_chunks']:
            start=shift+chunk['plan_ns'];end=shift+chunk['write_start_ns']
            if first is None or start<first or end>last:
                uncovered.append({'case':case['id'],'offset':chunk['offset']});continue
            matching=[r|{'overlap_ns':overlap(start,end,r['start_ns'],r['end_ns'])} for r in ranges if overlap(start,end,r['start_ns'],r['end_ns'])]
            writer=writes.get((case['id'],chunk['offset']));history=states.get(writer['writer_goroutine'],[]) if writer else []
            read=reads.get((case['id'],chunk['offset']));source_history=states.get(read['source_goroutine'],[]) if read else []
            read_end=shift+chunk['read_start_ns'];end_write=shift+chunk['write_end_ns']
            intervals=intervals_near(history,start,end_write,read_end)
            late.append({'case':case['id'],'offset':chunk['offset'],'write_lag_ns':chunk['write_lag_ns'],
                'before_read_ns':chunk['before_read_ns'],'read_ns':chunk['read_ns'],'after_read_to_write_ns':chunk['after_read_to_write_ns'],
                'write_call_ns':chunk['write_call_ns'],'stw_overlap_ns':sum(r['overlap_ns'] for r in matching),'stw_ranges':matching,
                'runtime_write_log':writer,'writer_intervals_near_lag':intervals,
                'runtime_read_log':read,'read_log_matches_timeline':bool(read and read['start_ns']==chunk['read_start_ns'] and read['end_ns']==chunk['read_end_ns']),
                'source_intervals_near_lag':intervals_near(source_history,start,end_write,read_end)})
    return {'valid_alignment':True,'anchors':len(anchors),'alignment_spread_ns':max(anchors)-min(anchors),
        'trace_minus_process_epoch_ns':shift,'late_chunks':late,'uncovered_late_chunks':uncovered,'trace_start_ns':first,'trace_end_ns':last,'stw_count':len(ranges),
        'max_stw_ns':max((r['end_ns']-r['start_ns'] for r in ranges),default=None),
        'interpretation':'Temporal overlap is not causal attribution. These clocks belong to the same client process.'}


def inspect_heartbeats(candidate,phases):
    candidate=Path(candidate);all_beats={};errors=[];client_points=[]
    meta=json.loads((candidate/'client-meta.json').read_text())
    for role in ('client','peer'):
        path=candidate/(role+'-beats.json')
        if not path.exists():return {'valid':False,'errors':['missing_heartbeat:'+role]}
        data=json.loads(path.read_text());points=data['points'];gaps=[];previous={'elapsed_ns':0,'wall_ns':data['epoch_wall_ns']};max_step=0
        if role=='client':client_points=points
        if not points:errors.append('empty_heartbeat:'+role)
        if len(points)>data['limit']:errors.append('heartbeat_overflow:'+role)
        drift=max((abs(p['wall_ns']-data['epoch_wall_ns']-p['elapsed_ns']) for p in points),default=0)
        for point in points:
            if previous:
                gap=point['elapsed_ns']-previous['elapsed_ns']
                max_step=max(max_step,abs(point['wall_ns']-previous['wall_ns']-gap))
                if gap<=0:errors.append('non_monotonic:'+role)
                if gap>50_000_000:gaps.append({'gap_ns':gap,'wall_start_ns':previous['wall_ns'],'wall_end_ns':point['wall_ns']})
            previous=point
        if max_step>5_000_000:errors.append('wall_step:'+role)
        all_beats[role]={'pid':data['pid'],'samples':len(points),'max_wall_drift_ns':drift,'gaps_over_50ms':gaps,
                         'max_interval_wall_step_ns':max_step,
                         'first_wall_ns':points[0]['wall_ns'] if points else None,'last_wall_ns':points[-1]['wall_ns'] if points else None,
                         'epoch_wall_ns':data['epoch_wall_ns']}
    if all_beats['client']['pid']!=meta['pid'] or all_beats['peer']['pid']==meta['pid']:errors.append('heartbeat_process_identity')
    late=[]
    for phase in phases:
        for case in phase['cases']:
            for ch in case['late_chunks']:
                start=wall_at_elapsed(client_points,ch['plan_ns']);end=wall_at_elapsed(client_points,ch['read_start_ns'])
                window={}
                for role,data in all_beats.items():
                    covered=start is not None and end is not None and data['first_wall_ns'] is not None and data['first_wall_ns']<=start<=end<=data['last_wall_ns']
                    if not covered:errors.append('heartbeat_window_not_covered:'+case['id']+':'+role)
                    aligned=covered and all(d['max_interval_wall_step_ns']<=5_000_000 for d in all_beats.values())
                    window[role]={'covered':covered,'wall_alignment_eligible':aligned,'overlapping_gaps':[g for g in data['gaps_over_50ms'] if overlap(start,end,g['wall_start_ns'],g['wall_end_ns'])] if aligned else []}
                late.append({'case':case['id'],'offset':ch['offset'],'before_read_ns':ch['before_read_ns'],'wall_plan_ns':start,'wall_read_start_ns':end,'heartbeats':window})
    return {'valid':not errors,'errors':sorted(set(errors)),'processes':all_beats,'late_chunks':late,
            'scope':'within-process monotonic gaps; coarse same-host wall correlation only. Shared gaps do not prove host suspension.'}


def main():
    parser=argparse.ArgumentParser(description=__doc__);parser.add_argument('collection',type=Path);parser.add_argument('--trace-tool',type=Path,required=True);args=parser.parse_args()
    root=args.collection;all_results={}
    conditions=json.loads((root/'conditions.json').read_text())
    for topology in conditions['order']:
        pacing=json.loads((root/topology/'pacing.json').read_text());out={}
        for phase in pacing['phases']:
            name=phase['name'];trace=root/topology/'candidate'/f'{name}-runtime.trace'
            if not trace.exists():continue
            parsed=root/topology/(name+'-runtime.parsed.txt')
            with parsed.open('w') as file:subprocess.run([str(args.trace_tool),'-d=parsed',str(trace)],stdout=file,check=True)
            out[name]=inspect(parsed,phase)
        anomaly=root/topology/'candidate/anomaly-runtime.trace'
        if anomaly.exists():
            metadata=json.loads((anomaly.parent/'anomaly.json').read_text())
            if metadata['error']:raise RuntimeError('invalid flight snapshot: '+metadata['error'])
            parsed=root/topology/'anomaly-runtime.parsed.txt'
            with parsed.open('w') as file:subprocess.run([str(args.trace_tool),'-d=parsed',str(anomaly)],stdout=file,check=True)
            out['anomaly']=inspect(parsed,{'cases':[c for p in pacing['phases'] for c in p['cases']]})
        gateway=root/topology/'candidate/gateway/gateway-runtime.trace'
        if gateway.exists():
            parsed=root/topology/'gateway-runtime.parsed.txt'
            with parsed.open('w') as file:subprocess.run([str(args.trace_tool),'-d=parsed',str(gateway)],stdout=file,check=True)
            out['gateway']=inspect(parsed,{'cases':[]})
        if conditions.get('heartbeats'):out['heartbeats']=inspect_heartbeats(root/topology/'candidate',pacing['phases'])
        all_results[topology]=out
    (root/'runtime-comparison.json').write_text(json.dumps(all_results,indent=2)+'\n')
    for topology,phases in all_results.items():
        for name,r in phases.items():print(topology,name,'alignment spread ns',r.get('alignment_spread_ns'),'late chunks',len(r.get('late_chunks',[])),'max STW ns',r.get('max_stw_ns'))

if __name__=='__main__':main()
