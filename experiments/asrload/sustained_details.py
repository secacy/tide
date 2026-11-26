"""Describe per-segment latency and idle trends; never rewrite the run's gates."""
import argparse
import json
from pathlib import Path
from analyze import metrics, quantiles, timestamp
from sustained_analysis import measurements


def details(root):
    root=Path(root);candidate=root/'candidate';summary=json.loads((root/'summary.json').read_text())
    records=json.loads((candidate/'phases.json').read_text())
    raw=[json.loads(s) for s in (candidate/'metrics/samples.jsonl').read_text().splitlines()]
    loaded=[{s['target']:metrics(candidate/'metrics'/s['file']) for s in r['scrapes'] if not s.get('error')} for r in raw]
    long=next((r for r in records if r['name']=='long'),None);windows=[]
    if long:
        groups={};flow_groups={}
        for path in (candidate/'cases').glob('long-*.json'):
            case=json.loads(path.read_text())
            for sample in case['client']['ResultLatencies']['samples']:
                if sample['status']=='measured':
                    window=(int(sample['end_offset'])-1)//640000;kind=sample['kind']
                    groups.setdefault(window,{}).setdefault(kind,[]).append(sample['seconds'])
                    flow_groups.setdefault((window,case['id']),{}).setdefault(kind,[]).append(sample['seconds'])
        for window,kinds in sorted(groups.items()):
            flow_p95=[quantiles(g['audio_partial'])['p95'] for (w,_),g in flow_groups.items() if w==window and 'audio_partial' in g]
            start=timestamp(long['planned_at'])+window*20
            end=timestamp(long['finished_at']) if window==5 else start+20
            windows.append({'segment':window+1,'response_seconds':{k:quantiles(v) for k,v in kinds.items()},
                'worst_stream_partial_p95_seconds':max(flow_p95,default=None),'measurement':measurements(raw,loaded,start,end)})
    idle=[{'phase':r['name'],**r['idle'],'ledger_zero':r['idle_zero_verified']} for r in summary['phases']]
    formal=[p for p in summary['phases'] if p['realtime']]
    return {'per_segment_long':windows,'idle_trend':idle,'formal_phase_partial_p95_seconds':{p['name']:p['response_seconds'].get('audio_partial',{}).get('p95') for p in formal},
        'failed_cases':[{'phase':p['name'],**c} for p in formal for c in p['cases'] if not c['passed']],
        'interpretation':'RSS/heap residency is observational. Ledger zero and model close are separate facts; one run does not prove absence of leaks.'}


def main():
    parser=argparse.ArgumentParser(description=__doc__);parser.add_argument('collection',type=Path);args=parser.parse_args()
    value=details(args.collection);(args.collection/'details.json').write_text(json.dumps(value,indent=2)+'\n')
    print('failed formal cases:',[(c['id'],c['reasons']) for c in value['failed_cases']])
    for w in value['per_segment_long']:print('segment',w['segment'],'P95 ms',w['response_seconds']['audio_partial']['p95']*1000,'worst flow P95 ms',w['worst_stream_partial_p95_seconds']*1000)
    for row in value['idle_trend']:print('idle',row['phase'],row['workers'],row['driver'])

if __name__=='__main__':main()
