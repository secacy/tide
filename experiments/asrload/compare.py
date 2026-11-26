"""Post-process routing facts and paired deployment costs; never change gates."""
import argparse
import json
from pathlib import Path
from analyze import metrics, timestamp


def routing(point):
    run=json.loads((point/'run.json').read_text())
    count=run['worker_count'];n=run['streams']
    distribution=json.loads((point/'rpc-distribution.json').read_text())
    facts={'worker_count':count,'warmup_plus_measured_rpc_per_worker':distribution,
           'expected_rpc_per_worker':2*n//count,'model_created':0,'model_closed':0}
    for i in range(count):
        for line in (point/f'worker-{i:02d}/server.log').read_text().splitlines():
            try:event=json.loads(line)
            except json.JSONDecodeError:continue
            for kind in ('model_created','model_closed'):
                facts[kind]+=event.get('msg')==kind
    if run['mode']=='shared':
        maxima=[0]*count;balanced=0
        for line in (point/'metrics/samples.jsonl').read_text().splitlines():
            sample=json.loads(line)
            if not timestamp(run['planned_at'])<=sample['wall_ns']/1e9<=timestamp(run['finished_at']):continue
            active={}
            for s in sample['scrapes']:
                if s['target'].startswith('worker-') and not s.get('error'):
                    m=metrics(point/'metrics'/s['file'])
                    if 'tide_asr_executor_sessions' in m:active[s['target']]=m['tide_asr_executor_sessions']
            for i in range(count):maxima[i]=max(maxima[i],active.get(f'worker-{i:02d}',0))
            balanced+=len(active)==count and all(v==n//count for v in active.values())
        facts.update({'peak_sessions_per_worker':maxima,'cycles_all_workers_at_expected_load':balanced})
    return facts


def main():
    parser=argparse.ArgumentParser(description=__doc__);parser.add_argument('collection',type=Path);args=parser.parse_args()
    root=args.collection;rows=json.loads((root/'report.json').read_text());routes={}
    for row in rows:
        facts=routing(root/row['point']);routes[row['point']]=facts
        assert facts['warmup_plus_measured_rpc_per_worker']==[facts['expected_rpc_per_worker']]*facts['worker_count']
        assert facts['model_created']==facts['model_closed']==facts['worker_count']
        if row['mode']=='shared':assert facts['cycles_all_workers_at_expected_load']>0
    pairs=[]
    for repeat in (1,2):
        group={r['topology']:r for r in rows if r['phase']=='deployment' and r['repeat']==repeat}
        baseline=group['resident-8'];single=group['shared-1'];hybrid=group['shared-2']
        b=baseline['resources']['workers'];h=hybrid['resources']['workers']
        pairs.append({'repeat':repeat,'baseline':baseline['point'],'one_model':single['point'],'two_models':hybrid['point'],
            'rss_peak_reduction_vs_resident':1-h['rss_peak_mib']/b['rss_peak_mib'],
            'cpu_seconds_reduction_vs_resident':1-h['cpu_seconds']/b['cpu_seconds'],
            'partial_p95_seconds':{k:r['response_seconds']['audio_partial']['p95'] for k,r in group.items()},
            'two_models_primary_passed':hybrid['passed'],'two_models_all_stream_p95_passed':hybrid['all_stream_p95_passed']})
    (root/'comparison.json').write_text(json.dumps({'routing':routes,'pairs':pairs},indent=2)+'\n')
    print(json.dumps(pairs,indent=2))

if __name__=='__main__':main()
