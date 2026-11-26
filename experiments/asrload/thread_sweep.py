"""Registered 2/1/4/4/1/2 thread comparison, fixed two models and eight streams."""
import argparse
from collections import defaultdict
import json
import math
import os
from pathlib import Path
import shutil
import statistics
import subprocess

from analyze import metrics, quantiles, timestamp
from command_chain import analyze
from run import freeze, save, sha

ORDER=(('two-1',2),('one-1',1),('four-1',4),('four-2',4),('one-2',1),('two-2',2))
COUNTS={'accept':1600,'ready':2128,'decode_snapshot':520,'finish':8,'result':8,'release_segment':8}


def resource_summary(root):
    """Validate raw collection; invalid resources never imply invalid business completion."""
    root=Path(root);directory=root/'candidate/resources'
    samples=[json.loads(line) for line in (directory/'samples.jsonl').read_text().splitlines()]
    errors=[];rss=[];cpu=[];bounds=[]
    for row in samples:
        if len(row['scrapes'])!=2 or {s['target'] for s in row['scrapes']}!={'worker-00','worker-01'} or any(s.get('error') for s in row['scrapes']):
            errors.append('scrape_failed');continue
        values=[metrics(directory/s['file']) for s in row['scrapes']]
        required=('process_resident_memory_bytes','process_cpu_seconds_total')
        if any(k not in v or not math.isfinite(v[k]) or v[k]<0 for v in values for k in required):
            errors.append('process_metric_invalid');continue
        rss.append(sum(v[required[0]] for v in values));cpu.append(sum(v[required[1]] for v in values))
    if len(samples)<2 or len(cpu)!=len(samples):errors.append('incomplete_resource_window')
    gaps=[(b['elapsed_ns']-a['elapsed_ns'])/1e9 for a,b in zip(samples,samples[1:])]
    if not gaps or any(not 0<g<=2 for g in gaps) or any(not 0<=r['span_ns']<=250_000_000 for r in samples):errors.append('sampling_timing')
    if samples and any(abs((s['wall_ns']-samples[0]['wall_ns'])-(s['elapsed_ns']-samples[0]['elapsed_ns']))>100_000_000 for s in samples):errors.append('sampling_clock_drift')
    if any(b<a for a,b in zip(cpu,cpu[1:])):errors.append('cpu_counter_reset')
    for worker in range(2):
        for path in (root/f'candidate/worker-{worker:02d}').glob('formal-*.json'):
            trace=json.loads(path.read_text());epoch=timestamp(trace['epoch'])
            bounds.extend(epoch+e['At']/1e9 for e in trace['events'] if e['kind'] in ('audio','send'))
    if not bounds or not samples or (samples[0]['wall_ns']+samples[0]['span_ns'])/1e9>min(bounds) or samples[-1]['wall_ns']/1e9<max(bounds):errors.append('formal_window_not_bracketed')
    window=(samples[-1]['elapsed_ns']-samples[0]['elapsed_ns'])/1e9 if len(samples)>1 else 0
    return {'valid':not errors,'errors':sorted(set(errors)),'samples':len(samples),'window_seconds':window,
            'max_gap_seconds':max(gaps,default=None),'rss_sampled_peak_mib':max(rss,default=0)/2**20,
            'cpu_seconds':cpu[-1]-cpu[0] if len(cpu)>1 else None,
            'cpu_core_equivalents':(cpu[-1]-cpu[0])/window if len(cpu)>1 and window>0 else None,
            'scope':'two Worker processes; formal wave plus about one second pre-send idle; sampled RSS, not native allocation accounting'}


def point_summary(root):
    root=Path(root);p=analyze(root);p['resources']=resource_summary(root)
    commands=defaultdict(list)
    for path in (root/'candidate').glob('worker-*/formal-*.json'):
        for e in json.loads(path.read_text())['events']:
            if e['kind']=='command':commands[e['name']].append(e)
    p['unique_commands']={kind:{'queue_seconds':quantiles([(e['Run']-e['Begin'])/1e9 for e in rows]),
                              'execution_seconds':quantiles([(e['At']-e['Run'])/1e9 for e in rows])} for kind,rows in sorted(commands.items())}
    partial=[r for c in p['cases'] for r in c['results'] if r['kind']=='partial']
    p['partial_means_seconds']={k:statistics.fmean(r[k] for r in partial) for k in ('queue_seconds','execution_seconds','ready_queue_seconds','decode_queue_seconds')} if partial else {}
    expected={k:(v//8)*(2*p['streams_per_worker']) for k,v in COUNTS.items()}
    p['mechanism_valid']=p['formal_command_counts']==expected and not p['fuse_accept_ready']
    return p


def compare(points):
    if list(points)!=[n for n,_ in ORDER]:raise ValueError('incomplete registered order')
    for name,threads in ORDER:
        if points[name]['threads']!=threads:raise ValueError('observed threads differ from plan')
    pairs=[]
    for base,others in (('two-1',('one-1','four-1')),('two-2',('one-2','four-2'))):
        for other in others:
            a,b=points[base],points[other]
            aq=a['distributions']['partial']['end_to_end_seconds'];bq=b['distributions']['partial']['end_to_end_seconds']
            pairs.append({'baseline':base,'candidate':other,
                          'eligible':all(p['valid'] and p['pacing_valid'] and p['mechanism_valid'] and p['resources']['valid'] for p in (a,b)),
                          'both_response_slos_passed':a['response_slo_passed'] and b['response_slo_passed'],
                          'partial':{k:{'baseline_seconds':aq[k],'candidate_seconds':bq[k],'change_seconds':bq[k]-aq[k]} for k in ('p50','p95','p99','max')}})
    return {'pairs':pairs,'scope':'two opposite-order short scans; no confidence or sustained-capacity claim; each point remains separate'}


def main():
    parser=argparse.ArgumentParser(description=__doc__);parser.add_argument('--model-dir',required=True,type=Path);parser.add_argument('--output',required=True,type=Path);args=parser.parse_args()
    root=args.output.resolve();root.mkdir();freeze(root,args.model_dir.resolve());tools=root/'tools';tools.mkdir()
    for p in Path(__file__).parent.glob('*.py'):shutil.copy2(p,tools/p.name)
    save(root/'conditions.json',{'order':[{'point':n,'threads':t} for n,t in ORDER],'one_build':True,'fresh_workers_per_point':True,'workers':2,'streams_per_worker':4,'fuse_accept_ready':False,'warmup_cases':8,'formal_cases':8,'input_seconds':20,'chunk_bytes':3200,'sample_seconds':.5,'no_replacement':True})
    env=os.environ|{'TIDE_SOAK_PCM':str(root/'input.pcm'),'TIDE_SHERPA_MODEL_DIR':str(args.model_dir.resolve())}
    with (root/'references.log').open('w') as log:
        result=subprocess.run([str(root/'bin/driver'),'-test.run=^TestRealSustainedReferences$','-test.v','-test.timeout=150s'],env=env|{'TIDE_SOAK_REFERENCE_OUTPUT':str(root/'references')},stdout=log,stderr=subprocess.STDOUT,timeout=165)
    if result.returncode:raise RuntimeError('reference failure; preserve log')
    points={}
    for name,threads in ORDER:
        directory=root/name;directory.mkdir();shutil.copy2(root/'input.pcm',directory/'input.pcm');shutil.copytree(root/'references',directory/'references')
        save(directory/'conditions.json',{'threads':threads,'fuse_accept_ready':False})
        environment=env|{'TIDE_CHAIN_OUT':str(directory/'candidate'),'TIDE_CHAIN_THREADS':str(threads),'TIDE_CHAIN_FUSE_ACCEPT_READY':'false','TIDE_CHAIN_RESOURCES':'true'}
        print('running '+name,flush=True)
        with (directory/'driver.log').open('w') as log:
            result=subprocess.run([str(root/'bin/driver'),'-test.run=^TestRealCommandChain$','-test.v','-test.timeout=150s'],env=environment,stdout=log,stderr=subprocess.STDOUT,timeout=165)
        if result.returncode:save(root/'failure.json',{'point':name,'exit_code':result.returncode});raise RuntimeError('preserve failed point: '+name)
        p=point_summary(directory);points[name]=p;save(directory/'summary.json',p)
        print(name,'valid',p['valid'],'pacing',p['pacing_valid'],'resources',p['resources']['valid'],'SLO',p['response_slo_passed'],'P95 ms',p['distributions']['partial']['end_to_end_seconds']['p95']*1000,flush=True)
        if not p['valid']:save(root/'failure.json',{'point':name,'errors':p['errors']});raise RuntimeError('invalid linkage; do not replace')
    save(root/'comparison.json',compare(points));save(root/'manifest.json',{str(p.relative_to(root)):sha(p) for p in root.rglob('*') if p.is_file() and p.name!='manifest.json'})


if __name__=='__main__':main()
