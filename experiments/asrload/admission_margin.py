"""Fixed two models, two native threads, four/three/three/four streams per model."""
import argparse
import json
import os
from pathlib import Path
import shutil
import subprocess

from run import freeze, save, sha
from thread_sweep import point_summary as chain_summary

ORDER=(('four-1',4),('three-1',3),('three-2',3),('four-2',4))


def point_summary(root):
    p=chain_summary(root)
    worst=max(c['partial_distribution']['p95'] for c in p['cases'])
    p['worst_case_partial_p95_seconds']=worst
    p['headroom_to_100ms_seconds']=.1-worst
    p['meets_20ms_headroom_target']=p['response_slo_passed'] and worst<=.08
    p['cpu_core_equivalents_per_active_stream']=p['resources']['cpu_core_equivalents']/(2*p['streams_per_worker']) if p['resources']['cpu_core_equivalents'] is not None else None
    return p


def eligible(p):
    return all(p[k] for k in ('valid','pacing_valid','mechanism_valid')) and p['resources']['valid']


def compare(points):
    if list(points)!=[n for n,_ in ORDER]:raise ValueError('incomplete registered order')
    for name,streams in ORDER:
        p=points[name]
        if p['streams_per_worker']!=streams or p['threads']!=2 or p['fuse_accept_ready']:raise ValueError('observed configuration differs from registered point')
    pairs=[]
    for base,candidate in (('four-1','three-1'),('four-2','three-2')):
        a,b=points[base],points[candidate]
        rows={}
        for kind in ('partial','segment_end_final'):
            aq=a['distributions'][kind]['end_to_end_seconds'];bq=b['distributions'][kind]['end_to_end_seconds']
            rows[kind]={k:{'four_seconds':aq[k],'three_seconds':bq[k],'change_seconds':bq[k]-aq[k]} for k in ('p50','p95','p99','max')}
        pairs.append({'four':base,'three':candidate,'eligible':eligible(a) and eligible(b),
                      'both_response_slos_passed':a['response_slo_passed'] and b['response_slo_passed'],
                      'headroom_change_seconds':b['headroom_to_100ms_seconds']-a['headroom_to_100ms_seconds'],
                      'end_to_end':rows})
    candidate_ready=all(p['eligible'] and p['headroom_change_seconds']>0 for p in pairs) and all(points[n]['meets_20ms_headroom_target'] for n in ('three-1','three-2'))
    return {'pairs':pairs,'six_stream_candidate_for_sustained_validation':candidate_ready,
            'admitted_streams':{'four_per_model':8,'three_per_model':6,'reduction_fraction':.25},
            'scope':'fewer concurrent inputs at fixed two models; no same-load optimization or sustained capacity claim. Warmup stream count also differs.'}


def main():
    parser=argparse.ArgumentParser(description=__doc__);parser.add_argument('--model-dir',required=True,type=Path);parser.add_argument('--output',required=True,type=Path);args=parser.parse_args()
    root=args.output.resolve();root.mkdir();freeze(root,args.model_dir.resolve());tools=root/'tools';tools.mkdir()
    for p in Path(__file__).parent.glob('*.py'):shutil.copy2(p,tools/p.name)
    save(root/'conditions.json',{'order':[{'point':n,'streams_per_worker':s} for n,s in ORDER],'workers':2,'threads':2,'fuse_accept_ready':False,'one_build':True,'fresh_workers_per_point':True,'input_seconds':20,'chunk_bytes':3200,'sample_seconds':.5,'formal_cases_total':28,'warmup_cases_total':28,'warmup':'one full fast wave at point stream count','headroom_target_seconds':.02,'no_replacement':True})
    env=os.environ|{'TIDE_SOAK_PCM':str(root/'input.pcm'),'TIDE_SHERPA_MODEL_DIR':str(args.model_dir.resolve())}
    with (root/'references.log').open('w') as log:
        result=subprocess.run([str(root/'bin/driver'),'-test.run=^TestRealSustainedReferences$','-test.v','-test.timeout=150s'],env=env|{'TIDE_SOAK_REFERENCE_OUTPUT':str(root/'references')},stdout=log,stderr=subprocess.STDOUT,timeout=165)
    if result.returncode:save(root/'failure.json',{'phase':'references','exit_code':result.returncode});raise RuntimeError('reference failure; preserve log')
    points={}
    for name,streams in ORDER:
        directory=root/name;directory.mkdir();shutil.copy2(root/'input.pcm',directory/'input.pcm');shutil.copytree(root/'references',directory/'references')
        save(directory/'conditions.json',{'threads':2,'streams_per_worker':streams,'fuse_accept_ready':False})
        environment=env|{'TIDE_CHAIN_OUT':str(directory/'candidate'),'TIDE_CHAIN_THREADS':'2','TIDE_CHAIN_STREAMS_PER_WORKER':str(streams),'TIDE_CHAIN_FUSE_ACCEPT_READY':'false','TIDE_CHAIN_RESOURCES':'true'}
        print('running '+name,flush=True)
        with (directory/'driver.log').open('w') as log:
            result=subprocess.run([str(root/'bin/driver'),'-test.run=^TestRealCommandChain$','-test.v','-test.timeout=150s'],env=environment,stdout=log,stderr=subprocess.STDOUT,timeout=165)
        if result.returncode:save(root/'failure.json',{'point':name,'exit_code':result.returncode});raise RuntimeError('preserve failed point: '+name)
        p=point_summary(directory);points[name]=p;save(directory/'summary.json',p)
        print(name,'valid',p['valid'],'pacing',p['pacing_valid'],'resources',p['resources']['valid'],'SLO',p['response_slo_passed'],'worst case P95 ms',p['worst_case_partial_p95_seconds']*1000,flush=True)
        if not p['valid'] or not p['mechanism_valid']:save(root/'failure.json',{'point':name,'errors':p['errors'],'mechanism_valid':p['mechanism_valid']});raise RuntimeError('invalid evidence; do not replace')
    save(root/'comparison.json',compare(points));save(root/'manifest.json',{str(p.relative_to(root)):sha(p) for p in root.rglob('*') if p.is_file() and p.name!='manifest.json'})


if __name__=='__main__':main()
