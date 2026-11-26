"""Fixed off/on/on/off comparison using one non-race build; no replacement runs."""
import argparse
import json
import os
from pathlib import Path
import shutil
import subprocess

from command_chain import analyze
from run import freeze, save, sha

ORDER=(('off-1',False),('on-1',True),('on-2',True),('off-2',False))


def compare(points):
    if list(points)!=[name for name,_ in ORDER]:raise ValueError('incomplete registered order')
    mechanism={};pairs=[]
    for name,fused in ORDER:
        p=points[name];c=p['formal_command_counts']
        if p['fuse_accept_ready']!=fused:raise ValueError('wrong observed mode')
        expected={'accept_ready':1600,'ready':528,'decode_snapshot':520,'finish':8,'result':8,'release_segment':8} if fused else {'accept':1600,'ready':2128,'decode_snapshot':520,'finish':8,'result':8,'release_segment':8}
        mechanism[name]={'passed':c==expected,'actual':c,'expected':expected}
    for off,on in (('off-1','on-1'),('off-2','on-2')):
        baseline,candidate=points[off],points[on]
        rows={}
        for kind in ('partial','segment_end_final'):
            a=baseline['distributions'][kind]['end_to_end_seconds'];b=candidate['distributions'][kind]['end_to_end_seconds']
            rows[kind]={k:{'off_seconds':a[k],'on_seconds':b[k],'change_seconds':b[k]-a[k],'reduction_fraction':(a[k]-b[k])/a[k] if a[k] else None} for k in ('p50','p95','p99','max')}
        eligible=all(p['valid'] and p['pacing_valid'] for p in (baseline,candidate)) and all(mechanism[n]['passed'] for n in (off,on))
        pairs.append({'off':off,'on':on,'eligible_for_performance_comparison':eligible,'both_response_slos_passed':baseline['response_slo_passed'] and candidate['response_slo_passed'],'end_to_end':rows})
    return {'mechanism':mechanism,'pairs':pairs,'scope':'Two opposite-order short pairs, direct gRPC only; fewer observer callbacks are part of measured change. No statistical or production-capacity claim.'}


def main():
    parser=argparse.ArgumentParser(description=__doc__);parser.add_argument('--model-dir',type=Path,required=True);parser.add_argument('--output',type=Path,required=True);args=parser.parse_args()
    root=args.output.resolve();root.mkdir();freeze(root,args.model_dir.resolve());tools=root/'tools';tools.mkdir()
    for p in Path(__file__).parent.glob('*.py'):shutil.copy2(p,tools/p.name)
    save(root/'conditions.json',{'order':[{'point':n,'fuse_accept_ready':b} for n,b in ORDER],'one_build':True,'fresh_workers_per_point':True,'workers':2,'streams_per_worker':4,'threads':2,'chunk_bytes':3200,'seconds':20,'warmup_cases':8,'formal_cases':8,'no_replacement':True,'scope':'direct gRPC latency comparison; no Gateway/capacity claim'})
    env=os.environ|{'TIDE_SOAK_PCM':str(root/'input.pcm'),'TIDE_SHERPA_MODEL_DIR':str(args.model_dir.resolve())}
    with (root/'references.log').open('w') as log:
        result=subprocess.run([str(root/'bin/driver'),'-test.run=^TestRealSustainedReferences$','-test.v','-test.timeout=150s'],env=env|{'TIDE_SOAK_REFERENCE_OUTPUT':str(root/'references')},stdout=log,stderr=subprocess.STDOUT,timeout=165)
    if result.returncode:save(root/'failure.json',{'phase':'references','exit_code':result.returncode});raise RuntimeError('reference generation failed')
    points={}
    for name,fused in ORDER:
        directory=root/name;directory.mkdir();shutil.copy2(root/'input.pcm',directory/'input.pcm');shutil.copytree(root/'references',directory/'references');save(directory/'conditions.json',{'fuse_accept_ready':fused})
        environment=env|{'TIDE_CHAIN_OUT':str(directory/'candidate'),'TIDE_CHAIN_FUSE_ACCEPT_READY':str(fused).lower()}
        print('running '+name,flush=True)
        with (directory/'driver.log').open('w') as log:
            result=subprocess.run([str(root/'bin/driver'),'-test.run=^TestRealCommandChain$','-test.v','-test.timeout=150s'],env=environment,stdout=log,stderr=subprocess.STDOUT,timeout=165)
        if result.returncode:save(root/'failure.json',{'point':name,'exit_code':result.returncode});raise RuntimeError('preserve failed point: '+name)
        p=analyze(directory);points[name]=p;save(directory/'summary.json',p)
        print(name,'valid',p['valid'],'pacing',p['pacing_valid'],'SLO',p['response_slo_passed'],'partial P95 ms',p['distributions']['partial']['end_to_end_seconds']['p95']*1000,flush=True)
        if not p['valid']:save(root/'failure.json',{'point':name,'errors':p['errors']});raise RuntimeError('linkage invalid; do not replace')
    save(root/'comparison.json',compare(points));save(root/'manifest.json',{str(p.relative_to(root)):sha(p) for p in root.rglob('*') if p.is_file() and p.name!='manifest.json'})
    print(json.dumps(json.loads((root/'comparison.json').read_text()),indent=2),flush=True)


if __name__=='__main__':main()
