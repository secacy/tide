"""Collect matched combined/split diagnostics; preserve earlier sustained failures."""
import argparse
import os
from pathlib import Path
import shutil
import subprocess
from run import freeze,save,sha
from sustained import plan
from sustained_analysis import analyze
from pacing_analysis import analyze_pacing


def main():
    parser=argparse.ArgumentParser(description=__doc__);parser.add_argument('--model-dir',required=True,type=Path);parser.add_argument('--output',required=True,type=Path);parser.add_argument('--pilot',action='store_true');parser.add_argument('--flight',action='store_true')
    parser.add_argument('--topology',choices=('both','combined','split'),default='both');parser.add_argument('--arrivals-only',action='store_true');parser.add_argument('--heartbeats',action='store_true')
    args=parser.parse_args()
    if args.arrivals_only and args.pilot:parser.error('arrivals-only and pilot are separate fixed profiles')
    if args.heartbeats and not (args.pilot or args.arrivals_only):parser.error('heartbeats are bounded to pilot/arrivals-only profiles')
    order=('combined','split') if args.topology=='both' else (args.topology,)
    out=args.output.resolve();out.mkdir();freeze(out,args.model_dir.resolve());tools=out/'tools';tools.mkdir()
    for p in Path(__file__).parent.glob('*.py'):shutil.copy2(p,tools/p.name)
    save(out/'conditions.json',{'order':order,'same_workload':True,'pilot':args.pilot,'arrivals_only':args.arrivals_only,'heartbeats':args.heartbeats,'flight_recorder':args.flight,'probe_runtime_trace_only':True,'events_per_case':8192,
        'pilot_injection':'split pilot-000 Read offset=32000 delays75ms' if args.pilot else None,'scope':'one matched diagnostic pair; not a capacity baseline or causal proof'})
    base_env=os.environ|{'TIDE_SOAK_PCM':str(out/'input.pcm'),'TIDE_SHERPA_MODEL_DIR':str(args.model_dir.resolve()),'TIDE_SHERPA_WORKER_BIN':str(out/'bin/worker')}
    with (out/'references.log').open('w') as log:
        result=subprocess.run([str(out/'bin/driver'),'-test.run=^TestRealSustainedReferences$','-test.v','-test.timeout=3m'],env=base_env|{'TIDE_SOAK_REFERENCE_OUTPUT':str(out/'references')},stdout=log,stderr=subprocess.STDOUT,timeout=200)
    if result.returncode:raise RuntimeError('independent references failed')
    rows=[]
    for name in order:
        directory=out/name;directory.mkdir();p=plan(args.pilot);p['split_gateway']=name=='split';save(directory/'plan.json',p)
        if args.arrivals_only:
            p['phases']=[phase for phase in p['phases'] if phase['name'] in ('warmup','arrivals')]
            p['scope']='one pre-registered focused arrivals diagnostic; not a replacement sustained capacity test';save(directory/'plan.json',p)
        shutil.copytree(out/'references',directory/'references');shutil.copy2(out/'input.pcm',directory/'input.pcm')
        env=base_env|{'TIDE_PACING_OUTPUT':str(directory/'candidate'),'TIDE_SOAK_PLAN':str(directory/'plan.json'),'TIDE_PACING_SPLIT':'1' if name=='split' else '0','TIDE_PACING_INJECT':'1' if args.pilot and name=='split' else '0','TIDE_PACING_FLIGHT':'1' if args.flight else '0','TIDE_PACING_HEARTBEATS':'1' if args.heartbeats else '0'}
        print('running '+name,flush=True)
        with (directory/'driver.log').open('w') as log:
            result=subprocess.run([str(out/'bin/driver'),'-test.run=^TestRealPacingDiagnostic$','-test.v','-test.timeout=18m'],env=env,stdout=log,stderr=subprocess.STDOUT,timeout=1100)
        if result.returncode:
            save(out/'failure.json',{'topology':name,'exit_code':result.returncode,'no_replacement':True});raise RuntimeError(name+' failed')
        validation=analyze(directory);timelines=analyze_pacing(directory);save(directory/'summary.json',validation);save(directory/'pacing.json',timelines)
        row={'topology':name,'passed_original_gates':validation['passed'],'gate_failures':validation['reasons'],'timeline_valid':timelines['valid'],
             'phases':[{'name':p['name'],'max_lag_ns':p['max_lag_ns'],'late_chunks':p['late_chunks']} for p in timelines['phases'] if p['realtime']]}
        rows.append(row);save(out/'comparison.json',rows);print(row,flush=True)
        if not timelines['valid']:raise RuntimeError('diagnostic linkage/clock/topology validation failed')
        if args.pilot and name=='split':
            injected=next(c for p in timelines['phases'] if p['name']=='pilot' for c in p['cases'] if c['id']=='pilot-000')
            assert injected['worst']['read_ns']>=70_000_000 and injected['max_lag_ns']>=70_000_000,'controlled source delay was not diagnosed'
    save(out/'manifest.json',{str(p.relative_to(out)):sha(p) for p in out.rglob('*') if p.is_file() and p.name!='manifest.json'})

if __name__=='__main__':main()
