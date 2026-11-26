"""One split-Gateway sustained pair, fixed four then three streams per model."""
import argparse
import json
import os
from pathlib import Path
import shutil
import subprocess

from pacing_analysis import analyze_pacing
from run import freeze, save, sha
from sustained import phase, plan
from sustained_analysis import analyze

ORDER=(('four',4),('three',3))
PERFORMANCE_REASONS={'ordinary_response_slo','flush_response_slo','completion_tail_slo','pacing'}


def build_plan(streams, pilot=False):
    if streams not in (3,4):raise ValueError('registered stream count must be three or four')
    n=2*streams;p=plan(pilot)
    p.update({'streams_per_worker':streams,'split_gateway':True,'idle_seconds':3 if pilot else 5,
              'scope':'finite split-Gateway margin validation; saturated phases differ by 6/8 streams; identical arrivals peak five'})
    p['phases']=[phase('warmup',[20]*n,realtime=False)]
    if pilot:p['phases'] += [phase('pilot',[4]*n)]
    else:p['phases'] += [phase(f'wave-{i}',[20]*n) for i in range(1,4)]+[phase('arrivals',[(20,40,20)[i%3] for i in range(18)],[6*i for i in range(18)]),phase('long',[120]*n),phase('probe',[20]*n)]
    return p


def response_windows(phases):
    windows=[]
    for p in phases:
        if not p['realtime']:continue
        for c in p['cases']:
            if c['seconds']<=20:continue
            for index,kinds in c['segment_windows'].items():
                q=kinds.get('audio_partial',{})
                windows.append({'phase':p['name'],'id':c['id'],'window':index,'partial':q,
                                'passed':bool(q.get('count')) and q['p95']<=.1 and q['p99']<=.2})
    return windows


def point_summary(root):
    root=Path(root);p=analyze(root);timing=analyze_pacing(root);plan_data=json.loads((root/'plan.json').read_text());streams=plan_data['streams_per_worker']
    integrity=all(r.startswith('phase_failed:') for r in p['reasons'])
    for phase_data in p['phases']:
        integrity &= all(r=='sampling_invalid' or r.startswith('case_failed:') for r in phase_data['reasons'])
        integrity &= all(set(c['reasons'])<=PERFORMANCE_REASONS for c in phase_data['cases'])
    integrity &= timing['valid']
    ready=json.loads((root/'candidate/gateway/ready.json').read_text())
    configuration=ready.get('streams_per_worker')==streams and ready.get('max_sessions')==2*streams
    pids=[timing['client_pid'],timing['gateway_pid']]
    workers=json.loads((root/'candidate/workers-meta.json').read_text())
    configuration &= len(workers)==2
    pids += [w['pid'] for w in workers]
    for i in range(2):
        events=[]
        for line in (root/f'candidate/worker-{i:02d}/server.log').read_text().splitlines():
            try:events.append(json.loads(line))
            except json.JSONDecodeError:pass
        starts=[e for e in events if e.get('msg')=='listening']
        configuration &= len(starts)==1 and all(e.get('max_sessions')==streams and e.get('threads')==2 and e.get('fuse_accept_ready') is False and e.get('model_lifecycle')=='shared' for e in starts)
    configuration &= len(set(pids))==4 and len({w['address'] for w in workers})==2
    windows=response_windows(p['phases'])
    formal=[c for phase_data in p['phases'] if phase_data['realtime'] for c in phase_data['cases']]
    per_case=[c['response_seconds'].get('audio_partial',{}).get('p95') for c in formal]
    per_window=[w['partial'].get('p95') for w in windows]
    worst=max((v for v in per_case+per_window if v is not None),default=None)
    p.update({'streams_per_worker':streams,'integrity_valid':bool(integrity),'configuration_valid':bool(configuration),
              'pacing_timeline_valid':timing['valid'],'pacing':[{k:v for k,v in phase_data.items() if k!='cases'} for phase_data in timing['phases']],
              'window_response_slo_passed':all(w['passed'] for w in windows),'windows':windows,
              'worst_case_or_window_p95_seconds':worst,'headroom_to_100ms_seconds':.1-worst if worst is not None else None,
              'process_pids':pids})
    p['sustained_validation_passed']=p['passed'] and integrity and configuration and timing['valid'] and p['window_response_slo_passed']
    p['meets_20ms_headroom_target']=bool(p['sustained_validation_passed'] and worst is not None and worst<=.08)
    return p


def compare(points):
    if list(points)!=[n for n,_ in ORDER]:raise ValueError('incomplete registered order')
    for name,streams in ORDER:
        if points[name]['streams_per_worker']!=streams:raise ValueError('observed stream count differs from plan')
    return {'points':{n:{k:p[k] for k in ('streams_per_worker','formal_attempts','integrity_valid','configuration_valid','pacing_timeline_valid','sustained_validation_passed','meets_20ms_headroom_target','headroom_to_100ms_seconds')} for n,p in points.items()},
            'scope':'one ordered sustained validation pair; saturated phases admit eight versus six; arrivals identical with planned peak five. Not a capacity ceiling or a same-load optimization.'}


def main():
    parser=argparse.ArgumentParser(description=__doc__);parser.add_argument('--model-dir',required=True,type=Path);parser.add_argument('--output',required=True,type=Path);parser.add_argument('--pilot',action='store_true');args=parser.parse_args()
    root=args.output.resolve();root.mkdir();freeze(root,args.model_dir.resolve());tools=root/'tools';tools.mkdir()
    for p in Path(__file__).parent.glob('*.py'):shutil.copy2(p,tools/p.name)
    order=(('three',3),) if args.pilot else ORDER
    save(root/'conditions.json',{'order':list(order),'pilot':args.pilot,'one_build':True,'fresh_processes_per_point':True,'workers':2,'threads':2,'split_gateway':True,'flight_recorder':True,'probe_full_runtime_trace':True,'no_replacement':True})
    env=os.environ|{'TIDE_SOAK_PCM':str(root/'input.pcm'),'TIDE_SHERPA_MODEL_DIR':str(args.model_dir.resolve()),'TIDE_SHERPA_WORKER_BIN':str(root/'bin/worker')}
    with (root/'references.log').open('w') as log:
        result=subprocess.run([str(root/'bin/driver'),'-test.run=^TestRealSustainedReferences$','-test.v','-test.timeout=3m'],env=env|{'TIDE_SOAK_REFERENCE_OUTPUT':str(root/'references')},stdout=log,stderr=subprocess.STDOUT,timeout=200)
    if result.returncode:save(root/'failure.json',{'phase':'references','exit_code':result.returncode});raise RuntimeError('independent references failed')
    points={}
    for name,streams in order:
        directory=root/name;directory.mkdir();save(directory/'plan.json',build_plan(streams,args.pilot));shutil.copy2(root/'input.pcm',directory/'input.pcm');shutil.copytree(root/'references',directory/'references')
        environment=env|{'TIDE_PACING_OUTPUT':str(directory/'candidate'),'TIDE_SOAK_PLAN':str(directory/'plan.json'),'TIDE_PACING_SPLIT':'1','TIDE_PACING_FLIGHT':'1','TIDE_PACING_INJECT':'0','TIDE_PACING_HEARTBEATS':'0'}
        print('running '+name,flush=True)
        with (directory/'driver.log').open('w') as log:
            result=subprocess.run([str(root/'bin/driver'),'-test.run=^TestRealPacingDiagnostic$','-test.v','-test.timeout=18m'],env=environment,stdout=log,stderr=subprocess.STDOUT,timeout=1100)
        if result.returncode:save(root/'failure.json',{'point':name,'exit_code':result.returncode});raise RuntimeError('preserve infrastructure failure: '+name)
        p=point_summary(directory);points[name]=p;save(directory/'summary.json',p)
        print(name,'integrity',p['integrity_valid'],'config',p['configuration_valid'],'gates',p['sustained_validation_passed'],'20ms',p['meets_20ms_headroom_target'],'reasons',p['reasons'],flush=True)
        if not p['integrity_valid'] or not p['configuration_valid']:save(root/'failure.json',{'point':name,'reasons':p['reasons']});raise RuntimeError('invalid evidence; do not replace')
    if not args.pilot:save(root/'comparison.json',compare(points))
    save(root/'manifest.json',{str(p.relative_to(root)):sha(p) for p in root.rglob('*') if p.is_file() and p.name!='manifest.json'})


if __name__=='__main__':main()
