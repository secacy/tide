"""Complete bounded split-process selection, staircase, refinement and soak."""
import argparse
import json
import math
import os
from pathlib import Path
import shutil
import subprocess

from run import freeze,save,sha
from sustained import phase
from sustained_analysis import analyze
from pacing_analysis import analyze_pacing
from gateway_margin import response_windows,PERFORMANCE_REASONS


def make_plan(workers,streams,long=False):
    if not 1<=workers<=16 or streams not in (2,3,4):raise ValueError('invalid host topology')
    n=workers*streams
    phases=[phase('warmup',[20]*n,realtime=False),phase('wave-1',[20]*n),phase('wave-2',[20]*n)]
    if long:
        spacing=max(2,math.ceil(40/n))
        phases += [phase('arrivals',[(20,40)[i%2]for i in range(2*n)],[spacing*i for i in range(2*n)]),phase('long',[120]*n),phase('probe',[20]*n)]
    return {'worker_count':workers,'streams_per_worker':streams,'phases':phases,'idle_seconds':5,'split_gateway':True,'pilot':False}


def score(root):
    root=Path(root);p=analyze(root);timing=analyze_pacing(root);plan=json.loads((root/'plan.json').read_text());count=plan['worker_count'];s=plan['streams_per_worker']
    meta=json.loads((root/'candidate/workers-meta.json').read_text());ready=json.loads((root/'candidate/gateway/ready.json').read_text())
    config=len(meta)==count and ready['max_sessions']==count*s and ready['streams_per_worker']==s
    pids=[timing['client_pid'],timing['gateway_pid']]+[m['pid']for m in meta]
    config &= len(set(pids))==count+2
    for i in range(count):
        logs=[]
        for line in (root/f'candidate/worker-{i:02d}/server.log').read_text().splitlines():
            try:logs.append(json.loads(line))
            except json.JSONDecodeError:pass
        starts=[e for e in logs if e.get('msg')=='listening']
        config &= len(starts)==1 and all(e.get('max_sessions')==s and e.get('threads')==2 and e.get('model_lifecycle')=='shared' and e.get('fuse_accept_ready') is False for e in starts)
    integrity=all(r.startswith('phase_failed:')for r in p['reasons']) and config and timing['valid']
    quality=timing['valid']
    for ph in p['phases']:
        integrity &= all(r=='sampling_invalid' or r.startswith('case_failed:') for r in ph['reasons']) and all(set(c['reasons'])<=PERFORMANCE_REASONS for c in ph['cases'])
        quality &= ph['measurement']['valid'] and (not ph['realtime'] or all('pacing' not in c['reasons']for c in ph['cases']))
    windows=response_windows(p['phases'])
    cases=[c for ph in p['phases']if ph['realtime']for c in ph['cases']]
    worst=max([c['response_seconds'].get('audio_partial',{}).get('p95',float('inf'))for c in cases]+[w['partial'].get('p95',float('inf'))for w in windows])
    p.update(workers=count,streams_per_worker=s,configuration_valid=bool(config),integrity_valid=bool(integrity),quality_valid=bool(quality),worst_p95_seconds=worst,windows=windows,process_pids=pids)
    p['qualified']=bool(p['passed'] and integrity and quality and all(w['passed']for w in windows))
    return p


def choose(rows):
    for budget in (.08,.1):
        valid=[r for r in rows if r['qualified'] and r['worst_p95_seconds']<=budget]
        if valid:return max(r['streams_per_worker'] for r in valid)
    return None


def verify_resume(root, model):
    """Resume only offline failures of the same frozen experiment, never rebuild."""
    identity=json.loads((root/'identity.json').read_text())
    expected={'input.pcm':identity['input_sha256']}
    expected.update({'bin/'+name:digest for name,digest in identity['binaries'].items()})
    expected.update({'source/'+name:digest for name,digest in identity['source_sha256'].items()})
    manifest=json.loads((root/'manifest.json').read_text())
    references={name:digest for name,digest in manifest.items() if name.startswith('references/')}
    if not references:raise ValueError('missing frozen references; resume refused')
    expected.update(references)
    for name,digest in expected.items():
        if sha(root/name)!=digest:raise ValueError('frozen evidence changed: '+name)
    for name,digest in identity['model_sha256'].items():
        if sha(model/name)!=digest:raise ValueError('model changed: '+name)


def verify_reused_point(point, plan, root):
    """A completed observation may be reanalyzed, never relabeled or replaced."""
    if not (point/'candidate/completion.json').exists():raise ValueError('partial point: '+point.name)
    if json.loads((point/'plan.json').read_text())!=plan:raise ValueError('plan changed: '+point.name)
    if sha(point/'input.pcm')!=sha(root/'input.pcm'):raise ValueError('input changed: '+point.name)
    for reference in (root/'references').rglob('*'):
        if reference.is_file() and sha(point/'references'/reference.relative_to(root/'references'))!=sha(reference):
            raise ValueError('reference changed: '+point.name)


def main():
    parser=argparse.ArgumentParser(description=__doc__);parser.add_argument('--model-dir',type=Path,required=True);parser.add_argument('--output',type=Path,required=True);parser.add_argument('--resume',action='store_true');args=parser.parse_args()
    root=args.output.resolve();root.mkdir(exist_ok=args.resume)
    if args.resume:verify_resume(root,args.model_dir.resolve())
    else:freeze(root,args.model_dir.resolve())
    tool_dir=root/'tools'
    if args.resume:
        index=1
        while (root/f'postprocessing-tools-{index:02d}').exists():index+=1
        tool_dir=root/f'postprocessing-tools-{index:02d}'
    tool_dir.mkdir()
    for f in Path(__file__).parent.glob('*.py'):shutil.copy2(f,tool_dir/f.name)
    save(root/'conditions.json',{'selection':[2,3,4],'workers':[2,4,6,8,10,12,16],'headroom_seconds':.02,'long_validation':True,'fallback_points':1,'no_replacement':True})
    env=os.environ|{'TIDE_SOAK_PCM':str(root/'input.pcm'),'TIDE_SHERPA_MODEL_DIR':str(args.model_dir.resolve()),'TIDE_SHERPA_WORKER_BIN':str(root/'bin/worker')}
    with (root/('references-resume.log' if args.resume else 'references.log')).open('w')as log:
        (None if args.resume else subprocess.run([str(root/'bin/driver'),'-test.run=^TestRealSustainedReferences$','-test.timeout=3m'],env=env|{'TIDE_SOAK_REFERENCE_OUTPUT':str(root/'references')},stdout=log,stderr=subprocess.STDOUT,timeout=200,check=True))
    results={}
    def run(name,w,s,long=False):
        point=root/name
        reused=point.exists()
        if reused and (not args.resume or not (point/'candidate/completion.json').exists()):raise RuntimeError('refuse partial/replaced point: '+name)
        plan=make_plan(w,s,long)
        if reused:verify_reused_point(point,plan,root)
        else:
            point.mkdir();save(point/'plan.json',plan);shutil.copy2(root/'input.pcm',point/'input.pcm');shutil.copytree(root/'references',point/'references')
        print('running',name,flush=True)
        e=env|{'TIDE_SOAK_PLAN':str(point/'plan.json'),'TIDE_PACING_OUTPUT':str(point/'candidate'),'TIDE_PACING_SPLIT':'1','TIDE_PACING_FLIGHT':'0','TIDE_PACING_HEARTBEATS':'0','TIDE_PACING_INJECT':'0'}
        with (point/('resume-analysis.log' if reused else 'driver.log')).open('w')as log:
            p=None if reused else subprocess.run([str(root/'bin/driver'),'-test.run=^TestRealPacingDiagnostic$','-test.v','-test.timeout=18m'],env=e,stdout=log,stderr=subprocess.STDOUT,timeout=1100)
        if p is not None and p.returncode:save(root/'failure.json',{'point':name,'exit':p.returncode});raise RuntimeError('preserve failed infrastructure: '+name)
        row=score(point);save(point/'summary.json',row);results[name]=row;save(root/'summary.json',results)
        print(name,'qualified',row['qualified'],'quality',row['quality_valid'],'integrity',row['integrity_valid'],'worst_p95_ms',round(row['worst_p95_seconds']*1000,2),flush=True)
        if not row['integrity_valid']:
            save(root/'failure.json',{'point':name,'reason':'integrity_or_configuration_invalid'})
            raise RuntimeError('invalid evidence; preserve and stop')
        return row
    try:
        selection=[run(f'select-s{s}',2,s)for s in (2,3,4)];s=choose(selection);save(root/'selection.json',{'streams_per_worker':s})
        if s is None:return
        passing={2:next(r for r in selection if r['streams_per_worker']==s)};upper=None
        for w in (4,6,8,10,12,16):
            r=run(f'scale-w{w:02d}',w,s)
            if not r['qualified']:upper=w;break
            passing[w]=r
        low=max(passing)
        if upper and results[f'scale-w{upper:02d}']['quality_valid']:
            while upper-low>1:
                mid=(upper+low)//2;r=run(f'refine-w{mid:02d}',mid,s)
                if r['qualified']:passing[mid]=r;low=mid
                else:upper=mid
        sustained=[]
        for w in sorted(passing,reverse=True)[:2]:
            r=run(f'sustained-w{w:02d}',w,s,True);sustained.append({'workers':w,'streams':w*s,'qualified':r['qualified']})
            if r['qualified']:break
        save(root/'decision.json',{'selected_streams_per_worker':s,'highest_short_workers':max(passing),'failed_or_invalid_worker_bound':upper,'sustained':sustained,'scope':'finite same-host split processes, not universal production capacity'})
    finally:save(root/'manifest.json',{str(p.relative_to(root)):sha(p)for p in root.rglob('*')if p.is_file()and p.name!='manifest.json'})


if __name__=='__main__':main()
