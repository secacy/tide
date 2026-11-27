"""Freeze a working-tree build, then run bounded real-time A/B/C screening."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import tarfile
import time

from analyze import summarize, PCM_SHA
ROOT=Path(__file__).resolve().parents[2]
MODES=('per-session','resident','shared')

def save(path,value):path.write_text(json.dumps(value,indent=2,ensure_ascii=False)+'\n')
def sha(path):return hashlib.sha256(path.read_bytes()).hexdigest()
def command(args,**kwargs):return subprocess.check_output(args,text=True,**kwargs).strip()

def freeze(out,model):
    source=out/'source';source.mkdir()
    # Include the actual working tree. Only language/module sources,
    # never credentials, IDE files or local cooperation documents, are copied.
    paths=[]
    for base in ['internal','proto','workers/sherpa']:
        paths.extend(p for p in (ROOT/base).rglob('*.go') if p.is_file())
    paths += [ROOT/p for p in ['go.mod','go.sum','workers/sherpa/go.mod','workers/sherpa/go.sum']]
    for path in paths:
        target=source/path.relative_to(ROOT);target.parent.mkdir(parents=True,exist_ok=True);shutil.copy2(path,target)
    with tarfile.open(ROOT/'docs/experiments/results/segmented-asr-600s-2026-10-27/collection.tar.xz') as tf:
        base=tf.extractfile('collection/base.pcm').read()
    assert hashlib.sha256(base).hexdigest()=='237ee4752b8a1fb41c6284ae94f2d7baf9a1fc8f28c26d3409c69e86cecbade1'
    (out/'input.pcm').write_bytes((base*2)[:640000]);assert sha(out/'input.pcm')==PCM_SHA
    expected=json.loads((ROOT/'docs/experiments/results/asr-capacity-calibration-2026-11-22/summary.json').read_text())['identity']['model_sha256']
    assert {name:sha(model/name) for name in expected}==expected,'model differs from pinned baseline'
    bins=out/'bin';bins.mkdir()
    env=os.environ|{'GOCACHE':'/private/tmp/tide-observability-gocache','GOPROXY':'off'}
    subprocess.run(['go','build','-buildvcs=false','-o',str(bins/'worker'),'./cmd/asr-worker'],cwd=source/'workers/sherpa',env=env,check=True)
    subprocess.run(['go','test','-c','-buildvcs=false','-o',str(bins/'driver'),'./cmd/asr-worker'],cwd=source/'workers/sherpa',env=env,check=True)
    info=command(['go','version','-m',str(bins/'worker')]);assert '-race=true' not in info and 'sherpa-onnx-go-macos\tv1.13.8' in info
    save(out/'identity.json',{'source_state':'working tree snapshot; HEAD reference and per-file hashes identify the measured build','head_reference':command(['git','rev-parse','HEAD'],cwd=ROOT),
        'source_sha256':{str(p.relative_to(source)):sha(p) for p in source.rglob('*') if p.is_file()},
        'model_sha256':expected,'input_sha256':sha(out/'input.pcm'),'binaries':{p.name:sha(p) for p in bins.iterdir()},
        'go':command(['go','version']),'host':{k:command(['sysctl','-n',k]) for k in ['machdep.cpu.brand_string','hw.memsize','hw.logicalcpu']},'os':command(['sw_vers','-productVersion']),'build_info':info,
        'tools_sha256':{p.name:sha(p) for p in Path(__file__).parent.glob('*.py')}})

def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--model-dir',type=Path,required=True);parser.add_argument('--output',type=Path,required=True)
    parser.add_argument('--levels',default='1,2,4,8,16,32')
    args=parser.parse_args();out=args.output.resolve();out.mkdir();model=args.model_dir.resolve()
    levels=[int(x) for x in args.levels.split(',')];assert levels and levels==sorted(set(levels)) and levels[0]==1 and all(1<=x<=32 for x in levels)
    save(out/'conditions.json',{'levels':levels,'threads':2,'input_seconds':20,'warmup':'one full fast wave per topology','formal':'one synchronized real-time wave per topology/level','sample_interval_seconds':.5,'worker_rss_budget_bytes':8<<30,'partial_p95_seconds':.1,'partial_p99_seconds':.2,'input_end_final_p95_seconds':.5,'max_launch_lag_seconds':.05,'max_audio_write_lag_seconds':.05,'max_source_gap_seconds':.25,'max_sampling_gap_seconds':2,'max_sampling_span_seconds':.25,'max_clock_drift_seconds':.1,'order':'A/B/C at even level index, C/B/A at odd index','scope':'short screening; no sustained capacity claim'})
    freeze(out,model);results=[];reference=None;last_memory={}
    for level_index,n in enumerate(levels):
        shared=None
        for mode in (MODES if level_index%2==0 else MODES[::-1]):
            # Extrapolation only prevents starting an oversized model topology;
            # it is never reported as measured memory or an ASR capacity limit.
            projected=last_memory.get(mode,0)*n
            if mode!='shared' and projected>8*1024:
                row={'mode':mode,'streams':n,'skipped':'memory_preflight','estimated_rss_mib':projected};results.append(row);save(out/'summary.json',results);print(json.dumps(row),flush=True);continue
            name=f'{n:02d}-{mode}';point=out/name
            env=os.environ|{'TIDE_MULTISTREAM_OUTPUT':str(point),'TIDE_MULTISTREAM_MODE':mode,'TIDE_MULTISTREAM_STREAMS':str(n),'TIDE_MULTISTREAM_PCM':str(out/'input.pcm'),'TIDE_SHERPA_MODEL_DIR':str(model),'TIDE_SHERPA_WORKER_BIN':str(out/'bin/worker')}
            print(f'running {name}',flush=True)
            with (out/(name+'.log')).open('w') as log:
                proc=subprocess.run([str(out/'bin/driver'),'-test.run=^TestRealMultistreamLoad$','-test.v','-test.timeout=150s'],env=env,stdout=log,stderr=subprocess.STDOUT,timeout=170)
            if proc.returncode:
                results.append({'mode':mode,'streams':n,'infrastructure_exit':proc.returncode});save(out/'summary.json',results)
                raise RuntimeError(f'{name} failed; preserve log, do not replace run')
            if reference is None:
                reference=json.loads((point/'warmup.json').read_text())[0]['messages'];save(out/'reference.json',reference)
            row=summarize(point,reference);results.append(row);save(out/'summary.json',results);print(json.dumps({k:row[k] for k in ['mode','streams','passed','reasons','resources','response_seconds']}),flush=True)
            rss=row['resources'].get('workers',{}).get('rss_peak_mib')
            if rss:last_memory[mode]=rss/n
            if mode=='shared':shared=row
            if not row['sampling']['valid']:raise RuntimeError('measurement quality failed; no capacity inference')
        if shared and not shared['passed']:
            save(out/'stop.json',{'reason':'first_shared_failing_screen','streams':n});break
    else:save(out/'stop.json',{'reason':'all_requested_shared_levels_passed','streams':levels[-1]})
    save(out/'manifest.json',{str(p.relative_to(out)):sha(p) for p in out.rglob('*') if p.is_file() and p.name!='manifest.json'})

if __name__=='__main__':main()
