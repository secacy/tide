"""Run twenty frozen native batch-isolation slots; preserve differences/failures."""
import argparse
import importlib.util
import json
import os
from pathlib import Path
import platform
import shutil
import subprocess
import time

from batch_verify import plan,verify
from verify import digest

ROOT=Path(__file__).resolve().parents[2]


def save(path,value):
    path.write_text(json.dumps(value,ensure_ascii=False,indent=2)+'\n')


def freeze(root,model,binary):
    spec=importlib.util.spec_from_file_location('fixed_assets',ROOT/'experiments/asrprobe/fetch_assets.py')
    assets=importlib.util.module_from_spec(spec);spec.loader.exec_module(assets)
    external={str(model/name):want for name,want in assets.ASSETS.items() if name!='README.md'}
    for path,want in external.items():
        if digest(Path(path))!=want:raise ValueError('model/input identity mismatch: '+path)
    cache=Path(subprocess.check_output(['go','env','GOMODCACHE'],cwd=ROOT,text=True).strip())
    sdk=cache/'github.com/k2-fsa/sherpa-onnx-go-macos@v1.13.8'
    sdk_files=[sdk/'sherpa_onnx.go',sdk/'c-api.h',sdk/'go.mod']+sorted((sdk/'lib/aarch64-apple-darwin').glob('*.dylib'))
    if len(sdk_files)!=6:raise ValueError('SDK identity coverage')
    external.update({str(p):digest(p) for p in sdk_files+[binary]})
    files=set()
    for pattern in ['workers/sherpa/internal/native/*.go','internal/realasr/*.go','internal/streamtrace/*.go','proto/tide/asr/v1/*.go','experiments/asrmultistream/*.py']:
        files.update(ROOT.glob(pattern))
    files.update(ROOT/p for p in ['go.mod','go.sum','workers/sherpa/go.mod','workers/sherpa/go.sum','experiments/asrprobe/model-assets.json'])
    for source in sorted(files):
        target=root/'sources'/source.relative_to(ROOT);target.parent.mkdir(parents=True,exist_ok=True);shutil.copy2(source,target)
        external[str(source)]=digest(source)
    for source in sdk_files[:3]:
        target=root/'sources/sdk'/source.name;target.parent.mkdir(parents=True,exist_ok=True);shutil.copy2(source,target)
    build=subprocess.check_output(['go','version','-m',str(binary)],text=True)
    if '-race=true' in build:raise ValueError('measurement binary must be non-race')
    save(root/'conditions.json',{'schema':'tide.batch-conditions.v1','plan':plan(),'sdk':'sherpa-onnx-go-macos@v1.13.8',
         'head':subprocess.check_output(['git','rev-parse','HEAD'],cwd=ROOT,text=True).strip(),
         'platform':platform.platform(),'go':subprocess.check_output(['go','version'],text=True).strip(),'build_info':build,
         'threads':2,'realtime':False,'chunk_samples':1600,'leading_padding_samples':4800,'tail_padding_samples':9600,
         'single_native_caller':True,'external_before':external})
    save(root/'frozen.json',{str(p.relative_to(root)):digest(p) for p in root.rglob('*') if p.is_file()})
    return external


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--model-dir',type=Path,required=True);parser.add_argument('--binary',type=Path,required=True);parser.add_argument('--output',type=Path,required=True)
    args=parser.parse_args();root=args.output.resolve();root.mkdir()
    external=freeze(root,args.model_dir.resolve(),args.binary.resolve())
    slots=[p|{'state':'not_run'} for p in plan()];save(root/'slots.json',slots)
    failed=False
    for slot in slots:
        folder=root/slot['name'];folder.mkdir();slot['state']='running';save(root/'slots.json',slots)
        env=dict(os.environ,TIDE_SHERPA_MODEL_DIR=str(args.model_dir.resolve()))
        for key in ('TIDE_MULTISTREAM_MODE','TIDE_MULTISTREAM_OUTPUT','TIDE_BATCH_MODE','TIDE_BATCH_OUTPUT'):env.pop(key,None)
        if slot['mode'].startswith('legacy'):
            env.update(TIDE_MULTISTREAM_MODE='shared_batch' if slot['mode']=='legacy_batch' else 'shared_serial',TIDE_MULTISTREAM_OUTPUT=str(folder))
            test='TestRealMultistreamFeasibility'
        else:
            env.update(TIDE_BATCH_MODE=slot['mode'],TIDE_BATCH_OUTPUT=str(folder));test='TestRealBatchDecodeIsolation'
        start=time.monotonic_ns()
        try:
            with (folder/'process.log').open('x') as log:
                process=subprocess.run([str(args.binary.resolve()),'-test.run=^'+test+'$','-test.v','-test.timeout=80s'],env=env,stdout=log,stderr=subprocess.STDOUT,timeout=90)
            slot['exit_code']=process.returncode;slot['state']='returned' if process.returncode==0 else 'failed'
        except subprocess.TimeoutExpired:
            slot['exit_code']=None;slot['state']='timeout'
        slot['elapsed_ns']=time.monotonic_ns()-start;save(root/'slots.json',slots)
        print(slot['name'],slot['state'],f"{slot['elapsed_ns']/1e9:.3f}s",flush=True)
        if slot['state']!='returned':failed=True;break
    after={path:digest(Path(path)) for path in external};save(root/'external-after.json',after)
    save(root/'manifest.json',{str(p.relative_to(root)):digest(p) for p in root.rglob('*') if p.is_file()})
    if after!=external:raise ValueError('model/input/source/SDK/binary changed')
    if failed:raise RuntimeError('preserve failed slot and not-run remainder; no replacement')
    result=verify(root);save(root/'verified.json',result)
    print('structural_valid',result['structural_valid'],'transparent_final_equal',result['transparent_final_equal'],flush=True)


if __name__=='__main__':main()
