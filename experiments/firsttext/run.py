"""Collect one-process first-text diagnostics over real WebSocket/TCP gRPC."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import subprocess
import tarfile
import tempfile

ROOT = Path(__file__).resolve().parents[2]
VAD_SHA = "9e2449e1087496d8d4caba907f23e0bd3f78d91fa552479bb9c23ac09cbb1fd6"
VAD_URL = "https://github.com/k2-fsa/sherpa-onnx/releases/download/asr-models/silero_vad.onnx"


def digest(path):
    with path.open("rb") as file:
        return hashlib.file_digest(file,"sha256").hexdigest()


def write(path,value):
    path.write_text(json.dumps(value,indent=2,ensure_ascii=False)+"\n")


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--model-dir",type=Path,required=True)
    parser.add_argument("--vad-model",type=Path,required=True)
    args=parser.parse_args()
    model=args.model_dir.resolve()
    vad=args.vad_model.resolve()
    if digest(vad)!=VAD_SHA:
        raise ValueError("VAD model differs from the preregistered download")
    calibration=json.loads((ROOT/"docs/experiments/results/asr-capacity-calibration-2026-11-22/summary.json").read_text())["identity"]
    assets={name:digest(model/name) for name in calibration["model_sha256"]}
    if assets!=calibration["model_sha256"]:
        raise ValueError("ASR assets differ from the existing baseline")
    out=Path(tempfile.mkdtemp(prefix="tide-first-text-"))
    print(out,flush=True)
    with tarfile.open(ROOT/"docs/experiments/results/segmented-asr-600s-2026-10-27/collection.tar.xz") as archive:
        base=archive.extractfile("collection/base.pcm").read()
    if hashlib.sha256(base).hexdigest()!="237ee4752b8a1fb41c6284ae94f2d7baf9a1fc8f28c26d3409c69e86cecbade1":
        raise ValueError("source audio changed")
    pcm=out/"input.pcm"
    pcm.write_bytes((base*2)[:640000])
    revision=subprocess.check_output(["git","-C",ROOT,"rev-parse","HEAD"],text=True).strip()
    source=out/"source"
    source.mkdir()
    with (out/"source.tar").open("wb") as file:
        subprocess.run(["git","archive",revision,"go.mod","go.sum","cmd","internal","proto","workers/sherpa"],
                       cwd=ROOT,stdout=file,check=True)
    subprocess.run(["tar","-xf",out/"source.tar","-C",source],check=True)
    binary=out/"first-text.test"
    subprocess.run(["go","test","-c","-buildvcs=false","-o",binary,"./cmd/asr-worker"],
                   cwd=source/"workers/sherpa",check=True)
    command=[str(binary),"-test.v","-test.run=^TestRealFirstTextDiagnostic$","-test.timeout=240s"]
    write(out/"identity.json",{
        "git_commit":revision,"go":subprocess.check_output(["go","version"],text=True).strip(),
        "os":subprocess.check_output(["sw_vers","-productVersion"],text=True).strip(),
        "host":{key:subprocess.check_output(["sysctl","-n",key],text=True).strip() for key in ("machdep.cpu.brand_string","hw.memsize","hw.logicalcpu")},
        "asr_model_sha256":assets,"vad_url":VAD_URL,"vad_sha256":digest(vad),
        "pcm_sha256":digest(pcm),"binary_sha256":digest(binary),
        "driver_sha256":digest(Path(__file__)),"command":command,
    })
    env=dict(os.environ,TIDE_FIRST_TEXT_OUTPUT=str(out/"data"),TIDE_FIRST_TEXT_PCM=str(pcm),
             TIDE_FIRST_TEXT_VAD=str(vad),TIDE_SHERPA_MODEL_DIR=str(model))
    with (out/"test.log").open("w") as log:
        process=subprocess.run(command,env=env,stdout=log,stderr=subprocess.STDOUT,timeout=250)
    write(out/"exit.json",{"returncode":process.returncode})
    print((out/"test.log").read_text(),flush=True)
    raise SystemExit(process.returncode)


if __name__=="__main__":
    main()
