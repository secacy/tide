"""Recompute from the original pinned archive, without a model or new load."""
import argparse
import hashlib
import json
from pathlib import Path
import subprocess
import sys
import tarfile
import tempfile

root=Path(__file__).resolve().parent
parser=argparse.ArgumentParser(description=__doc__)
parser.add_argument('--source-archive',type=Path,default=root.parent/'multistream-isolation-2026-11-27/collection.tar.xz')
args=parser.parse_args()
for name,h in json.loads((root/'manifest.json').read_text()).items():
    assert hashlib.sha256((root/name).read_bytes()).hexdigest()==h,name
provenance=json.loads((root/'provenance.json').read_text())
assert hashlib.sha256(args.source_archive.read_bytes()).hexdigest()==provenance['archive_sha256']
for name,h in provenance['tools_sha256'].items():
    assert hashlib.sha256((root/'tools'/name).read_bytes()).hexdigest()==h,name
sys.path.insert(0,str(root/'tools'))
from isolation_tail import analyze
with tempfile.TemporaryDirectory(prefix='tide-tail-verify-') as d:
    evidence=Path(d)
    with tarfile.open(args.source_archive) as archive:archive.extractall(evidence,filter='data')
    subprocess.run([sys.executable,str(evidence/'verify.py')],check=True)
    assert analyze(evidence/'formal')==json.loads((root/'review.json').read_text())
print('offline slow-result joins, clock calibration and coarse metric associations independently verified')
