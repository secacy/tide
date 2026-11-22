"""Run one pre-registered lightweight Mock screening level on macOS."""
import argparse
from collections import Counter
import contextlib
import datetime
import hashlib
import json
import math
from pathlib import Path
import subprocess
import tarfile
import tempfile
import time
import urllib.parse
import urllib.request

from check_clock import verify_clock

ROOT = Path(__file__).resolve().parents[2]
p = argparse.ArgumentParser(description=__doc__)
p.add_argument('--prometheus', type=Path, required=True)
p.add_argument('--streams', type=int, choices=(4, 8, 16, 32, 48, 56), required=True)
args = p.parse_args()
interval_ns = round(20_000_000_000 / args.streams)
sessions = 7 * args.streams
interval_arg = f'{interval_ns}ns'
out = Path(tempfile.mkdtemp(prefix=f'tide-capacity-g{args.streams}-'))
print(out, flush=True)

def capture(*cmd):
    return subprocess.check_output(cmd, text=True).strip()

def sha(path):
    with path.open('rb') as f:
        return hashlib.file_digest(f, 'sha256').hexdigest()

def save(name, value):
    (out / name).write_text(json.dumps(value, ensure_ascii=False, indent=2) + '\n')

def read(port, path):
    with urllib.request.urlopen(f'http://127.0.0.1:{port}{path}', timeout=3) as f:
        return f.read().decode()

def query(expr, start=None, end=None):
    params = {'query': expr}
    if start is not None:
        params.update(start=start, end=end, step=1)
    path = 'query' if start is None else 'query_range'
    data = json.loads(read(19090, '/api/v1/'+path+'?'+urllib.parse.urlencode(params)))
    assert data['status'] == 'success', data
    return data['data']['result']

def one(expr):
    result = query(expr)
    return float(result[0]['value'][1]) if len(result) == 1 else None

def until(fn, budget=14):
    end = time.monotonic() + budget
    while time.monotonic() < end:
        try:
            value = fn()
            if value:
                return value
        except OSError:
            pass
        time.sleep(.15)
    raise RuntimeError('timed out waiting for expected observation')

cmds = {}
exits = {}
@contextlib.contextmanager
def launch(name, cmd):
    cmds[name] = list(map(str, cmd))
    save('commands.json', cmds)
    with (out / f'{name}.out').open('w') as fo, (out / f'{name}.err').open('w') as fe:
        p = subprocess.Popen(cmd, stdout=fo, stderr=fe)
        try:
            yield p
        finally:
            if p.poll() is None:
                p.terminate()
                try:
                    p.wait(timeout=10)
                except subprocess.TimeoutExpired:
                    p.kill()
                    p.wait()
            exits[name] = p.returncode
            save('exit-codes.json', exits)

def nearest_rank(values, q=.95):
    values = sorted(x for x in values if x is not None)
    return values[math.ceil(len(values)*q)-1] if values else None

def ts(text):
    return datetime.datetime.fromisoformat(text).timestamp()

def values(data, metric, start=None, end=None):
    return [float(v) for _,v in data[metric][0]['values']] if start is None else [
        float(v) for t,v in data[metric][0]['values'] if start <= t < end]

frozen = out / 'source'
frozen.mkdir()
revision = capture('git','-C',ROOT,'rev-parse','HEAD')
with (out/'source.tar').open('wb') as f:
    subprocess.run(['git','archive',revision,'go.mod','go.sum','cmd','internal','proto','observability/prometheus.yml'],cwd=ROOT,stdout=f,check=True)
subprocess.run(['tar','-xf',out/'source.tar','-C',frozen],check=True)
bins = out/'bin'
bins.mkdir()
subprocess.run(['go','build','-buildvcs=false','-o',bins,'./cmd/gateway','./cmd/asr-worker','./cmd/v2-loadgen'],cwd=frozen,check=True)
source_archive = ROOT/'docs/experiments/results/segmented-asr-600s-2026-10-27/collection.tar.xz'
with tarfile.open(source_archive) as tf:
    base = tf.extractfile('collection/base.pcm').read()
assert len(base)==321700 and hashlib.sha256(base).hexdigest()=='237ee4752b8a1fb41c6284ae94f2d7baf9a1fc8f28c26d3409c69e86cecbade1'
pcm = out/'input.pcm'
pcm.write_bytes((base+base)[:640000])
assert sha(pcm)=='f51ebd66caf66c5b51d58386ab9611e9653d6b9f34b0c41c810265a150e045d9'
save('identity.json',{
    'git_commit':revision, 'go':capture('go','version'), 'os':capture('sw_vers','-productVersion'),
    'host':{k:capture('sysctl','-n',k) for k in ['machdep.cpu.brand_string','hw.memsize','hw.logicalcpu']},
    'prometheus_version':capture(args.prometheus,'--version').splitlines()[0], 'prometheus_sha256':sha(args.prometheus),
    'binaries':{b.name:sha(b) for b in bins.iterdir()}, 'pcm_sha256':sha(pcm),
    'driver_sha256':{name:sha(Path(__file__).resolve().with_name(name))
                     for name in ['screen.py','check_clock.py']},
    'prometheus_config_sha256':sha(frozen/'observability/prometheus.yml'),
    'planned_streams':args.streams,'interval_ns':interval_ns,'sessions':sessions,
})
with contextlib.ExitStack() as s:
    s.enter_context(launch('prometheus',[args.prometheus,'--config.file',frozen/'observability/prometheus.yml',
                  '--web.listen-address=127.0.0.1:19090','--storage.tsdb.path',out/'tsdb']))
    s.enter_context(launch('gateway',[bins/'gateway','-enable-v2','-workers=127.0.0.1:50051','-worker-strategy=round_robin',
                  '-max-pending-audio-bytes=0','-metrics-listen=127.0.0.1:9091']))
    s.enter_context(launch('worker',[bins/'asr-worker','-listen=127.0.0.1:50051',
                  '-processing-concurrency=0','-processing-delay=0s','-response-delay=0s','-metrics-listen=127.0.0.1:9093']))
    until(lambda:read(19090,'/-/ready'))
    until(lambda:one('up{job="worker"}')==one('up{job="gateway"}')==1 and one('tide_gateway_active_sessions')==0)
    cli = s.enter_context(launch('client',[bins/'v2-loadgen',f'-sessions={sessions}',f'-interval={interval_arg}', '-start-delay=8s',
                  '-timeout=60s','-scrape-linger=15s','-pcm',pcm]))
    until(lambda:one('up{job="loadgen"}')==1 and one('tide_loadgen_v2_attempts_total')==0)
    baseline = {metric:one(metric) for metric in [
        'tide_gateway_active_sessions', 'tide_loadgen_v2_attempts_total']}
    before = time.time()
    mono = time.monotonic()
    print(f'zero observation captured; {sessions} attempts armed', flush=True)
    path = out/'client.out'
    def get_rows():
        lines = path.read_text().splitlines()
        if len(lines) < sessions and cli.poll() is None:
            return None
        try:
            return [json.loads(x) for x in lines]
        except json.JSONDecodeError:
            if cli.poll() is None:
                return None
            raise
    rows = sorted(until(get_rows, budget=220),key=lambda r:r['session'])
    finish_report_seen = time.time()
    gauges = ['tide_gateway_active_sessions','tide_gateway_v2_audio_buffer_bytes',
              'tide_gateway_v2_audio_buffer_chunks','tide_gateway_v2_result_buffer_entries']
    time.sleep(3)
    after = time.time()
    drift = abs((after-before)-(time.monotonic()-mono))
    points=['up','timestamp(up)','process_cpu_seconds_total','process_resident_memory_bytes','go_goroutines',
            'go_memstats_heap_alloc_bytes','go_gc_duration_seconds_count','go_gc_duration_seconds_sum',
            'tide_loadgen_v2_attempts_total','tide_loadgen_v2_completed_total','tide_gateway_entry_rejections_total',
            'tide_gateway_v2_sessions_ended_total','tide_gateway_v2_session_peak_audio_buffer_bytes_sum',*gauges]
    data={metric:query(metric,start=before,end=after) for metric in points}
    save('prometheus.json',data)
    post={metric:one(metric) for metric in gauges}
    reported_gateway_completed=one('tide_gateway_v2_sessions_ended_total{outcome="completed"}')
    reported_client_completed=one('tide_loadgen_v2_completed_total')
    reported_attempts=one('tide_loadgen_v2_attempts_total')
    cli_exit=cli.wait(timeout=18)
    t0 = ts(rows[0]['planned_start_at'])
    left, right = t0+20,t0+140
    steady = [r for r in rows if left<=ts(r['started_at'])<right]
    warm = [r for r in rows if t0<=ts(r['started_at'])<left]
    steady_ids = {r['session'] for r in steady}
    first = nearest_rank([r['first_text_seconds'] for r in steady])
    tail = nearest_rank([r['end_to_completed_seconds'] for r in steady])
    max_arrival = max(r['start_lag_seconds'] for r in rows)
    lags = [r['max_audio_write_lag_seconds'] for r in rows]
    max_lag=max((x for x in lags if x is not None),default=None)
    arrival_limit=min(interval_ns/2e9,.1)
    clock_check=verify_clock(rows,drift)
    clock_samples = {s['metric']['job']:sorted({float(v) for _,v in s['values']}) for s in data['timestamp(up)']}
    gaps={k:max((y-x for x,y in zip(s,s[1:])),default=None) for k,s in clock_samples.items()}
    peak=values(data,gauges[0],left,right)
    resource={}
    for s in data['process_resident_memory_bytes']:
        steady_rss=[float(v) for t,v in s['values'] if left<=t<right]
        if steady_rss:
            resource[s['metric']['job']]={'max_rss_bytes':max(steady_rss)}
    for s in data['process_cpu_seconds_total']:
        cpu=[(t,float(v)) for t,v in s['values'] if left<=t<right]
        if len(cpu)>1:
            resource.setdefault(s['metric']['job'],{})['avg_cores']=(cpu[-1][1]-cpu[0][1])/(cpu[-1][0]-cpu[0][0])
    completed=sum(r['outcome']=='completed' for r in rows)
    checks={
        'all_attempts_accounted':len(rows)==sessions and {r['session'] for r in rows}==set(range(1,sessions+1)) and reported_attempts==sessions,
        'planned_slots':all(abs(ts(r['planned_start_at'])-(t0+(r['session']-1)*interval_ns/1e9))<1e-5 for r in rows),
        'client_time_consistency':clock_check['passed'],
        'steady_membership':len(steady)+len(warm)==sessions and steady_ids==set(range(args.streams+1,sessions+1)),
        'arrival_on_time':max_arrival<=arrival_limit and min(r['start_lag_seconds'] for r in rows)>=0,
        'audio_on_time':all(x is not None and x<=.1 for x in lags),
        'full_completion':completed==len(rows) and all(r['final_offset']==640000 and r['audio_write_samples']==200 for r in rows) and cli_exit==0,
        'completion_counters_agree':reported_client_completed==reported_gateway_completed==completed,
        'latency':all(r['first_text_seconds'] is not None and r['end_to_completed_seconds'] is not None for r in steady) and first is not None and first<=1 and tail is not None and tail<=.25,
        'scrape_quality':set(clock_samples)=={'gateway','worker','loadgen'} and all(gap is not None and 0<gap<=3.5 for gap in gaps.values()) and all(float(v)==1 for s in data['up'] for _,v in s['values']) and all(x[0]<=t0 and x[-1]>=max(ts(r['finished_at']) for r in rows) for x in clock_samples.values()),
        'initial_idle':all(v==0 for v in baseline.values()),
        'natural_idle':all(v==0 for v in post.values()),
    }
    summary={
        'checks':checks,'passed':all(checks.values()),'measurement_start':before,'measurement_end':after,
        'planned_first':t0,'steady_start':left,'steady_end':right,'warmup_count':len(warm),'steady_count':len(steady),
        'total_rows':len(rows), 'warmup_completed':sum(r['outcome']=='completed' for r in warm),
        'steady_completed':sum(r['outcome']=='completed' for r in steady),'steady_first_text_p95_seconds':first,
        'steady_tail_p95_seconds':tail,'max_audio_write_lag_seconds':max_lag,'max_arrival_lag_seconds':max_arrival,
        'steady_gateway_active_samples':dict(Counter(map(int,peak))),'steady_resource':resource,
        'reported_gateway_completed':reported_gateway_completed,'reported_client_completed':reported_client_completed,
        'initial_metrics':baseline,'reaped_metrics':post,'max_scrape_gap_seconds':gaps,
        'raw_clock_drift_seconds':drift,'clock_consistency':clock_check,
        'client_exit_code':cli_exit, 'report_visible_at':finish_report_seen,
    }
    save('summary.json',summary)
    print(json.dumps(summary,ensure_ascii=False),flush=True)
if not summary['passed']:
    raise SystemExit('pre-registered checks failed; original evidence preserved')
