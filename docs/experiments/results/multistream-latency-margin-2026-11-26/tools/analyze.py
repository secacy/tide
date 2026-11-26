"""Recompute a short real-time multi-stream screening point from raw evidence."""
import json
import math
from pathlib import Path
from datetime import datetime

PCM_SHA = 'f51ebd66caf66c5b51d58386ab9611e9653d6b9f34b0c41c810265a150e045d9'


def quantiles(values):
    ordered = sorted(values)
    return {'count': len(ordered), **{name: ordered[math.ceil(p*len(ordered))-1] if ordered else None
            for name, p in [('p50', .5), ('p95', .95), ('p99', .99), ('max', 1)]}}


def metrics(path):
    result = {}
    for line in path.read_text().splitlines():
        if line and not line.startswith('#'):
            key, value, *_ = line.split()
            result[key] = float(value)
    return result


def timestamp(value):
    return datetime.fromisoformat(value).timestamp()


def summarize(path, reference):
    path = Path(path)
    run = json.loads((path/'run.json').read_text())
    cases = json.loads((path/'cases.json').read_text())
    rpc = json.loads((path/'rpc.json').read_text())
    warm = json.loads((path/'warmup.json').read_text())
    groups, per_session, reasons = {}, [], []
    completed = 0
    for row in cases:
        client = row['client']
        success = not row.get('error') and client['Completed'] and client['CompletionAckWritten'] and client['FinalOffset'] == 640000 and client['AppliedSeq'] == len(row['messages'])
        completed += success
        latency = client['ResultLatencies'] or {}
        samples = latency.get('samples', [])
        valid = all(s['status'] == 'measured' and s['seconds'] is not None and math.isfinite(s['seconds']) and s['seconds'] >= 0 for s in samples)
        if not valid or latency.get('results_seen') != len(row['messages']) or len(samples) != len(row['messages']) or latency.get('dropped_results') or latency.get('dropped_chunks'):
            reasons.append(f"invalid_result_measurements:{row['index']}")
        own = {}
        for sample in samples:
            if sample['status'] == 'measured' and sample['seconds'] is not None and math.isfinite(sample['seconds']) and sample['seconds'] >= 0:
                groups.setdefault(sample['kind'], []).append(sample['seconds'])
                own.setdefault(sample['kind'], []).append(sample['seconds'])
        per_session.append({'index': row['index'], 'completed': success, 'error': row.get('error'),
            'response_seconds': {k: quantiles(v) for k,v in own.items()},
            'start_lag_seconds':row['start_lag_seconds'], 'read_gap_seconds':row['read_gap_seconds'],
            'audio_write_lag_seconds':client['Timings']['MaxAudioWriteLag']/1e9})
        if row['messages'] != reference:
            reasons.append(f"snapshot_mismatch:{row['index']}")
        if row['start_lag_seconds'] > .05 or row['read_gap_seconds'] > .25 or client['Timings']['MaxAudioWriteLag'] > 50_000_000:
            reasons.append(f"pacing_failed:{row['index']}")
    if len(cases) != run['streams'] or completed != run['streams'] or sorted(r['index'] for r in cases) != list(range(run['streams'])):
        reasons.append('incomplete_attempts')
    if run['cleanup_error'] != '<nil>' or run['returned_leases'] != run['streams']:
        reasons.append('cleanup_failed')
    if len(rpc) != 2*run['streams'] or any(r['audio_sha256'] != PCM_SHA or r['audio_bytes'] != 640000 or r['terminal'] != 'EOF' or not r['half_closed'] for r in rpc):
        reasons.append('rpc_audio_or_terminal_mismatch')
    worker_count = run.get('worker_count', 1 if run['mode'] == 'shared' else run['streams'])
    if 'worker_count' in run:
        distribution_path = path/'rpc-distribution.json'
        distribution = json.loads(distribution_path.read_text()) if distribution_path.exists() else []
        if len(distribution) != worker_count or any(v != 2*run['streams']//worker_count for v in distribution):
            reasons.append('rpc_distribution_mismatch')
    if len(warm) != run['streams'] or any(r.get('error') or not r['client']['Completed'] or r['messages'] != reference for r in warm):
        reasons.append('warmup_reference_mismatch')
    raw = [json.loads(line) for line in (path/'metrics/samples.jsonl').read_text().splitlines()]
    # Keep a bracket around the fixed measured wave, not only successful tails.
    start, end = timestamp(run['planned_at']), timestamp(run['finished_at'])
    before = [i for i,r in enumerate(raw) if r['wall_ns']/1e9 <= start]
    after = [i for i,r in enumerate(raw) if r['wall_ns']/1e9 >= end]
    selected = raw[(before[-1] if before else 0):(after[0]+1 if after else len(raw))]
    gaps = [(b['elapsed_ns']-a['elapsed_ns'])/1e9 for a,b in zip(selected,selected[1:])]
    drift = max((abs((r['wall_ns']-raw[0]['wall_ns'])-(r['elapsed_ns']-raw[0]['elapsed_ns']))/1e9 for r in selected), default=math.inf)
    spans = [r['span_ns']/1e9 for r in selected]
    bad_scrapes = sum(bool(s.get('error')) for r in selected for s in r['scrapes'])
    sample_valid = bool(before and after and gaps) and all(0 < g <= 2 for g in gaps) and all(0 <= s <= .25 for s in spans) and drift <= .1 and not bad_scrapes
    loaded=[]
    for r in selected:
        loaded.append({s['target']:metrics(path/'metrics'/s['file']) for s in r['scrapes'] if not s.get('error')})
    targets = [f'worker-{i:02d}' for i in range(worker_count)] + ['driver']
    if any(set(row) != set(targets) for row in loaded) or any(len(r['scrapes']) != len(targets) for r in selected):
        sample_valid = False
    resources={}
    for label, keys in [('workers',[k for k in targets if k.startswith('worker-')]),('driver',['driver'])]:
        required=['process_resident_memory_bytes','process_cpu_seconds_total']
        if not loaded or not keys or any(k not in r or any(m not in r[k] or not math.isfinite(r[k][m]) or r[k][m] < 0 for m in required) for r in loaded for k in keys):
            sample_valid=False;resources[label]={'missing_process_metrics':True};continue
        rss=[sum(r[k]['process_resident_memory_bytes'] for k in keys) for r in loaded]
        cpu=[sum(r[k]['process_cpu_seconds_total'] for k in keys) for r in loaded]
        seconds=(selected[-1]['elapsed_ns']-selected[0]['elapsed_ns'])/1e9
        if seconds <= 0 or any(b < a for a,b in zip(cpu,cpu[1:])):
            sample_valid=False;resources[label]={'invalid_resource_window':True};continue
        resources[label]={'rss_peak_mib':max(rss)/2**20,'rss_first_mib':rss[0]/2**20,'rss_last_mib':rss[-1]/2**20,
            'cpu_seconds':cpu[-1]-cpu[0],'cpu_core_equivalents':(cpu[-1]-cpu[0])/seconds,'window_seconds':seconds,
            'heap_peak_mib':max(sum(r[k].get('go_memstats_heap_alloc_bytes',0) for k in keys) for r in loaded)/2**20,
            'goroutines_peak':max(sum(r[k].get('go_goroutines',0) for k in keys) for r in loaded)}
    if not sample_valid: reasons.append('sampling_invalid')
    if run['memory_guard']: reasons.append('memory_guard')
    distributions={k:quantiles(v) for k,v in groups.items()}
    audio=distributions.get('audio_partial',{})
    tail=distributions.get('input_end_final',{})
    slo=bool(audio.get('count') and tail.get('count')==run['streams']) and audio.get('p95',math.inf)<=.1 and audio.get('p99',math.inf)<=.2 and tail.get('p95',math.inf)<=.5
    if not slo:reasons.append('response_slo_failed')
    return {'mode':run['mode'],'streams':run['streams'],'attempts':len(cases),'completed':completed,
        'passed':not reasons,'reasons':sorted(set(reasons)),'response_seconds':distributions,'per_session':per_session,
        'resources':resources,'sampling':{'valid':sample_valid,'rows':len(selected),'max_gap_seconds':max(gaps,default=None),'max_span_seconds':max(spans,default=None),'max_clock_drift_seconds':drift,'failed_scrapes':bad_scrapes}}
