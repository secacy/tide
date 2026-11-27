"""Offline review of all 15 registered 2-model/4-stream synchronous waves."""
import argparse
import hashlib
import json
import math
from pathlib import Path
import re
import shutil
import subprocess
import sys
import tarfile
import tempfile

from analyze import metrics, quantiles, timestamp

PREFIX = 'tide_asr_executor_'
ARCHIVES = {'sustained': 'cb9b41cdf0eebf259c3293ba7b1f8ecc15d6c6fc7aed7e2b4d8c1f12b441ccef',
            'pacing': '29bbe09d1cfe1c40b9a4c420b80e2dfd3f06bb2806147bd3f669ec235f72d803'}


def save(path, value):
    path.write_text(json.dumps(value, indent=2, allow_nan=False)+'\n')


def histogram(values, family, command):
    selected = {}
    for key, value in values.items():
        if not key.startswith(family+'_'): continue
        labels = dict(re.findall(r'(\w+)="([^"]+)"', key))
        if labels.get('command') == command: selected[key] = (labels, value)
    if not selected: return None
    result = {'buckets': {}}
    for key, (labels, value) in selected.items():
        if not math.isfinite(value) or value < 0: raise ValueError('invalid histogram value')
        if key.startswith(family+'_bucket{'):
            bound = float(labels['le'])
            if math.isnan(bound) or bound < 0: raise ValueError('invalid bucket bound')
            result['buckets'][bound] = value
        elif key.startswith(family+'_count{'): result['count'] = value
        elif key.startswith(family+'_sum{'): result['sum'] = value
    validate_histogram(result)
    return result


def validate_histogram(h):
    if not all(k in h for k in ('sum', 'count', 'buckets')) or math.inf not in h['buckets']:
        raise ValueError('incomplete histogram')
    if h['count'] < 0 or h['sum'] < 0 or not math.isfinite(h['sum']) or not math.isfinite(h['count']):
        raise ValueError('invalid histogram totals')
    counts = [v for _, v in sorted(h['buckets'].items())]
    if any(not math.isfinite(v) or v < 0 for v in counts) or any(a > b for a, b in zip(counts, counts[1:])) or counts[-1] != h['count']:
        raise ValueError('non-monotonic buckets or count mismatch')


def delta_histogram(before, after):
    if after is None: raise ValueError('histogram disappeared')
    if before is None:
        before = {'sum': 0, 'count': 0, 'buckets': dict.fromkeys(after['buckets'], 0)}
    validate_histogram(before); validate_histogram(after)
    if before['buckets'].keys() != after['buckets'].keys(): raise ValueError('bucket layout changed')
    result = {k: after[k]-before[k] for k in ('sum', 'count')}
    result['buckets'] = {b: after['buckets'][b]-before['buckets'][b] for b in after['buckets']}
    validate_histogram(result)
    return result


def combine(histograms):
    first = histograms[0]
    if any(h['buckets'].keys() != first['buckets'].keys() for h in histograms): raise ValueError('bucket layout changed')
    return {'sum': sum(h['sum'] for h in histograms), 'count': sum(h['count'] for h in histograms),
            'buckets': {b: sum(h['buckets'][b] for h in histograms) for b in first['buckets']}}


def describe(h):
    out = {'count': h['count'], 'sum_seconds': h['sum'], 'mean_seconds': h['sum']/h['count'] if h['count'] else None,
           'buckets': [{'le': str(b) if math.isinf(b) else b, 'count': v} for b, v in sorted(h['buckets'].items())]}
    previous_bound = previous_count = 0
    for bound, count in sorted(h['buckets'].items()):
        if h['count'] and count >= .95*h['count']:
            out['p95_bucket_seconds'] = [previous_bound, 'inf' if math.isinf(bound) else bound]
            out['p95_estimate_seconds'] = None if math.isinf(bound) else previous_bound+(bound-previous_bound)*(.95*h['count']-previous_count)/(count-previous_count)
            break
        previous_bound, previous_count = bound, count
    return out


def bracket(raw, start, end, idle_end):
    before = [i for i, r in enumerate(raw) if (r['wall_ns']+r['span_ns'])/1e9 <= start]
    after = [i for i, r in enumerate(raw) if end <= r['wall_ns']/1e9 <= idle_end]
    if not before or not after: raise ValueError('missing complete phase bracket')
    return before[-1], after[0]


def phase_review(root, phase, saved, raw):
    candidate = root/'candidate'
    lo, hi = bracket(raw, timestamp(phase['planned_at']), timestamp(phase['finished_at']), timestamp(phase['idle_finished_at']))
    selected = raw[lo:hi+1]; loaded = []
    for row in selected:
        workers = {}
        for scrape in row['scrapes']:
            if scrape['target'] not in ('worker-00', 'worker-01'): continue
            if scrape.get('error') or scrape['target'] in workers: raise ValueError('invalid worker scrape')
            workers[scrape['target']] = metrics(candidate/'metrics'/scrape['file'])
        if set(workers) != {'worker-00', 'worker-01'}: raise ValueError('missing worker target')
        loaded.append(workers)
    seconds = (selected[-1]['elapsed_ns']-selected[0]['elapsed_ns'])/1e9
    if seconds <= 0: raise ValueError('invalid bracket duration')
    per_worker = {}; pooled = {}; rare_windows = []
    for target in ('worker-00', 'worker-01'):
        first, last = loaded[0][target], loaded[-1][target]
        for state in ('sessions', 'queued_commands', 'running_commands', 'retained_sample_bytes'):
            if first.get(PREFIX+state) != 0 or last.get(PREFIX+state) != 0: raise ValueError('non-idle bracket')
        if first['process_start_time_seconds'] != last['process_start_time_seconds']: raise ValueError('worker restarted')
        commands = sorted(set(re.findall(r'command="([^"]+)"', '\n'.join(k for k in last if k.startswith(PREFIX)))))
        if not {'accept', 'ready', 'decode_snapshot'} <= set(commands): raise ValueError('missing core command')
        rows = {}
        for command in commands:
            own = {}
            for kind in ('queue', 'execution'):
                family = PREFIX+kind+'_seconds'
                previous = histogram(first, family, command)
                for index, point in enumerate(loaded[1:], 1):
                    now = histogram(point[target], family, command)
                    if now is not None:
                        change = delta_histogram(previous, now)  # Detect resets even if totals recover.
                        if .05 in change['buckets']:
                            count = change['count']-change['buckets'][.05]
                            if count:
                                rare_windows.append({'worker': target, 'command': command, 'kind': kind, 'threshold_seconds': .05, 'count': count,
                                    'wall_start_ns': selected[index-1]['wall_ns'], 'wall_end_ns': selected[index]['wall_ns']+selected[index]['span_ns'],
                                    'phase_relative_seconds': [selected[index-1]['wall_ns']/1e9-timestamp(phase['planned_at']),
                                        (selected[index]['wall_ns']+selected[index]['span_ns'])/1e9-timestamp(phase['planned_at'])]})
                    elif previous is not None: raise ValueError('histogram disappeared inside phase')
                    previous = now
                delta = delta_histogram(histogram(first, family, command), histogram(last, family, command))
                pooled.setdefault((command, kind), []).append(delta)
                own[kind] = describe(delta)
            if own['queue']['count'] != own['execution']['count']: raise ValueError('queue/execution denominator mismatch')
            rows[command] = own
        execution = sum(r['execution']['sum_seconds'] for r in rows.values())
        per_worker[target] = {'commands': rows, 'execution_wall_seconds': execution, 'execution_wall_per_bracket_second': execution/seconds,
                              'process_cpu_seconds': last['process_cpu_seconds_total']-first['process_cpu_seconds_total']}
    pooled = {command: {kind: describe(combine(pooled[(command, kind)])) for kind in ('queue', 'execution')} for command in sorted({c for c, _ in pooled})}
    cases = []; slow = []
    for saved_case in saved['cases']:
        case_id = saved_case['id']; row = json.loads((candidate/'cases'/(case_id+'.json')).read_text())
        samples = [s for s in row['client']['ResultLatencies']['samples'] if s['kind'] == 'audio_partial']
        if any(s['status'] != 'measured' or s['seconds'] is None or not math.isfinite(s['seconds']) for s in samples): raise ValueError('invalid response sample')
        distribution = quantiles([s['seconds'] for s in samples])
        if distribution != saved_case['response_seconds']['audio_partial']: raise ValueError('original response summary changed')
        timeline = candidate/'timeline'/(case_id+'.json'); writes = {}; origin = None
        if timeline.exists():
            events = json.loads(timeline.read_text())
            if events['dropped']: raise ValueError('dropped client events')
            writes = {e['offset']: e for e in events['records'] if e['kind'] == 'client.audio_write'}
            origin = next(e['plan_ns'] for e in events['records'] if e['kind'] == 'client.source_chunk' and e['offset'] == 0)
        for sample in samples:
            if sample['seconds'] <= .1: continue
            item = {'case': case_id, **sample}
            offset = (int(sample['end_offset'])-1)//3200*3200
            if writes:
                write = writes[offset]
                item['reconstructed_client_receive_ns'] = write['start_ns']+round(sample['seconds']*1e9)
                item['approx_client_receive_wall_ns'] = round(timestamp(events['epoch'])*1e9)+item['reconstructed_client_receive_ns']
                item['receive_seconds_after_own_source_start'] = (item['reconstructed_client_receive_ns']-origin)/1e9
                item['trigger_write_call_seconds'] = (write['at_ns']-write['start_ns'])/1e9
                item['trigger_write_lag_seconds'] = (write['start_ns']-origin-offset*1_000_000_000//32000)/1e9
            slow.append(item)
        cases.append({'id': case_id, 'partial': distribution, 'original_passed': saved_case['passed'],
                      'original_reasons': saved_case['reasons'], 'max_audio_write_lag_seconds': saved_case['audio_write_lag_seconds']})
    for window in rare_windows:
        window['nearby_slow_results'] = [{'case': s['case'], 'seq': s['seq']} for s in slow
            if window['wall_start_ns'] <= s.get('approx_client_receive_wall_ns', -1) <= window['wall_end_ns']]
    return {'name': phase['name'], 'original_passed': saved['passed'], 'original_reasons': saved['reasons'],
            'sampling_valid': saved['measurement']['valid'], 'bracket_seconds': seconds,
            'bracket_rows': [lo, hi], 'workers': per_worker, 'pooled_commands': pooled, 'cases': cases, 'slow_results_over_100ms': slow,
            'commands_over_50ms_windows': rare_windows, 'window_correlation_scope': 'Approximate client epoch-to-wall mapping and whole scrape brackets, including span; counters do not identify the slow result command or causal path.',
            'sample_clock_drift_seconds': saved['measurement'].get('clock_drift_seconds'),
            'queued_commands_sampled_peak': {t: max(p[t][PREFIX+'queued_commands'] for p in loaded) for t in per_worker}}


def review(root):
    root = Path(root); summary = json.loads((root/'summary.json').read_text())
    phases = json.loads((root/'candidate/phases.json').read_text()); raw = [json.loads(s) for s in (root/'candidate/metrics/samples.jsonl').read_text().splitlines()]
    selected = [p for p in phases if re.fullmatch(r'wave-[1-5]', p['name'])]
    if [p['name'] for p in selected] != [f'wave-{i}' for i in range(1, 6)]: raise ValueError('expected all five registered waves')
    return {'original_collection_passed': summary['passed'], 'original_collection_reasons': summary['reasons'],
            'phases': [phase_review(root, p, next(s for s in summary['phases'] if s['name'] == p['name']), raw) for p in selected]}


def verify_collection(root):
    manifest = json.loads((root/'manifest.json').read_text())
    for path, expected in manifest.items():
        if hashlib.sha256((root/path).read_bytes()).hexdigest() != expected: raise ValueError('archive file hash mismatch: '+path)


def collection_root(extracted):
    for root in (extracted, extracted/'collection'):
        if (root/'manifest.json').exists(): return root
    raise ValueError('missing registered collection manifest')


def overview(reviewed):
    out = {}
    for name, cohort in reviewed.items():
        phases = cohort['phases']
        def bounds(command, kind, field):
            values = [p['pooled_commands'][command][kind][field] for p in phases]
            return [min(values), max(values)]
        ratios = [w['execution_wall_per_bracket_second'] for p in phases for w in p['workers'].values()]
        worst = [max(c['partial']['p95'] for c in p['cases']) for p in phases]
        out[name] = {'waves': len(phases), 'failed_waves': [p['name'] for p in phases if not p['original_passed']],
            'partial_samples': sum(c['partial']['count'] for p in phases for c in p['cases']),
            'slow_results_over_100ms': sum(len(p['slow_results_over_100ms']) for p in phases),
            'worst_case_partial_p95_seconds_range': [min(worst), max(worst)],
            'ready_queue_mean_seconds_range': bounds('ready', 'queue', 'mean_seconds'),
            'ready_execution_mean_seconds_range': bounds('ready', 'execution', 'mean_seconds'),
            'decode_execution_mean_seconds_range': bounds('decode_snapshot', 'execution', 'mean_seconds'),
            'owner_execution_wall_ratio_range': [min(ratios), max(ratios)]}
    return out


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--sustained-archive', required=True, type=Path); parser.add_argument('--pacing-archive', required=True, type=Path)
    parser.add_argument('--output', required=True, type=Path); args = parser.parse_args()
    args.output.mkdir(); identities = {}; output = {}
    with tempfile.TemporaryDirectory(prefix='tide-margin-', dir='/private/tmp') as temp:
        extracted = {}
        for name in ARCHIVES:
            path = getattr(args, name+'_archive'); actual = hashlib.sha256(path.read_bytes()).hexdigest()
            if actual != ARCHIVES[name]: raise ValueError('wrong registered archive: '+name)
            target = Path(temp)/name
            with tarfile.open(path, 'r:xz') as tar: tar.extractall(target, filter='data')
            target = collection_root(target)
            verify_collection(target); extracted[name] = target
        roots = {'sustained': extracted['sustained']/'formal', 'combined': extracted['pacing']/'formal/combined', 'split': extracted['pacing']/'formal/split'}
        for name, root in roots.items():
            build = root if name == 'sustained' else root.parent
            identities[name] = json.loads((build/'identity.json').read_text())
            script = "import sys,json;from pathlib import Path;r=Path(sys.argv[1]);sys.path.insert(0,sys.argv[2]);from sustained_analysis import analyze;assert analyze(r)==json.loads((r/'summary.json').read_text())"
            subprocess.run([sys.executable, '-c', script, str(root), str(build/'tools')], check=True)
            output[name] = review(root)
        baseline = identities['sustained']
        for identity in identities.values():
            if identity['input_sha256'] != baseline['input_sha256'] or identity['model_sha256'] != baseline['model_sha256']: raise ValueError('input/model differs')
            code = lambda i: {p: h for p, h in i['source_sha256'].items() if not p.endswith('_test.go')}
            if code(identity) != code(baseline): raise ValueError('non-test program source differs')
    save(args.output/'review.json', output)
    save(args.output/'overview.json', overview(output))
    save(args.output/'provenance.json', {'archives': ARCHIVES, 'models': baseline['model_sha256'], 'input_sha256': baseline['input_sha256'], 'non_test_source_identical': True,
         'scope': 'All 15 waves retained; cohorts have different client observation overhead. Histograms are not per-result causal decomposition.'})
    tools = args.output/'tools'; tools.mkdir()
    for name in ('margin.py', 'analyze.py', 'test_margin.py'): shutil.copy2(Path(__file__).with_name(name), tools/name)
    save(args.output/'manifest.json', {str(p.relative_to(args.output)): hashlib.sha256(p.read_bytes()).hexdigest() for p in args.output.rglob('*') if p.is_file() and p.name != 'manifest.json'})
    for name, cohort in output.items():
        for phase in cohort['phases']:
            d = phase['pooled_commands']['decode_snapshot']; ready = phase['pooled_commands']['ready']
            print(name, phase['name'], 'original passed', phase['original_passed'], 'slow results', len(phase['slow_results_over_100ms']),
                  'decode mean ms', round(d['execution']['mean_seconds']*1000, 3), 'ready queue mean ms', round(ready['queue']['mean_seconds']*1000, 3))


if __name__ == '__main__': main()
