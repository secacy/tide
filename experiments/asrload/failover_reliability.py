"""Plan and summarize independent node-fault trials; this is not a model runner."""
import argparse
from collections import Counter
import hashlib
import json
import math
from pathlib import Path
import random

SEED = 20261130
WINDOWS = ('mid', 'boundary', 'end', 'resume')
METRICS = ('detection_seconds', 'target_ready_seconds', 'catchup_seconds',
           'first_new_result_seconds', 'result_gap_seconds')


def plan(seed=SEED):
    rng = random.Random(seed)
    trials = [dict(id=f'{fault}-{window}-{i:03d}', fault=fault, window=window,
                   position_fraction=rng.uniform(.000001, .999999))
              for fault in ('kill', 'stop') for window in WINDOWS for i in range(50)]
    rng.shuffle(trials)
    return dict(schema=1, seed=seed, unit='node_fault', trials=trials)


def fingerprint(p):
    return hashlib.sha256(json.dumps(p, sort_keys=True, separators=(',', ':')).encode()).hexdigest()


def distribution(values):
    vs = list(values)
    if any(isinstance(v, bool) or not isinstance(v, (int, float)) or
           not math.isfinite(v) or v < 0 for v in vs):
        raise ValueError('durations must be finite, nonnegative seconds')
    vs.sort()
    return dict(count=len(vs), **{key: vs[math.ceil(q*len(vs))-1] if vs else None
                for key, q in (('p50', .5), ('p95', .95), ('p99', .99))})


def wilson(successes, count):
    if count == 0:
        return None
    z = 1.959963984540054
    p = successes/count
    divisor = 1+z*z/count
    center = (p+z*z/(2*count))/divisor
    radius = z*math.sqrt(p*(1-p)/count+z*z/(4*count*count))/divisor
    return [max(0., center-radius), min(1., center+radius)]


def summarize(p, document):
    # The runner must bind observations to this exact schedule, not just a seed.
    if document.get('plan_sha256') != fingerprint(p):
        raise ValueError('plan fingerprint mismatch')
    expected = {r['id']: r for r in p['trials']}
    if len(expected) != len(p['trials']):
        raise ValueError('duplicate planned trial')
    seen = set()
    rows = document['trials']
    for row in rows:
        key = row['id']
        if key not in expected or key in seen:
            raise ValueError('unknown or repeated observed trial')
        seen.add(key)
        if row['outcome'] not in ('success', 'failure', 'invalid'):
            raise ValueError('unknown outcome')
        if row['outcome'] != 'success' and not row.get('reason'):
            raise ValueError('failure/invalid observation needs reason')
        for field in ('healthy_pass', 'pacing_pass', 'window_matched'):
            if type(row[field]) is not bool:
                raise ValueError('quality flags must be explicit booleans')
        timings = row['timings']
        if set(timings) != set(METRICS):
            raise ValueError('timing schema mismatch')
        for metric in METRICS:
            observation = timings[metric]
            if observation['status'] == 'measured':
                distribution([observation['seconds']])
            elif observation['status'] not in ('not_applicable', 'missing', 'failed'):
                raise ValueError('unknown timing status')
            elif not observation.get('reason') or 'seconds' in observation:
                raise ValueError('unmeasured timing needs reason and no numeric value')
        # Successful recovery must have a measured catch-up; silence only excuses text.
        if row['outcome'] == 'success' and timings['catchup_seconds']['status'] != 'measured':
            raise ValueError('success without measured catch-up')

    def group(ids):
        observations = [r for r in rows if r['id'] in ids]
        counts = Counter(r['outcome'] for r in observations)
        valid = counts['success']+counts['failure']
        quality_success = sum(r['outcome'] == 'success' and r['healthy_pass'] and
                              r['pacing_pass'] and r['window_matched'] for r in observations)
        metrics = {}
        for metric in METRICS:
            eligible = [r['timings'][metric] for r in observations
                        if r['outcome'] == 'success' and r['window_matched']]
            measured = [v['seconds'] for v in eligible if v['status'] == 'measured']
            metrics[metric] = dict(distribution(measured), statuses=dict(Counter(v['status'] for v in eligible)))
        return dict(planned=len(ids), executed=len(observations), missing=len(ids)-len(observations),
                    outcomes={k: counts[k] for k in ('success', 'failure', 'invalid')},
                    recovery_success_rate=counts['success']/valid if valid else None,
                    recovery_wilson95=wilson(counts['success'], valid),
                    service_quality_successes=quality_success,
                    service_quality_rate_per_executed=quality_success/len(observations) if observations else None,
                    unmatched_windows=sum(not r['window_matched'] for r in observations),
                    reasons=dict(Counter(r['reason'] for r in observations if r.get('reason'))),
                    conditional_success_timings=metrics)
    groups = {'all': group(set(expected))}
    for fault in ('kill', 'stop'):
        groups[fault] = group({k for k, v in expected.items() if v['fault'] == fault})
        for window in WINDOWS:
            groups[f'{fault}/{window}'] = group({k for k, v in expected.items()
                                                if v['fault'] == fault and v['window'] == window})
    return dict(schema=1, plan_sha256=fingerprint(p), complete=len(seen) == len(expected),
                missing_ids=sorted(set(expected)-seen), groups=groups,
                timing_scope='successful recoveries with matched window; failures/invalid/missing retained separately',
                percentile_method='nearest-rank; independent node faults, not sessions or result messages')


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest='command', required=True)
    create = sub.add_parser('plan'); create.add_argument('--seed', type=int, default=SEED)
    report = sub.add_parser('summarize'); report.add_argument('--plan', type=Path, required=True)
    report.add_argument('--observations', type=Path, required=True)
    args = parser.parse_args()
    result = plan(args.seed) if args.command == 'plan' else summarize(
        json.loads(args.plan.read_text()), json.loads(args.observations.read_text()))
    print(json.dumps(result, ensure_ascii=False, indent=2, allow_nan=False))


if __name__ == '__main__':
    main()
