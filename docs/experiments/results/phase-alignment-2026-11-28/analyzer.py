"""Read-only phase/queue analysis of the pinned complete-Gateway archive; no ASR."""
import argparse
import bisect
from collections import Counter, defaultdict
import hashlib
import json
import lzma
import math
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tarfile
import tempfile

ARCHIVE_SHA = 'fe3367445fd888f1e0549475ec02dfc7dcd97ccb145a9ef7de41bf83b7f7a4ba'
WINDOWS_NS = (1_000_000, 5_000_000, 10_000_000)


def quantiles(values):
    ordered = sorted(values)
    return {'count': len(ordered), **{name: ordered[math.ceil(p * len(ordered))-1] if ordered else None
            for name, p in [('p50', .5), ('p95', .95), ('p99', .99), ('max', 1)]}}


def commands_for_case(case, trace):
    """Annotate Decode context using actual per-RPC input/Finish/segment order."""
    if trace['dropped'] or trace['id'] != case['rpc_id']:
        raise ValueError('trace identity or budget')
    actions = []
    for event in trace['events']:
        if event['kind'] in ('audio', 'eof'):
            actions.append((event['At'], 0, event))
        elif event['kind'] == 'command':
            actions.append((event['Begin'], 1, event))
    result = []
    flush, offset = False, 0
    for _, _, event in sorted(actions, key=lambda e: (e[0], e[1])):
        if event['kind'] == 'audio':
            flush, offset = False, event['Offset']
        elif event['kind'] == 'eof':
            flush = True
        else:
            name = event['name']
            if name == 'finish':
                flush = True
            if name == 'start_segment':
                flush = False
            result.append({'worker': case['worker'], 'phase': case['phase'], 'case': case['id'],
                           'rpc': case['rpc_id'], 'session': event['Session'], 'id': event['Command'],
                           'name': name, 'begin': event['Begin'], 'run': event['Run'], 'end': event['At'],
                           'failed': event['Failed'], 'skipped': event['Skipped'], 'offset': offset,
                           'flush': flush, 'epoch': trace['epoch']})
    return result


def validate_commands(commands):
    identities, sessions, epochs = set(), {}, {}
    by_worker, by_session = defaultdict(list), defaultdict(list)
    for c in commands:
        key = c['worker'], c['id']
        session = c['worker'], c['session']
        if key in identities or c['id'] <= 0 or c['session'] <= 0:
            raise ValueError('duplicate or invalid command identity')
        identities.add(key)
        if sessions.setdefault(session, c['rpc']) != c['rpc']:
            raise ValueError('session shared by RPCs')
        if epochs.setdefault(c['worker'], c['epoch']) != c['epoch']:
            raise ValueError('different epochs within Worker')
        if not 0 < c['begin'] <= c['end']:
            raise ValueError('invalid command interval')
        if c['skipped']:
            if c['run'] != 0:
                raise ValueError('skipped command has execution')
        elif not c['begin'] <= c['run'] <= c['end']:
            raise ValueError('invalid execution interval')
        else:
            by_worker[c['worker']].append(c)
        by_session[session].append(c)
    for rows in by_worker.values():
        ordered = sorted(rows, key=lambda c: (c['run'], c['end']))
        if any(a['end'] > b['run'] for a, b in zip(ordered, ordered[1:])):
            raise ValueError('owner executions overlap')
    for rows in by_session.values():
        ordered = sorted(rows, key=lambda c: c['begin'])
        if any(a['end'] > b['begin'] for a, b in zip(ordered, ordered[1:])):
            raise ValueError('more than one command per session')
    return by_worker


def cover_queue(command, ordered, ends):
    """Intersect actual executed wall intervals with this command's queue."""
    lo, hi = command['begin'], command['run']
    decode = other = 0
    blockers = []
    i = bisect.bisect_right(ends, lo)
    while i < len(ordered) and ordered[i]['run'] < hi:
        c = ordered[i]
        overlap = max(0, min(hi, c['end']) - max(lo, c['run']))
        if overlap:
            blockers.append(c['id'])
            if c['name'] == 'decode_snapshot':
                decode += overlap
            else:
                other += overlap
        i += 1
    if decode + other > hi - lo:
        raise ValueError('coverage exceeds queue')
    return {'queue_ns': hi-lo, 'decode_covered_ns': decode, 'other_covered_ns': other,
            'uncovered_ns': hi-lo-decode-other, 'blockers': blockers}


def pending_decode_snapshots(ordered):
    """Snapshot only already-submitted peers at recorded starts; no replay model."""
    accepted = sorted(ordered, key=lambda c: c['begin'])
    pending, out, i = {}, {}, 0
    for current in sorted(ordered, key=lambda c: (c['run'], c['id'])):
        at = current['run']
        while i < len(accepted) and accepted[i]['begin'] <= at:
            c = accepted[i]
            pending[c['id']] = c
            i += 1
        pending = {key: c for key, c in pending.items() if c['run'] > at}
        peers = [c for c in pending.values() if c['name'] == 'decode_snapshot' and not c['failed']]
        if any(c['session'] == current['session'] for c in peers):
            raise ValueError('pending own-session decode')
        out[current['id']] = sorted(c['id'] for c in peers)
    return out


def first_writes(timeline):
    if timeline['dropped']:
        raise ValueError('client event budget')
    writes = {}
    for event in timeline['records']:
        if event['kind'] == 'client.audio_write':
            writes.setdefault(event['offset'], event)
    if any(e['failed'] or e['bytes'] != 3200 for e in writes.values()):
        raise ValueError('invalid original Write')
    return writes


def input_spreads(members, root):
    """All member Writes share a client epoch; Recv uses its own Worker epoch."""
    client_epochs, worker_epochs = set(), set()
    writes, receives = [], []
    for case, trace in members:
        timeline = json.loads((root/'candidate/timeline'/f"{case['id']}.json").read_text())
        client_epochs.add(timeline['epoch']); worker_epochs.add(trace['epoch'])
        writes.append(first_writes(timeline))
        receives.append({e['Offset']-e['Bytes']: e['At'] for e in trace['events'] if e['kind'] == 'audio'})
    if len(client_epochs) != 1 or len(worker_epochs) != 1:
        raise ValueError('input clocks do not share epochs')
    offsets = set(writes[0])
    if any(set(row) != offsets for row in writes+receives):
        raise ValueError('input chunk coverage differs')
    rows = []
    for offset in sorted(offsets):
        w = [row[offset]['start_ns'] for row in writes]
        r = [row[offset] for row in receives]
        rows.append({'offset': offset, 'write_spread_ns': max(w)-min(w), 'recv_spread_ns': max(r)-min(r)})
    return {'streams': len(members), 'chunks': len(rows),
            'write_spread_ns': quantiles([r['write_spread_ns'] for r in rows]),
            'recv_return_spread_ns': quantiles([r['recv_spread_ns'] for r in rows]),
            'write_within_5ms_chunks': sum(r['write_spread_ns'] <= 5_000_000 for r in rows)}, rows


def describe_commands(rows):
    queue = sum(c['queue_ns'] for c in rows)
    return {'commands': len(rows), 'queue_ns': quantiles([c['queue_ns'] for c in rows]),
            'execution_ns': quantiles([c['end']-c['run'] for c in rows]),
            'decode_covered_queue_ns': quantiles([c['decode_covered_ns'] for c in rows]),
            'decode_share_of_summed_queue': sum(c['decode_covered_ns'] for c in rows)/queue if queue else None,
            'natural_candidate_size_counts': dict(sorted(Counter(str(1+len(c['pending_decode_peers'])) for c in rows).items()))}


def analyze(root):
    root = Path(root)
    linked = json.loads((root/'summary.json').read_text())
    if not linked['linkage_valid']:
        raise ValueError('source linkage invalid')
    commands, members = [], defaultdict(list)
    for case in linked['cases']:
        trace = json.loads((root/f"candidate/worker-{case['worker']:02d}/{case['rpc_id']}.json").read_text())
        members[case['phase'], case['worker']].append((case, trace))
        commands += commands_for_case(case, trace)
    by_worker = validate_commands(commands)
    if len(commands) != linked['unique_command_count'] or len(linked['cases']) != 41:
        raise ValueError('source command/RPC coverage')
    lookup = {}
    for worker, rows in by_worker.items():
        ordered = sorted(rows, key=lambda c: (c['run'], c['end']))
        ends = [c['end'] for c in ordered]
        snapshots = pending_decode_snapshots(ordered)
        for c in ordered:
            c.update(cover_queue(c, ordered, ends))
            c['pending_decode_peers'] = snapshots[c['id']]
            lookup[worker, c['id']] = c
    groups, details = [], {'decode_commands': [], 'ordinary_results': [], 'input_spreads': {}}
    for (phase, worker), group in sorted(members.items()):
        if phase == 'warmup':
            continue
        rows = [c for case, _ in group for c in commands if c['case'] == case['id'] and c['name'] == 'decode_snapshot' and not c['skipped'] and not c['failed']]
        ordinary = [c for c in rows if not c['flush']]
        ordered = sorted(ordinary, key=lambda c: c['begin'])
        begins = [c['begin'] for c in ordered]
        concentration = {}
        for window in WINDOWS_NS:
            buckets = {'near_peer': [], 'no_near_peer': []}
            for c in ordinary:
                nearby = ordered[bisect.bisect_left(begins, c['begin']-window):bisect.bisect_right(begins, c['begin']+window)]
                peers = {p['session'] for p in nearby if p['session'] != c['session']}
                c.setdefault('nearby_peer_counts', {})[str(window)] = len(peers)
                buckets['near_peer' if peers else 'no_near_peer'].append(c)
            concentration[str(window)] = {key: describe_commands(value) for key, value in buckets.items()}
        item = {'phase': phase, 'worker': worker, 'ordinary_decode': describe_commands(ordinary),
                'flush_decode': describe_commands([c for c in rows if c['flush']]), 'submission_windows_ns': concentration}
        if phase in ('baseline', 'probe'):
            item['inputs'], spreads = input_spreads(group, root)
            details['input_spreads'][f'{phase}/worker-{worker}'] = spreads
        groups.append(item)
        details['decode_commands'] += rows
    for case in linked['cases']:
        if case['phase'] == 'warmup' or case['role'] in ('stop_target', 'recovery_target'):
            continue
        for r in case['results']:
            if r['kind'] != 'audio_partial':
                continue
            prefix = [lookup[case['worker'], cid] for cid in r['command_ids']]
            q, covered, other, uncovered = (sum(c[key] for c in prefix) for key in ('queue_ns', 'decode_covered_ns', 'other_covered_ns', 'uncovered_ns'))
            if abs(q-round(r['queue_seconds']*1e9)) > 3:
                raise ValueError('original result queue mismatch')
            details['ordinary_results'].append({'case': case['id'], 'worker': case['worker'], 'phase': case['phase'],
                'seq': r['seq'], 'end_offset': r['end_offset'], 'end_to_end_ns': round(r['end_to_end_seconds']*1e9),
                'queue_ns': q, 'decode_covered_ns': covered, 'other_covered_ns': other, 'uncovered_ns': uncovered,
                'execution_ns': round(r['execution_seconds']*1e9), 'command_ids': r['command_ids']})
    result_rows = details['ordinary_results']
    report = {'source_sha256': ARCHIVE_SHA, 'unique_commands': len(commands), 'rpc_count': len(linked['cases']),
              'groups': groups, 'ordinary_results': len(result_rows),
              'result_queue_coverage': {key: quantiles([r[key] for r in result_rows]) for key in ('queue_ns', 'decode_covered_ns', 'other_covered_ns', 'uncovered_ns')},
              'slowest_ordinary_results': sorted(result_rows, key=lambda r: (-r['end_to_end_ns'], r['case'], r['seq']))[:8],
              'scope': 'Observed serial trajectory only. Pending snapshots overlap; no batching simulation, causal phase claim, CPU attribution, or repair of old failures.'}
    return report, details


def recompute(archive):
    """Verify pinned evidence and execute only its frozen offline verifier."""
    if hashlib.sha256(archive.read_bytes()).hexdigest() != ARCHIVE_SHA:
        raise ValueError('unexpected source archive SHA')
    with tempfile.TemporaryDirectory(prefix='tide-phase-', dir='/private/tmp') as temporary:
        root = Path(temporary)
        with tarfile.open(archive) as tar:
            tar.extractall(root, filter='data')
        manifest = json.loads((root/'manifest.json').read_text())
        for name, expected in manifest.items():
            p = (root/name).resolve()
            if not p.is_relative_to(root) or hashlib.sha256(p.read_bytes()).hexdigest() != expected:
                raise ValueError('source manifest mismatch')
        result = subprocess.run([sys.executable, str(root/'verify.py')], cwd=root,
                                env=os.environ | {'PYTHONDONTWRITEBYTECODE': '1'},
                                capture_output=True, text=True, timeout=60)
        if result.returncode:
            raise ValueError('frozen offline verifier failed: '+result.stdout+result.stderr)
        report, details = analyze(root/'formal')
        return report, details, {'source_sha256': ARCHIVE_SHA, 'verified_files': len(manifest),
                                 'frozen_verifier_stdout': result.stdout.strip(), 'new_asr_runs': 0}


def write_json(path, value):
    path.write_text(json.dumps(value, ensure_ascii=False, indent=2, sort_keys=True)+'\n')


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--archive', type=Path, required=True)
    destination = parser.add_mutually_exclusive_group(required=True)
    destination.add_argument('--output', type=Path)
    destination.add_argument('--verify-output', type=Path)
    args = parser.parse_args()
    report, details, provenance = recompute(args.archive.resolve())
    out = args.output or args.verify_output
    if args.verify_output:
        for name, expected in json.loads((out/'manifest.json').read_text()).items():
            if hashlib.sha256((out/name).read_bytes()).hexdigest() != expected:
                raise ValueError('analysis artifact changed: '+name)
        assert report == json.loads((out/'review.json').read_text())
        assert details == json.loads(lzma.decompress((out/'details.json.xz').read_bytes()))
        assert provenance == json.loads((out/'provenance.json').read_text())
        print('phase analysis, queue intersections and pending snapshots independently verified')
        return
    out.mkdir()
    write_json(out/'review.json', report)
    write_json(out/'provenance.json', provenance)
    (out/'details.json.xz').write_bytes(lzma.compress(json.dumps(details, sort_keys=True).encode()))
    shutil.copy2(__file__, out/'analyzer.py')
    write_json(out/'manifest.json', {p.name: hashlib.sha256(p.read_bytes()).hexdigest() for p in sorted(out.iterdir()) if p.is_file()})
    print('verified RPCs', report['rpc_count'], 'commands', report['unique_commands'], 'ordinary results', report['ordinary_results'])


if __name__ == '__main__':
    main()
