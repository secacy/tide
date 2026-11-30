"""Offline recovery intervals and application-visible update gaps, without epoch subtraction."""
import argparse
import hashlib
import json
from pathlib import Path
import tarfile

from loaded_failover import threshold_interval

ARCHIVE_SHA = '8ea4a1f67d7c372c989c02038f3b62e4c513a84ad175df5d433306c60225ff6f'


def application_gap(row, signal):
    messages, arrivals = row['messages'], row['arrival_ns']
    if len(messages) != len(arrivals) or any(b < a for a, b in zip(arrivals, arrivals[1:])):
        raise ValueError('invalid application arrival history')
    if any(int(m['seq']) != i+1 for i, m in enumerate(messages)):
        raise ValueError('noncontiguous application updates')
    before = [(m, at) for m, at in zip(messages, arrivals) if at < signal['begin_ns']]
    after = [(m, at) for m, at in zip(messages, arrivals) if at >= signal['end_ns']]
    uncertain = sum(signal['begin_ns'] <= at < signal['end_ns'] for at in arrivals)
    if not before:
        return dict(status='missing', reason='no_prefault_application_update', uncertain_updates=uncertain)
    previous, previous_at = before[-1]
    if not after:
        return dict(status='no_postfault_update', previous_seq=previous['seq'], uncertain_updates=uncertain)
    first, at = after[0]
    text = next(((m, t) for m, t in after if m['text'] and m['text'] != previous['text']), None)
    return dict(status='measured', previous_seq=previous['seq'], next_seq=first['seq'],
                update_gap_seconds=(at-previous_at)/1e9,
                fault_to_next_update_seconds_interval=[(at-signal['end_ns'])/1e9, (at-signal['begin_ns'])/1e9],
                new_text_status='measured' if text else 'no_new_text',
                new_text_gap_seconds=(text[1]-previous_at)/1e9 if text else None,
                fault_to_new_text_seconds_interval=[(text[1]-signal['end_ns'])/1e9, (text[1]-signal['begin_ns'])/1e9] if text else None,
                uncertain_updates=uncertain,
                clock='driver application callback; not socket receive or clinical speech position')


def analyze(files):
    injections = [s for s in files['signals.json'] if s['name'] in ('KILL', 'STOP')]
    if len(injections) != 1 or injections[0].get('error') or injections[0]['fallback']:
        raise ValueError('requires exactly one valid injected node fault')
    signal = injections[0]
    detected = threshold_interval(files['states.json'], 'Started', 1, signal)
    caught = threshold_interval(files['states.json'], 'CaughtUp', 2, signal)
    if detected is None or caught is None:
        raise ValueError('missing detection/catch-up observation')
    # A sample may begin before injection; the causal duration cannot be negative.
    detected = [max(0, v) for v in detected]
    caught = [max(0, v) for v in caught]
    phases = [p for p in files['phases.json'] if p['name'] == 'formal']
    if len(phases) != 1:
        raise ValueError('missing formal cohort')
    victims = [r for r in phases[0]['rows'] if r['variant'] in (0, 6)]
    if len(victims) != 2:
        raise ValueError('requires two affected sessions')
    return dict(fault=signal['name'], first_detection_seconds_interval=detected,
                both_caught_seconds_interval=caught,
                first_detection_to_both_caught_seconds_interval=[max(0, caught[0]-detected[1]), max(0, caught[1]-detected[0])],
                affected=[dict(variant=r['variant'], application=application_gap(r, signal)) for r in victims],
                missing=['per-session exact detection events', 'parent-clock capacity/Ready milestones',
                         'matched realtime no-fault reference for natural update gaps'],
                scope='parent-clock observation intervals; post-detection combines capacity, Ready, replay and catch-up, not pure decode')


def from_archive(archive):
    if hashlib.sha256(archive.read_bytes()).hexdigest() != ARCHIVE_SHA:
        raise ValueError('historical archive identity changed')
    points = {}
    names = {'signals.json', 'states.json', 'phases.json'}
    with tarfile.open(archive) as tf:
        for member in tf:
            parts = Path(member.name).parts
            if member.isfile() and len(parts) == 3 and parts[0] == 'collection' and parts[1].startswith('enabled-') and parts[-1] in names:
                points.setdefault(parts[1], {})[parts[-1]] = json.load(tf.extractfile(member))
    if len(points) != 8:
        raise ValueError('historical cohort changed')
    return dict(source_sha256=ARCHIVE_SHA, points={k: analyze(v) for k, v in sorted(points.items())},
                note='offline-only; original failed SLO point remains failed; no new independent faults')


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('--archive', type=Path, required=True)
    a = p.parse_args()
    print(json.dumps(from_archive(a.archive), ensure_ascii=False, indent=2, allow_nan=False))


if __name__ == '__main__':
    main()
