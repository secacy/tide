"""Recompute direct order/composition controls from completed batch slots only."""
import argparse
from collections import defaultdict
import json
from pathlib import Path

from batch_verify import compare_stream, verify
from verify import read, require


def reconcile_original(root):
    # Legacy batch-size Counter keys are ints in memory and strings in JSON.
    # Compare serialized values, preserving the initial verification artifact.
    original=read(root/'verified.json')
    require(json.loads(json.dumps(verify(root)))==original,'original verification changed')
    return original


def analyze(folder):
    root=Path(folder)
    original=reconcile_original(root)
    reports={s['name']:read(root/s['name']/'summary.json') for s in read(root/'slots.json')}
    order,composition,silence=[],[],[]
    for repeat in (1,2):
        forward={s['ID']:s for s in reports[f'r{repeat}-batch4']['Streams']}
        for s in reports[f'r{repeat}-batch4_reverse']['Streams']:
            order.append({'round':repeat,'stream':s['ID'],**compare_stream(s,forward[s['ID']])})
        streams=reports[f'r{repeat}-batch2']['Streams']
        composition.append({'round':repeat,'same_input_streams':['0','3'],**compare_stream(streams[0],streams[3])})
    for case,r in reports.items():
        if case.split('-',1)[1].startswith('legacy'):
            continue
        for s in r['Streams']:
            if s['Input']=='silence':
                silence.append({'case':case,'stream':s['ID'],'all_text_and_tokens_empty':
                                all(not step['Text'] and not step['Tokens'] for step in s['Snapshots']) and
                                all(not tick['Text'] for tick in s['Ticks'])})
    by_mode=defaultdict(list)
    for row in original['comparisons']:by_mode[row['case'].split('-',1)[1]].append(row)
    summary={mode:{'completed_comparisons':len(rows),
                    **{key:sum(r[key] for r in rows) for key in ('contexts_equal','final_equal','step_text_equal','tokens_equal','timestamps_equal')}}
             for mode,rows in sorted(by_mode.items())}
    return {'original':original,'summary_by_mode':summary,'reverse_vs_forward':order,
            'same_audio_different_batch_partners':composition,'silence_controls':silence,
            'all_reverse_equal':all(c['final_equal'] and c['step_text_equal'] and c['tokens_equal'] and c['timestamps_equal'] for c in order),
            'all_silence_empty':all(c['all_text_and_tokens_empty'] for c in silence),
            'decision':'Multi-member batching is not a transparent replacement under the current exact-output contract. Product serial executor unchanged; native mechanism unresolved.'}


if __name__=='__main__':
    parser=argparse.ArgumentParser(description=__doc__);parser.add_argument('folder',type=Path);args=parser.parse_args()
    print(json.dumps(analyze(args.folder),ensure_ascii=False,indent=2))
