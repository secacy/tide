"""Independent batch-probe accounting and output comparisons; no native calls."""
import argparse
from collections import Counter, defaultdict
import hashlib
import json
from pathlib import Path

from verify import INPUTS, digest, read, require, verify_report

MODES = ['legacy_serial', 'legacy_batch', 'serial', 'batch1', 'batch2', 'batch4',
         'batch4_reverse', 'batch4_identical', 'serial_cancel', 'batch4_cancel']


def plan():
    return [{'name': f'r{r}-{mode}', 'round': r, 'mode': mode}
            for r in (1, 2) for mode in (MODES if r == 1 else MODES[::-1])]


def config(mode):
    require(mode in MODES[2:], 'unknown new probe mode')
    return {'mode': mode, 'limit': 2 if mode == 'batch2' else 4 if mode.startswith('batch4') else 1,
            'reverse': mode == 'batch4_reverse', 'cancel': mode.endswith('_cancel'),
            'inputs': ['0']*4 if mode == 'batch4_identical' else ['0', '1', 'silence', '0']}


def groups(ids, limit, reverse):
    ordered = list(reversed(ids)) if reverse else list(ids)
    return [ordered[i:i+limit] for i in range(0, len(ordered), limit)]


def verify_rounds(rounds, calls, cfg, expected_active=None):
    by_round = defaultdict(list)
    for c in calls:
        if c['kind'] in ('ready', 'decode', 'decode_batch'):
            by_round[c['Tick'], c['Round']].append(c)
    seen = set()
    for row in rounds:
        key = row['Tick'], row['Round']
        require(key not in seen, 'duplicate ready round'); seen.add(key)
        events = by_round.pop(key, [])
        queries = [c for c in events if c['kind'] == 'ready']
        require(len({c['ids'][0] for c in queries}) == len(queries), 'duplicate ready query')
        if expected_active is not None:
            require({c['ids'][0] for c in queries}==expected_active[key], 'not all active streams queried')
        ids = row['IDs'] or []
        require(ids == [c['ids'][0] for c in queries if c['ready']], 'ready set mismatch')
        decodes = [c for c in events if c['kind'] in ('decode', 'decode_batch')]
        require([c['ids'] for c in decodes] == groups(ids, cfg['limit'], cfg['reverse']), 'batch membership/order/limit mismatch')
        first_decode = next((i for i,c in enumerate(events) if c['kind'] != 'ready'), len(events))
        require(all(c['kind'] == 'ready' for c in events[:first_decode]) and
                all(c['kind'] != 'ready' for c in events[first_decode:]), 'ready changed mid-round')
    require(not by_round, 'unrecorded ready round')


def verify_probe(report, mode):
    cfg = config(mode)
    require(report['Schema'] == 'tide.batch-isolation.v1' and report['Config'] == cfg and not report.get('failure'), 'schema/config/failure')
    streams, calls = report['Streams'], report['Calls']
    ids = ['0','1','2','3'] + (['replacement'] if cfg['cancel'] else [])
    require([s['ID'] for s in streams] == ids and [s['Input'] for s in streams] == cfg['inputs'] + (['0'] if cfg['cancel'] else []), 'stream/input identity')
    by_id = {s['ID']:s for s in streams}
    submitted, decoded, finished = Counter(), Counter(), set()
    opened, closed, canceled, completed = set(), set(), set(), set()
    expected_active = {}
    expected_steps, expected_ticks = defaultdict(list), defaultdict(list)
    readiness, previous_end, models = {}, 0, 0
    allowed = {'create_model','close_model','open','close_stream','accept','finish','ready',
               'decode','decode_batch','step_result','tick_result','cancel'}
    for c in calls:
        kind, members = c['kind'], c['ids']
        require(kind in allowed and members and len(set(members)) == len(members), 'invalid call/members')
        require(type(c['Start']) is int and type(c['Duration']) is int and c['Start'] >= previous_end and c['Duration'] >= 0, 'overlapping/invalid caller timing')
        previous_end = c['Start'] + c['Duration']
        if kind == 'create_model':
            require(models == 0 and members == ['model'] and not opened, 'model ownership'); models = 1; continue
        if kind == 'close_model':
            require(models == 1 and opened == closed and members == ['model'], 'early model release'); models = 2; continue
        require(models == 1 and set(members) <= set(ids), 'unknown model/stream')
        if kind == 'open':
            require(len(members) == 1 and members[0] not in opened, 'duplicate open')
            if members == ['replacement']: require('0' in closed and '0' in canceled, 'replacement before cancellation release')
            opened.update(members); continue
        require(set(members) <= opened and not set(members)&closed, 'call after stream release')
        if kind == 'close_stream':
            require(len(members) == 1, 'invalid close'); closed.update(members); continue
        require(not set(members)&canceled, 'call after cancellation')
        require(not set(members)&completed, 'call after completion')
        if kind == 'accept':
            sid = members[0]; n = c.get('samples')
            require(len(members)==1 and sid not in finished and type(n) is int and 0<n<=1600, 'invalid input chunk')
            require(n == min(1600,by_id[sid]['Total']-submitted[sid]), 'changed chunk boundary')
            submitted[sid] += n
        elif kind == 'finish':
            sid = members[0]
            require(len(members)==1 and sid not in finished and submitted[sid]==by_id[sid]['Total'], 'invalid/duplicate finish')
            finished.add(sid)
        elif kind == 'ready':
            require(len(members)==1 and type(c.get('ready')) is bool, 'invalid readiness')
            expected_active.setdefault((c['Tick'],c['Round']), opened-closed-canceled-completed)
            readiness[members[0]]=c['ready']
        elif kind in ('decode','decode_batch'):
            require(kind == ('decode' if mode.startswith('serial') else 'decode_batch'), 'wrong API')
            require(len(members)<=cfg['limit'] and all(readiness.get(s) is True for s in members), 'decode without ready/too large')
            for sid in members:
                readiness[sid]=False; decoded[sid]+=1
                expected_steps[sid].append((submitted[sid],decoded[sid],sid in finished,c['Tick'],c['Round'],members))
        elif kind == 'tick_result':
            sid=members[0]; expected_ticks[sid].append((submitted[sid],decoded[sid],sid in finished))
            if sid in finished: completed.add(sid)
        elif kind == 'cancel':
            require(cfg['cancel'] and members==['0'] and 16000<=submitted['0']<by_id['0']['Total'] and decoded['0']>0, 'invalid cancellation boundary')
            canceled.add('0')
    require(models==2 and opened==closed==set(ids), 'model/stream cleanup incomplete')
    require(canceled==({'0'} if cfg['cancel'] else set()), 'wrong cancellation set')
    require(finished==set(ids)-canceled, 'missing finish')
    for sid,s in by_id.items():
        require((s['Total'],s['Hash'])==INPUTS[s['Input']], 'PCM identity')
        require(s['Submitted']==submitted[sid] and s['Steps']==decoded[sid]>0, 'input/decode accounting')
        require(s['State']==('canceled' if sid in canceled else 'completed'), 'terminal mismatch')
        require(sid in canceled or s['Submitted']==s['Total'], 'incomplete input')
        observed=[(r['Samples'],r['Step'],r['Finished'],r['Tick'],r['Round'],r['Members']) for r in s['Snapshots']]
        require(observed==expected_steps[sid], 'step context/membership mismatch')
        require([(r['Samples'],r['Step'],r['Finished']) for r in s['Ticks']]==expected_ticks[sid], 'tick accounting')
        require(Counter(c['ids'][0] for c in calls if c['kind']=='step_result')[sid]==decoded[sid], 'missing/extra step result')
        require(all(isinstance(r['Text'],str) and all(isinstance(t,str) for t in r['Tokens'] or []) and
                    (r['Times'] is None or len(r['Times'])==len(r['Tokens'] or [])) for r in s['Snapshots']), 'invalid snapshot')
        require(s['Ticks'] and (sid in canceled or s['Ticks'][-1]['Finished']), 'missing final tick')
    verify_rounds(report['Rounds'], calls, cfg, expected_active)
    decodes=[c for c in calls if c['kind'] in ('decode','decode_batch')]
    require(len(calls)<=20006 and (cfg['limit']==1 or any(len(c['ids'])>1 for c in decodes)), 'call budget or no actual batch')
    return {'streams':len(ids),'completed':len(finished),'canceled':len(canceled),
            'batch_sizes':dict(sorted(Counter(str(len(c['ids'])) for c in decodes).items())),
            'decode_wall_ns':sum(c['Duration'] for c in decodes),
            'max_decode_call_ns':max(c['Duration'] for c in decodes),
            'final_text':{sid:s['Ticks'][-1]['Text'] for sid,s in by_id.items() if sid not in canceled}}


def compare_stream(candidate, reference):
    contexts = lambda s:[(r['Samples'],r['Step'],r['Finished']) for r in s['Snapshots']]
    a,b=candidate['Snapshots'],reference['Snapshots']
    first=None
    for i,(x,y) in enumerate(zip(a,b)):
        if any(x[k]!=y[k] for k in ('Samples','Step','Finished','Text','Tokens','Times')):
            first={'index':i,'samples':x['Samples'],'step':x['Step'],'finished':x['Finished'],
                   'actual_text':x['Text'],'reference_text':y['Text'],'actual_members':x['Members'],
                   'text_equal':x['Text']==y['Text'],'tokens_equal':x['Tokens']==y['Tokens'],'timestamps_equal':x['Times']==y['Times']};break
    if first is None and len(a)!=len(b): first={'length_mismatch':[len(a),len(b)]}
    return {'contexts_equal':contexts(candidate)==contexts(reference),
            'final_equal':candidate['Ticks'][-1]['Text']==reference['Ticks'][-1]['Text'],
            **{label:[r[key] for r in a]==[r[key] for r in b] for label,key in
               [('step_text_equal','Text'),('tokens_equal','Tokens'),('timestamps_equal','Times')]},
            'first_difference':first}


def verify(folder):
    root=Path(folder)
    manifest=read(root/'manifest.json')
    for name,want in manifest.items():
        path=(root/name).resolve()
        require(path.is_relative_to(root.resolve()) and digest(path)==want,'artifact hash mismatch: '+name)
    conditions=read(root/'conditions.json');slots=read(root/'slots.json')
    require(conditions['schema']=='tide.batch-conditions.v1' and conditions['plan']==plan(),'condition/plan changed')
    for key,value in {'sdk':'sherpa-onnx-go-macos@v1.13.8','threads':2,'realtime':False,'chunk_samples':1600,
                      'leading_padding_samples':4800,'tail_padding_samples':9600,'single_native_caller':True}.items():
        require(conditions.get(key)==value,'changed condition: '+key)
    for name,want in read(root/'frozen.json').items():
        require(manifest.get(name)==want,'frozen source/condition changed: '+name)
    require(conditions['external_before']==read(root/'external-after.json'),'external identity changed')
    require(len(slots)==20 and all({k:s[k] for k in ('name','round','mode')}==p for s,p in zip(slots,plan())),'slot identity')
    reports,stats={},{}
    for slot in slots:
        require(slot['state']=='returned' and slot['exit_code']==0 and 0<slot['elapsed_ns']<90_000_000_000,'process failed/not run: '+slot['name'])
        mode=slot['mode'];r=read(root/slot['name']/'summary.json');reports[slot['name']]=r
        stats[slot['name']]=verify_report(r,'shared_batch' if mode=='legacy_batch' else 'shared_serial') if mode.startswith('legacy') else verify_probe(r,mode)
    comparisons=[];legacy=[]
    for repeat in (1,2):
        serial=reports[f'r{repeat}-serial'];ref={s['ID']:s for s in serial['Streams']}
        cancel_ref={s['ID']:s for s in reports[f'r{repeat}-serial_cancel']['Streams']}
        original=reports[f'r{repeat}-legacy_serial']['streams']
        for sid,s in ref.items():
            baseline=next(r for r in original if r['input']==s['Input'])
            legacy.append({'round':repeat,'stream':sid,'new_tick_equal_legacy':
                           [{'samples':t['Samples'],'text':t['Text']} for t in s['Ticks']]==baseline['snapshots']})
        for mode in MODES[3:]:
            for s in reports[f'r{repeat}-{mode}']['Streams']:
                if s['State']!='completed':continue
                if mode=='batch4_cancel': reference=cancel_ref[s['ID']]
                elif mode=='batch4_identical' or s['ID']=='replacement':reference=ref['0']
                else:reference=ref[s['ID']]
                comparisons.append({'case':f'r{repeat}-{mode}','stream':s['ID'],'input':s['Input'],**compare_stream(s,reference)})
        legacy.append({'round':repeat,'legacy_batch_final_equal':
                       [s['text'] for s in reports[f'r{repeat}-legacy_batch']['streams']]==[s['text'] for s in original]})
    cross_round=[]
    for mode in MODES[2:]:
        a=reports[f'r1-{mode}']['Streams'];b=reports[f'r2-{mode}']['Streams']
        cross_round += [{'mode':mode,'stream':s['ID'],**compare_stream(s,t)} for s,t in zip(a,b) if s['State']=='completed']
    return {'structural_valid':True,'cases':stats,'legacy':legacy,'comparisons':comparisons,
            'cross_round':cross_round,'transparent_final_equal':all(c['final_equal'] for c in comparisons),
            'transparent_step_text_equal':all(c['step_text_equal'] for c in comparisons),
            'scope':'native-only two fixed rounds; output differences retained; no real-time capacity or equivalent speedup claim'}


if __name__=='__main__':
    parser=argparse.ArgumentParser(description=__doc__);parser.add_argument('folder',type=Path);args=parser.parse_args()
    print(json.dumps(verify(args.folder),ensure_ascii=False,indent=2))
