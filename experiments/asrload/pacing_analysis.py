"""Join process-local source/write events and verify the production lag metric."""
import json
from pathlib import Path


def decompose(read,source,write):
    planned=source['plan_ns'];start=read['start_ns'];end=read['at_ns'];at=write['start_ns']
    return {'offset':write['offset'],'bytes':write['bytes'],'plan_ns':planned,'read_start_ns':start,'read_end_ns':end,
        'source_event_ns':source['at_ns'],'write_start_ns':at,'write_end_ns':write['at_ns'],
        'before_read_ns':start-planned,'read_ns':end-start,'after_read_to_write_ns':at-end,
        'source_emit_gap_ns':source['at_ns']-end,'emit_to_write_ns':at-source['at_ns'],
        'write_call_ns':write['at_ns']-at,'write_lag_ns':at-planned}


def timeline(path,case,realtime):
    return timeline_data(json.loads(Path(path).read_text()),case,realtime)


def timeline_data(data,case,realtime):
    events=data['records'];errors=[];kinds={}
    if data['dropped']:errors.append('event_budget_exhausted')
    for e in events:
        if e['kind'] in ('diag.source_read','client.source_chunk','client.audio_write') and e['bytes']>0:
            key=(e['kind'],e['offset'])
            if key in kinds:errors.append('duplicate_event')
            kinds[key]=e
    chunks=[]
    expected=case.get('timeline_audio_bytes',case['seconds']*32000)
    for offset in range(0,expected,3200):
        group=[kinds.get((k,offset)) for k in ('diag.source_read','client.source_chunk','client.audio_write')]
        if any(e is None for e in group):errors.append('missing_event');continue
        if any(e['failed'] or e['bytes']!=3200 for e in group):errors.append('invalid_event')
        chunk=decompose(*group)
        if any(chunk[k]<0 for k in ('read_ns','after_read_to_write_ns','source_emit_gap_ns','emit_to_write_ns','write_call_ns')):errors.append('invalid_causal_order')
        if chunk['write_lag_ns']!=chunk['before_read_ns']+chunk['read_ns']+chunk['after_read_to_write_ns']:errors.append('sum_mismatch')
        chunks.append(chunk)
    writes=sum(e['kind']=='client.audio_write' for e in events)
    if writes!=expected//3200:errors.append('write_denominator')
    worst=max(chunks,key=lambda c:c['write_lag_ns']) if realtime and chunks else None
    observed=max(0,worst['write_lag_ns']) if worst else None;reported=case['client']['Timings']['MaxAudioWriteLag']
    if realtime and (observed is None or abs(observed-reported)>2):errors.append('production_lag_mismatch')
    late=[c for c in chunks if realtime and c['write_lag_ns']>50_000_000]
    neighbors=[c for c in chunks if worst and abs(c['offset']-worst['offset'])<=6400]
    return {'id':case['id'],'valid':not errors,'errors':sorted(set(errors)),'expected_chunks':expected//3200,
        'recorded_audio_writes':writes,'dropped':data['dropped'],'max_lag_ns':observed,'reported_max_lag_ns':reported if realtime else None,
        'late_chunks':late,'worst':worst,'neighbors':neighbors,'epoch':data['epoch']}


def analyze_pacing(root):
    root=Path(root);out=root/'candidate';plan=json.loads((root/'plan.json').read_text());phases=[]
    for p in plan['phases']:
        cases=[]
        for job in p['jobs']:
            case=json.loads((out/'cases'/(job['id']+'.json')).read_text());cases.append(timeline(out/'timeline'/(job['id']+'.json'),case,p['realtime']))
        phases.append({'name':p['name'],'realtime':p['realtime'],'valid':all(c['valid'] for c in cases),'cases':cases,
            'late_chunks':sum(len(c['late_chunks']) for c in cases),'max_lag_ns':max((c['max_lag_ns'] for c in cases if c['max_lag_ns'] is not None),default=None)})
    client=json.loads((out/'client-meta.json').read_text());gateway=json.loads((out/'gateway/ready.json').read_text())
    split=client['pid']!=gateway['pid']
    return {'valid':all(p['valid'] for p in phases) and split==plan.get('split_gateway',False),
        'split_gateway_verified':split,'client_pid':client['pid'],'gateway_pid':gateway['pid'],'phases':phases,
        'scope':'same-process intervals only; no cross-process one-way latency subtraction'}
