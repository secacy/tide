"""Attribute restored text using physical RPC evidence, preserving ambiguous origin.

A result arriving immediately after the signal may have been in flight on the
source. It is not automatically evidence that replacement service has resumed.
This review never changes measurement files or their original assessment.
"""
from loaded_failover import canonical_ws,canonical_rpc
from reliability_report import effective_gap


def review(point,control,variant):
    """Inputs are decoded original files keyed by relative pathname."""
    signals=[s for s in point['signals.json'] or [] if s['name'] in ('KILL','STOP')]
    if len(signals)!=1:raise ValueError('requires one independent node fault')
    signal=signals[0]
    row=next(r for p in point['phases.json'] if p['name']=='formal' for r in p['rows'] if r['variant']==variant)
    bindings=[b for b in point['gateway/bindings.json'] if b['phase']=='formal' and b['variant']==variant]
    source={(b['worker'],b['rpc']) for b in bindings if b['worker']==0}
    target={(b['worker'],b['rpc']) for b in bindings if b['worker']!=0}
    if len(source)!=1:raise ValueError('source RPC identity')
    old=set();new=set()
    for e in point['gateway/rpc.json']['events']:
        if e.get('response',{}).get('segment_id'):
            key=(e['worker'],e['rpc']);c=canonical_rpc(e['response'])
            if key in source:old.add(c)
            if key in target:new.add(c)
    messages=row['messages'] or [];arrivals=row['arrival_ns'] or []
    if len(messages)!=len(arrivals) or any(b<a for a,b in zip(arrivals,arrivals[1:])):raise ValueError('application observation order')
    before=[(m,at) for m,at in zip(messages,arrivals) if at<signal['begin_ns']]
    rendered={};effective=[]
    for i,(m,at) in enumerate(zip(messages,arrivals)):
        if int(m['seq'])!=i+1:raise ValueError('noncontiguous application sequence')
        segment=m['segmentId'];text=m['text'];changed=bool(text and text!=rendered.get(segment,''));rendered[segment]=text
        if changed and at>=signal['end_ns']:effective.append((m,at))
    possible=[v for v in effective if canonical_ws(v[0]) in new]
    proven=[v for v in possible if canonical_ws(v[0]) not in old]
    result=dict(variant=variant,completed=row['client']['Completed'],failure_code=row.get('failure_code'),
                raw_first_postfault_effective=effective_gap(row,signal),source_rpcs=len(source),replacement_rpcs=len(target),
                clock='application callback and signal share driver monotonic epoch',
                attribution='replacement RPC result keys; source/target overlap is uncertain, not automatically restored')
    if not before:result.update(status='missing_prefault_update');return result
    previous,previous_at=before[-1];result['last_prefault_seq']=int(previous['seq'])
    if not possible:
        result.update(status='no_new_text' if row['client']['Completed'] else 'failed_without_restored_text',completion_tail_seconds=row.get('end_to_completed_seconds'));return result
    first=possible[0];last=proven[0] if proven else None
    result.update(status='measured' if last else 'right_censored_ambiguous_origin',origin_ambiguous=last is None or first[0]['seq']!=last[0]['seq'],
                  earliest_candidate_seq=int(first[0]['seq']),first_proven_replacement_seq=int(last[0]['seq']) if last else None,
                  fault_to_restored_update_seconds_interval=[(first[1]-signal['end_ns'])/1e9,(last[1]-signal['begin_ns'])/1e9 if last else None],
                  prefault_to_restored_update_seconds_interval=[(first[1]-previous_at)/1e9,(last[1]-previous_at)/1e9 if last else None])
    if control is not None:
        c=next(r for p in control['phases.json'] if p['name']=='formal' for r in p['rows'] if r['variant']==variant)
        indexed={};duplicates=set()
        for m,at in zip(c['messages'] or [],c['arrival_ns'] or []):
            key=canonical_ws(m)
            if key in indexed:duplicates.add(key)
            indexed[key]=at
        keys=[canonical_ws(previous),canonical_ws(first[0])]+([canonical_ws(last[0])] if last else [])
        if any(k not in indexed or k in duplicates for k in keys):result['natural_content_span_status']='missing_or_ambiguous_control_update'
        else:
            values=[(indexed[k]-indexed[keys[0]])/1e9 for k in keys[1:]]
            if any(v<0 for v in values):raise ValueError('control content order')
            result['natural_content_span_seconds_interval']=[values[0],values[-1] if last else None]
            result['natural_content_span_status']='measured' if last else 'right_censored_correspondence'
    return result
