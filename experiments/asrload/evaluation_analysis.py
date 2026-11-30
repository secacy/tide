"""Bounded evaluation milestones joined to physical RPCs; no independent epochs subtracted."""
from pathlib import Path
from loaded_failover import load, distribution, full_distribution
from failover_recovery_timing import application_gap

KINDS={'replay.selected','replay.rpc_bound','replay.ready','replay.detected','replay.caught_up'}


def event_bracket(states, stream, attempt, kind, signal):
    """Parent request bounds bracket the first HTTP observation of one event."""
    previous=None
    for row in states:
        if row.get('error'):continue
        observation=row['state'].get('evaluation')
        if observation is None:raise ValueError('missing evaluation observation')
        if observation['dropped']:raise ValueError('evaluation event loss')
        found=any((e['stream_id'],e['attempt'],e['kind'])==(stream,attempt,kind) for e in observation['events'] or [])
        if found:
            if previous is None:raise ValueError('event has no preceding observation')
            return [max(0,(previous['begin_ns']-signal['end_ns'])/1e9),max(0,(row['end_ns']-signal['begin_ns'])/1e9)]
        previous=row
    return None


def stage_analysis(path):
    path=Path(path);run=load(path/'run.json');plan=run['plan'];evaluation=plan.get('evaluation')
    if not evaluation:raise ValueError('explicit evaluation plan required')
    capture=load(path/'gateway/evaluation-events.json')
    if capture['dropped'] or not 0<len(capture['events'])<=512:raise ValueError('invalid stage capture budget')
    bindings=load(path/'gateway/bindings.json');bmap={(b['worker'],b['rpc']):b for b in bindings}
    grouped={};bound={}
    for e in capture['events']:
        if e['kind'] not in KINDS or e['stream_id']<=0 or e['attempt']<=0 or e['at_ns']<0:raise ValueError('invalid stage identity')
        grouped.setdefault(e['stream_id'],[]).append(e)
        if e['kind']=='replay.rpc_bound':
            key=(int(e['worker_id']),e['rpc'])
            if key in bound or key not in bmap:raise ValueError('ambiguous stage RPC binding')
            bound[key]=e['stream_id']
    if set(bound)!=set(bmap):raise ValueError('stage RPC denominator')
    signals=[s for s in load(path/'signals.json') or [] if s['name'] in ('KILL','STOP')]
    baseline=evaluation['baseline']
    if len(signals)!=int(not baseline):raise ValueError('fault denominator')
    signal=signals[0] if signals else dict(begin_ns=run['evaluation_marker_ns'],end_ns=run['evaluation_marker_ns'])
    if signal['begin_ns']<=0 or signal['end_ns']<signal['begin_ns']:raise ValueError('invalid fault/marker clock')
    status=run['injection_status']
    valid_distribution=full_distribution(status) if evaluation['sessions']==12 else distribution(status)
    if not valid_distribution:raise ValueError('invalid marker distribution')
    states=load(path/'states.json')
    rows=next(p['rows'] for p in load(path/'phases.json') if p['name']=='formal')
    victims=[]
    for sid,events in grouped.items():
        events=sorted(events,key=lambda e:e['at_ns'])
        selected=[e for e in events if e['kind']=='replay.selected']
        attempts={e['attempt'] for e in selected}
        if len(selected)!=len(attempts) or not selected or selected[0]['attempt']!=1:raise ValueError('selection attempt identity')
        for a in attempts:
            own=[e for e in events if e['attempt']==a]
            counts={kind:sum(e['kind']==kind for e in own) for kind in KINDS}
            if counts['replay.selected']!=1 or counts['replay.rpc_bound']!=1 or any(n>1 for n in counts.values()):raise ValueError('duplicate/missing attempt event')
            by_kind={e['kind']:e for e in own}
            if by_kind['replay.rpc_bound']['at_ns']<by_kind['replay.selected']['at_ns']:raise ValueError('RPC precedes selection')
            if 'replay.ready' in by_kind and by_kind['replay.ready']['at_ns']<by_kind['replay.rpc_bound']['at_ns']:raise ValueError('Ready precedes RPC')
            if 'replay.caught_up' in by_kind and ('replay.ready' not in by_kind or by_kind['replay.caught_up']['at_ns']<by_kind['replay.ready']['at_ns']):raise ValueError('catch-up precedes Ready')
        initial=[key for key,value in bound.items() if value==sid and bmap[key]['phase']=='formal' and key[0]==0]
        if not initial:continue
        if len(initial)!=1:raise ValueError('ambiguous victim')
        variant=bmap[initial[0]]['variant'];row=next(r for r in rows if r['variant']==variant)
        detected=[e for e in events if e['kind']=='replay.detected']
        replacements=[e for e in selected if e['attempt']>1]
        result=dict(stream_id=sid,variant=variant,application=application_gap(row,signal),replacements=len(replacements),
                    completed=row['client']['Completed'],failure_code=row.get('failure_code'))
        if detected:
            first=detected[0]
            bracket=event_bracket(states,sid,first['attempt'],'replay.detected',signal)
            if bracket is None:raise ValueError('missing parent detection bracket')
            result['detection_seconds_interval']=bracket
            if replacements:
                target=replacements[0]
                own=[e for e in events if e['attempt']==target['attempt']]
                ready=next((e for e in own if e['kind']=='replay.ready'),None)
                caught=next((e for e in own if e['kind']=='replay.caught_up'),None)
                result['target_worker']=int(target['worker_id'])
                result['detection_to_selection_seconds']=(target['at_ns']-first['at_ns'])/1e9
                if ready:result['selection_to_ready_seconds']=(ready['at_ns']-target['at_ns'])/1e9
                if caught and ready:result['ready_to_caught_seconds']=(caught['at_ns']-ready['at_ns'])/1e9
                for key,event in (('ready_seconds_interval',ready),('caught_seconds_interval',caught)):
                    if event:result[key]=[v+(event['at_ns']-first['at_ns'])/1e9 for v in bracket]
        elif not baseline:result['detection_missing']=True
        victims.append(result)
    if sorted(v['variant'] for v in victims)!=[0,6]:raise ValueError('victim stage denominator')
    gate=load(path/'gateway/gate.json');window=plan['window'];matched=True
    if window in ('boundary','end'):
        initial=run['injection_status'].get('gate')
        matched=bool(gate and initial and gate.get('kind')==window and initial.get('kind')==window and not gate.get('error') and initial['EndNS']==0 and initial['BeginNS']==gate['BeginNS'] and 0<gate['EndNS']-gate['BeginNS']<=50_000_000)
        if gate and 'offset' in gate:
            expected_offset=(197+int(evaluation['position_fraction']*3))*3200 if window=='boundary' else next(r['seconds'] for r in rows if r['variant']==0)*32000
            matched=matched and gate['offset']==expected_offset and gate['worker']==0 and any(b['rpc']==gate['rpc'] and b['worker']==0 and b['phase']=='formal' and b['variant']==0 for b in bindings)
    if window=='resume':
        proxy=load(path/'proxy.json')
        matched=bool(proxy['same_identity'] and proxy['resume_generation']>proxy['initial_generation'] and
                     not proxy.get('resume_gate_error') and proxy['resume_gate_begin_ns']<=signal['begin_ns']<=signal['end_ns']<=proxy['resume_gate_end_ns'])
    if window=='mid':
        zero=next(r for r in rows if r['variant']==0)
        offset=(32+int(evaluation['position_fraction']*118))*3200
        matched=any(m['text'] and not m['isFinal'] and offset<=int(m['inputAnchor']['endOffset'])<640000 and at<=signal['begin_ns']
                    for m,at in zip(zero['messages'],zero['arrival_ns']))
    return dict(victims=victims,window_matched=matched,baseline=baseline,events=len(capture['events']),
                timing_scope='Gateway durations within one epoch; parent observation brackets plus causal Gateway deltas; application callback gaps')


def healthy_command_samples(path):
    """Link resident healthy results to command prefixes using each clock locally."""
    from loaded_failover import pcm_for, canonical_rpc, canonical_ws
    from loaded_command_diagnostic import validate_history, send_key, response_key, command_prefix
    from loaded_tail_review import linked_result
    path=Path(path);run=load(path/'run.json');events=load(path/'gateway/rpc.json')['events']
    rows={r['variant']:r for p in load(path/'phases.json') if p['name']=='formal' for r in p['rows']}
    pcm=(path.parent/'input.pcm').read_bytes();samples=[];seen=set();owners={}
    for b in load(path/'gateway/bindings.json'):
        if b['phase']!='formal' or b['variant'] in (0,6):continue
        worker=b['worker'];row=rows[b['variant']];identifier=b['diagnostic_id']
        if identifier!=f'rpc-{b["rpc"]:03d}':raise ValueError('healthy diagnostic identity')
        trace=load(path/f'worker-{worker:02d}'/(identifier+'.json'))
        if trace['id']!=identifier:raise ValueError('healthy history identity')
        text,commands=validate_history(trace,run['worker_pids'][worker],pcm_for(pcm,b['variant'],row['seconds']),b['base'],False)
        for c in commands:
            key=(worker,c['Command']);session=(worker,c['Session'])
            if key in seen or session in owners and owners[session]!=identifier:raise ValueError('healthy command ownership')
            seen.add(key);owners[session]=identifier
        responses=[e['response'] for e in events if (e['worker'],e['rpc'])==(worker,b['rpc']) and e.get('response',{}).get('segment_id')]
        measured=row['client']['ResultLatencies']['samples'];messages=row['messages']
        if not len(responses)==len(text)==len(measured)==len(messages):raise ValueError('healthy result denominator')
        timeline=load(path/'timeline'/(row['id']+'.json'))
        for sample,send,message,response in zip(measured,text,messages,responses):
            if response_key(response)!=send_key(send) or canonical_rpc(response)!=canonical_ws(message):raise ValueError('healthy result linkage')
            if sample['kind']!='audio_partial':continue
            link=linked_result(row,timeline,sample,b,events);prefix=command_prefix(trace['events'],send)
            if prefix['worker_pre_send_ns']>link['latency_ns']:raise ValueError('Worker duration exceeds client latency')
            samples.append(dict(variant=b['variant'],worker=worker,seq=sample['seq'],arrival_ns=link['arrival_ns'],
                                latency_ns=link['latency_ns'],**{k:prefix[k] for k in ('queue_ns','execution_ns','worker_pre_send_ns','worker_other_ns','worker_send_ns')}))
    if {s['variant'] for s in samples}!=set(range(10))-{0,6}:raise ValueError('healthy variant denominator')
    return samples


def matched_healthy(root, fault_name, control_name):
    from analyze import quantiles
    root=Path(root);fault=root/fault_name;control=root/control_name
    a,b=load(fault/'run.json'),load(control/'run.json')
    def contract(run):
        p=run['plan'];e=p['evaluation']
        return (p['workers'],p['enabled'],p['window'],p['fault'],p['observe_commands'],p['observe_pacing'],
                e['sessions'],e['position_fraction'],run['profile'])
    if a['plan']['evaluation']['baseline'] or not b['plan']['evaluation']['baseline'] or contract(a)!=contract(b):raise ValueError('unmatched comparison contract')
    stages=stage_analysis(fault);caught=[v.get('caught_seconds_interval') for v in stages['victims']]
    duration=max(v[1] for v in caught) if all(v is not None for v in caught) else None
    targets={v['target_worker'] for v in stages['victims'] if 'target_worker' in v}
    signals=[s for s in load(fault/'signals.json') if s['name'] in ('KILL','STOP')]
    if len(signals)!=1:raise ValueError('comparison fault identity')
    marker=signals[0]['end_ns'];control_marker=b['evaluation_marker_ns']
    result={}
    fields=('latency_ns','queue_ns','execution_ns','worker_pre_send_ns')
    for label,path,at in (('fault',fault,marker),('control',control,control_marker)):
        samples=healthy_command_samples(path);groups={}
        for name,workers in (('target_existing',targets),('other_workers',set(range(6))-targets-{0})):
            group=[s for s in samples if s['worker'] in workers]
            windows={}
            for window,seconds in (('first_5_seconds',5.),('recovery_upper_bound',duration)):
                selected=[s for s in group if at<=s['arrival_ns']<=at+seconds*1e9] if seconds is not None else []
                windows[window]=dict(status='measured' if seconds is not None else 'recovery_not_completed',samples=len(selected),variants=sorted({s['variant'] for s in selected}),
                                     distributions_ns={k:quantiles([s[k] for s in selected]) for k in fields})
            groups[name]=windows
        result[label]=dict(healthy_partials=len(samples),groups=groups)
    return dict(fault=fault_name,control=control_name,target_workers=sorted(targets),recovery_window_seconds=duration,
                comparison=result,scope='one matched diagnostic pair; wall queue/execution prefixes may overlap across results, not CPU totals or optimization effect')
