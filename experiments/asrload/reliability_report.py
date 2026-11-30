"""Assessment statistics: independent node faults and bounded observation intervals."""
from collections import Counter
import math
import random
from failover_reliability import distribution,wilson
from analyze import quantiles


def interval_distribution(values):
    pairs=list(values)
    for pair in pairs:
        if len(pair)!=2 or any(not math.isfinite(v) or v<0 for v in pair) or pair[1]<pair[0]:raise ValueError('invalid observation interval')
    lo,hi=(distribution([v[i] for v in pairs]) for i in (0,1))
    return dict(count=len(pairs),**{k:[lo[k],hi[k]] if pairs else None for k in ('p50','p95','p99')})


def effective_gap(row,signal):
    """Client application-clock text updates; finalizing unchanged text is not new text."""
    messages=row['messages'] or [];arrivals=row['arrival_ns'] or []
    if len(messages)!=len(arrivals) or any(b<a for a,b in zip(arrivals,arrivals[1:])):raise ValueError('application observation order')
    rendered={};updates=[];uncertain=0
    for i,(m,at) in enumerate(zip(messages,arrivals)):
        if int(m['seq'])!=i+1:raise ValueError('application sequence')
        key=str(m['segmentId']);text=m['text'];old=rendered.get(key,'');rendered[key]=text
        if not text or text==old:continue
        updates.append((at,int(m['seq'])))
        uncertain+=signal['begin_ns']<=at<signal['end_ns']
    before=[r for r in updates if r[0]<signal['begin_ns']];after=[r for r in updates if r[0]>=signal['end_ns']]
    result=dict(status='measured',completed=row['client']['Completed'],failure_code=row.get('failure_code'),uncertain_updates=uncertain,
                completion_tail_seconds=row.get('end_to_completed_seconds'),clock='driver application callback, same monotonic epoch as fault injector')
    if not before:result.update(status='missing',reason='no_prefault_effective_text')
    elif not after:result.update(status='no_new_text' if row['client']['Completed'] else 'failed_without_new_text',previous_seq=before[-1][1])
    else:
        prev,first=before[-1],after[0]
        result.update(previous_seq=prev[1],first_new_seq=first[1],gap_seconds=(first[0]-prev[0])/1e9,
                      fault_to_new_seconds_interval=[(first[0]-signal['end_ns'])/1e9,(first[0]-signal['begin_ns'])/1e9])
    return result


def clustered_session_interval(rows,seed=20261130,replicates=4000):
    """Bootstrap whole independent nodes, keeping their two correlated victims together."""
    if not rows:return None
    rng=random.Random(seed);counts=[sum(s['success'] for s in r['sessions']) for r in rows];n=len(counts)
    values=sorted(sum(counts[rng.randrange(n)] for _ in range(n))/(2*n) for _ in range(replicates))
    return [values[math.floor(.025*replicates)],values[min(replicates-1,math.ceil(.975*replicates)-1)]]


def summarize(plan,rows,confidence=True):
    expected={t['id']:t for t in plan['trials']}
    ids=[r['id'] for r in rows]
    if len(set(ids))!=len(ids) or any(i not in expected for i in ids):raise ValueError('unknown/repeated node fault')
    for r in rows:
        if len(r['sessions'])!=2 or sorted(s['variant'] for s in r['sessions'])!=[0,6]:raise ValueError('victim denominator')
        if type(r['node_success']) is not bool or any(type(s['success']) is not bool for s in r['sessions']):raise ValueError('explicit outcome needed')
        if r['node_success']!=all(s['success'] for s in r['sessions']):raise ValueError('node/session outcome mismatch')
    def group(keys):
        own=[r for r in rows if r['id'] in keys];valid=[r for r in own if r['evidence_valid']];n=len(valid);success=sum(r['node_success'] for r in valid)
        ss=[s for r in valid for s in r['sessions']];sc=sum(s['success'] for s in ss)
        result=dict(planned=len(keys),executed=len(own),missing=len(keys)-len(own),invalid=len(own)-n,node_successes=success,node_success_rate=success/n if n else None,node_wilson95=wilson(success,n),
                    session_successes=sc,sessions=len(ss),session_success_rate=sc/len(ss) if ss else None,
                    session_cluster_bootstrap95=clustered_session_interval(valid) if confidence else None,window_mismatches=sum(not r['window_matched'] for r in own),
                    quality_passes=sum(r['service_quality_pass'] for r in valid),failure_codes=dict(Counter(s.get('failure_code') or 'other' for s in ss if not s['success'])))
        timing={}
        for k in ('detection_seconds_interval','ready_seconds_interval','caught_seconds_interval'):
            pairs=[r[k] for r in valid if r['node_success'] and r['window_matched'] and r.get(k) is not None]
            timing[k]=interval_distribution(pairs)
        result['conditional_node_timings']=timing
        mean=sc/len(ss) if ss else None
        radius=math.sqrt(math.log(40)/(2*n)) if n else None
        result['session_confidence95']=[max(0,mean-radius),min(1,mean+radius)] if n else None
        result['session_ci_method']='Hoeffding bound on independent bounded node success fractions; bootstrap is descriptive and may degenerate at all-success/all-failure'
        health={}
        for group_name in ('target_existing','other_workers'):
            health[group_name]={}
            for window in ('first_5_seconds','recovery_upper_bound'):
                values={}
                for field in ('latency_ns','queue_ns','execution_ns'):
                    for percentile in ('p95','p99'):
                        own_values=[]
                        for r in valid:
                            comparison=r.get('healthy_comparison',{}).get('comparison',{})
                            if not comparison:continue
                            fault=comparison['fault']['groups'][group_name][window]['distributions_ns'][field][percentile]
                            control=comparison['control']['groups'][group_name][window]['distributions_ns'][field][percentile]
                            if fault is not None and control is not None:own_values.append(fault-control)
                        values[field+'_'+percentile+'_paired_delta_ns']=quantiles(own_values)
                health[group_name][window]=values
        result['paired_local_healthy']=health
        result['healthy_comparison_unavailable']=dict(Counter(r.get('healthy_comparison_unavailable','') for r in valid if 'healthy_comparison_unavailable' in r))
        result['control_update_statuses']=dict(Counter(s.get('control_updates',{}).get('status','not_collected') for s in ss))
        result['natural_control_gap_seconds']=distribution([s['control_updates']['gap_seconds'] for s in ss if 'gap_seconds' in s.get('control_updates',{})])
        result['paired_update_gap_delta_seconds']=quantiles([s['updates']['gap_seconds']-s['control_updates']['gap_seconds'] for s in ss if 'gap_seconds' in s['updates'] and 'gap_seconds' in s.get('control_updates',{})])
        result['user_updates']=dict(statuses=dict(Counter(s['updates']['status'] for s in ss)),
            gap_seconds=distribution([s['updates']['gap_seconds'] for s in ss if 'gap_seconds' in s['updates']]),
            fault_to_new_seconds=interval_distribution([s['updates']['fault_to_new_seconds_interval'] for s in ss if 'fault_to_new_seconds_interval' in s['updates']]))
        return result
    groups={'all':group(set(expected))}
    for fault in ('kill','stop'):
        groups[fault]=group({k for k,v in expected.items() if v['fault']==fault})
        for window in ('mid','boundary','end','resume'):groups[f'{fault}/{window}']=group({k for k,v in expected.items() if (v['fault'],v['window'])==(fault,window)})
    return dict(complete=len(rows)==len(expected),groups=groups,missing_ids=sorted(set(expected)-set(ids)),
                method='node Wilson95; primary session CI is a bounded independent-node Hoeffding interval, bootstrap resamples whole nodes descriptively; nearest-rank observation endpoint bounds are not sampling CIs; healthy deltas are within matched pairs, not pooled percentiles')
