"""One complete Gateway isolation run with bounded per-RPC Worker commands."""
import argparse
from collections import Counter
import hashlib
import json
from pathlib import Path
import os
import re
import shutil
import subprocess

from analyze import quantiles
from command_chain import link_case
from isolation import analyze as isolation_summary,pcm_variant,match_rpc
from isolation_tail import first_events
from run import freeze,save,sha


def bridge_client(row,timeline,worker,rpc_id):
    """Adapt actual v2 observations to the existing per-result linker."""
    first=first_events(timeline)
    writes=[]
    for (kind,offset),event in sorted(first.items()):
        if kind!='client.audio_write':continue
        source=first[('client.source_chunk',offset)]
        writes.append({'Offset':offset,'Start':event['start_ns'],'End':event['at_ns'],'Plan':source['plan_ns']})
    at={a['seq']:a['at_ns'] for a in row['arrivals']}
    results=[{'Seq':int(m['seq']),'Offset':int(m['inputAnchor']['endOffset']),'Origin':m['inputAnchor']['origin'],
              'Final':m['isFinal'],'Segment':m['segmentId'],'Text':m['text'],'At':at[int(m['seq'])]} for m in row['messages']]
    ends=[e for e in timeline['records'] if e['kind']=='client.end_write' and not e['failed']]
    return {'ID':rpc_id,'Worker':worker,'Writes':writes,'Results':results,'EOF':row['client']['Completed'],
            'Error':row.get('error',''),'SendError':'','EndStart':ends[0]['start_ns'] if ends else 0}


def origin_kind(origin,final):
    return {'AUDIO_CHUNK':'audio','SEGMENT_END':'segment','INPUT_END':'input_end'}[origin]+('_final' if final else '_partial')


def analyze(root):
    root=Path(root);out=root/'candidate';core=isolation_summary(root);base=(root/'input.pcm').read_bytes()
    records=[json.loads(line) for line in (out/'rpc.jsonl').read_text().splitlines()]
    cases=[];errors=[];seen={};sessions={};seen_rpc=set();all_commands=Counter()
    for phase in core['phases']:
        name=phase['name'];control=phase['control'];n=9 if name=='stop' else 8
        rows={f'{name}-{i:03d}':json.loads((out/'cases'/f'{name}-{i:03d}.json').read_text()) for i in range(n)}
        inputs={key:pcm_variant(base,row['variant'],row['seconds']) for key,row in rows.items()}
        for record in records[control['rpc_before']:control['rpc_after']]:
            worker=record['worker'];rpc=record['rpc'];rpc_id=rpc.get('diagnostic_id','')
            if not re.fullmatch(r'rpc-\d{3}',rpc_id) or (worker,rpc_id) in seen_rpc:raise ValueError('invalid or duplicate diagnostic RPC identity')
            seen_rpc.add((worker,rpc_id))
            key=match_rpc(rpc,inputs);row=rows[key];directory=out/f'worker-{worker:02d}'
            trace=json.loads((directory/(rpc_id+'.json')).read_text());ready=json.loads((directory/'ready.json').read_text())
            if trace['id']!=rpc_id or trace['pid']!=ready['pid'] or trace['dropped']:errors.append('trace_identity_or_budget:'+key)
            if trace['received_bytes']>len(inputs[key]) or trace['received_bytes']>rpc['audio_bytes'] or trace['sha256']!=hashlib.sha256(inputs[key][:trace['received_bytes']]).hexdigest():errors.append('worker_audio_prefix:'+key)
            commands=[e for e in trace['events'] if e['kind']=='command']
            if not commands or len({e['Session'] for e in commands})!=1:errors.append('session_identity:'+key)
            for c in commands:
                command=(worker,c['Command']);session=(worker,c['Session'])
                if c['Command']<=0 or c['Session']<=0 or command in seen:errors.append('global_command_identity:'+key)
                seen[command]=rpc_id
                if session in sessions and sessions[session]!=rpc_id:errors.append('shared_session_identity:'+key)
                sessions[session]=rpc_id;all_commands[c['name']]+=1
            if row['role']=='stop_target':
                audio=[e for e in trace['events'] if e['kind']=='audio']
                if trace['terminal']!='Canceled' or trace['eof'] or [e['Offset'] for e in audio]!=list(range(3200,trace['received_bytes']+1,3200)) or any(e['Final'] for e in trace['events'] if e['kind']=='send'):errors.append('canceled_worker_contract:'+key)
                cases.append({'id':key,'phase':name,'role':row['role'],'worker':worker,'rpc_id':rpc_id,'terminal':trace['terminal'],
                              'worker_audio_bytes':trace['received_bytes'],'gateway_audio_bytes':rpc['audio_bytes'],'commands':len(commands),'results':[]})
                continue
            client_trace=json.loads((out/'timeline'/(key+'.json')).read_text())
            bridged=bridge_client(row,client_trace,worker,rpc_id)
            reference=json.loads((root/f"references/{row['variant']}-{row['seconds']}.json").read_text())
            linked=link_case(bridged,trace,reference,inputs[key],name!='warmup')
            if not linked['valid']:errors += [key+':'+e for e in linked['errors']]
            measured={s['seq']:s for s in row['client']['ResultLatencies']['samples']}
            for event in linked['results']:
                m=bridged['Results'][event['seq']-1];event['kind']=origin_kind(m['Origin'],m['Final'])
                own=measured[str(event['seq'])]
                if own['kind']!=event['kind'] or own['seconds'] is None or abs(own['seconds']-event['end_to_end_seconds'])>2e-9:errors.append('original_measurement_mismatch:'+key)
            cases.append({'id':key,'phase':name,'role':row['role'],'worker':worker,'rpc_id':rpc_id,'valid':linked['valid'],'errors':linked['errors'],
                          'command_counts':linked['command_counts'],'results':linked['results']})
    worker_counts=Counter(worker for worker,_ in seen_rpc)
    for i in range(2):
        directory=out/f'worker-{i:02d}';ready=json.loads((directory/'ready.json').read_text());closed=json.loads((directory/'closed.json').read_text())
        if ready['max_diagnostic_rpcs']!=24 or worker_counts[i]>24 or len(list(directory.glob('rpc-*.json')))!=worker_counts[i]:errors.append('worker_rpc_budget')
        if not closed['actual_model_close_completed'] or any(closed['snapshot'].values()):errors.append('worker_actual_cleanup')
    if len(cases)!=41 or len(seen_rpc)!=41:errors.append('linked_case_coverage')
    distributions={};slow=[]
    for c in cases:
        if c['phase']=='warmup' or c['role'] in ('stop_target','recovery_target'):continue
        for r in c['results']:
            distributions.setdefault(r['kind'],[]).append(r)
            if r['kind']=='audio_partial' and r['end_to_end_seconds']>.1:slow.append({'id':c['id'],'phase':c['phase'],'worker':c['worker'],'rpc_id':c['rpc_id'],**r})
    describe={kind:{metric:quantiles([r[metric] for r in rows]) for metric in rows[0] if metric.endswith('_seconds')} for kind,rows in distributions.items()}
    # This verification diagnoses observation, not a change to strict SLO gates.
    return {'linkage_valid':core['integrity_valid'] and not errors,'errors':sorted(set(errors)),
            'isolation':core,'cases':cases,'worker_rpc_counts':{str(k):v for k,v in sorted(worker_counts.items())},'unique_command_count':len(seen),'command_counts':dict(all_commands),
            'healthy_distributions':describe,'over_100ms_normal_partials':slow,
            'scope':'one instrumented complete-Gateway observation; queue/execution are linked Worker wall durations, not CPU. Outside-Worker remainder is aggregated transport/Gateway/receive scheduling; old failures remain.'}


def main():
    parser=argparse.ArgumentParser(description=__doc__);parser.add_argument('--model-dir',type=Path,required=True);parser.add_argument('--output',type=Path,required=True);args=parser.parse_args()
    root=args.output.resolve();root.mkdir();freeze(root,args.model_dir.resolve());tools=root/'tools';tools.mkdir()
    for p in Path(__file__).parent.glob('*.py'):shutil.copy2(p,tools/p.name)
    save(root/'plan.json',{'streams_per_worker':4,'order':['warmup','baseline','stop','resume','probe'],'command_link':True,'max_events_per_rpc':8192,'max_rpcs_per_worker':24,'no_replacement':True})
    env=os.environ|{'TIDE_SOAK_PCM':str(root/'input.pcm'),'TIDE_SHERPA_MODEL_DIR':str(args.model_dir.resolve()),'TIDE_SOAK_PLAN':str(root/'plan.json'),'TIDE_ISOLATION_LINK_COMMANDS':'1'}
    for name,test,extra in (('references','TestRealIsolationReferences',{'TIDE_ISOLATION_REFERENCES':str(root/'references')}),('candidate','TestRealMultistreamIsolation',{'TIDE_ISOLATION_OUT':str(root/'candidate')})):
        print('running '+name,flush=True)
        with (root/(name+'.log')).open('w') as log:
            result=subprocess.run([str(root/'bin/driver'),'-test.run=^'+test+'$','-test.v','-test.timeout=6m'],env=env|extra,stdout=log,stderr=subprocess.STDOUT,timeout=380)
        if result.returncode:save(root/'failure.json',{'process':name,'exit_code':result.returncode});raise RuntimeError('preserve failed run: '+name)
    result=analyze(root);save(root/'summary.json',result)
    save(root/'manifest.json',{str(p.relative_to(root)):sha(p) for p in root.rglob('*') if p.is_file() and p.name!='manifest.json'})
    print('linkage',result['linkage_valid'],'errors',result['errors'],'normal slow partials',len(result['over_100ms_normal_partials']),flush=True)


if __name__=='__main__':main()
