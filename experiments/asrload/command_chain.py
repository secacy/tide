"""One finite direct-gRPC Worker probe, with per-RPC command/result linkage."""
import argparse
from collections import Counter
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess

from analyze import quantiles
from run import freeze, save, sha


def link_case(client, trace, expected, pcm, realtime):
    errors=[];events=trace['events'];commands=[e for e in events if e['kind']=='command']
    if trace['id']!=client['ID'] or trace['dropped'] or trace['terminal']!='OK' or not trace['eof']:errors.append('rpc_identity_or_terminal')
    if client['Error'] or client['SendError'] or not client['EOF']:errors.append('client_incomplete')
    if trace['received_bytes']!=len(pcm) or trace['sha256']!=hashlib.sha256(pcm).hexdigest():errors.append('input_mismatch')
    if len({e['Session'] for e in commands})!=1 or len({e['Command'] for e in commands})!=len(commands):errors.append('command_identity')
    if any(e['Skipped'] or e['Failed'] or not 0<e['Begin']<=e['Run']<=e['At'] for e in commands):errors.append('invalid_command')
    actual=[{'segmentId':r['Segment'],'text':r['Text'],'isFinal':r['Final']} for r in client['Results']]
    reference=[{'segmentId':r['segmentId'],'text':r.get('text',''),'isFinal':r.get('isFinal',False)} for r in expected]
    if actual!=reference:errors.append('snapshot_mismatch')
    audio=[e for e in events if e['kind']=='audio'];eofs=[e for e in events if e['kind']=='eof']
    sends=[e for e in events if e['kind']=='send'];writes=client['Writes']
    if [e['Offset'] for e in audio]!=list(range(3200,len(pcm)+1,3200)) or any(e['Bytes']!=3200 for e in audio):errors.append('audio_coverage')
    if [w['Offset'] for w in writes]!=list(range(0,len(pcm),3200)):errors.append('write_coverage')
    if len(eofs)!=1 or eofs[0]['Offset']!=len(pcm):errors.append('eof_coverage')
    if len(sends)!=len(client['Results']) or [e['Seq'] for e in sends]!=list(range(1,len(sends)+1)):errors.append('result_coverage')
    rows=[]
    for result,send in zip(client['Results'],sends):
        if any(send[k]!=result[k] for k in ('Seq','Offset','Origin','Final')) or send['Failed']:errors.append('result_anchor_mismatch')
        if send['Origin']=='INPUT_END':
            trigger=eofs[0] if len(eofs)==1 else None
        elif send['Origin'] in ('AUDIO_CHUNK','SEGMENT_END'):
            trigger=next((e for e in audio if e['Offset']-e['Bytes']<send['Offset']<=e['Offset']),None)
        else:trigger=None
        write=next((w for w in writes if w['Offset']<send['Offset']<=w['Offset']+3200),None)
        # The probe ends exactly at a segment boundary. INPUT_END is covered
        # by unit tests, but needs a client CloseSend timestamp to report E2E.
        if trigger is None or write is None:errors.append('missing_trigger');continue
        if send['Origin']=='INPUT_END':write={'Start':client['EndStart']}
        prefix=[c for c in commands if trigger['At']<=c['Begin'] and c['At']<=send['Begin']]
        if any(c['Begin']<trigger['At']<c['At'] for c in commands):errors.append('partial_command_overlap')
        queue=sum(c['Run']-c['Begin'] for c in prefix);execution=sum(c['At']-c['Run'] for c in prefix)
        worker=send['Begin']-trigger['At'];other=worker-queue-execution
        end_to_end=result['At']-write['Start'];residual=end_to_end-worker
        if not prefix or other<0 or worker<0 or send['At']<send['Begin']:errors.append('invalid_prefix_intervals')
        if residual < -50_000:errors.append('duration_containment')
        kind='partial' if not result['Final'] else send['Origin'].lower()+'_final'
        rows.append({'seq':result['Seq'],'end_offset':result['Offset'],'kind':kind,
            'end_to_end_seconds':end_to_end/1e9,'worker_pre_send_seconds':worker/1e9,
            'queue_seconds':queue/1e9,'execution_seconds':execution/1e9,'worker_other_seconds':other/1e9,
            'ready_queue_seconds':sum(c['Run']-c['Begin'] for c in prefix if c['name']=='ready')/1e9,
            'accept_queue_seconds':sum(c['Run']-c['Begin'] for c in prefix if c['name'] in ('accept','accept_ready'))/1e9,
            'decode_queue_seconds':sum(c['Run']-c['Begin'] for c in prefix if c['name']=='decode_snapshot')/1e9,
            'outside_worker_pre_send_seconds':residual/1e9,'worker_send_call_seconds':(send['At']-send['Begin'])/1e9,
            'command_ids':[c['Command'] for c in prefix],'commands':[c['name'] for c in prefix]})
    lag=max((w['Start']-w['Plan'] for w in writes),default=0) if realtime else None
    return {'id':client['ID'],'worker':client['Worker'],'valid':not errors,'errors':sorted(set(errors)),
            'max_write_lag_seconds':lag/1e9 if lag is not None else None,'results':rows,
            'command_counts':dict(Counter(c['name'] for c in commands)),
            'partial_distribution':quantiles([r['end_to_end_seconds'] for r in rows if r['kind']=='partial'])}


def analyze(root):
    root=Path(root);candidate=root/'candidate';pcm=(root/'input.pcm').read_bytes();reference=json.loads((root/'references/20.json').read_text());cases=[];warm=[];identities={};sessions={}
    conditions=json.loads((root/'conditions.json').read_text()) if (root/'conditions.json').exists() else {}
    expected_threads=conditions.get('threads',2)
    streams=conditions.get('streams_per_worker',4)
    if type(streams) is not int or not 1<=streams<=4:raise ValueError('invalid diagnostic streams per worker')
    errors=[]
    for name,dest,realtime in (('warmup',warm,False),('cases',cases,True)):
        clients=json.loads((candidate/(name+'.json')).read_text())
        phase='formal' if realtime else 'warmup'
        if [(c['ID'],c['Worker']) for c in clients]!=[(f'{phase}-{i:03d}',i//streams) for i in range(2*streams)]:errors.append('client_case_coverage')
        for client in clients:
            if client['Worker'] not in (0,1):errors.append('client_worker_identity');continue
            directory=candidate/f"worker-{client['Worker']:02d}";trace=json.loads((directory/(client['ID']+'.json')).read_text())
            if trace['pid']!=json.loads((directory/'ready.json').read_text())['pid']:raise ValueError('RPC process identity mismatch')
            dest.append(link_case(client,trace,reference,pcm,realtime))
            for command in (e for e in trace['events'] if e['kind']=='command'):
                key=(client['Worker'],command['Command'])
                if key in identities:raise ValueError('duplicate global command identity')
                identities[key]=client['ID']
                session=(client['Worker'],command['Session'])
                if session in sessions and sessions[session]!=client['ID']:raise ValueError('session identity shared by different RPCs')
                sessions[session]=client['ID']
    if len(cases)!=2*streams or len(warm)!=2*streams or any(sum(c['worker']==i for c in group)!=streams for group in (cases,warm) for i in range(2)):errors.append('case_coverage')
    pids=[];modes=[]
    for i in range(2):
        directory=candidate/f'worker-{i:02d}';closed=json.loads((directory/'closed.json').read_text());ready=json.loads((directory/'ready.json').read_text());pids.append(ready['pid'])
        modes.append(ready.get('fuse_accept_ready',False))
        if ready.get('max_sessions',4)!=streams or ready.get('threads',2)!=expected_threads:errors.append('worker_configuration')
        if not closed['actual_model_close_completed'] or any(closed['snapshot'].values()):errors.append('cleanup')
        if len(list(directory.glob('formal-*.json')))!=streams or len(list(directory.glob('warmup-*.json')))!=streams:errors.append('server_case_coverage')
    if len(set(pids))!=2:errors.append('worker_process_identity')
    expected_mode=conditions.get('fuse_accept_ready',False)
    if modes!=[expected_mode]*2:errors.append('fusion_mode_mismatch')
    if any(not c['valid'] for c in cases+warm):errors.append('case_linkage_invalid')
    distributions={}
    for kind in sorted({r['kind'] for c in cases for r in c['results']}):
        rows=[r for c in cases for r in c['results'] if r['kind']==kind]
        distributions[kind]={key:quantiles([r[key] for r in rows]) for key in rows[0] if key.endswith('_seconds')}
    counts=Counter()
    for c in cases:counts.update(c['command_counts'])
    response_slo=all(c['partial_distribution']['count'] and c['partial_distribution']['p95']<=.1 and c['partial_distribution']['p99']<=.2 for c in cases)
    response_slo=response_slo and all(r['end_to_end_seconds']<=.5 for c in cases for r in c['results'] if r['kind']!='partial')
    return {'valid':not errors,'errors':errors,'worker_pids':pids,'cases':cases,'warmup':warm,'distributions':distributions,
        'threads':expected_threads,'streams_per_worker':streams,'fuse_accept_ready':expected_mode,'formal_command_counts':dict(counts),'response_slo_passed':response_slo,
        'pacing_valid':all(c['max_write_lag_seconds'] is not None and c['max_write_lag_seconds']<=.05 for c in cases),
        'scope':'one instrumented direct gRPC wave; no Gateway/WebSocket, no causal claim about prior violations. Per-result command prefixes overlap; do not sum them as CPU cost.'}


def main():
    parser=argparse.ArgumentParser(description=__doc__);parser.add_argument('--model-dir',type=Path,required=True);parser.add_argument('--output',type=Path,required=True);args=parser.parse_args()
    root=args.output.resolve();root.mkdir();freeze(root,args.model_dir.resolve());tools=root/'tools';tools.mkdir()
    for p in Path(__file__).parent.glob('*.py'):shutil.copy2(p,tools/p.name)
    save(root/'conditions.json',{'topology':'direct gRPC, two independent shared Workers each four streams','threads':2,'chunk_bytes':3200,'input_seconds':20,'warmup':'8 fast cases','formal':'one synchronous 8-case realtime wave','max_events_per_rpc':8192,'no_replacement':True,'no_capacity_claim':True})
    env=os.environ|{'TIDE_SOAK_PCM':str(root/'input.pcm'),'TIDE_SHERPA_MODEL_DIR':str(args.model_dir.resolve()),'TIDE_CHAIN_OUT':str(root/'candidate')}
    for name,test,extra in [('references','TestRealSustainedReferences',{'TIDE_SOAK_REFERENCE_OUTPUT':str(root/'references')}),('candidate','TestRealCommandChain',{})]:
        with (root/(name+'.log')).open('w') as log:
            result=subprocess.run([str(root/'bin/driver'),'-test.run=^'+test+'$','-test.v','-test.timeout=150s'],env=env|extra,stdout=log,stderr=subprocess.STDOUT,timeout=165)
        if result.returncode:save(root/'failure.json',{'process':name,'exit_code':result.returncode});raise RuntimeError('preserve failed run: '+name)
    summary=analyze(root);save(root/'summary.json',summary);save(root/'manifest.json',{str(p.relative_to(root)):sha(p) for p in root.rglob('*') if p.is_file() and p.name!='manifest.json'})
    print('linkage valid',summary['valid'],summary['errors']);print(json.dumps(summary['distributions'],indent=2))
    if not summary['valid']:raise RuntimeError('invalid diagnostic evidence; do not discard failed cases')


if __name__=='__main__':main()
