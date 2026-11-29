"""One preregistered end/STOP diagnostic, with bounded physical-RPC linkage."""
import argparse
from collections import Counter
import json
import os
from pathlib import Path
import re
import shutil
import statistics
import subprocess

from analyze import quantiles
from loaded_failover import load,manifest,pcm_for
from loaded_validation import analyze as core_analyze
from loaded_pacing import copy_references
from loaded_tail_review import linked_result
from pacing_runtime import parse_trace,TIME,ANCHOR,NAME
from run import freeze,save,sha

NAME_POINT='command-end-stop'
PLAN={'name':NAME_POINT,'workers':6,'enabled':True,'window':'end','fault':'stop','observe_commands':True,'observe_pacing':True,'resource_mode':'inline'}


def send_key(e):return (e.get('segment',''),e.get('revision',0),e['Offset'],e['Origin'],e['Final'])
def response_key(r):
    a=r.get('input_anchor') or {}
    return (r.get('segment_id',''),r.get('revision',0),a.get('end_offset',0),{1:'AUDIO_CHUNK',2:'SEGMENT_END',3:'INPUT_END'}.get(a.get('origin'),''),r.get('is_final',False))


def command_prefix(events,send):
    """Duration partition in the Worker's own clock, retaining overlaps as errors."""
    triggers=[e for e in events if e['kind']=='audio' and e['Offset']-e['Bytes']<send['Offset']<=e['Offset']]
    if len(triggers)!=1:raise ValueError('ambiguous triggering audio')
    begin=triggers[0]['At'];end=send['Begin']
    commands=[c for c in events if c['kind']=='command' and begin<=c['Begin'] and c['At']<=end]
    if any(c['kind']=='command' and c['Begin']<begin<c['At'] for c in events):raise ValueError('command crosses input boundary')
    if not commands or end<begin or any(c['Failed'] or c['Skipped'] or not 0<c['Begin']<=c['Run']<=c['At'] for c in commands):raise ValueError('invalid command prefix')
    queue=sum(c['Run']-c['Begin'] for c in commands);execution=sum(c['At']-c['Run'] for c in commands)
    if queue+execution>end-begin:raise ValueError('overlapping commands exceed prefix')
    return {'worker_pre_send_ns':end-begin,'queue_ns':queue,'execution_ns':execution,'worker_other_ns':end-begin-queue-execution,
            'worker_send_ns':send['At']-send['Begin'],'commands':[{k:c[k] for k in ['name','Session','Command','Begin','Run','At']} for c in commands]}


def validate_history(trace,pid,pcm,base,damaged):
    if trace['pid']!=pid or trace['base']!=base or trace['limit']!=16384 or trace['dropped']:raise ValueError('history identity or budget')
    n=trace['received_bytes'];events=trace['events']
    if trace['sha256']!=__import__('hashlib').sha256(pcm[base:base+n]).hexdigest() or base+n>len(pcm):raise ValueError('history audio digest')
    cursor=base
    for e in events:
        if e['kind']=='audio':
            if e['Bytes']<=0 or e['Offset']!=cursor+e['Bytes']:raise ValueError('history audio coverage')
            cursor=e['Offset']
    if cursor!=base+n:raise ValueError('history received count')
    starts=[e for e in events if e['kind']=='start'];readies=[e for e in events if e['kind']=='send' and e['name']=='ready']
    if starts:
        if len(starts)!=1 or starts[0]['Offset']!=base or len(readies)!=1 or readies[0]['Offset']!=base:raise ValueError('start/ready coordinates')
    elif base or readies:raise ValueError('legacy stream has replay controls')
    fences=[(e['Seq'],e['Offset']) for e in events if e['kind']=='fence'];acks=[(e['Seq'],e['Offset']) for e in events if e['kind']=='send' and e['name']=='fence_ack' and not e['Failed']]
    if len(set(fences))!=len(fences) or any(a not in fences for a in acks) or (not damaged and acks!=fences):raise ValueError('fence acknowledgement coverage')
    eofs=[e for e in events if e['kind']=='eof']
    if trace['eof'] and (len(eofs)!=1 or eofs[0]['Offset']!=cursor):raise ValueError('EOF coverage')
    texts=[e for e in events if e['kind']=='send' and e['name']=='text']
    if [e['Seq'] for e in texts]!=list(range(1,len(texts)+1)):raise ValueError('text sequence includes control')
    if not damaged and (trace['terminal']!='OK' or not trace['eof'] or cursor!=len(pcm) or any(e['Failed'] for e in events if e['kind']=='send')):raise ValueError('incomplete healthy history')
    commands=[e for e in events if e['kind']=='command']
    if not commands or len({c['Command'] for c in commands})!=len(commands) or len({c['Session'] for c in commands})!=1 or any(c['Command']<=0 or c['Session']<=0 for c in commands):raise ValueError('history command identity')
    if not damaged and any(c['Failed'] or c['Skipped'] or not 0<c['Begin']<=c['Run']<=c['At'] for c in commands):raise ValueError('healthy failed command')
    return texts,commands


def result_runtime(parsed,info):
    offsets=[];first=None;last=None;active={};stw=[];match=False
    pattern=f'case={info["case"]} seq={info["seq"]} elapsed_ns={info["received_ns"]}'
    for line in Path(parsed).read_text().splitlines():
        at=TIME.search(line)
        if not at:continue
        at=int(at[1]);first=at if first is None else min(first,at);last=at if last is None else max(last,at)
        anchor=ANCHOR.search(line)
        if anchor:offsets.append(at-int(anchor[2]))
        if 'Category="pacing.result"' in line and pattern in line:match=True
        name=NAME.search(line)
        if name and name[1].startswith('stop-the-world'):
            if ' RangeBegin ' in line:active[name[1]]=at
            if ' RangeEnd ' in line and name[1] in active:stw.append((active.pop(name[1]),at))
    if not offsets:raise ValueError('missing result snapshot clock anchor')
    shift=round(statistics.median(offsets));start=shift+info['write_start_ns'];end=shift+info['received_ns']
    if not match or not first<=start<=end<=last:raise ValueError('result snapshot does not cover trigger')
    return {'valid':True,'anchors':len(offsets),'alignment_spread_ns':max(offsets)-min(offsets),'window_ns':end-start,
            'stw_overlap_ns':sum(max(0,min(end,b)-max(start,a)) for a,b in stw),'max_recorded_stw_ns':max((b-a for a,b in stw),default=0),
            'scope':'client runtime only; no Worker CPU attribution'}


def analyze(root,trace_tool=None):
    point=root/NAME_POINT;core=core_analyze(root,NAME_POINT,trace_tool);run=load(point/'run.json')
    if run['plan']!=PLAN:raise ValueError('wrong diagnostic plan')
    events=load(point/'gateway/rpc.json')['events'];bindings=load(point/'gateway/bindings.json');base_pcm=(root/'input.pcm').read_bytes()
    phases=load(point/'phases.json');rows={(p['name'],r['variant']):r for p in phases for r in p['rows']}
    used=set();commands_seen=set();session_owners={};history_summary=[];healthy=[]
    for b in bindings:
        if b['diagnostic_id']!=f'rpc-{b["rpc"]:03d}':raise ValueError('binding metadata identity')
        worker=b['worker'];id=b['diagnostic_id'];trace=load(point/f'worker-{worker:02d}'/(id+'.json'))
        if trace['id']!=id:raise ValueError('history ID')
        row=rows[b['phase'],b['variant']];damaged=b['phase']=='formal' and worker==0
        text,cmds=validate_history(trace,run['worker_pids'][worker],pcm_for(base_pcm,b['variant'],row['seconds']),b['base'],damaged)
        own=[e for e in events if (e['worker'],e['rpc'])==(worker,b['rpc'])];received=[e['response'] for e in own if e['kind']=='recv' and e.get('response',{}).get('segment_id')]
        successful=[s for s in text if not s['Failed']]
        if (not damaged and len(received)!=len(text)) or [response_key(r) for r in received]!=[send_key(e) for e in successful[:len(received)]]:raise ValueError('Worker/Gateway text mismatch')
        used.add((worker,id));history_summary.append({'worker':worker,'id':id,'phase':b['phase'],'variant':b['variant'],'base':b['base'],'commands':len(cmds),'text_sends':len(text),'damaged':damaged,'terminal':trace['terminal']})
        for c in cmds:
            key=(worker,c['Command']);session=(worker,c['Session'])
            if key in commands_seen or session in session_owners and session_owners[session]!=id:raise ValueError('global command/session reused')
            commands_seen.add(key);session_owners[session]=id
        if b['phase']!='formal' or b['variant'] in (0,6):continue
        client=load(point/'timeline'/(row['id']+'.json'))
        messages=row['messages'];samples=row['client']['ResultLatencies']['samples']
        if len(messages)!=len(text) or len(samples)!=len(text):raise ValueError('healthy client text denominator')
        for sample,send,message in zip(samples,text,messages):
            if response_key(received[int(sample['seq'])-1])!=send_key(send):raise ValueError('healthy result order')
            if sample['kind']!='audio_partial':continue
            linked=linked_result(row,client,sample,b,events);prefix=command_prefix(trace['events'],send)
            if linked['latency_ns']<prefix['worker_pre_send_ns']:raise ValueError('Worker duration exceeds E2E')
            linked.update(prefix);linked['outside_worker_pre_send_ns']=linked['latency_ns']-prefix['worker_pre_send_ns'];healthy.append(linked)
    # Warm requests are deliberately legacy streams with their own metadata IDs.
    for i in range(10):
        worker=i%6;id=f'warm-{i:03d}';trace=load(point/f'worker-{worker:02d}'/(id+'.json'))
        _,cmds=validate_history(trace,run['worker_pids'][worker],pcm_for(base_pcm,i,20),0,False)
        for c in cmds:
            key=(worker,c['Command']);session=(worker,c['Session'])
            if key in commands_seen or session in session_owners and session_owners[session]!=id:raise ValueError('warm command/session reused')
            commands_seen.add(key);session_owners[session]=id
        used.add((worker,id))
    actual={(i,p.stem) for i in range(6) for p in (point/f'worker-{i:02d}').glob('*.json')}
    if actual!=used or len(used)!=32:raise ValueError('history file denominator')
    quality=load(point/'result-anomaly/quality.json')
    if quality['missing_or_failed_first_writes']:raise ValueError('missing first-write evidence')
    slow=[r for r in healthy if r['latency_ns']>100_000_000];runtime=None;directory=point/'result-anomaly'
    if quality['snapshot_triggered']:
        info=load(directory/'anomaly.json')
        target=[r for r in slow if r['id']==info['case'] and r['seq']==info['seq'] and r['end_offset']==info['end_offset']]
        if len(target)!=1 or abs(target[0]['latency_ns']-info['lag_ns'])>2 or info['error']:raise ValueError('result trigger mismatch')
        if trace_tool:
            parsed=directory/'runtime.parsed';parse_trace(trace_tool,directory/'anomaly-runtime.trace',parsed);runtime=result_runtime(parsed,info);save(directory/'runtime-analysis.json',runtime);parsed.unlink()
        else:runtime=load(directory/'runtime-analysis.json')
    elif slow:raise ValueError('slow healthy result without snapshot')
    return {'core':core,'linkage_valid':True,'histories':history_summary,'history_count':len(used),'all_command_count':len(commands_seen),'healthy_partials':healthy,'slow_healthy_partials':slow,'result_runtime':runtime,
            'healthy_distributions_ns':{key:quantiles([r[key] for r in healthy]) for key in ['latency_ns','worker_pre_send_ns','queue_ns','execution_ns','worker_other_ns','outside_worker_pre_send_ns']},
            'slowest_healthy_partial':max(healthy,key=lambda r:r['latency_ns']),'interpretation':'diagnostic observation; overlapping prefixes not CPU totals; original failure retained'}


def verify(root,trace_tool=None):
    for n,h in load(root/'manifest.json').items():assert sha(root/n)==h,n
    for n,h in load(root/'identity.json')['source_sha256'].items():assert sha(root/'source'/n)==h,n
    if trace_tool:assert sha(trace_tool)==load(root/'trace-tool.json')['sha256']
    report=analyze(root,trace_tool);assert report==load(root/'summary.json'),'diagnostic recomputation differs';return report


def main():
    p=argparse.ArgumentParser(description=__doc__);p.add_argument('--output',type=Path,required=True);p.add_argument('--model-dir',type=Path);p.add_argument('--trace-tool',type=Path);p.add_argument('--verify',action='store_true');a=p.parse_args();root=a.output.resolve()
    if a.verify:verify(root,a.trace_tool);print('offline diagnostic reproduced');return
    if not a.model_dir or not a.trace_tool:p.error('model-dir and trace-tool required')
    root.mkdir();freeze(root,a.model_dir.resolve());copy_references(root);save(root/'plan.json',PLAN)
    tools=root/'tools';tools.mkdir()
    for f in Path(__file__).parent.glob('*.py'):shutil.copy2(f,tools/f.name)
    save(root/'trace-tool.json',{'sha256':sha(a.trace_tool),'parse':'-d=parsed'});save(root/'conditions.json',{'runs':1,'scope':'one end/STOP diagnostic, not replacement or capacity test','old_failure_retained':True,'no_repeat_on_nonreproduction':True})
    env=os.environ|{'TIDE_LOADED_PCM':str(root/'input.pcm'),'TIDE_SHERPA_MODEL_DIR':str(a.model_dir.resolve()),'TIDE_SHERPA_WORKER_BIN':str(root/'bin/worker'),'TIDE_LOADED_OUTPUT':str(root/NAME_POINT),'TIDE_LOADED_PLAN':str(root/'plan.json')}
    try:
        with (root/'driver.log').open('w') as log:r=subprocess.run([str(root/'bin/driver'),'-test.run=^TestRealLoadedFailover$','-test.v','-test.timeout=9m'],env=env,stdout=log,stderr=subprocess.STDOUT,timeout=560)
        save(root/'driver-exit.json',{'exit_code':r.returncode})
        report=analyze(root,a.trace_tool);save(root/'summary.json',report);save(root/'stop.json',{'reason':'one registered diagnostic completed; no repetition','driver_exit':r.returncode,'original_gates_passed':report['core']['passed']})
        print(json.dumps({'driver_exit':r.returncode,'linkage_valid':report['linkage_valid'],'healthy_partials':len(report['healthy_partials']),'slow':len(report['slow_healthy_partials']),'original_reasons':report['core']['reasons']},ensure_ascii=False),flush=True)
    finally:manifest(root)

if __name__=='__main__':main()
