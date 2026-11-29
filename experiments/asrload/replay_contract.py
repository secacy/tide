"""Bounded prerequisite for segment-start Worker rebuilding, not failover."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess

from run import freeze,save,sha
from analyze import metrics

SEGMENT=640000


def plan():
    return {'rounds':2,'jobs':[
        {'name':'early','seconds':20,'pattern':[3200],'requested_cut':16000,'base':0},
        {'name':'middle','seconds':20,'pattern':[3200],'requested_cut':208000,'base':0,'realtime':True},
        {'name':'late','seconds':20,'pattern':[3200],'requested_cut':636800,'base':0},
        {'name':'split-boundary','seconds':42,'pattern':[2400,3200],'requested_cut':992000,'base':SEGMENT},
        {'name':'short-tail','seconds':8,'pattern':[3200],'requested_cut':124800,'base':0,'realtime':True},
        {'name':'silence','seconds':6,'pattern':[3200],'requested_cut':96000,'base':0,'silence':True},
        {'name':'terminal-unknown','seconds':20,'pattern':[3200],'requested_cut':640000,'base':0,'hold_final':True},
        {'name':'busy-target','seconds':20,'pattern':[3200],'requested_cut':320000,'base':0,'busy':True}]}


def chunks(size,pattern,base=0):
    output=[];at=i=0
    while at<size:
        end=min(size,at+pattern[i%len(pattern)])
        if end>base:output.append({'offset':max(base,at),'bytes':end-max(base,at)})
        at=end;i+=1
    return output


def normalized(results,base=0):
    return [{'segment':int(r['segment'])+base//SEGMENT,'text':r['text'],'final':r['final'],'end':r['end']+base,'origin':r['origin']}for r in results]



def result_contract(results,size,complete):
    errors=[];finals=[];closed=set();previous=0
    for r in results:
        try:segment=int(r['segment'])
        except (ValueError,TypeError):errors.append('segment_identity');continue
        end=r['end']
        if r['progress']or r['origin']not in ('AUDIO_CHUNK','SEGMENT_END','INPUT_END')or not (segment-1)*SEGMENT<end<=min(segment*SEGMENT,size)or end<previous:errors.append('anchor_contract')
        if segment in closed:errors.append('update_after_final')
        if r['final']:
            finals.append(segment);closed.add(segment)
            expected_end=min(segment*SEGMENT,size)
            if end!=expected_end or r['origin']!=('SEGMENT_END'if expected_end%SEGMENT==0 else 'INPUT_END'):errors.append('final_boundary')
        previous=end
    if complete and finals!=list(range(1,(size+SEGMENT-1)//SEGMENT+1)):errors.append('final_denominator')
    return errors


def compare(reference,prefix,rebuilt,base,cut,hold=False):
    """Preserve every update, including distinct revisions sharing an anchor."""
    old=normalized(prefix['results']);want_old=[r for r in reference if r['end']<=cut and (r['origin']!='INPUT_END' or hold)]
    target=normalized(rebuilt['results'],base);want=[r for r in reference if r['segment']>=1+base//SEGMENT]
    reasons=[]
    if old!=want_old:reasons.append('observed_prefix_differs')
    if target!=want:reasons.append('rebuilt_updates_differ')
    # Count occurrence ordinal, never deduplicate by text or input offset.
    observed=[r for r in old if r['segment']>=1+base//SEGMENT]
    if target[:len(observed)]!=observed:reasons.append('committed_revision_prefix_differs')
    merged=[r for r in old if r['segment']<1+base//SEGMENT]+observed+target[len(observed):]
    if merged!=reference:reasons.append('merged_updates_differ')
    finals=[r for r in merged if r['final']]
    if finals!=[r for r in reference if r['final']]:reasons.append('finals_differ')
    return {'passed':not reasons,'reasons':reasons,'reference_updates':len(reference),'old_updates':len(old),'suppressed_updates':len(observed),'rebuilt_updates':len(target),'merged_updates':len(merged),'final_count':len(finals),'silent_prefix_without_execution_confirmation':not old}


def analyze(root):
    root=Path(root);p=json.loads((root/'plan.json').read_text());candidate=root/'candidate';base_pcm=(root/'input.pcm').read_bytes();reports=[];errors=[];expected=set();rpc_count=0
    if p!=plan():raise ValueError('plan differs from registered contract')
    meta=json.loads((candidate/'workers.json').read_text())
    if len(meta)!=2 or len({m['pid']for m in meta})!=2:errors.append('independent_processes')
    for round in range(p['rounds']):
        for job in p['jobs']:
            name=f'r{round}-{job["name"]}';size={'short-tail':233600,'silence':169600}.get(job['name'],job['seconds']*32000)
            pcm=bytes(size)if job.get('silence')else(base_pcm*((size+len(base_pcm)-1)//len(base_pcm)))[:size]
            original=chunks(size,job['pattern']);cut=max(c['offset']+c['bytes']for c in original if c['offset']+c['bytes']<=job['requested_cut'])
            rows={}
            for suffix in ('reference','prefix','rebuilt')+ (('healthy-reference','healthy')if job.get('busy')else()):
                expected.add(name+'-'+suffix+'.json');r=json.loads((candidate/(name+'-'+suffix+'.json')).read_text());rows[suffix]=r;rpc_count+=1
                w=(1-round)if suffix in ('rebuilt','healthy')else round
                data=pcm
                if suffix.startswith('healthy'):
                    rotated=base_pcm[32000:]+base_pcm[:32000];data=rotated*2
                start=job['base']if suffix=='rebuilt'else 0
                stop=cut if suffix=='prefix'else len(data)
                wanted=[c for c in chunks(len(data),[3200]if suffix.startswith('healthy')else job['pattern'],start)if c['offset']+c['bytes']<=stop]
                if [{k:s[k]for k in ('offset','bytes')}for s in r['writes']]!=wanted:errors.append(name+':chunk_boundaries:'+suffix)
                if r['id']!=name+'-'+suffix or r['worker']!=w or r['base']!=start:errors.append(name+':rpc_identity:'+suffix)
                expected_realtime=suffix=='healthy'or (suffix in ('prefix','rebuilt')and job.get('realtime',False))
                if r['realtime']!=expected_realtime:errors.append(name+':pacing_mode:'+suffix)
                if r.get('error') or r['input_bytes']!=stop-start or r['input_sha256']!=hashlib.sha256(data[start:stop]).hexdigest():errors.append(name+':input_or_driver:'+suffix)
                if r['prefix']!=(suffix=='prefix') or (suffix!='prefix' and (r['terminal']!='EOF'or not r['half_closed'])):errors.append(name+':terminal:'+suffix)
                if suffix=='prefix'and(r['half_closed']or r['terminal']!=('withheld_eof'if job.get('hold_final')else 'Canceled')):errors.append(name+':prefix_terminal')
                for reason in result_contract(r['results'],r['input_bytes'],suffix!='prefix'):errors.append(name+':'+reason+':'+suffix)
                for write in r['writes']:
                    if write['end_ns']<write['start_ns']:errors.append(name+':write_clock:'+suffix)
                    if write.get('planned_ns') is not None and write['start_ns']-write['planned_ns']>50_000_000:errors.append(name+':pacing:'+suffix)
            reference=normalized(rows['reference']['results']);report=compare(reference,rows['prefix'],rows['rebuilt'],job['base'],cut,job.get('hold_final',False));report.update(name=name,base=job['base'],cut=cut)
            if job.get('busy'):
                healthy=rows['healthy'];rebuilt=rows['rebuilt']
                if normalized(healthy['results'])!=normalized(rows['healthy-reference']['results']):report['reasons'].append('healthy_updates_differ')
                if not healthy['started_at']<rebuilt['started_at']<rebuilt['finished_at']<healthy['finished_at']:report['reasons'].append('missing_healthy_overlap')
            for w in range(2):
                values=metrics(candidate/(name+f'-idle-{w}.prom'))
                if any(values.get('tide_asr_executor_'+k)!=0 for k in ('sessions','queued_commands','running_commands','retained_sample_bytes')):report['reasons'].append('idle_not_zero')
            report['passed']=not report['reasons'];reports.append(report)
    files={f.name for f in candidate.glob('r*.json')}
    if files!=expected:errors.append('rpc_file_set')
    lifetimes=[]
    for w in range(2):
        events=[]
        for line in (candidate/f'worker-{w:02d}/server.log').read_text().splitlines():
            try:events.append(json.loads(line))
            except json.JSONDecodeError:pass
        counts={k:sum(e.get('msg')==k for e in events)for k in ('model_created','model_closed')};lifetimes.append(counts)
        starts=[e for e in events if e.get('msg')=='listening']
        if counts!={'model_created':1,'model_closed':1}:errors.append('model_lifecycle')
        if len(starts)!=1 or any(starts[0].get(k)!=v for k,v in {'model_lifecycle':'shared','max_sessions':2,'threads':2,'segment_audio_bytes':SEGMENT,'result_input_anchors':True,'fuse_accept_ready':False}.items()):errors.append('worker_configuration')
    if json.loads((candidate/'completion.json').read_text())!={'rounds':2,'jobs':8,'workers_exited':2}:errors.append('completion')
    return {'passed':not errors and all(r['passed']for r in reports),'integrity_errors':sorted(set(errors)),'pairs':reports,'rpc_count':rpc_count,'models':lifetimes,'scope':'fixed model/SDK/chunks/Finish, direct TCP rebuilding prerequisite; no production failover or recovery latency claim'}


def main():
    parser=argparse.ArgumentParser(description=__doc__);parser.add_argument('--model-dir',type=Path,required=True);parser.add_argument('--output',type=Path,required=True);args=parser.parse_args()
    root=args.output.resolve();root.mkdir();save(root/'plan.json',plan());freeze(root,args.model_dir.resolve())
    tools=root/'tools';tools.mkdir()
    for f in Path(__file__).parent.glob('*.py'):shutil.copy2(f,tools/f.name)
    env=os.environ|{'TIDE_SOAK_PCM':str(root/'input.pcm'),'TIDE_SHERPA_MODEL_DIR':str(args.model_dir.resolve()),'TIDE_SHERPA_WORKER_BIN':str(root/'bin/worker'),'TIDE_REPLAY_CONTRACT_PLAN':str(root/'plan.json'),'TIDE_REPLAY_CONTRACT_OUTPUT':str(root/'candidate')}
    try:
        with (root/'driver.log').open('w')as log:
            result=subprocess.run([str(root/'bin/driver'),'-test.run=^TestRealSegmentReplayContract$','-test.v','-test.timeout=12m'],env=env,stdout=log,stderr=subprocess.STDOUT,timeout=740)
        if result.returncode:save(root/'failure.json',{'exit':result.returncode,'no_replacement':True});raise RuntimeError('probe infrastructure failed; preserve raw records')
        summary=analyze(root);save(root/'summary.json',summary);print(json.dumps(summary,ensure_ascii=False))
    finally:save(root/'manifest.json',{str(f.relative_to(root)):sha(f)for f in root.rglob('*')if f.is_file()and f.name!='manifest.json'})


if __name__=='__main__':main()
