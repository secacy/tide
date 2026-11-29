"""Return to the fixed loaded-failover plan with bounded per-chunk evidence."""
import argparse
import json
import os
from pathlib import Path
import shutil
import subprocess
from datetime import datetime, timezone

from run import freeze,save,sha
from loaded_failover import plans,analyze_case,load,manifest
from loaded_pacing import copy_references
from pacing_analysis import timeline_data
from pacing_runtime import inspect,parse_trace


def observed_plans():return [r|{'observe_pacing':True,'resource_mode':'inline'} for r in plans()]

def trace_case(data,case,realtime,recovering=False,expected_failure=False):
    """Keep FIRST attempts including failed writes; do not mutate raw records."""
    records=[];seen=set();replayed=0;failed=[]
    for event in data['records']:
        e=dict(event)
        if e['kind']=='client.audio_write':
            if e['offset'] in seen:
                replayed+=1
                if not recovering: # retain unexpected duplicates for validation
                    records.append(e)
                continue
            seen.add(e['offset'])
            if e['failed']:
                failed.append(e['offset'])
                if recovering or expected_failure:e['failed']=False
        records.append(e)
    view=dict(case)
    if expected_failure and not case['client']['Completed']:
        # Only actual first-write prefix belongs to this failure. Unsent tail is
        # not a missing measurement; source/read-ahead remains in the raw data.
        view['timeline_audio_bytes']=len(seen)*3200
    result=timeline_data(dict(data,records=records),view,realtime)
    result.update(replayed_audio_writes=replayed,failed_first_write_offsets=failed,expected_failure_prefix=bool(expected_failure and not case['client']['Completed']))
    if not seen:result['errors'].append('no_initial_write_evidence');result['valid']=False
    if not recovering and replayed:result['errors'].append('unexpected_replayed_write');result['valid']=False
    if any(offset!=i*3200 for i,offset in enumerate(sorted(seen))):result['errors'].append('noncontiguous_first_writes');result['valid']=False
    return result

def analyze(root,name,trace_tool=None):
    point=root/name;run=load(point/'run.json');plan=run['plan'];report=analyze_case(point);timings=[];trace_errors=[]
    if plan.get('diagnostic') or not plan.get('observe_pacing') or plan.get('resource_mode')!='inline':trace_errors.append('wrong_workload_observation_profile')
    if run['profile']!=load(root/'reference-provenance.json')['source_profile']:trace_errors.append('reference_profile_mismatch')
    for file in ['client-resource-timeline.json','client-status-timeline.json']:
        rec=load(point/file)
        if rec['dropped'] or rec.get('limit')!=16384:trace_errors.append('whole_run_capture_budget:'+file)
    unexpected_late=[]
    for phase in load(point/'phases.json'):
        for case in phase['rows']:
            recovering=phase['name']=='formal' and plan['window']=='resume' and case['variant']==0
            failed=phase['name']=='formal' and not plan['enabled'] and case['variant'] in (0,6)
            t=trace_case(load(point/'timeline'/(case['id']+'.json')),case,phase['name']!='probe',recovering,failed)
            t['phase']=phase['name'];t['variant']=case['variant'];t['intentional_client_outage']=recovering;timings.append(t)
            if not t['valid']:trace_errors += ['timeline:'+case['id']+':'+e for e in t['errors']]
            if phase['name']!='probe' and not recovering:unexpected_late += t['late_chunks']
    runtime=None;raw=point/'anomaly-runtime.trace';parsed=point/'anomaly-runtime.parsed'
    if raw.exists():
        if trace_tool:
            try:parse_trace(trace_tool,raw,parsed)
            except subprocess.CalledProcessError as e:
                runtime={'valid_alignment':False,'reason':'runtime_parse_failed','stderr':e.stderr.decode(errors='replace')}
                save(point/'runtime-analysis.json',runtime);parsed.unlink(missing_ok=True);trace_errors.append('runtime_parse_failed')
        if parsed.exists():
            runtime=inspect(parsed,{'cases':timings});save(point/'runtime-analysis.json',runtime);parsed.unlink()
        elif (point/'runtime-analysis.json').exists():runtime=load(point/'runtime-analysis.json')
        anomaly=load(point/'anomaly.json')
        if runtime and runtime.get('reason')=='runtime_parse_failed':trace_errors.append('runtime_parse_failed')
        if anomaly['error']:trace_errors.append('runtime_capture_failed')
        if runtime is None or not runtime['valid_alignment']:trace_errors.append('runtime_alignment_failed')
        elif not any(r['case']==anomaly['case'] and r['offset']==anomaly['offset'] and r['read_log_matches_timeline'] for r in runtime['late_chunks']):trace_errors.append('trigger_not_in_snapshot')
    elif unexpected_late:
        # A failed expected control write is kept, but the existing flight hook
        # deliberately captures successful writes only. Keep this explicit.
        trace_errors.append('unexpected_lag_without_runtime_snapshot')
    report.update(timelines=timings,runtime=runtime,capture_valid=not trace_errors,unexpected_late_chunks=len(unexpected_late))
    report['reasons']=sorted(set(report['reasons']+trace_errors));report['passed']=not report['reasons']
    return report

def verify(root,trace_tool=None):
    identity=load(root/'identity.json')
    if trace_tool:assert sha(trace_tool)==load(root/'trace-tool.json')['sha256']
    for n,h in identity['source_sha256'].items():assert sha(root/'source'/n)==h,n
    for n,h in identity['tools_sha256'].items():assert sha(root/'tools'/n)==h,n
    if (root/'offline-tools.json').exists():
        for n,h in load(root/'offline-tools.json').items():assert sha(root/'offline-tools'/n)==h,n
    for n,h in load(root/'manifest.json').items():assert sha(root/n)==h,n
    result=[analyze(root,p['name'],trace_tool) for p in observed_plans() if (root/p['name']/'run.json').exists()]
    assert result==load(root/'summary.json'),'offline validation differs'
    return result

def continue_interrupted(root,name,model,trace_tool):
    """Preserve an incomplete process-interrupted point before a fresh attempt.

    A completed/failed gate is never eligible. No measured executable changes;
    the operator must first confirm the previous fixture processes have exited.
    """
    assert not (root/'stop.json').exists(),'terminal plan cannot be continued'
    original=load(root/'identity.json');expected=observed_plans();done=load(root/'summary.json')
    assert load(root/'plans.json')==expected
    assert len(done)<len(expected) and expected[len(done)]['name']==name,'not next incomplete point'
    for row,plan in zip(done,expected):
        assert row['plan']==plan and row['passed'],'prior failed gate cannot be replaced'
        assert analyze(root,plan['name'],trace_tool)==row,'prior result differs'
    for n,h in original['source_sha256'].items():assert sha(root/'source'/n)==h,n
    for n,h in original['tools_sha256'].items():assert sha(root/'tools'/n)==h,n
    for n,h in original['binaries'].items():assert sha(root/'bin'/n)==h,n
    for n,h in original['model_sha256'].items():assert sha(model/n)==h,n
    assert sha(root/'input.pcm')==original['input_sha256']
    assert sha(trace_tool)==load(root/'trace-tool.json')['sha256']
    point=root/name
    assert point.is_dir() and not (point/'run.json').exists(),'point completed or never started'
    assert not any((root/p['name']).exists() for p in expected[len(done)+1:]),'later points already started'
    history=load(root/'interruptions.json') if (root/'interruptions.json').exists() else []
    saved=root/'interruptions'/f'{name}-{len(history)+1:02d}';saved.mkdir(parents=True)
    point.rename(saved/name)
    (root/(name+'.log')).rename(saved/(name+'.log'))
    history.append({'name':name,'saved':str(saved.relative_to(root)),'recorded_at':datetime.now(timezone.utc).isoformat(),'reason':'operator-confirmed process interruption; no completed gate; original partial data retained','continued_with':'same frozen binaries, new fixture processes'})
    save(root/'interruptions.json',history)
    return done

def main():
    p=argparse.ArgumentParser(description=__doc__);p.add_argument('--output',type=Path,required=True);p.add_argument('--model-dir',type=Path);p.add_argument('--trace-tool',type=Path);p.add_argument('--verify',action='store_true');p.add_argument('--continue-interrupted',metavar='POINT',help='after confirming old processes exited; preserves incomplete point, forbids completed/failed replacements');a=p.parse_args();root=a.output.resolve()
    if a.verify:print(json.dumps(verify(root,a.trace_tool),ensure_ascii=False));return
    if a.model_dir is None or a.trace_tool is None:p.error('--model-dir and --trace-tool required')
    if a.continue_interrupted:
        result=continue_interrupted(root,a.continue_interrupted,a.model_dir.resolve(),a.trace_tool)
        tools=root/'offline-tools';tools.mkdir(exist_ok=True)
        for f in Path(__file__).parent.glob('*.py'):shutil.copy2(f,tools/f.name)
        save(root/'offline-tools.json',{f.name:sha(f) for f in tools.glob('*.py')})
    else:
        root.mkdir();save(root/'plans.json',observed_plans());freeze(root,a.model_dir.resolve());copy_references(root)
        tools=root/'tools';tools.mkdir()
        for f in Path(__file__).parent.glob('*.py'):shutil.copy2(f,tools/f.name)
        save(root/'conditions.json',{'workload':'original 14-point loaded plan, no gate skipped','resource_mode':'inline','observe_pacing':True,'whole_run_event_limit':16384,'case_event_limit':8192,'stop':'first failed original gate, preserve all evidence','old_failure':'not replaced'})
        save(root/'trace-tool.json',{'sha256':sha(a.trace_tool),'build_info':subprocess.check_output(['go','version','-m',str(a.trace_tool)],text=True),'parse':'-d=parsed'});result=[]
    env=os.environ|{'TIDE_LOADED_PCM':str(root/'input.pcm'),'TIDE_SHERPA_MODEL_DIR':str(a.model_dir.resolve()),'TIDE_SHERPA_WORKER_BIN':str(root/'bin/worker')}
    try:
        for plan in observed_plans()[len(result):]:
            name=plan['name'];save(root/(name+'-plan.json'),plan);print('running '+name,flush=True)
            with (root/(name+'.log')).open('w') as out:
                proc=subprocess.run([str(root/'bin/driver'),'-test.run=^TestRealLoadedFailover$','-test.v','-test.timeout=9m'],env=env|{'TIDE_LOADED_OUTPUT':str(root/name),'TIDE_LOADED_PLAN':str(root/(name+'-plan.json'))},stdout=out,stderr=subprocess.STDOUT,timeout=560)
            try:row=analyze(root,name,a.trace_tool)
            except Exception as e:row={'plan':plan,'passed':False,'analysis_error':repr(e)}
            result.append(row);save(root/'summary.json',result);print(json.dumps({'name':name,'driver_exit':proc.returncode,'passed':row['passed'],'reasons':row.get('reasons'),'analysis_error':row.get('analysis_error')},ensure_ascii=False),flush=True)
            if proc.returncode or not row['passed']:
                save(root/'stop.json',{'name':name,'driver_exit':proc.returncode,'reason':'first failed gate; no replacement','not_started':[p['name'] for p in observed_plans()[len(result):]]});break
        else:save(root/'stop.json',{'reason':'original fixed plan completed'})
    finally:manifest(root)

if __name__=='__main__':main()
