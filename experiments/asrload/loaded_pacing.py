"""One fixed ABBA diagnostic for loaded client scheduling; never replaces failures."""
import argparse
import json
import os
from pathlib import Path
import shutil
import subprocess
import tarfile

from run import freeze,save,sha
from loaded_failover import analyze_case,diagnose_normal,manifest,load
from pacing_analysis import timeline
from pacing_runtime import inspect

SOURCE='loaded-worker-failover-2026-11-29'
ORDER=('inline','external','external','inline')

def copy_references(root):
    origin=Path(__file__).resolve().parents[2]/'docs/experiments/results'/SOURCE
    archive=origin/'collection.tar.xz';digest=sha(archive)
    assert digest==load(origin/'archive.json')['sha256']
    with tarfile.open(archive) as tf:
        for member in tf.getmembers():
            if member.isfile() and member.name.startswith('collection/references/'):
                target=root/member.name.removeprefix('collection/');target.parent.mkdir(parents=True,exist_ok=True);target.write_bytes(tf.extractfile(member).read())
    old=load(origin/'identity.json');new=load(root/'identity.json')
    assert old['model_sha256']==new['model_sha256'] and old['input_sha256']==new['input_sha256']
    save(root/'reference-provenance.json',{'archive_sha256':digest,'source':SOURCE,'source_profile':'e42f3f6040bc245a9fbc695c83c5cec0b9e7958d7c5c7270f595de8fb5e6ef6c','references_sha256':{str(p.relative_to(root)):sha(p) for p in (root/'references').rglob('*') if p.is_file()},'reuse':'same model/SDK/segmentation/padding/threads and input; full results checked in each point'})

def sampler_overlap(chunks,operations):
    # Only call for process-local records. Overlap never proves causality.
    result=[]
    for c in chunks:
        matches=[]
        for e in operations:
            n=max(0,min(c['write_start_ns'],e['at_ns'])-max(c['plan_ns'],e['start_ns']))
            if n:matches.append({'kind':e['kind'],'start_ns':e['start_ns'],'end_ns':e['at_ns'],'overlap_ns':n})
        result.append({'offset':c['offset'],'write_lag_ns':c['write_lag_ns'],'overlapping_operations':matches})
    return result

def analyze_point(root,name,parse_tool=None):
    point=root/name;run=load(point/'run.json');plan=run['plan'];validation=analyze_case(point)
    # This profile deliberately runs only normal-long, not the old gate's
    # remaining phases. Retain every other integrity/performance failure.
    validation['reasons']=[r for r in validation['reasons'] if r!='phases_not_all_executed']
    if run['stop_reason']=='normal-long quick gate':validation['reasons']=[r for r in validation['reasons'] if r!='runtime_gate:normal-long quick gate']
    validation['passed']=not validation['reasons']
    phases=load(point/'phases.json');integrity=[];timings=[]
    if len(phases)!=1 or phases[0]['name']!='normal-long':integrity.append('unexpected_diagnostic_phases')
    collector=load(point/'collector-ready.json');driver=run['driver_pid'];external=plan['resource_mode']=='external'
    if (collector['pid']!=driver)!=external:integrity.append('collector_process_identity')
    if collector['pid'] in run['worker_pids']+[run['gateway_pid']]:integrity.append('collector_not_separate_from_backends')
    if external and load(point/'collector-completion.json')['error']!='<nil>':integrity.append('collector_exit_error')
    client_ops=load(point/'client-resource-timeline.json');status=load(point/'client-status-timeline.json')
    resource_ops=load(point/'collector-resource-timeline.json') if external else client_ops
    if run['profile']!=load(root/'reference-provenance.json')['source_profile']:integrity.append('reference_profile_mismatch')
    if any(d['dropped'] for d in (client_ops,status,resource_ops)):integrity.append('sampler_event_drop')
    for case in phases[0]['rows']:
        r=timeline(point/'timeline'/(case['id']+'.json'),case,True)
        r['sampler_overlap']=sampler_overlap(r['late_chunks'],status['records']+([] if external else client_ops['records']))
        timings.append(r)
        if not r['valid']:integrity.append('timeline_invalid:'+case['id'])
    late=sum(len(r['late_chunks']) for r in timings)
    rt=None;trace=point/'anomaly-runtime.trace';parsed=point/'anomaly-runtime.parsed'
    if trace.exists():
        if parse_tool:
            with parsed.open('w') as out:subprocess.run([str(parse_tool),'-d=1',str(trace)],stdout=out,stderr=subprocess.PIPE,check=True)
        if parsed.exists():rt=inspect(parsed,{'cases':timings})
        elif (point/'runtime-analysis.json').exists():rt=load(point/'runtime-analysis.json')
        if rt is None:integrity.append('trace_not_analyzed')
        elif not rt['valid_alignment']:integrity.append('trace_alignment_invalid')
        if parse_tool and rt is not None:
            save(point/'runtime-analysis.json',rt)
            parsed.unlink() # Derived text can be recreated from the raw trace.
        anomaly=load(point/'anomaly.json')
        if anomaly['error']:integrity.append('flight_snapshot_error')
        if rt is not None and rt.get('valid_alignment') and not any(r['case']==anomaly['case'] and r['offset']==anomaly['offset'] and r['read_log_matches_timeline'] for r in rt['late_chunks']):integrity.append('trigger_not_covered_by_runtime_snapshot')
    elif late:integrity.append('late_without_flight_snapshot')
    perf={r for r in validation['reasons'] if r.endswith(':pacing') or r.endswith(':partial_slo') or r.endswith(':flush_slo')}
    integrity += [r for r in validation['reasons'] if r not in perf]
    return {'name':name,'resource_mode':plan['resource_mode'],'diagnostic_valid':not integrity,'diagnostic_errors':sorted(set(integrity)),'original_gates_passed':validation['passed'],'original_reasons':validation['reasons'],'late_chunks':late,'max_write_lag_ns':max(r['max_lag_ns'] for r in timings),'driver_pid':driver,'collector_pid':collector['pid'],'timelines':timings,'runtime':rt,'observation':diagnose_normal(point),'validation':validation,'scope':'four finite diagnostic observations, not production capacity, no replacement of prior failure; cross-process resource epochs are not subtracted'}


def overview(rows):
    out=[]
    for r in rows:
        case=max(r['timelines'],key=lambda c:c['max_lag_ns']);w=case['worst']
        out.append({'name':r['name'],'mode':r['resource_mode'],'driver_pid':r['driver_pid'],'collector_pid':r['collector_pid'],'diagnostic_valid':r['diagnostic_valid'],'wave_numeric_gates_passed':r['original_gates_passed'],'recorded_chunks':sum(c['recorded_audio_writes'] for c in r['timelines']),'late_chunks':r['late_chunks'],'max_write_lag_ms':r['max_write_lag_ns']/1e6,'worst_case':case['id'],'worst_offset':w['offset'],'before_read_ms':w['before_read_ns']/1e6,'read_ms':w['read_ns']/1e6,'read_to_write_start_ms':w['after_read_to_write_ns']/1e6,'write_call_ms':w['write_call_ns']/1e6,'partial_seconds':r['observation']['pooled_ordinary_seconds'],'worst_audio_window_p95_seconds':r['observation']['worst_audio_window_p95_seconds'],'runtime_snapshot':r['runtime'] is not None})
    return {'points':out,'old_66ms_failure_reproduced':any(r['late_chunks'] for r in rows),'causal_conclusion':'No causal proof from four finite points. No replacement of the original failed gate.','old_failure_status':'retained, not repaired or relabeled'}

def verify(root,parse_tool=None):
    identity=load(root/'identity.json')
    if parse_tool:assert sha(parse_tool)==load(root/'trace-tool.json')['sha256'],'trace tool identity differs'
    if (root/'offline-tools.json').exists():
        for n,h in load(root/'offline-tools.json').items():assert sha(root/'offline-tools'/n)==h,n
    for n,h in identity['source_sha256'].items():assert sha(root/'source'/n)==h,n
    for n,h in identity['tools_sha256'].items():assert sha(root/'tools'/n)==h,n
    for n,h in load(root/'manifest.json').items():assert sha(root/n)==h,n
    rows=[analyze_point(root,f'{i+1}-{mode}',parse_tool) for i,mode in enumerate(ORDER) if (root/f'{i+1}-{mode}'/'run.json').exists()]
    assert rows==load(root/'summary.json'),'offline diagnostic recomputation differs'
    if (root/'overview.json').exists():assert overview(rows)==load(root/'overview.json'),'overview differs'
    return rows

def main():
    p=argparse.ArgumentParser(description=__doc__);p.add_argument('--output',type=Path,required=True);p.add_argument('--model-dir',type=Path);p.add_argument('--trace-tool',type=Path);p.add_argument('--verify',action='store_true');a=p.parse_args();root=a.output.resolve()
    if a.verify:print(json.dumps(verify(root,a.trace_tool),ensure_ascii=False));return
    if a.model_dir is None or a.trace_tool is None:p.error('--model-dir and --trace-tool required')
    root.mkdir();save(root/'conditions.json',{'order':ORDER,'streams':10,'workers':6,'seconds':120,'trace_limit_per_case':8192,'flight_file_limit_bytes':16<<20,'sampler_period_seconds':.25,'scope':'fixed ABBA resource-collector-location diagnostic, no real fault injections or capacity acceptance'})
    freeze(root,a.model_dir.resolve());tools=root/'tools';tools.mkdir()
    for f in Path(__file__).parent.glob('*.py'):shutil.copy2(f,tools/f.name)
    copy_references(root);save(root/'trace-tool.json',{'sha256':sha(a.trace_tool),'build_info':subprocess.check_output(['go','version','-m',str(a.trace_tool)],text=True),'parse':'-d=1'})
    rows=[]
    try:
        for i,mode in enumerate(ORDER):
            name=f'{i+1}-{mode}';point=root/name;plan={'name':name,'workers':6,'enabled':True,'window':'','fault':'','diagnostic':True,'resource_mode':mode};save(root/(name+'-plan.json'),plan)
            env=os.environ|{'TIDE_LOADED_PCM':str(root/'input.pcm'),'TIDE_LOADED_PLAN':str(root/(name+'-plan.json')),'TIDE_LOADED_OUTPUT':str(point),'TIDE_SHERPA_MODEL_DIR':str(a.model_dir.resolve()),'TIDE_SHERPA_WORKER_BIN':str(root/'bin/worker')}
            print('running '+name,flush=True)
            with (root/(name+'.log')).open('w') as out:proc=subprocess.run([str(root/'bin/driver'),'-test.run=^TestRealLoadedFailover$','-test.v','-test.timeout=9m'],env=env,stdout=out,stderr=subprocess.STDOUT,timeout=560)
            if proc.returncode:save(root/'stop.json',{'name':name,'reason':'driver_failure','exit':proc.returncode});break
            row=analyze_point(root,name,a.trace_tool);rows.append(row);save(root/'summary.json',rows);print(json.dumps({k:row[k] for k in ('name','diagnostic_valid','diagnostic_errors','late_chunks','max_write_lag_ns','original_gates_passed')},ensure_ascii=False),flush=True)
            if not row['diagnostic_valid']:save(root/'stop.json',{'name':name,'reason':'invalid_diagnostic; no replacement'});break
        else:save(root/'stop.json',{'reason':'fixed_four_points_completed; no extra reproduction attempts'})
    finally:manifest(root)

if __name__=='__main__':main()
