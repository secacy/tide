"""Four independently preregistered resume/migration cases; stop at first failure."""
import argparse
import json
import os
from pathlib import Path
import shutil
import subprocess
from run import freeze,save,sha
from loaded_failover import load,manifest,signal_rows
from loaded_validation import analyze as core_analyze
from loaded_pacing import copy_references


def plans():
    return [dict(name=f'{mode}-{fault}',workers=6,enabled=True,window='resume',fault=fault,overlap=mode,observe_pacing=True,resource_mode='inline') for mode in ('natural','controlled') for fault in ('kill','stop')]


def proof(proxy,gate,bindings,signal,started,caught,mode):
    """Within-clock ordering plus message causality; never subtract Gateway epoch."""
    errors=[]
    if proxy['dropped'] or len(proxy['events'])>128:errors.append('proxy_budget')
    if not proxy['same_identity'] or (proxy['initial_generation'],proxy['resume_generation'])!=(1,2):errors.append('identity_generation')
    if not (proxy['cut_ns']>0 and proxy['ready_write_begin_ns']>proxy['cut_ns'] and proxy['ready_write_end_ns']>=proxy['ready_write_begin_ns'] and proxy['witness_ns']>=proxy['ready_write_begin_ns']):errors.append('missing_client_acceptance_witness')
    if proxy['witness_kind'] not in ('audio','result_ack','end'):errors.append('invalid_witness_frame')
    when=(proxy['witness_ns']-signal['begin_ns'])/1e9
    order='unknown'
    if started and caught:
        if when<started[0]:order='before_first_migration'
        elif when>=caught[1]:order='after_all_caught_up'
        elif started[1]<=when<caught[0]:order='within_cohort_migration'
    if mode=='natural':
        if gate is not None:errors.append('unexpected_natural_barrier')
        if proxy['ready_ns']-proxy['cut_ns']<5e9:errors.append('short_natural_outage')
    else:
        if gate is None:return {'valid':False,'errors':['missing_gate'],'order':'unknown'}
        entries=gate['Entries'];events=gate['Events']
        if gate['Error'] or gate['Dropped'] or len(events)>128 or len(entries)!=2:errors.append('gate_budget_or_error')
        replacements={(b['worker'],b['rpc']) for b in bindings if b['phase']=='formal' and b['variant'] in (0,6) and b['worker']!=0}
        if {(e['Worker'],e['RPC']) for e in entries}!=replacements or len(replacements)!=2:errors.append('gate_not_both_replacements')
        if any(not e['Delivered'] or e['Error'] or not 0<e['EndNS']-e['BeginNS']<=1e9 for e in entries):errors.append('hold_not_bounded')
        releases=[e for e in events if e['kind']=='release']
        if len(releases)!=1 or any(not e['BeginNS']<=releases[0]['at_ns']<=e['EndNS'] for e in entries):errors.append('gate_release_order')
        if not 0<proxy['permit_ns']<=proxy['ready_write_begin_ns']<=proxy['witness_ns']<=proxy['release_begin_ns']<=proxy['release_end_ns'] or proxy['release_error']:errors.append('client_witness_release_order')
        order='client_accepted_before_both_replacement_ready_deliveries'
    return {'valid':not errors,'errors':sorted(set(errors)),'order':order,'witness_after_fault_seconds':when,'scope':'cohort timing for natural; causal transport barrier for controlled, not per-session migration timestamps'}


def analyze(root,name,trace_tool=None):
    point=root/name;core=core_analyze(root,name,trace_tool);plan=load(point/'run.json')['plan']
    if plan not in plans():raise ValueError('unregistered overlap plan')
    signals=signal_rows(load(point/'signals.json'));signal=next(s for s in signals if s['name'] in ('KILL','STOP'))
    p=proof(load(point/'proxy.json'),load(point/'overlap.json'),load(point/'gateway/bindings.json'),signal,core['detected_seconds_interval'],core['all_caught_up_seconds_interval'],plan['overlap'])
    return {'plan':plan,'passed':core['passed'] and p['valid'],'reasons':sorted(set(core['reasons']+p['errors'])),'proof':p,'core':core}


def verify(root,trace_tool=None):
    for n,h in load(root/'manifest.json').items():assert sha(root/n)==h,n
    if trace_tool:assert sha(trace_tool)==load(root/'trace-tool.json')['sha256']
    for n,h in load(root/'identity.json')['source_sha256'].items():assert sha(root/'source'/n)==h,n
    reports=[analyze(root,p['name'],trace_tool) for p in plans() if (root/p['name']/'run.json').exists()]
    assert reports==load(root/'summary.json'),'overlap recomputation differs'
    return reports


def main():
    p=argparse.ArgumentParser(description=__doc__);p.add_argument('--output',type=Path,required=True);p.add_argument('--model-dir',type=Path);p.add_argument('--trace-tool',type=Path);p.add_argument('--verify',action='store_true');a=p.parse_args();root=a.output.resolve()
    if a.verify:verify(root,a.trace_tool);print('overlap evidence reproduced');return
    if not a.model_dir or not a.trace_tool:p.error('model-dir and trace-tool required')
    root.mkdir();save(root/'plans.json',plans());freeze(root,a.model_dir.resolve());copy_references(root)
    tools=root/'tools';tools.mkdir()
    for f in Path(__file__).parent.glob('*.py'):shutil.copy2(f,tools/f.name)
    save(root/'trace-tool.json',{'sha256':sha(a.trace_tool),'parse':'-d=parsed'})
    save(root/'conditions.json',{'independent_unit':True,'old_failure_retained':True,'stop':'first original correctness/SLO/measurement/barrier failure','ready_hold_seconds':1,'natural_outage_seconds':5,'controlled_http':'wait before websocket Accept until both Ready are held; original client deadlines unchanged','event_limits':{'proxy':128,'gate':128},'no_repeat_to_hit_order':True})
    env=os.environ|{'TIDE_LOADED_PCM':str(root/'input.pcm'),'TIDE_SHERPA_MODEL_DIR':str(a.model_dir.resolve()),'TIDE_SHERPA_WORKER_BIN':str(root/'bin/worker')};reports=[]
    try:
        for plan in plans():
            name=plan['name'];save(root/(name+'-plan.json'),plan);print('running '+name,flush=True)
            with (root/(name+'.log')).open('w') as log:r=subprocess.run([str(root/'bin/driver'),'-test.run=^TestRealLoadedFailover$','-test.v','-test.timeout=9m'],env=env|{'TIDE_LOADED_OUTPUT':str(root/name),'TIDE_LOADED_PLAN':str(root/(name+'-plan.json'))},stdout=log,stderr=subprocess.STDOUT,timeout=560)
            try:report=analyze(root,name,a.trace_tool)
            except Exception as e:report={'plan':plan,'passed':False,'analysis_error':repr(e)}
            reports.append(report);save(root/'summary.json',reports);print(json.dumps({'name':name,'driver_exit':r.returncode,'passed':report['passed'],'reasons':report.get('reasons'),'analysis_error':report.get('analysis_error')}),flush=True)
            if r.returncode or not report['passed']:
                save(root/'stop.json',{'reason':'first failed point; no replacement','name':name,'driver_exit':r.returncode,'not_started':[p['name'] for p in plans()[len(reports):]]});break
        else:save(root/'stop.json',{'reason':'four registered points completed; no further runs'})
    finally:manifest(root)

if __name__=='__main__':main()
