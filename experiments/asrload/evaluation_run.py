"""Explicit reliability preflight; freeze the actual source before real model work."""
import argparse
import json
import os
from pathlib import Path
import shutil
import subprocess

from run import freeze, save
from loaded_failover import analyze_case, manifest
from evaluation_analysis import stage_analysis


def representative_plan():
    return dict(name='capacity-12-kill',workers=6,enabled=True,window='mid',fault='kill',
                observe_commands=True,observe_pacing=True,
                evaluation=dict(trial_id='capacity-12-kill',sessions=12,position_fraction=.4,baseline=False))


def preflight(root, model):
    root.mkdir()
    freeze(root, model)
    tools=root/'tools';tools.mkdir()
    for source in Path(__file__).parent.glob('*.py'):shutil.copy2(source,tools/source.name)
    p=representative_plan();save(root/'capacity-12-kill-plan.json',p)
    env=os.environ|{'TIDE_LOADED_PCM':str(root/'input.pcm'),'TIDE_SHERPA_MODEL_DIR':str(model),
                    'TIDE_SHERPA_WORKER_BIN':str(root/'bin/worker'),'TIDE_EVALUATION_REFERENCE_SESSIONS':'12'}
    try:
        print('collecting independent references for 12 variants',flush=True)
        with (root/'references.log').open('w') as log:
            subprocess.run([str(root/'bin/driver'),'-test.run=^TestLoadedFailoverReferences$','-test.v','-test.timeout=6m'],
                           env=env|{'TIDE_LOADED_REFERENCES':str(root/'references')},stdout=log,stderr=subprocess.STDOUT,check=True,timeout=380)
        print('running actual twelve-slot representative',flush=True)
        with (root/'capacity-12-kill.log').open('w') as log:
            process=subprocess.run([str(root/'bin/driver'),'-test.run=^TestRealLoadedFailover$','-test.v','-test.timeout=9m'],
                       env=env|{'TIDE_LOADED_PLAN':str(root/'capacity-12-kill-plan.json'),'TIDE_LOADED_OUTPUT':str(root/'capacity-12-kill')},
                       stdout=log,stderr=subprocess.STDOUT,timeout=560)
        save(root/'driver-exit.json',{'exit_code':process.returncode})
        # No success substitution: retain data even if a quality gate or parser fails.
        result=analyze_case(root/'capacity-12-kill')
        save(root/'summary.json',result)
        print(json.dumps({'driver_exit':process.returncode,'passed':result['passed'],'reasons':result['reasons']}),flush=True)
    finally:
        manifest(root)



def pilot_plans():
    rows=[]
    for name,window,fault,baseline,fraction in (
        ('pilot-mid-kill','mid','kill',False,.4),
        ('pilot-resume-control','resume','stop',True,.6),
        ('pilot-resume-stop','resume','stop',False,.6)):
        rows.append(dict(name=name,workers=6,enabled=True,window=window,fault=fault,
                         observe_commands=True,observe_pacing=True,
                         evaluation=dict(trial_id=name,sessions=10,position_fraction=fraction,baseline=baseline)))
    return rows



def evidence_failures(row):
    """Safety pause reasons, distinct from ordinary recovery/SLO outcomes."""
    reasons=[]
    if row.get('driver_exit')!=0:reasons.append('driver_exit')
    if row.get('analysis_error'):reasons.append('analysis_error')
    a=row.get('analysis') or {}
    if not a.get('resources',{}).get('valid',False):reasons.append('resource_evidence_invalid')
    hard={'status_observation_error','rpc_capture_budget','signal_count','signal_error','not_sigkill',
          'initial_distribution','process_topology','phases_not_all_executed','sampling_runtime_error',
          'warmup_reference','ready_contract','model_lifecycle','native_not_idle'}
    for reason in a.get('reasons',[]):
        if reason in hard or reason.startswith('phase_cleanup:') or reason.endswith((':measurement_counts',':unmeasured_result')):
            reasons.append(reason)
    return sorted(set(reasons))

def pilots(root, frozen, model):
    root.mkdir()
    # Copy the already verified binary/source identity. Do not rebuild between points.
    for name in ('source','bin','tools','references'):shutil.copytree(frozen/name,root/name)
    for name in ('input.pcm','identity.json'):shutil.copy2(frozen/name,root/name)
    extra=root/'offline-tools';extra.mkdir()
    for source in Path(__file__).parent.glob('*.py'):shutil.copy2(source,extra/source.name)
    plans=pilot_plans();save(root/'plans.json',plans);results=[]
    env=os.environ|{'TIDE_LOADED_PCM':str(root/'input.pcm'),'TIDE_SHERPA_MODEL_DIR':str(model),
                    'TIDE_SHERPA_WORKER_BIN':str(root/'bin/worker')}
    try:
        for plan in plans:
            name=plan['name'];save(root/(name+'-plan.json'),plan)
            print('running '+name,flush=True)
            with (root/(name+'.log')).open('w') as log:
                process=subprocess.run([str(root/'bin/driver'),'-test.run=^TestRealLoadedFailover$','-test.v','-test.timeout=9m'],
                        env=env|{'TIDE_LOADED_PLAN':str(root/(name+'-plan.json')),'TIDE_LOADED_OUTPUT':str(root/name)},
                        stdout=log,stderr=subprocess.STDOUT,timeout=560)
            row={'name':name,'driver_exit':process.returncode}
            try:
                row['analysis']=analyze_case(root/name)
                row['stages']=stage_analysis(root/name)
            except Exception as error:
                row['analysis_error']=repr(error)
            results.append(row);save(root/'summary.json',results)
            print(json.dumps({'name':name,'exit':process.returncode,'passed':row.get('analysis',{}).get('passed'),
                              'reasons':row.get('analysis',{}).get('reasons'),'analysis_error':row.get('analysis_error')}),flush=True)
            invalid=evidence_failures(row)
            if invalid:
                save(root/'stop.json',{'reason':'infrastructure or evidence failure; no replacement','evidence_failures':invalid,'name':name,
                                      'not_started':[p['name'] for p in plans[len(results):]]})
                break
        else:save(root/'stop.json',{'reason':'fixed three-pilot schedule finished; ordinary quality failures retained'})
    finally:manifest(root)

def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--output',type=Path,required=True);p.add_argument('--model-dir',type=Path,required=True)
    p.add_argument('--frozen-root',type=Path,help='Reuse a verified build for three fixed fixture pilots; no formal samples')
    a=p.parse_args()
    if a.frozen_root:pilots(a.output.resolve(),a.frozen_root.resolve(),a.model_dir.resolve())
    else:preflight(a.output.resolve(),a.model_dir.resolve())


if __name__=='__main__':main()
