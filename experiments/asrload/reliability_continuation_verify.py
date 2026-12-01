"""Offline verification of explicit missing-control continuation receipts."""
import importlib.util
import json
from pathlib import Path
import types


def load(p):return json.loads(p.read_text())


def injected(signals,fault):
    events=[s for s in signals or [] if s['name'] in ('KILL','STOP')]
    return len(events)==1 and events[0]['name']==fault.upper() and not events[0].get('error') and not events[0].get('fallback')


def injection_status(signals,fault):
    if signals is None:return 'unknown'
    if signals==[]:return 'not_injected'
    return 'verified' if injected(signals,fault) else 'unverified'


def verify_special(root,moved,record,receipt,sha):
    from loaded_failover import analyze_case
    from evaluation_analysis import stage_analysis
    import reliability_report,loaded_failover
    if receipt['verification_mode']=='uncertain_attempt_raw_hash_only':
        if record['evidence_valid'] or not record.get('outcome_uncertain'):raise ValueError('uncertain receipt claims valid measurement')
        return
    if receipt['verification_mode']!='valid_fault_unavailable_control':raise ValueError('unknown special verification')
    trial=next(t for t in load(root/'schedule.json')['trials'] if t['id']==record['id'])
    path=moved/(record['id']+'-fault');a=load(path/'assessment.json')
    if analyze_case(path)!=a['analysis'] or stage_analysis(path)!=a['stages']:raise ValueError('fault-only raw recomputation mismatch')
    for script in (root/'controller').glob('*/reliability_continue.py'):
        identity=load(script.parent/'identity.json')
        if sha(script)!=identity['controller_sha256']:raise ValueError('controller source changed')
        spec=importlib.util.spec_from_file_location('checked_continuation_normalizer',script);module=importlib.util.module_from_spec(spec);spec.loader.exec_module(module)
        f=types.SimpleNamespace(loaded=loaded_failover,report=reliability_report)
        if module.fault_only(moved,trial,a,record['control_original_state'],f)==record:return
    raise ValueError('no frozen controller reproduces missing-control record')
