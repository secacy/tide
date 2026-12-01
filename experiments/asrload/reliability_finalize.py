"""Wait for a frozen batch, relocate its evidence and prepare a reproducible report.

This tool never starts models, repeats faults, changes gates or overwrites the
measurement runner's files. A paused/partial batch remains explicitly partial.
"""
import argparse
from collections import Counter
import importlib.util
import json
import math
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import tarfile
import time

# Every original recomputation import resolves to the measurement snapshot.
# The new review module is loaded separately and retains its own hash.
if __name__=='__main__' and len(sys.argv)>1 and sys.argv[1]=='recompute':
    root_index=sys.argv.index('--root')+1
    sys.path.insert(0,str(Path(sys.argv[root_index]).resolve()/'tools'))

from run import save,sha
from failover_reliability import fingerprint
from reliability_report import interval_distribution
from analyze import quantiles


def load(path):return json.loads(path.read_text())

def checked_path(root,name):
    path=root/name
    if not path.resolve().is_relative_to(root.resolve()):raise ValueError('manifest escapes root')
    return path


def schedule_target(root,schedule):
    """Accept the original 400, or the explicitly authorized deterministic 160."""
    submitted=schedule
    reserve=load(root/'reserve.json') if (root/'reserve.json').exists() else None
    if reserve:
        if (reserve.get('authorized_extra_trials'),reserve.get('target_actual_faults'))!=(1,160):raise ValueError('unapproved reserve count')
        schedule=load(checked_path(root,reserve['base_schedule']))
        if fingerprint(schedule)!=reserve['base_sha256']:raise ValueError('reserve base drift')
    strata={(f,w) for f in ('kill','stop') for w in ('mid','boundary','end','resume')}
    rescope=root/'rescope.json'
    if not rescope.exists():
        total,each=400,50
    else:
        note=load(rescope)
        if (note.get('authorized_total'),note.get('per_stratum'))!=(160,20):raise ValueError('unapproved rescope')
        original=load(checked_path(root,note['original_schedule']))
        if fingerprint(original)!=note['original_schedule_sha256']:raise ValueError('original schedule drift')
        if len(original['trials'])!=400 or Counter((t['fault'],t['window']) for t in original['trials'])!={k:50 for k in strata}:
            raise ValueError('original 400 strata changed')
        counts=Counter();expected=[];order={}
        for i,t in enumerate(original['trials']):
            key=(t['fault'],t['window'])
            if counts[key]<20:expected.append(t);order[t['id']]=i;counts[key]+=1
        if schedule!=dict(original,trials=expected,source_order=order) or fingerprint(schedule)!=note['new_schedule_sha256']:
            raise ValueError('rescope is not the outcome-independent original-order subset')
        total,each=160,20
    if len(schedule['trials'])!=total or Counter((r['fault'],r['window']) for r in schedule['trials'])!={k:each for k in strata}:
        raise ValueError('fixed balanced strata changed')
    if reserve:
        old=next(t for t in schedule['trials'] if t['id']==reserve['failed_id'])
        ids={t['id'] for t in schedule['trials']}
        candidate=next(t for t in original['trials'] if (t['fault'],t['window'])==(old['fault'],old['window']) and t['id'] not in ids)
        trial=dict(candidate,id=old['fault']+'-'+old['window']+'-reserve-001')
        expected=dict(schedule,trials=[*schedule['trials'],trial],source_order=dict(schedule['source_order']))
        expected['source_order'][trial['id']]=original['trials'].index(candidate)
        if submitted!=expected or fingerprint(submitted)!=reserve['new_sha256'] or reserve['reserve_id']!=trial['id'] or reserve['candidate_original_id']!=candidate['id']:
            raise ValueError('reserve plan is not the preregistered deterministic extension')
    return total,each


def verify_raw(root):
    """Check frozen identity and every recorded measurement-file digest."""
    root=root.resolve();identity=load(root/'identity.json')
    for name,digest in load(root/'manifest.json').items():
        if sha(checked_path(root,name))!=digest:raise ValueError('measurement file changed: '+name)
    for key,folder in (('source_sha256','source'),('tools_sha256','tools'),('binaries','bin')):
        for name,digest in identity[key].items():
            if sha(checked_path(root,folder+'/'+name))!=digest:raise ValueError('frozen identity changed: '+name)
    if sha(root/'input.pcm')!=identity['input_sha256']:raise ValueError('input changed')
    schedule=load(root/'schedule.json')
    if fingerprint(schedule)!=load(root/'conditions.json')['plan_sha256']:raise ValueError('schedule changed')
    schedule_target(root,schedule)
    ledger=load(root/'attempts.json') if (root/'attempts.json').exists() else []
    if len({r['name'] for r in ledger})!=len(ledger):raise ValueError('repeated attempted point')
    if (root/'stop.json').exists() and load(root/'stop.json').get('formal_complete',False):
        expected={t['id']+suffix for t in schedule['trials'] for suffix in ('-fault','-control')}
        if {r['name'] for r in ledger}!=expected or any(r['state']!='finished' for r in ledger):raise ValueError('completed batch attempt ledger incomplete')
    return dict(measurement_hashes=True,frozen_identity=True,attempted_points=len(ledger))


def load_review(path):
    spec=importlib.util.spec_from_file_location('tide_restored_update_review',path)
    module=importlib.util.module_from_spec(spec);spec.loader.exec_module(module)
    return module.review


def safe_intervals(rows,key):
    values=[r[key] for r in rows if key in r and r[key][1] is not None]
    return interval_distribution(values)


def group_summary(rows):
    """Retain failure/no-text/censoring counts beside conditional time quantiles."""
    sessions=[s for r in rows for s in r['user_updates']]
    stages=[s for r in rows for s in r['record']['sessions']]
    fractions=[]
    for session in stages:
        s=session['stages'];bounds=s.get('detection_seconds_interval')
        keys=('detection_to_selection_seconds','selection_to_ready_seconds','ready_to_caught_seconds')
        if bounds is not None and all(k in s for k in keys):
            rest=sum(s[k] for k in keys)
            if all(v+rest>0 for v in bounds):fractions.append([v/(v+rest) for v in bounds])
    phase={key:quantiles([s['stages'][key] for s in stages if key in s['stages']]) for key in (
        'detection_to_selection_seconds','selection_to_ready_seconds','ready_to_caught_seconds')}
    def updates(own):
        return dict(count=len(own),statuses=dict(Counter(s['status'] for s in own)),
                    origin_ambiguous=sum(s.get('origin_ambiguous',False) for s in own),
                    natural_span_statuses=dict(Counter(s.get('natural_content_span_status','not_applicable') for s in own)),
                    fault_to_restored=safe_intervals(own,'fault_to_restored_update_seconds_interval'),
                    prefault_to_restored=safe_intervals(own,'prefault_to_restored_update_seconds_interval'),
                    matched_natural_span=safe_intervals(own,'natural_content_span_seconds_interval'),
                    completed_tail_seconds=quantiles([s['completion_tail_seconds'] for s in own if s.get('completion_tail_seconds') is not None]))
    phase_counts={}
    for row in rows:
        for name,value in row.get('phase_outcomes',{}).items():
            counts=phase_counts.setdefault(name,dict(total=0,completed=0))
            for key in counts:counts[key]+=value[key]
    health={}
    for group in ('target_existing','other_workers'):
        health[group]={}
        for window in ('first_5_seconds','recovery_upper_bound'):
            health[group][window]={}
            for mode in ('fault','control'):
                all_samples=[s for r in rows for s in r.get('healthy_samples',{}).get(mode,{}).get(group,{}).get(window,[])]
                health[group][window][mode]={key:quantiles([s[key] for s in all_samples]) for key in ('latency_ns','queue_ns','execution_ns')}
    return dict(nodes=len(rows),phase_outcomes=phase_counts,stages_seconds=phase,detection_fraction=interval_distribution(fractions),user_updates=updates(sessions),
                successful_session_updates=updates([s for r in rows for s in r['user_updates'] if next(a['success'] for a in r['record']['sessions'] if a['variant']==s['variant'])]),
                failed_session_updates=updates([s for r in rows for s in r['user_updates'] if not next(a['success'] for a in r['record']['sessions'] if a['variant']==s['variant'])]),
                detection_reasons=dict(Counter(reason for r in rows for reason in r['detection_reasons'])),
                fault_quality_passes=sum(not r['record']['quality_reasons'] and r['record']['window_matched'] for r in rows),
                control_quality_passes=sum(not r['record']['control_reasons'] and r['record']['window_matched'] for r in rows),
                fault_reason_counts=dict(Counter(reason for r in rows for reason in r['record']['quality_reasons'])),
                control_reason_counts=dict(Counter(reason for r in rows for reason in r['record']['control_reasons'])),
                healthy_unavailable=dict(Counter(r['healthy_unavailable'] for r in rows if r.get('healthy_unavailable'))),
                pooled_local_healthy_ns=health,
                scope='local results pooled descriptively; they are correlated within nodes, not independent faults; recovery intervals retain measurement and attribution bounds')


def checked_prefix(path,records,review_sha):
    if path is None:return []
    note=load(path)
    rows_path=path.parent/note['rows_file']
    if not rows_path.resolve().is_relative_to(path.parent.resolve()) or sha(rows_path)!=note['rows_sha256'] or note['review_sha256']!=review_sha:
        raise ValueError('prefix identity changed')
    rows=[json.loads(line) for line in rows_path.read_text().splitlines()]
    if len(rows)!=note['count'] or len(rows)>len(records):raise ValueError('prefix count mismatch')
    for row,record in zip(rows,records):
        if row['id']!=record['id'] or row['record']!=record:raise ValueError('prefix record mismatch')
    return rows


def recompute(root,review_path,output,reuse_sealed=False,prefix_path=None):
    """Run this from the measurement-tools process, not a mutable repository."""
    from reliability_suite import extract,verify_pair
    from evaluation_analysis import healthy_command_samples
    from reliability_report import summarize
    root=root.resolve();output.mkdir();verification=verify_raw(root)
    review=load_review(review_path);records=load(root/'observations.json') if (root/'observations.json').exists() else []
    prefix=checked_prefix(prefix_path,records,sha(review_path))
    schedule=load(root/'schedule.json');post_rows=[];actual_injections=[]
    from reliability_continuation_verify import verify_special,injected,injection_status
    for index,record in enumerate(records):
        receipt=load(root/'pairs'/(record['id']+'.json'))
        if receipt['record']!=record:raise ValueError('index/observation mismatch')
        archive=checked_path(root,receipt['archive']['archive'])
        if sha(archive)!=receipt['archive']['sha256'] or archive.stat().st_size!=receipt['archive']['bytes']:raise ValueError('pair archive changed')
        with tempfile.TemporaryDirectory(prefix='tide-final-recompute-') as directory:
            moved=Path(directory).resolve();extract(archive,moved)
            for name in ('input.pcm','schedule.json'):shutil.copy2(root/name,moved/name)
            shutil.copytree(root/'references',moved/'references')
            special=receipt.get('verification_mode')
            member_manifest='partial-pair-manifest.json' if special else 'pair-manifest.json'
            for name,digest in load(moved/member_manifest).items():
                if sha(checked_path(moved,name))!=digest:raise ValueError('raw pair member changed')
            if reuse_sealed:
                if receipt['archive'].get('moved_recomputation') is not True:raise ValueError('unverified sealed receipt')
            elif special:verify_special(root,moved,record,receipt,sha)
            else:verify_pair(moved,record)
            def original(name):
                p=moved/(record['id']+'-'+name)
                return {key:load(p/key) for key in ('signals.json','phases.json','gateway/bindings.json','gateway/rpc.json','gateway/evaluation-events.json','run.json','assessment.json') if (p/key).exists()}
            fault,control=original('fault'),original('control')
            actual_injections.append(dict(id=record['id'],fault=record['fault'],window=record['window'],injected=injected(fault.get('signals.json'),record['fault']),status=injection_status(fault.get('signals.json'),record['fault'])))
            if index<len(prefix):
                row=prefix[index]
            else:
                users=[review(fault,control if record.get('control_evidence_valid',True) else None,v) for v in (0,6)] if record['evidence_valid'] else [dict(variant=v,status='measurement_invalid',completed=False) for v in (0,6)]
                row=dict(id=record['id'],record=record,user_updates=users,
                         detection_reasons=[e.get('reason','unknown') for e in fault.get('gateway/evaluation-events.json',{}).get('events') or [] if e['kind']=='replay.detected'])
                row['phase_outcomes']={}
                for mode,files in (('fault',fault),('control',control)):
                    for phase in files.get('assessment.json',{}).get('analysis',{}).get('phases',[]):
                        row['phase_outcomes'][mode+'/'+phase['name']]=dict(total=len(phase['cases']),completed=sum(c['completed'] for c in phase['cases']))
                comparison=record.get('healthy_comparison')
                if comparison and not reuse_sealed:
                    targets=set(comparison['target_workers']);duration=comparison['recovery_window_seconds'];samples={}
                    signal=next(s for s in fault['signals.json'] if s['name'] in ('KILL','STOP'))
                    for mode,at in (('fault',signal['end_ns']),('control',control['run.json']['evaluation_marker_ns'])):
                        values=healthy_command_samples(moved/(record['id']+'-'+mode));groups={}
                        for group,workers in (('target_existing',targets),('other_workers',set(range(6))-targets-{0})):
                            groups[group]={}
                            for window,seconds in (('first_5_seconds',5.),('recovery_upper_bound',duration)):
                                groups[group][window]=[s for s in values if s['worker'] in workers and at<=s['arrival_ns']<=at+seconds*1e9] if seconds is not None else []
                        samples[mode]=groups
                    row['healthy_samples']=samples
                elif comparison:row['healthy_pool_status']='reuse complete per-node paired local statistics; no pooled recomputation'
                else:row['healthy_unavailable']=record.get('healthy_comparison_unavailable','target identity unavailable')
            if reuse_sealed:
                row.pop('healthy_samples',None)
                row['healthy_pool_status']='per-node paired local P95/P99 retained; pooled sample recomputation omitted'
            post_rows.append(row)
        with (output/'review.jsonl').open('a') as f:f.write(json.dumps(row,ensure_ascii=False,allow_nan=False)+'\n')
        save(output/'progress.json',dict(recomputed=index+1,planned=len(records)))
    stored=load(root/'summary.json');continuation=stored.pop('continuation_disclosure',None)
    expected=summarize(schedule,records,confidence=continuation is None)
    if expected!=stored:raise ValueError('original aggregate does not recompute')
    signal_counts=Counter((r['fault'],r['window']) for r in actual_injections if r['injected'])
    total,each=schedule_target(root,schedule)
    slots=len(schedule['trials'])
    signals_complete=len(records)==slots and signal_counts=={(f,w):each for f in ('kill','stop') for w in ('mid','boundary','end','resume')}
    actual_ids={r['id'] for r in actual_injections if r['injected']}
    if (root/'reserve.json').exists():
        reserve=load(root/'reserve.json')
        if reserve['failed_id'] in actual_ids:raise ValueError('reserve source unexpectedly injected')
    actual_schedule=dict(schedule,trials=[t for t in schedule['trials'] if t['id'] in actual_ids])
    actual_summary=summarize(actual_schedule,[r for r in records if r['id'] in actual_ids],confidence=True)
    actual_rows=[r for r in post_rows if r['id'] in actual_ids]
    groups={'all':group_summary(actual_rows)}
    for fault in ('kill','stop'):
        groups[fault]=group_summary([r for r in actual_rows if r['record']['fault']==fault])
        for window in ('mid','boundary','end','resume'):groups[fault+'/'+window]=group_summary([r for r in actual_rows if (r['record']['fault'],r['record']['window'])==(fault,window)])
    result=dict(complete=expected['complete'] and signals_complete,target_actual_faults=total,actual_injections_complete=signals_complete,actual_injections=actual_injections,actual_summary=actual_summary,non_injected_attempts=[r['id'] for r in actual_injections if r['status']=='not_injected'],unknown_injection_attempts=[r['id'] for r in actual_injections if r['status'] in ('unknown','unverified')],control_evidence_missing=[r['id'] for r in records if r.get('control_evidence_valid') is False],nodes=len(records),verification=verification,groups=groups,
                measurement_summary_sha256=sha(root/'summary.json'),review_source_sha256=sha(review_path))
    result['closeout_method']=dict(reuse_sealed=reuse_sealed,prefix_rows_reused=len(prefix),new_metric_rows_computed=len(records)-len(prefix))
    save(output/'summary.json',result);save(output/'verification.json',dict(verification,archived_pairs_recomputed=0 if reuse_sealed else len(records),sealed_receipts_and_member_hashes_verified=len(records),prefix_rows_reused=len(prefix),original_aggregate_recomputed=True,new_model_runs=0))
    return result


def interval_text(value,digits=3):
    if value is None:return 'N/A'
    return f'{value[0]:.{digits}f}～{value[1]:.{digits}f}'


def outcome_coverage(group):
    """Observed success bounds, keeping invalid outcomes unresolved, not failed."""
    total=group['executed'];unknown=group['invalid'];valid=total-unknown
    if not 0<=group['node_successes']<=valid:raise ValueError('invalid outcome denominator')
    return dict(confirmed_injections=total,valid_nodes=valid,unresolved_nodes=unknown,
        node_observed_bounds=[group['node_successes']/total,(group['node_successes']+unknown)/total] if total else None,
        session_observed_bounds=[group['session_successes']/(2*total),(group['session_successes']+2*unknown)/(2*total)] if total else None)


def render(original,post,soak,stop,raw_path):
    complete=original['complete'] and post['complete'] and (stop.get('formal_complete',False) or post.get('actual_injections_complete',False))
    attempt_counts=original['groups']['all']
    original=post.get('actual_summary',original)
    all_=original['groups']['all'];coverage=outcome_coverage(all_);long_ok=soak['passed'] and soak['common_ready_to_eof_seconds']>=1800
    lines=['# Worker 故障迁移可靠性与服务质量评估', '',
      '批次：2026-11-30 启动；状态：'+('固定故障计划和离线复算完成。' if complete else '未完成，保留已执行/暂停结果。'),'',
      '范围：单台主机、六个真实 ASR 模型进程（每模型两个流名额、两个线程）、10 路实时输入；固定源角色，每次新拓扑。按20秒独立段恢复；Gateway 自身故障不在本轮范围。识别一致性是相对固定模型参考，不是医学识别准确率。','',
      '## 1. 故障恢复是否可靠', '',
      f"已确认并分析 {all_['executed']}/{post.get('target_actual_faults',all_['planned'])} 个目标独立节点故障；有效测量 {coverage['valid_nodes']}，结果未决 {coverage['unresolved_nodes']}。有效测量中的节点恢复 {all_['node_successes']}/{coverage['valid_nodes']}，会话恢复 {all_['session_successes']}/{all_['sessions']}。仅对有效测量计算的条件节点 Wilson 95% 区间：{interval_text(all_['node_wilson95'])}；条件会话独立节点簇区间：{interval_text(all_.get('session_confidence95'))}。采集失效不保证随机缺失，不能将这些条件区间外推为全部注入或生产可靠性。",'',
      f"全部已确认注入的观测成功比例界：节点 {interval_text(coverage['node_observed_bounds'])}，会话 {interval_text(coverage['session_observed_bounds'])}。下界仅计已证实成功，上界允许测量未决者全部成功；这是有限样本的缺失结果界，不是统计置信区间。已证实恢复失败仍在分母，不将同次故障的两场视为独立试验。",'',
      '|故障/窗口|执行/计划|节点恢复|双场追赶P50区间(s)|P95区间(s)|',
      '|---|---:|---:|---:|---:|']
    for key,g in original['groups'].items():
        if '/' not in key:continue
        q=g['conditional_node_timings']['caught_seconds_interval']
        lines.append(f"|{key}|{g['executed']}/{post.get('target_actual_faults',g['planned']*8)//8}|{g['node_successes']}|{interval_text(q['p50'])}|{interval_text(q['p95'])}|")
    if all_['quality_passes']<all_['executed']:lines.insert(4,'结论：功能恢复与服务质量分开判定；本轮存在未达标配对，不能宣称SLO稳定达标。')
    lines+=['','节点成功要求两场均完成、结果/锚点/seq匹配参考、客户端整场确认成功且确认追赶；不是只看RPC正常返回。']
    lines+=['',f"尝试审计：{attempt_counts['executed']}/{attempt_counts['planned']}个计划点全部保留；未实际注入的ID：{post.get('non_injected_attempts',[])}。上方节点成功率分母只包含原始信号证实的实际故障，已注入但恢复失败的样本仍计入分母。未注入的采集失效单独披露，不算Worker恢复失败，也不删除其原值。"]
    lines+=['',f"实际注入目标：{post.get('target_actual_faults',attempt_counts['planned'])}；已证实：{all_['executed']}。注入未知/未验证ID：{post.get('unknown_injection_attempts',[])}；缺失信号文件与空信号数组分别处理，不把退出中断的未知记录当作已证明未注入。未满足目标仍标未完成，不因跑完计划点而宣告达标。"]
    lines+=['','时间为成功且命中窗口节点的条件分位数；区间反映采样边界，不是P95的统计置信区间。失败、缺失、无效与窗口未命中另列于summary，未执行不算成功。','',
      '## 2. STOP 恢复慢在哪里','',
      '|阶段|样本数|P50(s)|P95(s)|','|---|---:|---:|---:|']
    g=original['groups']['stop'];d=g['conditional_node_timings']['detection_seconds_interval']
    lines.append(f"|故障→首次检测（节点）|{d['count']}|{interval_text(d['p50'])}|{interval_text(d['p95'])}|")
    for name,q in post['groups']['stop']['stages_seconds'].items():
        lines.append(f"|{name}（会话）|{q['count']}|{q['p50'] if q['p50'] is not None else 'N/A'}|{q['p95'] if q['p95'] is not None else 'N/A'}|")
    fraction=post['groups']['stop']['detection_fraction']
    lines+=['',f"同场检测占故障至追赶时长的中位数区间：{interval_text(fraction['p50'])}（0～1比例，{fraction['count']}场）；根据每场时间边界计算，不用阶段P95相除。"]
    lines+=['','阶段差只在同一Gateway时钟内计算，故障关联保留父进程采样括号；不相减不同阶段P95。3秒Fence预算未修改，检测原因见post-summary。','',
      '## 3. 用户实际多久看不到更新','']
    u=post['groups']['all']['user_updates']
    lines+=[f"全部受影响会话的状态：`{json.dumps(u['statuses'],ensure_ascii=False)}`。来源不唯一的更新 {u['origin_ambiguous']} 场，保留区间或右删失。",'',
      f"故障→替代RPC新增有效更新：P50 {interval_text(u['fault_to_restored']['p50'])}s；P95 {interval_text(u['fault_to_restored']['p95'])}s。",'',
      f"故障前最后更新→恢复更新：P50 {interval_text(u['prefault_to_restored']['p50'])}s；P95 {interval_text(u['prefault_to_restored']['p95'])}s。匹配对照相同内容自然跨度P95 {interval_text(u['matched_natural_span']['p95'])}s。",'',
      f"缺失对照：`{json.dumps(post.get('control_evidence_missing',[]),ensure_ascii=False)}`，不重跑替换；其恢复结果单独保留，匹配健康代价不填造。",'',
      '故障后的在途原Worker结果不自动算恢复。文字不变的final不算新增文字；收尾无新文字、失败无恢复文字、来源歧义分别保留，最终完成等待另计。成功/失败会话分开统计；长静音来自独立无故障组，不伪造静音故障样本。','',
      '## 4. 无故障及静音会不会误迁移','',
      f"连续组通过={long_ok}：共同活动 {soak['common_ready_to_eof_seconds']:.3f}s，累计 {soak['initial_rpc_session_hours']:.6f} 会话小时，每场360秒静音；观察迁移 {soak['unexpected_migrations']} 次。Fence P95/P99={soak['fence_wait_seconds']['p95']*1000:.3f}/{soak['fence_wait_seconds']['p99']*1000:.3f}ms。",'',
      '零事件只表示这次观察未发生，不承诺生产误迁移概率为零。资源首/末/峰值、采样和释放见独立长时报告；不从RSS单独推断无泄漏。','',
      '## 5. 健康会话付出了什么代价','',
      f"故障点全部判据通过 {post['groups']['all']['fault_quality_passes']}/{post['groups']['all']['nodes']}，对照点 {post['groups']['all']['control_quality_passes']}/{post['groups']['all']['nodes']}；配对两点均通过 {all_['quality_passes']}/{all_['executed']}。恢复成功不等于服务质量达标。",'',
      '|位置（故障后5秒）|指标|逐节点局部P95差：中位/最大(ms)|局部P99差：中位/最大(ms)|配对节点数|','|---|---|---:|---:|---:|']
    h=all_['paired_local_healthy']
    for name in ('target_existing','other_workers'):
        for metric in ('latency_ns','queue_ns','execution_ns'):
            a,b=(h[name]['first_5_seconds'][metric+'_'+q+'_paired_delta_ns'] for q in ('p95','p99'))
            def qfmt(q):return 'N/A' if not q['count'] else f"{q['p50']/1e6:.3f}/{q['max']/1e6:.3f}"
            lines.append(f"|{name}|{metric}|{qfmt(a)}|{qfmt(b)}|{a['count']}/{b['count']}|")
    lines+=['','采用完整逐节点匹配对照中已验收的局部P95/P99差（故障减对照），并列出差值的节点中位数和最坏值；原值保留各节点双方绝对分位数及恢复窗口。收口不再额外计算跨结果池化分位数。对照自身长尾可产生负差，不能据此称迁移降低延迟；服务质量失败不改判通过。','',
      '## 6. 失败是否明确、资源能否释放','',
      '可控真实WS/TCP已覆盖：无容量期限、追赶目标再次故障、音频预算耗尽及重放不一致。公开failed消息由唯一writer有界发送，客户端按固定错误码终止；验证健康会话继续、结果前缀和实际名额复用。真实12/12代表场中一次KILL影响两场，均明确migration_exhausted、没有替代RPC；十场健康与十场probe完成。该代表场不计入固定故障批次。', '',
      f"正式场及后续实际复用probe：`{json.dumps(post['groups']['all']['phase_outcomes'],ensure_ascii=False)}`。",'',
      f"固定批次无效测量 {all_['invalid']}，窗口未能证明匹配 {all_['window_mismatches']}（包括测量无效）。失败分类：`{json.dumps(all_['failure_codes'],ensure_ascii=False)}`。原生/逻辑清理由每点固定验收，不用无限重建掩盖清理失败。",'',
      '## 原值与复算','',f'完整本地证据：`{raw_path}`。大体积原值与程序独立保存，Git提交索引、摘要、工具和报告。', '',
      '在证据目录运行 `PYTHONDONTWRITEBYTECODE=1 python3 post-tools/reliability_finalize.py recompute --root . --review post-tools/reliability_user_updates.py --output /新空目录`；它只读原值、重算每对及汇总，不启动模型。原采集工具、后处理工具及其摘要分别保存，未混合模型/采集版本。', '',
      '本轮没有通过缩短期限、抬高SLO或补换失败样本追求全过。未完成项仍以计划缺失和暂停原因披露。','']
    return '\n'.join(lines)


def await_seal(root,poll=30):
    """Wait on current work only; never resume/restart a paused batch."""
    while True:
        stop=root/'stop.json';manifest=root/'manifest.json'
        if stop.exists() and manifest.exists():
            try:return load(stop),load(manifest)
            except json.JSONDecodeError:pass # Original runner's final write may still be in progress.
        time.sleep(poll)


def append_if_unchanged(path,expected,text):
    if sha(path)!=expected:return False
    with path.open('a') as f:f.write(text)
    return True


def prior_evidence(repo):
    verified={}
    for name in ('reliability-soak-1820s-2026-11-30','reliability-full-capacity-2026-11-30'):
        directory=repo/'docs/experiments/results'/name
        identity=load(directory/'archive.json')
        if sha(directory/'collection.tar.xz')!=identity['sha256']:raise ValueError('prior archive drift: '+name)
        with tarfile.open(directory/'collection.tar.xz') as archive:
            original=json.load(archive.extractfile('collection/summary.json'))
        if original!=load(directory/'summary.json') or not original['passed']:raise ValueError('prior sidecar/result changed: '+name)
        result=load(directory/'verification.json')
        if not(result.get('recomputation') or result.get('moved_recomputation')):raise ValueError('prior archive unverified')
        verified[name]=identity['sha256']
    return verified


def write_report(repo,raw,post,job,guards):
    total,_=schedule_target(raw,load(raw/'schedule.json'))
    report_name=f'reliability-fixed{total}-2026-11-30'
    out=repo/'docs/experiments/results'/report_name;out.mkdir()
    components=prior_evidence(repo)
    original=load(raw/'summary.json');stop=load(raw/'stop.json')
    soak=load(repo/'docs/experiments/results/reliability-soak-1820s-2026-11-30/summary.json')
    relative=str(raw.relative_to(repo))
    if post.get('control_evidence_missing'):
        original['control_evidence_missing']=post['control_evidence_missing']
    (out/'README.md').write_text(render(original,post,soak,stop,relative))
    if (raw/'rescope.json').exists():
        shutil.copy2(raw/'rescope.json',out/'rescope.json')
        with (out/'README.md').open('a') as file:
            file.write('\n用户授权将400次调整为160次（8组各20次）；按原随机顺序每组取前20次，全部已尝试样本均保留，包括失败和缺失对照。每组20次的P95/P99仅为探索性样本分位数，不能作为稳定尾延迟保证。原计划及变更摘要保存在原值目录的history与rescope.json。\n')
    if (raw/'reserve.json').exists():
        shutil.copy2(raw/'reserve.json',out/'reserve.json')
        with (out/'README.md').open('a') as file:file.write('\n用户另授权一个新ID备用试验，以补足注入前采集失效留下的缺口。原160点全部保留，加一个新点共161个计划点；备用位置独立预登记，失败旧点不重跑。实际故障必须以信号核验八组各20次，不以161个计划点冒充故障数。\n')
    if (raw/'interruption.json').exists():shutil.copy2(raw/'interruption.json',out/'interruption.json')
    for name in ('identity.json','conditions.json','schedule.json','summary.json','stop.json'):
        shutil.copy2(raw/name,out/name)
    for name in ('summary.json','verification.json'):shutil.copy2(raw/'post-output'/name,out/('post-'+name))
    indices=[]
    for p in sorted((raw/'pairs').glob('*.json')):
        row=load(p);indices.append(dict(id=row['record']['id'],archive=row['archive']))
    save(out/'pair-index.json',indices)
    save(out/'provenance.json',dict(raw_directory=relative,measurement_manifest_sha256=sha(raw/'manifest.json'),
         post_tools_sha256=load(job/'job.json')['tools_sha256'],prior_archive_sha256=components,new_model_runs_in_postprocessing=0,
         interpretation='observed fixed conditions; separate long no-injection build/config; no pooling of versions or replacement of failed trials'))
    all_=post.get('actual_summary',original)['groups']['all'];complete=original['complete'] and post['complete'] and (stop.get('formal_complete',False) or post.get('actual_injections_complete',False))
    line=(f"\n\n2026-11-30启动固定可靠性批次{'完成' if complete else '未完成'}：已确认独立节点故障{all_['executed']}/目标{post.get('target_actual_faults',all_['planned'])}，恢复{all_['node_successes']}，配对服务质量全部判据通过{all_['quality_passes']}/{all_['executed']}；原值逐对搬移复算及最终独立复算见[统一报告](experiments/results/{report_name}/README.md)。失败和未执行均保留，未达标不改为通过。\n")
    docs_ok=append_if_unchanged(repo/'docs/MILESTONES.md',guards['docs/MILESTONES.md'],line)
    worklog='docs/worklog/2026-11-30-failover-reliability-design.md'
    logline=line.replace('(experiments/results/','(../experiments/results/')
    work_ok=append_if_unchanged(repo/worklog,guards[worklog],logline)
    save(job/'report-state.json',dict(report_directory=str(out),complete=complete,milestones_updated=docs_ok,worklog_updated=work_ok))
    if not(docs_ok and work_ok):return dict(report_ready=True,git_committed=False,reason='documentation changed; append review required')
    # Commit only generated evidence/index/report and the two guarded appends.
    # A pre-existing staged change belongs to the user and must not be committed.
    clean=subprocess.run(['git','diff','--cached','--quiet'],cwd=repo).returncode==0
    if not clean:return dict(report_ready=True,git_committed=False,reason='user index contains staged changes')
    paths=[str(out.relative_to(repo)),'docs/MILESTONES.md',worklog]
    subprocess.run(['git','add','--',*paths],cwd=repo,check=True)
    names=subprocess.check_output(['git','diff','--cached','--name-only'],cwd=repo,text=True).splitlines()
    if any(n not in paths[1:] and not n.startswith(paths[0]+'/') for n in names):raise ValueError('unexpected staged file; do not commit')
    subprocess.run(['git','diff','--cached','--check'],cwd=repo,check=True)
    subprocess.run(['git','commit','-m','docs: report fixed fault reliability assessment'],cwd=repo,check=True)
    return dict(report_ready=True,git_committed=True,commit=subprocess.check_output(['git','rev-parse','HEAD'],cwd=repo,text=True).strip())


def wait_and_finalize(source,repo,raw,job):
    """The already-running collector owns completion; this only follows its seal."""
    stop,_=await_seal(source)
    schedule=load(source/'schedule.json');schedule_target(source,schedule)
    if not (stop.get('formal_complete',False) or stop.get('reason')=='scheduled slots processed; injection count and missing comparisons require final audit' and stop.get('slots')==len(schedule['trials'])):
        save(job/'status.json',dict(state='measurement_paused',reason=stop,remaining_work='inspect original failure; no automatic rerun or replacement'));return
    config=load(job/'job.json')
    for name,digest in config['tools_sha256'].items():
        if sha(job/'tools'/name)!=digest:raise ValueError('post-tool identity drift')
    # Model-free tests execute only after all formal points have ended.
    with (job/'tests.log').open('w') as log:
        p=subprocess.run([sys.executable,'-m','unittest','test_reliability_user_updates','test_reliability_finalize','test_reliability_continuation_verify'],cwd=job/'tools',stdout=log,stderr=subprocess.STDOUT)
    if p.returncode:raise ValueError('post-tool tests failed; measurements preserved')
    raw.parent.mkdir(parents=True,exist_ok=True)
    if raw.exists():raise ValueError('durable destination already exists; no overwrite')
    save(job/'status.json',dict(state='copying_sealed_measurements'))
    shutil.copytree(source,raw,ignore=shutil.ignore_patterns('__pycache__'))
    verify_raw(raw)
    shutil.copytree(job/'tools',raw/'post-tools',ignore=shutil.ignore_patterns('__pycache__'))
    # Preserve the setup failures separately; never count them as formal faults.
    preparation=raw/'preparations';preparation.mkdir()
    for i in (1,2,3):
        old=Path(f'/private/tmp/tide-reliability-soak-smoke-20261130-{i:02d}')
        if old.exists():
            dest=preparation/old.name;shutil.copytree(old,dest,ignore=shutil.ignore_patterns('__pycache__'))
            log=Path(str(old)+'.log')
            if log.exists():shutil.copy2(log,dest/'parent-execution.log')
    save(preparation/'manifest.json',{str(p.relative_to(preparation)):sha(p) for p in preparation.rglob('*') if p.is_file() and p.name!='manifest.json'})
    save(job/'status.json',dict(state='recomputing_relocated_evidence'))
    args=[sys.executable,str(raw/'post-tools/reliability_finalize.py'),'recompute','--root',str(raw),'--review',str(raw/'post-tools/reliability_user_updates.py'),'--output',str(raw/'post-output')]
    with (job/'recompute.log').open('w') as log:subprocess.run(args,stdout=log,stderr=subprocess.STDOUT,check=True,env=__import__('os').environ|{'PYTHONDONTWRITEBYTECODE':'1'})
    post=load(raw/'post-output/summary.json')
    result=write_report(repo,raw,post,job,config['documentation_guards'])
    save(job/'status.json',dict(state='reports_ready',**result,measurements_complete=post['complete'],assessment_complete=post['complete'] and result.get('git_committed',False)))


def prepare(source,repo,raw,job):
    job.mkdir();tools=job/'tools';tools.mkdir()
    for p in Path(__file__).parent.glob('*.py'):shutil.copy2(p,tools/p.name)
    guards={n:sha(repo/n) for n in ('docs/MILESTONES.md','docs/worklog/2026-11-30-failover-reliability-design.md')}
    save(job/'status.json',dict(state='waiting_for_frozen_batch',source=str(source),new_model_runs=0))
    save(job/'job.json',dict(source=str(source),repo=str(repo),raw=str(raw),tools_sha256={p.name:sha(p) for p in tools.glob('*.py')},documentation_guards=guards))
    __import__('os').execv(sys.executable,[sys.executable,'-u',str(tools/'reliability_finalize.py'),'wait','--job',str(job)])


def main():
    p=argparse.ArgumentParser(description=__doc__);sub=p.add_subparsers(dest='command',required=True)
    v=sub.add_parser('recompute');v.add_argument('--root',type=Path,required=True);v.add_argument('--review',type=Path,required=True);v.add_argument('--output',type=Path,required=True);v.add_argument('--reuse-sealed',action='store_true');v.add_argument('--prefix',type=Path)
    start=sub.add_parser('prepare');start.add_argument('--source',type=Path,required=True);start.add_argument('--repo',type=Path,required=True);start.add_argument('--raw',type=Path,required=True);start.add_argument('--job',type=Path,required=True)
    w=sub.add_parser('wait');w.add_argument('--job',type=Path,required=True)
    a=p.parse_args()
    if a.command=='recompute':recompute(a.root.resolve(),a.review.resolve(),a.output.resolve(),a.reuse_sealed,a.prefix)
    elif a.command=='prepare':prepare(a.source.resolve(),a.repo.resolve(),a.raw.resolve(),a.job.resolve())
    else:
        config=load(a.job/'job.json')
        try:wait_and_finalize(Path(config['source']),Path(config['repo']),Path(config['raw']),a.job.resolve())
        except BaseException as error:
            save(a.job/'status.json',dict(state='postprocessing_paused',error=repr(error),measurements_preserved=True));raise

if __name__=='__main__':main()
