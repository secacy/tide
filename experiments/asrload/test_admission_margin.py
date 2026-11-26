import copy
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from admission_margin import ORDER, compare, point_summary
from command_chain import analyze
import test_command_chain


class AdmissionMarginTests(unittest.TestCase):
    def collection(self, root, streams):
        client,trace,ref,pcm,_=test_command_chain.CommandChainTests().fixture()
        (root/'input.pcm').write_bytes(pcm)
        (root/'references').mkdir();(root/'references/20.json').write_text(json.dumps(ref))
        (root/'conditions.json').write_text(json.dumps({'streams_per_worker':streams,'threads':2}))
        candidate=root/'candidate';candidate.mkdir()
        for worker in range(2):
            directory=candidate/f'worker-{worker:02d}';directory.mkdir()
            (directory/'ready.json').write_text(json.dumps({'pid':100+worker,'max_sessions':streams,'threads':2,'fuse_accept_ready':False}))
            (directory/'closed.json').write_text(json.dumps({'actual_model_close_completed':True,'snapshot':{}}))
        for phase_index,(filename,phase) in enumerate((('warmup','warmup'),('cases','formal'))):
            rows=[]
            for i in range(2*streams):
                row=copy.deepcopy(client);row['ID']=f'{phase}-{i:03d}';row['Worker']=i//streams;rows.append(row)
                record=copy.deepcopy(trace);record['id']=row['ID'];record['pid']=100+row['Worker']
                for e in record['events']:
                    if e['kind']=='command':e['Session']=1+i+phase_index*2*streams;e['Command']+=100*(i+phase_index*2*streams)
                (candidate/f"worker-{row['Worker']:02d}"/(row['ID']+'.json')).write_text(json.dumps(record))
            (candidate/(filename+'.json')).write_text(json.dumps(rows))

    def test_three_and_historical_default_four_check_all_cases(self):
        for streams in (3,4):
            with self.subTest(streams=streams),tempfile.TemporaryDirectory() as d:
                root=Path(d);self.collection(root,streams)
                if streams==4:(root/'conditions.json').unlink()
                p=analyze(root);self.assertTrue(p['valid'],p['errors']);self.assertEqual(len(p['cases']),2*streams);self.assertEqual(p['streams_per_worker'],streams)

    def test_wrong_actual_limit_missing_warmup_or_extra_server_case_invalidate(self):
        for fault in ('limit','warmup','extra','order'):
            with self.subTest(fault=fault),tempfile.TemporaryDirectory() as d:
                root=Path(d);self.collection(root,3);c=root/'candidate'
                if fault=='limit':
                    path=c/'worker-00/ready.json';r=json.loads(path.read_text());r['max_sessions']=4;path.write_text(json.dumps(r))
                elif fault=='warmup':
                    path=c/'warmup.json';path.write_text(json.dumps(json.loads(path.read_text())[:-1]))
                elif fault=='extra':(c/'worker-00/formal-extra.json').write_text('{}')
                else:
                    path=c/'cases.json';rows=json.loads(path.read_text());rows.reverse();path.write_text(json.dumps(rows))
                self.assertFalse(analyze(root)['valid'])

    def test_invalid_stream_configuration_is_rejected(self):
        for value in (0,5,True,'3'):
            with self.subTest(value=value),tempfile.TemporaryDirectory() as d:
                root=Path(d);self.collection(root,3);(root/'conditions.json').write_text(json.dumps({'streams_per_worker':value}))
                with self.assertRaises(ValueError):analyze(root)

    def test_headroom_uses_worst_session_and_keeps_negative_value(self):
        p={'cases':[{'partial_distribution':{'p95':.075}},{'partial_distribution':{'p95':.081}}],
           'response_slo_passed':True,'resources':{'cpu_core_equivalents':1.2},'streams_per_worker':3}
        with patch('admission_margin.chain_summary',return_value=p):r=point_summary('unused')
        self.assertAlmostEqual(r['headroom_to_100ms_seconds'],.019);self.assertFalse(r['meets_20ms_headroom_target']);self.assertAlmostEqual(r['cpu_core_equivalents_per_active_stream'],.2)
        p['cases'][1]['partial_distribution']['p95']=.105;p['response_slo_passed']=False
        with patch('admission_margin.chain_summary',return_value=p):r=point_summary('unused')
        self.assertAlmostEqual(r['headroom_to_100ms_seconds'],-.005);self.assertFalse(r['meets_20ms_headroom_target'])

    def points(self):
        points={}
        for name,streams in ORDER:
            q={'p50':.04,'p95':.09 if streams==4 else .06,'p99':.1,'max':.11}
            points[name]={'streams_per_worker':streams,'threads':2,'fuse_accept_ready':False,
                          'valid':True,'pacing_valid':True,'mechanism_valid':True,'resources':{'valid':True},'response_slo_passed':True,
                          'headroom_to_100ms_seconds':.01 if streams==4 else .04,'meets_20ms_headroom_target':streams==3,
                          'distributions':{k:{'end_to_end_seconds':q} for k in ('partial','segment_end_final')}}
        return points

    def test_candidate_requires_both_headroom_targets_quality_and_improvement(self):
        points=self.points();r=compare(points)
        self.assertTrue(r['six_stream_candidate_for_sustained_validation']);self.assertEqual(r['admitted_streams']['reduction_fraction'],.25)
        self.assertEqual([(p['four'],p['three']) for p in r['pairs']],[('four-1','three-1'),('four-2','three-2')])
        for fault in ('pacing','baseline_quality','target','direction'):
            p=self.points()
            if fault=='pacing':p['three-2']['pacing_valid']=False
            elif fault=='baseline_quality':p['four-1']['resources']['valid']=False
            elif fault=='target':p['three-1']['meets_20ms_headroom_target']=False
            else:p['three-1']['headroom_to_100ms_seconds']=.005
            self.assertFalse(compare(p)['six_stream_candidate_for_sustained_validation'],fault)

    def test_wrong_topology_or_incomplete_order_cannot_compare(self):
        points=self.points();points['three-1']['streams_per_worker']=4
        with self.assertRaises(ValueError):compare(points)
        points=self.points();del points['four-2']
        with self.assertRaises(ValueError):compare(points)
