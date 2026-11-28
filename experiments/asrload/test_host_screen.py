import copy
import unittest
from host_screen import classify


class HostScreenTests(unittest.TestCase):
    def fixture(self):
        return {'sampling':{'valid':True},'reasons':[],'passed':True,'per_session':[{'response_seconds':{'audio_partial':{'p95':.08,'p99':.1},'input_end_final':{'max':.2}}}]}
    def test_individual_tail_not_hidden_by_overall_pass(self):
        r=self.fixture();self.assertTrue(classify(r)['short_point_passed'])
        r['per_session'][0]['response_seconds']['audio_partial']['p95']=.101
        self.assertFalse(classify(r)['short_point_passed'])
    def test_invalid_quality_and_memory_guard_do_not_define_capacity(self):
        for kind in ('quality','memory','business','empty','tail','pacing','measurement'):
            r=copy.deepcopy(self.fixture())
            if kind=='quality':r['sampling']['valid']=False
            elif kind=='memory':r['reasons']=['memory_guard']
            elif kind=='business':r['passed']=False
            elif kind=='empty':r['per_session']=[]
            elif kind=='pacing':r['reasons']=['pacing_failed:0']
            elif kind=='measurement':r['reasons']=['invalid_result_measurements:0']
            else:r['per_session'][0]['response_seconds']['input_end_final']['max']=.501
            self.assertFalse(classify(r)['short_point_passed'])


if __name__=='__main__':unittest.main()
