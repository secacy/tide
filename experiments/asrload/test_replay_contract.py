import copy
import unittest
from replay_contract import chunks,compare,normalized,plan,result_contract


def result(segment=1,end=3200,text='a',final=False,origin='AUDIO_CHUNK'):
    return {'segment':str(segment),'end':end,'text':text,'final':final,'origin':origin}

class ReplayContractTests(unittest.TestCase):
    def test_preserve_ragged_boundary(self):
        c=chunks(1344000,[2400,3200],640000)
        self.assertEqual(c[0],{'offset':640000,'bytes':800})
        self.assertEqual(sum(x['bytes']for x in c),704000)
        self.assertEqual(c[-1]['offset']+c[-1]['bytes'],1344000)
    def test_same_offset_new_revision_is_not_lost(self):
        first=result();second=result(text='ab');end=result(end=6400,text='abc',final=True,origin='INPUT_END')
        reference=normalized([first,second,end])
        r=compare(reference,{'results':[first]},{'results':[first,second,end]},0,3200)
        self.assertFalse(r['passed']) # First worker must actually expose the frozen frontier.
        r=compare(reference,{'results':[first,second]},{'results':[first,second,end]},0,3200)
        self.assertTrue(r['passed']);self.assertEqual(r['merged_updates'],3)
    def test_reject_changed_or_missing_updates(self):
        first=result();end=result(end=6400,text='ab',final=True,origin='INPUT_END');ref=normalized([first,end])
        for bad in ([end],[first,result(end=6400,text='wrong',final=True,origin='INPUT_END')],[first,first,end]):
            self.assertFalse(compare(ref,{'results':[first]},{'results':bad},0,3200)['passed'])
    def test_global_segment_and_offset_mapping(self):
        first=result(end=640000,final=True,origin='SEGMENT_END');current=result(2,643200,'b');tail=result(2,646400,'bc',True,'INPUT_END')
        local=[result(1,3200,'b'),result(1,6400,'bc',True,'INPUT_END')]
        r=compare(normalized([first,current,tail]),{'results':[first,current]},{'results':local},640000,643200)
        self.assertTrue(r['passed']);self.assertEqual(r['final_count'],2)
    def test_terminal_unknown_replays_and_suppresses_final(self):
        end=result(end=640000,text='done',final=True,origin='SEGMENT_END')
        r=compare(normalized([end]),{'results':[end]},{'results':[end]},0,640000,True)
        self.assertTrue(r['passed']);self.assertEqual(r['suppressed_updates'],1)
    def test_silent_prefix_does_not_pretend_to_ack_execution(self):
        end=result(end=6400,text='',final=True,origin='INPUT_END')
        r=compare(normalized([end]),{'results':[]},{'results':[end]},0,3200)
        self.assertTrue(r['passed']);self.assertTrue(r['silent_prefix_without_execution_confirmation'])
    def test_complete_stream_must_have_each_final_once(self):
        end=result(end=640000,text='',final=True,origin='SEGMENT_END');end['progress']=False
        self.assertEqual(result_contract([end],640000,True),[])
        self.assertIn('final_denominator',result_contract([],640000,True))
        self.assertIn('update_after_final',result_contract([end,end],640000,True))
        bad=copy.deepcopy(end);bad['origin']='INPUT_END'
        self.assertIn('final_boundary',result_contract([bad],640000,True))
    def test_plan_is_bounded_and_checks_both_directions(self):
        p=plan();self.assertEqual(p['rounds'],2);self.assertEqual(len(p['jobs']),8)
        self.assertEqual(sum(bool(j.get('busy'))for j in p['jobs']),1)
        self.assertEqual(sum(bool(j.get('realtime'))for j in p['jobs']),2)

if __name__=='__main__':unittest.main()
