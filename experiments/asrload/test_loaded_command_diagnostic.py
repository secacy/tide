import copy
import hashlib
import tempfile
from pathlib import Path
import unittest
from loaded_command_diagnostic import command_prefix,validate_history,result_runtime,PLAN,send_key,response_key

class LoadedCommandDiagnosticTests(unittest.TestCase):
    def events(self):
        return [{'kind':'audio','Offset':643200,'Bytes':3200,'At':100},
            {'kind':'command','name':'accept','Session':4,'Command':1,'Begin':110,'Run':120,'At':200,'Failed':False,'Skipped':False},
            {'kind':'command','name':'decode_snapshot','Session':4,'Command':2,'Begin':210,'Run':240,'At':350,'Failed':False,'Skipped':False}]
    def test_partition_uses_worker_duration_not_epoch(self):
        events=self.events();send={'Offset':643200,'Begin':400,'At':410};r=command_prefix(events,send)
        self.assertEqual([r[k] for k in ['worker_pre_send_ns','queue_ns','execution_ns','worker_other_ns']],[300,40,190,70])
        for e in events:
            for k in ['At','Run','Begin']:
                if k in e:e[k]+=10**12
        send['Begin']+=10**12;send['At']+=10**12
        self.assertEqual(command_prefix(events,send),{**r,'commands':[{**c,**{k:c[k]+10**12 for k in ['At','Run','Begin']}} for c in r['commands']]})
    def test_crossing_and_failed_commands_are_not_trimmed(self):
        e=self.events();e[1]['Begin']=90
        with self.assertRaisesRegex(ValueError,'crosses'):command_prefix(e,{'Offset':643200,'Begin':400,'At':410})
        e=self.events();e[1]['Failed']=True
        with self.assertRaisesRegex(ValueError,'invalid command'):command_prefix(e,{'Offset':643200,'Begin':400,'At':410})
    def test_base_digest_control_and_terminal_validation(self):
        pcm=b'x'*640000+b'y'*3200;e=self.events();e+=[{'kind':'start','Offset':640000},{'kind':'send','name':'ready','Seq':0,'Offset':640000,'Failed':False},{'kind':'send','name':'text','Seq':1,'Failed':False},{'kind':'eof','Offset':643200}]
        trace={'pid':9,'base':640000,'limit':16384,'dropped':0,'received_bytes':3200,'sha256':hashlib.sha256(b'y'*3200).hexdigest(),'events':e,'terminal':'OK','eof':True}
        text,commands=validate_history(trace,9,pcm,640000,False);self.assertEqual(len(text),1);self.assertEqual(len(commands),2)
        bad=copy.deepcopy(trace);bad['events'][0]['Offset']=3200
        with self.assertRaisesRegex(ValueError,'coverage'):validate_history(bad,9,pcm,640000,False)
        bad=copy.deepcopy(trace);bad['events'].append({'kind':'fence','Seq':1,'Offset':643200})
        with self.assertRaisesRegex(ValueError,'fence acknowledgement'):validate_history(bad,9,pcm,640000,False)
        bad=copy.deepcopy(trace);bad['dropped']=1
        with self.assertRaisesRegex(ValueError,'budget'):validate_history(bad,9,pcm,640000,False)
        bad=copy.deepcopy(trace);bad['terminal']='Canceled';bad['eof']=False;bad['events'][1]['Skipped']=True
        validate_history(bad,9,pcm,640000,True)
        with self.assertRaisesRegex(ValueError,'incomplete'):validate_history(bad,9,pcm,640000,False)
    def test_result_snapshot_needs_coverage_and_trigger_log(self):
        info={'case':'formal-01','seq':3,'received_ns':300,'write_start_ns':100}
        with tempfile.TemporaryDirectory() as d:
            p=Path(d)/'parsed';p.write_text('M=1 P=0 G=7 Log Time=1010 Category="pacing.anchor" Message="case=process elapsed_ns=10"\nM=1 P=0 G=7 RangeBegin Time=1100 Name="stop-the-world (GC)"\nM=1 P=0 G=7 RangeEnd Time=1150 Name="stop-the-world (GC)"\nM=1 P=0 G=7 Log Time=1310 Category="pacing.result" Message="case=formal-01 seq=3 elapsed_ns=300"\n')
            r=result_runtime(p,info);self.assertEqual(r['stw_overlap_ns'],50)
            with self.assertRaisesRegex(ValueError,'cover'):result_runtime(p,{**info,'write_start_ns':0})
            with self.assertRaisesRegex(ValueError,'cover'):result_runtime(p,{**info,'seq':4})
    def test_wire_tags_for_segment_and_revision_match_proto_response(self):
        e={'segment':'2','revision':3,'Offset':643200,'Origin':'AUDIO_CHUNK','Final':False}
        r={'segment_id':'2','revision':3,'input_anchor':{'end_offset':643200,'origin':1}}
        self.assertEqual(send_key(e),response_key(r))
    def test_test_envelope_is_strict_and_opt_in(self):
        from loaded_failover import worker_log_lines
        with tempfile.TemporaryDirectory() as d:
            p=Path(d)/'server.log';raw='=== RUN   TestLoadedCommandWorkerChild\n{"msg":"model_created"}\n--- PASS: TestLoadedCommandWorkerChild (1.20s)\nPASS\n';p.write_text(raw)
            self.assertEqual(worker_log_lines(p,True),[{'msg':'model_created'}])
            with self.assertRaises(ValueError):worker_log_lines(p,False)
            p.write_text(raw+'unexpected warning\n')
            with self.assertRaisesRegex(ValueError,'unknown'):worker_log_lines(p,True)
            p.write_text(raw.replace('PASS\n','FAIL\n'))
            with self.assertRaises(ValueError):worker_log_lines(p,True)
    def test_plan_is_one_explicit_full_phase_end_stop(self):
        self.assertTrue(PLAN['observe_commands'] and PLAN['observe_pacing']);self.assertFalse(PLAN.get('diagnostic',False));self.assertEqual((PLAN['workers'],PLAN['window'],PLAN['fault']),(6,'end','stop'))

if __name__=='__main__':unittest.main()
