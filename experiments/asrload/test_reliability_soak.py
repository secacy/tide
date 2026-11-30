import copy
import hashlib
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch
from reliability_soak import analyze,pcm_digest,silence,SEGMENT,PATTERN
from run import save


class SoakEvidenceTests(unittest.TestCase):
    def fixture(self,root):
        point=root/'candidate';point.mkdir();(point/'references').mkdir();(point/'gateway').mkdir()
        base=bytes(i%251+1 for i in range(SEGMENT));(root/'input.pcm').write_bytes(base)
        ref=dict(terminal='EOF',error='',input_bytes=SEGMENT,results=[dict(segment=1,text='fixed',final=True,end=SEGMENT,origin='audio')])
        for i in range(10):save(point/'references'/f'voice-{i:02d}.json',ref)
        for i in range(6):save(point/'references'/f'silence-{i:02d}.json',ref)
        clients=[];rpcs=[]
        for i in range(10):
            messages=[dict(seq=str(s+1),segmentId=str(s+1),text='fixed',isFinal=True,inputAnchor=dict(endOffset=str((s+1)*SEGMENT),origin='audio')) for s in range(3)]
            samples=[dict(status='measured',seconds=.01,kind='audio_final',end_offset=str((s+1)*SEGMENT)) for s in range(3)]
            result=dict(Completed=True,CompletionAckWritten=True,FinalOffset=3*SEGMENT,AppliedSeq=3,ResultLatencies=dict(samples=samples,results_seen=3),Timings=dict(MaxAudioWriteLag=1000))
            clients.append(dict(variant=i,client=result,messages=messages,source_bytes=3*SEGMENT,source_sha256=pcm_digest(base,i,0,3*SEGMENT),source_closes=1,observation_drops=0,started_ns=1,finished_ns=60_000_000_000))
            rpcs.append(dict(worker=i%6,rpc=i+1,base=0,first_chunk_sha256=hashlib.sha256((base[i*32000:]+base[:i*32000])[:3200]).hexdigest(),profile='p',max_audio_bytes=3*SEGMENT,segment_bytes=SEGMENT,max_chunk_bytes=3200,bytes=3*SEGMENT,chunks=600,sha256=pcm_digest(base,i,0,3*SEGMENT),ready=True,terminal='EOF',opened_ns=1,ready_ns=2,terminal_ns=60_000_000_000,fence_sent=1,pending_fences=0,fence_count=1,fence_seconds=[.01]))
        final=dict(gateway=dict(ActiveSessions=0),failover=dict(Started=0,Attempts=0,CaughtUp=0,ReplayBytes=0,ActiveMigrations=0),trace=dict(dropped=0,events=[dict(kind='replay.rpc_bound',worker_id=str(r['worker']),rpc=r['rpc']) for r in rpcs]),dropped=0,rpcs=rpcs)
        save(point/'clients.json',clients);save(point/'gateway/final.json',final)
        save(point/'run.json',dict(seconds=60,pattern=PATTERN,profile='p',final_error='<nil>',context_error='<nil>',final=dict(leases=12)))
        save(point/'collector.json',dict(error='<nil>'))
        rows=[]
        for k in range(2):
            t=(k+1)*1_000_000_000
            rows.append(dict(BeginNS=t,EndNS=t+1_000_000,wall_ns=t+5_000_000_000,state=dict(gateway=dict(ActiveSessions=10),dropped=0,trace=dict(dropped=0)),os_rss=[1024]*6,scrapes=[dict(target=n,BeginNS=t,EndNS=t+1_000_000,data=f'process_resident_memory_bytes 1024\nprocess_cpu_seconds_total {k+1}\n') for n in ['driver','gateway']+[f'worker-{i:02d}' for i in range(6)]]))
        self.resources(point,rows)
        return point,rows

    def resources(self,point,rows):
        (point/'resources.jsonl').write_text(''.join(json.dumps(r)+'\n' for r in rows))

    def score(self,root):
        with patch('reliability_soak.worker_log_lines',return_value=[dict(msg='model_created'),dict(msg='model_closed')]),patch('reliability_soak.metrics',return_value={f'tide_asr_executor_{k}':0 for k in ('sessions','queued_commands','running_commands','retained_sample_bytes')}):
            return analyze(root)

    def test_continuous_silence_and_cross_language_digest(self):
        for v in range(10):
            self.assertEqual(sum(silence(s,v) for s in range(90)),18)
            self.assertTrue(all(silence(s,v) for s in range(9 if v%2==0 else 12,12 if v%2==0 else 15)))
        base=bytes(i%251+1 for i in range(SEGMENT))
        self.assertEqual(pcm_digest(base,4,0,16*SEGMENT),'0a9f879afac84483a21e70e47326af655c6da3e1e62d8c8f1c41db5ef0243714')

    def test_valid_fixture_and_independent_failure_gates(self):
        with tempfile.TemporaryDirectory() as directory:
            root=Path(directory);point,rows=self.fixture(root)
            self.assertTrue(self.score(root)['passed'])
            for reason,mutate in [
                ('resource_evidence',lambda r:r[0].update(EndNS=r[0]['BeginNS']+251_000_000)),
                ('resource_target_coverage',lambda r:r[0]['scrapes'].pop()),
                ('resource_gap',lambda r:r[1].update(BeginNS=4_000_000_000,EndNS=4_001_000_000)),
                ('resource_capture_budget',lambda r:r[0]['state']['trace'].update(dropped=1)),
                ('process_counters',lambda r:r[1]['scrapes'][0].update(data='process_resident_memory_bytes NaN\nprocess_cpu_seconds_total 0\n'))]:
                with self.subTest(reason=reason):
                    changed=copy.deepcopy(rows);mutate(changed);self.resources(point,changed)
                    self.assertIn(reason,self.score(root)['reasons'])
            self.resources(point,rows)
            p=point/'gateway/final.json';data=json.loads(p.read_text());data['rpcs'][0]['fence_count']=0;save(p,data)
            self.assertIn('fence_coverage',self.score(root)['reasons'])
            data['rpcs'][0]['fence_count']=1;data['rpcs'][0]['ready_ns']=60_000_000_001;save(p,data)
            self.assertIn('rpc_time_order',self.score(root)['reasons'])

if __name__=='__main__':unittest.main()
