import json, subprocess, sys, unittest, os, tempfile, hashlib
from pathlib import Path
from unittest.mock import patch, Mock
sys.path.insert(0, str(Path(__file__).parent))
import emr_smoke

ROOT=Path(__file__).parent
BASE=['--input','s3://bucket/a','--output','s3://bucket/o','--snapshot','s','--run-id','r','--jar','s3://bucket/j','--main-class','edu.Main','--config-uri','s3://bucket/c','--region','us-east-1','--release-label','emr-7.6.0','--master-instance-type','m5.xlarge','--core-instance-type','m5.xlarge','--core-count','1','--partitions','1','--max-input-bytes','100','--max-records','2','--runtime-minutes','1','--emr-hourly-usd','0.1','--ec2-hourly-usd','0.1','--max-cost-usd','1']
CONFIG=None
class Smoke(unittest.TestCase):
 @classmethod
 def setUpClass(cls):
  cls.tmp=tempfile.TemporaryDirectory(); global CONFIG; CONFIG=Path(cls.tmp.name)/'test-config.json'; CONFIG.write_text('{"runId":"r","snapshot":"s","dblpInput":"s3://bucket/a","outputRoot":"s3://bucket/o","partitions":1,"maxInputBytes":100,"maxRecords":2}',encoding='utf-8')
 @classmethod
 def tearDownClass(cls): cls.tmp.cleanup()
 def runit(self,*extra,env=None): return subprocess.run([sys.executable,str(ROOT/'emr_smoke.py'),*BASE,'--local-config',str(CONFIG),'--application-args-json',json.dumps([str(CONFIG)]),*extra],capture_output=True,text=True,env=env)
 def test_dryrun_plan_and_args(self):
  r=self.runit(); self.assertEqual(r.returncode,0); p=json.loads(r.stdout); self.assertFalse(p['cloudExecution']); self.assertEqual(p['request']['Steps'][0]['HadoopJarStep']['MainClass'],'edu.Main'); self.assertEqual(p['request']['Steps'][0]['HadoopJarStep']['Args'],[str(CONFIG)])
 def test_invalid_app_args_and_budget(self):
  self.assertNotEqual(self.runit('--application-args-json','{}').returncode,0); self.assertNotEqual(self.runit('--max-cost-usd','0.001').returncode,0)
 def test_missing_approval(self):
  r=self.runit('--execute-cloud','--service-role','x','--instance-profile','y','--log-uri','s3://bucket/logs',env={}); self.assertNotEqual(r.returncode,0); self.assertIn('HUMAN_APPROVED',r.stderr)
 def test_inconsistent_local_config_rejected(self):
  bad=Path(self.tmp.name)/'bad-config.json'; bad.write_text(CONFIG.read_text().replace('"maxRecords":2','"maxRecords":99'),encoding='utf-8')
  r=self.runit('--local-config',str(bad),'--application-args-json',json.dumps([str(bad)])); self.assertNotEqual(r.returncode,0); self.assertIn('maxRecords',r.stderr)
 def test_local_main_cloud_rejected(self):
  r=self.runit('--main-class','edu.uic.scholarchain.hadoop.Phase4LocalMain','--execute-cloud','--service-role','x','--instance-profile','y','--log-uri','s3://bucket/logs',env={'SCHOLARCHAIN_HUMAN_APPROVED':'YES'}); self.assertNotEqual(r.returncode,0); self.assertIn('forces local',r.stderr)
 def test_phase4main_strict_json_hash_and_yarn(self):
  valid='run-00000000-0000-4000-8000-000000000001'; cfg={"runId":valid,"snapshot":"s","dblpInput":"s3://bucket/a","outputRoot":"s3://bucket/o","partitions":1,"maxInputBytes":100,"maxRecords":2,"openAlexInput":"s3://bucket/oa","crossrefInput":"s3://bucket/cr","orcidInput":"s3://bucket/or","inputManifest":"s3://bucket/manifest","dblpSidecar":"s3://bucket/d1","openAlexSidecar":"s3://bucket/d2","orcidSidecar":"s3://bucket/d3","crossrefSidecar":"s3://bucket/d4","schemaVersion":1,"featureVersion":"f1","policyVersion":"p1","maxRecordBytes":100,"splitBytes":100,"maxBlockSize":10,"maxTeamSize":10,"compression":True,"observedAt":"2026-01-01T00:00:00Z","frameworkName":"yarn"}
  path=Path(self.tmp.name)/'phase4.json'; path.write_text(json.dumps(cfg),encoding='utf-8'); raw=path.read_bytes(); sha=hashlib.sha256(raw).hexdigest()
  r=self.runit('--main-class','edu.uic.scholarchain.hadoop.Phase4Main','--run-id',valid,'--local-config',str(path),'--application-args-json',json.dumps(['s3://bucket/c',sha,str(len(raw))])); self.assertEqual(r.returncode,0); self.assertFalse(json.loads(r.stdout)['cloudExecution'])
 def test_phase4main_rejects_invalid_contract(self):
  valid='run-00000000-0000-4000-8000-000000000001'; base=json.loads('{"runId":"run-00000000-0000-4000-8000-000000000001","snapshot":"s","dblpInput":"s3://bucket/a","outputRoot":"s3://bucket/o","partitions":1,"maxInputBytes":100,"maxRecords":2,"openAlexInput":"s3://bucket/oa","crossrefInput":"s3://bucket/cr","orcidInput":"s3://bucket/or","inputManifest":"s3://bucket/manifest","dblpSidecar":"s3://bucket/d1","openAlexSidecar":"s3://bucket/d2","orcidSidecar":"s3://bucket/d3","crossrefSidecar":"s3://bucket/d4","schemaVersion":1,"featureVersion":"f1","policyVersion":"p1","maxRecordBytes":100,"splitBytes":100,"maxBlockSize":10,"maxTeamSize":10,"compression":true,"observedAt":"2026-01-01T00:00:00Z","frameworkName":"yarn"}')
  cases=[('badSHA',{},['s3://bucket/c','0'*64,'0'],'SHA-256'),('badbytes',{},None,'byte count'),('frameworklocal',{'frameworkName':'local'},None,'frameworkName'),('missingsidecar',{'dblpSidecar':''},None,'dblpSidecar'),('zeroTeam',{'maxTeamSize':0},None,'positive integer'),('boolTeam',{'maxTeamSize':True},None,'positive integer'),('oversizedInput',{'maxInputBytes':2147483648},None,'positive integer'),('baddate',{'observedAt':'2026-01-01T00:00:00'},None,'observedAt'),('badUUID',{'runId':'bad-id'},None,'runId')]
  for name,change,args,reason in cases:
   with self.subTest(name=name):
    cfg=dict(base); cfg.update(change); path=Path(self.tmp.name)/(name+'.json'); path.write_text(json.dumps(cfg),encoding='utf-8'); raw=path.read_bytes(); sha=hashlib.sha256(raw).hexdigest(); actual=args or ['s3://bucket/c',sha,str(len(raw))]
    extra=['--main-class','edu.uic.scholarchain.hadoop.Phase4Main','--run-id',str(cfg['runId']),'--local-config',str(path),'--application-args-json',json.dumps(actual)]
    if name=='badbytes': extra += ['--application-args-json',json.dumps(['s3://bucket/c',sha,'1'])]
    if name=='oversizedInput': extra += ['--max-input-bytes',str(cfg['maxInputBytes'])]
    r=self.runit(*extra); self.assertNotEqual(r.returncode,0); self.assertIn(reason,r.stderr)
 def execution_args(self):
  return BASE+['--local-config',str(CONFIG),'--application-args-json',json.dumps([str(CONFIG)]),'--execute-cloud','--service-role','arn:service','--instance-profile','arn:profile','--log-uri','s3://bucket/logs']
 def test_execution_success_uses_create_cluster_and_terminates(self):
  calls=[]
  def fake(cmd,**kw):
   calls.append(cmd)
   if cmd[2]=='terminate-clusters': return subprocess.CompletedProcess(cmd,0,'{}','')
   if cmd[2]=='create-cluster':
    steps=json.loads(cmd[cmd.index('--steps')+1]); self.assertEqual(steps[0]['MainClass'],'edu.Main'); self.assertEqual(steps[0]['Args'],[str(CONFIG)]); self.assertNotIn('--job-flow-role',cmd); return subprocess.CompletedProcess(cmd,0,'{"ClusterId":"j-test"}','')
   if cmd[2]=='describe-cluster': return subprocess.CompletedProcess(cmd,0,'{"Cluster":{"Status":{"State":"RUNNING"}}}','')
   if cmd[2]=='list-steps': return subprocess.CompletedProcess(cmd,0,'{"Steps":[{"Status":{"State":"COMPLETED"}}]}','')
   return subprocess.CompletedProcess(cmd,0,'{}','')
  with patch.object(sys,'argv',['emr_smoke.py']+self.execution_args()), patch.dict(os.environ,{'SCHOLARCHAIN_HUMAN_APPROVED':'YES'},clear=True), patch('emr_smoke.subprocess.run',side_effect=fake), patch('emr_smoke.time.sleep'), patch('emr_smoke.time.monotonic',side_effect=[0,1,2,3,4]):
   self.assertEqual(emr_smoke.main(),0)
  self.assertEqual(calls[0][1:3],['emr','create-cluster']); self.assertEqual(calls[-1][2],'terminate-clusters')
 def test_execution_failed_step_terminates(self):
  def fake(cmd,**kw):
   if cmd[2]=='terminate-clusters': self.terminated=True; return subprocess.CompletedProcess(cmd,0,'{}','')
   if cmd[2]=='create-cluster': return subprocess.CompletedProcess(cmd,0,'{"ClusterId":"j-fail"}','')
   if cmd[2]=='describe-cluster': return subprocess.CompletedProcess(cmd,0,'{"Cluster":{"Status":{"State":"RUNNING"}}}','')
   if cmd[2]=='list-steps': return subprocess.CompletedProcess(cmd,0,'{"Steps":[{"Status":{"State":"FAILED"}}]}','')
   self.terminated=True; return subprocess.CompletedProcess(cmd,0,'{}','')
  self.terminated=False
  with patch.object(sys,'argv',['emr_smoke.py']+self.execution_args()), patch.dict(os.environ,{'SCHOLARCHAIN_HUMAN_APPROVED':'YES'},clear=True), patch('emr_smoke.subprocess.run',side_effect=fake), patch('emr_smoke.time.monotonic',side_effect=[0,1,2,3,4,5,6,7,8]):
   self.assertNotEqual(emr_smoke.main(),0)
  self.assertTrue(self.terminated)
 def test_execution_timeout_terminates(self):
  calls=[]
  def fake(cmd,**kw):
   calls.append(cmd)
   if cmd[2]=='terminate-clusters': return subprocess.CompletedProcess(cmd,0,'{}','')
   if cmd[2]=='create-cluster': return subprocess.CompletedProcess(cmd,0,'{"ClusterId":"j-timeout"}','')
   return subprocess.CompletedProcess(cmd,0,'{"Cluster":{"Status":{"State":"RUNNING"}}}','')
  with patch.object(sys,'argv',['emr_smoke.py']+self.execution_args()), patch.dict(os.environ,{'SCHOLARCHAIN_HUMAN_APPROVED':'YES'},clear=True), patch('emr_smoke.subprocess.run',side_effect=fake), patch('emr_smoke.time.monotonic',side_effect=[0,0]+[61]*20):
   self.assertNotEqual(emr_smoke.main(),0)
  self.assertEqual(calls[-1][2],'terminate-clusters')
 def test_sigterm_handler_cleans_up_and_exits(self):
  calls=[]; handler={}
  def fake_signal(sig,fn): handler[sig]=fn
  def fake_run(cmd,**kw):
   calls.append(cmd)
   if cmd[2]=='terminate-clusters': return subprocess.CompletedProcess(cmd,0,'{}','')
   if cmd[2]=='create-cluster': return subprocess.CompletedProcess(cmd,0,'{"ClusterId":"j-signal"}','')
   if cmd[2]=='describe-cluster': handler[signal.SIGTERM](signal.SIGTERM,None)
   return subprocess.CompletedProcess(cmd,0,'{}','')
  import signal
  with patch.object(sys,'argv',['emr_smoke.py']+self.execution_args()), patch.dict(os.environ,{'SCHOLARCHAIN_HUMAN_APPROVED':'YES'},clear=True), patch('emr_smoke.subprocess.run',side_effect=fake_run), patch('emr_smoke.signal.signal',side_effect=fake_signal), patch('emr_smoke.time.monotonic',return_value=0):
   with self.assertRaises(SystemExit): emr_smoke.main()
  self.assertEqual(calls[-1][2],'terminate-clusters')
if __name__=='__main__': unittest.main()
