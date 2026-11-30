from __future__ import annotations
import hashlib, importlib.util, json, tempfile, unittest
from pathlib import Path
HERE=Path(__file__).resolve().parent
RT_PATH=HERE.parent/'runtime_poststate.py'; ST_PATH=HERE.parent/'state-metadata.py'
def load(name,path):
 spec=importlib.util.spec_from_file_location(name,path); module=importlib.util.module_from_spec(spec); spec.loader.exec_module(module); return module
runtime=load('capacity_runtime_poststate',RT_PATH); projector=load('capacity_state_metadata',ST_PATH)
ROOT=HERE.parents[2]; TF_ROOT=ROOT/'infra'/'terraform'/'phase12-local-20261118'
def plan_doc(count):
 return {'planned_values':{'root_module':{'resources':[{'address':f'aws_vpc.synthetic_{i}','type':'aws_vpc','values':{}} for i in range(count)]}}}
def state_resource(i):
 return {'mode':'managed','type':'aws_vpc','name':f'synthetic_{i}','provider':'provider["registry.terraform.io/hashicorp/aws"]','instances':[{'schema_version':1,'index_key':0,'attributes':{'id':'vpc-0257ee1662016fb1a'}}]}
def state_doc(count):
 return {'version':4,'terraform_version':'1.17.0','serial':1,'lineage':'12345678-1234-5678-9abc-1234567890ab','resources':[state_resource(i) for i in range(count)]}
class StateCapacity512Tests(unittest.TestCase):
 def test_plan_and_projector_259_and_512_rows_complete(self):
  with tempfile.TemporaryDirectory() as tmp:
   root=Path(tmp)
   for count in (259,512):
    plan=root/f'plan-{count}.json'; plan.write_text(json.dumps(plan_doc(count)))
    result=runtime.preflight(plan,TF_ROOT,max_rows=512)
    self.assertEqual(result['status'],'POSTSTATE_CAPACITY_PREFLIGHT_PASSED'); self.assertEqual(result['expectedManagedResources'],count); self.assertEqual(result['projectorRowCap'],512)
    raw=json.dumps(state_doc(count)).encode(); state=root/f'state-{count}.json'; out=root/f'out-{count}.json'; state.write_bytes(raw)
    projected=projector.project(state,hashlib.sha256(raw).hexdigest(),out)
    self.assertEqual(projected['status'],'COMPLETE'); self.assertEqual(projected['resource_rows_emitted'],count); self.assertEqual(projected['resource_row_cap'],512)
 def test_513_row_plan_refused_and_projector_marks_incomplete(self):
  with tempfile.TemporaryDirectory() as tmp:
   root=Path(tmp); plan=root/'plan.json'; plan.write_text(json.dumps(plan_doc(513)))
   with self.assertRaises(runtime.Refused): runtime.preflight(plan,TF_ROOT,max_rows=512)
   raw=json.dumps(state_doc(513)).encode(); state=root/'state.json'; out=root/'out.json'; state.write_bytes(raw)
   result=projector.project(state,hashlib.sha256(raw).hexdigest(),out)
   encoded=out.read_bytes(); parsed=json.loads(encoded)
   self.assertEqual(result['status'],'INCOMPLETE'); self.assertEqual(len(parsed['resource_rows']),512); self.assertEqual(parsed['resource_row_cap'],512)
 def test_input_and_output_caps_fail_closed_without_secret_leak(self):
  secret='SYNTHETIC-CAPACITY-SECRET-NEVER-EMIT';
  with tempfile.TemporaryDirectory() as tmp:
   root=Path(tmp); oversized=root/'oversized.json'; out=root/'oversized-out.json'; oversized.write_bytes(secret.encode()+b'x'*(projector.MAX_INPUT+1))
   result=projector.project(oversized,'0'*64,out); encoded=out.read_bytes()
   self.assertEqual(result['reason'],'input_byte_cap_exceeded'); self.assertLessEqual(len(encoded),projector.MAX_OUTPUT); self.assertNotIn(secret.encode(),encoded); self.assertNotIn(b'x'*128,encoded)
   rows=[state_resource(i) for i in range(512)]
   for row in rows: row['instances'][0]['attributes']['arn']='arn:aws:ec2:us-east-2:001531385091:vpc/'+'x'*400; row['instances'][0]['attributes']['private_payload']=secret
   raw=json.dumps({'version':4,'terraform_version':'1.17.0','serial':1,'lineage':'12345678-1234-5678-9abc-1234567890ab','resources':rows}).encode(); state=root/'oversized-output.json'; out2=root/'oversized-output-metadata.json'; state.write_bytes(raw)
   result=projector.project(state,hashlib.sha256(raw).hexdigest(),out2); encoded=out2.read_bytes()
   self.assertEqual(result['reason'],'output_byte_cap_exceeded'); self.assertLessEqual(len(encoded),projector.MAX_OUTPUT); self.assertNotIn(secret.encode(),encoded); self.assertNotIn(b'arn:aws:',encoded)
if __name__=='__main__': unittest.main(verbosity=2)
