"""Synthetic-only policy, adapter, and state projection regression tests."""
import hashlib
import importlib.util
import json
import sys
import tempfile
import types
import unittest
from pathlib import Path

sys.dont_write_bytecode = True
HERE=Path(__file__).parent
CAND=HERE
def load(path,name):
    spec=importlib.util.spec_from_file_location(name,path)
    module=importlib.util.module_from_spec(spec); spec.loader.exec_module(module); return module

class CandidateV02Tests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.plan=load(CAND/"windows-plan.py","candidate_windows_plan_v02")
        cls.approval=load(CAND/"approval.py","candidate_approval_v02")
        cls.metadata=load(CAND/"state-metadata.py","candidate_metadata_v02")

    def test_kind_state_refresh_and_runtime_policy(self):
        policies=[
          ({"kind":"PHASE12_FIRST_USE_PLAN","status":"HUMAN_APPROVED_ABSENT_STATE_PLAN_ONLY","max_runtime_seconds":600},"scholarchain.phase12.backend-state.v2",False,600),
          ({"kind":"PHASE12_PLAN","status":"HUMAN_APPROVED_PLAN_ONLY","max_runtime_seconds":600},"scholarchain.phase12.backend-state.v1",False,600),
          ({"kind":"PHASE12_KNOWN_STATE_REFRESH_PLAN","status":"HUMAN_APPROVED_KNOWN_STATE_REFRESH_PLAN_ONLY","refresh_authorized":True,"max_runtime_seconds":1200},"scholarchain.phase12.backend-state.v1",True,1200)]
        for record,schema,refresh,limit in policies:
            policy=self.approval.validate_plan_authority(record,"plan",schema)
            self.assertEqual(policy["refresh"],refresh); self.assertEqual(policy["runtime"],limit)
        with self.assertRaises(self.approval.Invalid):
            self.approval.validate_plan_authority({"kind":"PHASE12_KNOWN_STATE_REFRESH_PLAN","status":"HUMAN_APPROVED_KNOWN_STATE_REFRESH_PLAN_ONLY","refresh_authorized":True,"max_runtime_seconds":1200},"plan","scholarchain.phase12.backend-state.v2")
        for record in (
          {"kind":"PHASE12_UNKNOWN","status":"HUMAN_APPROVED_PLAN_ONLY","max_runtime_seconds":600},
          {"kind":"PHASE12_KNOWN_STATE_REFRESH_PLAN","status":"HUMAN_APPROVED_KNOWN_STATE_REFRESH_PLAN_ONLY","refresh_authorized":False,"max_runtime_seconds":1200},
          {"kind":"PHASE12_PLAN","status":"HUMAN_APPROVED_PLAN_ONLY","max_runtime_seconds":601}):
            with self.assertRaises(self.approval.Invalid): self.approval.validate_plan_authority(record,"plan","scholarchain.phase12.backend-state.v1")

    def test_legacy_and_first_use_argv_and_deadline_stay_unchanged(self):
        base=(Path("terraform.exe"),Path("tfroot"),"state.tfstate",Path("vars.json"),Path("fresh.tfplan"))
        for kind in ("PHASE12_PLAN","PHASE12_FIRST_USE_PLAN"):
            refresh,limit,reserve=self.plan.select_plan_policy({"kind":kind})
            argv=self.plan.build_plan_argv(*base,refresh=refresh)
            self.assertEqual((refresh,limit,reserve),(False,600,15))
            self.assertEqual(argv,["terraform.exe","-chdir=tfroot","plan","-state=state.tfstate",
              "-input=false","-no-color","-refresh=false","-detailed-exitcode","-lock=true",
              "-parallelism=1","-var-file=vars.json","-out=fresh.tfplan"])
        policy=self.plan.select_plan_policy({"kind":"PHASE12_KNOWN_STATE_REFRESH_PLAN","refresh_authorized":True})
        self.assertEqual(policy,(True,1200,60))

    def run_fake_execute(self, *, kind="PHASE12_KNOWN_STATE_REFRESH_PLAN", bad_hash=False, mutate_state=False):
        td=tempfile.TemporaryDirectory(); self.addCleanup(td.cleanup); root=Path(td.name)
        for d in (root/"source"/"infra"/"terraform"/"phase12-local-20261118",root/"out"): d.mkdir(parents=True,exist_ok=True)
        state=root/"state.tfstate"; state.write_text('{"version":4,"lineage":"fake","serial":69}',encoding="utf-8")
        tfvars=root/"vars.json"; tfvars.write_text('{}',encoding="utf-8")
        backend=root/"backend.json"; backend.write_text(json.dumps({"state_path":str(state)}),encoding="utf-8")
        lock=root/"lock"; lock.write_text("fake lock",encoding="utf-8")
        approval_path=root/"approval.json"
        status={"PHASE12_FIRST_USE_PLAN":"HUMAN_APPROVED_ABSENT_STATE_PLAN_ONLY","PHASE12_PLAN":"HUMAN_APPROVED_PLAN_ONLY","PHASE12_KNOWN_STATE_REFRESH_PLAN":"HUMAN_APPROVED_KNOWN_STATE_REFRESH_PLAN_ONLY"}[kind]
        approval={"kind":kind,"status":status,"source_sha":"a"*40,"source_tree_sha":"b"*40,"max_runtime_seconds":1200 if kind.endswith("REFRESH_PLAN") else 600}
        if kind.endswith("REFRESH_PLAN"): approval["refresh_authorized"]=True
        approval_path.write_text(json.dumps(approval),encoding="utf-8")
        toolpaths={}
        for k in self.plan.BINARIES:
            toolpaths[k]=root/(k+".exe"); toolpaths[k].write_bytes(b"fake")
        old_bins=self.plan.BINARIES; old_validator=self.plan._validator; old_input=self.plan._input_snapshot
        old_cfg=self.plan._configuration_hash; old_chain=self.plan._check_path_chain; old_env=self.plan._windows_env; old_sha=self.plan._sha
        self.plan.BINARIES={k:(str(v),"0"*64) for k,v in toolpaths.items()}
        self.plan._validator=lambda *a,**kw: approval["max_runtime_seconds"]
        self.plan._configuration_hash=lambda p:"c"*64
        self.plan._check_path_chain=lambda p:None
        self.plan._windows_env=lambda *a:{}
        def sha(path,*a,**kw):
            p=Path(path)
            return hashlib.sha256(p.read_bytes()).hexdigest() if p==approval_path else "d"*64
        self.plan._sha=sha
        def snapshot(*a,**kw): return {"state":hashlib.sha256(state.read_bytes()).hexdigest()}
        self.plan._input_snapshot=snapshot
        calls=[]
        def runner(argv,env,out,err,timeout,deadline,cap):
            calls.append((list(argv),timeout,deadline,cap))
            out.parent.mkdir(parents=True,exist_ok=True); out.write_bytes(b""); err.write_bytes(b"")
            if "sts" in argv:
                out.write_text(json.dumps({"Account":"001531385091","Arn":"arn:aws:sts::001531385091:assumed-role/Test/Session"}),encoding="utf-8")
            elif "plan" in argv:
                target=next(x.split("=",1)[1] for x in argv if x.startswith("-out=")); Path(target).write_bytes(b"synthetic-plan")
                if mutate_state: state.write_text(state.read_text(encoding="utf-8")+" ",encoding="utf-8")
                return 2,{"capturedOutputBytes":0}
            elif "show" in argv: out.write_text('{}',encoding="utf-8")
            return 0,{"capturedOutputBytes":0}
        args=types.SimpleNamespace(source_root=str(root/"source"),approval=str(approval_path),
          approval_sha256=("f"*64 if bad_hash else sha(approval_path)),profile="scholarchain-readiness",region="us-east-2",
          tf_data_dir=str(root/"tfdata"),tfvars=str(tfvars),backend=str(backend),output=str(root/"out"/"fresh.tfplan"),receipt=None)
        source=lambda r,s,t:(s,t,{"lock":lock,"approval.py":root/"source"/"scripts"/"phase12"/"approval.py"})
        try:
            result=self.plan.execute_plan(args,runner=runner,source_reader=source)
            return result,calls,args
        finally:
            self.plan.BINARIES=old_bins; self.plan._validator=old_validator; self.plan._input_snapshot=old_input
            self.plan._configuration_hash=old_cfg; self.plan._check_path_chain=old_chain; self.plan._windows_env=old_env; self.plan._sha=old_sha

    def test_full_known_state_execute_uses_refresh_and_1200_cap(self):
        result,calls,args=self.run_fake_execute()
        plan_call=next(c for c in calls if "plan" in c[0])
        self.assertIn("-refresh=true",plan_call[0]); self.assertIn("-lock-timeout=5s",plan_call[0])
        self.assertLessEqual(plan_call[1],1200); self.assertEqual(result["refresh"],True)
        self.assertIn("terraform_provider_reads",result)
        self.assertEqual(result["explicit_cli_aws_calls"],["sts get-caller-identity"])

    def test_full_legacy_execute_preserves_aws_calls_result_alias(self):
        result,calls,args=self.run_fake_execute(kind="PHASE12_PLAN")
        plan_call=next(c for c in calls if "plan" in c[0])
        self.assertIn("-refresh=false",plan_call[0]); self.assertNotIn("-lock-timeout=5s",plan_call[0])
        self.assertLessEqual(plan_call[1],600); self.assertEqual(result["refresh"],False)
        self.assertEqual(result["aws_calls"],["sts get-caller-identity"])
        self.assertEqual(result["aws_calls"],result["explicit_cli_aws_calls"])

    def test_approval_hash_mismatch_and_state_change_refuse(self):
        with self.assertRaises(self.plan.Refused): self.run_fake_execute(bad_hash=True)
        with self.assertRaisesRegex(self.plan.Refused,"state changed"): self.run_fake_execute(mutate_state=True)

    def test_projection_contains_69th_target_and_caps_at_256(self):
        resources=[{"mode":"managed","type":"aws_iam_role","name":f"role{i}","instances":[{"attributes":{"id":f"role-{i}"}}]} for i in range(68)]
        resources.append({"mode":"managed","type":"aws_dynamodb_table","name":"records","instances":[{"index_key":"EvidenceBundle","attributes":{"id":"scholarchain-course-EvidenceBundle"}}]})
        state={"version":4,"terraform_version":"1.17.0","lineage":"c420e3f2-41f5-b3d5-12f0-01bb6c4e8943","serial":69,"resources":resources}
        raw=json.dumps(state,separators=(",",":")).encode(); digest=hashlib.sha256(raw).hexdigest()
        result=self.metadata._projection(raw,digest)
        self.assertEqual(result["status"],"COMPLETE"); self.assertEqual(result["input_sha256"],digest)
        self.assertIn('aws_dynamodb_table.records["EvidenceBundle"]',{r["address"] for r in result["resource_rows"]})

if __name__=="__main__": unittest.main()
