import importlib.util
import json
import tempfile
import types
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent
for name in ("first_use_apply_guard", "windows_first_use_apply"):
    files = (f"{name}.py", "windows-first-use-apply.py") if name == "windows_first_use_apply" else (f"{name}.py",)
    source = next((ROOT / filename for filename in files if (ROOT / filename).is_file()), None)
    if source is None: raise RuntimeError(f"candidate module missing: {name}")
    spec=importlib.util.spec_from_file_location(name, source)
    module=importlib.util.module_from_spec(spec); spec.loader.exec_module(module)
    globals()[name]=module

class FakeGuard:
    PLAN_SHA256 = first_use_apply_guard.PLAN_SHA256
    def __init__(self, approval): self.approval=approval
    def strict_json(self, path, cap=65536):
        if Path(path).name == "approval.json": return self.approval
        if Path(path).name == "aws-identity.json": return {"Account":"001531385091","Arn":self.approval["principal_arn"]}
        return {}
    def sha(self, path, cap=1_073_741_824): return "e"*64 if Path(path).name == "approval.json" else self.approval.get("operator_helper_sha256", "a"*64)
    def validate(self, **kwargs): return {"ok":True}

class FakeAdapter:
    BINARIES={"terraform":(r"C:\fake\terraform.exe","b"*64),"aws":(r"C:\fake\aws.exe","c"*64)}
    _configuration_hash=staticmethod(lambda p:"d"*64)
    _windows_env=staticmethod(lambda profile,region,tfdata:{"AWS_PROFILE":profile,"AWS_REGION":region,"TF_DATA_DIR":tfdata})
    _check_path_chain=staticmethod(lambda p: None)

class WindowsFirstUseApplyTests(unittest.TestCase):
    def test_argv_is_exact_plan_apply_without_replan_or_init(self):
        argv=windows_first_use_apply.apply_argv(Path("terraform.exe"),Path("C:/tf"),Path("C:/state.tfstate"),Path("C:/saved.tfplan"))
        self.assertEqual(argv[2:],["apply","-state=C:\\state.tfstate","-input=false","-no-color","-parallelism=1","C:\\saved.tfplan"])
        self.assertFalse(any(x in ("init","plan","-refresh=true","destroy") for x in argv))

    def test_post_apply_projection_contains_only_header_and_opaque_hash(self):
        with tempfile.TemporaryDirectory() as tmp:
            state=Path(tmp)/"state.tfstate"
            state.write_text(json.dumps({"version":4,"terraform_version":"1.17.0","serial":1,"lineage":"synthetic-lineage","resources":[]}))
            projected=windows_first_use_apply.state_header(state)
            self.assertEqual(projected["serial"],1)
            self.assertNotIn("resources",projected)
            self.assertEqual(len(projected["state_sha256"]),64)

    def run_fake(self, fail_apply=False, slow_preflight=False, supervisor_deadline=700.0, fail_diagnostic_write=False):
        with tempfile.TemporaryDirectory() as tmp:
            base=Path(tmp); campaign=base/"campaign"; campaign.mkdir()
            operator=base/"operator"; (operator/"scripts/phase12").mkdir(parents=True)
            plan_root=base/"plan-root"; (plan_root/"scripts/phase12").mkdir(parents=True)
            parent=base/"evidence-parent"; parent.mkdir()
            evidence=parent/"run"; state=campaign/"state/terraform.tfstate"
            approval={"apply_evidence_path":str(evidence),"operator_source_sha":"1"*40,
                "operator_tree_sha":"2"*40,"operator_helper_sha256":"a"*64,
                "principal_arn":"arn:aws:sts::001531385091:assumed-role/TestRole/session",
                "max_runtime_seconds":570,"max_stabilization_seconds":30}
            fake_guard=FakeGuard(approval)
            fake_adapter=FakeAdapter()
            now=[100.0]
            helper_path=operator/"scripts/phase12/approval.py"
            lock=plan_root/"lock.hcl"; lock.write_text("synthetic")
            def loader(name,path):
                if name in ("first_use_apply_guard","approved_first_use_apply_guard"): return fake_guard
                if name in ("windows_plan_adapter","approved_windows_plan_adapter"): return fake_adapter
                raise AssertionError(name)
            calls=[]
            def source_bound(root,sha,tree):
                calls.append((Path(root),sha,tree))
                if slow_preflight and Path(root)==plan_root: now[0]+=601
                if Path(root)==plan_root: return windows_first_use_apply.PLAN_SOURCE_SHA,windows_first_use_apply.PLAN_TREE_SHA,{"lock":lock}
                return approval["operator_source_sha"],approval["operator_tree_sha"],{"approval.py":helper_path,"lock":lock}
            def capture(argv,env,out,err,timeout,deadline,cap):
                calls.append(tuple(argv))
                Path(out).write_bytes(b"")
                Path(err).write_bytes(b"")
                if "sts" in argv:
                    Path(out).write_text(json.dumps({"Account":"001531385091","Arn":approval["principal_arn"]}))
                    return 0,{}
                if fail_apply:
                    if fail_apply == "malformed":
                        state.parent.mkdir(parents=True,exist_ok=True); state.write_text("not-json")
                    return 124,{}
                state.parent.mkdir(parents=True,exist_ok=True)
                state.write_text(json.dumps({"version":4,"terraform_version":"1.17.0","serial":1,"lineage":"synthetic-lineage","resources":[]}))
                return 0,{}
            files={}
            for k in ("approval","tfvars","backend","receipt","plan_json","plan_review","manifest","namecheck_manifest","collision_receipt"):
                f=base/(k+".json"); f.write_text("{}") ; files[k]=str(f)
            files["plan"] = str(campaign/"plan.tfplan"); Path(files["plan"]).write_bytes(b"saved-plan")
            args=types.SimpleNamespace(operator_root=str(operator),plan_root=str(plan_root),approval=files["approval"],
                approval_sha256="e"*64,evidence=str(evidence),tfvars=files["tfvars"],backend=files["backend"],
                plan=files["plan"],receipt=files["receipt"],plan_json=files["plan_json"],plan_review=files["plan_review"],
                manifest=files["manifest"],namecheck_manifest=files["namecheck_manifest"],collision_receipt=files["collision_receipt"],tf_data_dir=str(base/"tf-data"),
                state_path=str(state),profile="test",region="us-east-2",account="001531385091",supervisor_deadline=supervisor_deadline)
            original_write=windows_first_use_apply.write_new
            if fail_diagnostic_write:
                def injected_write(path,data):
                    if Path(path).name == "post-apply-state-diagnostic.json": raise OSError("synthetic evidence write failure")
                    return original_write(path,data)
                windows_first_use_apply.write_new=injected_write
            try:
                result=windows_first_use_apply.execute(args,source_bound=source_bound,capture=capture,module_loader=loader,clock=lambda:now[0])
                diagnostic=(evidence/"apply-status-02-postcheck.txt").exists()
            except windows_first_use_apply.Refused as exc:
                result={"error":str(exc)}
                if (evidence/"apply-status-01-result.txt").exists():
                    diagnostic={"primary":(evidence/"apply-status-01-result.txt").read_text(),
                                "post":json.loads((evidence/"post-apply-state-diagnostic.json").read_text()) if (evidence/"post-apply-state-diagnostic.json").exists() else None}
                else: diagnostic=None
            finally:
                windows_first_use_apply.write_new=original_write
            return result,calls,diagnostic

    def test_execute_uses_plan_and_operator_roots_separately_and_verifies_state(self):
        result,calls,postcheck=self.run_fake()
        self.assertEqual(result["status"],"APPLIED_EXACT_SAVED_PLAN")
        self.assertEqual(result["post_apply_state"]["serial"],1)
        self.assertTrue(postcheck)
        applies=[x for x in calls if isinstance(x,tuple) and len(x)>2 and x[2]=="apply"]
        self.assertEqual(len(applies),1)
        self.assertTrue(applies[0][-1].endswith("\\campaign\\plan.tfplan"))
        external=[x for x in calls if isinstance(x,tuple) and x and isinstance(x[0],str)]
        self.assertEqual(len(external),2)
        self.assertIn("sts",external[0])
        self.assertIn("apply",external[1])
        self.assertNotIn("plan",external[1])
        self.assertNotIn("init",external[1])

    def test_timeout_is_uncertain_and_never_retried(self):
        result,calls,diagnostic=self.run_fake(fail_apply="malformed")
        self.assertIn("uncertain",result["error"])
        self.assertTrue(diagnostic["primary"].startswith("FAILED_OR_UNCERTAIN"))
        self.assertEqual(diagnostic["post"]["status"],"UNCERTAIN_STATE_MALFORMED_AFTER_APPLY")
        applies=[x for x in calls if isinstance(x,tuple) and len(x)>2 and x[2]=="apply"]
        self.assertEqual(len(applies),1)

    def test_outer_budget_starts_before_preflight_and_prevents_sts(self):
        result,calls,diagnostic=self.run_fake(slow_preflight=True)
        self.assertIn("runtime",result["error"])
        self.assertIsNone(diagnostic)
        self.assertFalse(any(isinstance(x,tuple) and x and isinstance(x[0],str) for x in calls))

    def test_missing_external_supervisor_deadline_fails_before_side_effect(self):
        result,calls,diagnostic=self.run_fake(supervisor_deadline=800.0)
        self.assertIn("external owner supervisor",result["error"])
        self.assertIsNone(diagnostic)
        self.assertFalse(any(isinstance(x,tuple) and x and isinstance(x[0],str) for x in calls))

    def test_diagnostic_write_failure_does_not_mask_primary_apply_failure(self):
        result,calls,diagnostic=self.run_fake(fail_apply="malformed",fail_diagnostic_write=True)
        self.assertIn("apply failed or uncertain",result["error"])
        self.assertIn("secondary evidence error",result["error"])
        self.assertTrue(diagnostic["primary"].startswith("FAILED_OR_UNCERTAIN"))
        self.assertIsNone(diagnostic["post"])

if __name__ == "__main__": unittest.main()









