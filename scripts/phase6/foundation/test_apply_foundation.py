#!/usr/bin/env python3
import hashlib
import importlib.util
import json
import os
from types import SimpleNamespace
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

SCRIPT = Path(__file__).with_name("apply_foundation.py")
spec = importlib.util.spec_from_file_location("apply_foundation", SCRIPT)
mod = importlib.util.module_from_spec(spec); spec.loader.exec_module(mod)

class FoundationGuardTests(unittest.TestCase):
    def plan_view(self, data=False):
        resources = [{"address": a, "mode": "managed", "values": {}} for a in sorted(mod.EXPECTED)]
        resources[sorted(mod.EXPECTED).index("aws_s3_bucket_versioning.run")]["values"] = {
            "versioning_configuration": [{"status": "Enabled"}]}
        if data: resources.append({"address":"data.aws_availability_zones.available", "mode":"data", "values":{"names":["us-east-2a"]}})
        view = {
            "resource_changes": [{"address": a, "mode":"managed", "change":{"actions":["create"]}} for a in sorted(mod.EXPECTED)],
            "planned_values":{"root_module":{"resources":resources}},
            "variables":{"region":{"value":mod.REGION},"availability_zone":{"value":mod.AZ},"enable_cluster":{"value":False}},
            "configuration":{
                "provider_config":{"aws":{"version_constraint":"5.100.0","expressions":{
                    "profile":{"constant_value":mod.PROFILE},
                    "allowed_account_ids":{"constant_value":[mod.ACCOUNT]},
                    "region":{"references":["var.region"]}}}},
                "root_module":{"resources":[]}}}
        if data:
            view["resource_changes"].append({"address":"data.aws_availability_zones.available","mode":"data","change":{"actions":["read"]}})
        return view

    def test_actual_plan_and_allowed_read_only_data_source(self):
        for has_data in (False, True):
            result = mod.validate_plan_view(self.plan_view(has_data))
            self.assertEqual(result["actions"]["create"], 22)
            self.assertEqual(result["account"], mod.ACCOUNT)

    def test_rejects_unapproved_datasource_or_side_effect(self):
        for addr, actions in (("data.aws_caller_identity.current", ["read"]),
                              ("data.aws_availability_zones.available", ["delete"])):
            view=self.plan_view(True); view["resource_changes"][-1].update(address=addr,change={"actions":actions})
            with self.assertRaises(mod.Refusal): mod.validate_plan_view(view)

    def test_rejects_cluster_gate_emr_wrong_vars_or_provider_identity(self):
        view=self.plan_view(); view["resource_changes"][0]["address"]="terraform_data.publication_gate[0]"
        with self.assertRaisesRegex(mod.Refusal,"forbidden"): mod.validate_plan_view(view)
        view=self.plan_view(); view["variables"]["region"]["value"]="us-east-1"
        with self.assertRaisesRegex(mod.Refusal,"variable region"): mod.validate_plan_view(view)
        view=self.plan_view(); view["configuration"]["provider_config"]["aws"]["expressions"]["profile"]["constant_value"]="default"
        with self.assertRaisesRegex(mod.Refusal,"profile mismatch"): mod.validate_plan_view(view)
        view=self.plan_view(); view["configuration"]["provider_config"]["aws"]["version_constraint"]="5.99.0"
        with self.assertRaisesRegex(mod.Refusal,"provider version"): mod.validate_plan_view(view)

    def test_rejects_update_destroy_and_missing_create(self):
        for action in (["update"],["delete"]):
            view=self.plan_view(); view["resource_changes"][0]["change"]["actions"]=action
            with self.assertRaisesRegex(mod.Refusal,"counts differ"): mod.validate_plan_view(view)

    def test_rejects_non_enabled_versioning_and_active_provisioner(self):
        view=self.plan_view(); next(r for r in view["planned_values"]["root_module"]["resources"] if r["address"]=="aws_s3_bucket_versioning.run")["values"]["versioning_configuration"][0]["status"]="Suspended"
        with self.assertRaisesRegex(mod.Refusal,"not Enabled"): mod.validate_plan_view(view)
        view=self.plan_view(); view["configuration"]["root_module"]["resources"]=[{"address":"aws_vpc.run","provisioners":[{"type":"local-exec"}]}]
        with self.assertRaisesRegex(mod.Refusal,"active provisioners"): mod.validate_plan_view(view)

    def test_replacement_hash_is_dynamic_historical_hash_rejected(self):
        new_hash="a"*64
        mod.validate_plan_artifact(new_hash,{"planSha256":new_hash})
        with self.assertRaisesRegex(mod.Refusal,"differs"):
            mod.validate_plan_artifact("b"*64,{"planSha256":new_hash})
        with self.assertRaisesRegex(mod.Refusal,"historical"):
            mod.validate_plan_artifact(mod.HISTORICAL_PLAN_SHA256,{"planSha256":mod.HISTORICAL_PLAN_SHA256})

    def test_requires_both_explicit_human_approval_controls(self):
        for flag, env in ((False,{"SCHOLARCHAIN_HUMAN_APPROVED":"YES"}),(True,{}),(True,{"SCHOLARCHAIN_HUMAN_APPROVED":"NO"})):
            with self.assertRaises(mod.Refusal): mod.require_execution_confirmation(flag,env)
        mod.require_execution_confirmation(True,{"SCHOLARCHAIN_HUMAN_APPROVED":"YES"})

    def test_committed_blob_mismatch_rejected(self):
        with tempfile.TemporaryDirectory() as d:
            root=Path(d)
            with patch.object(mod,"committed_bytes",side_effect=lambda r,c,p: b"wrong committed bytes"):
                with self.assertRaisesRegex(mod.Refusal,"running script bytes differ"):
                    mod.verify_committed_bindings(root,"a"*40,{"scriptSha256":"x"})

    def test_committed_config_blob_hash_is_enforced(self):
        script=SCRIPT.read_bytes(); wrong={p:"0"*64 for p in mod.CONFIG_PATHS}; wrong[mod.CONFIG_PATHS[0]]="1"*64
        with tempfile.TemporaryDirectory() as d, patch.object(mod,"committed_bytes",side_effect=lambda r,c,p:script):
            with self.assertRaisesRegex(mod.Refusal,"config blob hash mismatch"):
                mod.verify_committed_bindings(Path(d),"a"*40,{"scriptSha256":hashlib.sha256(script).hexdigest(),"configurationSha256":wrong})

    def test_committed_blob_map_positive_and_exact_script_hash(self):
        script=SCRIPT.read_bytes(); blobs={p:(b"blob:"+p.encode()) for p in mod.CONFIG_PATHS}
        expected={p:hashlib.sha256(v).hexdigest() for p,v in blobs.items()}
        def show(_root,_commit,rel): return script if rel==mod.SCRIPT_REL else blobs[rel]
        with tempfile.TemporaryDirectory() as d, patch.object(mod,"committed_bytes",side_effect=show):
            got, script_hash=mod.verify_committed_bindings(Path(d),"a"*40,{"scriptSha256":hashlib.sha256(script).hexdigest(),"configurationSha256":expected})
        self.assertEqual(got,blobs); self.assertEqual(script_hash,hashlib.sha256(script).hexdigest())

    def test_external_materialization_uses_only_committed_allowlisted_files(self):
        blobs={p:b"content" for p in mod.CONFIG_PATHS}
        with tempfile.TemporaryDirectory() as d:
            module=mod.materialize_module(Path(d)/"run",blobs)
            self.assertTrue((module/"main.tf").is_file())
            source=Path(d)/"run"/"source"
            self.assertEqual(sum(p.is_file() for p in source.rglob("*")),7)
            self.assertFalse((source/"scripts/phase6/emr/ohio-candidate-20261112/verify_publication.py").exists())
            self.assertFalse((Path(d)/"run"/"source/.git").exists())
            self.assertEqual(mod.verify_external_module(Path(d)/"run",module,blobs),source)

    def test_historical_binding_keeps_all_fourteen_sources_including_emr_helpers(self):
        script=SCRIPT.read_bytes(); blobs={p:(b"bound:"+p.encode()) for p in mod.CONFIG_PATHS}
        expected={p:hashlib.sha256(v).hexdigest() for p,v in blobs.items()}
        def show(_root,_commit,rel): return script if rel==mod.SCRIPT_REL else blobs[rel]
        with tempfile.TemporaryDirectory() as d, patch.object(mod,"committed_bytes",side_effect=show):
            got,_=mod.verify_committed_bindings(Path(d),"a"*40,{"scriptSha256":hashlib.sha256(script).hexdigest(),"configurationSha256":expected})
            self.assertEqual(set(got),set(mod.CONFIG_PATHS)); self.assertEqual(len(got),14)
            helper=next(p for p in mod.CONFIG_PATHS if "scripts/phase6/emr/" in p)
            self.assertEqual(got[helper],blobs[helper])

    def test_each_provenance_helper_must_match_approved_committed_hash(self):
        script=SCRIPT.read_bytes(); blobs={p:(b"bound:"+p.encode()) for p in mod.CONFIG_PATHS}
        helpers=[p for p in mod.CONFIG_PATHS if "scripts/phase6/emr/" in p]
        for helper in helpers:
            with self.subTest(helper=helper):
                expected={p:hashlib.sha256(v).hexdigest() for p,v in blobs.items()}
                expected[helper]="0"*64
                def show(_root,_commit,rel): return script if rel==mod.SCRIPT_REL else blobs[rel]
                with tempfile.TemporaryDirectory() as d, patch.object(mod,"committed_bytes",side_effect=show):
                    with self.assertRaisesRegex(mod.Refusal,"committed config blob hash mismatch"):
                        mod.verify_committed_bindings(Path(d),"a"*40,{"scriptSha256":hashlib.sha256(script).hexdigest(),"configurationSha256":expected})

    def test_offline_historical_binding_detects_each_provenance_helper_change(self):
        helper_paths=[p for p in mod.CONFIG_PATHS if "scripts/phase6/emr/" in p]
        for target in helper_paths:
            with self.subTest(helper=target), tempfile.TemporaryDirectory() as d:
                root=Path(d); config={}
                for i,rel in enumerate(mod.CONFIG_PATHS):
                    blob=f"config-{i}".encode(); p=root/rel; p.parent.mkdir(parents=True,exist_ok=True); p.write_bytes(blob)
                    config[rel]=hashlib.sha256(blob).hexdigest()
                (root/target).write_bytes(b"tampered historical helper")
                binding={"planSha256":mod.HISTORICAL_PLAN_SHA256,"region":mod.REGION,"availabilityZone":mod.AZ,
                    "enableCluster":False,"terraformAwsProfile":mod.PROFILE,"planResourceActions":"22 create, 0 update, 0 delete",
                    "noApply":True,"noRemoteState":True,"noCloudMutations":True,"configurationSha256":config}
                path=root/mod.BINDING_REL; path.parent.mkdir(parents=True,exist_ok=True); path.write_text(json.dumps(binding))
                with self.assertRaisesRegex(mod.Refusal,"historical config hash mismatch"):
                    mod.offline_source_validation(root)

    def test_external_verification_rejects_missing_changed_and_extra_bound_helpers(self):
        blobs={p:(b"content:"+p.encode()) for p in mod.CONFIG_PATHS}
        with tempfile.TemporaryDirectory() as d:
            run=Path(d)/"run"; module=mod.materialize_module(run,blobs)
            helper=run/"source/scripts/phase6/emr/ohio-candidate-20261112/verify_publication.py"
            helper.parent.mkdir(parents=True,exist_ok=True); helper.write_bytes(blobs["scripts/phase6/emr/ohio-candidate-20261112/verify_publication.py"])
            with self.assertRaisesRegex(mod.Refusal,"outside exact approved"):
                mod.verify_external_module(run,module,blobs)
        for change in ("missing", "changed"):
            with self.subTest(change=change), tempfile.TemporaryDirectory() as d:
                run=Path(d)/"run"; module=mod.materialize_module(run,blobs)
                path=module/"main.tf"
                if change=="missing": path.unlink()
                else: path.write_bytes(b"tampered")
                with self.assertRaises(mod.Refusal): mod.verify_external_module(run,module,blobs)

    def test_external_module_extra_tf_auto_vars_and_symlinks_rejected(self):
        blobs={p:b"content" for p in mod.CONFIG_PATHS}
        with tempfile.TemporaryDirectory() as d:
            root=Path(d)/"run"; module=mod.materialize_module(root,blobs); (module/"intruder.tf").write_text("x")
            with self.assertRaisesRegex(mod.Refusal,"outside exact approved"): mod.reject_module_extras(root/"source",blobs)
        with tempfile.TemporaryDirectory() as d:
            root=Path(d)/"run"; module=mod.materialize_module(root,blobs)
            try: os.symlink(module/"main.tf",module/"linked.tf")
            except (OSError, NotImplementedError): self.skipTest("symlink creation unavailable")
            with self.assertRaisesRegex(mod.Refusal,"symlink"): mod.reject_module_extras(root/"source",blobs)

    def test_remote_backend_configuration_rejected(self):
        blobs={p:b"content" for p in mod.CONFIG_PATHS}
        with tempfile.TemporaryDirectory() as d:
            root=Path(d)/"run"; module=mod.materialize_module(root,blobs)
            (module/"versions.tf").write_text('terraform { backend "s3" {} }')
            with self.assertRaisesRegex(mod.Refusal,"remote Terraform backend"):
                mod.reject_module_extras(root/"source",blobs)
        with tempfile.TemporaryDirectory() as d:
            root=Path(d)/"run"; module=mod.materialize_module(root,blobs); (module/"override.auto.tfvars").write_text("x")
            with self.assertRaisesRegex(mod.Refusal,"outside exact approved"): mod.reject_module_extras(root/"source",blobs)

    def test_state_and_tf_data_are_external(self):
        with tempfile.TemporaryDirectory() as d:
            source=Path(d)/"repo"; run=Path(d)/"external-run"; evidence=Path(d)/"evidence"; source.mkdir()
            for p in (run,evidence): mod.require_external(p,source)
            with self.assertRaisesRegex(mod.Refusal,"outside approved source"):
                mod.require_external(source/"state",source)

    def test_clean_source_preserved_pre_and_post(self):
        with patch.object(mod,"git",return_value=""):
            mod.require_clean_checkout(Path(".")); self.assertEqual(mod.ensure_clean_after(Path(".")),"clean")
        with patch.object(mod,"git",return_value=" M scripts/phase6/foundation/apply_foundation.py"):
            with self.assertRaisesRegex(mod.Refusal,"became dirty"): mod.ensure_clean_after(Path("."))

    def test_show_json_is_generated_from_exact_plan_without_json_input(self):
        with tempfile.TemporaryDirectory() as d:
            plan=Path(d)/"replacement.tfplan"; plan.write_bytes(b"plan-bytes")
            expected=self.plan_view(); fake=type("P",(),{"returncode":0,"stdout":json.dumps(expected),"stderr":""})()
            with patch.object(mod,"run",return_value=fake) as mocked:
                result=mod.derive_show_from_plan("terraform",plan,Path(d)/"module",Path(d),{})
            self.assertEqual(result,expected)
            self.assertIn(str(plan),mocked.call_args.args[0])
            self.assertIn("show",mocked.call_args.args[0])

    def test_terraform_show_process_failure_preserves_call_for_refusal_record(self):
        with tempfile.TemporaryDirectory() as d:
            proc=type("P",(),{"returncode":9,"stdout":"raw-json?","stderr":"bad plan"})()
            with patch.object(mod,"run",return_value=proc):
                with self.assertRaises(mod.ProcessRefusal) as caught: mod.derive_show_from_plan("terraform",Path(d)/"plan",Path(d)/"module",Path(d),{})
            self.assertEqual(caught.exception.process.stderr,"bad plan")

    def test_offline_audit_has_no_git_or_terraform_calls(self):
        with patch.object(mod,"run",side_effect=AssertionError("no external command")), patch.object(mod,"git",side_effect=AssertionError("no Git")):
            result=mod.offline_source_validation(Path(__file__).resolve().parents[3])
        self.assertEqual(result["status"],"OFFLINE_SOURCE_VALIDATED")
        self.assertFalse(result["planBinaryRequired"])

    def test_offline_validation_needs_no_saved_plan_binary(self):
        with tempfile.TemporaryDirectory() as d:
            root=Path(d); config={}
            for i,rel in enumerate(mod.CONFIG_PATHS):
                blob=f"config-{i}".encode(); p=root/rel; p.parent.mkdir(parents=True,exist_ok=True); p.write_bytes(blob)
                config[rel]=hashlib.sha256(blob).hexdigest()
            binding={"planSha256":mod.HISTORICAL_PLAN_SHA256,"region":mod.REGION,"availabilityZone":mod.AZ,
                "enableCluster":False,"terraformAwsProfile":mod.PROFILE,"planResourceActions":"22 create, 0 update, 0 delete",
                "noApply":True,"noRemoteState":True,"noCloudMutations":True,"configurationSha256":config}
            path=root/mod.BINDING_REL; path.parent.mkdir(parents=True,exist_ok=True); path.write_text(json.dumps(binding))
            result=mod.offline_source_validation(root)
            self.assertEqual(result["configurationFilesValidated"],14)
            self.assertFalse((root/"infra/terraform/phase6-ohio-candidate-20261112/foundation-20261112-final.tfplan").exists())

    def test_offline_validation_requires_exact_configuration_path_set(self):
        for mutation, message in (
            (lambda hashes: hashes.pop(mod.CONFIG_PATHS[0]), "exact allowlist"),
            (lambda hashes: hashes.update({"scripts/phase6/unrelated.py": "0" * 64}), "exact allowlist"),
            (lambda hashes: hashes.clear(), "exact allowlist"),
        ):
            with self.subTest(message=message), tempfile.TemporaryDirectory() as d:
                root=Path(d); config={}
                for i,rel in enumerate(mod.CONFIG_PATHS):
                    blob=f"config-{i}".encode(); p=root/rel; p.parent.mkdir(parents=True,exist_ok=True); p.write_bytes(blob)
                    config[rel]=hashlib.sha256(blob).hexdigest()
                binding={"planSha256":mod.HISTORICAL_PLAN_SHA256,"region":mod.REGION,"availabilityZone":mod.AZ,
                    "enableCluster":False,"terraformAwsProfile":mod.PROFILE,"planResourceActions":"22 create, 0 update, 0 delete",
                    "noApply":True,"noRemoteState":True,"noCloudMutations":True,"configurationSha256":config}
                mutation(binding["configurationSha256"])
                path=root/mod.BINDING_REL; path.parent.mkdir(parents=True,exist_ok=True); path.write_text(json.dumps(binding))
                with self.assertRaisesRegex(mod.Refusal,message): mod.offline_source_validation(root)

    def test_offline_validation_rejects_invalid_hash_mapping_before_iteration(self):
        for invalid in (None, [], "not-an-object", {p: None for p in mod.CONFIG_PATHS},
                        {p: "A" * 64 for p in mod.CONFIG_PATHS},
                        {p: "0" * 63 for p in mod.CONFIG_PATHS},
                        {p: "g" * 64 for p in mod.CONFIG_PATHS}):
            with self.subTest(invalid_type=type(invalid).__name__), tempfile.TemporaryDirectory() as d:
                root=Path(d)
                binding={"planSha256":mod.HISTORICAL_PLAN_SHA256,"region":mod.REGION,"availabilityZone":mod.AZ,
                    "enableCluster":False,"terraformAwsProfile":mod.PROFILE,"planResourceActions":"22 create, 0 update, 0 delete",
                    "noApply":True,"noRemoteState":True,"noCloudMutations":True,"configurationSha256":invalid}
                path=root/mod.BINDING_REL; path.parent.mkdir(parents=True,exist_ok=True); path.write_text(json.dumps(binding))
                with self.assertRaises(mod.Refusal): mod.offline_source_validation(root)

    def test_approval_rejects_wrong_source_commit_and_script_hash(self):
        config={p:"0"*64 for p in mod.CONFIG_PATHS}
        approval={"humanApproved":True,"scope":mod.SCOPE,"approvedSourceCommit":"b"*40,
            "scriptSha256":"c"*64,"configurationSha256":config,"account":mod.ACCOUNT,"profile":mod.PROFILE,
            "region":mod.REGION,"availabilityZone":mod.AZ,"moduleRelativePath":mod.MODULE_REL}
        with self.assertRaisesRegex(mod.Refusal,"source HEAD"): mod.validate_approval_record(approval,"a"*40,"c"*64)
        approval["approvedSourceCommit"]="a"*40
        with self.assertRaisesRegex(mod.Refusal,"script hash"): mod.validate_approval_record(approval,"a"*40,"d"*64)

    def test_partial_and_timeout_result_records_bind_source_plan_script_time(self):
        with tempfile.TemporaryDirectory() as d:
            ev=Path(d); start=mod.utcnow(); rec=mod.metadata("FOUNDATION_APPLY_TIMEOUT",start,Path(d),"a"*40,"b"*64,"c"*64,{"x":"d"*64})
            rec.update(exitCode=124,partialResourcesPossible=True,retryOrRecovery=False)
            mod.write_json(ev/"result.json",rec)
            out=json.loads((ev/"result.json").read_text())
            self.assertEqual(out["sourceCommit"],"a"*40); self.assertEqual(out["planSha256"],"b"*64)
            self.assertEqual(out["scriptSha256"],"c"*64); self.assertIn("startedAtUtc",out); self.assertIn("endedAtUtc",out)

    def _execution_fixture(self, temp):
        base=Path(temp); root=base/"approved-source"; root.mkdir()
        run_dir=base/"external-run"; blobs={p:(b"approved:"+p.encode()) for p in mod.CONFIG_PATHS}
        module=mod.materialize_module(run_dir,blobs); tf_data=run_dir/"terraform-data"; tf_data.mkdir()
        plan=base/"replacement.tfplan"; plan.write_bytes(b"reviewed replacement plan")
        approval_path=base/"approval.json"
        config={p:hashlib.sha256(v).hexdigest() for p,v in blobs.items()}
        source="a"*40; script_hash=hashlib.sha256(SCRIPT.read_bytes()).hexdigest()
        view=self.plan_view(data=True)
        approval={"humanApproved":True,"scope":mod.SCOPE,"approvedSourceCommit":source,"scriptSha256":script_hash,
            "configurationSha256":config,"account":mod.ACCOUNT,"profile":mod.PROFILE,"region":mod.REGION,
            "availabilityZone":mod.AZ,"moduleRelativePath":mod.MODULE_REL,"modulePath":str(module),
            "runDirectory":str(run_dir),"tfDataDir":str(tf_data),"planSha256":hashlib.sha256(plan.read_bytes()).hexdigest(),
            "canonicalPlanJsonSha256":mod.canonical_json_hash(view),"terraformVersion":"1.17.0"}
        for key in ("terraformExecutable","awsExecutable"):
            tool=base/(key+".exe"); tool.write_bytes(key.encode()); approval[key]=str(tool); approval[key+"Sha256"]=hashlib.sha256(key.encode()).hexdigest()
        approval_path.write_text(json.dumps(approval))
        args=SimpleNamespace(plan=str(plan),approval=str(approval_path),run_dir=str(run_dir),
            evidence_dir=str(base/"external-evidence"),human_approved=True,timeout=20)
        def committed(_root,_commit,rel): return SCRIPT.read_bytes() if rel==mod.SCRIPT_REL else blobs[rel]
        return root,run_dir,module,tf_data,plan,approval,args,source,script_hash,view,committed

    def test_execute_uses_dynamic_plan_show_and_external_state_with_mocks(self):
        with tempfile.TemporaryDirectory() as d:
            root,run_dir,module,tf_data,plan,approval,args,source,script_hash,view,committed=self._execution_fixture(d)
            materialized={p.relative_to(run_dir/"source").as_posix() for p in (run_dir/"source").rglob("*") if p.is_file()}
            self.assertEqual(materialized,set(mod.MODULE_FILES))
            self.assertEqual(len(materialized),7)
            self.assertFalse(any("/emr/" in p for p in materialized))
            def fake_run(argv,**kw):
                if "show" in argv: return SimpleNamespace(returncode=0,stdout=json.dumps(view),stderr="")
                if "version" in argv: return SimpleNamespace(returncode=0,stdout=json.dumps({"terraform_version":"1.17.0"}),stderr="")
                if argv[0]==approval["awsExecutable"]: return SimpleNamespace(returncode=0,stdout=json.dumps({"Account":mod.ACCOUNT}),stderr="")
                if "apply" in argv: return SimpleNamespace(returncode=0,stdout="created resources",stderr="")
                raise AssertionError(argv)
            def fake_git(_root,*parts,binary=False):
                if parts[:2]==("rev-parse","HEAD"): return source
                if parts[0]=="status": return ""
                raise AssertionError(parts)
            with patch.dict(os.environ,{"SCHOLARCHAIN_HUMAN_APPROVED":"YES"}), \
                 patch.object(mod,"git",side_effect=fake_git), patch.object(mod,"committed_bytes",side_effect=committed), \
                 patch.object(mod,"run",side_effect=fake_run) as mocked:
                result=mod.execute(root,args,mod.utcnow())
            self.assertEqual(result,0)
            self.assertFalse((root/"terraform.tfstate").exists())
            self.assertEqual((module/"terraform.tfstate").exists(),False)  # mocked apply creates no fake state
            rec=json.loads((Path(args.evidence_dir)/"result.json").read_text())
            self.assertEqual(rec["status"],"FOUNDATION_APPLY_SUCCEEDED")
            self.assertEqual(rec["sourceCheckoutPostcheck"],"clean")
            self.assertEqual(rec["planSha256"],approval["planSha256"])
            self.assertTrue(any("show" in c.args[0] and str(plan) in c.args[0] for c in mocked.call_args_list))

    def test_execute_rejects_historical_plan_hash_before_any_show_or_aws(self):
        with tempfile.TemporaryDirectory() as d:
            root,run_dir,module,tf_data,plan,approval,args,source,script_hash,view,committed=self._execution_fixture(d)
            plan.write_bytes(b"historical bytes"); approval["planSha256"]=mod.HISTORICAL_PLAN_SHA256
            approval["historicalPlanSha256"]=mod.HISTORICAL_PLAN_SHA256; args.plan=str(plan)
            approval_path=Path(args.approval); approval_path.write_text(json.dumps(approval))
            def fake_git(_root,*parts,binary=False):
                if parts[:2]==("rev-parse","HEAD"): return source
                if parts[0]=="status": return ""
                raise AssertionError(parts)
            with patch.dict(os.environ,{"SCHOLARCHAIN_HUMAN_APPROVED":"YES"}), \
                 patch.object(mod,"git",side_effect=fake_git), patch.object(mod,"committed_bytes",side_effect=committed), \
                 patch.object(mod,"run",side_effect=AssertionError("no terraform/aws before hash refusal")):
                with self.assertRaisesRegex(mod.Refusal,"external plan hash"):
                    mod.execute(root,args,mod.utcnow())

    def test_execute_requires_explicit_flag_and_environment_before_commands(self):
        with tempfile.TemporaryDirectory() as d:
            root,_,_,_,_,_,args,_,_,_,_=self._execution_fixture(d); args.human_approved=False
            with patch.dict(os.environ,{},clear=True), patch.object(mod,"git",side_effect=AssertionError("should fail before Git")):
                with self.assertRaisesRegex(mod.Refusal,"both --human-approved"):
                    mod.execute(root,args,mod.utcnow())

if __name__ == "__main__": unittest.main(verbosity=2)
