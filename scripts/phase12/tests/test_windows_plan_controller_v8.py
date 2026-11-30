"""Offline regressions for the native Phase 12 plan-only controller contract."""
import hashlib
import importlib.util
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import tempfile
import unittest
from unittest.mock import patch


PHASE = Path(__file__).resolve().parents[1]


def load(name, path):
    spec = importlib.util.spec_from_file_location(name, path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


approval = load("v8_approval", PHASE / "approval.py")
planner = load("v8_windows_plan", PHASE / "windows-plan.py")
context = load("v8_windows_context", PHASE / "windows-runtime-context.py")


class WindowsPlanControllerV8Tests(unittest.TestCase):
    def test_extracted_context_preserves_environment_and_tool_pins(self):
        previous = load("v7_windows_plan", PHASE.parents[2] / "composed-source-v7-windows" / "scripts" / "phase12" / "windows-plan.py")
        with patch.dict(os.environ, {
            "SystemRoot": r"C:\Windows", "WINDIR": r"C:\Windows", "USERPROFILE": r"C:\Users\fixture",
            "HOMEDRIVE": "C:", "HOMEPATH": r"\Users\fixture", "APPDATA": r"C:\Users\fixture\AppData\Roaming",
            "LOCALAPPDATA": r"C:\Users\fixture\AppData\Local", "AWS_ACCESS_KEY_ID": "never-copy",
        }, clear=True):
            self.assertEqual(context.windows_env("fixture", "us-east-2", r"C:\tf-data"),
                             previous._windows_env("fixture", "us-east-2", r"C:\tf-data"))
        self.assertNotIn("AWS_ACCESS_KEY_ID", context.windows_env("fixture", "us-east-2", r"C:\tf-data"))
        self.assertEqual(planner.BINARIES, context.BINARIES)
        self.assertEqual(set(context.BINARIES), {"python", "git", "terraform", "aws", "taskkill"})

    def test_fixed_outer_and_inner_plan_bounds(self):
        self.assertEqual(planner.NATIVE_PLAN_OUTER_SECONDS, 900)
        self.assertEqual(planner.NATIVE_PLAN_INNER_MAX_SECONDS, 840)
        self.assertEqual(planner.KNOWN_STATE_PLAN_SECONDS, 1200)
        self.assertEqual(planner.KNOWN_STATE_RESERVE_SECONDS, 60)
        human = {"kind": "PHASE12_KNOWN_STATE_REFRESH_PLAN", "status": "HUMAN_APPROVED_KNOWN_STATE_REFRESH_PLAN_ONLY", "refresh_authorized": True}
        coordinated = {**human, "status": approval.COORDINATOR_PLAN_STATUS}
        self.assertEqual(planner.select_plan_policy(human), (True, 1200, 60))
        self.assertEqual(planner.select_plan_policy(coordinated), (True, 1200, 60))
        with self.assertRaises(planner.Refused):
            planner.select_plan_policy({**coordinated, "refresh_authorized": False})
        with self.assertRaises(planner.Refused):
            planner.select_plan_policy({**coordinated, "status": "HUMAN_APPROVED_EXACT_SAVED_PLAN_APPLY"})

    def test_coordinator_record_binds_canonical_exact_plan_request(self):
        with tempfile.TemporaryDirectory() as temp:
            decision_path = Path(temp) / "decision.json"
            request = {
                "kind": "PHASE12_KNOWN_STATE_REFRESH_PLAN",
                "status": approval.COORDINATOR_PLAN_STATUS,
                "refresh_authorized": True,
                "source_sha": "a" * 40,
                "source_tree_sha": "b" * 40,
                "region": "us-east-2",
                "account": "123456789012",
                "principal_arn": "arn:aws:iam::123456789012:role/TestPlanOnly",
                "expires_at": "2030-01-01T00:00:00Z",
                "tfvars_sha256": "c" * 64,
                "backend_receipt_sha256": "d" * 64,
                "configuration_sha256": "e" * 64,
                "provider_lock_sha256": "f" * 64,
                "max_runtime_seconds": 840,
                "max_gross_cost_usd": 25,
                "plan_output_path": str(Path(temp) / "plan.tfplan"),
            }
            canonical = json.dumps(request, sort_keys=True, separators=(",", ":"), ensure_ascii=False, allow_nan=False).encode("utf-8")
            decision = {
                "schema": approval.COORDINATOR_DECISION_SCHEMA,
                "decision_kind": "PHASE12_KNOWN_STATE_REFRESH_PLAN_ONLY",
                "approval_status": approval.COORDINATOR_PLAN_STATUS,
                "authority_source": "COORDINATOR_REPORTED_STANDING_USER_DIRECTION",
                "standing_authority_reference": approval.COORDINATOR_STANDING_AUTHORITY_REFERENCE,
                "human_personally_reviewed_request": False,
                "request_binding": request,
                "request_binding_sha256": hashlib.sha256(canonical).hexdigest(),
            }
            decision_path.write_text(json.dumps(decision, sort_keys=True), encoding="utf-8")
            approval_obj = {
                **request,
                "coordinator_decision_path": str(decision_path),
                "coordinator_decision_sha256": hashlib.sha256(decision_path.read_bytes()).hexdigest(),
            }
            self.assertIsNone(approval.verify_coordinator_plan_decision(approval_obj))
            wrong = {**approval_obj, "coordinator_decision_sha256": "0" * 64}
            with self.assertRaises(approval.Invalid):
                approval.verify_coordinator_plan_decision(wrong)
            changed_request = {**approval_obj, "source_sha": "9" * 40}
            with self.assertRaises(approval.Invalid):
                approval.verify_coordinator_plan_decision(changed_request)

    def test_apply_never_accepts_coordinator_plan_status(self):
        with self.assertRaises(approval.Invalid):
            approval.validate_plan_authority(
                {"kind": "PHASE12_KNOWN_STATE_REFRESH_PLAN", "status": approval.COORDINATOR_PLAN_STATUS,
                 "refresh_authorized": True}, "apply", "scholarchain.phase12.backend-state.v1")
        self.assertEqual(
            approval.validate_plan_authority(
                {"kind": "PHASE12_APPLY", "status": "HUMAN_APPROVED_EXACT_SAVED_PLAN_APPLY",
                 "max_runtime_seconds": 300}, "apply", "scholarchain.phase12.backend-state.v1")["runtime"],
            300)

    def test_refresh_argv_and_plan_shell_route_are_bounded(self):
        argv = planner.build_plan_argv(Path("terraform.exe"), Path("C:/source/infra"),
                                       "C:/evidence/state.tfstate", Path("tfvars.json"), Path("plan.tfplan"), refresh=True)
        self.assertIn("-refresh=true", argv)
        self.assertIn("-lock-timeout=5s", argv)
        self.assertIn("-parallelism=1", argv)
        self.assertNotIn("apply", argv)
        source = (PHASE / "plan.sh").read_text(encoding="utf-8")
        self.assertIn("--timeout 900", source)
        self.assertIn("windows-plan.py", source)
        self.assertIn("--deadline", source)

    @unittest.skipUnless(os.name == "nt", "native Windows source/Job Object integration")
    def test_plan_shell_runs_real_bound_source_under_outer_job_with_fake_aws_tf(self):
        with tempfile.TemporaryDirectory(prefix="phase12-plan-v8-") as temp:
            work = Path(temp)
            repo = work / "source"
            phase = repo / "scripts" / "phase12"
            phase.mkdir(parents=True)
            tfroot = repo / "infra" / "terraform" / "phase12-local-20261118"
            tfroot.mkdir(parents=True)
            for name in ("approval.py", "receipts.py", "bounded-command.py", "windows-plan.py",
                         "windows-runtime-context.py", "common.sh", "plan.sh"):
                shutil.copy2(PHASE / name, phase / name)
            shutil.copy2(PHASE.parents[1] / "infra" / "terraform" / "phase12-local-20261118" / ".terraform.lock.hcl",
                         tfroot / ".terraform.lock.hcl")
            (tfroot / "runtime.tf").write_text('terraform {}\n', encoding="utf-8")

            compiler = Path(r"C:\Windows\Microsoft.NET\Framework64\v4.0.30319\csc.exe")
            self.assertTrue(compiler.is_file())
            fake_bin = work / "fake-bin"
            fake_bin.mkdir()
            calls = work / "fake-tool-calls.txt"
            csharp = work / "fake-tools.cs"
            csharp.write_text(r'''using System; using System.IO; using System.Reflection;
class FakeTool { static int Main(string[] a) {
 string n=Path.GetFileName(Assembly.GetExecutingAssembly().Location).ToLowerInvariant();
 File.AppendAllText(@"''' + str(calls) + r'''", n+" "+String.Join(" ",a)+"\n");
 if(n=="fake-aws.exe") { Console.WriteLine("{\"Account\":\"123456789012\",\"Arn\":\"arn:aws:iam::123456789012:role/FixturePlanRunner\"}"); return 0; }
 if(n=="fake-terraform.exe") {
   if(Array.IndexOf(a,"plan")>=0) { foreach(string x in a) if(x.StartsWith("-out=")) File.WriteAllText(x.Substring(5),"synthetic saved plan"); return 2; }
   if(Array.IndexOf(a,"show")>=0) { Console.Write("{\"format_version\":\"1.2\",\"resource_changes\":[]}"); return 0; }
 }
 return 9; } }''', encoding="utf-8")
            fake_aws, fake_tf = fake_bin / "fake-aws.exe", fake_bin / "fake-terraform.exe"
            for output in (fake_aws, fake_tf):
                built = subprocess.run([str(compiler), "/nologo", "/target:exe", "/out:" + str(output), str(csharp)],
                                       capture_output=True, text=True, timeout=30, check=False)
                self.assertEqual(0, built.returncode, built.stdout + built.stderr)

            context_path = phase / "windows-runtime-context.py"
            context_text = context_path.read_text(encoding="utf-8")
            for key, old_path, old_hash, new_path in (
                ("terraform", r"C:\Users\shaza\Tools\Terraform\1.17.0\terraform.exe",
                 "ea648bfb3d3db4a331e66ecb4cddeb2c5c250e9dc3886fc49ba136de56fefa68", fake_tf),
                ("aws", r"C:\Users\shaza\AppData\Local\Programs\Amazon\AWSCLIV2\aws.exe",
                 "a7396ba231e73fa9f3126486154301d15a1128780bc8cf27a7823658279a5b8d", fake_aws),
            ):
                context_text = context_text.replace(old_path, str(new_path))
                context_text = context_text.replace(old_hash, hashlib.sha256(new_path.read_bytes()).hexdigest())
            context_path.write_text(context_text, encoding="utf-8")
            context_hash = hashlib.sha256(context_path.read_bytes()).hexdigest()
            bounded_path = phase / "bounded-command.py"
            bounded_text = bounded_path.read_text(encoding="utf-8").replace(
                "e4f483fe4217f426190206d3121870d8a981d52fce14d3e9373a3f8a6063bf19", context_hash)
            bounded_path.write_text(bounded_text, encoding="utf-8")
            bounded_hash = hashlib.sha256(bounded_path.read_bytes()).hexdigest()
            planner_path = phase / "windows-plan.py"
            planner_text = planner_path.read_text(encoding="utf-8")
            planner_text = planner_text.replace("e4f483fe4217f426190206d3121870d8a981d52fce14d3e9373a3f8a6063bf19", context_hash)
            planner_text = planner_text.replace(planner.EXPECTED["bounded-command.py"], bounded_hash)
            planner_path.write_text(planner_text, encoding="utf-8")

            git = Path(context.BINARIES["git"][0])
            git_env = {key: value for key, value in os.environ.items() if not key.startswith("GIT_CONFIG")}
            for args in (("init", "--quiet", "--initial-branch=main"), ("add", "-A")):
                proc = subprocess.run([str(git), "-C", str(repo), *args], env=git_env, capture_output=True, text=True, timeout=30, check=False)
                self.assertEqual(0, proc.returncode, proc.stderr)
            commit = subprocess.run([str(git), "-c", "user.name=Phase12 Fixture", "-c", "user.email=fixture@example.invalid",
                                     "-c", "commit.gpgsign=false", "-C", str(repo), "commit", "--quiet", "-m", "synthetic plan fixture"],
                                    env=git_env, capture_output=True, text=True, timeout=30, check=False)
            self.assertEqual(0, commit.returncode, commit.stderr)
            source_sha = subprocess.run([str(git), "-C", str(repo), "rev-parse", "--verify", "HEAD"],
                                        env=git_env, capture_output=True, text=True, check=True).stdout.strip()
            tree_sha = subprocess.run([str(git), "-C", str(repo), "rev-parse", "--verify", "HEAD^{tree}"],
                                      env=git_env, capture_output=True, text=True, check=True).stdout.strip()

            state_dir = work / "state"; state_dir.mkdir()
            state_path = state_dir / "terraform.tfstate"
            state_path.write_text('{"version":4,"terraform_version":"1.17.0","lineage":"fixture-lineage","serial":9,"resources":[]}', encoding="utf-8")
            tfdata = work / "tfdata"; tfdata.mkdir()
            cygpath=Path(r"C:\Program Files\Git\usr\bin\cygpath.exe")
            def posix(path):
                result=subprocess.run([str(cygpath),"-u",str(path)],capture_output=True,text=True,timeout=5,check=False)
                self.assertEqual(0,result.returncode,result.stderr)
                return result.stdout.strip()
            metadata = {"version":3,"backend":{"type":"local","config":{"path":str(state_path)}}}
            metadata_path = tfdata / "terraform.tfstate"
            metadata_path.write_text(json.dumps(metadata, sort_keys=True), encoding="utf-8")
            tfvars = work / "fixture.tfvars.json"; tfvars.write_text("{}\n", encoding="utf-8")
            output_dir = work / "plans"; output_dir.mkdir()
            state_doc = {"schema":"scholarchain.phase12.backend-state.v1","backend_type":"local",
                         "backend_key":str(state_path),"state_path":str(state_path),"tf_data_dir":tfdata.as_posix(),
                         "backend_metadata_sha256":hashlib.sha256(metadata_path.read_bytes()).hexdigest(),
                         "workspace":"default","account":"123456789012","region":"us-east-2",
                         "state_lineage":"fixture-lineage","serial":9,
                         "state_sha256":hashlib.sha256(state_path.read_bytes()).hexdigest(),
                         "backend_configuration_sha256":approval.config_hash(tfroot),"observed_at":"2026-11-25T12:00:00Z"}
            backend = work / "backend.json"; backend.write_text(json.dumps(state_doc, sort_keys=True), encoding="utf-8")
            expires = "2030-01-01T00:00:00Z"

            def make_approval(output, corrupt_decision=False, wrong_source=False, wrong_authority=False):
                request = {"kind":"PHASE12_KNOWN_STATE_REFRESH_PLAN",
                           "status":approval.COORDINATOR_PLAN_STATUS,"refresh_authorized":True,
                           "source_sha":("0"*40 if wrong_source else source_sha),"source_tree_sha":tree_sha,"expires_at":expires,
                           "account":"123456789012","region":"us-east-2",
                           "principal_arn":"arn:aws:iam::123456789012:role/FixturePlanRunner",
                           "aws_profile":"fixture-profile","provider_lock_sha256":hashlib.sha256((tfroot/".terraform.lock.hcl").read_bytes()).hexdigest(),
                           "tfvars_sha256":hashlib.sha256(tfvars.read_bytes()).hexdigest(),
                           "backend_receipt_sha256":hashlib.sha256(backend.read_bytes()).hexdigest(),
                           "configuration_sha256":approval.config_hash(tfroot),
                           "terraform_binary_sha256":hashlib.sha256(fake_tf.read_bytes()).hexdigest(),
                           "aws_cli_binary_sha256":hashlib.sha256(fake_aws.read_bytes()).hexdigest(),
                           "tf_data_dir":tfdata.as_posix(),"backend_metadata_sha256":state_doc["backend_metadata_sha256"],
                           "max_runtime_seconds":840,"max_gross_cost_usd":25,"plan_output_path":str(output)}
                decision_path=work/"coordinator-decision.json"
                canonical=json.dumps(request,sort_keys=True,separators=(",",":"),ensure_ascii=False,allow_nan=False).encode()
                decision={"schema":approval.COORDINATOR_DECISION_SCHEMA,"decision_kind":"PHASE12_KNOWN_STATE_REFRESH_PLAN_ONLY",
                          "approval_status":approval.COORDINATOR_PLAN_STATUS,
                          "authority_source":("UNRECOGNIZED_AUTHORITY" if wrong_authority else "COORDINATOR_REPORTED_STANDING_USER_DIRECTION"),
                          "standing_authority_reference":approval.COORDINATOR_STANDING_AUTHORITY_REFERENCE,
                          "human_personally_reviewed_request":False,"request_binding":request,
                          "request_binding_sha256":hashlib.sha256(canonical).hexdigest()}
                decision_bytes=json.dumps(decision,sort_keys=True).encode()
                decision_path.write_bytes(decision_bytes)
                if corrupt_decision: decision_path.write_bytes(decision_bytes+b" ")
                full={**request,"coordinator_decision_path":str(decision_path),
                      "coordinator_decision_sha256":hashlib.sha256(decision_bytes).hexdigest()}
                path=work/(output.stem+".approval.json"); path.write_text(json.dumps(full,sort_keys=True),encoding="utf-8")
                return path,hashlib.sha256(path.read_bytes()).hexdigest(),decision_path

            bash=Path(r"C:\Program Files\Git\bin\bash.exe")
            self.assertTrue(bash.is_file())
            cygpath=Path(r"C:\Program Files\Git\usr\bin\cygpath.exe")
            def posix(path):
                result=subprocess.run([str(cygpath),"-u",str(path)],capture_output=True,text=True,timeout=5,check=False)
                self.assertEqual(0,result.returncode,result.stderr)
                return result.stdout.strip()
            env=os.environ.copy()
            for key in list(env):
                if key.startswith("AWS_"): env.pop(key,None)
            output_plan=output_dir/"ok.tfplan"
            env.update({"AWS_PROFILE":"fixture-profile","AWS_REGION":"us-east-2",
                        "PHASE12_PLAN_FILE":posix(output_plan),"PHASE12_BACKEND_RECEIPT":posix(backend),
                        "PHASE12_TFVARS_FILE":posix(tfvars),"PHASE12_TF_DATA_DIR":posix(tfdata)})
            approval_path,approval_hash,_=make_approval(output_plan)
            env["PHASE12_PLAN_APPROVAL"]=str(approval_path);env["PHASE12_PLAN_APPROVAL_SHA256"]=approval_hash
            success=subprocess.run([str(bash),"--noprofile","--norc",posix(phase/"plan.sh")],cwd=repo,env=env,
                                   capture_output=True,text=True,timeout=1000,check=False)
            outer_stdout=Path(str(output_plan)+".windows-plan.stdout.log")
            outer_stderr=Path(str(output_plan)+".windows-plan.stderr.log")
            details=success.stdout+success.stderr
            if outer_stdout.exists(): details += "\nOUTER_STDOUT:\n"+outer_stdout.read_text(encoding="utf-8",errors="replace")
            if outer_stderr.exists(): details += "\nOUTER_STDERR:\n"+outer_stderr.read_text(encoding="utf-8",errors="replace")
            preflight_stderr=Path(str(output_plan)+".preflight.stderr")
            if preflight_stderr.exists(): details += "\nPREFLIGHT_STDERR:\n"+preflight_stderr.read_text(encoding="utf-8",errors="replace")
            self.assertEqual(0,success.returncode,details)
            self.assertTrue(output_plan.is_file())
            self.assertTrue(Path(str(output_plan)+".receipt").is_file())
            call_rows=calls.read_text(encoding="utf-8").splitlines()
            self.assertEqual(sum(row.startswith("fake-aws.exe ") for row in call_rows),1,call_rows)
            self.assertEqual(sum(row.startswith("fake-terraform.exe ") for row in call_rows),2,call_rows)
            self.assertTrue(any("sts get-caller-identity" in row for row in call_rows),call_rows)
            self.assertTrue(any("-refresh=true" in row and "-parallelism=1" in row for row in call_rows),call_rows)

            def rejected_attempt(label, approval_file, approval_digest, *, mutate_state=False):
                target=output_dir/(label+".tfplan")
                run_env=env.copy()
                run_env["PHASE12_PLAN_FILE"]=posix(target)
                run_env["PHASE12_PLAN_APPROVAL"]=str(approval_file)
                run_env["PHASE12_PLAN_APPROVAL_SHA256"]=approval_digest
                calls.write_text("",encoding="utf-8")
                if mutate_state:
                    state_path.write_text('{"version":4,"terraform_version":"1.17.0","lineage":"wrong-lineage","serial":10,"resources":[]}',encoding="utf-8")
                result=subprocess.run([str(bash),"--noprofile","--norc",posix(phase/"plan.sh")],cwd=repo,env=run_env,
                                      capture_output=True,text=True,timeout=1000,check=False)
                rows=calls.read_text(encoding="utf-8").splitlines() if calls.exists() else []
                self.assertNotEqual(0,result.returncode,label+" unexpectedly reached success")
                self.assertEqual([],rows,label+" crossed fake AWS/Terraform boundary: "+repr(rows))

            bad_source=output_dir/"bad-source.tfplan"
            ap,ah,_=make_approval(bad_source,wrong_source=True)
            rejected_attempt("wrong-source",ap,ah)
            bad_decision=output_dir/"bad-decision.tfplan"
            ap,ah,dp=make_approval(bad_decision)
            dp.write_bytes(dp.read_bytes()+b" ")
            rejected_attempt("wrong-decision",ap,ah)
            bad_authority=output_dir/"bad-authority.tfplan"
            ap,ah,_=make_approval(bad_authority,wrong_authority=True)
            rejected_attempt("wrong-authority",ap,ah)
            bad_state=output_dir/"bad-state.tfplan"
            ap,ah,_=make_approval(bad_state)
            rejected_attempt("wrong-state",ap,ah,mutate_state=True)


if __name__ == "__main__":
    unittest.main()
