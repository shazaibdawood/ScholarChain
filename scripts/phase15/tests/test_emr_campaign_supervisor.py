import importlib.util
import hashlib
import tempfile
import time
import json
import os
import subprocess
import sys
import io
import shutil
from contextlib import redirect_stdout
from unittest.mock import patch
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path

SOURCE = Path(__file__).parents[1] / "emr_campaign_supervisor.py"
spec = importlib.util.spec_from_file_location("emr_campaign_supervisor_tested", SOURCE)
mod = importlib.util.module_from_spec(spec)
spec.loader.exec_module(mod)


def H(n): return format(n, "064x")


def request():
    root = r"C:\isolated\source"
    plan = r"C:\\evidence\\plan.tfplan"
    receipt = plan + ".receipt.txt"
    plan_json = plan + ".json"
    evidence = r"C:\\evidence\\campaign01"
    bash = r"C:\Git\bin\bash.exe"
    env = {
        "PHASE12_PLAN_FILE": plan,
        "PHASE12_PLAN_RECEIPT": receipt,
        "PHASE12_DEPLOY_SIGNOFF": r"C:\\evidence\\signoff.json",
        "PHASE12_TFVARS_FILE": r"C:\\evidence\\vars.json",
        "PHASE12_BACKEND_RECEIPT": r"C:\\evidence\\backend.json",
        "PHASE12_DEPLOYMENT_MANIFEST": r"C:\\evidence\\descriptor.json",
        "PHASE12_APPLY_APPROVAL": r"C:\\evidence\\apply-approval.json",
        "PHASE12_PLAN_JSON": plan_json,
        "PHASE12_PLAN_REVIEW": r"C:\\evidence\\review.json",
        "PHASE12_DEPLOY_EVIDENCE_DIR": evidence + r"\\apply",
        "PHASE12_TF_DATA_DIR": r"C:\\tfdata",
        "AWS_PROFILE": "scholarchain-readiness",
        "AWS_REGION": "us-east-2",
    }
    original_arm = datetime.now(timezone.utc) - timedelta(seconds=120)
    original_end = original_arm + timedelta(seconds=8100)
    doc = {
        "schema": mod.SCHEMA,
        "approvalStatus": "HUMAN_APPROVED_EXACT_CAMPAIGN",
        "approvalSha256": None,
        "expiresUtc": original_end.isoformat().replace("+00:00", "Z"),
        "account": "001531385091",
        "profile": "scholarchain-readiness",
        "region": "us-east-2",
        "principalArn": "arn:aws:sts::001531385091:assumed-role/AccountFullAccessRole/session",
        "source": {"commit": "a" * 40, "tree": "b" * 40, "root": root, "clean": True},
        "plan": {"path": plan, "sha256": H(1), "receiptPath": receipt, "receiptSha256": H(2), "safeShowJsonPath": plan_json, "safeShowJsonSha256": H(3)},
        "runtime": {"terraformConfigurationSha256": H(4), "tfvarsSha256": H(5), "providerLockSha256": H(6), "backendReceiptSha256": H(7), "stateSha256": H(8), "stateLineage": "c420e3f2-41f5-b3d5-12f0-01bb6c4e8943", "stateSerial": 176, "tfDataDir": r"C:\\tfdata", "workspace": "default"},
        "apply": {"argv": [bash, str(Path(root) / "scripts" / "phase12" / "deploy.sh")], "workingDirectory": root, "environment": env, "maxRuntimeSeconds": 1800, "maxStabilizationSeconds": 600},
        "campaign": {"originalArmStartedUtc": original_arm.isoformat().replace("+00:00", "Z"), "maxSeconds": 8100, "stopByElapsedSeconds": 7200, "stopBudgetSeconds": 900, "stopTailSeconds": 300, "noClockReset": True, "creationWindowMaxSeconds": 1800, "abCompletionSignalPath": evidence + r"\ab-completion.actual.json", "abLiveRunnerPath": root + r"\experiments\phase15\live_runner.py", "abLiveRunnerSha256":H(20), "abRunIds":{"A":"run-a","B":"run-b"}, "abExperimentIds":{"A":"phase15-A","B":"phase15-B"}, "abSourceSha256":H(21), "abDatasetSha256ByProfile":{"A":H(22),"B":H(23)}},
        "cluster": {"name": "scholarchain-course-hadoop-spark", "ownershipTags": {"CostCenter": "course-project", "Course": "CS441", "Environment": "course", "Expires": "human-managed", "GitSHA": "8780c115d5ac27563ab692809d8c61dc77ed337c", "Owner": "scholarchain", "Project": "scholarchain"}, "terminationProtectionChangeApproved": True, "clusterTerminationApproved": True},
        "approval": {"sourcePersonalPlanSignoffSha256": H(9), "planReviewSha256": H(10), "deploymentDescriptorSha256": H(11), "applyApprovalSha256": H(12)},
        "evidenceRoot": evidence,
        "runtimeBindings": {"pythonPath": r"C:\\Python314\\python.exe", "pythonSha256": H(13), "bashPath": bash, "bashSha256": H(14), "awsCliPath": r"C:\\AWS\\aws.exe", "awsCliSha256": H(15), "boundedCommandPath": root + r"\\scripts\\phase12\\bounded-command.py", "boundedCommandSha256": H(16), "runtimeContextPath": root + r"\\scripts\\phase12\\windows-runtime-context.py", "runtimeContextSha256": H(17), "stopCliPath": root + r"\\scripts\\phase15\\runtime_stop_emr_only_cli.py", "stopCliSha256": H(18), "sourceSupervisorSha256": H(19)},
    }
    doc["approvalSha256"] = mod.digest_doc(doc)
    return doc


class Clock:
    def __init__(self): self.value = 1000.0
    def __call__(self): return self.value
    def advance(self, seconds): self.value += seconds


class FakePort:
    def __init__(self, rows=None, apply_result=None, stop_result=None, clock=None, wait_result=None, wait_error=False, discover_error_on=None):
        self.rows = rows if rows is not None else []
        self.apply_result = apply_result or {"exitCode": 0, "timedOut": False, "childPid": 500}
        self.stop_result = stop_result or {"complete": True, "terminalState": "TERMINATED", "calls": 8, "mutationAttempts": 2}
        self.stops = []
        self.events = []
        self.clock = clock
        self.deadlines = []
        self.wait_result=wait_result or {"status":"AB_ATTEMPTS_FINISHED","receiptSha256":H(21)}
        self.wait_error=wait_error; self.discover_error_on=discover_error_on; self.discover_count=0
    def preflight_identity(self, doc, deadline):
        self.events.append("identity")
        return {"Account": doc["account"], "Arn": doc["principalArn"]}
    def wait_for_ab(self, doc, approval_sha256, deadline, not_before_utc, cluster_row):
        self.events.append("wait-ab")
        self.wait_cluster=cluster_row
        if self.wait_error: raise RuntimeError("synthetic bounded wait failure")
        return self.wait_result
    def apply(self, doc, approval_sha256, deadline):
        self.apply_calls = getattr(self, "apply_calls", 0) + 1
        self.events.append("apply")
        self.deadlines.append(deadline)
        if self.clock: self.clock.advance(10)
        return self.apply_result
    def discover(self, doc, created_after, created_before, deadline):
        self.events.append("discover")
        self.discover_count+=1
        if self.discover_count==self.discover_error_on: raise RuntimeError("synthetic discovery failure")
        self.created_after = created_after
        self.created_before = created_before
        self.deadlines.append(deadline)
        return self.rows
    def stop_owned(self, doc, cluster, deadline):
        self.events.append("stop")
        self.stops.append((cluster, deadline))
        return self.stop_result


def cluster(**changes):
    row = {"clusterId": "j-ABCDEFGH", "name": "scholarchain-course-hadoop-spark", "createdUtc": (datetime.now(timezone.utc) - timedelta(seconds=10)).isoformat().replace("+00:00", "Z"), "state": "WAITING", "tags": request()["cluster"]["ownershipTags"], "terminationProtected": True}
    row.update(changes)
    return row


class SupervisorTests(unittest.TestCase):
    def _native_apply_fixture(self, root, preexisting_evidence=None):
        doc=request()
        evidence=root/"evidence"
        if preexisting_evidence=="directory": evidence.mkdir()
        elif preexisting_evidence=="symlink":
            target=root/"evidence-target"; target.mkdir(); evidence.symlink_to(target,target_is_directory=True)
        bash=str(root/"bash.exe")
        doc["source"]["root"]=str(root)
        doc["apply"]["workingDirectory"]=str(root)
        doc["apply"]["argv"]=[bash,str(root/"scripts/phase12/deploy.sh")]
        doc["runtimeBindings"]["bashPath"]=bash
        doc["campaign"]["abCompletionSignalPath"]=str(evidence/"ab-completion.actual.json")
        doc["campaign"]["abLiveRunnerPath"]=str(root/"experiments/phase15/live_runner.py")
        doc["evidenceRoot"]=str(evidence)
        doc["apply"]["environment"]["PHASE12_DEPLOY_EVIDENCE_DIR"]=str(evidence/"apply")
        pins={}
        for key,name,body in (
            ("pythonPath","python.exe",b"pinned python fixture"),
            ("bashPath","bash.exe",b"harmless bash fixture"),
            ("awsCliPath","aws.exe",b"aws fixture never executed"),
            ("boundedCommandPath","bounded.py",b"def _native_windows_run(*args): return 0\n"),
            ("runtimeContextPath","runtime_context.py",b"def windows_env(profile, region, tf_data_dir): return {'SystemRoot':r'C:\\\\Windows','WINDIR':r'C:\\\\Windows','USERPROFILE':r'C:\\\\Users\\\\tester','HOMEDRIVE':'C:','HOMEPATH':r'\\\\Users\\\\tester','APPDATA':r'C:\\\\Users\\\\tester\\\\AppData\\\\Roaming','LOCALAPPDATA':r'C:\\\\Users\\\\tester\\\\AppData\\\\Local','PATH':r'C:\\\\Windows\\\\System32','AWS_PROFILE':profile,'AWS_REGION':region,'AWS_DEFAULT_REGION':region,'TF_DATA_DIR':tf_data_dir}\n"),
            ("stopCliPath","stop.py",b"# stop helper fixture not invoked\n"),
        ):
            path=root/name; path.write_bytes(body); pins[key]=str(path)
            doc["runtimeBindings"][key]=str(path)
        for key,pathstr in pins.items():
            doc["runtimeBindings"][key.replace("Path","Sha256")]=hashlib.sha256(Path(pathstr).read_bytes()).hexdigest()
        doc["runtimeBindings"]["sourceSupervisorSha256"]=hashlib.sha256(SOURCE.read_bytes()).hexdigest()
        doc["approvalSha256"]=None
        doc["approvalSha256"]=mod.digest_doc(doc)
        request_path=root/"request.json"
        request_path.write_bytes(mod._canonical_bytes(doc))
        port=mod.NativePort(doc,doc["approvalSha256"],request_path)
        return doc,port

    def test_native_constructor_refuses_preexisting_evidence_root(self):
        for kind in ("directory","symlink"):
            with self.subTest(kind=kind),tempfile.TemporaryDirectory() as td:
                try:
                    self._native_apply_fixture(Path(td),preexisting_evidence=kind)
                except (OSError,NotImplementedError) as exc:
                    if kind=="symlink": self.skipTest(f"symlink creation unavailable on this host: {type(exc).__name__}")
                    raise
                except mod.Refused:
                    continue
                self.fail(f"preexisting {kind} evidence root was accepted")

    def test_native_apply_transports_bound_approval_digest_to_real_child_environment(self):
        with tempfile.TemporaryDirectory() as td:
            doc,port=self._native_apply_fixture(Path(td))
            real_popen=subprocess.Popen; observed=[]
            class Runner:
                def _native_windows_run(self,command,out,err,deadline,byte_limit):
                    self.byte_limit=byte_limit
                    i=command.index("-i")+1; child_env={}
                    while i<len(command) and "=" in command[i]:
                        k,v=command[i].split("=",1); child_env[k]=v; i+=1
                    payload_path=Path(command[command.index("--payload")+1])
                    payload=json.loads(payload_path.read_text(encoding="utf-8"))
                    calls=[]
                    def harmless_boundary(argv,**kwargs):
                        env=kwargs["env"]; calls.append((argv,env))
                        self_outer=doc["approval"]["applyApprovalSha256"]
                        # A real OS child checks the same required variable common.sh reads.
                        code="import os,sys; sys.exit(0 if os.environ.get('PHASE12_APPLY_APPROVAL_SHA256')==sys.argv[1] else 73)"
                        probe=real_popen([sys.executable,"-c",code,self_outer],env=env,stdin=subprocess.DEVNULL,stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL)
                        if probe.wait()!=0: raise AssertionError("approval hash did not reach shell boundary")
                        class Proc:
                            pid=24680
                            returncode=0
                            def wait(self): return 0
                        return Proc()
                    buf=io.StringIO()
                    with patch.dict(os.environ,child_env,clear=True),patch.object(mod.subprocess,"Popen",harmless_boundary),redirect_stdout(buf):
                        rc=mod._child(["--native-child","apply","--payload",str(payload_path)])
                    Path(out).write_text(buf.getvalue(),encoding="utf-8"); Path(err).write_text("",encoding="utf-8")
                    observed.append((payload,calls))
                    return rc
            port.bounder=Runner()
            port.preflight_identity=lambda d,deadline:{"Account":d["account"],"Arn":d["principalArn"]}
            row={"clusterId":"j-ABCDEFGH","name":doc["cluster"]["name"],"createdUtc":(mod.utc(doc["campaign"]["originalArmStartedUtc"])+timedelta(seconds=70)).isoformat().replace("+00:00","Z"),"state":"WAITING","tags":doc["cluster"]["ownershipTags"],"terminationProtected":True}
            port.discover=lambda *args:[row]
            port.wait_for_ab=lambda *args:{"status":"AB_ATTEMPTS_FINISHED","receiptSha256":H(30)}
            port.stop_owned=lambda *args:{"complete":True,"terminalState":"TERMINATED","calls":4,"mutationAttempts":2}
            campaign_clock=Clock(); campaign_clock.value=time.monotonic()
            result=mod.run_campaign(doc,doc["approvalSha256"],port,clock=campaign_clock,wall_clock=lambda:mod.utc(doc["campaign"]["originalArmStartedUtc"])+timedelta(seconds=60))
            self.assertEqual(result["status"],"APPLY_AND_CLUSTER_TERMINATION_CONFIRMED",result)
            self.assertEqual(len(observed),2)
            for payload,calls in observed:
                self.assertEqual(len(calls),1)
                self.assertEqual(payload["approvedEnvironment"]["PHASE12_APPLY_APPROVAL_SHA256"],doc["approval"]["applyApprovalSha256"])
                self.assertEqual(calls[0][1]["PHASE12_APPLY_APPROVAL_SHA256"],doc["approval"]["applyApprovalSha256"])
            self.assertEqual(port.bounder.byte_limit,mod.MAX_CAPTURE_BYTES)

    def test_native_child_refuses_tampered_derived_approval_environment_before_process(self):
        with tempfile.TemporaryDirectory() as td:
            doc,port=self._native_apply_fixture(Path(td)); calls=[]
            payload={"commandMode":"apply","argv":doc["apply"]["argv"],"cwd":doc["source"]["root"],"approvedEnvironment":mod._approved_apply_environment(doc),"stdoutPath":str(port.evidence/"bad.out"),"stderrPath":str(port.evidence/"bad.err"),"requestPath":str(port.request_path),"approvalSha256":doc["approvalSha256"],"evidenceRoot":str(port.evidence),"requestSourceRoot":doc["source"]["root"]}
            payload["approvedEnvironment"]["PHASE12_APPLY_APPROVAL_SHA256"]="0"*64
            payload_path=port.evidence/"bad.payload.json"; payload_path.write_bytes(mod._canonical_bytes(payload))
            with patch.object(mod.subprocess,"Popen",lambda *a,**k:calls.append((a,k))):
                with self.assertRaises(mod.Refused): mod._child(["--native-child","apply","--payload",str(payload_path)])
            self.assertEqual(calls,[])

    def test_native_child_rejects_foreign_existing_evidence_root_for_apply_and_aws(self):
        with tempfile.TemporaryDirectory() as td:
            doc,port=self._native_apply_fixture(Path(td)); foreign=Path(td)/"foreign-existing"; foreign.mkdir(); calls=[]
            apply_payload={"commandMode":"apply","argv":doc["apply"]["argv"],"cwd":doc["source"]["root"],"approvedEnvironment":mod._approved_apply_environment(doc),"stdoutPath":str(foreign/"deploy.out"),"stderrPath":str(foreign/"deploy.err"),"requestPath":str(port.request_path),"approvalSha256":doc["approvalSha256"],"evidenceRoot":str(foreign),"requestSourceRoot":doc["source"]["root"]}
            apply_file=port.evidence/"foreign-apply.payload.json"; apply_file.write_bytes(mod._canonical_bytes(apply_payload))
            aws_payload={"operation":"identity","params":{},"rawOut":str(foreign/"aws.raw.json"),"rawErr":str(foreign/"aws.raw.stderr"),"requestPath":str(port.request_path),"approvalSha256":doc["approvalSha256"],"evidenceRoot":str(foreign),"requestSourceRoot":doc["source"]["root"]}
            aws_file=port.evidence/"foreign-aws.payload.json"; aws_file.write_bytes(mod._canonical_bytes(aws_payload))
            with patch.object(mod.subprocess,"Popen",lambda *a,**k:calls.append((a,k))):
                for kind,path in (("apply",apply_file),("aws",aws_file)):
                    with self.subTest(kind=kind),self.assertRaisesRegex(mod.Refused,"payload evidence root"):
                        mod._child(["--native-child",kind,"--payload",str(path)])
            self.assertEqual(calls,[])
            self.assertFalse((foreign/"deploy.out").exists()); self.assertFalse((foreign/"deploy.err").exists())
            self.assertFalse((foreign/"aws.raw.json").exists()); self.assertFalse((foreign/"aws.raw.stderr").exists())

    def test_native_child_accepts_case_and_separator_alias_of_approved_root(self):
        with tempfile.TemporaryDirectory() as td:
            doc,port=self._native_apply_fixture(Path(td)); out=port.evidence/"alias.out"; err=port.evidence/"alias.err"
            payload={"commandMode":"apply","argv":doc["apply"]["argv"],"cwd":doc["source"]["root"],"approvedEnvironment":mod._approved_apply_environment(doc),"stdoutPath":str(out),"stderrPath":str(err),"requestPath":str(port.request_path),"approvalSha256":doc["approvalSha256"],"evidenceRoot":str(port.evidence).replace("\\","/").upper(),"requestSourceRoot":doc["source"]["root"]}
            payload_file=port.evidence/"alias.payload.json"; payload_file.write_bytes(mod._canonical_bytes(payload))
            class Proc:
                pid=12345
                def wait(self): return 0
            stdout=io.StringIO()
            with patch.dict(os.environ,mod._approved_apply_environment(doc),clear=True),patch.object(mod.subprocess,"Popen",lambda *a,**k:Proc()),redirect_stdout(stdout):
                rc=mod._child(["--native-child","apply","--payload",str(payload_file)])
            self.assertEqual(rc,0); self.assertTrue(out.is_file()); self.assertTrue(err.is_file())

    def test_actual_common_apply_gate_requires_derived_hash_before_local_approval_validator(self):
        bash=Path(r"C:\Program Files\Git\bin\bash.exe")
        common=Path(r"C:\Users\shaza\.codex\worktrees\emr-three-resource-cleanup\s6lc261114\scripts\phase12\common.sh")
        if not bash.is_file() or not common.is_file(): self.skipTest("Windows Bash/common.sh unavailable")
        with tempfile.TemporaryDirectory() as td:
            root=Path(td); fakebin=root/"bin"; fakebin.mkdir()
            aws=fakebin/"aws"; aws.write_text("#!/bin/sh\nexit 91\n",encoding="utf-8"); os.chmod(aws,0o755)
            def unix(path): return str(path).replace("\\","/")
            paths={k:root/k for k in ("approval","tfvars","backend","terraform","plan","receipt","plan-json","review","manifest")}
            for p in paths.values(): p.write_text("invalid local fixture\n",encoding="utf-8")
            common_wsl=unix(common); fakebin_wsl=unix(fakebin); tfdata_wsl=unix(root/"tfdata")
            script='source "$1"; shift; verify_live_approval preflight apply "$@"'
            args=[str(bash),"-c",script,"fixture",common_wsl,unix(paths["approval"]),"",H(41),"b"*40,unix(paths["tfvars"]),unix(paths["backend"]),unix(paths["terraform"]),unix(paths["plan"]),unix(paths["receipt"]),unix(paths["plan-json"]),unix(paths["review"]),unix(paths["manifest"])]
            env={"PATH":fakebin_wsl+";C:/Program Files/Git/usr/bin;C:/Program Files/Git/bin;C:/Windows/System32","HOME":unix(root),"USERPROFILE":os.environ.get("USERPROFILE","C:/Users/tester"),"SystemRoot":os.environ.get("SystemRoot","C:/Windows"),"WINDIR":os.environ.get("WINDIR","C:/Windows"),"HOMEDRIVE":os.environ.get("HOMEDRIVE","C:"),"HOMEPATH":os.environ.get("HOMEPATH","/Users/tester"),"AWS_PROFILE":"offline-fixture","AWS_REGION":"us-east-2","AWS_DEFAULT_REGION":"us-east-2","PHASE12_TF_DATA_DIR":tfdata_wsl}
            missing=subprocess.run(args,env=env,capture_output=True,text=True,timeout=20)
            self.assertNotEqual(missing.returncode,0)
            self.assertIn("Independent SHA-256 confirmation for apply approval is required",missing.stderr,repr((missing.returncode,missing.stdout,missing.stderr)))
            env["PHASE12_APPLY_APPROVAL_SHA256"]=H(12)
            present=subprocess.run(args,env=env,capture_output=True,text=True,timeout=20)
            self.assertNotEqual(present.returncode,0)
            self.assertNotIn("Independent SHA-256 confirmation for apply approval is required",present.stderr)
            self.assertIn("apply approval binding validation failed",present.stderr,repr((present.returncode,present.stdout,present.stderr)))
            self.assertNotIn("get-caller-identity",present.stderr)

    def test_wrong_account_principal_stops_before_apply(self):
        doc=request(); port=FakePort([cluster()])
        port.preflight_identity=lambda d, deadline: {"Account": "999999999999", "Arn": d["principalArn"]}
        with self.assertRaises(mod.Refused):
            mod.run_campaign(doc, doc["approvalSha256"], port, clock=Clock(), wall_clock=lambda: mod.utc(doc["campaign"]["originalArmStartedUtc"])+timedelta(seconds=60))
        self.assertEqual(getattr(port,"apply_calls",0),0)
        self.assertEqual(port.stops,[])

    def test_native_child_uses_bounded_runner_and_preserves_pinned_windows_env(self):
        class Runner:
            def _native_windows_run(self, command, out, err, deadline, byte_limit):
                self.command=command; self.byte_limit=byte_limit
                Path(out).write_text("{}",encoding="utf-8"); Path(err).write_text("",encoding="utf-8")
                return 0
        doc=request()
        with tempfile.TemporaryDirectory() as td:
            root=Path(td); request_path=root/"request.json"; request_path.write_text("{}",encoding="utf-8")
            port=mod.NativePort.__new__(mod.NativePort); port.d=doc; port.approval_sha=doc["approvalSha256"]; port.request_path=request_path
            port.root=Path(doc["source"]["root"]); port.evidence=root; port.seq=0; port.rb=doc["runtimeBindings"]
            port.base_env={"SystemRoot":r"C:\Windows","WINDIR":r"C:\Windows","USERPROFILE":r"C:\Users\tester","HOMEDRIVE":"C:","HOMEPATH":r"\Users\tester","APPDATA":r"C:\Users\tester\AppData\Roaming","LOCALAPPDATA":r"C:\Users\tester\AppData\Local","PATH":r"C:\Windows\System32","AWS_PROFILE":doc["profile"],"AWS_REGION":doc["region"],"AWS_DEFAULT_REGION":doc["region"],"TF_DATA_DIR":doc["runtime"]["tfDataDir"]}
            port.bounder=Runner()
            payload={"commandMode":"check-source","argv":doc["apply"]["argv"]+["--check-source"],"cwd":doc["source"]["root"],"approvedEnvironment":doc["apply"]["environment"],"stdoutPath":str(root/"check.out"),"stderrPath":str(root/"check.err")}
            rc,out,err=port._child("apply",payload,time.monotonic()+30,"check-source",doc["apply"]["environment"])
            self.assertEqual(rc,0); self.assertEqual(port.bounder.byte_limit,mod.MAX_CAPTURE_BYTES)
            tokens=port.bounder.command; assignments={}
            i=tokens.index("-i")+1
            while i<len(tokens) and "=" in tokens[i]:
                k,v=tokens[i].split("=",1); assignments[k]=v; i+=1
            self.assertEqual(assignments["USERPROFILE"],r"C:\Users\tester")
            self.assertEqual(assignments["SystemRoot"],r"C:\Windows")
            self.assertEqual(assignments["PHASE12_PLAN_FILE"],doc["apply"]["environment"]["PHASE12_PLAN_FILE"])
            self.assertEqual(assignments["PHASE12_DEPLOY_EVIDENCE_DIR"],doc["apply"]["environment"]["PHASE12_DEPLOY_EVIDENCE_DIR"])
            self.assertEqual(assignments["AWS_PROFILE"],doc["profile"])
            self.assertTrue(tokens[0]=="env" and tokens[1]=="-i")

    def test_same_source_emitter_binds_actual_live_runner_attempts(self):
        with tempfile.TemporaryDirectory() as td:
            root=Path(td); doc=request(); doc["source"]["root"]=str(root); doc["apply"]["workingDirectory"]=str(root); doc["apply"]["argv"][1]=str(root/"scripts/phase12/deploy.sh")
            doc["campaign"]["abLiveRunnerPath"]=str(root/"experiments/phase15/live_runner.py")
            runner=Path(doc["campaign"]["abLiveRunnerPath"]); runner.parent.mkdir(parents=True); runner.write_text("def validate_experiment(experiment, request):\n    return None\n",encoding="utf-8")
            doc["campaign"]["abLiveRunnerSha256"]=hashlib.sha256(runner.read_bytes()).hexdigest()
            ev=root/"evidence"; ev.mkdir(); doc["evidenceRoot"]=str(ev); doc["campaign"]["abCompletionSignalPath"]=str(ev/"ab-completion.actual.json")
            source={"sourceCommit":doc["source"]["commit"]}; datasets={"A":{"datasetId":"fixture-A","sha256":H(25)},"B":{"datasetId":"fixture-B","sha256":H(27)}}
            doc["campaign"]["abSourceSha256"]=hashlib.sha256(mod._canonical_bytes(source)).hexdigest(); doc["campaign"]["abDatasetSha256ByProfile"]={k:hashlib.sha256(mod._canonical_bytes(v)).hexdigest() for k,v in datasets.items()}
            self.assertNotEqual(doc["campaign"]["abDatasetSha256ByProfile"]["A"],doc["campaign"]["abDatasetSha256ByProfile"]["B"])
            doc["approvalSha256"]=None; doc["approvalSha256"]=mod.digest_doc(doc); approval=doc["approvalSha256"]
            (ev/"supervisor-events.jsonl").write_text(json.dumps({"event":"armed","attemptStartUtc":"2026-11-26T20:00:00Z"})+"\n"+json.dumps({"event":"apply-terminal","observedUtc":"2026-11-26T20:01:00Z","exitCode":0,"timedOut":False})+"\n"+json.dumps({"event":"cluster-owned","clusterId":"j-ABCDEFGH","clusterName":doc["cluster"]["name"],"createdUtc":"2026-11-26T20:01:00Z","tags":doc["cluster"]["ownershipTags"]})+"\n",encoding="utf-8")
            dynamic_experiment_hashes=[]
            for label, start, end, status in (("A","2026-11-26T20:02:00Z","2026-11-26T20:03:00Z","PASS_MEASUREMENTS"),("B","2026-11-26T20:04:00Z","2026-11-26T20:05:00Z","INCOMPLETE_NO_SCALE_OUT_AND_IN_EVIDENCE")):
                exp={"experimentId":"phase15-"+label,"plan":{"jobConfigSha256":H(26+ord(label))}}; req={"runId":"run-"+label.lower(),"profile":doc["profile"],"identity":{"account":doc["account"]},"source":source,"dataset":datasets[label],"experiment":exp,"deployment":{"resources":{"emrClusterId":"j-ABCDEFGH"}}}
                dynamic_experiment_hashes.append(hashlib.sha256(mod._canonical_bytes(exp)).hexdigest())
                ad=ev/"ab"/label; ad.mkdir(parents=True); rp=ad/"request.json"; rp.write_bytes(mod._canonical_bytes(req))
                raw={"schema":"scholarchain.phase15-live-raw.v1","designation":"LIVE DATA","executionDesignation":"LIVE_OPERATION","runId":req["runId"],"attemptId":"attempt-"+label.lower(),"experimentId":exp["experimentId"],"requestSha256":hashlib.sha256(mod._canonical_bytes(req)).hexdigest(),"source":source,"dataset":datasets[label],"identity":{"account":doc["account"]},"startedAtUtc":start,"endedAtUtc":end,"status":status,"result":{},"error":None}
                (ad/"phase15-live-raw.json").write_bytes(mod._canonical_bytes(raw))
            self.assertNotEqual(*dynamic_experiment_hashes)
            # The emitter validates the full campaign request from disk.
            reqpath=root/"request.json"; reqpath.write_bytes(mod._canonical_bytes(doc))
            out=mod.emit_ab_completion(reqpath,approval)
            self.assertEqual(out["status"],"AB_ATTEMPTS_FINISHED")
            rec=json.loads(Path(out["signalPath"]).read_text(encoding="utf-8")); self.assertEqual(rec["attempts"]["A"]["status"],"PASS_MEASUREMENTS"); self.assertEqual(rec["attempts"]["B"]["status"],"INCOMPLETE_NO_SCALE_OUT_AND_IN_EVIDENCE")
            port=mod.NativePort.__new__(mod.NativePort); port.evidence=ev
            got=port.wait_for_ab(doc,approval,time.monotonic()+1,datetime(2026,11,26,20,1,tzinfo=timezone.utc),{"clusterId":"j-ABCDEFGH","createdUtc":"2026-11-26T20:01:00Z"})
            self.assertEqual(got["status"],"AB_ATTEMPTS_FINISHED")
            signal=Path(out["signalPath"]); record=json.loads(signal.read_text(encoding="utf-8")); record["clusterId"]="j-ABCDEFGI"; signal.write_bytes(mod._canonical_bytes(record))
            bad=port.wait_for_ab(doc,approval,time.monotonic()+1,datetime(2026,11,26,20,1,tzinfo=timezone.utc),{"clusterId":"j-ABCDEFGH","createdUtc":"2026-11-26T20:01:00Z"})
            self.assertEqual(bad["status"],"AB_SIGNAL_INVALID")
            with self.assertRaises(mod.Refused): mod.emit_ab_completion(reqpath,approval)
            signal.unlink()
            ar=ev/"ab"/"A"/"request.json"; rawp=ev/"ab"/"A"/"phase15-live-raw.json"; original_req=ar.read_bytes(); original_raw=rawp.read_bytes()
            def mutate_attempt(mutator):
                r=json.loads(original_req); raw_doc=json.loads(original_raw); mutator(r,raw_doc); raw_doc["requestSha256"]=hashlib.sha256(mod._canonical_bytes(r)).hexdigest(); raw_doc["runId"]=r["runId"]; raw_doc["source"]=r["source"]; raw_doc["dataset"]=r["dataset"]; ar.write_bytes(mod._canonical_bytes(r)); rawp.write_bytes(mod._canonical_bytes(raw_doc))
                with self.assertRaises(mod.Refused): mod.emit_ab_completion(reqpath,approval)
                ar.write_bytes(original_req); rawp.write_bytes(original_raw)
            mutate_attempt(lambda r,raw_doc:r.update(profile="unexpected-profile"))
            mutate_attempt(lambda r,raw_doc:r.update(runId="foreign-run"))
            mutate_attempt(lambda r,raw_doc:r["source"].update(sourceCommit="f"*40))
            mutate_attempt(lambda r,raw_doc:r["deployment"]["resources"].update(emrClusterId="j-ABCDEFGI"))
            rawp.write_bytes(b'{"schema":"scholarchain.phase15-live-raw.v1"}')
            with self.assertRaises(mod.Refused): mod.emit_ab_completion(reqpath,approval)
            rawp.write_bytes(original_raw)
            raw_doc=json.loads(original_raw); raw_doc["requestSha256"]="f"*64; rawp.write_bytes(mod._canonical_bytes(raw_doc))
            with self.assertRaises(mod.Refused): mod.emit_ab_completion(reqpath,approval)
            rawp.write_bytes(original_raw)
            br=ev/"ab"/"B"/"phase15-live-raw.json"; raw=json.loads(br.read_text(encoding="utf-8")); raw["status"]="FAILED_FINALIZATION"; br.write_bytes(mod._canonical_bytes(raw))
            aborted=mod.emit_ab_completion(reqpath,approval); self.assertEqual(aborted["status"],"AB_ABORTED")

    def test_exact_request_and_complete_stop(self):
        doc = request(); port = FakePort([cluster()]); events=[]
        result = mod.run_campaign(doc, doc["approvalSha256"], port, clock=Clock(), wall_clock=lambda: mod.utc(doc["campaign"]["originalArmStartedUtc"])+timedelta(seconds=60), sink=events.append)
        self.assertTrue(result["complete"])
        self.assertEqual(result["status"], "APPLY_AND_CLUSTER_TERMINATION_CONFIRMED")
        self.assertEqual(len(port.stops), 1)
        self.assertEqual(port.events.count("discover"),2)
        self.assertLess(port.events.index("discover"), port.events.index("wait-ab"))
        self.assertLess(port.events.index("wait-ab"), port.events.index("stop"))
        self.assertEqual(port.wait_cluster["clusterId"],"j-ABCDEFGH")
        self.assertEqual(events[0]["maxCampaignSeconds"], 8100)
        self.assertEqual(events[0]["stopByElapsedSeconds"], 7200)

    def test_apply_failure_still_discovers_and_stops_exact_owned_cluster(self):
        doc=request(); port=FakePort([cluster()], apply_result={"exitCode": 2, "timedOut": False})
        result=mod.run_campaign(doc, doc["approvalSha256"], port, clock=Clock(), wall_clock=lambda: mod.utc(doc["campaign"]["originalArmStartedUtc"])+timedelta(seconds=60))
        self.assertTrue(result["complete"])
        self.assertEqual(len(port.stops), 1)
        self.assertNotIn("wait-ab", port.events)
        self.assertEqual(port.events.count("discover"),2)

    def test_apply_exception_still_discovers_partial_cluster_and_stops_once(self):
        doc=request(); port=FakePort([cluster()])
        def uncertain_apply(d,h,deadline): port.events.append("apply"); raise OSError("synthetic uncertain child result")
        port.apply=uncertain_apply
        result=mod.run_campaign(doc,doc["approvalSha256"],port,clock=Clock(),wall_clock=lambda:mod.utc(doc["campaign"]["originalArmStartedUtc"])+timedelta(seconds=60))
        self.assertTrue(result["complete"]); self.assertTrue(result["apply"]["applyUncertain"]); self.assertEqual(result["apply"]["errorCategory"],"OSError"); self.assertNotIn("wait-ab",port.events); self.assertEqual(port.events.count("stop"),1)

    def test_ab_abort_is_not_reported_as_scientific_success(self):
        doc=request(); port=FakePort([cluster()],wait_result={"status":"AB_ABORTED","receiptSha256":H(21)})
        result=mod.run_campaign(doc,doc["approvalSha256"],port,clock=Clock(),wall_clock=lambda:mod.utc(doc["campaign"]["originalArmStartedUtc"])+timedelta(seconds=60))
        self.assertTrue(result["complete"]); self.assertEqual(result["status"],"AB_INCOMPLETE_CLUSTER_STOP_CONFIRMED"); self.assertEqual(result["abStatus"],"AB_ABORTED")

    def test_wait_failure_after_ownership_still_revalidates_and_stops_once(self):
        doc=request(); port=FakePort([cluster()],wait_error=True)
        result=mod.run_campaign(doc,doc["approvalSha256"],port,clock=Clock(),wall_clock=lambda:mod.utc(doc["campaign"]["originalArmStartedUtc"])+timedelta(seconds=60))
        self.assertTrue(result["complete"]); self.assertEqual(result["abStatus"],"AB_WAIT_FAILED_RuntimeError"); self.assertEqual(port.events.count("stop"),1); self.assertEqual(port.events.count("discover"),2)

    def test_final_discovery_failure_falls_back_to_exact_guarded_stop_once(self):
        doc=request(); port=FakePort([cluster()],discover_error_on=2)
        result=mod.run_campaign(doc,doc["approvalSha256"],port,clock=Clock(),wall_clock=lambda:mod.utc(doc["campaign"]["originalArmStartedUtc"])+timedelta(seconds=60))
        self.assertTrue(result["complete"]); self.assertEqual(result["discoveryRecoveryReason"],"RuntimeError"); self.assertEqual(port.events.count("stop"),1); self.assertEqual(port.stops[0][0]["clusterId"],"j-ABCDEFGH")

    def test_invalid_final_discovery_uses_same_exact_stop_recheck(self):
        doc=request(); port=FakePort([cluster()]); original=port.discover
        def discover(doc,created_after,created_before,deadline):
            port.discover_count+=1; port.events.append("discover")
            if port.discover_count==2: return [{"unexpected":"schema"}]
            port.created_after=created_after; port.created_before=created_before; port.deadlines.append(deadline); return port.rows
        port.discover=discover
        result=mod.run_campaign(doc,doc["approvalSha256"],port,clock=Clock(),wall_clock=lambda:mod.utc(doc["campaign"]["originalArmStartedUtc"])+timedelta(seconds=60))
        self.assertTrue(result["complete"]); self.assertEqual(result["discoveryRecoveryReason"],"Refused"); self.assertEqual(port.events.count("stop"),1)

    def test_no_cluster_after_success_is_no_mutation(self):
        doc=request(); port=FakePort([])
        result=mod.run_campaign(doc, doc["approvalSha256"], port, clock=Clock(), wall_clock=lambda: mod.utc(doc["campaign"]["originalArmStartedUtc"])+timedelta(seconds=60))
        self.assertEqual(result["status"], "NO_CLUSTER_CREATED")
        self.assertEqual(port.stops, [])

    def test_ambiguous_matches_never_stop(self):
        doc=request(); port=FakePort([cluster(), cluster(clusterId="j-ABCDEFGI")])
        result=mod.run_campaign(doc, doc["approvalSha256"], port, clock=Clock(), wall_clock=lambda: mod.utc(doc["campaign"]["originalArmStartedUtc"])+timedelta(seconds=60))
        self.assertEqual(result["status"], "AMBIGUOUS_OWNED_CLUSTER_DISCOVERY")
        self.assertEqual(port.stops, [])

    def test_wrong_tag_or_name_never_stops(self):
        doc=request(); wrong=cluster(); wrong["tags"]={"Owner":"other"}; port=FakePort([wrong])
        result=mod.run_campaign(doc, doc["approvalSha256"], port, clock=Clock(), wall_clock=lambda: mod.utc(doc["campaign"]["originalArmStartedUtc"])+timedelta(seconds=60))
        self.assertEqual(result["status"], "UNOWNED_CLUSTER_WITH_APPROVED_NAME_PRESENT")
        self.assertEqual(port.stops, [])

    def test_bad_discovery_identifier_fails_closed(self):
        doc=request(); port=FakePort([cluster(clusterId="not-a-cluster")])
        result=mod.run_campaign(doc, doc["approvalSha256"], port, clock=Clock(), wall_clock=lambda: mod.utc(doc["campaign"]["originalArmStartedUtc"])+timedelta(seconds=60))
        self.assertEqual(result["status"], "DISCOVERY_ROW_IDENTITY_INVALID")
        self.assertEqual(port.stops, [])

    def test_stop_failure_is_uncertain_and_never_retried(self):
        doc=request(); port=FakePort([cluster()], stop_result={"complete": False, "calls": 7, "mutationAttempts": 2, "errorCategory": "TimeoutError"})
        result=mod.run_campaign(doc, doc["approvalSha256"], port, clock=Clock(), wall_clock=lambda: mod.utc(doc["campaign"]["originalArmStartedUtc"])+timedelta(seconds=60))
        self.assertEqual(result["status"], "STOP_PARTIAL_OR_UNCERTAIN")
        self.assertEqual(len(port.stops), 1)
        self.assertFalse(result["automaticRetry"])

    def test_stop_by_deadline_miss_prevents_discovery(self):
        doc=request(); c=Clock(); port=FakePort([cluster()], clock=c)
        def slow_apply(d, h, deadline): c.advance(7201); return {"exitCode": 124, "timedOut": True}
        port.apply=slow_apply
        result=mod.run_campaign(doc, doc["approvalSha256"], port, clock=c, wall_clock=lambda: mod.utc(doc["campaign"]["originalArmStartedUtc"])+timedelta(seconds=60))
        self.assertEqual(result["status"], "STOP_DEADLINE_MISSED")
        self.assertEqual(port.stops, [])

    def test_invalid_signature_and_widened_bounds_refuse(self):
        doc=request()
        with self.assertRaises(mod.Refused): mod.validate_request(doc, H(99))
        doc=request(); doc["campaign"]["maxSeconds"]=9000; doc["approvalSha256"]=mod.digest_doc(doc)
        with self.assertRaises(mod.Refused): mod.validate_request(doc, doc["approvalSha256"])

    def test_resume_clips_global_deadlines_to_original_arm_and_uses_fresh_creation_window(self):
        doc=request(); moment=datetime.now(timezone.utc); arm=moment-timedelta(seconds=3600)
        doc["campaign"]["originalArmStartedUtc"]=arm.isoformat().replace("+00:00","Z")
        doc["expiresUtc"]=(arm+timedelta(seconds=8100)).isoformat().replace("+00:00","Z")
        doc["approvalSha256"]=mod.digest_doc(doc)
        row=cluster(createdUtc=(moment+timedelta(seconds=10)).isoformat().replace("+00:00","Z"))
        c=Clock(); c.value=500.0; port=FakePort([row],clock=c); events=[]
        result=mod.run_campaign(doc,doc["approvalSha256"],port,clock=c,wall_clock=lambda:moment,sink=events.append)
        self.assertTrue(result["complete"],result)
        self.assertEqual(result["originalArmStartedUtc"],doc["campaign"]["originalArmStartedUtc"])
        self.assertEqual(result["absoluteGlobalEndUtc"],(arm+timedelta(seconds=8100)).isoformat().replace("+00:00","Z"))
        self.assertEqual(result["absoluteStopByUtc"],(arm+timedelta(seconds=7200)).isoformat().replace("+00:00","Z"))
        self.assertEqual(result["elapsedAtAttemptStartSeconds"],3600)
        self.assertEqual(events[0]["attemptStartUtc"],moment.isoformat().replace("+00:00","Z"))
        self.assertEqual(port.created_after,moment.isoformat().replace("+00:00","Z"))
        self.assertEqual(port.deadlines[0],2300.0)

    def test_resume_with_consumed_original_stop_window_refuses_before_identity_or_apply(self):
        doc=request(); now=datetime.now(timezone.utc); arm=now-timedelta(seconds=7100)
        doc["campaign"]["originalArmStartedUtc"]=arm.isoformat().replace("+00:00","Z")
        doc["expiresUtc"]=(arm+timedelta(seconds=8100)).isoformat().replace("+00:00","Z")
        doc["approvalSha256"]=mod.digest_doc(doc); port=FakePort([cluster()])
        result=mod.run_campaign(doc,doc["approvalSha256"],port,clock=Clock(),wall_clock=lambda:now)
        self.assertEqual(result["status"],"INSUFFICIENT_REMAINING_ORIGINAL_CAMPAIGN_WINDOW")
        self.assertEqual(port.events,[])
        self.assertFalse(hasattr(port,"apply_calls"))

    def test_resume_requires_past_arm_and_exact_original_expiry(self):
        doc=request(); doc["campaign"]["originalArmStartedUtc"]=(datetime.now(timezone.utc)+timedelta(seconds=30)).isoformat().replace("+00:00","Z"); doc["expiresUtc"]=(mod.utc(doc["campaign"]["originalArmStartedUtc"])+timedelta(seconds=8100)).isoformat().replace("+00:00","Z"); doc["approvalSha256"]=mod.digest_doc(doc)
        with self.assertRaisesRegex(mod.Refused,"future"):
            mod.validate_request(doc,doc["approvalSha256"])
        doc=request(); doc["expiresUtc"]=(mod.utc(doc["campaign"]["originalArmStartedUtc"])+timedelta(seconds=8101)).isoformat().replace("+00:00","Z"); doc["approvalSha256"]=mod.digest_doc(doc)
        with self.assertRaisesRegex(mod.Refused,"original campaign end"):
            mod.validate_request(doc,doc["approvalSha256"])

    def test_stabilization_is_inside_single_apply_deadline(self):
        doc=request(); self.assertEqual(doc["apply"]["maxRuntimeSeconds"], 1800)
        self.assertEqual(doc["apply"]["maxStabilizationSeconds"], 600)
        self.assertLess(doc["apply"]["maxStabilizationSeconds"], doc["apply"]["maxRuntimeSeconds"])


if __name__ == "__main__": unittest.main()
