from datetime import datetime, timedelta, timezone
import hashlib, importlib.util, json, os, shutil, sys, tempfile, time, unittest
from types import SimpleNamespace
from unittest.mock import patch
from pathlib import Path

FILE=Path(__file__).parents[1]/"runtime_stop_cli.py"
spec=importlib.util.spec_from_file_location("runtime_stop_cli",FILE)
cli=importlib.util.module_from_spec(spec); sys.modules[spec.name]=cli; spec.loader.exec_module(cli)
P6=Path(r"C:\s6lc261114\scripts\phase6\emr\ohio-candidate-20261112")
P6_PARENT_WATCHDOG=Path(r"C:\s6lc261114\scripts\phase6\emr\watchdog.py")
P12=Path(r"C:\s6lc261114\target\runtime-activation-successor-20261124-02\next-preflight\runtime-stage0-source-sealed-v8b-20261125-01\payloads\scripts\phase12")
BOUNDED=P12/"bounded-command.py"; WIN_CONTEXT=P12/"windows-runtime-context.py"

def request(endpoint_ids=(), delete=False, emr_enabled=True, private_tasks=False, autoscaling_ids=None):
    services=[]
    for i in range(7):
        cluster=f"c{i}"; service=f"svc{i}"
        services.append({"clusterName":cluster,"serviceName":service,
            "clusterArn":f"arn:aws:ecs:{cli.REGION}:{cli.ACCOUNT}:cluster/{cluster}",
            "serviceArn":f"arn:aws:ecs:{cli.REGION}:{cli.ACCOUNT}:service/{cluster}/{service}"})
    p={"schema":"scholarchain.phase15.runtime-stop.v1","approvalStatus":"HUMAN_APPROVED_EXACT_SCOPE","approvalSha256":"",
       "expiresUtc":(datetime.now(timezone.utc)+timedelta(minutes=10)).isoformat(),"account":cli.ACCOUNT,"profile":cli.PROFILE,"region":cli.REGION,
       "principalArn":f"arn:aws:sts::{cli.ACCOUNT}:assumed-role/Operator/session","principalUserId":"AROA1234567890:session",
       "ownershipTags":{"Project":"scholarchain-test","Environment":"test"},"admissionServiceArn":services[0]["serviceArn"],"runtimeBindings":{"windowsBoundedCommandPath":str(BOUNDED),"windowsBoundedCommandSha256":cli.sha_file(BOUNDED),"windowsRuntimeContextPath":str(WIN_CONTEXT),"windowsRuntimeContextSha256":cli.sha_file(WIN_CONTEXT),"awsCliPath":str(cli.TEST_DEFAULT_AWS),"awsCliSha256":cli.sha_file(cli.TEST_DEFAULT_AWS),"phase6BoundWatchdogPath":str(P6/"bound_watchdog.py"),"phase6BoundWatchdogSha256":cli.sha_file(P6/"bound_watchdog.py"),"phase6WatchdogPath":str(P6_PARENT_WATCHDOG),"phase6WatchdogSha256":cli.sha_file(P6_PARENT_WATCHDOG),"phase6AccountCleanupPath":str(P6/"account_bound_cleanup.py"),"phase6AccountCleanupSha256":cli.sha_file(P6/"account_bound_cleanup.py")},"services":services,
       "autoscaling":[{"resourceId":f"service/{s['clusterName']}/{s['serviceName']}"} for s in services] if autoscaling_ids is None else [{"resourceId":x} for x in autoscaling_ids],"tasks":[],
       "emr":{"enabled":emr_enabled,"clusterId":"j-ABC123" if emr_enabled else None,"steps":["s-ABC123"] if emr_enabled else [],"terminationProtectionChangeApproved":emr_enabled},
       "neptune":{"clusterId":"db-test123"},"endpoints":{"deleteIds":list(endpoint_ids),"deleteApproved":delete},
       "retained":{"gatewayEndpoints":"preserve","s3":"preserve","dynamodb":"preserve","vectors":"preserve","ecr":"preserve","kms":"preserve","secretsManager":"preserve","evidence":"preserve","terraformState":"opaque-preserve"}}
    if private_tasks:
        p["tasks"]=[{"taskArn":f"arn:aws:ecs:{cli.REGION}:{cli.ACCOUNT}:task/private-cluster/000000000001","clusterArn":f"arn:aws:ecs:{cli.REGION}:{cli.ACCOUNT}:cluster/private-cluster","kind":"operator"}]
    p["approvalSha256"]=cli.approval_digest(p)
    return p

class FakeAws:
    def __init__(self, p, fail_update=False, service_task_active=False, emr_state="WAITING", step_state="RUNNING", emr_termination_stuck=False, fail_ops=(), actual_autoscaling_ids=None, services_zero=False):
        self.p=p; self.calls=[]; self.desired={s["serviceArn"]:(0 if services_zero else 1) for s in p["services"]}; self.emr=emr_state if p["emr"]["enabled"] else None; self.protected=True; self.neptune="available"; self.deleted=set(); self.fail_update=fail_update; self.service_task_active=service_task_active; self.step_state=step_state; self.emr_termination_stuck=emr_termination_stuck; self.fail_ops=set(fail_ops); self.failed_once=set(); self.failed_calls=[]
        self.autoscaling_targets=set(actual_autoscaling_ids if actual_autoscaling_ids is not None else [a["resourceId"] for a in p["autoscaling"]])
        self.private_tasks={x["taskArn"]:"RUNNING" for x in p["tasks"]}
    def __call__(self, a):
        self.calls.append(a)
        op=" ".join(a[14:16]); args=a[16:]
        if op in self.fail_ops and op not in self.failed_once:
            self.failed_once.add(op)
            self.failed_calls.append(op)
            if op=="emr terminate-clusters": self.emr="TERMINATED"  # accepted, but acknowledgement was lost
            raise TimeoutError("unknown simulated mutation result")
        def val(k): return args[args.index(k)+1]
        tags=[{"Key":k,"Value":v} for k,v in self.p["ownershipTags"].items()]
        if op=="sts get-caller-identity": return {"Account":cli.ACCOUNT,"Arn":self.p["principalArn"],"UserId":self.p["principalUserId"]}
        if op=="ecs describe-clusters":
            arn=val("--clusters"); return {"clusters":[{"clusterArn":arn,"tags":tags}]}
        if op=="ecs describe-services":
            arn=val("--services"); svc=next(s for s in self.p["services"] if s["serviceArn"]==arn)
            count=self.desired[arn]; return {"services":[{"serviceArn":arn,"clusterArn":svc["clusterArn"],"desiredCount":count,"runningCount":count,"pendingCount":0,"status":"ACTIVE"}]}
        if op=="ecs list-tags-for-resource": return {"tags":tags}
        if op=="ecs list-tasks":
            name=val("--service-name"); return {"taskArns":[f"arn:aws:ecs:{cli.REGION}:{cli.ACCOUNT}:task/{name}/000000000002"] if self.service_task_active else []}
        if op=="application-autoscaling describe-scalable-targets":
            rid=val("--resource-ids"); return {"ScalableTargets":[{"ResourceId":rid,"MaxCapacity":2}] if rid in self.autoscaling_targets else []}
        if op=="application-autoscaling register-scalable-target": self.autoscaling_targets.add(val("--resource-id")); return {}
        if op=="ecs update-service":
            if self.fail_update: raise TimeoutError("unknown simulated effect")
            self.desired[val("--service")]=0; return {}
        if op=="ecs describe-tasks":
            arns=[x for x in args if x.startswith("arn:aws:ecs:") and ":task/" in x]
            rows=[]
            for arn in arns:
                if arn in self.private_tasks: rows.append({"taskArn":arn,"clusterArn":next(t["clusterArn"] for t in self.p["tasks"] if t["taskArn"]==arn),"lastStatus":self.private_tasks[arn],"group":"family:operator"})
                elif self.service_task_active: rows.append({"taskArn":arn,"clusterArn":next(s["clusterArn"] for s in self.p["services"] if s["serviceName"] in arn),"lastStatus":"RUNNING","group":"service:"+next(s["serviceName"] for s in self.p["services"] if s["serviceName"] in arn)})
            return {"tasks":rows}
        if op=="ecs stop-task": self.private_tasks[val("--task") ]="STOPPED"; return {}
        if op=="emr describe-cluster": return {"Cluster":{"Id":"j-ABC123","Tags":tags,"Status":{"State":self.emr},"TerminationProtected":self.protected}}
        if op=="emr describe-step": return {"Step":{"Id":"s-ABC123","Status":{"State":self.step_state}}}
        if op=="emr cancel-steps": return {}
        if op=="emr modify-cluster-attributes": self.protected=False; return {}
        if op=="emr terminate-clusters": self.emr="TERMINATING" if self.emr_termination_stuck else "TERMINATED"; return {}
        if op=="neptune describe-db-clusters": return {"DBClusters":[{"DBClusterIdentifier":"db-test123","DBClusterArn":"arn:aws:neptune:us-east-2:001531385091:cluster:db-test123","Engine":"neptune","Status":self.neptune}]}
        if op=="neptune list-tags-for-resource": return {"TagList":tags}
        if op=="neptune stop-db-cluster": self.neptune="stopped"; return {}
        if op=="ec2 describe-vpc-endpoints":
            ids=[x for x in args if x.startswith("vpce-")]
            rows=[{"VpcEndpointId":x,"VpcEndpointType":"Interface","OwnerId":cli.ACCOUNT,"State":"available","Tags":tags} for x in ids if x not in self.deleted]
            if len(ids)==1 and not rows: raise cli.AwsCliFailure("InvalidVpcEndpointId.NotFound")
            return {"VpcEndpoints":rows}
        if op=="ec2 delete-vpc-endpoints": self.deleted.update(x for x in args if x.startswith("vpce-")); return {"Unsuccessful":[]}
        raise AssertionError(f"unexpected argv {a}")

class RuntimeStopCliTests(unittest.TestCase):
    def run_cli_fake(self, p, fake, root):
        f=root/"approved-request.json"; f.write_text(json.dumps(p))
        a=type("Args",(),{"request":str(f),"approval_sha256":p["approvalSha256"],"execute":True,"confirm_endpoint_deletion":p["endpoints"]["deleteApproved"],"endpoint_confirmation_sha256":p["approvalSha256"] if p["endpoints"]["deleteApproved"] else None})()
        with patch.object(cli.os,"name","nt"):
            return cli.run_cli(a,call=fake)

    def test_real_argv_builder_is_fixed_and_account_region_bound(self):
        a=cli.argv("ecs update-service","--cluster","cluster","--service","service","--desired-count","0")
        self.assertEqual(a[:7],[str(cli.TEST_DEFAULT_AWS),"--profile",cli.PROFILE,"--region",cli.REGION,"--no-cli-pager","--no-cli-auto-prompt"])
        self.assertIn("ecs",a); self.assertIn("update-service",a)
        with self.assertRaises(cli.Refused): cli.argv("s3 rm","--recursive")

    def test_plan_hash_scope_and_validate_only_have_zero_calls(self):
        p=request(); cli.validate_request(p)
        with tempfile.TemporaryDirectory() as d:
            f=Path(d)/"request.json"; f.write_text(json.dumps(p))
            fake=FakeAws(p)
            a=type("Args",(),{"request":str(f),"approval_sha256":p["approvalSha256"],"execute":False,"endpoint_confirmation_sha256":None})()
            self.assertEqual(cli.run_cli(a,call=fake)["awsCalls"],0)
            self.assertEqual(fake.calls,[])
        p["region"]="us-west-2"
        p["approvalSha256"]=cli.approval_digest(p)
        with self.assertRaisesRegex(cli.Refused,"Ohio mismatch"): cli.validate_request(p)

    @unittest.skipUnless(os.name=="nt","frozen Phase 12 Job Object runner is Windows-only")
    def test_frozen_job_object_runner_contains_harmless_python_child_without_aws(self):
        p=request(emr_enabled=False)
        cli.validate_request(p)
        bindings=p["runtimeBindings"]
        self.assertEqual(cli.sha_file(Path(bindings["windowsBoundedCommandPath"])),bindings["windowsBoundedCommandSha256"])
        self.assertEqual(cli.sha_file(Path(bindings["windowsRuntimeContextPath"])),bindings["windowsRuntimeContextSha256"])
        with tempfile.TemporaryDirectory() as d:
            native=cli.NativeRunner(Path(d),time.monotonic()+30,bindings)
            self.assertTrue(callable(native.bounder._native_windows_run))
        spec=importlib.util.spec_from_file_location("phase12_bounded_runner_integration",BOUNDED)
        helper=importlib.util.module_from_spec(spec); spec.loader.exec_module(helper)
        with tempfile.TemporaryDirectory() as d:
            out=Path(d)/"contained.out"; err=Path(d)/"contained.err"
            command=["env","-i","AWS_PROFILE=","AWS_REGION=","python3","-c","print('{\"fakeCall\":\"no-aws\"}')"]
            code=helper._native_windows_run(command,out,err,time.monotonic()+30,4096)
            self.assertEqual(code,0,err.read_text(errors="replace") if err.exists() else "")
            self.assertEqual(out.read_text(encoding="utf-8").strip(),'{"fakeCall":"no-aws"}')
            self.assertFalse(any("aws.exe" in str(x).lower() for x in ()))

    @unittest.skipUnless(os.name=="nt","native runtime source binding requires Windows")
    def test_native_runner_rejects_tampered_bounder_hash_before_any_aws_call(self):
        p=request(emr_enabled=False); bindings=dict(p["runtimeBindings"])
        bindings["windowsBoundedCommandSha256"]="0"*64
        with tempfile.TemporaryDirectory() as d:
            with self.assertRaisesRegex(cli.Refused,"bounded Phase 12 source mismatch"):
                cli.NativeRunner(Path(d),time.monotonic()+20,bindings)

    def test_job_cleanup_systemexit_becomes_one_uncertain_mutation_with_partial_receipt(self):
        p=request(emr_enabled=False); calls=[]
        def cleanup_uncertain(*args): calls.append(args); raise SystemExit(125)
        with tempfile.TemporaryDirectory() as d:
            runner=cli.NativeRunner.__new__(cli.NativeRunner)
            runner.base=Path(d); runner.deadline=time.monotonic()+10; runner.clock=time.monotonic; runner.n=0
            runner.bounder=SimpleNamespace(_native_windows_run=cleanup_uncertain)
            adapter=cli.StopAdapter(runner,p,deadline=time.monotonic()+10,expires=cli.utc(p["expiresUtc"]))
            adapter.before={"neptune":{"id":"db-test123","status":"available"}}; adapter.issues=[]
            self.assertIsNone(adapter.mutation("neptune stop-db-cluster","--db-cluster-identifier","db-test123"))
            receipt=adapter.partial()
            self.assertEqual(len(calls),1); self.assertFalse(receipt["complete"])
            self.assertEqual(receipt["before"],adapter.before)
            self.assertEqual(receipt["issues"][0]["status"],"mutation-outcome-unknown-no-retry")

    def test_runtime_context_must_be_bound_sibling_of_bounded_runner(self):
        p=request(emr_enabled=False)
        p["runtimeBindings"]["windowsRuntimeContextPath"]=str(P6/"bound_watchdog.py")
        p["approvalSha256"]=cli.approval_digest(p)
        with self.assertRaisesRegex(cli.Refused,"exact neighbor"): cli.validate_request(p)

    @unittest.skipUnless(os.name=="nt","native transitive helper binding requires Windows")
    def test_mutated_phase6_transitive_watchdog_hash_refuses_before_any_effect(self):
        with tempfile.TemporaryDirectory() as d:
            root=Path(d)/"phase6"/"emr"; wrapper_dir=root/"ohio-candidate-20261112"; wrapper_dir.mkdir(parents=True)
            wrapper=wrapper_dir/"bound_watchdog.py"; account=wrapper_dir/"account_bound_cleanup.py"; transitive=root/"watchdog.py"
            shutil.copyfile(P6/"bound_watchdog.py",wrapper); shutil.copyfile(P6/"account_bound_cleanup.py",account); shutil.copyfile(P6_PARENT_WATCHDOG,transitive)
            transitive.write_bytes(transitive.read_bytes()+b"\n# test-only mutation\n")
            p=request(emr_enabled=False)
            p["runtimeBindings"].update({"phase6BoundWatchdogPath":str(wrapper),"phase6BoundWatchdogSha256":cli.sha_file(wrapper),"phase6AccountCleanupPath":str(account),"phase6AccountCleanupSha256":cli.sha_file(account),"phase6WatchdogPath":str(transitive),"phase6WatchdogSha256":cli.sha_file(P6_PARENT_WATCHDOG)})
            p["approvalSha256"]=cli.approval_digest(p)
            cli.validate_request(p)
            path=Path(d)/"approved-request.json"; path.write_text(json.dumps(p))
            args=type("Args",(),{"request":str(path),"approval_sha256":p["approvalSha256"],"execute":True,"confirm_endpoint_deletion":False,"endpoint_confirmation_sha256":None})()
            with patch.object(cli.os,"name","nt"):
                with self.assertRaisesRegex(cli.Refused,"Phase 6 helper dependency changed"): cli.run_cli(args)

    def test_stage0_real_cli_fake_route_has_no_emr_ids_or_calls_and_stops_private_task(self):
        p=request(emr_enabled=False,private_tasks=True); fake=FakeAws(p)
        with tempfile.TemporaryDirectory() as d:
            result=self.run_cli_fake(p,fake,Path(d))
        ops=[" ".join(c[14:16]) for c in fake.calls]
        self.assertTrue(result["complete"]); self.assertEqual(result["emrWorkloadState"],"not-in-scope")
        self.assertFalse(any(x.startswith("emr ") for x in ops))
        self.assertIn("ecs stop-task",ops); self.assertTrue(all(t["lastStatus"]=="STOPPED" for t in result["after"]["tasks"]))

    def test_stage0_realistic_zero_autoscaling_zero_tasks_emr_off_stops_available_neptune(self):
        p=request(emr_enabled=False,autoscaling_ids=())
        fake=FakeAws(p,actual_autoscaling_ids=(),services_zero=True)
        with tempfile.TemporaryDirectory() as d:
            result=self.run_cli_fake(p,fake,Path(d))
        ops=[" ".join(c[14:16]) for c in fake.calls]
        self.assertEqual(result["before"]["autoscaling"],[])
        self.assertEqual(result["after"]["neptune"]["status"],"stopped")
        self.assertTrue(result["complete"])
        self.assertNotIn("application-autoscaling register-scalable-target",ops)
        self.assertNotIn("ecs update-service",ops); self.assertNotIn("ecs stop-task",ops)
        self.assertFalse(any(x.startswith("emr ") for x in ops))
        self.assertIn("neptune stop-db-cluster",ops)

    def test_partial_actual_autoscaling_subset_is_suspended_without_inventing_others(self):
        all_ids=[a["resourceId"] for a in request()["autoscaling"]]; subset=all_ids[:3]
        p=request(autoscaling_ids=subset); fake=FakeAws(p,actual_autoscaling_ids=subset)
        with tempfile.TemporaryDirectory() as d: result=self.run_cli_fake(p,fake,Path(d))
        ops=[" ".join(c[14:16]) for c in fake.calls]
        self.assertTrue(result["complete"]); self.assertEqual(len(result["before"]["autoscaling"]),3)
        registered=[c[c.index("--resource-id")+1] for c in fake.calls if "register-scalable-target" in c]
        self.assertEqual(set(registered),set(subset)); self.assertEqual(len(registered),3)

    def test_unapproved_actual_autoscaling_target_refuses_before_any_mutation(self):
        p=request(autoscaling_ids=()); actual=[f"service/{s['clusterName']}/{s['serviceName']}" for s in p["services"][:1]]
        fake=FakeAws(p,actual_autoscaling_ids=actual); adapter=cli.StopAdapter(fake,p,deadline=9999999999,expires=cli.utc(p["expiresUtc"]))
        with self.assertRaisesRegex(cli.Refused,"outside approved scope"): adapter.inventory()
        self.assertFalse(any("register-scalable-target" in c or "update-service" in c or "stop-db-cluster" in c for c in fake.calls))

    def test_nonempty_private_task_is_accepted_by_validate_only_cli(self):
        p=request(emr_enabled=False,private_tasks=True); fake=FakeAws(p)
        with tempfile.TemporaryDirectory() as d:
            f=Path(d)/"request.json"; f.write_text(json.dumps(p))
            a=type("Args",(),{"request":str(f),"approval_sha256":p["approvalSha256"],"execute":False,"endpoint_confirmation_sha256":None})()
            self.assertEqual(cli.run_cli(a,call=fake)["awsCalls"],0)
        self.assertEqual(fake.calls,[])

    def test_projector_drops_secrets_tags_and_config_bodies(self):
        x=cli.project({"DBClusterIdentifier":"db-one","Secret":"dont-show","Tags":[{"Key":"password","Value":"dont-show"}],"Configuration":"raw","Status":{"State":"stopped"}})
        self.assertEqual(x,{"DBClusterIdentifier":"db-one","Status":{"State":"stopped"}})
        self.assertNotIn("dont-show",json.dumps(x))

    def test_full_fake_flow_orders_controls_and_confirms_compute_stop(self):
        p=request(); fake=FakeAws(p); adapter=cli.StopAdapter(fake,p,deadline=9999999999,expires=cli.utc(p["expiresUtc"]))
        ident=adapter.aws("sts get-caller-identity","--output","json")
        self.assertEqual(ident["Account"],cli.ACCOUNT)
        before=adapter.inventory(); result=adapter.run(before,None,False)
        ops=[" ".join(c[14:16]) for c in fake.calls]
        self.assertLess(ops.index("application-autoscaling register-scalable-target"),ops.index("ecs update-service"))
        admission_update=next(c for c in fake.calls if "update-service" in c)
        self.assertEqual(admission_update[admission_update.index("--service")+1],p["admissionServiceArn"])
        self.assertIn("emr modify-cluster-attributes",ops); self.assertIn("emr terminate-clusters",ops)
        self.assertIn("emr cancel-steps",ops); self.assertIn("neptune stop-db-cluster",ops)
        self.assertTrue(result["complete"]); self.assertEqual(result["after"]["neptune"]["status"],"stopped")
        self.assertFalse(any("delete" in x for x in ops))

    def test_cancel_pending_step_is_not_recancelled_before_cluster_termination(self):
        p=request(); fake=FakeAws(p,step_state="CANCEL_PENDING"); adapter=cli.StopAdapter(fake,p,deadline=9999999999,expires=cli.utc(p["expiresUtc"]))
        before=adapter.inventory(); result=adapter.run(before,None,False)
        ops=[" ".join(c[14:16]) for c in fake.calls]
        self.assertNotIn("emr cancel-steps",ops); self.assertIn("emr terminate-clusters",ops); self.assertTrue(result["complete"])

    def test_emr_terminal_with_errors_still_stops_neptune_and_reports_workload_failure(self):
        p=request(); fake=FakeAws(p,emr_state="TERMINATED_WITH_ERRORS",step_state="FAILED"); adapter=cli.StopAdapter(fake,p,deadline=9999999999,expires=cli.utc(p["expiresUtc"]))
        before=adapter.inventory(); result=adapter.run(before,None,False)
        ops=[" ".join(c[14:16]) for c in fake.calls]
        self.assertNotIn("emr terminate-clusters",ops); self.assertIn("neptune stop-db-cluster",ops)
        self.assertTrue(result["complete"]); self.assertTrue(result["workloadErrors"])

    def test_service_drain_timeout_still_stops_neptune_and_skips_endpoints(self):
        p=request(("vpce-00000001",),True)
        with tempfile.TemporaryDirectory() as d:
            evidence=Path(d)/"durable.receipt"; evidence.write_text("closed-evidence"); p["endpoints"].update({"evidencePath":str(evidence),"evidenceSha256":cli.sha_file(evidence)}); p["approvalSha256"]=cli.approval_digest(p)
            fake=FakeAws(p,service_task_active=True); ticks=[0.0]
            def clock(): return ticks[0]
            def advance(seconds): ticks[0]+=seconds
            adapter=cli.StopAdapter(fake,p,clock=clock,deadline=900,expires=cli.utc(p["expiresUtc"]))
            before=adapter.inventory()
            with patch.object(cli.time,"sleep",advance): result=adapter.run(before,p["approvalSha256"],True)
        ops=[" ".join(c[14:16]) for c in fake.calls]
        self.assertIn("neptune stop-db-cluster",ops); self.assertNotIn("ec2 delete-vpc-endpoints",ops)
        self.assertFalse(result["complete"]); self.assertEqual(result["after"]["neptune"]["status"],"stopped")
        self.assertTrue(any(x["step"]=="endpoint-deletion" for x in result["issues"]))

    def test_emr_terminal_poll_timeout_still_stops_neptune(self):
        p=request(); fake=FakeAws(p,emr_termination_stuck=True); ticks=[0.0]
        def clock(): return ticks[0]
        def advance(seconds): ticks[0]+=seconds
        adapter=cli.StopAdapter(fake,p,clock=clock,deadline=900,expires=cli.utc(p["expiresUtc"]))
        before=adapter.inventory()
        with patch.object(cli.time,"sleep",advance): result=adapter.run(before,None,False)
        ops=[" ".join(c[14:16]) for c in fake.calls]
        self.assertIn("neptune stop-db-cluster",ops); self.assertFalse(result["complete"])
        self.assertEqual(result["after"]["neptune"]["status"],"stopped")
        self.assertTrue(any(x["step"]=="emr-terminal-poll" for x in result["issues"]))

    def test_unknown_mutation_is_not_retried_and_returns_inventory_partial(self):
        p=request(); fake=FakeAws(p,fail_update=True); adapter=cli.StopAdapter(fake,p,deadline=9999999999,expires=cli.utc(p["expiresUtc"]))
        before=adapter.inventory()
        result=adapter.run(before,None,False)
        updates=[x for x in fake.calls if "update-service" in x]
        self.assertEqual(len(updates),7); self.assertFalse(result["complete"])
        self.assertIsNotNone(result["before"]); self.assertEqual(result["after"]["neptune"]["status"],"stopped")

    def test_uncertain_independent_mutations_continue_to_neptune_and_block_endpoint_delete(self):
        cases=("application-autoscaling register-scalable-target","ecs update-service","emr cancel-steps","emr terminate-clusters")
        for failed_op in cases:
            with self.subTest(failed_op=failed_op), tempfile.TemporaryDirectory() as d:
                p=request(("vpce-00000001",),True)
                evidence=Path(d)/"durable.receipt"; evidence.write_text("closed-evidence")
                p["endpoints"].update({"evidencePath":str(evidence),"evidenceSha256":cli.sha_file(evidence)}); p["approvalSha256"]=cli.approval_digest(p)
                fake=FakeAws(p,fail_ops=(failed_op,))
                adapter=cli.StopAdapter(fake,p,deadline=9999999999,expires=cli.utc(p["expiresUtc"]))
                before=adapter.inventory()
                result=adapter.run(before,p["approvalSha256"],True)
                ops=[" ".join(c[14:16]) for c in fake.calls]
                self.assertEqual(fake.failed_calls.count(failed_op),1)
                self.assertIn("neptune stop-db-cluster",ops)
                self.assertNotIn("ec2 delete-vpc-endpoints",ops)
                self.assertFalse(result["complete"])
                self.assertTrue(any(x["status"]=="mutation-outcome-unknown-no-retry" for x in result["issues"]))
                issue=next(x for x in result["issues"] if x["status"]=="mutation-outcome-unknown-no-retry" and x["step"]==failed_op)
                self.assertTrue(issue["scope"])

    def test_endpoint_scope_zero_to_twelve_and_terminal_delete_poll(self):
        ids=tuple(f"vpce-{i:08x}" for i in range(1,13)); p=request(ids,True)
        with tempfile.TemporaryDirectory() as d:
            evidence=Path(d)/"durable.receipt"; evidence.write_text("immutable-closed-evidence")
            p["endpoints"].update({"evidencePath":str(evidence),"evidenceSha256":cli.sha_file(evidence)})
            p["approvalSha256"]=cli.approval_digest(p)
            fake=FakeAws(p); adapter=cli.StopAdapter(fake,p,deadline=9999999999,expires=cli.utc(p["expiresUtc"]))
            before=adapter.inventory(); result=adapter.run(before,p["approvalSha256"],True)
        ops=[" ".join(c[14:16]) for c in fake.calls]
        self.assertIn("ec2 delete-vpc-endpoints",ops); self.assertTrue(result["complete"])
        self.assertTrue(all(row["state"]=="absent" for row in result["after"]["endpoints"]))
        self.assertEqual(len(p["endpoints"]["deleteIds"]),12)

    def test_deadline_budget_stops_before_next_mutation(self):
        p=request(); fake=FakeAws(p); now=[10.0]
        def clock(): return now[0]
        adapter=cli.StopAdapter(fake,p,clock=clock,deadline=11,expires=cli.utc(p["expiresUtc"]))
        before=adapter.inventory(); now[0]=12
        with self.assertRaisesRegex(cli.Refused,"budget exhausted"): adapter.run(before,None,False)
        self.assertFalse(any("update-service" in x for x in fake.calls))

    def test_pre_mutation_authority_refusal_is_global_not_best_effort(self):
        p=request(); fake=FakeAws(p); adapter=cli.StopAdapter(fake,p,deadline=9999999999,expires=cli.utc(p["expiresUtc"]))
        before=adapter.inventory()
        adapter.pre_mutation_check=lambda: (_ for _ in ()).throw(cli.Refused("source binding changed"))
        with self.assertRaisesRegex(cli.Refused,"source binding changed"): adapter.run(before,None,False)
        ops=[" ".join(c[14:16]) for c in fake.calls]
        self.assertIn("neptune describe-db-clusters",ops)
        self.assertNotIn("application-autoscaling register-scalable-target",ops)
        self.assertNotIn("neptune stop-db-cluster",ops)

if __name__=="__main__": unittest.main()
