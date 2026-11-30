"""Synthetic-only, zero-cloud tests for the exact three-resource cleanup controller."""
from __future__ import annotations

from copy import deepcopy
from datetime import datetime, timedelta, timezone
import hashlib
import importlib.util
import json
import os
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch

DEFAULT_MODULE = Path(__file__).parents[1] / "emr_ephemeral_cleanup.py"
MODULE_PATH = Path(os.environ.get("EMR_EPHEMERAL_CLEANUP_SOURCE", DEFAULT_MODULE))
if not MODULE_PATH.is_file():
    raise RuntimeError(f"cleanup module not available at {MODULE_PATH}")
spec = importlib.util.spec_from_file_location("cleanup_under_test", MODULE_PATH)
cleanup = importlib.util.module_from_spec(spec)
sys.modules[spec.name] = cleanup
spec.loader.exec_module(cleanup)

TARGETS = tuple(cleanup.TARGETS)
IDS = ("vpce-0123456789abcdef0", "scholarchain-course-emr-idle", "scholarchain-course-emr-unhealthy-nodes")
UUID = "11111111-2222-4333-8444-555555555555"
CREATION_PRESTATE_SHA256 = hashlib.sha256(b"SYNTHETIC_NOAUTHORITY creation-time Terraform state bytes").hexdigest()
STOP_TEST_SOURCE = Path(os.environ.get("EMR_RUNTIME_STOP_TEST_SOURCE", r"C:\s6lc261114\scripts\phase15\tests\test_runtime_stop_emr_only_cli.py"))


def load_stop_test_module():
    if not STOP_TEST_SOURCE.is_file():
        raise RuntimeError(f"maintained synthetic STOP fixture unavailable at {STOP_TEST_SOURCE}")
    stop_spec = importlib.util.spec_from_file_location("runtime_stop_emr_only_fixture_under_test", STOP_TEST_SOURCE)
    stop_tests = importlib.util.module_from_spec(stop_spec)
    sys.modules[stop_spec.name] = stop_tests
    stop_spec.loader.exec_module(stop_tests)
    return stop_tests


def canon(obj):
    return (json.dumps(obj, sort_keys=True, separators=(",", ":"), ensure_ascii=False) + "\n").encode()


def digest(raw):
    return hashlib.sha256(raw).hexdigest()


def _attributes(cluster="j-SYNTHETIC"):
    return [
        {"vpc_id":"vpc-synthetic", "subnet_ids":["subnet-a","subnet-b"], "service_name":"com.amazonaws.us-east-2.sts", "tags":{"owner":"synthetic"}},
        {"namespace":"AWS/ElasticMapReduce", "alarm_name":"scholarchain-course-emr-idle", "metric_name":"IsIdle", "dimensions":{"JobFlowId":cluster}, "comparison_operator":"GreaterThanOrEqualToThreshold", "threshold":1, "period":300, "evaluation_periods":2, "tags":{"owner":"synthetic"}},
        {"namespace":"AWS/ElasticMapReduce", "alarm_name":"scholarchain-course-emr-unhealthy-nodes", "metric_name":"YARNUnhealthyNodes", "dimensions":{"JobFlowId":cluster}, "comparison_operator":"GreaterThanOrEqualToThreshold", "threshold":1, "period":300, "evaluation_periods":1, "tags":{"owner":"synthetic"}},
    ]


def fixture():
    now = datetime.now(timezone.utc).replace(microsecond=0)
    z = lambda dt: dt.isoformat().replace("+00:00", "Z")
    backend = {"key":"synthetic/state.tfstate", "sha256":"e"*64, "lineage":UUID, "serial":167, "statePath":"C:/SYNTHETIC_NOAUTHORITY/state.tfstate", "receiptPath":"C:/SYNTHETIC_NOAUTHORITY/backend-receipt.json", "receiptSha256":"d"*64, "backendMetadataSha256":"ABSENT_IMPLICIT_LOCAL"}
    scope = {"savedPlanSha256":"6"*64,"stateSha256":backend["sha256"],"stateLineage":UUID,"resourceAddress":"aws_emr_cluster.main[0]","clusterId":"j-SYNTHETIC","approvalSha256":"7"*64,"ownershipTags":{"owner":"synthetic"},"creationWindowUtc":{"start":z(now-timedelta(hours=1)),"end":z(now)}}
    stop_body = {"complete":True,"status":"terminated","state":"TERMINATED","clusterId":"j-SYNTHETIC","approvedScope":scope}
    stop_raw = canon(stop_body)
    targets = [{"address":a,"type":t} for a,t in TARGETS]
    rows = [{"address":a,"type":t,"id":i,"attributes":attrs} for (a,t),i,attrs in zip(TARGETS,IDS,_attributes())]
    projection = {"schema":"scholarchain.terraform-state-metadata.v1","status":"COMPLETE","state_format_version":4,"terraform_version":"1.17.0","lineage":UUID,"serial":167,"input_sha256":backend["sha256"],"resource_rows":[{"address":a,"type":t,"id":i,"id_status":"included"} for (a,t),i in zip(TARGETS,IDS)]+[{"address":"aws_s3_bucket.retained","type":"aws_s3_bucket","id":"synthetic-retained","id_status":"included"}],"resource_rows_emitted":4,"resource_row_cap":256}
    projection_raw = canon(projection)
    inventory = {"schema":"scholarchain.phase15.emr-ephemeral-cleanup-preinventory.v1","status":"COMPLETE","capturedAt":z(now),"sourceCommit":"a"*40,"state":deepcopy(backend),"accountId":"001531385091","region":"us-east-2","rows":rows,"stateProjection":{"path":"C:/SYNTHETIC_NOAUTHORITY/pre-projection.json","sha256":digest(projection_raw)}}
    inv_raw = canon(inventory)
    request = {"schema":"scholarchain.phase15.emr-ephemeral-cleanup-plan-request.v2","status":"COORDINATOR_AUTHORIZED_EXACT_THREE_RESOURCE_PLAN_ONLY","requestId":"SYNTHETIC_NOAUTHORITY","createdAt":z(now),"expiresAt":z(now+timedelta(minutes=30)),"source":{"commit":"a"*40,"tree":"b"*40,"configSha256":"c"*64,"providerLockSha256":"d"*64},"backend":backend,"creationPlanSha256":"6"*64,"creationPreStateSha256":CREATION_PRESTATE_SHA256,"accountId":"001531385091","region":"us-east-2","profile":"synthetic-profile","expectedIdentity":{"Account":"001531385091","Arn":"arn:aws:sts::001531385091:assumed-role/AccountFullAccessRole/synthetic-session"},"postStopReceipt":{"path":"C:/SYNTHETIC_NOAUTHORITY/post-stop.json","sha256":digest(stop_raw),**stop_body},"preInventory":{"path":"C:/SYNTHETIC_NOAUTHORITY/pre-inventory.json","sha256":digest(inv_raw)},"targets":targets,"plan":{"path":"C:/SYNTHETIC_NOAUTHORITY/cleanup.tfplan","jsonPath":"C:/SYNTHETIC_NOAUTHORITY/cleanup.tfplan.json","receiptPath":"C:/SYNTHETIC_NOAUTHORITY/cleanup.receipt.json"},"sourceRoot":"C:/SYNTHETIC_NOAUTHORITY/source","terraformRoot":"C:/SYNTHETIC_NOAUTHORITY/source/infra/terraform/phase12-local-20261118","tfDataDir":"C:/SYNTHETIC_NOAUTHORITY/data","tfvarsPath":"C:/SYNTHETIC_NOAUTHORITY/tfvars","tfvarsSha256":"8"*64,"bounds":{"operatorSeconds":900,"totalSeconds":960,"reserveSeconds":60,"lock":True,"lockTimeoutSeconds":5,"parallelism":1}}
    request["postState"]={"projectionPath":"C:/SYNTHETIC_NOAUTHORITY/post-projection.json","receiptPath":"C:/SYNTHETIC_NOAUTHORITY/completion.json"}
    plan = {"resource_changes":[{"address":a,"mode":"managed","type":t,"name":a.split(".")[1].split("[")[0],"change":{"actions":["delete"],"before":{"id":i,**attrs},"after":None}} for (a,t),i,attrs in zip(TARGETS,IDS,_attributes())]}
    approval = {"schema":"scholarchain.phase15.emr-ephemeral-cleanup-apply-approval.v1","status":"HUMAN_APPROVED_EXACT_THREE_RESOURCE_CLEANUP","requestSha256":digest(canon(request)),"decisionId":"SYNTHETIC_NOAUTHORITY","decidedAt":z(now),"expiresAt":z(now+timedelta(minutes=30)),"planSha256":"2"*64,"planJsonSha256":"3"*64,"planReceiptSha256":"4"*64,"controllerSha256":"5"*64,"sourceCommit":request["source"]["commit"],"stateSha256":backend["sha256"],"preInventorySha256":request["preInventory"]["sha256"],"postStopReceiptSha256":request["postStopReceipt"]["sha256"],"targetIds":list(IDS)}
    return request, inventory, plan, approval, stop_body, projection, projection_raw


def assert_refused(test, callback):
    with test.assertRaises(cleanup.Refused):
        callback()


def dispatch_bound(request, inventory, source_root, tf_root, tf_data_dir, output_dir, mode, **kwargs):
    """Write a synthetic exact request file and exercise the maintained bound route."""
    request_path=kwargs.pop("request_path",None)
    request_sha256=kwargs.pop("request_sha256",None)
    if request_path is None:
        request_path=Path(output_dir).parent/"cleanup-request.synthetic.json"
        raw=canon(request)
        request_path.write_bytes(raw)
        request_sha256=request_sha256 or digest(raw)
    return cleanup.dispatch(request,inventory,source_root,tf_root,tf_data_dir,output_dir,mode,
                            request_path=request_path,request_sha256=request_sha256,**kwargs)


class CleanupContractTests(unittest.TestCase):
    def test_exact_three_delete_only_plan_and_noops(self):
        req, inv, plan, *_ = fixture()
        self.assertEqual(len(cleanup.validate_cleanup_plan(plan, req, inv)), 3)
        plan["resource_changes"].append({"address":"aws_s3_bucket.retained","mode":"managed","type":"aws_s3_bucket","name":"retained","change":{"actions":["no-op"],"before":{"id":"x"},"after":{"id":"x"}}})
        self.assertEqual(len(cleanup.validate_cleanup_plan(plan, req, inv)), 3)
        for actions in (["create"],["update"],["delete","create"],["create","delete"]):
            req, inv, doc, *_ = fixture(); doc["resource_changes"][0]["change"]["actions"] = actions
            assert_refused(self, lambda: cleanup.validate_cleanup_plan(doc, req, inv))

    def test_missing_duplicate_other_target_wrong_id_or_attribute_drift_refuse(self):
        mutations = (lambda p:p["resource_changes"].pop(), lambda p:p["resource_changes"].append(deepcopy(p["resource_changes"][0])),
                     lambda p:p["resource_changes"][0]["change"]["before"].update(id="vpce-wrong"),
                     lambda p:p["resource_changes"][0]["change"]["before"].update(vpc_id="vpc-wrong"),
                     lambda p:p["resource_changes"][0].update(address="aws_iam_role.deployment",type="aws_iam_role"))
        for mutate in mutations:
            req, inv, plan, *_=fixture(); mutate(plan)
            assert_refused(self, lambda: cleanup.validate_cleanup_plan(plan, req, inv))

    def test_actual_stop_producer_terminal_scope_and_inventory_bindings(self):
        req, inv, _, _, stop, *_ = fixture()
        cleanup.validate_request(req); cleanup.validate_pre_inventory(inv, req); cleanup.validate_post_stop_receipt(stop, req)
        for mutate in (lambda r:r.update(status="STOPPED"),lambda r:r.update(complete=False),
                       lambda r:r["approvedScope"].update(stateLineage="other"),lambda r:r.update(clusterId="j-OTHER")):
            bad=deepcopy(stop); mutate(bad); assert_refused(self, lambda:cleanup.validate_post_stop_receipt(bad,req))
        for mutate in (lambda r:r.update(region="us-west-2"),lambda r:r["state"].update(serial=168),
                       lambda r:r["rows"][1]["attributes"].update(metric_name="wrong"),lambda r:r["rows"].pop()):
            bad=deepcopy(inv); mutate(bad); assert_refused(self, lambda:cleanup.validate_pre_inventory(bad,req))

    def test_maintained_stop_producer_binds_current_postapply_state_not_creation_prestate(self):
        with tempfile.TemporaryDirectory(prefix="SYNTHETIC_NOAUTHORITY-") as td:
            req,inv,plan,_,_,_,_,output,helper=dispatch_setup(Path(td))
            stop_tests=load_stop_test_module()
            sf=stop_tests.Fixture("partial-owned-resource")
            self.addCleanup(sf.close)
            stop_req=sf.request
            post=stop_req["poststate"]
            # Rebind the maintained producer fixture to the exact current state
            # being cleaned; the creation pre-state remains an independent value.
            post["stateSha256"]=req["backend"]["sha256"]
            post["stateLineage"]=req["backend"]["lineage"]
            post["stateSerial"]=req["backend"]["serial"]
            projection_path=Path(post["projectionPath"])
            projection=json.loads(projection_path.read_text(encoding="utf-8"))
            projection.update(input_sha256=post["stateSha256"],lineage=post["stateLineage"],serial=post["stateSerial"])
            projection_hash=stop_tests.dump(projection_path,projection)
            post["projectionSha256"]=projection_hash
            stop_req["approvalSha256"]=stop_tests.cli._digest(stop_req)
            stop_tests.dump(sf.path,stop_req)
            stopped=stop_tests.cli.run_cli(sf.args(),call=stop_tests.FakeNative(),sleeper=lambda _seconds:None)
            scope=stopped["approvedScope"]
            self.assertEqual(scope["stateSha256"],req["backend"]["sha256"])
            self.assertNotEqual(scope["stateSha256"],req["creationPreStateSha256"])
            self.assertEqual(scope["savedPlanSha256"],post["savedPlanSha256"])
            req["creationPlanSha256"]=scope["savedPlanSha256"]
            req["backend"]["lineage"]=scope["stateLineage"]
            req["postStopReceipt"]=deepcopy(stopped)
            receipt_path=Path(td)/"maintained-stop-receipt.synthetic.json"
            receipt_path.write_bytes(canon(stopped))
            req["postStopReceipt"].update(path=str(receipt_path),sha256=digest(receipt_path.read_bytes()))
            req["postStopReceipt"].pop("calls",None); req["postStopReceipt"].pop("operations",None)
            req["postStopReceipt"].pop("mutationAttempts",None); req["postStopReceipt"].pop("neptuneCalls",None); req["postStopReceipt"].pop("ecsCalls",None)
            req["postStopReceipt"].pop("stepListingComplete",None); req["postStopReceipt"].pop("poststateMode",None)
            cluster=stopped["clusterId"]
            for row in inv["rows"][1:]: row["attributes"]["dimensions"]={"JobFlowId":cluster}
            for row in plan["resource_changes"][1:]: row["change"]["before"]["dimensions"]={"JobFlowId":cluster}
            inv_path=Path(req["preInventory"]["path"]); inv_raw=canon(inv); inv_path.write_bytes(inv_raw)
            req["preInventory"]["sha256"]=digest(inv_raw)
            cleanup.validate_request(req)
            cleanup.validate_pre_inventory(inv,req)
            cleanup.validate_post_stop_receipt(stopped,req)
            self.assertEqual(len(cleanup.validate_cleanup_plan(plan,req,inv)),3)
            calls=[]
            def wrong_identity_only(argv,env,out,err,*_args):
                calls.append(argv[1:])
                Path(out).write_bytes(canon({"Account":"000000000000","Arn":"arn:aws:sts::000000000000:assumed-role/wrong/synthetic"}))
                return 0,{"capturedOutputBytes":1}
            with patch.object(cleanup,"_load_pinned_helper",return_value=helper):
                assert_refused(self,lambda:dispatch_bound(req,inv,req["sourceRoot"],req["terraformRoot"],req["tfDataDir"],output,"plan",capture=wrong_identity_only))
            self.assertEqual(len(calls),1)
            self.assertEqual(calls[0][:2],["sts","get-caller-identity"])

    def test_inventory_older_than_five_minutes_is_valid_while_request_and_state_remain_bound(self):
        req,inv,plan,*_=fixture()
        inv["capturedAt"]=(datetime.now(timezone.utc)-timedelta(minutes=8)).isoformat().replace("+00:00","Z")
        cleanup.validate_request(req)
        cleanup.validate_pre_inventory(inv,req)
        self.assertEqual(len(cleanup.validate_cleanup_plan(plan,req,inv)),3)
        changed=deepcopy(inv); changed["state"]["sha256"]="0"*64
        assert_refused(self,lambda:cleanup.validate_pre_inventory(changed,req))

    def test_expired_request_refuses_before_any_fake_effect(self):
        with tempfile.TemporaryDirectory(prefix="SYNTHETIC_NOAUTHORITY-") as td:
            req,inv,_,_,_,_,_,output,helper=dispatch_setup(Path(td))
            now=datetime.now(timezone.utc)
            req["createdAt"]=(now-timedelta(minutes=20)).isoformat().replace("+00:00","Z")
            req["expiresAt"]=(now-timedelta(minutes=10)).isoformat().replace("+00:00","Z")
            calls=[]
            with patch.object(cleanup,"_load_pinned_helper",return_value=helper):
                assert_refused(self,lambda:dispatch_bound(req,inv,req["sourceRoot"],req["terraformRoot"],req["tfDataDir"],output,"plan",capture=lambda *args:calls.append(args)))
            self.assertEqual(calls,[])

    def test_apply_approval_binds_plan_source_and_exact_ordered_ids(self):
        req, inv, _, approval, *_=fixture()
        cleanup.validate_apply_approval(approval,req,"2"*64,"3"*64,"4"*64,"5"*64,datetime.now(timezone.utc).isoformat(),inv)
        for field,value in (("status","PENDING"),("planSha256","0"*64),("requestSha256","0"*64),("targetIds",list(reversed(IDS)))):
            bad=deepcopy(approval); bad[field]=value
            assert_refused(self,lambda:cleanup.validate_apply_approval(bad,req,"2"*64,"3"*64,"4"*64,"5"*64,datetime.now(timezone.utc).isoformat(),inv))
        assert_refused(self,lambda:cleanup.validate_apply_approval(approval,req,"2"*64,"3"*64,"4"*64,"5"*64,datetime.now(timezone.utc).isoformat()))

    def test_fixed_native_argv_never_accepts_freeform_targets_or_destroy_mode(self):
        argv=cleanup.build_terraform_argv("plan","terraform.fake","tf-root","plan.tfplan","vars.tfvars","C:/state.tfstate")
        self.assertIn("-destroy",argv); self.assertIn("-parallelism=1",argv); self.assertIn("-lock-timeout=5s",argv)
        self.assertEqual([a for a in argv if a.startswith("-target=")],[f"-target={a}" for a,_ in TARGETS])
        assert_refused(self,lambda:cleanup.build_terraform_argv("destroy","terraform.fake","tf","p","v","state"))

    def test_dispatch_plan_fake_sts_plan_show_and_immutable_inputs(self):
        with tempfile.TemporaryDirectory(prefix="SYNTHETIC_NOAUTHORITY-") as td:
            req, inv, plan, approval, stop, proj, proj_raw, output, helper = dispatch_setup(Path(td))
            inv_snapshot=deepcopy(inv); inv_disk=Path(req["preInventory"]["path"]).read_bytes(); calls=[]
            request_raw=json.dumps(req,sort_keys=True,indent=2).encode()+b"\n"
            exact_request_sha=digest(request_raw)
            request_path=Path(td)/"exact-request.json"; request_path.write_bytes(request_raw)
            def capture(argv,env,out,err,timeout,deadline,cap):
                calls.append(argv[1:]); out=Path(out)
                if argv[1:3]==["sts","get-caller-identity"]:
                    out.write_bytes(canon(req["expectedIdentity"]))
                elif "show" in argv:
                    out.write_bytes(canon(plan))
                elif "plan" in argv:
                    out.write_bytes(b"SYNTHETIC_NOAUTHORITY plan output\n")
                    for x in argv:
                        if x.startswith("-out="): Path(x.split("=",1)[1]).write_bytes(b"SYNTHETIC_NOAUTHORITY tfplan\n")
                return 0,{"capturedOutputBytes":1}
            with patch.object(cleanup,"_load_pinned_helper",return_value=helper):
                result=dispatch_bound(req,inv,req["sourceRoot"],req["terraformRoot"],req["tfDataDir"],output,"plan",capture=capture,request_sha256=exact_request_sha,request_path=request_path)
            self.assertEqual([x[:2] for x in calls],[["sts","get-caller-identity"],["-chdir="+req["terraformRoot"],"plan"],["-chdir="+req["terraformRoot"],"show"]])
            self.assertEqual(result["status"],"PLAN_VALIDATED_EXACT_THREE_DELETES")
            self.assertEqual(inv,inv_snapshot); self.assertEqual(Path(req["preInventory"]["path"]).read_bytes(),inv_disk)
            receipt=json.loads(Path(req["plan"]["receiptPath"]).read_text())
            self.assertEqual(receipt["status"],result["status"])
            self.assertEqual(receipt["requestSha256"],exact_request_sha)

    def test_apply_requires_exact_approval_and_poststate_projection_and_preserves_inventory(self):
        with tempfile.TemporaryDirectory(prefix="SYNTHETIC_NOAUTHORITY-") as td:
            req,inv,plan,approval,stop,proj,proj_raw,output,helper=dispatch_setup(Path(td))
            calls=[]
            def capture(argv,env,out,err,timeout,deadline,cap):
                calls.append(argv[1:]); out=Path(out)
                if argv[1:3]==["sts","get-caller-identity"]: out.write_bytes(canon(req["expectedIdentity"]))
                elif "show" in argv: out.write_bytes(canon(plan))
                elif "plan" in argv:
                    out.write_bytes(b"SYNTHETIC_NOAUTHORITY plan output\n")
                    Path(next(x.split("=",1)[1] for x in argv if x.startswith("-out="))).write_bytes(b"SYNTHETIC_NOAUTHORITY tfplan\n")
                elif "apply" in argv: out.write_bytes(b"SYNTHETIC_NOAUTHORITY apply\n")
                if "apply" in argv: Path(req["backend"]["statePath"]).write_bytes(canon(post_state()))
                return 0,{"capturedOutputBytes":1}
            with patch.object(cleanup,"_load_pinned_helper",return_value=helper):
                dispatch_bound(req,inv,req["sourceRoot"],req["terraformRoot"],req["tfDataDir"],output,"plan",capture=capture)
                approval["planSha256"]=cleanup.sha256_file(Path(req["plan"]["path"]))
                approval["planJsonSha256"]=cleanup.sha256_file(Path(req["plan"]["jsonPath"]))
                approval["planReceiptSha256"]=cleanup.sha256_file(Path(req["plan"]["receiptPath"]))
                approval["controllerSha256"]=cleanup.sha256_file(MODULE_PATH)
                approval["requestSha256"]=digest(canon(req))
                approval["preInventorySha256"]=req["preInventory"]["sha256"]
                approval["postStopReceiptSha256"]=req["postStopReceipt"]["sha256"]
                approval_path=Path(td)/"human-approval.synthetic.json"; approval_path.write_bytes(canon(approval))
                result=dispatch_bound(req,inv,req["sourceRoot"],req["terraformRoot"],req["tfDataDir"],output,"apply",approval=approval,approval_sha256=digest(approval_path.read_bytes()),approval_path=approval_path,capture=capture)
            self.assertEqual(result["status"],"CLEANUP_POSTSTATE_VERIFIED")
            self.assertEqual([x[1] for x in calls if len(x)>1 and x[0].startswith("-chdir=") and x[1]=="apply"],["apply"])
            self.assertFalse(any(x[-2:]==["state","pull"] for x in calls))
            apply_argv=next(x for x in calls if "apply" in x)
            self.assertIn("-state="+req["backend"]["statePath"],apply_argv)
            self.assertEqual(len(json.loads(Path(req["postState"]["receiptPath"]).read_text())["targets"]),3)
            self.assertEqual(len(inv["rows"]),3)
            self.assertEqual(inv, json.loads(Path(req["preInventory"]["path"]).read_bytes()))

    def test_missing_or_mismatched_approval_and_wrong_sts_identity_have_no_plan_apply_effect(self):
        with tempfile.TemporaryDirectory(prefix="SYNTHETIC_NOAUTHORITY-") as td:
            req,inv,plan,approval,stop,proj,proj_raw,output,helper=dispatch_setup(Path(td))
            calls=[]
            with patch.object(cleanup,"_load_pinned_helper",return_value=helper):
                assert_refused(self,lambda:dispatch_bound(req,inv,req["sourceRoot"],req["terraformRoot"],req["tfDataDir"],output,"apply",capture=lambda *a: calls.append(a)))
                self.assertEqual(calls,[])
                def wrong_sts(argv,env,out,err,*rest):
                    calls.append(argv[1:]); Path(out).write_bytes(canon({"Account":"000000000000","Arn":"arn:aws:sts::000000000000:assumed-role/wrong/x"})); return 0,{}
                assert_refused(self,lambda:dispatch_bound(req,inv,req["sourceRoot"],req["terraformRoot"],req["tfDataDir"],output,"plan",capture=wrong_sts))
                self.assertEqual(len(calls),1)

    def test_input_mutated_after_sts_refuses_before_plan_and_plan_mutation_before_apply_refuses(self):
        with tempfile.TemporaryDirectory(prefix="SYNTHETIC_NOAUTHORITY-") as td:
            req,inv,plan,approval,stop,proj,proj_raw,output,helper=dispatch_setup(Path(td)); calls=[]
            def mutate_tfvars(argv,env,out,err,*rest):
                calls.append(argv[1:]); Path(out).write_bytes(canon(req["expectedIdentity"]))
                Path(req["tfvarsPath"]).write_text("MUTATED SYNTHETIC\n"); return 0,{}
            with patch.object(cleanup,"_load_pinned_helper",return_value=helper):
                assert_refused(self,lambda:dispatch_bound(req,inv,req["sourceRoot"],req["terraformRoot"],req["tfDataDir"],output,"plan",capture=mutate_tfvars))
            self.assertEqual(len(calls),1); self.assertFalse(Path(req["plan"]["path"]).exists())

    def test_state_mutated_after_sts_refuses_before_native_plan(self):
        with tempfile.TemporaryDirectory(prefix="SYNTHETIC_NOAUTHORITY-") as td:
            req,inv,_,_,_,_,_,output,helper=dispatch_setup(Path(td)); calls=[]
            def mutate_state(argv,env,out,err,*rest):
                calls.append(argv[1:]); Path(out).write_bytes(canon(req["expectedIdentity"]))
                Path(req["backend"]["statePath"]).write_bytes(b"SYNTHETIC_NOAUTHORITY drifted state\n")
                return 0,{"capturedOutputBytes":1}
            with patch.object(cleanup,"_load_pinned_helper",return_value=helper):
                assert_refused(self,lambda:dispatch_bound(req,inv,req["sourceRoot"],req["terraformRoot"],req["tfDataDir"],output,"plan",capture=mutate_state))
            self.assertEqual(len(calls),1)
            self.assertEqual(calls[0][:2],["sts","get-caller-identity"])
            self.assertFalse(any("plan" in call for call in calls))

    def test_backend_state_clone_and_tfdata_metadata_refuse_before_capture(self):
        for variant in ("cloned-state-path","wrong-receipt-tfdata","implicit-tfdata-metadata"):
            with self.subTest(variant=variant), tempfile.TemporaryDirectory(prefix="SYNTHETIC_NOAUTHORITY-") as td:
                req,inv,_,_,_,_,_,output,helper=dispatch_setup(Path(td)); calls=[]
                if variant == "cloned-state-path":
                    clone=Path(td)/"clone.tfstate"; clone.write_bytes(Path(req["backend"]["statePath"]).read_bytes())
                    req["backend"]["statePath"]=str(clone)
                elif variant == "wrong-receipt-tfdata":
                    receipt_path=Path(req["backend"]["receiptPath"])
                    receipt=json.loads(receipt_path.read_text(encoding="utf-8")); receipt["tf_data_dir"]=str(Path(td)/"other-tfdata")
                    receipt_path.write_bytes(canon(receipt)); req["backend"]["receiptSha256"]=digest(receipt_path.read_bytes())
                else:
                    (Path(req["tfDataDir"])/"terraform.tfstate").write_bytes(b"SYNTHETIC_NOAUTHORITY implicit local state")
                with patch.object(cleanup,"_load_pinned_helper",return_value=helper):
                    assert_refused(self,lambda:dispatch_bound(req,inv,req["sourceRoot"],req["terraformRoot"],req["tfDataDir"],output,"plan",capture=lambda *a:calls.append(a)))
                self.assertEqual(calls,[])

    def test_actual_maintained_input_snapshot_binds_explicit_state_and_absent_metadata(self):
        helper_path=Path(__file__).resolve().parents[2] / "phase12" / "windows-plan.py"
        helper_spec=importlib.util.spec_from_file_location("maintained_windows_plan_snapshot",helper_path)
        maintained=importlib.util.module_from_spec(helper_spec); sys.modules[helper_spec.name]=maintained; helper_spec.loader.exec_module(maintained)
        with tempfile.TemporaryDirectory(prefix="SYNTHETIC_NOAUTHORITY-") as td:
            root=Path(td); tf=root/"tf"; tf.mkdir(); data=root/"data"; data.mkdir()
            (tf/"main.tf").write_text('terraform { backend "local" {} }\n',encoding="utf-8")
            lock=root/".terraform.lock.hcl"; lock.write_text("SYNTHETIC_NOAUTHORITY lock\n",encoding="utf-8")
            tfvars=root/"input.tfvars"; tfvars.write_text("SYNTHETIC_NOAUTHORITY vars\n",encoding="utf-8")
            state=root/"approved.tfstate"; state.write_bytes(canon({"version":4,"lineage":UUID,"serial":167,"resources":[]}))
            backend=root/"backend-receipt.json"
            backend.write_bytes(canon({"schema":"scholarchain.phase12.backend-state.v1","state_path":str(state)}))
            request=root/"request.json"; request.write_bytes(canon({"SYNTHETIC_NOAUTHORITY":True}))
            terraform=root/"terraform.fake"; terraform.write_bytes(b"SYNTHETIC_NOAUTHORITY terraform")
            aws=root/"aws.fake"; aws.write_bytes(b"SYNTHETIC_NOAUTHORITY aws")
            helpers={"lock":lock}
            baseline=maintained._input_snapshot(root,tf,helpers,tfvars,backend,request,terraform,aws,data)
            self.assertEqual(baseline["state"],digest(state.read_bytes()))
            self.assertEqual(baseline["backend_receipt"],digest(backend.read_bytes()))
            self.assertEqual(baseline["data_metadata"],"ABSENT")
            # A copied state at the default location is separately observable; it cannot
            # silently replace the explicitly approved external state path.
            clone=data/"terraform.tfstate"; clone.write_bytes(state.read_bytes())
            with_clone=maintained._input_snapshot(root,tf,helpers,tfvars,backend,request,terraform,aws,data)
            self.assertNotEqual(with_clone["data_metadata"],baseline["data_metadata"])
            self.assertEqual(with_clone["state"],baseline["state"])
            clone.unlink(); state.write_bytes(b"SYNTHETIC_NOAUTHORITY changed approved state")
            changed=maintained._input_snapshot(root,tf,helpers,tfvars,backend,request,terraform,aws,data)
            self.assertNotEqual(changed["state"],baseline["state"])

    def test_missing_or_wrong_apply_decision_refuses_before_any_capture_after_plan_exists(self):
        with tempfile.TemporaryDirectory(prefix="SYNTHETIC_NOAUTHORITY-") as td:
            req,inv,plan,approval,stop,projection,projection_sha,output,helper=dispatch_setup(Path(td))
            def capture(argv,env,out,err,*rest):
                out=Path(out)
                if argv[1:3]==["sts","get-caller-identity"]: out.write_bytes(canon(req["expectedIdentity"]))
                elif "show" in argv: out.write_bytes(canon(plan))
                elif "plan" in argv:
                    out.write_bytes(b"SYNTHETIC_NOAUTHORITY plan stdout\n")
                    Path(next(x.split("=",1)[1] for x in argv if x.startswith("-out="))).write_bytes(b"SYNTHETIC_NOAUTHORITY saved plan\n")
                return 0,{"capturedOutputBytes":1}
            with patch.object(cleanup,"_load_pinned_helper",return_value=helper):
                dispatch_bound(req,inv,req["sourceRoot"],req["terraformRoot"],req["tfDataDir"],output,"plan",capture=capture)
                calls=[]
                def forbidden_capture(*args): calls.append(args); return 0,{}
                assert_refused(self,lambda:dispatch_bound(req,inv,req["sourceRoot"],req["terraformRoot"],req["tfDataDir"],output,"apply",capture=forbidden_capture))
                self.assertEqual(calls,[])
                bad=deepcopy(approval); bad["planSha256"]="0"*64
                assert_refused(self,lambda:dispatch_bound(req,inv,req["sourceRoot"],req["terraformRoot"],req["tfDataDir"],output,"apply",approval=bad,capture=forbidden_capture))
                self.assertEqual(calls,[])

    def test_saved_plan_changed_by_sts_capture_refuses_before_apply(self):
        with tempfile.TemporaryDirectory(prefix="SYNTHETIC_NOAUTHORITY-") as td:
            req,inv,plan,approval,stop,projection,projection_sha,output,helper=dispatch_setup(Path(td))
            def capture_plan(argv,env,out,err,*rest):
                out=Path(out)
                if argv[1:3]==["sts","get-caller-identity"]: out.write_bytes(canon(req["expectedIdentity"]))
                elif "show" in argv: out.write_bytes(canon(plan))
                elif "plan" in argv:
                    out.write_bytes(b"SYNTHETIC_NOAUTHORITY plan stdout\n")
                    Path(next(x.split("=",1)[1] for x in argv if x.startswith("-out="))).write_bytes(b"SYNTHETIC_NOAUTHORITY saved plan\n")
                return 0,{"capturedOutputBytes":1}
            with patch.object(cleanup,"_load_pinned_helper",return_value=helper):
                dispatch_bound(req,inv,req["sourceRoot"],req["terraformRoot"],req["tfDataDir"],output,"plan",capture=capture_plan)
                approval["planSha256"]=cleanup.sha256_file(Path(req["plan"]["path"]))
                approval["planJsonSha256"]=cleanup.sha256_file(Path(req["plan"]["jsonPath"]))
                approval["planReceiptSha256"]=cleanup.sha256_file(Path(req["plan"]["receiptPath"]))
                approval["controllerSha256"]=cleanup.sha256_file(MODULE_PATH)
                approval["requestSha256"]=digest(canon(req))
                approval["preInventorySha256"]=req["preInventory"]["sha256"]
                approval["postStopReceiptSha256"]=req["postStopReceipt"]["sha256"]
                calls=[]
                def tamper_after_identity(argv,env,out,err,*rest):
                    calls.append(argv[1:]); Path(out).write_bytes(canon(req["expectedIdentity"]))
                    Path(req["plan"]["path"]).write_bytes(b"SYNTHETIC_NOAUTHORITY altered saved plan\n")
                    return 0,{}
                approval_path=Path(td)/"human-approval.synthetic.json"; approval_path.write_bytes(canon(approval))
                assert_refused(self,lambda:dispatch_bound(req,inv,req["sourceRoot"],req["terraformRoot"],req["tfDataDir"],output,"apply",approval=approval,approval_sha256=digest(approval_path.read_bytes()),approval_path=approval_path,capture=tamper_after_identity))
                self.assertEqual(len(calls),1)
                self.assertEqual(calls[0][:2],["sts","get-caller-identity"])
                self.assertFalse(any("apply" in call for call in calls))

    def test_bad_exact_request_hash_and_wrong_cli_inventory_path_refuse_before_capture(self):
        with tempfile.TemporaryDirectory(prefix="SYNTHETIC_NOAUTHORITY-") as td:
            req,inv,plan,approval,stop,projection,projection_sha,output,helper=dispatch_setup(Path(td))
            calls=[]
            with patch.object(cleanup,"_load_pinned_helper",return_value=helper):
                assert_refused(self,lambda:dispatch_bound(req,inv,req["sourceRoot"],req["terraformRoot"],req["tfDataDir"],output,"plan",capture=lambda *a:calls.append(a),request_sha256="malformed"))
            self.assertEqual(calls,[])
            request_path=Path(td)/"request.json"; inv_path=Path(req["preInventory"]["path"]); wrong_inv=Path(td)/"alternate-inventory.json"
            request_path.write_bytes(canon(req)); wrong_inv.write_bytes(inv_path.read_bytes())
            with patch.object(cleanup,"dispatch",side_effect=AssertionError("dispatch must not run")):
                assert_refused(self,lambda:cleanup.main(["--request",str(request_path),"--request-sha256",digest(request_path.read_bytes()),"--preinventory",str(wrong_inv),"--preinventory-sha256",digest(wrong_inv.read_bytes()),"--mode","plan"]))

    def test_post_inventory_refuses_retained_target_or_changed_non_target(self):
        req,inv,_,_,_,projection,_,=fixture()
        inv["stateProjectionDocument"]=projection
        after=deepcopy(projection); after["serial"]+=1; after["resource_rows"]=[r for r in after["resource_rows"] if r["address"] not in {a for a,_ in TARGETS}]; after["resource_rows_emitted"]=1
        cleanup.validate_post_inventory(after,req,inv)
        bad=deepcopy(after); bad["resource_rows"].append(next(r for r in projection["resource_rows"] if r["address"]==TARGETS[0][0])); bad["resource_rows_emitted"]+=1
        assert_refused(self,lambda:cleanup.validate_post_inventory(bad,req,inv))
        bad=deepcopy(after); bad["resource_rows"][0]["id"]="changed"
        assert_refused(self,lambda:cleanup.validate_post_inventory(bad,req,inv))


def post_state():
    return {"version":4,"terraform_version":"1.17.0","lineage":UUID,"serial":168,"resources":[{"mode":"managed","type":"aws_s3_bucket","name":"retained","instances":[{"index_key":0,"attributes":{"id":"synthetic-retained"}}]}]}


def dispatch_setup(root):
    req,inv,plan,approval,stop,projection,projection_raw=fixture()
    source=root/"source"; tf=source/"infra"/"terraform"/"phase12-local-20261118"; data=root/"tfdata"; out=root/"attempt"; out.mkdir()
    source.mkdir(); tf.mkdir(parents=True); data.mkdir()
    (source/"scripts"/"phase12").mkdir(parents=True)
    projector_src=Path(os.environ.get("EMR_STATE_METADATA_SOURCE", r"C:\s6lc261114\scripts\phase12\state-metadata.py"))
    (source/"scripts"/"phase12"/"state-metadata.py").write_bytes(projector_src.read_bytes())
    vars_path=root/"synthetic.tfvars"; vars_path.write_text("SYNTHETIC_NOAUTHORITY\n")
    lock=root/"synthetic.lock"; lock.write_text("SYNTHETIC_NOAUTHORITY lock\n")
    terraform=root/"terraform.fake"; terraform.write_text("SYNTHETIC_NOAUTHORITY fake executable\n")
    aws=root/"aws.fake"; aws.write_text("SYNTHETIC_NOAUTHORITY fake executable\n")
    req["source"]["providerLockSha256"]=digest(lock.read_bytes())
    req.update(sourceRoot=str(source),terraformRoot=str(tf),tfDataDir=str(data),tfvarsPath=str(vars_path),tfvarsSha256=digest(vars_path.read_bytes()))
    req["plan"].update(path=str(out/"cleanup.tfplan"),jsonPath=str(out/"cleanup.tfplan.json"),receiptPath=str(out/"cleanup.receipt.json"))
    req["postState"]={"projectionPath":str(out/"post-projection.json"),"receiptPath":str(out/"completion.json")}
    stop_path=root/"post-stop.json"; stop_raw=canon(stop); stop_path.write_bytes(stop_raw); req["postStopReceipt"].update(path=str(stop_path),sha256=digest(stop_raw))
    before_state={"version":4,"terraform_version":"1.17.0","lineage":UUID,"serial":167,"resources":[]}
    for (addr,typ),identifier,attrs in zip(TARGETS,IDS,_attributes()):
        kind,name_index=addr.split(".",1); name=name_index.split("[",1)[0]
        index=0 if "[0]" in addr else "sts"
        attributes={"id":identifier,**attrs}
        before_state["resources"].append({"mode":"managed","type":typ,"name":name,"instances":[{"index_key":index,"attributes":attributes}]})
    before_state["resources"].append({"mode":"managed","type":"aws_s3_bucket","name":"retained","instances":[{"index_key":0,"attributes":{"id":"synthetic-retained"}}]})
    state_raw=canon(before_state); state_path=root/"approved-local-state.synthetic.tfstate"; state_path.write_bytes(state_raw)
    req["backend"].update(key=str(state_path),statePath=str(state_path),sha256=digest(state_raw),lineage=UUID,serial=167,
                           receiptPath=str(root/"backend-state.synthetic.json"),backendMetadataSha256="ABSENT_IMPLICIT_LOCAL")
    req["postStopReceipt"]["approvedScope"].update(stateSha256=req["backend"]["sha256"],stateLineage=UUID)
    stop["approvedScope"].update(stateSha256=req["backend"]["sha256"],stateLineage=UUID)
    stop_raw=canon(stop); stop_path.write_bytes(stop_raw); req["postStopReceipt"].update(sha256=digest(stop_raw))
    inv["state"] = deepcopy(req["backend"]); inv["sourceCommit"]=req["source"]["commit"]
    projection_path=root/"pre-projection.json"
    projector_spec=importlib.util.spec_from_file_location("synthetic_state_projector",source/"scripts"/"phase12"/"state-metadata.py")
    projector=importlib.util.module_from_spec(projector_spec); projector_spec.loader.exec_module(projector)
    projection=projector.project(state_path,digest(state_raw),projection_path)
    inv["stateProjection"]={"path":str(projection_path),"sha256":digest(projection_path.read_bytes())}
    inventory_path=root/"pre-inventory.json"; inv_raw=canon(inv); inventory_path.write_bytes(inv_raw); req["preInventory"].update(path=str(inventory_path),sha256=digest(inv_raw))
    backend_receipt={"schema":"scholarchain.phase12.backend-state.v1","backend_type":"local","backend_key":str(state_path),
                     "state_path":str(state_path),"tf_data_dir":str(data),"backend_metadata_sha256":"ABSENT_IMPLICIT_LOCAL",
                     "workspace":"default","account":req["accountId"],"region":req["region"],"state_lineage":UUID,
                     "serial":167,"state_sha256":digest(state_raw),"backend_configuration_sha256":req["source"]["configSha256"],
                     "observed_at":datetime.now(timezone.utc).isoformat().replace("+00:00","Z")}
    backend_receipt_path=Path(req["backend"]["receiptPath"]); backend_receipt_path.write_bytes(canon(backend_receipt))
    req["backend"]["receiptSha256"]=digest(backend_receipt_path.read_bytes())
    approval["requestSha256"]=digest(canon(req)); approval["sourceCommit"]=req["source"]["commit"]; approval["stateSha256"]=req["backend"]["sha256"]
    approval["preInventorySha256"]=req["preInventory"]["sha256"]; approval["postStopReceiptSha256"]=req["postStopReceipt"]["sha256"]
    helper=type("FakeHelper",(),{})()
    helper.BINARIES={"terraform":(str(terraform),digest(terraform.read_bytes())),"aws":(str(aws),digest(aws.read_bytes()))}
    helper._bound_source=lambda _root,commit,tree:(commit,tree,{"lock":lock})
    helper._configuration_hash=lambda _tf:req["source"]["configSha256"]
    helper._windows_env=lambda profile,region,datadir:{"AWS_PROFILE":profile,"AWS_REGION":region,"TF_DATA_DIR":datadir}
    def input_snapshot(_source,_tf,_helpers,tfvars,backend_file,request_file,terraform_file,aws_file,tf_data):
        return {"provider_lock":digest(lock.read_bytes()),"tfvars":digest(Path(tfvars).read_bytes()),
                "backend_receipt":digest(Path(backend_file).read_bytes()),"approval":digest(Path(request_file).read_bytes()),
                "configuration":req["source"]["configSha256"],"terraform":digest(Path(terraform_file).read_bytes()),
                "aws_cli":digest(Path(aws_file).read_bytes()),"state":digest(state_path.read_bytes()),
                "data_metadata":"ABSENT","root_metadata":"ABSENT"}
    helper._input_snapshot=input_snapshot
    return req,inv,plan,approval,stop,projection,digest(projection_path.read_bytes()),out,helper


if __name__ == "__main__":
    unittest.main()


