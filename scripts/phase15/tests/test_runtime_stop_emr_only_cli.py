import hashlib, importlib.util, json, sys, tempfile, unittest
from contextlib import redirect_stderr, redirect_stdout
from datetime import datetime, timedelta, timezone
from io import StringIO
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

P=Path(__file__).parents[1]/"runtime_stop_emr_only_cli.py"
spec=importlib.util.spec_from_file_location("emr_only_cli_under_test",P)
cli=importlib.util.module_from_spec(spec);sys.modules[spec.name]=cli;spec.loader.exec_module(cli)
def h(p): return hashlib.sha256(Path(p).read_bytes()).hexdigest()
def dump(p,obj): Path(p).write_text(json.dumps(obj,sort_keys=True,separators=(",",":"))+"\n",encoding="utf-8");return h(p)
TAGS={"Project":"scholarchain","Course":"CS441","Environment":"synthetic","Owner":"scholarchain","GitSHA":"abc123","CostCenter":"course-project","Expires":"human-managed"}
CREATED=(datetime.now(timezone.utc)-timedelta(minutes=1)).isoformat().replace("+00:00","Z")

class FakeNative:
 def __init__(self,steps=None,state="WAITING",protection=False,tail_state="TERMINATED",states=None,tags=None,created=None,arn=None,identity=None,marker=None,cancel_error=False,cancel_status="SUBMITTED",terminate_error=False,modify_error=False,list_error=False):
  self.calls=[];self.steps=steps if steps is not None else [{"Id":"s-STEP12345678","Status":{"State":"RUNNING"}}]
  self.initial=state;self.protection=protection;self.tail_state=tail_state;self.states=states;self.tags=tags or TAGS;self.created=created or CREATED;self.arn=arn;self.identity=identity;self.marker=marker;self.cancel_error=cancel_error;self.cancel_status=cancel_status;self.terminate_error=terminate_error;self.modify_error=modify_error;self.list_error=list_error;self.describes=0
 def __call__(self,argv):
  op=argv[argv.index("--output")+2:];service,cmd=op[:2];self.calls.append((service,cmd,op[2:]))
  if (service,cmd)==("sts","get-caller-identity"):
   return self.identity or {"Account":cli.ACCOUNT,"Arn":f"arn:aws:sts::{cli.ACCOUNT}:assumed-role/Bounded/test","UserId":"AROA1234567890:test"}
  if (service,cmd)==("emr","describe-cluster"):
   self.describes+=1;state=(self.states[min(self.describes-1,len(self.states)-1)] if self.states else (self.initial if self.describes==1 else self.tail_state))
   return {"Cluster":{"Id":"j-ABCD12345678","ClusterArn":self.arn or f"arn:aws:elasticmapreduce:{cli.REGION}:{cli.ACCOUNT}:cluster/j-ABCD12345678","Tags":[{"Key":k,"Value":v} for k,v in self.tags.items()],"TerminationProtected":self.protection,"Status":{"State":state,"Timeline":{"CreationDateTime":self.created}}}}
  if (service,cmd)==("emr","list-steps"):
   if self.list_error:raise cli.BASE.AwsCliFailure("AccessDeniedException")
   result={"Steps":self.steps}
   if self.marker is not None:result["Marker"]=self.marker
   return result
  if (service,cmd)==("emr","cancel-steps"):
   if isinstance(self.cancel_error,BaseException):raise self.cancel_error
   if self.cancel_error:raise cli.BASE.AwsCliFailure("AccessDeniedException")
   step=op[op.index("--step-ids")+1];return {"CancelStepsInfoList":[{"StepId":step,"Status":self.cancel_status}]}
  if (service,cmd)==("emr","terminate-clusters"):
   if self.terminate_error:raise RuntimeError("synthetic transport uncertainty")
   return {}
  if (service,cmd)==("emr","modify-cluster-attributes"):
   if self.modify_error:raise RuntimeError("synthetic modify transport uncertainty")
   self.protection=False
   return {}
  raise AssertionError(f"unexpected operation {service} {cmd}")

class Fixture:
 def __init__(self,mode="partial-owned-resource",cluster="j-ABCD12345678"):
  self.temp=tempfile.TemporaryDirectory();self.root=Path(self.temp.name);self.proj=self.root/"projection.json";self.receipt=self.root/"receipt.json"
  statehash="a"*64;lineage="12345678-1234-5678-90ab-cdef12345678"
  projection={"schema":"scholarchain.terraform-state-metadata.v1","status":"COMPLETE","resource_row_cap":512,"input_sha256":statehash,"lineage":lineage,"serial":8,"resource_rows":[{"address":"aws_emr_cluster.main[0]","type":"aws_emr_cluster","id":"j-ABCD12345678","id_status":"included"}],"resource_rows_emitted":1}
  projhash=dump(self.proj,projection);receipt_path=None;receipt_hash=None
  if mode=="verified-poststate":
   receipt={"status":"POSTSTATE_INVENTORY_VERIFIED","stateSha256":statehash,"stateLineage":lineage,"stateSerial":8,"expectedManagedResources":1,"resourceRowsEmitted":1,"projectionPath":str(self.proj)}
   receipt_hash=dump(self.receipt,receipt);receipt_path=str(self.receipt)
  post={"mode":mode,"projectionPath":str(self.proj),"projectionSha256":projhash,"stateSha256":statehash,"stateLineage":lineage,"stateSerial":8,"savedPlanSha256":"b"*64,"resourceAddress":"aws_emr_cluster.main[0]","clusterId":cluster,"verifyReceiptPath":receipt_path,"verifyReceiptSha256":receipt_hash}
  helper_dir=self.root/"synthetic-pinned-helpers";helper_dir.mkdir()
  paths={}
  for name in ("bounded-command.py","windows-runtime-context.py","fake-aws-cli.exe","bound_watchdog.py","watchdog.py","account_bound_cleanup.py"):
   f=helper_dir/name;f.write_text("synthetic test fixture; never executed\n",encoding="utf-8");paths[name]=f
  bindings={"windowsBoundedCommandPath":paths["bounded-command.py"],"windowsRuntimeContextPath":paths["windows-runtime-context.py"],"awsCliPath":paths["fake-aws-cli.exe"],"phase6BoundWatchdogPath":paths["bound_watchdog.py"],"phase6WatchdogPath":paths["watchdog.py"],"phase6AccountCleanupPath":paths["account_bound_cleanup.py"]}
  self.rb={}
  for k,v in bindings.items():self.rb[k]=str(v);self.rb[k.replace("Path","Sha256")]=h(v)
  self.request={"schema":cli.SCHEMA,"approvalStatus":"HUMAN_APPROVED_EXACT_SCOPE","approvalSha256":"","expiresUtc":(datetime.now(timezone.utc)+timedelta(hours=1)).isoformat(),"account":cli.ACCOUNT,"profile":cli.PROFILE,"region":cli.REGION,"principalArn":f"arn:aws:sts::{cli.ACCOUNT}:assumed-role/Bounded/test","principalUserId":"AROA1234567890:test","runtimeBindings":self.rb,
   "sourceBindings":{"candidateCliPath":str(P.resolve()),"candidateCliSha256":h(P),"baseCliPath":str((P.parent/"runtime_stop_cli.py").resolve()),"baseCliSha256":h(P.parent/"runtime_stop_cli.py"),"runtimeCorePath":str((P.parent/"runtime_stop.py").resolve()),"runtimeCoreSha256":h(P.parent/"runtime_stop.py"),"stateMetadataProjectorPath":str(self._synthetic_source("state-metadata.py")),"stateMetadataProjectorSha256":h(self.root/"state-metadata.py"),"poststateVerifierPath":str(self._synthetic_source("runtime_poststate.py")),"poststateVerifierSha256":h(self.root/"runtime_poststate.py")},
   "poststate":post,"ownershipTags":TAGS,"stepIds":["s-STEP12345678"],"clusterTerminationApproved":True,"terminationProtectionChangeApproved":False,"creationWindowUtc":{"start":(datetime.now(timezone.utc)-timedelta(hours=1)).isoformat(),"end":(datetime.now(timezone.utc)+timedelta(hours=1)).isoformat()}}
  self.request["approvalSha256"]=cli._digest(self.request);self.path=self.root/"request.json";dump(self.path,self.request)
 def _synthetic_source(self,name):
  path=self.root/name;path.write_text("synthetic pinned source fixture; not executed\n",encoding="utf-8");return path
 def args(self,execute=True):return SimpleNamespace(request=str(self.path),approval_sha256=self.request["approvalSha256"],execute=execute)
 def close(self):self.temp.cleanup()

class EmrOnlyCliTests(unittest.TestCase):
 def test_partial_apply_uses_exact_safe_row_and_terminates_only_emr(self):
  f=Fixture();self.addCleanup(f.close);fake=FakeNative();out=cli.run_cli(f.args(),call=fake,sleeper=lambda _:None)
  self.assertTrue(out["complete"]);self.assertEqual(out["poststateMode"],"partial-owned-resource")
  ops=[(x[0],x[1]) for x in fake.calls];self.assertEqual(ops[:3],[("sts","get-caller-identity"),("emr","describe-cluster"),("emr","list-steps")])
  self.assertIn(("emr","cancel-steps"),ops);self.assertIn(("emr","terminate-clusters"),ops)
  self.assertTrue(all(s=="emr" or (s=="sts" and c=="get-caller-identity") for s,c in ops));self.assertEqual(out["neptuneCalls"],0);self.assertEqual(out["ecsCalls"],0)
  identity=next(x for x in out["operations"] if x["operation"]=="sts get-caller-identity")["result"]
  cluster=next(x for x in out["operations"] if x["operation"]=="emr describe-cluster")["result"]
  listing=next(x for x in out["operations"] if x["operation"]=="emr list-steps")["result"]
  cancellation=next(x for x in out["operations"] if x["operation"]=="emr cancel-steps")
  self.assertEqual(identity["account"],cli.ACCOUNT);self.assertTrue(cluster["ownershipTagsMatch"]);self.assertTrue(cluster["ownershipTagMatches"]["Project"]);self.assertTrue(cluster["creationDateTime"]);self.assertEqual(listing["steps"][0]["stepId"],"s-STEP12345678");self.assertEqual(cancellation["outcome"],"service-accepted")
  self.assertNotIn("\"Tags\":",json.dumps(out["operations"]))
 def test_full_verified_poststate_receipt_supported(self):
  f=Fixture("verified-poststate");self.addCleanup(f.close);out=cli.run_cli(f.args(),call=FakeNative(),sleeper=lambda _:None)
  self.assertTrue(out["complete"]);self.assertEqual(out["poststateMode"],"verified-poststate");self.assertEqual(out["neptuneCalls"],0)
 def test_wrong_cluster_binding_refuses_before_cli(self):
  f=Fixture(cluster="j-WRONG12345678");self.addCleanup(f.close);fake=FakeNative()
  with self.assertRaises(cli.Refused):cli.run_cli(f.args(),call=fake)
  self.assertEqual(fake.calls,[])
 def test_wrong_account_or_region_refuses_before_mutation(self):
  f=Fixture();self.addCleanup(f.close);bad_id={"Account":"999999999999","Arn":"arn:aws:sts::999999999999:assumed-role/Bounded/test","UserId":"AROA1234567890:test"};fake=FakeNative(identity=bad_id)
  with self.assertRaisesRegex(cli.Refused,"caller identity mismatch"):cli.run_cli(f.args(),call=fake)
  self.assertFalse(any(c in {"cancel-steps","terminate-clusters"} for _,c,_ in fake.calls))
  f2=Fixture();self.addCleanup(f2.close);bad_arn=f"arn:aws:elasticmapreduce:us-west-1:{cli.ACCOUNT}:cluster/j-ABCD12345678";fake2=FakeNative(arn=bad_arn)
  with self.assertRaisesRegex(cli.Refused,"account/Region ARN mismatch"):cli.run_cli(f2.args(),call=fake2)
  self.assertFalse(any(c in {"cancel-steps","terminate-clusters"} for _,c,_ in fake2.calls))
 def test_duplicate_cluster_rows_refuse_before_cli(self):
  f=Fixture();self.addCleanup(f.close);projection,_=cli._read(f.proj,cli.MAX_PROJECTION);projection["resource_rows"].append(dict(projection["resource_rows"][0]));projection["resource_rows_emitted"]=2;dump(f.proj,projection);f.request["poststate"]["projectionSha256"]=h(f.proj);f.request["approvalSha256"]=cli._digest(f.request);dump(f.path,f.request);fake=FakeNative()
  with self.assertRaisesRegex(cli.Refused,"approved EMR ID does not match"):cli.run_cli(f.args(),call=fake)
  self.assertEqual(fake.calls,[])
 def test_live_tags_and_creation_window_are_exact(self):
  f=Fixture();self.addCleanup(f.close);wrong=dict(TAGS);wrong["GitSHA"]="other";fake=FakeNative(tags=wrong)
  with self.assertRaisesRegex(cli.Refused,"ownership tags mismatch"):cli.run_cli(f.args(),call=fake)
  self.assertFalse(any(c in {"cancel-steps","terminate-clusters"} for _,c,_ in fake.calls))
  f2=Fixture();self.addCleanup(f2.close);fake2=FakeNative(created=(datetime.now(timezone.utc)-timedelta(days=3)).isoformat())
  with self.assertRaisesRegex(cli.Refused,"outside approved attempt window"):cli.run_cli(f2.args(),call=fake2)
  self.assertFalse(any(c in {"cancel-steps","terminate-clusters"} for _,c,_ in fake2.calls))
 def test_unknown_field_refuses_before_cli(self):
  f=Fixture();self.addCleanup(f.close);f.request["wildcard"]=True;f.request["approvalSha256"]=cli._digest(f.request);dump(f.path,f.request);a=f.args();a.approval_sha256=f.request["approvalSha256"];fake=FakeNative()
  with self.assertRaises(cli.Refused):cli.run_cli(a,call=fake)
  self.assertEqual(fake.calls,[])
 def test_unapproved_active_step_skips_cancel_but_approved_cluster_termination_proceeds(self):
  f=Fixture();self.addCleanup(f.close);fake=FakeNative(steps=[{"Id":"s-OTHER12345678","Status":{"State":"RUNNING"}}])
  result=cli.run_cli(f.args(),call=fake,sleeper=lambda _:None)
  self.assertFalse(any(c=="cancel-steps" for _,c,_ in fake.calls));self.assertEqual(len([c for _,c,_ in fake.calls if c=="terminate-clusters"]),1)
  self.assertIn("unapproved-active-step-count:1",result["cancellationIssues"])
 def test_list_steps_uses_raw_page_and_marker_or_nexttoken_skips_cancel_but_terminates(self):
  actual=cli.BASE.argv("emr list-steps","--cluster-id","j-ABCD12345678","--step-states","RUNNING",aws_path=Path(r"C:\fake\aws.exe"))
  self.assertIn("--no-paginate",actual);self.assertNotIn("--max-items",actual)
  self.assertEqual(actual[actual.index("--output")+2:],["emr","list-steps","--cluster-id","j-ABCD12345678","--step-states","RUNNING"])
  for continuation in ({"Marker":"next-page"},{"NextToken":"next-page"}):
   f=Fixture();self.addCleanup(f.close);fake=FakeNative(marker=None)
   def with_continuation(argv,base=fake,field=next(iter(continuation)),value=next(iter(continuation.values()))):
    if "emr" in argv and "list-steps" in argv:
     base.calls.append(("emr","list-steps",argv[argv.index("list-steps")+1:]));return {"Steps":base.steps,field:value}
    return base(argv)
   result=cli.run_cli(f.args(),call=with_continuation,sleeper=lambda _:None)
   record=next(x for x in result["operations"] if x["operation"]=="emr list-steps")
   self.assertTrue(record["result"]["markerPresent"] or record["result"]["nextTokenPresent"])
   self.assertFalse(any(c=="cancel-steps" for _,c,_ in fake.calls));self.assertTrue(any(c=="terminate-clusters" for _,c,_ in fake.calls));self.assertFalse(result["stepListingComplete"])
 def test_list_failure_and_unknown_state_skip_cancel_but_allow_approved_termination(self):
  for fake in (FakeNative(list_error=True),FakeNative(steps=[{"Id":"s-STEP12345678","Status":{"State":"UNRECOGNIZED"}}])):
   f=Fixture();self.addCleanup(f.close);result=cli.run_cli(f.args(),call=fake,sleeper=lambda _:None)
   self.assertTrue(result["complete"]);self.assertFalse(result["stepListingComplete"])
   self.assertFalse(any(c=="cancel-steps" for _,c,_ in fake.calls));self.assertEqual(len([c for _,c,_ in fake.calls if c=="terminate-clusters"]),1)
 def test_cluster_termination_requires_explicit_approval(self):
  f=Fixture();self.addCleanup(f.close);f.request["clusterTerminationApproved"]=False;f.request["approvalSha256"]=cli._digest(f.request);dump(f.path,f.request);fake=FakeNative()
  with self.assertRaisesRegex(cli.Refused,"separately approved"):cli.run_cli(f.args(),call=fake)
  self.assertEqual(fake.calls,[])
 def test_cancel_failure_is_recorded_once_then_approved_termination_proceeds(self):
  f=Fixture();self.addCleanup(f.close);fake=FakeNative(cancel_error=True);out=cli.run_cli(f.args(),call=fake,sleeper=lambda _:None)
  self.assertTrue(out["complete"]);self.assertEqual(out["status"],"terminated-with-cancellation-issues");self.assertEqual(out["cancellationIssues"],["cancel-unconfirmed:s-STEP12345678"])
  cancel=[x for x in out["operations"] if x["operation"]=="emr cancel-steps"];self.assertEqual(len(cancel),1);self.assertEqual(cancel[0]["outcome"],"service-rejected-no-retry");self.assertEqual(cancel[0]["failureCode"],"AccessDeniedException")
  self.assertEqual(len([x for x in out["operations"] if x["operation"]=="emr terminate-clusters"]),1)
 def test_cancel_transport_uncertainty_is_recorded_then_exact_termination_proceeds(self):
  f=Fixture();self.addCleanup(f.close);fake=FakeNative(cancel_error=RuntimeError("Phase 12 Job Object cleanup reported uncertain; synthetic"));out=cli.run_cli(f.args(),call=fake,sleeper=lambda _:None)
  failure=next(x for x in out["operations"] if x["operation"]=="emr cancel-steps")
  self.assertTrue(failure["transportContainmentUncertain"]);self.assertEqual(sum(1 for _,c,_ in fake.calls if c=="cancel-steps"),1);self.assertEqual(sum(1 for _,c,_ in fake.calls if c=="terminate-clusters"),1)
 def test_cancel_status_failure_is_recorded_and_termination_is_one_shot(self):
  f=Fixture();self.addCleanup(f.close);fake=FakeNative(cancel_status="FAILED");out=cli.run_cli(f.args(),call=fake,sleeper=lambda _:None)
  self.assertTrue(out["complete"]);self.assertEqual(out["status"],"terminated-with-cancellation-issues")
  cancel=[x for x in out["operations"] if x["operation"]=="emr cancel-steps"];self.assertEqual(cancel[0]["outcome"],"service-rejected-or-unconfirmed");self.assertEqual(cancel[0]["result"]["cancelStatus"],"FAILED")
 def test_uncertain_terminate_is_not_retried_and_terminal_readback_confirms(self):
  f=Fixture();self.addCleanup(f.close);fake=FakeNative(steps=[],terminate_error=True);f.request["stepIds"]=[];f.request["approvalSha256"]=cli._digest(f.request);dump(f.path,f.request)
  out=cli.run_cli(f.args(),call=fake,sleeper=lambda _:None)
  calls=[x for x in fake.calls if x[0]=="emr" and x[1]=="terminate-clusters"];self.assertEqual(len(calls),1);self.assertTrue(out["complete"])
  failure=next(x for x in out["operations"] if x["operation"]=="emr terminate-clusters");self.assertEqual(failure["outcome"],"unknown-no-retry");self.assertTrue(failure["terminalReadbackConfirmed"])
 def test_protected_cluster_requires_separate_approval_before_step_cancel(self):
  f=Fixture();self.addCleanup(f.close);fake=FakeNative(protection=True)
  with self.assertRaisesRegex(cli.Refused,"separately approved"):cli.run_cli(f.args(),call=fake)
  self.assertFalse(any(c in {"cancel-steps","terminate-clusters","modify-cluster-attributes"} for _,c,_ in fake.calls))
 def test_empty_terminate_response_and_async_running_states_reach_terminal_without_retry(self):
  f=Fixture();self.addCleanup(f.close);fake=FakeNative(state="WAITING",states=["WAITING","RUNNING","TERMINATING","TERMINATED"])
  out=cli.run_cli(f.args(),call=fake,sleeper=lambda _:None)
  self.assertTrue(out["complete"]);self.assertEqual(out["state"],"TERMINATED")
  self.assertEqual(sum(1 for _,c,_ in fake.calls if c=="terminate-clusters"),1)
  record=next(x for x in out["operations"] if x["operation"]=="emr terminate-clusters")
  self.assertTrue(record["result"]["responseShapeValid"]);self.assertTrue(record["result"]["emptyResponse"])
 def test_protection_change_requires_false_readback_before_single_terminate(self):
  f=Fixture();self.addCleanup(f.close);f.request["terminationProtectionChangeApproved"]=True;f.request["approvalSha256"]=cli._digest(f.request);dump(f.path,f.request)
  fake=FakeNative(protection=True,states=["WAITING","WAITING","RUNNING","TERMINATING","TERMINATED"])
  out=cli.run_cli(f.args(),call=fake,sleeper=lambda _:None)
  calls=[c for _,c,_ in fake.calls]
  self.assertTrue(out["complete"]);self.assertEqual(calls.count("modify-cluster-attributes"),1);self.assertEqual(calls.count("terminate-clusters"),1)
  mod=calls.index("modify-cluster-attributes");term=calls.index("terminate-clusters")
  self.assertEqual(calls[mod+1],"describe-cluster");self.assertLess(mod,term)
 def test_modify_then_unknown_readback_is_partial_after_mutation(self):
  f=Fixture();self.addCleanup(f.close);f.request["terminationProtectionChangeApproved"]=True;f.request["stepIds"]=[];f.request["approvalSha256"]=cli._digest(f.request);dump(f.path,f.request)
  fake=FakeNative(steps=[],protection=True,states=["WAITING","UNKNOWN"])
  with self.assertRaises(cli.Refused) as raised:cli.run_cli(f.args(),call=fake,sleeper=lambda _:None)
  self.assertEqual(raised.exception.report["status"],"partial-or-unknown");self.assertEqual(raised.exception.report["mutationAttempts"],1)
  self.assertEqual(sum(1 for _,c,_ in fake.calls if c=="modify-cluster-attributes"),1);self.assertFalse(any(c=="terminate-clusters" for _,c,_ in fake.calls))
 def test_uncertain_modify_then_protection_timeout_is_partial_after_mutation(self):
  f=Fixture();self.addCleanup(f.close);f.request["terminationProtectionChangeApproved"]=True;f.request["stepIds"]=[];f.request["approvalSha256"]=cli._digest(f.request);dump(f.path,f.request)
  fake=FakeNative(steps=[],protection=True,modify_error=True);now=[0.]
  def clock():return now[0]
  def sleep(n):now[0]+=n
  with self.assertRaisesRegex(cli.Refused,"termination protection readback deadline") as raised:cli.run_cli(f.args(),call=fake,clock=clock,sleeper=sleep)
  self.assertEqual(raised.exception.report["status"],"partial-or-unknown");self.assertEqual(raised.exception.report["mutationAttempts"],1)
  self.assertEqual(sum(1 for _,c,_ in fake.calls if c=="modify-cluster-attributes"),1);self.assertFalse(any(c=="terminate-clusters" for _,c,_ in fake.calls))
 def test_modify_readback_then_terminate_failure_is_partial_with_both_mutations(self):
  f=Fixture();self.addCleanup(f.close);f.request["terminationProtectionChangeApproved"]=True;f.request["stepIds"]=[];f.request["approvalSha256"]=cli._digest(f.request);dump(f.path,f.request)
  fake=FakeNative(steps=[],protection=True,terminate_error=True,states=["WAITING","WAITING","UNKNOWN"])
  with self.assertRaisesRegex(cli.Refused,"terminal readback state unexpected") as raised:cli.run_cli(f.args(),call=fake,sleeper=lambda _:None)
  self.assertEqual(raised.exception.report["status"],"partial-or-unknown");self.assertEqual(raised.exception.report["mutationAttempts"],2)
  self.assertEqual(sum(1 for _,c,_ in fake.calls if c=="modify-cluster-attributes"),1);self.assertEqual(sum(1 for _,c,_ in fake.calls if c=="terminate-clusters"),1)
 def test_unknown_post_terminate_state_refuses_without_retry(self):
  f=Fixture();self.addCleanup(f.close);fake=FakeNative(state="WAITING",states=["WAITING","RUNNING","UNKNOWN"])
  with self.assertRaisesRegex(cli.Refused,"terminal readback state unexpected"):cli.run_cli(f.args(),call=fake,sleeper=lambda _:None)
  self.assertEqual(sum(1 for _,c,_ in fake.calls if c=="terminate-clusters"),1)
 def test_terminal_tail_deadline_is_failure_not_success(self):
  f=Fixture();self.addCleanup(f.close);fake=FakeNative(state="WAITING",tail_state="TERMINATING");now=[0.]
  def clock():return now[0]
  def sleep(n):now[0]+=n
  with self.assertRaisesRegex(cli.Refused,"terminal tail deadline"):cli.run_cli(f.args(),call=fake,clock=clock,sleeper=sleep)
  self.assertIn(("emr","terminate-clusters",["--cluster-ids","j-ABCD12345678"]),fake.calls)
 def test_main_persists_partial_operation_report(self):
  f=Fixture();self.addCleanup(f.close);receipt=f.root/"main-receipt.json";err=StringIO();out=StringIO()
  report={"status":"partial-or-unknown","complete":False,"operations":[{"operation":"emr cancel-steps","outcome":"unknown-no-retry","failureType":"AwsCliFailure","failureCode":"AccessDeniedException"}],"calls":4}
  with patch.object(cli,"run_cli",side_effect=cli.Refused("cancel result uncertain",report)),redirect_stderr(err),redirect_stdout(out):
   code=cli.main(["--request",str(f.path),"--approval-sha256",f.request["approvalSha256"],"--execute","--receipt",str(receipt)])
  self.assertEqual(code,2);stored=json.loads(receipt.read_text());self.assertEqual(stored["report"],report);self.assertIn("cancel result uncertain",stored["error"])
 def test_main_success_receipt_contains_sanitized_live_observations(self):
  f=Fixture();self.addCleanup(f.close);receipt=f.root/"success-receipt.json";err=StringIO();out=StringIO();fake=FakeNative();real_run=cli.run_cli
  with patch.object(cli,"run_cli",side_effect=lambda args:real_run(args,call=fake,sleeper=lambda _:None)),redirect_stderr(err),redirect_stdout(out):
   code=cli.main(["--request",str(f.path),"--approval-sha256",f.request["approvalSha256"],"--execute","--receipt",str(receipt)])
  stored=json.loads(receipt.read_text());self.assertEqual(code,0);self.assertTrue(stored["complete"])
  self.assertTrue(any(x["operation"]=="sts get-caller-identity" and x["result"].get("arn") for x in stored["operations"]))
  cluster=next(x["result"] for x in stored["operations"] if x["operation"]=="emr describe-cluster")
  self.assertIn("ownershipTagMatches",cluster);self.assertIn("creationDateTime",cluster);self.assertTrue(any(x["operation"]=="emr list-steps" for x in stored["operations"]))
 def test_main_persists_modify_readback_refusal_as_partial_with_mutation_count(self):
  f=Fixture();self.addCleanup(f.close);f.request["terminationProtectionChangeApproved"]=True;f.request["stepIds"]=[];f.request["approvalSha256"]=cli._digest(f.request);dump(f.path,f.request)
  fake=FakeNative(steps=[],protection=True,states=["WAITING","UNKNOWN"]);real_run=cli.run_cli;receipt=f.root/"modify-partial.json";err=StringIO();out=StringIO()
  with patch.object(cli,"run_cli",side_effect=lambda args:real_run(args,call=fake,sleeper=lambda _:None)),redirect_stderr(err),redirect_stdout(out):
   code=cli.main(["--request",str(f.path),"--approval-sha256",f.request["approvalSha256"],"--execute","--receipt",str(receipt)])
  stored=json.loads(receipt.read_text());self.assertEqual(code,2);self.assertEqual(stored["report"]["status"],"partial-or-unknown");self.assertEqual(stored["report"]["mutationAttempts"],1)
 def test_receipt_write_failure_after_modify_reports_uncertain_mutation(self):
  f=Fixture();self.addCleanup(f.close);f.request["terminationProtectionChangeApproved"]=True;f.request["stepIds"]=[];f.request["approvalSha256"]=cli._digest(f.request);dump(f.path,f.request)
  fake=FakeNative(steps=[],protection=True,states=["WAITING","UNKNOWN"]);real_run=cli.run_cli;receipt=f.root/"modify-lost-receipt.json";err=StringIO();out=StringIO()
  original_open=Path.open
  def fail_only_receipt(path,*args,**kwargs):
   if Path(path)==receipt:raise OSError("synthetic receipt write failure")
   return original_open(path,*args,**kwargs)
  with patch.object(cli,"run_cli",side_effect=lambda args:real_run(args,call=fake,sleeper=lambda _:None)),patch.object(Path,"open",new=fail_only_receipt),redirect_stderr(err),redirect_stdout(out):
   code=cli.main(["--request",str(f.path),"--approval-sha256",f.request["approvalSha256"],"--execute","--receipt",str(receipt)])
  failure=json.loads(err.getvalue());self.assertEqual(code,3);self.assertTrue(failure["controlOutcomeMayBeUncertain"]);self.assertEqual(failure["mutationAttempts"],1);self.assertEqual(failure["previousResult"]["report"]["mutationAttempts"],1)
 def test_main_receipt_write_failure_returns_distinct_uncertain_code(self):
  f=Fixture();self.addCleanup(f.close);receipt=f.root/"lost-receipt.json";err=StringIO();out=StringIO()
  success={"status":"terminated","complete":True,"operations":[{"operation":"emr terminate-clusters","outcome":"observed"}],"calls":3}
  with patch.object(cli,"run_cli",return_value=success),patch.object(Path,"open",side_effect=OSError("synthetic write failure")),redirect_stderr(err),redirect_stdout(out):
   code=cli.main(["--request",str(f.path),"--approval-sha256",f.request["approvalSha256"],"--execute","--receipt",str(receipt)])
  failure=json.loads(err.getvalue());self.assertEqual(code,3);self.assertEqual(failure["status"],"receipt-write-failed");self.assertFalse(failure["receiptPersisted"]);self.assertTrue(failure["controlOutcomeMayBeUncertain"]);self.assertFalse(receipt.exists())

if __name__=="__main__":unittest.main()





