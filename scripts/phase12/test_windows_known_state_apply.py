import contextlib, hashlib, importlib.util, io, json, shutil, tempfile, unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
HERE=Path(__file__).resolve().parent
PROJECT_ROOT=next(p for p in HERE.parents if (p/"scripts/phase12/windows-plan.py").is_file())
spec=importlib.util.spec_from_file_location("kms_runner",HERE/"windows-known-state-apply.py"); r=importlib.util.module_from_spec(spec); spec.loader.exec_module(r)
tspec=importlib.util.spec_from_file_location("fixture_guard_tests",HERE/"test_known_state_apply_guard.py"); t=importlib.util.module_from_spec(tspec); tspec.loader.exec_module(t)
def sha(p): return hashlib.sha256(Path(p).read_bytes()).hexdigest()
def jsonwrite(p,obj): Path(p).write_text(json.dumps(obj,sort_keys=True,separators=(",",":")),encoding="utf-8")
class FakeEntryPointTests(unittest.TestCase):
 def test_native512_tfvars_pin_is_currentreviewedinput(self):
  self.assertEqual(r.TFVARS_SHA256,"5f670686d44cbb126bff95a4eaa560c3c91b756340e999153210cee76832b4b5")
  self.assertEqual("recovery-evidencebundle-native512-20261125.tfvars.json",Path("recovery-evidencebundle-native512-20261125.tfvars.json").name)
 def build(self,td,unsafe=False):
  root=Path(td); phase=root/"operator/scripts/phase12"; phase.mkdir(parents=True); tfroot=root/"operator/infra/terraform/phase12-local-20261118"; tfroot.mkdir(parents=True); tfdata=root/"tfdata"; tfdata.mkdir()
  # Copy only source-controlled local helpers for digest checks; no helper process starts.
  shutil.copyfile(PROJECT_ROOT/"scripts/phase12/windows-plan.py",phase/"windows-plan.py")
  shutil.copyfile(PROJECT_ROOT/"scripts/phase12/state-metadata.py",phase/"state-metadata.py")
  plan,review,base=t.fixture()
  if unsafe: plan["resource_changes"][0]["change"]["actions"]=["delete"]
  state=root/"state.tfstate"; state.write_text(json.dumps({"version":4,"terraform_version":"1.17.0","serial":167,"lineage":"11111111-1111-1111-1111-111111111111","resources":[]}),encoding="utf-8")
  planbin=root/"plan.tfplan"; planbin.write_bytes(b"synthetic plan bytes")
  planjson=root/"plan.json"; jsonwrite(planjson,plan)
  proj={"schema":"scholarchain.phase15.actual-plan-safe-projection.v1","rawPlanJsonRestrictedLocal":True,"priorStateBodyIncluded":False,"applyable":True,"complete":True,"errored":False,"rawPlanJsonSha256":sha(planjson),"planSha256":sha(planbin),"planSourceCommit":base["planSourceCommit"],"planSourceTree":base["planSourceTree"],"actionCounts":{"create":7,"no-op":160,"update":1},"sevenEcsServicesDesiredZero":True,"resources":[{"address":x["address"],"type":x["type"],"actions":x["change"]["actions"]} for x in plan["resource_changes"]]}
  projection=root/"safe-projection.json"; jsonwrite(projection,proj)
  lock=tfroot/".terraform.lock.hcl"; lock.write_text("test lock\n",encoding="utf-8")
  tfvars=tfroot/"environments/recovery-evidencebundle-native512-20261125.tfvars.json"; tfvars.parent.mkdir(parents=True); tfvars.write_text("{}",encoding="utf-8"); tfvars_sha=sha(tfvars)
  tools=root/"tools"; tools.mkdir(); toolpaths={}
  for name in ("terraform","aws","python","git","taskkill"):
   f=tools/(name+".exe"); f.write_bytes(name.encode()); toolpaths[name]=str(f)
  provider=tfdata/"providers/registry.terraform.io/hashicorp/aws/6.73.0/windows_amd64/terraform-provider-aws_v6.73.0_x5.exe"; provider.parent.mkdir(parents=True); provider.write_bytes(b"provider synthetic pinned-hash seam")
  backendpath=root/"backend.json"
  configsha="e"*64
  backend={"schema":"scholarchain.phase12.backend-state.v1","backend_type":"local","backend_key":str(state),"state_path":str(state),"tf_data_dir":str(tfdata),"backend_metadata_sha256":"ABSENT_IMPLICIT_LOCAL","workspace":"default","account":r.ACCOUNT,"region":r.REGION,"state_lineage":"11111111-1111-1111-1111-111111111111","serial":167,"state_sha256":sha(state),"backend_configuration_sha256":configsha,"observed_at":"2026-11-25T00:00:00Z"}
  jsonwrite(backendpath,backend)
  receipt=root/"receipt.txt"; receipt.write_text(f"source_sha={base['planSourceCommit']}\nprovider_lock_sha256={r.PROVIDER_LOCK_SHA256}\ntfvars_sha256={tfvars_sha}\nbackend_receipt_sha256={sha(backendpath)}\nplan_sha256={sha(planbin)}\nterraform_detailed_exit=2\n",encoding="ascii")
  now=datetime.now(timezone.utc).replace(microsecond=0); recv=now.isoformat(timespec="seconds").replace("+00:00","Z"); exp=(now+timedelta(minutes=60)).isoformat(timespec="seconds").replace("+00:00","Z")
  review.update({"schema":"scholarchain.phase15.kms-known-state-plan-review.v1","planSha256":sha(planbin),"planJsonSha256":sha(planjson),"stateSha256":sha(state),"stateLineage":backend["state_lineage"],"stateSerial":167,"operatorRoot":str(root/"operator"),"operatorCommit":base["operatorCommit"],"operatorTree":base["operatorTree"],"reviewedProjectionSha256":sha(projection),"planSourceCommit":base["planSourceCommit"],"planSourceTree":base["planSourceTree"],"configurationSha256":configsha,"tfvarsSha256":tfvars_sha,"providerLockSha256":r.PROVIDER_LOCK_SHA256,"resourceActions":sorted(({"address":x["address"],"actions":x["change"]["actions"]} for x in plan["resource_changes"]),key=lambda z:z["address"]),"actionCounts":{"create":7,"no-op":160,"update":1},"kmsPolicyBeforeSha256":base["kmsPolicyBeforeSha256"],"kmsPolicyAfterSha256":base["kmsPolicyAfterSha256"],"addedPolicySid":"S3VectorsIndexingDecrypt","reviewedGrossCostUsd":1.0,"sevenEcsServicesDesiredZero":True,"vectorIndexDimension":512,"vectorProfileId":"bedrock-titan-v2-512","vectorModelId":"amazon.titan-embed-text-v2:0","embeddingDescriptorSha256":"32b4614118e3cde71ee68b9bbf4f77e6f6ef9f5ab6a1d9a3df00f8a3ecbc427f","embeddingModelVersionSha256":"c40e707737663e4456f6ee04473076665dc7a52d9363f3733d5a89cd9bd6f3e6","sanitizedProjectionSha256":sha(projection)})
  reviewpath=root/"review.json"; jsonwrite(reviewpath,review)
  paths={"planPath":str(planbin),"planJsonPath":str(planjson),"receiptPath":str(receipt),"reviewPath":str(reviewpath),"backendPath":str(backendpath),"statePath":str(state),"safeProjectionPath":str(projection),"tfvarsPath":str(tfvars),"tfDataDir":str(tfdata),"applyEvidencePath":str(root/"evidence")}
  decisionFields={"schema":"scholarchain.phase15.kms-known-state-apply.v1","status":"HUMAN_APPROVED_EXACT_REVIEWED_PLAN","humanRequestSha256":"0"*64,"humanDecisionSha256":"0"*64,"expiresUtc":exp,"coordinatorReceiptUtc":recv,"operatorRoot":str(root/"operator"),"operatorCommit":base["operatorCommit"],"operatorTree":base["operatorTree"],"planSourceCommit":base["planSourceCommit"],"planSourceTree":base["planSourceTree"],**paths,"planSha256":sha(planbin),"planJsonSha256":sha(planjson),"planReceiptSha256":sha(receipt),"planReviewSha256":sha(reviewpath),"backendSha256":sha(backendpath),"safeProjectionSha256":sha(projection),"stateSha256":sha(state),"stateLineage":backend["state_lineage"],"stateSerial":167,"configurationSha256":configsha,"tfvarsSha256":tfvars_sha,"providerLockSha256":r.PROVIDER_LOCK_SHA256,"providerSha256":r.PROVIDER_SHA256,"terraformSha256":r.TERRAFORM_SHA256,"awsCliSha256":r.AWS_CLI_SHA256,"stateMetadataSha256":r.STATE_METADATA_SHA256,"kmsPolicyBeforeSha256":base["kmsPolicyBeforeSha256"],"kmsPolicyAfterSha256":base["kmsPolicyAfterSha256"],"addedPolicySid":"S3VectorsIndexingDecrypt","vectorIndexDimension":512,"vectorProfileId":"bedrock-titan-v2-512","vectorModelId":"amazon.titan-embed-text-v2:0","embeddingDescriptorSha256":"32b4614118e3cde71ee68b9bbf4f77e6f6ef9f5ab6a1d9a3df00f8a3ecbc427f","embeddingModelVersionSha256":"c40e707737663e4456f6ee04473076665dc7a52d9363f3733d5a89cd9bd6f3e6","account":r.ACCOUNT,"region":r.REGION,"profile":r.PROFILE,"principalArn":r.PRINCIPAL,"userId":r.USER_ID,"grossCeilingBeforeCreditsUsd":25,"newAllocationUsd":0,"maxGrossCostUsd":2.0,"reviewedGrossCostUsd":1.0,"maxRuntimeSeconds":900,"reserveSeconds":60,"maxOverallSeconds":960,"existingFoundationFirst24AllowanceUsd":2,"chargesAndHeadroomUnknown":True,"reserve10Approved":False,"retentionClockReset":False,"reviewedProjectionSha256":sha(projection),"humanRequestPath":str(root/"request.json"),"humanDecisionPath":str(root/"decision.json"),"operatorScriptSha256":sha(HERE/"windows-known-state-apply.py")}
  request=root/"request.json"; request_obj={"schema":"scholarchain.phase15.kms-apply-request.v1","scope":"kms-foundation-recovery","bindings":{k:v for k,v in decisionFields.items() if k not in ("status","humanRequestSha256","humanDecisionSha256")}}; jsonwrite(request,request_obj); decisionFields["humanRequestSha256"]=sha(request)
  decision={k:v for k,v in decisionFields.items() if k not in ("schema","status","humanDecisionSha256")}; decision.update({"schema":"scholarchain.phase15.actual-kms-apply-decision.v1","humanVerbatim":"synthetic test only","requestSha256":sha(request),"coordinatorReceiptUtc":recv,"expiresUtc":exp})
  decisionpath=root/"decision.json"; jsonwrite(decisionpath,decision); decisionFields["humanDecisionSha256"]=sha(decisionpath)
  approval=root/"approval.json"; jsonwrite(approval,decisionFields); approvalhash=sha(approval)
  argv=["--operator-root",str(root/"operator"),"--approval",str(approval),"--approval-sha256",approvalhash,"--human-request",str(request),"--human-decision",str(decisionpath),"--evidence",paths["applyEvidencePath"],"--plan",paths["planPath"],"--plan-json",paths["planJsonPath"],"--receipt",paths["receiptPath"],"--review",paths["reviewPath"],"--backend",paths["backendPath"],"--state",paths["statePath"],"--safe-projection",paths["safeProjectionPath"],"--tfvars",paths["tfvarsPath"],"--tf-data-dir",paths["tfDataDir"],"--supervisor-deadline","1960"]
  return {"root":root,"argv":argv,"authority":decisionFields,"state":state,"phase":phase,"tfroot":tfroot,"lock":lock,"provider":provider,"tools":toolpaths,"request":request,"decision":decisionpath,"approval":approval}
 def run_main(self,built, mutate_after_sts=False, bad_tool_hash=False, wrong_identity=False):
  origload=r.load; origdigest=r.digest; oldtfvars=r.TFVARS_SHA256; r.TFVARS_SHA256=built["authority"]["tfvarsSha256"]; calls=[]; codeout=io.StringIO(); codeerr=io.StringIO()
  fake=SimpleNamespace(BINARIES={k:(v,{"terraform":r.TERRAFORM_SHA256,"aws":r.AWS_CLI_SHA256}.get(k,"a"*64)) for k,v in built["tools"].items()},_bound_source=lambda root,c,t:(c,t,{"lock":built["lock"]}),_configuration_hash=lambda root:built["authority"]["configurationSha256"],_windows_env=lambda *args:{"fake":"env"})
  def fake_project(state,digest,output):
   value={"status":"COMPLETE","lineage":built["authority"]["stateLineage"],"serial":168,"resource_rows":[{"address":a,"id_status":"included"} for a in t.ADDRESSES],"resource_rows_emitted":168,"resource_row_cap":256}
   Path(output).write_text(json.dumps(value,sort_keys=True,separators=(",",":")),encoding="utf-8")
   return value
  metadata=SimpleNamespace(project=fake_project)
  def load(name,path):
   if name=="kms_native_windows_plan": return fake
   if name=="kms_state_metadata": return metadata
   return origload(name,path)
  pins={str(Path(v)):({"terraform":r.TERRAFORM_SHA256,"aws":r.AWS_CLI_SHA256}.get(k,"a"*64)) for k,v in built["tools"].items()}
  pins[str(built["provider"])]=r.PROVIDER_SHA256
  pins[str(built["lock"])]=r.PROVIDER_LOCK_SHA256
  pins[str(built["authority"]["tfvarsPath"])]=built["authority"]["tfvarsSha256"]
  def digest(path,cap=1_073_741_824):
   key=str(Path(path))
   if key in pins: return "0"*64 if bad_tool_hash and key==str(built["provider"]) else pins[key]
   return origdigest(path,cap)
  def capture(argv,env,out,err,timeout,deadline,cap):
   calls.append(list(argv)); out.parent.mkdir(parents=True,exist_ok=True)
   if "sts" in argv:
    out.write_text(json.dumps({"Account":r.ACCOUNT,"Arn":r.PRINCIPAL,"UserId":"WRONG" if wrong_identity else r.USER_ID}),encoding="utf-8")
    if mutate_after_sts: built["request"].write_text("changed",encoding="utf-8")
   else:
    built["state"].write_text(json.dumps({"version":4,"terraform_version":"1.17.0","serial":168,"lineage":built["authority"]["stateLineage"],"resources":[]}),encoding="utf-8"); out.write_bytes(b"synthetic apply output")
   err.write_bytes(b""); return 0,{"synthetic":True}
  r.load=load; r.digest=digest; oldexecute=r.execute
  r.execute=lambda a: oldexecute(a,capture=capture,clock=lambda:1000.0)
  try:
   with contextlib.redirect_stdout(codeout), contextlib.redirect_stderr(codeerr): code=r.main(built["argv"])
  finally: r.load=origload; r.digest=origdigest; r.execute=oldexecute; r.TFVARS_SHA256=oldtfvars
  return code,codeout.getvalue()+codeerr.getvalue(),calls
 def test_full_cli_entrypoint_fakecapture_single_apply(self):
  with tempfile.TemporaryDirectory() as td:
   b=self.build(td); code,out,calls=self.run_main(b); self.assertEqual(code,0,out); self.assertEqual(len(calls),2); self.assertIn("sts",calls[0]); self.assertEqual(calls[1][-1],b["authority"]["planPath"]); self.assertIn("-lock=true",calls[1]); self.assertIn("-lock-timeout=5s",calls[1]); self.assertNotIn("-auto-approve",calls[1]); self.assertTrue((Path(b["authority"]["applyEvidencePath"])/"post-state-metadata.json").is_file())
 def test_invalid_plan_and_authority_fail_before_capture(self):
  for unsafe,badtool in ((True,False),(False,True)):
   with tempfile.TemporaryDirectory() as td:
    b=self.build(td,unsafe=unsafe); code,out,calls=self.run_main(b,bad_tool_hash=badtool); self.assertEqual(code,2); self.assertEqual(calls,[]); self.assertIn("REFUSED",out)
 def test_state_hash_mismatch_and_bad_approval_receipt_refuse_before_capture(self):
  with tempfile.TemporaryDirectory() as td:
   b=self.build(td); b["state"].write_text("changed",encoding="utf-8"); code,out,calls=self.run_main(b); self.assertEqual(code,2); self.assertEqual(calls,[])
  with tempfile.TemporaryDirectory() as td:
   b=self.build(td); ix=b["argv"].index("--approval-sha256"); b["argv"][ix+1]="0"*64; code,out,calls=self.run_main(b); self.assertEqual(code,2); self.assertEqual(calls,[])
 def test_wrong_fresh_identity_never_applies(self):
  with tempfile.TemporaryDirectory() as td:
   b=self.build(td); code,out,calls=self.run_main(b,wrong_identity=True); self.assertEqual(code,2); self.assertEqual(len(calls),1); self.assertIn("sts",calls[0]); self.assertTrue((Path(b["authority"]["applyEvidencePath"])/"identity.stdout.bin").is_file())
 def test_changed_input_after_sts_never_applies(self):
  with tempfile.TemporaryDirectory() as td:
   b=self.build(td); code,out,calls=self.run_main(b,mutate_after_sts=True); self.assertEqual(code,2); self.assertEqual(len(calls),1); self.assertIn("sts",calls[0])
if __name__=="__main__": unittest.main()

