"""Source-controlled, one-attempt KMS recovery apply operator candidate."""
from __future__ import annotations
import argparse, hashlib, importlib.util, json, math, os, subprocess, sys, time
from datetime import datetime, timezone
from pathlib import Path

MAX_OPERATOR_SECONDS=900; RESERVE_SECONDS=60; MAX_OVERALL_SECONDS=960
REPORT_DEADLINE_UTC="2026-11-26T05:47:02.799192Z"
GUARD_SHA256="d3ac80f51751ff1a0dfe8f1e0807f657987917bcb5a53107befca6ce6b1b9831"
WINDOWS_PLAN_SHA256="87f8786ebda1eeef23b6b07003151990cebe5f60443aab8aac44326e97098425"
STATE_METADATA_SHA256="46fa5bb1d04fc95987633fef274e7f97ac602b0bebb451d3b523f81c8da36aed"
PROVIDER_SHA256="d9744e00a6e793db6503b48ac09a2c3e7041861720e1a50fd558367d7b343188"
TERRAFORM_SHA256="ea648bfb3d3db4a331e66ecb4cddeb2c5c250e9dc3886fc49ba136de56fefa68"
AWS_CLI_SHA256="a7396ba231e73fa9f3126486154301d15a1128780bc8cf27a7823658279a5b8d"
PROVIDER_LOCK_SHA256="4523a9ec7c8d66122fee64742160706d0c919bea70298681bdbf763c795f5efb"
TFVARS_SHA256="5f670686d44cbb126bff95a4eaa560c3c91b756340e999153210cee76832b4b5"
ACCOUNT="001531385091"; REGION="us-east-2"; PROFILE="scholarchain-readiness"
PRINCIPAL="arn:aws:sts::001531385091:assumed-role/AccountFullAccessRole/34d8a488-3031-70f6-6f03-370306ed6cde"
USER_ID="AROAQAW2HCUB64FRHRFU3:34d8a488-3031-70f6-6f03-370306ed6cde"
EXPECTED_SCHEMA="scholarchain.phase15.kms-known-state-apply.v1"
class Refused(RuntimeError): pass

def load(name,path):
    spec=importlib.util.spec_from_file_location(name,path)
    if not spec or not spec.loader: raise Refused("required bound helper unavailable")
    mod=importlib.util.module_from_spec(spec); spec.loader.exec_module(mod); return mod

def write_new(path,raw):
    if path.exists() or path.is_symlink(): raise Refused("refusing to overwrite evidence")
    path.parent.mkdir(parents=True,exist_ok=True)
    with path.open("xb") as f: f.write(raw); f.flush(); os.fsync(f.fileno())

def digest(path,cap=1_073_741_824):
    if path.is_symlink() or not path.is_file() or path.stat().st_size>cap: raise Refused("bounded regular file required: "+str(path))
    h=hashlib.sha256()
    with path.open("rb") as f:
        for b in iter(lambda:f.read(1024*1024),b""): h.update(b)
    return h.hexdigest()

def output_receipt(path,cap):
    if path.is_file() and not path.is_symlink() and path.stat().st_size<=cap:
        return {"status":"captured","bytes":path.stat().st_size,"sha256":digest(path,cap)}
    return {"status":"missing_or_over_cap"}

def utc(s):
    try: d=datetime.fromisoformat(s.replace("Z","+00:00"))
    except Exception as exc: raise Refused("approval time malformed") from exc
    if d.tzinfo is None: raise Refused("approval time must include UTC offset")
    return d.astimezone(timezone.utc)

def validate_authority(a,approval_path,approval_hash,decision,request,decision_path,guard):
    required={"schema","status","humanRequestSha256","humanDecisionSha256","expiresUtc","coordinatorReceiptUtc",
      "operatorRoot","operatorCommit","operatorTree","planSourceCommit","planSourceTree","planPath","planJsonPath","receiptPath",
      "reviewPath","backendPath","statePath","safeProjectionPath","tfvarsPath","tfDataDir","applyEvidencePath","humanRequestPath","humanDecisionPath","operatorScriptSha256",
      "planSha256","planJsonSha256","planReceiptSha256","planReviewSha256","backendSha256","safeProjectionSha256",
      "stateSha256","stateLineage","stateSerial","configurationSha256","tfvarsSha256","providerLockSha256",
      "providerSha256","terraformSha256","awsCliSha256","stateMetadataSha256","kmsPolicyBeforeSha256","kmsPolicyAfterSha256","addedPolicySid","vectorIndexDimension","vectorProfileId","vectorModelId","embeddingDescriptorSha256","embeddingModelVersionSha256","account","region","profile",
      "principalArn","userId","grossCeilingBeforeCreditsUsd","newAllocationUsd","maxGrossCostUsd",
      "maxRuntimeSeconds","reserveSeconds","maxOverallSeconds","existingFoundationFirst24AllowanceUsd",
      "chargesAndHeadroomUnknown","reserve10Approved","retentionClockReset","reviewedProjectionSha256","reviewedGrossCostUsd"}
    if type(a) is not dict or set(a)!=required or a.get("schema")!=EXPECTED_SCHEMA or a.get("status")!="HUMAN_APPROVED_EXACT_REVIEWED_PLAN":
        raise Refused("exact KMS apply authority schema/status required")
    for key in ("operatorRoot","humanRequestPath","humanDecisionPath","planPath","planJsonPath","receiptPath","reviewPath","backendPath","statePath","safeProjectionPath","tfvarsPath","tfDataDir","applyEvidencePath"):
        if type(a.get(key)) is not str or not Path(a[key]).is_absolute(): raise Refused("approved path must be absolute: "+key)
    if Path(a.get("tfvarsPath","")).name!="recovery-evidencebundle-native512-20261125.tfvars.json": raise Refused("exact native512 tfvars filename required")
    if type(a.get("stateSerial")) is not int or a["stateSerial"]<0 or type(a.get("stateLineage")) is not str or len(a["stateLineage"])!=36: raise Refused("backend state serial/lineage malformed")
    if a.get("planSourceCommit")!=a.get("operatorCommit") or a.get("planSourceTree")!=a.get("operatorTree"):
        raise Refused("operator and fresh plan must bind the same exact source commit/tree")
    for k in ("operatorCommit","planSourceCommit","operatorTree","planSourceTree"):
        if type(a[k]) is not str or len(a[k])!=40 or any(c not in "0123456789abcdef" for c in a[k]): raise Refused("source identity hash malformed")
    for k in ("planSha256","planJsonSha256","planReceiptSha256","planReviewSha256","backendSha256","safeProjectionSha256","stateSha256","configurationSha256","tfvarsSha256","providerLockSha256","providerSha256","terraformSha256","awsCliSha256","stateMetadataSha256","humanRequestSha256","humanDecisionSha256","reviewedProjectionSha256"):
        if type(a[k]) is not str or len(a[k])!=64 or any(c not in "0123456789abcdef" for c in a[k]): raise Refused("SHA-256 field malformed: "+k)
    now=datetime.now(timezone.utc); received=utc(a["coordinatorReceiptUtc"]); expires=utc(a["expiresUtc"])
    if expires-received != __import__('datetime').timedelta(minutes=60) or received>now or now>=expires: raise Refused("human authorization receipt/expiry window invalid")
    if (a["account"],a["region"],a["profile"],a["principalArn"],a["userId"])!=(ACCOUNT,REGION,PROFILE,PRINCIPAL,USER_ID): raise Refused("fixed AWS target mismatch")
    if (a["grossCeilingBeforeCreditsUsd"]!=25 or type(a["newAllocationUsd"]) is not int or a["newAllocationUsd"]!=0
        or a["existingFoundationFirst24AllowanceUsd"]!=2 or a["chargesAndHeadroomUnknown"] is not True
        or a["reserve10Approved"] is not False or a["retentionClockReset"] is not False
        or a["maxRuntimeSeconds"]!=MAX_OPERATOR_SECONDS or a["reserveSeconds"]!=RESERVE_SECONDS or a["maxOverallSeconds"]!=MAX_OVERALL_SECONDS):
        raise Refused("approved cost, reserve, retention, or runtime envelope mismatch")
    if (a["providerSha256"],a["terraformSha256"],a["awsCliSha256"],a["providerLockSha256"],a["tfvarsSha256"],a["stateMetadataSha256"])!=(PROVIDER_SHA256,TERRAFORM_SHA256,AWS_CLI_SHA256,PROVIDER_LOCK_SHA256,TFVARS_SHA256,STATE_METADATA_SHA256): raise Refused("provider/tool/lock/tfvars/projector pins differ from reviewed baseline")
    if type(a["maxGrossCostUsd"]) not in (int,float) or type(a["maxGrossCostUsd"]) is bool or not math.isfinite(a["maxGrossCostUsd"]) or not 0<=a["maxGrossCostUsd"]<=2 or type(a["reviewedGrossCostUsd"]) not in (int,float) or type(a["reviewedGrossCostUsd"]) is bool or not math.isfinite(a["reviewedGrossCostUsd"]) or not 0<=a["reviewedGrossCostUsd"]<=a["maxGrossCostUsd"]:
        raise Refused("human-reviewed gross plan cost exceeds approved envelope")
    if str(request)!=a["humanRequestPath"] or str(decision_path)!=a["humanDecisionPath"] or digest(Path(__file__))!=a["operatorScriptSha256"]: raise Refused("approved human record path or operator script hash mismatch")
    if digest(approval_path,65536)!=approval_hash or digest(request,65536)!=a["humanRequestSha256"] or digest(decision_path,65536)!=a["humanDecisionSha256"]:
        raise Refused("approval/request/decision receipt hash mismatch")
    decision_expected=(set(a)-{"status","humanDecisionSha256"})|{"humanVerbatim","requestSha256"}
    if (set(decision)!=decision_expected or decision.get("schema")!="scholarchain.phase15.actual-kms-apply-decision.v1"
            or type(decision.get("humanVerbatim")) is not str or not decision["humanVerbatim"].strip()):
        raise Refused("actual human decision record required")
    if decision.get("requestSha256")!=a["humanRequestSha256"] or decision.get("coordinatorReceiptUtc")!=a["coordinatorReceiptUtc"] or decision.get("expiresUtc")!=a["expiresUtc"]:
        raise Refused("decision record does not bind request and finite window")
    for k,v in a.items():
        if k not in ("schema","status","humanDecisionSha256") and decision.get(k)!=v: raise Refused("human decision and derived approval differ: "+k)
    if request.is_symlink() or not request.is_file(): raise Refused("human request must be regular file")
    req=guard.strict_json(request,65536)
    expected_request={k:v for k,v in a.items() if k not in ("status","humanRequestSha256","humanDecisionSha256")}
    if (set(req)!={"schema","scope","bindings"} or req.get("schema")!="scholarchain.phase15.kms-apply-request.v1" or req.get("scope")!="kms-foundation-recovery"
            or req.get("bindings")!=expected_request):
        raise Refused("human request does not bind the complete exact scope/plan/state/cost decision")
    return expires

def parse_receipt(path):
    raw=path.read_bytes()
    if not raw or len(raw)>4096: raise Refused("native plan receipt cap exceeded")
    fields={}
    try: lines=raw.decode("ascii","strict").splitlines()
    except UnicodeError as exc: raise Refused("native receipt must be ASCII") from exc
    for line in lines:
        k,sep,v=line.partition("=")
        if not sep or not k or k in fields: raise Refused("malformed/duplicate native receipt field")
        fields[k]=v
    required={"source_sha","provider_lock_sha256","tfvars_sha256","backend_receipt_sha256","plan_sha256","terraform_detailed_exit"}
    if set(fields)!=required or fields["terraform_detailed_exit"] not in ("0","2"): raise Refused("native receipt schema mismatch")
    return fields

def _projection_inventory(projection):
    if (projection.get("schema")!="scholarchain.phase15.actual-plan-safe-projection.v1" or projection.get("rawPlanJsonRestrictedLocal") is not True
        or projection.get("priorStateBodyIncluded") is not False or projection.get("applyable") is not True
        or projection.get("complete") is not True or projection.get("errored") is not False
        or projection.get("sevenEcsServicesDesiredZero") is not True):
        raise Refused("safe sanitized projection schema/provenance mismatch")
    rows=projection.get("resources")
    if type(rows) is not list or len(rows)!=168: raise Refused("complete safe address projection required")
    return {r.get("address") for r in rows if type(r) is dict}

def execute(a,capture=None,clock=time.monotonic):
    start=clock(); outer=a.supervisor_deadline
    if type(outer) not in (int,float) or not math.isfinite(outer) or outer<=start or outer>start+MAX_OVERALL_SECONDS: raise Refused("external 960-second bound required")
    here=Path(__file__).resolve().parent; guard_path=here/"known_state_apply_guard.py"
    if digest(guard_path)!=GUARD_SHA256: raise Refused("pinned KMS guard source hash mismatch")
    guard=load("kms_known_state_guard",guard_path)
    approval_path=Path(a.approval); authority=guard.strict_json(approval_path,65536)
    request=Path(a.human_request); decision_path=Path(a.human_decision); decision=guard.strict_json(decision_path,65536)
    expires=validate_authority(authority,approval_path,a.approval_sha256,decision,request,decision_path,guard)
    fields={"planPath":Path(a.plan),"planJsonPath":Path(a.plan_json),"receiptPath":Path(a.receipt),"reviewPath":Path(a.review),"backendPath":Path(a.backend),"statePath":Path(a.state),"safeProjectionPath":Path(a.safe_projection),"tfvarsPath":Path(a.tfvars),"tfDataDir":Path(a.tf_data_dir),"applyEvidencePath":Path(a.evidence)}
    for k,v in fields.items():
        if authority[k]!=str(v): raise Refused("approval path mismatch: "+k)
        if not v.is_absolute(): raise Refused("all approved artifacts require absolute paths: "+k)
    evidence=fields["applyEvidencePath"]
    path_values=list(fields.values())+[request,decision_path,approval_path]
    existing_paths=[v.resolve() for v in path_values if v.exists()]
    if len(existing_paths)!=len(set(existing_paths)) or any(evidence.resolve()==p or p in evidence.resolve().parents or evidence.resolve() in p.parents for p in existing_paths): raise Refused("approved artifact paths collide")
    if evidence.exists() or evidence.is_symlink(): raise Refused("evidence path must be new")
    plan,planjson,receipt,reviewpath,backendpath,state,projectionpath=(fields[x] for x in ("planPath","planJsonPath","receiptPath","reviewPath","backendPath","statePath","safeProjectionPath"))
    input_hashes=((plan,authority["planSha256"]),(planjson,authority["planJsonSha256"]),(receipt,authority["planReceiptSha256"]),(reviewpath,authority["planReviewSha256"]),(backendpath,authority["backendSha256"]),(state,authority["stateSha256"]),(projectionpath,authority["safeProjectionSha256"]),(fields["tfvarsPath"],authority["tfvarsSha256"]))
    for path,h in input_hashes:
        if digest(path,200_000_000)!=h: raise Refused("preflight artifact hash mismatch: "+str(path))
    backend=guard.strict_json(backendpath,65536)
    if (set(backend)!={"schema","backend_type","backend_key","state_path","tf_data_dir","backend_metadata_sha256","workspace","account","region","state_lineage","serial","state_sha256","backend_configuration_sha256","observed_at"}
        or backend.get("schema")!="scholarchain.phase12.backend-state.v1" or backend.get("backend_type")!="local" or backend.get("workspace")!="default"
        or backend.get("account")!=ACCOUNT or backend.get("region")!=REGION or backend.get("state_path")!=str(state) or backend.get("backend_key")!=str(state)
        or backend.get("backend_metadata_sha256")!="ABSENT_IMPLICIT_LOCAL" or backend.get("backend_configuration_sha256")!=authority["configurationSha256"]
        or backend.get("state_sha256")!=authority["stateSha256"] or backend.get("state_lineage")!=authority["stateLineage"]
        or backend.get("serial")!=authority["stateSerial"] or backend.get("tf_data_dir")!=str(fields["tfDataDir"])): raise Refused("backend/state identity mismatch")
    plan_doc=guard.strict_json(planjson); review=guard.strict_json(reviewpath); projection=guard.strict_json(projectionpath)
    if digest(plan,50_000_000)!=authority["planSha256"]: raise Refused("saved binary plan mismatch")
    if (review.get("schema")!="scholarchain.phase15.kms-known-state-plan-review.v1"
        or review.get("planSha256")!=authority["planSha256"] or review.get("planJsonSha256")!=authority["planJsonSha256"]
        or review.get("stateSha256")!=authority["stateSha256"] or review.get("stateLineage")!=authority["stateLineage"]
        or review.get("stateSerial")!=authority["stateSerial"] or review.get("planSourceCommit")!=authority["planSourceCommit"]
        or review.get("planSourceTree")!=authority["planSourceTree"] or review.get("operatorCommit")!=authority["operatorCommit"]
        or review.get("operatorTree")!=authority["operatorTree"] or review.get("reviewedProjectionSha256")!=authority["reviewedProjectionSha256"]
        or review.get("kmsPolicyBeforeSha256")!=authority["kmsPolicyBeforeSha256"] or review.get("kmsPolicyAfterSha256")!=authority["kmsPolicyAfterSha256"]
        or review.get("addedPolicySid")!=authority["addedPolicySid"] or review.get("vectorIndexDimension")!=authority["vectorIndexDimension"] or review.get("vectorProfileId")!=authority["vectorProfileId"] or review.get("vectorModelId")!=authority["vectorModelId"] or review.get("embeddingDescriptorSha256")!=authority["embeddingDescriptorSha256"] or review.get("embeddingModelVersionSha256")!=authority["embeddingModelVersionSha256"] or review.get("reviewedGrossCostUsd")!=authority["reviewedGrossCostUsd"]):
        raise Refused("review is not bound to actual plan/state/source")
    if (projection.get("rawPlanJsonSha256")!=authority["planJsonSha256"] or projection.get("planSha256")!=authority["planSha256"]
        or projection.get("planSourceCommit")!=authority["planSourceCommit"] or projection.get("planSourceTree")!=authority["planSourceTree"]):
        raise Refused("sanitized projection does not bind exact plan/source")
    summary=guard.validate_kms_recovery_plan(plan_doc,review,authority,_projection_inventory(projection))
    projected=[]; projected_counts={"create":0,"no-op":0,"update":0}
    for row in projection["resources"]:
        if type(row) is not dict or row.get("actions") not in (["create"],["no-op"],["update"]): raise Refused("safe projection action row malformed")
        projected.append({"address":row.get("address"),"actions":row["actions"]}); projected_counts[row["actions"][0]]+=1
    projected.sort(key=lambda x:x["address"])
    if projected!=summary["resourceActions"] or projected_counts!=summary["actionCounts"] or projection.get("actionCounts")!=summary["actionCounts"]:
        raise Refused("safe projection action inventory differs from saved plan")
    if review.get("resourceActions")!=summary["resourceActions"] or review.get("actionCounts")!=summary["actionCounts"]:
        raise Refused("review full action inventory mismatch")
    if review.get("sanitizedProjectionSha256")!=authority["safeProjectionSha256"] or authority["reviewedProjectionSha256"]!=authority["safeProjectionSha256"]: raise Refused("review projection hash mismatch")
    receipt_fields=parse_receipt(receipt)
    if (receipt_fields.get("source_sha")!=authority["planSourceCommit"] or receipt_fields.get("plan_sha256")!=authority["planSha256"]
        or receipt_fields.get("provider_lock_sha256")!=authority["providerLockSha256"] or receipt_fields.get("tfvars_sha256")!=authority["tfvarsSha256"]
        or receipt_fields.get("backend_receipt_sha256")!=authority["backendSha256"]): raise Refused("plan receipt input binding mismatch")
    if (authority["planSourceCommit"],authority["planSourceTree"])!=(authority["operatorCommit"],authority["operatorTree"]): raise Refused("plan/operator provenance mismatch")
    if str(Path(a.operator_root))!=authority["operatorRoot"]: raise Refused("operator root differs from exact approval")
    runner_path=Path(a.operator_root)/"scripts/phase12/windows-plan.py"
    if digest(runner_path)!=WINDOWS_PLAN_SHA256: raise Refused("pinned native plan/operator helper changed")
    runner=load("kms_native_windows_plan",runner_path)
    op_commit,op_tree,helpers=runner._bound_source(Path(a.operator_root),authority["operatorCommit"],authority["operatorTree"])
    if (op_commit,op_tree)!=(authority["planSourceCommit"],authority["planSourceTree"]): raise Refused("clean operator checkout differs from reviewed plan source")
    tfroot=Path(a.operator_root)/"infra/terraform/phase12-local-20261118"
    if fields["tfvarsPath"]!=tfroot/"environments"/"recovery-evidencebundle-native512-20261125.tfvars.json": raise Refused("native512 vars must be the exact committed environment file")
    tf=Path(runner.BINARIES["terraform"][0]); aws=Path(runner.BINARIES["aws"][0])
    provider=Path(fields["tfDataDir"])/"providers/registry.terraform.io/hashicorp/aws/6.73.0/windows_amd64/terraform-provider-aws_v6.73.0_x5.exe"
    for path,h in ((helpers["lock"],authority["providerLockSha256"]),(provider,authority["providerSha256"]),(tf,authority["terraformSha256"]),(aws,authority["awsCliSha256"])):
        if digest(path)!=h: raise Refused("tool/provider input hash mismatch")
    if runner._configuration_hash(tfroot)!=authority["configurationSha256"]: raise Refused("Terraform configuration mismatch")
    metadata_path=Path(a.operator_root)/"scripts/phase12/state-metadata.py"
    if digest(metadata_path)!=STATE_METADATA_SHA256 or digest(metadata_path)!=authority["stateMetadataSha256"]: raise Refused("state projection helper hash mismatch")
    metadata=load("kms_state_metadata",metadata_path)
    env=runner._windows_env(PROFILE,REGION,str(fields["tfDataDir"]))
    lock=state.parent/".terraform.tfstate.lock.info"
    backend_metadata=fields["tfDataDir"]/"terraform.tfstate"; working_metadata=tfroot/".terraform"/"terraform.tfstate"
    for metadata_file in (backend_metadata,working_metadata):
        if metadata_file.exists() or metadata_file.is_symlink(): raise Refused("implicit/remote backend metadata appeared; no init or repair allowed")
    if lock.exists() or lock.is_symlink(): raise Refused("state lock metadata present before apply")
    now_utc=datetime.now(timezone.utc); utc_seconds=(expires-now_utc).total_seconds(); report_seconds=(utc(REPORT_DEADLINE_UTC)-now_utc).total_seconds()
    if outer-start <= RESERVE_SECONDS+30 or utc_seconds < MAX_OVERALL_SECONDS or report_seconds < MAX_OVERALL_SECONDS: raise Refused("external reserve or full 960-second approval/report window is unavailable")
    deadline=min(start+MAX_OPERATOR_SECONDS,outer-RESERVE_SECONDS,start+utc_seconds-RESERVE_SECONDS,start+report_seconds-RESERVE_SECONDS); apply_deadline=deadline-RESERVE_SECONDS
    if apply_deadline<=clock()+30: raise Refused("insufficient finite operator time remains before effects")
    evidence.mkdir(mode=0o700,parents=True,exist_ok=False)
    started=datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00","Z")
    if capture is None: capture=runner._capture
    identity=evidence/"identity.stdout.bin"; iderr=evidence/"identity.stderr.bin"
    sts=[str(aws),"sts","get-caller-identity","--query","{Account:Account,Arn:Arn,UserId:UserId}","--output","json","--no-cli-pager","--no-cli-auto-prompt","--no-paginate"]
    code=None; meta=None; capture_failure=None
    try: code,meta=capture(sts,env,identity,iderr,20,apply_deadline,65536)
    except Exception as exc: capture_failure=type(exc).__name__
    write_new(evidence/"identity-stage.json",json.dumps({"exitCode":code,"failureClass":capture_failure,"stdout":output_receipt(identity,65536),"stderr":output_receipt(iderr,65536),"capturedAtUtc":started},sort_keys=True,separators=(",",":")).encode())
    if capture_failure or code!=0: raise Refused("fresh caller identity failed; no apply attempted")
    if output_receipt(identity,65536).get("status")!="captured": raise Refused("STS raw response was not captured within bounds")
    live=guard.strict_json(identity,65536)
    if live!={"Account":ACCOUNT,"Arn":authority["principalArn"],"UserId":authority["userId"]}: raise Refused("fresh caller identity mismatch")
    if datetime.now(timezone.utc)>=expires: raise Refused("human approval expired after STS")
    for path,h in input_hashes+((approval_path,a.approval_sha256),(request,authority["humanRequestSha256"]),(decision_path,authority["humanDecisionSha256"]),(runner_path,WINDOWS_PLAN_SHA256),(helpers["lock"],authority["providerLockSha256"]),(provider,authority["providerSha256"]),(tf,authority["terraformSha256"]),(aws,authority["awsCliSha256"]),(metadata_path,STATE_METADATA_SHA256)):
        if digest(path,1_073_741_824)!=h: raise Refused("effect-critical input changed after STS")
    if lock.exists() or lock.is_symlink(): raise Refused("state lock metadata appeared after STS")
    if any(x.exists() or x.is_symlink() for x in (backend_metadata,working_metadata)): raise Refused("backend metadata appeared after STS")
    op_commit2,op_tree2,helpers2=runner._bound_source(Path(a.operator_root),authority["operatorCommit"],authority["operatorTree"])
    if (op_commit2,op_tree2)!=(op_commit,op_tree) or helpers2["lock"]!=helpers["lock"]: raise Refused("operator source changed after STS")
    if runner._configuration_hash(tfroot)!=authority["configurationSha256"]: raise Refused("Terraform configuration changed after STS")
    if digest(guard_path)!=GUARD_SHA256: raise Refused("KMS guard changed after STS")
    if datetime.now(timezone.utc)>=expires or clock()>=apply_deadline: raise Refused("approved human/operator window expired before apply")
    op_commit3,op_tree3,helpers3=runner._bound_source(Path(a.operator_root),authority["operatorCommit"],authority["operatorTree"])
    if (op_commit3,op_tree3)!=(op_commit,op_tree) or helpers3["lock"]!=helpers["lock"]: raise Refused("operator source changed immediately before apply")
    if runner._configuration_hash(tfroot)!=authority["configurationSha256"]: raise Refused("configuration changed immediately before apply")
    final_hashes=input_hashes+((approval_path,a.approval_sha256),(request,authority["humanRequestSha256"]),(decision_path,authority["humanDecisionSha256"]),(guard_path,GUARD_SHA256),(runner_path,WINDOWS_PLAN_SHA256),(helpers["lock"],PROVIDER_LOCK_SHA256),(provider,PROVIDER_SHA256),(tf,TERRAFORM_SHA256),(aws,AWS_CLI_SHA256),(metadata_path,STATE_METADATA_SHA256))
    for path,h in final_hashes:
        if digest(path,1_073_741_824)!=h: raise Refused("pre-apply input changed after revalidation: "+str(path))
    if lock.exists() or lock.is_symlink() or any(x.exists() or x.is_symlink() for x in (backend_metadata,working_metadata)): raise Refused("lock or backend metadata changed immediately before apply")
    argv=[str(tf),f"-chdir={tfroot}","apply",f"-state={state}","-input=false","-no-color","-lock=true","-lock-timeout=5s","-parallelism=1",str(plan)]
    write_new(evidence/"apply-pending.txt",b"PENDING_OR_UNCERTAIN\n")
    apply_out=evidence/"terraform-apply.stdout.bin"; apply_err=evidence/"terraform-apply.stderr.bin"
    try: code,meta=capture(argv,env,apply_out,apply_err,max(1,min(MAX_OPERATOR_SECONDS-RESERVE_SECONDS,int(apply_deadline-clock()))),apply_deadline,10_000_000)
    except Exception as exc:
        code=None; failure=type(exc).__name__
    else: failure=None
    post=digest(state,200_000_000) if state.is_file() and not state.is_symlink() else None
    projection_result=None
    if post:
        try: projection_result=metadata.project(state,post,evidence/"post-state-metadata.json")
        except Exception as exc: projection_result={"status":"INCOMPLETE_OR_UNAVAILABLE","failureClass":type(exc).__name__}
    projected_rows=projection_result.get("resource_rows") if type(projection_result) is dict else None
    nonempty={row.get("address") for row in projected_rows if type(row) is dict and row.get("id_status") in ("included","withheld")} if type(projected_rows) is list else set()
    expected_addresses={row["address"] for row in projection["resources"]}
    inventory_match=nonempty==expected_addresses
    projection_summary=({"status":projection_result.get("status"),"lineage":projection_result.get("lineage"),"serial":projection_result.get("serial"),
        "resourceRowsEmitted":projection_result.get("resource_rows_emitted"),"nonemptyResourceCount":len(nonempty),
        "expectedNonemptyResourceCount":len(expected_addresses),"inventoryMatchesApprovedPlan":inventory_match}
        if type(projection_result) is dict else {"status":"INCOMPLETE_OR_UNAVAILABLE"})
    lock_after={"present":lock.exists() or lock.is_symlink(),"sha256":digest(lock) if lock.is_file() and not lock.is_symlink() else None}
    result={"schema":"scholarchain.phase15.kms-known-state-apply-result.v1","status":"APPLY_EXIT_ZERO_POSTCHECK_PENDING" if code==0 else "FAILED_OR_UNCERTAIN","exitCode":code,"failureClass":failure,"planSha256":authority["planSha256"],"statePreimageSha256":authority["stateSha256"],"statePostimageSha256":post,"stateChanged":post!=authority["stateSha256"],"postStateProjection":projection_summary,"applyStdout":output_receipt(apply_out,10_000_000),"applyStderr":output_receipt(apply_err,10_000_000),"automaticRetry":False,"rollback":False,"cleanup":False,"lockMetadataAfter":lock_after,"operatorCommit":op_commit,"operatorTree":op_tree}
    write_new(evidence/"apply-result.json",json.dumps(result,sort_keys=True,separators=(",",":")).encode())
    if code!=0: raise Refused("apply failed or uncertain; no retry/rollback/cleanup")
    if (not result["stateChanged"] or not projection_result or projection_result.get("status")!="COMPLETE"
        or projection_result.get("lineage")!=authority["stateLineage"] or projection_result.get("serial",0)<=authority["stateSerial"]
        or type(projected_rows) is not list or projection_result.get("resource_rows_emitted")!=len(projected_rows)
        or not inventory_match): raise Refused("post-apply safe state inventory is incomplete or differs from approved plan")
    return result

def main(argv=None):
    p=argparse.ArgumentParser()
    for n in ("operator-root","approval","human-request","human-decision","evidence","plan","plan-json","receipt","review","backend","state","safe-projection","tfvars","tf-data-dir"):
        p.add_argument("--"+n,required=True)
    p.add_argument("--approval-sha256",required=True); p.add_argument("--supervisor-deadline",required=True,type=float)
    a=p.parse_args(argv)
    try: print(json.dumps(execute(a),sort_keys=True,separators=(",",":"))); return 0
    except (Refused,OSError,ValueError,KeyError,TypeError,AttributeError,subprocess.SubprocessError) as exc: print("REFUSED: "+str(exc),file=sys.stderr); return 2
if __name__=="__main__": raise SystemExit(main())

