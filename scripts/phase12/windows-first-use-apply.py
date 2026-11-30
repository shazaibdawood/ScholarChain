"""Isolated candidate Windows runner for one exact first-use saved-plan apply.

Never run in this preparation task. Requires a new human apply approval and a
fresh collision receipt. Uses only approved Windows process-tree capture.
"""
from __future__ import annotations
import argparse
import hashlib
import importlib.util
import json
import os
from pathlib import Path
import re
import math
import subprocess
import sys
import time
from datetime import datetime, timezone

PLAN_SOURCE_SHA = "bfb2eca07b9476e9fdf44319f9fe9403aa35ef4a"
PLAN_TREE_SHA = "95fa28c8db68931bedc935e0567ce9b0f440d57f"

class Refused(RuntimeError): pass

def load_module(name: str, path: Path):
    spec = importlib.util.spec_from_file_location(name, path)
    if not spec or not spec.loader: raise Refused(f"cannot load approved helper: {name}")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module

def write_new(path: Path, data: bytes) -> None:
    if path.exists() or path.is_symlink(): raise Refused("refusing to overwrite apply evidence")
    with path.open("xb") as f:
        f.write(data)
        f.flush()
        os.fsync(f.fileno())

def state_header(path: Path) -> dict:
    if path.is_symlink() or not path.is_file() or path.stat().st_size > 100_000_000:
        raise Refused("post-apply state missing or outside bounded regular-file limits")
    h = hashlib.sha256()
    with path.open("rb") as f:
        raw = f.read(100_000_001)
    if len(raw) > 100_000_000: raise Refused("post-apply state exceeds bound")
    try:
        obj = json.loads(raw.decode("utf-8"))
    except (UnicodeError, json.JSONDecodeError) as e:
        raise Refused("post-apply state header is not valid Terraform JSON") from e
    if type(obj) is not dict or type(obj.get("lineage")) is not str or not obj["lineage"] \
            or type(obj.get("serial")) is not int or obj["serial"] < 0 or type(obj.get("version")) is not int:
        raise Refused("post-apply Terraform state header is malformed")
    h.update(raw)
    return {"state_sha256": h.hexdigest(), "lineage": obj["lineage"], "serial": obj["serial"],
            "state_version": obj["version"], "bytes": len(raw)}

def uncertain_state_diagnostic(path: Path) -> dict:
    """Read-only post-failure observation; never upgrades the apply outcome."""
    if path.is_symlink(): return {"status":"UNCERTAIN_STATE_PATH_SYMLINK"}
    if not path.exists(): return {"status":"UNCERTAIN_STATE_ABSENT_AFTER_APPLY"}
    try:
        return {"status":"UNCERTAIN_STATE_PRESENT_AFTER_APPLY", **state_header(path)}
    except (OSError, Refused, ValueError, TypeError) as exc:
        return {"status":"UNCERTAIN_STATE_MALFORMED_AFTER_APPLY","error_class":type(exc).__name__}

def preserve_uncertain_failure(evidence: Path, state: Path, primary: str) -> str:
    """Best-effort evidence; never let a secondary write mask apply uncertainty."""
    secondary=[]
    try: write_new(evidence/"apply-status-01-result.txt",(primary+"\n").encode("ascii"))
    except Exception: secondary.append("apply-status receipt write failed")
    try:
        diagnostic=uncertain_state_diagnostic(state)
        write_new(evidence/"post-apply-state-diagnostic.json",json.dumps(diagnostic,sort_keys=True,separators=(",",":" )).encode("utf-8"))
    except Exception: secondary.append("post-apply state diagnostic write failed")
    return primary + ("; secondary evidence error: " + "; ".join(secondary) if secondary else "")

def apply_argv(terraform: Path, tf_root: Path, state: Path, plan: Path) -> list[str]:
    return [str(terraform), f"-chdir={tf_root}", "apply", f"-state={state}", "-input=false",
            "-no-color", "-parallelism=1", str(plan)]

def execute(args, source_bound=None, capture=None, clock=time.monotonic, module_loader=load_module):
    """Execute only after explicit future dispatch; injectable seams are for fakes."""
    operation_start=clock()
    supervisor_deadline=getattr(args,"supervisor_deadline",None)
    if type(supervisor_deadline) not in (int,float) or not math.isfinite(supervisor_deadline) \
            or supervisor_deadline <= operation_start or supervisor_deadline > operation_start+600:
        raise Refused("an active external owner supervisor must provide a deadline within 600 seconds")
    hard_deadline=supervisor_deadline
    approval_deadline=operation_start+570
    def budget_check(reserve=0):
        if clock()+reserve >= min(hard_deadline,approval_deadline):
            raise Refused("preflight or local operation consumed the approved outer runtime")
    operator_root = Path(args.operator_root)
    plan_root = Path(args.plan_root)
    approval_path = Path(args.approval)
    evidence = Path(args.evidence)
    if not all(p.is_absolute() for p in (operator_root, plan_root, approval_path, evidence)):
        raise Refused("all roots and artifact paths must be absolute")
    # Load source-bound helpers from the operator commit, not the plan commit.
    bootstrap_guard = module_loader("first_use_apply_guard", operator_root / "scripts" / "phase12" / "first_use_apply_guard.py")
    approval = bootstrap_guard.strict_json(approval_path, 65536)
    if type(approval.get("max_runtime_seconds")) is not int or not 1 <= approval["max_runtime_seconds"] <= 570:
        raise Refused("approved runtime must be from 1 through 570 seconds")
    approval_deadline=operation_start+approval["max_runtime_seconds"]
    if bootstrap_guard.sha(approval_path,65536) != args.approval_sha256:
        raise Refused("independently confirmed apply approval hash mismatch")
    if approval.get("apply_evidence_path") != str(evidence): raise Refused("evidence path differs from approval")
    if source_bound is None:
        plan_adapter = module_loader("windows_plan_adapter", operator_root / "scripts" / "phase12" / "windows-plan.py")
        source_bound = plan_adapter._bound_source
    budget_check(20)
    plan_sha, plan_tree, plan_helpers = source_bound(plan_root, PLAN_SOURCE_SHA, PLAN_TREE_SHA)
    op_sha, op_tree, op_helpers = source_bound(operator_root, approval.get("operator_source_sha", ""), approval.get("operator_tree_sha", ""))
    budget_check(20)
    if (plan_sha,plan_tree) != (PLAN_SOURCE_SHA,PLAN_TREE_SHA): raise Refused("original plan source checkout identity mismatch")
    guard_path = op_helpers["approval.py"].parent / "first_use_apply_guard.py"
    if bootstrap_guard.sha(guard_path) != approval.get("operator_helper_sha256"):
        raise Refused("candidate apply guard differs from approved operator helper hash")
    guard = module_loader("approved_first_use_apply_guard", guard_path)
    plan_adapter = module_loader("approved_windows_plan_adapter", op_helpers["approval.py"].parent / "windows-plan.py")
    if capture is None: capture = plan_adapter._capture
    tf_root = plan_root / "infra" / "terraform" / "phase12-local-20261118"
    tfvars = Path(args.tfvars); backend = Path(args.backend); plan = Path(args.plan)
    receipt = Path(args.receipt); plan_json = Path(args.plan_json); review = Path(args.plan_review); manifest = Path(args.manifest)
    namecheck = Path(args.namecheck_manifest); collision_receipt = Path(args.collision_receipt)
    lock = plan_helpers["lock"]
    terraform = Path(plan_adapter.BINARIES["terraform"][0]); aws = Path(plan_adapter.BINARIES["aws"][0])
    tf_data = Path(args.tf_data_dir)
    plan_adapter._check_path_chain(tf_root)
    if not tf_data.is_absolute(): raise Refused("TF_DATA_DIR must be absolute")
    for artifact in (tfvars,backend,plan,receipt,plan_json,review,manifest,namecheck,collision_receipt,terraform,aws,tf_data):
        plan_adapter._check_path_chain(artifact)
    profile, region = args.profile, args.region
    # Guard-only validation before any external call.
    guard.validate(approval_path=approval_path, backend_path=backend, plan_path=plan, receipt_path=receipt,
        plan_json_path=plan_json, review_path=review, manifest_path=manifest, namecheck_manifest_path=args.namecheck_manifest,
        collision_path=args.collision_receipt,
        state_path=args.state_path, tf_data_dir=tf_data, tf_root=tf_root,
        account=args.account, region=region, profile=profile, operator_source_sha=op_sha,
        operator_tree_sha=op_tree, operator_helper_sha256=bootstrap_guard.sha(guard_path), lock_path=lock,
        tfvars_path=tfvars, config_sha256=plan_adapter._configuration_hash(tf_root),
        terraform_path=terraform, aws_cli_path=aws)
    budget_check(20)
    # The receipt must come from separately approved, bounded exact-name reads;
    # the validator enforces schema, freshness, and empty results.
    if not evidence.parent.is_dir() or evidence.exists() or evidence.is_symlink():
        raise Refused("new apply evidence directory needs an existing parent and must be absent")
    # First and only AWS call allowed by this candidate: identity attestation.
    evidence.mkdir(mode=0o700)
    env = plan_adapter._windows_env(profile,region,str(tf_data))
    deadline = min(hard_deadline,approval_deadline)
    identity_path, identity_err = evidence / "aws-identity.json", evidence / "aws-identity.stderr"
    sts = [str(aws),"sts","get-caller-identity","--query","{Account:Account,Arn:Arn}","--output","json",
           "--no-cli-pager","--no-cli-auto-prompt","--no-paginate"]
    budget_check(20)
    code,_ = capture(sts,env,identity_path,identity_err,min(20,max(1,int(deadline-clock()-15))),deadline-15,65536)
    budget_check(15)
    if code: raise Refused("fresh STS identity check failed; apply not started")
    identity = guard.strict_json(identity_path,65536)
    if identity != {"Account":args.account,"Arn":approval["principal_arn"]}:
        raise Refused("live STS account/principal differs from exact apply approval")
    # Immediately recheck every binding and the absent-state precondition.
    plan_source_again,plan_tree_again,_ = source_bound(plan_root,PLAN_SOURCE_SHA,PLAN_TREE_SHA)
    operator_source_again,operator_tree_again,op_helpers_again = source_bound(
        operator_root,approval["operator_source_sha"],approval["operator_tree_sha"])
    if ((plan_source_again,plan_tree_again)!=(plan_sha,plan_tree)
            or (operator_source_again,operator_tree_again)!=(op_sha,op_tree)
            or bootstrap_guard.sha(approval_path,65536)!=args.approval_sha256
            or bootstrap_guard.sha(op_helpers_again["approval.py"].parent/"first_use_apply_guard.py")!=approval["operator_helper_sha256"]):
        raise Refused("source or approval identity changed after STS and before apply")
    guard.validate(approval_path=approval_path, backend_path=backend, plan_path=plan, receipt_path=receipt,
        plan_json_path=plan_json, review_path=review, manifest_path=manifest, namecheck_manifest_path=args.namecheck_manifest,
        collision_path=args.collision_receipt,
        state_path=args.state_path, tf_data_dir=tf_data, tf_root=tf_root,
        account=args.account, region=region, profile=profile, operator_source_sha=op_sha,
        operator_tree_sha=op_tree, operator_helper_sha256=bootstrap_guard.sha(guard_path), lock_path=lock,
        tfvars_path=tfvars, config_sha256=plan_adapter._configuration_hash(tf_root),
        terraform_path=terraform, aws_cli_path=aws)
    budget_check(int(approval["max_stabilization_seconds"])+1)
    state = Path(args.state_path)
    plan_adapter._check_path_chain(state)
    # The operation is exactly the saved plan; there is no init, refresh, plan,
    # workspace switch, apply-all, image publication, smoke, or cleanup command.
    argv = apply_argv(terraform,tf_root,state,plan)
    write_new(evidence / "apply-status-00-pending.txt",b"PENDING_OR_UNCERTAIN\n")
    remaining = int(min(deadline,hard_deadline)-clock()-int(approval["max_stabilization_seconds"]))
    if remaining <= 0: raise Refused("approved deadline leaves no time for bounded apply")
    try:
        code,_ = capture(argv,env,evidence/"terraform-apply.stdout.log",evidence/"terraform-apply.stderr.log",
                         min(570,remaining),deadline-int(approval["max_stabilization_seconds"]),10_000_000)
    except Exception as exc:
        message=preserve_uncertain_failure(evidence,state,"FAILED_OR_UNCERTAIN runner_exception="+type(exc).__name__)
        raise Refused("apply outcome uncertain; preserve evidence and do not retry; "+message) from exc
    if code != 0:
        message=preserve_uncertain_failure(evidence,state,f"FAILED_OR_UNCERTAIN exit={code}")
        raise Refused("apply failed or uncertain; preserve evidence and do not retry; "+message)
    write_new(evidence/"apply-status-01-result.txt",b"APPLY_EXIT_ZERO_POSTCHECK_PENDING\n")
    # Post-apply projection contains no resource values or full state body.
    header = state_header(state)
    metadata = tf_data / "terraform.tfstate"
    root_metadata = tf_root / ".terraform" / "terraform.tfstate"
    if metadata.exists() or metadata.is_symlink() or root_metadata.exists() or root_metadata.is_symlink():
        raise Refused("unexpected Terraform backend metadata appeared after implicit-local apply")
    projection = {"status":"POST_APPLY_STATE_VERIFIED","state_path":str(state),**header,
                  "workspace":"default","backend_type":"local","backend_metadata_sha256":"ABSENT",
                  "plan_sha256":guard.PLAN_SHA256,"source_sha":PLAN_SOURCE_SHA,"operator_source_sha":op_sha,
                  "verified_at":datetime.now(timezone.utc).isoformat()}
    write_new(evidence/"post-apply-state-header.json",json.dumps(projection,sort_keys=True,separators=(",",":" )).encode("utf-8"))
    if clock() >= min(hard_deadline,approval_deadline): raise Refused("approved runtime expired during post-apply state verification")
    write_new(evidence/"apply-status-02-postcheck.txt",b"SUCCEEDED_POST_STATE_VERIFIED\n")
    return {"status":"APPLIED_EXACT_SAVED_PLAN","plan_sha256":guard.PLAN_SHA256,"evidence":str(evidence),"post_apply_state":header}

def main(argv=None):
    p=argparse.ArgumentParser(description="Candidate: one independently approved bounded first-use saved-plan apply on Windows.")
    for name in ("operator-root","plan-root","approval","approval-sha256","evidence","plan","receipt","plan-json","plan-review","manifest","namecheck-manifest","backend","tfvars","tf-data-dir","state-path","profile","region","account","collision-receipt"):
        p.add_argument("--"+name,required=True)
    p.add_argument("--supervisor-deadline",type=float,required=True,
                   help="absolute time.monotonic deadline supplied and enforced by the existing external owner supervisor (<=600s)")
    a=p.parse_args(argv)
    try:
        result=execute(a)
        print(json.dumps(result,sort_keys=True,separators=(",",":")))
        return 0
    except (Refused,OSError,ValueError,KeyError,TypeError,subprocess.SubprocessError) as e:
        print(f"REFUSED: {e}",file=sys.stderr)
        return 2
if __name__ == "__main__": raise SystemExit(main())
