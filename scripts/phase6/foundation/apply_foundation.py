#!/usr/bin/env python3
"""Offline historical audit and fail-closed, approval-bound foundation apply entrypoint."""
from __future__ import annotations
import argparse
import hashlib
import json
import os
from pathlib import Path, PurePosixPath
import re
import subprocess
import sys
from datetime import datetime, timezone

ACCOUNT = "001531385091"
PROFILE = "scholarchain-readiness"
REGION = "us-east-2"
AZ = "us-east-2a"
HISTORICAL_PLAN_SHA256 = "8e837fed5012832fda4969004dd0e6dfc19f745921bf0eb270d0ab48cfaf3f9c"
BINDING_REL = "infra/terraform/phase6-ohio-candidate-20261112/foundation-plan-binding-20261112-current.json"
MODULE_REL = "infra/terraform/phase6-ohio-candidate-20261112"
SCRIPT_REL = "scripts/phase6/foundation/apply_foundation.py"
SCOPE = "phase6-ohio-foundation-22-create-no-change-no-destroy-enable_cluster_false"
CONFIG_PATHS = (
    "infra/terraform/phase6-ohio-candidate-20261112/.terraform.lock.hcl",
    "infra/terraform/phase6-ohio-candidate-20261112/main.tf",
    "infra/terraform/phase6-ohio-candidate-20261112/variables.tf",
    "infra/terraform/phase6-ohio-candidate-20261112/outputs.tf",
    "infra/terraform/phase6-ohio-candidate-20261112/versions.tf",
    "infra/terraform/phase6-ohio-candidate-20261112/ohio-readiness-20261112.tfvars",
    "infra/terraform/phase6-ohio-candidate-20261112/terraform-aws-login.config",
    "scripts/phase6/emr/ohio-candidate-20261112/bootstrap.sh",
    "scripts/phase6/emr/ohio-candidate-20261112/verify_publication.py",
    "scripts/phase6/emr/ohio-candidate-20261112/build_hdfs_stage_manifest.py",
    "scripts/phase6/emr/ohio-candidate-20261112/stage_hdfs_bundle.py",
    "scripts/phase6/emr/ohio-candidate-20261112/export_hdfs_evidence.py",
    "scripts/phase6/emr/ohio-candidate-20261112/submit_yarn_smoke_with_evidence.sh",
    "scripts/phase6/emr/ohio-candidate-20261112/test_hdfs_exporter_contract.py",
)
MODULE_FILES = frozenset({
    f"{MODULE_REL}/.terraform.lock.hcl", f"{MODULE_REL}/main.tf", f"{MODULE_REL}/variables.tf",
    f"{MODULE_REL}/outputs.tf", f"{MODULE_REL}/versions.tf", f"{MODULE_REL}/ohio-readiness-20261112.tfvars",
    f"{MODULE_REL}/terraform-aws-login.config",
})
EXPECTED = frozenset({
    "aws_vpc.run", "aws_internet_gateway.run", "aws_subnet.public", "aws_route_table.public",
    "aws_route_table_association.public", "aws_vpc_endpoint.s3", "aws_s3_bucket.run",
    "aws_s3_bucket_versioning.run", "aws_s3_bucket_public_access_block.run",
    "aws_s3_bucket_server_side_encryption_configuration.run", "aws_iam_role.emr_service",
    "aws_iam_role_policy_attachment.emr_service_official", "aws_iam_role_policy.emr_service",
    "aws_iam_role.ec2", "aws_iam_instance_profile.ec2", "aws_iam_role_policy.ec2_run_scoped",
    "aws_security_group.emr_primary", "aws_security_group.emr_core", "aws_security_group_rule.emr_primary_self",
    "aws_security_group_rule.emr_primary_from_core", "aws_security_group_rule.emr_core_self",
    "aws_security_group_rule.emr_core_from_primary",
})

class Refusal(RuntimeError): pass
class ProcessRefusal(Refusal):
    def __init__(self, message: str, process): super().__init__(message); self.process = process

def utcnow() -> str: return datetime.now(timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z")
def digest(data: bytes) -> str: return hashlib.sha256(data).hexdigest()
def sha256(path: Path) -> str: return digest(path.read_bytes())
def canonical_json_hash(value: dict) -> str:
    return digest(json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode("utf-8"))
def inside(path: Path, root: Path) -> bool:
    try: path.resolve().relative_to(root.resolve()); return True
    except ValueError: return False

def load_json(path: Path) -> dict:
    try: return json.loads(path.read_text(encoding="utf-8-sig"))
    except Exception as e: raise Refusal(f"invalid JSON {path}: {e}") from e

def run(args: list[str], *, cwd: Path, timeout: int = 60, env: dict | None = None) -> subprocess.CompletedProcess[str]:
    return subprocess.run(args, cwd=cwd, text=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                          timeout=timeout, check=False, env=env if env is not None else os.environ.copy())

def git(root: Path, *args: str, binary: bool = False):
    p = subprocess.run(["git", "-C", str(root), *args], cwd=root, stdout=subprocess.PIPE, stderr=subprocess.PIPE, check=False)
    if p.returncode: raise Refusal(f"git command failed ({p.returncode}): {p.stderr.decode(errors='replace').strip()}")
    return p.stdout if binary else p.stdout.decode("utf-8").strip()

def require_clean_checkout(root: Path) -> None:
    status = git(root, "status", "--porcelain=v1", "--untracked-files=all", "--ignored=matching")
    if status: raise Refusal("approved source checkout is not clean (including ignored/untracked files)")

def derive_show_from_plan(terraform: str, plan: Path, module: Path, cwd: Path, env: dict) -> dict:
    p = run([terraform, f"-chdir={module}", "show", "-json", str(plan)], cwd=cwd, timeout=60, env=env)
    if p.returncode: raise ProcessRefusal(f"terraform show failed ({p.returncode}): {p.stderr.strip()}", p)
    try: return json.loads(p.stdout)
    except Exception as e: raise Refusal(f"terraform show returned invalid JSON: {e}") from e

def validate_plan_view(view: dict) -> dict:
    changes = view.get("resource_changes")
    if not isinstance(changes, list): raise Refusal("terraform show output lacks resource_changes")
    created: set[str] = set(); counts = {"create": 0, "update": 0, "delete": 0, "other": 0}
    for rc in changes:
        addr = rc.get("address", ""); actions = (rc.get("change") or {}).get("actions", [])
        if "aws_emr_cluster." in addr or "terraform_data.publication_gate" in addr:
            raise Refusal(f"forbidden planned resource: {addr}")
        if rc.get("mode") == "data":
            if addr != "data.aws_availability_zones.available" or actions not in (["read"], ["no-op"]):
                raise Refusal(f"unexpected data-source action: {addr} {actions}")
            continue
        if actions == ["create"]: created.add(addr); counts["create"] += 1
        elif actions == ["update"]: counts["update"] += 1
        elif actions == ["delete"]: counts["delete"] += 1
        elif actions == ["no-op"]: continue
        else: counts["other"] += 1
    if counts != {"create": 22, "update": 0, "delete": 0, "other": 0}:
        raise Refusal(f"resource action counts differ: {counts}")
    if created != EXPECTED: raise Refusal(f"create address allowlist mismatch: missing={sorted(EXPECTED-created)} extra={sorted(created-EXPECTED)}")
    planned = (view.get("planned_values") or {}).get("root_module", {}).get("resources", [])
    for r in planned:
        if r.get("mode") == "data" and r.get("address") != "data.aws_availability_zones.available":
            raise Refusal(f"unexpected planned data source: {r.get('address')}")
    by_addr = {r.get("address"): r for r in planned if r.get("mode", "managed") == "managed"}
    if set(by_addr) != EXPECTED: raise Refusal("planned values contain unexpected or missing resources")
    cfg = view.get("configuration", {})
    variables = view.get("variables", {})
    expected_vars = {"region": REGION, "availability_zone": AZ, "enable_cluster": False}
    for k, v in expected_vars.items():
        if (variables.get(k) or {}).get("value") != v: raise Refusal(f"plan variable {k} mismatch/missing")
    provider = cfg.get("provider_config", {}).get("aws", {}).get("expressions", {})
    if cfg.get("provider_config", {}).get("aws", {}).get("version_constraint") != "5.100.0":
        raise Refusal("plan AWS provider version constraint mismatch")
    if provider.get("profile", {}).get("constant_value") != PROFILE: raise Refusal("plan provider profile mismatch")
    if provider.get("allowed_account_ids", {}).get("constant_value") != [ACCOUNT]: raise Refusal("plan allowed_account_ids mismatch")
    if provider.get("region", {}).get("references") != ["var.region"]: raise Refusal("plan provider region is not bound to region variable")
    if (by_addr["aws_s3_bucket_versioning.run"].get("values", {}).get("versioning_configuration") or [{}])[0].get("status") != "Enabled":
        raise Refusal("S3 bucket versioning is not Enabled")
    configured = cfg.get("root_module", {}).get("resources", [])
    active_provisioners = []
    for resource in configured:
        prov = resource.get("provisioners", [])
        if prov and any(r.get("address") == resource.get("address") or
                        r.get("address", "").startswith(resource.get("address", "") + "[") for r in planned):
            active_provisioners.append(resource.get("address"))
    if active_provisioners: raise Refusal(f"active provisioners are not allowed: {active_provisioners}")
    return {"actions": counts, "addresses": sorted(created), "variables": expected_vars,
            "account": ACCOUNT, "profile": PROFILE, "region": REGION, "availabilityZone": AZ}

def offline_source_validation(root: Path) -> dict:
    """Validate local candidate binding/configuration; no plan binary or external commands required."""
    binding = load_json(root / BINDING_REL)
    expected = {"planSha256": HISTORICAL_PLAN_SHA256, "region": REGION, "availabilityZone": AZ,
                "enableCluster": False, "terraformAwsProfile": PROFILE,
                "planResourceActions": "22 create, 0 update, 0 delete", "noApply": True,
                "noRemoteState": True, "noCloudMutations": True}
    for key, value in expected.items():
        if binding.get(key) != value: raise Refusal(f"offline binding field {key} mismatch")
    configuration_hashes = binding.get("configurationSha256")
    if not isinstance(configuration_hashes, dict):
        raise Refusal("offline configurationSha256 must be an object")
    if set(configuration_hashes) != set(CONFIG_PATHS):
        raise Refusal("offline configurationSha256 path set differs from exact allowlist")
    for rel, expected in configuration_hashes.items():
        if not isinstance(expected, str) or re.fullmatch(r"[0-9a-f]{64}", expected) is None:
            raise Refusal(f"offline configuration hash must be 64 lowercase hexadecimal characters: {rel}")
        p = root / rel
        if not p.is_file() or sha256(p) != expected: raise Refusal(f"historical config hash mismatch: {rel}")
    return {"historicalPlanReferenceSha256": HISTORICAL_PLAN_SHA256,
            "configurationFilesValidated": len(configuration_hashes),
            "status": "OFFLINE_SOURCE_VALIDATED", "planBinaryRequired": False}

def find_root() -> Path:
    p = Path(__file__).resolve()
    for candidate in (p.parent, *p.parents):
        if (candidate / ".git").exists() and (candidate / BINDING_REL).exists(): return candidate
    raise Refusal("could not locate repository root")

def validate_approval_record(a: dict, source: str, script_hash: str) -> None:
    if a.get("humanApproved") is not True or a.get("scope") != SCOPE: raise Refusal("explicit approval does not match exact foundation scope")
    if a.get("approvedSourceCommit") != source: raise Refusal("source HEAD differs from approvedSourceCommit")
    if a.get("scriptSha256") != script_hash: raise Refusal("approved script hash mismatch")
    for k, v in {"account": ACCOUNT, "profile": PROFILE, "region": REGION, "availabilityZone": AZ,
                  "moduleRelativePath": MODULE_REL}.items():
        if a.get(k) != v: raise Refusal(f"approval field {k} mismatch")
    if set(a.get("configurationSha256", {})) != set(CONFIG_PATHS): raise Refusal("approval config allowlist differs")

def validate_plan_artifact(plan_hash: str, approval: dict) -> None:
    if approval.get("planSha256") != plan_hash: raise Refusal("external plan hash differs from approved replacement plan hash")
    if approval.get("historicalPlanSha256") == plan_hash or plan_hash == HISTORICAL_PLAN_SHA256:
        raise Refusal("historical pre-commit plan is not a replacement apply artifact")

def require_execution_confirmation(flag: bool, env: dict) -> None:
    if not flag or env.get("SCHOLARCHAIN_HUMAN_APPROVED") != "YES":
        raise Refusal("both --human-approved and SCHOLARCHAIN_HUMAN_APPROVED=YES are required")

def source_status(root: Path) -> str:
    return git(root, "status", "--porcelain=v1", "--untracked-files=all", "--ignored=matching")

def ensure_clean_after(root: Path) -> str:
    status = source_status(root)
    if status: raise Refusal("approved source checkout became dirty during external execution")
    return "clean"

def committed_bytes(root: Path, commit: str, rel: str) -> bytes:
    return git(root, "show", f"{commit}:{rel}", binary=True)

def verify_committed_bindings(root: Path, source: str, approval: dict) -> tuple[dict[str, bytes], str]:
    if not source or len(source) != 40 or any(c not in "0123456789abcdef" for c in source): raise Refusal("approved source commit must be a full lowercase Git SHA")
    current_script = Path(__file__).resolve().read_bytes()
    script_blob = committed_bytes(root, source, SCRIPT_REL)
    if digest(script_blob) != digest(current_script): raise Refusal("running script bytes differ from approved committed Git blob")
    if approval.get("scriptSha256") != digest(script_blob): raise Refusal("approval scriptSha256 does not match Git blob")
    result = {}
    for rel in CONFIG_PATHS:
        blob = committed_bytes(root, source, rel)
        if digest(blob) != approval["configurationSha256"].get(rel): raise Refusal(f"committed config blob hash mismatch: {rel}")
        result[rel] = blob
    if set(result) != set(CONFIG_PATHS): raise Refusal("committed configuration binding differs from exact historical allowlist")
    return result, digest(script_blob)

def module_blobs(blobs: dict[str, bytes]) -> dict[str, bytes]:
    if set(blobs) != set(CONFIG_PATHS):
        raise Refusal("committed configuration blob map differs from exact historical allowlist")
    selected = {rel: blob for rel, blob in blobs.items() if rel in MODULE_FILES}
    if set(selected) != set(MODULE_FILES):
        raise Refusal("committed module blob map differs from exact seven-file execution allowlist")
    return selected

def materialize_module(run_dir: Path, blobs: dict[str, bytes]) -> Path:
    if run_dir.exists() and any(run_dir.iterdir()): raise Refusal("external run directory must be empty; keep plan/approval in a sibling directory")
    run_dir.mkdir(parents=True, exist_ok=True)
    root = run_dir / "source"
    if root.exists(): raise Refusal("external materialization path already exists")
    execution_blobs = module_blobs(blobs)
    for rel, blob in execution_blobs.items():
        p = root.joinpath(*PurePosixPath(rel).parts)
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_bytes(blob)
    module = root.joinpath(*PurePosixPath(MODULE_REL).parts)
    reject_module_extras(root, execution_blobs)
    return module

def reject_module_extras(source_root: Path, blobs: dict[str, bytes]) -> None:
    if set(blobs) == set(CONFIG_PATHS):
        blobs = module_blobs(blobs)
    if set(blobs) != set(MODULE_FILES):
        raise Refusal("external module allowlist must contain exactly seven approved module files")
    expected = {source_root.joinpath(*PurePosixPath(r).parts).resolve() for r in blobs}
    found = set()
    for p in source_root.rglob("*"):
        if p.is_symlink(): raise Refusal(f"symlink forbidden in external materialization: {p}")
        if p.is_file(): found.add(p.resolve())
    if found != expected: raise Refusal("external materialization contains files outside exact approved blob allowlist")
    mod = source_root.joinpath(*PurePosixPath(MODULE_REL).parts)
    if {p.name for p in mod.glob("*.tf")} != {"main.tf", "variables.tf", "outputs.tf", "versions.tf"}:
        raise Refusal("module Terraform file set mismatch")
    if list(mod.glob("*.auto.tfvars")) or list(mod.glob("terraform.tfvars")):
        raise Refusal("automatic/unapproved Terraform variable override found")
    for tf in mod.glob("*.tf"):
        source = tf.read_text(encoding="utf-8-sig")
        if re.search(r"\bbackend\s+\"|\bcloud\s*\{", source):
            raise Refusal("remote Terraform backend/cloud configuration is not allowed")

def verify_external_module(run_dir: Path, module: Path, blobs: dict[str, bytes]) -> Path:
    source_root = run_dir / "source"
    if source_root.is_symlink(): raise Refusal("external source root must not be a symlink")
    expected_module = source_root.joinpath(*PurePosixPath(MODULE_REL).parts).resolve()
    if module.resolve() != expected_module: raise Refusal("external module path differs from approved run-root layout")
    if not module.is_dir(): raise Refusal("approved external module directory is missing")
    execution_blobs = module_blobs(blobs)
    reject_module_extras(source_root, execution_blobs)
    for rel, blob in execution_blobs.items():
        p = source_root.joinpath(*PurePosixPath(rel).parts)
        if not p.is_file() or p.read_bytes() != blob: raise Refusal(f"external module blob mismatch: {rel}")
    return source_root

def verified_tool(approval: dict, path_key: str, hash_key: str) -> str:
    raw = Path(approval.get(path_key, ""))
    if not raw.is_absolute() or raw.is_symlink() or not raw.is_file(): raise Refusal(f"approved executable path invalid: {path_key}")
    if sha256(raw) != approval.get(hash_key): raise Refusal(f"approved executable hash mismatch: {path_key}")
    return str(raw.resolve())

def controlled_environment(tf_data: Path) -> dict[str, str]:
    safe_keys = ("PATH", "SYSTEMROOT", "WINDIR", "TEMP", "TMP", "USERPROFILE", "APPDATA", "LOCALAPPDATA", "HOME", "PROGRAMDATA")
    env = {k: os.environ[k] for k in safe_keys if k in os.environ}
    env.update({"AWS_PROFILE": PROFILE, "AWS_REGION": REGION, "AWS_DEFAULT_REGION": REGION,
                "AWS_PAGER": "", "AWS_EC2_METADATA_DISABLED": "true",
                "TF_DATA_DIR": str(tf_data), "TF_IN_AUTOMATION": "1"})
    return env

def require_external(path: Path, root: Path) -> None:
    if inside(path, root): raise Refusal(f"execution input/output must be outside approved source: {path}")

def metadata(status: str, start: str, root: Path, source: str | None = None, plan_hash: str | None = None,
             script_hash: str | None = None, config_hashes: dict | None = None, **extra) -> dict:
    return {"status": status, "startedAtUtc": start, "endedAtUtc": utcnow(), "sourceCommit": source,
            "planSha256": plan_hash, "scriptSha256": script_hash, "configurationSha256": config_hashes or {},
            "command": sys.argv, "repository": str(root), **extra}

def write_json(path: Path, value: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True); path.write_text(json.dumps(value, indent=2)+"\n", encoding="utf-8")

def execute(root: Path, a: argparse.Namespace, start: str) -> int:
    plan_path = Path(a.plan).resolve(); approval_path = Path(a.approval).resolve(); run_dir = Path(a.run_dir).resolve()
    for p in (plan_path, approval_path, run_dir): require_external(p, root)
    approval = load_json(approval_path)
    require_execution_confirmation(a.human_approved, os.environ)
    source = git(root, "rev-parse", "HEAD")
    validate_approval_record(approval, source, approval.get("scriptSha256", ""))
    if not approval.get("approvedSourceCommit"): raise Refusal("explicit approved source commit is required")
    require_clean_checkout(root)
    blobs, script_hash = verify_committed_bindings(root, source, approval)
    plan_hash = sha256(plan_path)
    validate_plan_artifact(plan_hash, approval)
    approved_run = Path(approval.get("runDirectory", "")).resolve()
    if approved_run != run_dir: raise Refusal("external runDirectory differs from exact approved path")
    module = Path(approval.get("modulePath", "")).resolve()
    source_root = verify_external_module(run_dir, module, blobs)
    tf_data_raw = Path(approval.get("tfDataDir", ""))
    if tf_data_raw.is_symlink(): raise Refusal("TF_DATA_DIR must not be a symlink")
    tf_data = tf_data_raw.resolve()
    if not tf_data.is_dir() or not inside(tf_data, run_dir) or inside(tf_data, source_root):
        raise Refusal("approved TF_DATA_DIR must exist under external run directory and outside the source module")
    env = controlled_environment(tf_data)
    terraform = verified_tool(approval, "terraformExecutable", "terraformExecutableSha256")
    aws = verified_tool(approval, "awsExecutable", "awsExecutableSha256")
    evidence = Path(a.evidence_dir).resolve(); require_external(evidence, root)
    if inside(evidence, run_dir): raise Refusal("evidence directory must be a sibling external location, not inside the run module")
    try:
        if evidence.exists(): raise Refusal("evidence directory already exists")
        evidence.mkdir(parents=True)
        # The actual plan view is created by Terraform from the exact external plan. Never accept supplied JSON.
        view = derive_show_from_plan(terraform, plan_path, module, run_dir, env)
        view_hash = canonical_json_hash(view)
        if approval.get("canonicalPlanJsonSha256") != view_hash: raise Refusal("terraform show canonical JSON hash differs from exact human approval")
        validation = validate_plan_view(view)
        (evidence / "terraform-show.json").write_text(json.dumps(view, indent=2)+"\n", encoding="utf-8")
        write_json(evidence / "preflight.json", {**metadata("PREFLIGHT_PASSED", start, root, source, plan_hash, script_hash, approval["configurationSha256"]),
            "canonicalPlanJsonSha256": view_hash, "planValidation": validation, "modulePath": str(module), "stateDirectory": str(module), "tfDataDir": str(tf_data)})
        ver = run([terraform, "version", "-json"], cwd=run_dir, timeout=30, env=env)
        if ver.returncode: return finish_process_failure(evidence, "TERRAFORM_VERSION_FAILED", ver, start, root, source, plan_hash, script_hash, approval["configurationSha256"])
        if json.loads(ver.stdout).get("terraform_version") != approval.get("terraformVersion"):
            raise Refusal("Terraform version differs from exact approval")
        # Identity query is explicit, and the only AWS call in an authorized future execution.
        sts = run([aws, "sts", "get-caller-identity", "--profile", PROFILE, "--region", REGION, "--no-cli-pager", "--output", "json"], cwd=run_dir, timeout=30, env=env)
        if sts.returncode: return finish_process_failure(evidence, "IDENTITY_CHECK_FAILED", sts, start, root, source, plan_hash, script_hash, approval["configurationSha256"])
        identity = json.loads(sts.stdout)
        if identity.get("Account") != ACCOUNT: raise Refusal("STS account mismatch")
        write_json(evidence / "identity.json", {"Account": identity.get("Account"), "Arn": identity.get("Arn"), "UserId": identity.get("UserId")})
        cmd = [terraform, f"-chdir={module}", "apply", "-input=false", "-no-color", str(plan_path)]
        print("FOUNDATION_APPLY_STARTED exact_approved_replacement_plan=true", flush=True)
        try: result = run(cmd, cwd=run_dir, timeout=a.timeout, env=env)
        except subprocess.TimeoutExpired as e:
            write_bytes(evidence / "terraform.stdout.txt", e.stdout); write_bytes(evidence / "terraform.stderr.txt", e.stderr)
            write_json(evidence / "result.json", {**metadata("FOUNDATION_APPLY_TIMEOUT", start, root, source, plan_hash, script_hash, approval["configurationSha256"]),
                "exitCode": 124, "partialResourcesPossible": True, "retryOrRecovery": False})
            print("FOUNDATION_APPLY_TIMEOUT partial_resources_possible=true; no retry or recovery", file=sys.stderr)
            return 124
        if result.returncode: return finish_process_failure(evidence, "FOUNDATION_APPLY_FAILED", result, start, root, source, plan_hash, script_hash, approval["configurationSha256"])
        write_bytes(evidence / "terraform.stdout.txt", result.stdout); write_bytes(evidence / "terraform.stderr.txt", result.stderr)
        write_json(evidence / "result.json", {**metadata("FOUNDATION_APPLY_SUCCEEDED", start, root, source, plan_hash, script_hash, approval["configurationSha256"]), "exitCode": 0})
        print("FOUNDATION_APPLY_SUCCEEDED; preserve external state and evidence", flush=True)
        return 0
    finally:
        # Never remove external state, run module, or partial resources automatically.
        post = "clean"
        post_error = None
        try: ensure_clean_after(root)
        except Refusal as e: post = str(e); post_error = e
        result_file = evidence / "result.json"
        if evidence.exists() and result_file.exists():
            try:
                rec = load_json(result_file); rec["sourceCheckoutPostcheck"] = post
                if post != "clean": rec["status"] = "SOURCE_CHECKOUT_DIRTY_AFTER_RUN"
                write_json(result_file, rec)
            except Exception: pass
        if post_error is not None: raise post_error

def write_bytes(path: Path, value) -> None:
    if isinstance(value, str): value = value.encode()
    path.write_bytes(value or b"")

def finish_process_failure(evidence: Path, status: str, p, start: str, root: Path, source: str,
                           plan_hash: str, script_hash: str, config_hashes: dict) -> int:
    write_bytes(evidence / "command.stdout.txt", p.stdout); write_bytes(evidence / "command.stderr.txt", p.stderr)
    write_json(evidence / "result.json", {**metadata(status, start, root, source, plan_hash, script_hash, config_hashes),
        "exitCode": p.returncode, "partialResourcesPossible": status == "FOUNDATION_APPLY_FAILED", "retryOrRecovery": False})
    return p.returncode or 1

def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--execute", action="store_true")
    ap.add_argument("--human-approved", action="store_true")
    ap.add_argument("--approval"); ap.add_argument("--plan"); ap.add_argument("--run-dir"); ap.add_argument("--evidence-dir")
    ap.add_argument("--timeout", type=int, default=1800)
    a = ap.parse_args(); start = utcnow(); root = Path.cwd().resolve()
    try:
        root = find_root()
        if a.execute:
            for v in (a.approval, a.plan, a.run_dir, a.evidence_dir):
                if not v: raise Refusal("execution requires --approval, --plan, --run-dir and --evidence-dir")
            if a.timeout <= 0: raise Refusal("timeout must be positive")
            return execute(root, a, start)
        print(json.dumps(offline_source_validation(root), indent=2))
        return 0
    except (Refusal, OSError, subprocess.TimeoutExpired, json.JSONDecodeError) as e:
        print(f"REFUSED: {e}", file=sys.stderr)
        # Preserve preflight refusal provenance only when the requested external parent exists.
        if a.execute and a.evidence_dir:
            ev = Path(a.evidence_dir).resolve()
            try:
                if not ev.exists() and not inside(ev, root):
                    ev.parent.mkdir(parents=True, exist_ok=True)
                    ev.mkdir(parents=True)
                    source = None; approval = {}; plan_hash = None
                    try: source = git(root, "rev-parse", "HEAD")
                    except Exception: pass
                    try: approval = load_json(Path(a.approval).resolve()) if a.approval else {}
                    except Exception: pass
                    try: plan_hash = sha256(Path(a.plan).resolve()) if a.plan else None
                    except Exception: pass
                    write_json(ev / "result.json", {**metadata("PREFLIGHT_REFUSED", start, root, source, plan_hash,
                        approval.get("scriptSha256"), approval.get("configurationSha256"), error=str(e))})
                    if isinstance(e, ProcessRefusal):
                        write_bytes(ev / "command.stdout.txt", e.process.stdout)
                        write_bytes(ev / "command.stderr.txt", e.process.stderr)
            except Exception: pass
        return 2

if __name__ == "__main__": raise SystemExit(main())
