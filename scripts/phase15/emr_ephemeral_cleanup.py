#!/usr/bin/env python3
"""Bounded, exact-three-resource EMR cleanup controller (candidate only).

This controller has no AWS API deletion path. It accepts only a saved native
Terraform plan whose resource_changes contain exactly three deletes.
"""
from __future__ import annotations

import argparse
import hashlib
import importlib.util
import json
import math
import os
from pathlib import Path
import re
import subprocess
import sys
import time
from datetime import datetime, timezone

class Refused(RuntimeError):
    pass

SCHEMA_REQUEST = "scholarchain.phase15.emr-ephemeral-cleanup-plan-request.v2"
SCHEMA_INVENTORY = "scholarchain.phase15.emr-ephemeral-cleanup-preinventory.v1"
SCHEMA_APPROVAL = "scholarchain.phase15.emr-ephemeral-cleanup-apply-approval.v1"
TARGETS = (
    ("aws_vpc_endpoint.interface[\"sts\"]", "aws_vpc_endpoint"),
    ("aws_cloudwatch_metric_alarm.emr_idle[0]", "aws_cloudwatch_metric_alarm"),
    ("aws_cloudwatch_metric_alarm.emr_unhealthy[0]", "aws_cloudwatch_metric_alarm"),
)
HEX64 = re.compile(r"^[0-9a-f]{64}$")
HEX40 = re.compile(r"^[0-9a-f]{40}$")
MAX_DOC = 50_000_000


def _no_duplicates(pairs):
    obj = {}
    for key, value in pairs:
        if key in obj:
            raise Refused("duplicate JSON key")
        obj[key] = value
    return obj


def _bad_constant(_):
    raise Refused("non-finite JSON number")


def load_json(path: Path, limit=MAX_DOC):
    if path.is_symlink() or not path.is_file() or path.stat().st_size > limit:
        raise Refused("required bounded regular JSON file unavailable")
    raw = path.read_bytes()
    try:
        value = json.loads(raw.decode("utf-8"), object_pairs_hook=_no_duplicates, parse_constant=_bad_constant)
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise Refused("invalid UTF-8 JSON") from exc
    if not isinstance(value, dict):
        raise Refused("JSON root must be an object")
    return value, raw


def sha256_file(path: Path, limit=1_000_000_000):
    if path.is_symlink() or not path.is_file() or path.stat().st_size > limit:
        raise Refused("required bounded regular file unavailable")
    h = hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(1024 * 1024), b""):
            h.update(chunk)
    return h.hexdigest()


def _hash(value, label):
    if not isinstance(value, str) or not HEX64.fullmatch(value):
        raise Refused(f"invalid {label} SHA-256")


def _utc(value, label):
    if not isinstance(value, str):
        raise Refused(f"invalid {label}")
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError as exc:
        raise Refused(f"invalid {label}") from exc
    if parsed.tzinfo is None:
        raise Refused(f"{label} must be timezone-aware")
    return parsed.astimezone(timezone.utc)


def validate_request(request):
    if request.get("schema") != SCHEMA_REQUEST or request.get("status") != "COORDINATOR_AUTHORIZED_EXACT_THREE_RESOURCE_PLAN_ONLY":
        raise Refused("request is not an authorized exact cleanup plan request")
    if not isinstance(request.get("requestId"), str) or not request["requestId"].strip():
        raise Refused("request ID missing")
    created, expiry = _utc(request.get("createdAt"), "createdAt"), _utc(request.get("expiresAt"), "expiresAt")
    if expiry <= created or (expiry - created).total_seconds() > 3600:
        raise Refused("request window is invalid or exceeds one hour")
    src = request.get("source", {})
    if not HEX40.fullmatch(str(src.get("commit", ""))) or not HEX40.fullmatch(str(src.get("tree", ""))):
        raise Refused("source commit/tree binding invalid")
    for name in ("configSha256", "providerLockSha256"):
        _hash(src.get(name), name)
    backend = request.get("backend", {})
    _hash(backend.get("sha256"), "backend state")
    if not isinstance(backend.get("key"), str) or not backend["key"] or not isinstance(backend.get("lineage"), str) or not backend["lineage"]:
        raise Refused("backend identity incomplete")
    if (not isinstance(backend.get("statePath"), str) or not Path(backend["statePath"]).is_absolute()
            or not isinstance(backend.get("receiptPath"), str) or not Path(backend["receiptPath"]).is_absolute()):
        raise Refused("absolute approved local backend state and receipt paths are required")
    _hash(backend.get("receiptSha256"), "backend receipt")
    if backend.get("backendMetadataSha256") != "ABSENT_IMPLICIT_LOCAL":
        raise Refused("only the approved implicit local backend metadata state is supported")
    if type(backend.get("serial")) is not int or backend["serial"] < 0:
        raise Refused("backend serial invalid")
    _hash(request.get("creationPreStateSha256"), "creation pre-state")
    if not isinstance(request.get("sourceRoot"), str) or not Path(request["sourceRoot"]).is_absolute():
        raise Refused("absolute cleanup source root required")
    if not isinstance(request.get("terraformRoot"), str) or not Path(request["terraformRoot"]).is_absolute():
        raise Refused("absolute Terraform root required")
    if not isinstance(request.get("tfDataDir"), str) or not Path(request["tfDataDir"]).is_absolute():
        raise Refused("absolute preinitialized TF_DATA_DIR required")
    _hash(request.get("tfvarsSha256"), "explicit tfvars")
    if not isinstance(request.get("tfvarsPath"), str) or not Path(request["tfvarsPath"]).is_absolute():
        raise Refused("absolute explicit tfvars path required")
    post_state = request.get("postState")
    if (not isinstance(post_state, dict) or set(post_state) != {"projectionPath", "receiptPath"}
            or any(not isinstance(post_state.get(k), str) or not Path(post_state[k]).is_absolute()
                   for k in ("projectionPath", "receiptPath"))):
        raise Refused("post-state requires only fresh projection and receipt paths")
    if request.get("accountId") != "001531385091" or request.get("region") != "us-east-2":
        raise Refused("account or region is outside the fixed Ohio scope")
    identity = request.get("expectedIdentity", {})
    if (identity.get("Account") != request["accountId"] or not isinstance(identity.get("Arn"), str)
            or not re.fullmatch(r"arn:aws:sts::001531385091:assumed-role/AccountFullAccessRole/[A-Za-z0-9+=,.@_-]{2,64}", identity["Arn"])):
        raise Refused("exact expected account and assumed-role session ARN are required")
    if not isinstance(request.get("profile"), str) or not request["profile"]:
        raise Refused("profile missing")
    stop = request.get("postStopReceipt", {})
    _hash(stop.get("sha256"), "post-STOP receipt")
    if stop.get("status") not in {"terminated", "terminated-with-errors", "terminated-with-cancellation-issues"} or stop.get("complete") is not True:
        raise Refused("complete terminal receipt from the maintained STOP producer required")
    if stop.get("state") not in {"TERMINATED", "TERMINATED_WITH_ERRORS", "TERMINATED_WITH_CANCELLATION_ISSUES"} or not isinstance(stop.get("clusterId"), str) or not stop["clusterId"].startswith("j-"):
        raise Refused("post-STOP terminal state or cluster ID invalid")
    scope = stop.get("approvedScope")
    if not isinstance(scope, dict) or scope.get("resourceAddress") != "aws_emr_cluster.main[0]" or scope.get("clusterId") != stop["clusterId"]:
        raise Refused("post-STOP receipt lacks the original approved creation binding")
    if scope.get("savedPlanSha256") != request.get("creationPlanSha256") or scope.get("stateSha256") != backend.get("sha256") or scope.get("stateLineage") != backend.get("lineage"):
        raise Refused("post-STOP receipt does not bind the original creation plan and state")
    _hash(scope.get("approvalSha256"), "creation approval")
    if not isinstance(scope.get("ownershipTags"), dict) or not scope.get("creationWindowUtc"):
        raise Refused("post-STOP ownership/creation binding incomplete")
    _hash(request.get("creationPlanSha256"), "creation plan")
    inv = request.get("preInventory", {})
    _hash(inv.get("sha256"), "pre-inventory")
    if not isinstance(inv.get("path"), str) or not isinstance(stop.get("path"), str):
        raise Refused("evidence paths missing")
    expected = [{"address": a, "type": t} for a, t in TARGETS]
    if request.get("targets") != expected:
        raise Refused("request target list must contain exactly the three fixed addresses/types")
    paths = request.get("plan", {})
    for key in ("path", "jsonPath", "receiptPath"):
        if not isinstance(paths.get(key), str) or not paths[key]:
            raise Refused("plan output paths incomplete")
    bounds = request.get("bounds", {})
    if bounds != {"operatorSeconds": 900, "totalSeconds": 960, "reserveSeconds": 60, "lock": True, "lockTimeoutSeconds": 5, "parallelism": 1}:
        raise Refused("cleanup execution bounds differ from the fixed reviewed limits")
    return request


def validate_pre_inventory(inventory, request):
    validate_request(request)
    if inventory.get("schema") != SCHEMA_INVENTORY or inventory.get("status") != "COMPLETE":
        raise Refused("complete safe pre-inventory required")
    if inventory.get("sourceCommit") != request["source"]["commit"]:
        raise Refused("pre-inventory source does not match request")
    captured_at = _utc(inventory.get("capturedAt"), "pre-inventory capture time")
    now = datetime.now(timezone.utc)
    if captured_at > now:
        raise Refused("pre-inventory capture time cannot be in the future")
    if inventory.get("accountId") != request["accountId"] or inventory.get("region") != request["region"]:
        raise Refused("pre-inventory account/region mismatch")
    state = inventory.get("state", {})
    for key in ("sha256", "lineage", "serial", "key"):
        if state.get(key) != request["backend"].get(key):
            raise Refused("pre-inventory state binding mismatch")
    rows = inventory.get("rows")
    if not isinstance(rows, list) or len(rows) != 3:
        raise Refused("pre-inventory must contain exactly three rows")
    projection = inventory.get("stateProjection")
    if not isinstance(projection, dict) or not isinstance(projection.get("path"), str):
        raise Refused("complete safe pre-state projection binding required")
    _hash(projection.get("sha256"), "safe pre-state projection")
    by_address = {r.get("address"): r for r in rows if isinstance(r, dict)}
    if len(by_address) != 3:
        raise Refused("duplicate or malformed pre-inventory rows")
    for address, typ in TARGETS:
        row = by_address.get(address)
        if not row or row.get("type") != typ or not isinstance(row.get("id"), str) or not row["id"]:
            raise Refused("pre-inventory target identity mismatch")
        attrs = row.get("attributes")
        if not isinstance(attrs, dict):
            raise Refused("pre-inventory attributes missing")
        if typ == "aws_vpc_endpoint":
            if attrs.get("service_name") != "com.amazonaws.us-east-2.sts" or not attrs.get("vpc_id") or not isinstance(attrs.get("subnet_ids"), list):
                raise Refused("STS endpoint identity is incomplete")
        else:
            expected_metric = "IsIdle" if address == TARGETS[1][0] else "IsUnhealthy"
            expected_name = "scholarchain-course-emr-idle" if address == TARGETS[1][0] else "scholarchain-course-emr-unhealthy-nodes"
            expected_metric = "IsIdle" if address == TARGETS[1][0] else "YARNUnhealthyNodes"
            expected_evaluations = 2 if address == TARGETS[1][0] else 1
            if row["id"] != expected_name or attrs.get("alarm_name") != expected_name or attrs.get("namespace") != "AWS/ElasticMapReduce" or attrs.get("metric_name") != expected_metric or attrs.get("evaluation_periods") != expected_evaluations or attrs.get("period") != 300:
                raise Refused("alarm identity mismatch")
            if attrs.get("dimensions") != {"JobFlowId": request["postStopReceipt"]["clusterId"]}:
                raise Refused("alarm dimensions do not bind the stopped cluster")
    return inventory


def validate_post_inventory(post, request, inventory):
    if post.get("schema") != "scholarchain.terraform-state-metadata.v1" or post.get("status") != "COMPLETE":
        raise Refused("post-cleanup safe state projection is incomplete")
    if post.get("lineage") != request["backend"]["lineage"] or type(post.get("serial")) is not int or post["serial"] <= request["backend"]["serial"]:
        raise Refused("post-cleanup state lineage/serial mismatch")
    if not isinstance(post.get("resource_rows"), list) or post.get("resource_rows_emitted") != len(post["resource_rows"]):
        raise Refused("post-cleanup inventory rows are incomplete")
    before_projection = inventory.get("stateProjectionDocument")
    before_rows = before_projection.get("resource_rows") if isinstance(before_projection, dict) else None
    if not isinstance(before_rows, list):
        raise Refused("bound pre-state projection contents unavailable")
    expected_removed = {address for address, _ in TARGETS}
    after_by_address = {row.get("address"): row for row in post["resource_rows"] if isinstance(row, dict)}
    if len(after_by_address) != len(post["resource_rows"]):
        raise Refused("post-cleanup projection has duplicate or malformed addresses")
    if expected_removed & set(after_by_address):
        raise Refused("one or more cleanup targets remain in Terraform state")
    before_by_address = {row.get("address"): row for row in before_rows if isinstance(row, dict)}
    if len(before_by_address) != len(before_rows) or not expected_removed <= set(before_by_address):
        raise Refused("pre-state projection is incomplete for the cleanup target set")
    stable_fields = ("address", "type", "id", "id_status", "arn", "budget", "endpoint")
    def stable(row):
        return {key: row[key] for key in stable_fields if key in row}
    for address, row in before_by_address.items():
        if address in expected_removed:
            continue
        if address not in after_by_address or stable(row) != stable(after_by_address[address]):
            raise Refused("non-target Terraform state inventory changed during cleanup")
    return post


def validate_cleanup_plan(plan_doc, request, inventory):
    validate_request(request)
    validate_pre_inventory(inventory, request)
    changes = plan_doc.get("resource_changes")
    if not isinstance(changes, list):
        raise Refused("plan resource_changes missing")
    mutating = []
    for row in changes:
        if not isinstance(row, dict):
            raise Refused("malformed resource change")
        change = row.get("change", {})
        actions = change.get("actions") if isinstance(change, dict) else None
        if actions != ["no-op"] and actions != ["read"]:
            mutating.append(row)
    if len(mutating) != 3:
        raise Refused("plan must contain exactly three mutating resource changes")
    by_address = {r.get("address"): r for r in mutating}
    if len(by_address) != 3 or set(by_address) != {a for a, _ in TARGETS}:
        raise Refused("plan mutates an address outside the exact cleanup set")
    invrows = {r["address"]: r for r in inventory["rows"]}
    for address, typ in TARGETS:
        row = by_address[address]
        change = row.get("change", {})
        if row.get("type") != typ or change.get("actions") != ["delete"] or change.get("after") is not None:
            raise Refused("every target must be an exact delete without replacement")
        before = change.get("before")
        if not isinstance(before, dict) or before.get("id") != invrows[address]["id"]:
            raise Refused("plan target ID does not match the captured pre-inventory")
        for field, value in invrows[address]["attributes"].items():
            if before.get(field) != value:
                raise Refused("plan before-image differs from captured public inventory")
    return mutating


def validate_apply_approval(approval, request, plan_sha256, plan_json_sha256, plan_receipt_sha256, module_sha256, now_utc, inventory=None, request_sha256=None):
    if approval.get("schema") != SCHEMA_APPROVAL or approval.get("status") != "HUMAN_APPROVED_EXACT_THREE_RESOURCE_CLEANUP":
        raise Refused("separate exact cleanup apply decision required")
    for key, actual in (("requestSha256", request_sha256 or hashlib.sha256(_canonical(request)).hexdigest()),
                        ("planSha256", plan_sha256), ("planJsonSha256", plan_json_sha256),
                        ("planReceiptSha256", plan_receipt_sha256), ("controllerSha256", module_sha256),
                        ("sourceCommit", request["source"]["commit"]), ("stateSha256", request["backend"]["sha256"]),
                        ("preInventorySha256", request["preInventory"]["sha256"]),
                        ("postStopReceiptSha256", request["postStopReceipt"]["sha256"])):
        if approval.get(key) != actual:
            raise Refused(f"apply approval binding mismatch: {key}")
    if inventory is None:
        raise Refused("apply approval validation requires the captured pre-inventory")
    expected_ids = [next(row["id"] for row in inventory["rows"] if row["address"] == address) for address, _ in TARGETS]
    if approval.get("targetIds") != expected_ids:
        raise Refused("apply decision target IDs do not match pre-inventory")
    decided = _utc(approval.get("decidedAt"), "decision time")
    expires = _utc(approval.get("expiresAt"), "decision expiry")
    now = _utc(now_utc, "current time")
    if not decided <= now < expires or (expires-decided).total_seconds() > 3600:
        raise Refused("apply decision is not currently valid")
    if (expires-now).total_seconds() < request["bounds"]["totalSeconds"]:
        raise Refused("full bounded cleanup window does not fit approval expiry")


def _canonical(value):
    return (json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False) + "\n").encode("utf-8")


def _safe_path_chain(path):
    path = Path(path)
    if not path.is_absolute():
        raise Refused("absolute path required")
    for part in (path, *path.parents):
        if part.exists() and (part.is_symlink() or getattr(part, "is_junction", lambda: False)()):
            raise Refused("symlink or reparse path component refused")
    return path


def build_terraform_argv(mode, terraform, tf_root, plan_path, tfvars_path, state_path):
    if mode not in {"plan", "apply"}:
        raise Refused("mode must be plan or apply")
    terraform, tf_root, plan_path, state_path = Path(terraform), Path(tf_root), Path(plan_path), Path(state_path)
    if not state_path.is_absolute() or state_path.is_symlink():
        raise Refused("approved local backend state path is unsafe")
    if mode == "plan":
        argv = [str(terraform), f"-chdir={tf_root}", "plan", f"-state={state_path}", "-destroy", "-input=false", "-no-color",
                "-refresh=true", "-lock=true", "-lock-timeout=5s", "-parallelism=1", f"-var-file={tfvars_path}"]
        for address, _ in TARGETS:
            argv.append(f"-target={address}")
        argv.append(f"-out={plan_path}")
        return argv
    return [str(terraform), f"-chdir={tf_root}", "apply", f"-state={state_path}", "-input=false", "-no-color",
            "-lock=true", "-lock-timeout=5s", "-parallelism=1", str(plan_path)]


def _load_pinned_helper(root: Path):
    path = root / "scripts" / "phase12" / "windows-plan.py"
    expected = "9c4dcdb7c83f0663ad43d053ef9a68328c1ddbd991137956d072a66c25966539"
    if path.is_symlink() or not path.is_file() or sha256_file(path) != expected:
        raise Refused("pinned native plan helper missing or changed")
    spec = importlib.util.spec_from_file_location("cleanup_windows_plan", path)
    if spec is None or spec.loader is None:
        raise Refused("native helper unavailable")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module



def _validate_backend_route(request, source_root, tf_root, tf_data_dir, tfvars_path,
                            helper, helpers, terraform, aws, request_path, request_sha256,
                            allow_state_change=False):
    """Bind the caller's explicit local state route to the maintained backend receipt."""
    backend = request["backend"]
    receipt_path = _safe_path_chain(backend["receiptPath"])
    if sha256_file(receipt_path, MAX_DOC) != backend["receiptSha256"]:
        raise Refused("approved backend receipt hash changed")
    receipt, _ = load_json(receipt_path)
    receipt_keys = {"schema", "backend_type", "backend_key", "state_path", "tf_data_dir",
                    "backend_metadata_sha256", "workspace", "account", "region", "state_lineage",
                    "serial", "state_sha256", "backend_configuration_sha256", "observed_at"}
    if type(receipt) is not dict or set(receipt) != receipt_keys or receipt.get("schema") != "scholarchain.phase12.backend-state.v1":
        raise Refused("approved local backend receipt schema is invalid")
    state_path = _safe_path_chain(backend["statePath"])
    if (type(receipt["serial"]) is not int or receipt["serial"] < 0
            or receipt["backend_type"] != "local" or receipt["workspace"] != "default"
            or receipt["backend_metadata_sha256"] != "ABSENT_IMPLICIT_LOCAL"
            or backend["backendMetadataSha256"] != receipt["backend_metadata_sha256"]
            or receipt["state_path"] != str(state_path) or receipt["backend_key"] != str(state_path)
            or receipt["tf_data_dir"] != str(tf_data_dir)
            or receipt["account"] != request["accountId"] or receipt["region"] != request["region"]
            or receipt["state_lineage"] != backend["lineage"] or receipt["serial"] != backend["serial"]
            or receipt["state_sha256"] != backend["sha256"]
            or receipt["backend_configuration_sha256"] != request["source"]["configSha256"]):
        raise Refused("backend receipt does not bind the approved local state, workspace, or configuration")
    if state_path.is_symlink() or not state_path.is_file() or state_path.stat().st_size <= 0:
        raise Refused("approved local backend state path is missing or unsafe")
    current_state_sha = sha256_file(state_path, MAX_DOC)
    if not allow_state_change and current_state_sha != backend["sha256"]:
        raise Refused("approved local backend state opaque hash differs")
    metadata = (tf_data_dir / "terraform.tfstate", tf_root / ".terraform" / "terraform.tfstate")
    if any(p.exists() or p.is_symlink() for p in metadata):
        raise Refused("implicit-local backend metadata appeared or is unsafe")
    tf_files = [*tf_root.glob("*.tf"), *tf_root.glob("*.tf.json")]
    if any(re.search(r'\bbackend\s+"|"backend"\s*:', p.read_text(encoding="utf-8")) for p in tf_files):
        raise Refused("approved state route requires the reviewed implicit local backend")
    if request_path is None or request_sha256 is None:
        raise Refused("hash-bound request file is required for the backend state route")
    snapshot = helper._input_snapshot(source_root, tf_root, helpers, tfvars_path, receipt_path,
                                     _safe_path_chain(request_path), terraform, aws, tf_data_dir)
    expected = {"backend_receipt": backend["receiptSha256"], "approval": request_sha256,
                "configuration": request["source"]["configSha256"], "tfvars": request["tfvarsSha256"],
                "provider_lock": request["source"]["providerLockSha256"],
                "terraform": helper.BINARIES["terraform"][1], "aws_cli": helper.BINARIES["aws"][1],
                "data_metadata": "ABSENT", "root_metadata": "ABSENT"}
    if not allow_state_change:
        expected["state"] = backend["sha256"]
    if any(snapshot.get(key) != value for key, value in expected.items()):
        raise Refused("maintained input snapshot differs from the approved local backend route")
    return state_path, snapshot

def _check_receipt_file(ref, schema, expected_status=None):
    path = Path(ref["path"])
    if not path.is_absolute() or path.is_symlink() or not path.is_file():
        raise Refused("bound receipt file is unavailable")
    if sha256_file(path, MAX_DOC) != ref["sha256"]:
        raise Refused("bound receipt hash changed")
    value, _ = load_json(path)
    if schema and value.get("schema") != schema:
        raise Refused("receipt schema mismatch")
    if expected_status and value.get("status") != expected_status:
        raise Refused("receipt status mismatch")
    return value


def validate_post_stop_receipt(receipt, request):
    ref = request["postStopReceipt"]
    for key in ("status", "complete", "state", "clusterId"):
        if receipt.get(key) != ref.get(key):
            raise Refused("post-STOP receipt fields differ from the request binding")
    if receipt.get("complete") is not True or receipt.get("status") not in {
        "terminated", "terminated-with-errors", "terminated-with-cancellation-issues"
    } or receipt.get("state") not in {"TERMINATED", "TERMINATED_WITH_ERRORS", "TERMINATED_WITH_CANCELLATION_ISSUES"}:
        raise Refused("post-STOP producer receipt is not terminal and complete")
    if receipt.get("clusterId") != ref.get("clusterId"):
        raise Refused("post-STOP receipt cluster ID mismatch")
    scope = receipt.get("approvedScope")
    expected_scope = ref.get("approvedScope")
    if not isinstance(scope, dict) or scope != expected_scope:
        raise Refused("post-STOP receipt differs from the bound creation approval")
    if scope.get("resourceAddress") != "aws_emr_cluster.main[0]":
        raise Refused("post-STOP receipt is not for the created EMR cluster")
    if scope.get("savedPlanSha256") != request["creationPlanSha256"]:
        raise Refused("post-STOP receipt does not bind the original creation plan")
    if scope.get("stateSha256") != request["backend"]["sha256"] or scope.get("stateLineage") != request["backend"]["lineage"]:
        raise Refused("post-STOP receipt does not bind the current cleanup state after creation")
    return receipt


def dispatch(request, inventory, source_root, tf_root, tf_data_dir, output_dir, mode,
             approval=None, capture=None, approval_sha256=None, request_sha256=None,
             request_path=None, approval_path=None):
    """Run the fixed native cleanup route; tests replace only `capture`.

    All input/output paths and hashes are request-bound. The only effectful
    commands are native Terraform plan and, with a separate exact approval,
    apply of that saved plan. This function itself has no AWS delete API.
    """
    operation_start = time.monotonic()
    validate_request(request)
    if request_path is None or request_sha256 is None:
        raise Refused("hash-bound request file required")
    if request_sha256 is not None:
        _hash(request_sha256, "exact request")
        if request_path is None or sha256_file(_safe_path_chain(request_path), MAX_DOC) != request_sha256:
            raise Refused("exact request file binding unavailable or changed")
    request_expiry = _utc(request["expiresAt"], "request expiry")
    now_utc = datetime.now(timezone.utc)
    if now_utc >= request_expiry or (request_expiry - now_utc).total_seconds() < request["bounds"]["totalSeconds"]:
        raise Refused("full bounded operation window does not fit the approved request expiry")
    validate_pre_inventory(inventory, request)
    source_root, tf_root, output_dir = map(_safe_path_chain, (source_root, tf_root, output_dir))
    tf_data_dir = _safe_path_chain(tf_data_dir)
    if not all(p.is_absolute() for p in (source_root, tf_root, output_dir, tf_data_dir)):
        raise Refused("all execution paths must be absolute")
    if source_root != Path(request["sourceRoot"]) or tf_root != Path(request["terraformRoot"]) or tf_data_dir != Path(request["tfDataDir"]):
        raise Refused("execution paths differ from the approved request")
    expected_tf_root = source_root / "infra" / "terraform" / "phase12-local-20261118"
    if tf_root != expected_tf_root or output_dir == source_root or source_root in output_dir.parents:
        raise Refused("Terraform root or evidence root is outside the fixed cleanup layout")
    if not tf_data_dir.is_dir():
        raise Refused("preinitialized TF_DATA_DIR must already exist; init/download is unavailable")
    tfvars_path = Path(request["tfvarsPath"])
    if tfvars_path.is_symlink() or not tfvars_path.is_file() or sha256_file(tfvars_path) != request["tfvarsSha256"]:
        raise Refused("explicit tfvars file changed or is unavailable")
    if mode not in {"plan", "apply"}:
        raise Refused("unsupported cleanup mode")
    plan_path = _safe_path_chain(request["plan"]["path"])
    json_path = _safe_path_chain(request["plan"]["jsonPath"])
    receipt_path = _safe_path_chain(request["plan"]["receiptPath"])
    if any(not p.is_absolute() for p in (plan_path, json_path, receipt_path)) or len({str(p).casefold() for p in (plan_path,json_path,receipt_path)}) != 3:
        raise Refused("plan output paths must be distinct absolute paths")
    if any(p.parent != output_dir for p in (plan_path, json_path, receipt_path)):
        raise Refused("saved plan, JSON, and receipt must share the request-bound attempt directory")
    if not output_dir.is_dir():
        raise Refused("approved output directory must already exist")
    if mode == "plan" and any(p.exists() for p in (plan_path,json_path,receipt_path)):
        raise Refused("fresh plan outputs are required; overwrite refused")
    if mode == "apply":
        if not all(p.is_file() and not p.is_symlink() for p in (plan_path, json_path, receipt_path)):
            raise Refused("apply requires the exact previously validated saved plan and receipt")
        receipt_doc, _ = load_json(receipt_path)
        if (receipt_doc.get("schema") != "scholarchain.phase15.emr-ephemeral-cleanup-plan-receipt.v2"
                or receipt_doc.get("status") != "PLAN_VALIDATED_EXACT_THREE_DELETES"
                or receipt_doc.get("requestSha256") != (request_sha256 or hashlib.sha256(_canonical(request)).hexdigest())
                or receipt_doc.get("planSha256") != sha256_file(plan_path, MAX_DOC)
                or receipt_doc.get("planJsonSha256") != sha256_file(json_path, MAX_DOC)
                or receipt_doc.get("stateSha256") != request["backend"]["sha256"]
                or receipt_doc.get("statePath") != request["backend"]["statePath"]
                or receipt_doc.get("backendReceiptSha256") != request["backend"]["receiptSha256"]):
            raise Refused("saved plan receipt does not bind these exact inputs")
    stop = _check_receipt_file(request["postStopReceipt"], None)
    validate_post_stop_receipt(stop, request)
    inventory_path = _safe_path_chain(request["preInventory"]["path"])
    inventory_disk, inventory_raw = load_json(inventory_path)
    if hashlib.sha256(inventory_raw).hexdigest() != request["preInventory"]["sha256"] or inventory_disk != inventory:
        raise Refused("pre-inventory bytes do not match request hash")
    projection_ref = inventory["stateProjection"]
    projection_path = _safe_path_chain(projection_ref["path"])
    projection_doc, projection_raw = load_json(projection_path, MAX_DOC)
    if hashlib.sha256(projection_raw).hexdigest() != projection_ref["sha256"]:
        raise Refused("safe pre-state projection hash changed")
    if (projection_doc.get("status") != "COMPLETE" or projection_doc.get("lineage") != request["backend"]["lineage"]
            or projection_doc.get("serial") != request["backend"]["serial"]
            or projection_doc.get("input_sha256") != request["backend"]["sha256"]):
        raise Refused("safe pre-state projection does not match the bound state")
    projected = {row.get("address"): row for row in projection_doc.get("resource_rows", []) if isinstance(row, dict)}
    captured = {row["address"]: row for row in inventory["rows"]}
    if len(projected) != projection_doc.get("resource_rows_emitted"):
        raise Refused("safe pre-state projection has duplicate or malformed addresses")
    for address, typ in TARGETS:
        p_row, c_row = projected.get(address), captured.get(address)
        if not p_row or not c_row or p_row.get("type") != typ or p_row.get("id") != c_row["id"] or p_row.get("id_status") != "included":
            raise Refused("safe pre-state projection does not match target inventory identity")
    inventory_runtime = dict(inventory)
    inventory_runtime["stateProjectionDocument"] = projection_doc
    if mode == "apply":
        if approval is None:
            raise Refused("separate exact human apply approval required")
        if approval_sha256 is not None and (approval_path is None or sha256_file(_safe_path_chain(approval_path), MAX_DOC) != approval_sha256):
            raise Refused("exact apply approval file binding unavailable or changed")
        validate_apply_approval(approval, request,
                                sha256_file(plan_path, MAX_DOC), sha256_file(json_path, MAX_DOC),
                                sha256_file(receipt_path), sha256_file(Path(__file__)),
                                datetime.now(timezone.utc).isoformat(), inventory, request_sha256)
        post_state = request.get("postState")
        post_projection_path, post_receipt_path = map(_safe_path_chain, (post_state["projectionPath"], post_state["receiptPath"]))
        if any(p.parent != output_dir for p in (post_projection_path, post_receipt_path)):
            raise Refused("safe post-state outputs must remain inside the request-bound attempt directory")
        if any(p.exists() for p in (post_projection_path, post_receipt_path)):
            raise Refused("post-state evidence paths must be fresh")
    plan_stdout, plan_stderr = output_dir / "terraform-plan.stdout", output_dir / "terraform-plan.stderr"
    show_stderr = output_dir / "terraform-show.stderr"
    apply_stdout, apply_stderr = output_dir / "terraform-apply.stdout", output_dir / "terraform-apply.stderr"
    poststate_stderr = output_dir / "terraform-poststate.stderr"
    if mode == "plan":
        if any(p.exists() for p in (plan_stdout, plan_stderr, show_stderr)):
            raise Refused("plan command evidence paths must be fresh")
    elif any(p.exists() for p in (apply_stdout, apply_stderr)):
        raise Refused("apply command evidence paths must be fresh")
    helper = _load_pinned_helper(source_root)
    source_sha, tree_sha, helpers = helper._bound_source(source_root, request["source"]["commit"], request["source"]["tree"])
    if source_sha != request["source"]["commit"] or tree_sha != request["source"]["tree"]:
        raise Refused("cleanup source identity changed")
    if helper._configuration_hash(tf_root) != request["source"]["configSha256"]:
        raise Refused("Terraform configuration hash changed")
    if sha256_file(helpers["lock"]) != request["source"]["providerLockSha256"]:
        raise Refused("provider lock hash changed")
    if capture is None:
        capture = helper._capture
    terraform = Path(helper.BINARIES["terraform"][0])
    aws = Path(helper.BINARIES["aws"][0])
    env = helper._windows_env(request["profile"], request["region"], str(tf_data_dir))
    state_path, backend_snapshot = _validate_backend_route(
        request, source_root, tf_root, tf_data_dir, tfvars_path, helper, helpers, terraform, aws,
        request_path, request_sha256)
    identity_out, identity_err = output_dir / f"sts-{mode}.stdout", output_dir / f"sts-{mode}.stderr"
    if identity_out.exists() or identity_err.exists():
        raise Refused("STS identity evidence paths must be fresh")
    identity_deadline = operation_start + request["bounds"]["operatorSeconds"]
    identity_rc, _ = capture([str(aws), "sts", "get-caller-identity", "--output", "json"], env,
                             identity_out, identity_err, min(20, identity_deadline-time.monotonic()), identity_deadline, 65536)
    if identity_rc != 0:
        raise Refused("single STS caller identity read failed; do not retry")
    identity_doc, _ = load_json(identity_out, 65536)
    expected_identity = request["expectedIdentity"]
    if identity_doc.get("Account") != expected_identity["Account"] or identity_doc.get("Arn") != expected_identity["Arn"]:
        raise Refused("live STS account or assumed-role ARN differs from approved request")
    if datetime.now(timezone.utc) >= request_expiry:
        raise Refused("request expired after STS check; no Terraform command dispatched")
    source_sha, tree_sha, helpers = helper._bound_source(source_root, request["source"]["commit"], request["source"]["tree"])
    state_path_after_sts, snapshot_after_sts = _validate_backend_route(
        request, source_root, tf_root, tf_data_dir, tfvars_path, helper, helpers, terraform, aws,
        request_path, request_sha256)
    if (source_sha != request["source"]["commit"] or tree_sha != request["source"]["tree"]
            or helper._configuration_hash(tf_root) != request["source"]["configSha256"]
            or sha256_file(helpers["lock"]) != request["source"]["providerLockSha256"]
            or sha256_file(projection_path, MAX_DOC) != projection_ref["sha256"]
            or sha256_file(inventory_path, MAX_DOC) != request["preInventory"]["sha256"]
            or sha256_file(Path(request["postStopReceipt"]["path"]), MAX_DOC) != request["postStopReceipt"]["sha256"]
            or state_path_after_sts != state_path or snapshot_after_sts != backend_snapshot):
        raise Refused("effect-critical source, backend state route, or evidence changed after STS identity check")
    if request_path is not None and sha256_file(_safe_path_chain(request_path), MAX_DOC) != request_sha256:
        raise Refused("exact request file changed after STS identity check")
    if mode == "apply":
        if approval_path is not None and sha256_file(_safe_path_chain(approval_path), MAX_DOC) != approval_sha256:
            raise Refused("apply decision file changed after STS identity check")
        if (sha256_file(plan_path, MAX_DOC) != approval.get("planSha256")
                or sha256_file(json_path, MAX_DOC) != approval.get("planJsonSha256")
                or sha256_file(receipt_path) != approval.get("planReceiptSha256")
                or sha256_file(Path(__file__)) != approval.get("controllerSha256")):
            raise Refused("approved plan or controller changed after identity check")
        validate_apply_approval(approval, request, sha256_file(plan_path, MAX_DOC), sha256_file(json_path, MAX_DOC),
                                sha256_file(receipt_path), sha256_file(Path(__file__)),
                                datetime.now(timezone.utc).isoformat(), inventory, request_sha256)
    if mode == "plan":
        argv = build_terraform_argv("plan", terraform, tf_root, plan_path, tfvars_path, state_path)
        out, err = plan_stdout, plan_stderr
        deadline = identity_deadline
        rc, meta = capture(argv, env, out, err, min(900, deadline-time.monotonic()), deadline, 10_000_000)
        plan_rc = rc
        if rc != 0 or not plan_path.is_file() or not 0 < plan_path.stat().st_size <= MAX_DOC:
            raise Refused("native cleanup plan failed; preserve partial evidence and stop")
        show_argv = [str(terraform), f"-chdir={tf_root}", "show", "-json", str(plan_path)]
        show_err = show_stderr
        rc, _ = capture(show_argv, env, json_path, show_err, min(120, deadline-time.monotonic()), deadline, MAX_DOC)
        if rc != 0 or not json_path.is_file() or json_path.stat().st_size <= 0:
            raise Refused("native cleanup plan JSON capture failed; preserve partial evidence and stop")
        source_sha_after, tree_sha_after, helpers_after = helper._bound_source(source_root, request["source"]["commit"], request["source"]["tree"])
        state_path_after_plan, backend_snapshot_after_plan = _validate_backend_route(
            request, source_root, tf_root, tf_data_dir, tfvars_path, helper, helpers_after, terraform, aws,
            request_path, request_sha256)
        if (state_path_after_plan != state_path or backend_snapshot_after_plan != backend_snapshot
                or source_sha_after != source_sha or tree_sha_after != tree_sha
                or helper._configuration_hash(tf_root) != request["source"]["configSha256"]
                or sha256_file(helpers_after["lock"]) != request["source"]["providerLockSha256"]
                or sha256_file(tfvars_path) != request["tfvarsSha256"]
                or sha256_file(projection_path, MAX_DOC) != projection_ref["sha256"]
                or sha256_file(inventory_path, MAX_DOC) != request["preInventory"]["sha256"]
                or sha256_file(Path(request["postStopReceipt"]["path"]), MAX_DOC) != request["postStopReceipt"]["sha256"]):
            raise Refused("effect-critical source or evidence changed during native plan")
        if request_path is not None and sha256_file(_safe_path_chain(request_path), MAX_DOC) != request_sha256:
            raise Refused("exact request file changed during native plan")
        if datetime.now(timezone.utc) >= request_expiry:
            raise Refused("request expired during plan; plan receipt not issued")
        plan_doc, plan_raw = load_json(json_path, MAX_DOC)
        validate_cleanup_plan(plan_doc, request, inventory)
        receipt = {"schema":"scholarchain.phase15.emr-ephemeral-cleanup-plan-receipt.v2", "status":"PLAN_VALIDATED_EXACT_THREE_DELETES",
                   "requestSha256": request_sha256 or hashlib.sha256(_canonical(request)).hexdigest(), "planSha256": sha256_file(plan_path, MAX_DOC),
                   "planJsonSha256": hashlib.sha256(plan_raw).hexdigest(), "stateSha256": request["backend"]["sha256"],
                   "statePath": str(state_path), "backendReceiptSha256": request["backend"]["receiptSha256"],
                   "sourceCommit": source_sha, "sourceTree": tree_sha, "targets":[{"address":a,"type":t} for a,t in TARGETS],
                   "nativePlanReturnCode": plan_rc, "nativeShowReturnCode": rc,
                   "identitySha256": sha256_file(identity_out),
                   "capturedOutputBytes": meta.get("capturedOutputBytes") if isinstance(meta,dict) else None}
        with receipt_path.open("xb") as stream:
            stream.write(_canonical(receipt))
        return receipt
    argv = build_terraform_argv("apply", terraform, tf_root, plan_path, tfvars_path, state_path)
    out, err = apply_stdout, apply_stderr
    deadline = identity_deadline
    rc, meta = capture(argv, env, out, err, min(900, deadline-time.monotonic()), deadline, 10_000_000)
    if rc != 0:
        raise Refused("native cleanup apply failed; preserve evidence and stop without retry")
    state_path_after_apply, backend_snapshot_after_apply = _validate_backend_route(
        request, source_root, tf_root, tf_data_dir, tfvars_path, helper, helpers, terraform, aws,
        request_path, request_sha256, allow_state_change=True)
    stable_snapshot = {k: v for k, v in backend_snapshot.items() if k != "state"}
    observed_snapshot = {k: v for k, v in backend_snapshot_after_apply.items() if k != "state"}
    if state_path_after_apply != state_path or observed_snapshot != stable_snapshot:
        raise Refused("approved local backend route or metadata changed during apply")
    if state_path.is_symlink() or not state_path.is_file() or state_path.stat().st_size <= 0:
        raise Refused("approved local state file is missing after apply; stop and preserve evidence")
    state_hash = sha256_file(state_path, MAX_DOC)
    projector_path = source_root / "scripts" / "phase12" / "state-metadata.py"
    projector_pin = "94f70bc3c72388774cb52d22fed241ee74c7c4b97429f9d921259d306987f17b"
    if projector_path.is_symlink() or not projector_path.is_file() or sha256_file(projector_path) != projector_pin:
        raise Refused("pinned safe state projector unavailable")
    proj_spec = importlib.util.spec_from_file_location("cleanup_state_metadata", projector_path)
    if proj_spec is None or proj_spec.loader is None:
        raise Refused("safe state projector unavailable")
    projector = importlib.util.module_from_spec(proj_spec)
    proj_spec.loader.exec_module(projector)
    projection_out = Path(post_state["projectionPath"])
    try:
        result = projector.project(state_path, state_hash, projection_out)
    except Exception as exc:
        raise Refused(f"safe post-state projection failed ({type(exc).__name__}); preserve evidence and stop") from None
    if result.get("status") != "COMPLETE":
        raise Refused("post-cleanup safe state projection incomplete")
    if result.get("input_sha256") != state_hash:
        raise Refused("post-cleanup projection does not bind the approved local state bytes")
    validate_post_inventory(result, request, inventory_runtime)
    if (time.monotonic() > operation_start + request["bounds"]["totalSeconds"]
            or datetime.now(timezone.utc) >= request_expiry):
        raise Refused("cleanup verification exceeded the approved total window or expiry")
    completion = {"schema":"scholarchain.phase15.emr-ephemeral-cleanup-completion.v1", "status":"CLEANUP_POSTSTATE_VERIFIED", "returnCode":rc, "stateSha256":state_hash,
            "statePath":str(state_path), "backendReceiptSha256":request["backend"]["receiptSha256"],
            "stateLineage":result["lineage"], "stateSerial":result["serial"],
            "projectionPath":str(projection_out), "projectionSha256":sha256_file(projection_out),
            "requestSha256":request_sha256 or hashlib.sha256(_canonical(request)).hexdigest(), "planSha256":sha256_file(plan_path, MAX_DOC),
            "applyApprovalSha256":approval_sha256 or hashlib.sha256(_canonical(approval)).hexdigest(),
            "planReceiptSha256":sha256_file(receipt_path, MAX_DOC),
            "postStopReceiptSha256":request["postStopReceipt"]["sha256"],
            "preInventorySha256":request["preInventory"]["sha256"],
            "targets":[{"address":a,"type":t,"id":row["id"]} for (a,t),row in zip(TARGETS, inventory["rows"])]}
    with post_receipt_path.open("xb") as stream:
        stream.write(_canonical(completion))
    return completion


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--request", required=True)
    parser.add_argument("--request-sha256", required=True)
    parser.add_argument("--preinventory", required=True)
    parser.add_argument("--preinventory-sha256", required=True)
    parser.add_argument("--mode", choices=("plan", "apply"), required=True)
    parser.add_argument("--approval")
    parser.add_argument("--approval-sha256")
    args = parser.parse_args(argv)
    request_path = _safe_path_chain(args.request)
    inventory_path = _safe_path_chain(args.preinventory)
    _hash(args.request_sha256, "request")
    _hash(args.preinventory_sha256, "pre-inventory")
    if sha256_file(request_path, MAX_DOC) != args.request_sha256 or sha256_file(inventory_path, MAX_DOC) != args.preinventory_sha256:
        raise Refused("independent request or pre-inventory hash mismatch")
    request, _ = load_json(request_path)
    inventory, _ = load_json(inventory_path)
    if (Path(request.get("preInventory", {}).get("path", "")) != inventory_path
            or request.get("preInventory", {}).get("sha256") != args.preinventory_sha256):
        raise Refused("request does not bind the supplied pre-inventory")
    approval = None
    if args.mode == "apply":
        if not args.approval or not args.approval_sha256:
            raise Refused("apply mode requires a distinct exact human approval record and hash")
        approval_path = _safe_path_chain(args.approval)
        _hash(args.approval_sha256, "apply approval")
        if sha256_file(approval_path, MAX_DOC) != args.approval_sha256:
            raise Refused("apply approval hash mismatch")
        approval, _ = load_json(approval_path)
    result = dispatch(request, inventory, request["sourceRoot"], request["terraformRoot"],
                      request["tfDataDir"], str(Path(request["plan"]["path"]).parent),
                      args.mode, approval=approval, approval_sha256=args.approval_sha256,
                      request_sha256=args.request_sha256, request_path=request_path,
                      approval_path=approval_path if args.mode == "apply" else None)
    print(json.dumps(result, sort_keys=True, separators=(",", ":")))
    return 0

if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except Refused as exc:
        print(f"REFUSED: {exc}", file=sys.stderr)
        raise SystemExit(2)
    except Exception as exc:
        print(f"REFUSED: bounded cleanup controller failure ({type(exc).__name__})", file=sys.stderr)
        raise SystemExit(2)

