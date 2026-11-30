"""Offline fail-closed gate for a hash-bound Phase 12 saved-plan apply.

This candidate never contacts AWS and never invokes Terraform. The deployment
operator calls it after exporting plan JSON from the exact saved plan and before
STS identity/apply. The existing secret readiness validator remains authoritative
for secret versions, source/image/config, task definitions, CA/request, and receipt.
"""
from __future__ import annotations
import argparse
import hashlib
import json
import re
import subprocess
import sys
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

ROLES = ("query", "graph", "vector", "ranking", "synthesis", "verification", "worker")
MAX_BYTES = 50_000_000

class Refused(Exception):
    pass

def digest(path: Path) -> str:
    if path.is_symlink() or not path.is_file():
        raise Refused("required_regular_file_missing")
    data = path.read_bytes()
    if len(data) > MAX_BYTES:
        raise Refused("input_exceeds_size_bound")
    return hashlib.sha256(data).hexdigest()

def strict_json(path: Path) -> tuple[dict[str, Any], bytes]:
    if path.is_symlink() or not path.is_file():
        raise Refused("required_regular_json_missing")
    raw = path.read_bytes()
    if len(raw) > MAX_BYTES:
        raise Refused("input_exceeds_size_bound")
    try:
        obj = json.loads(raw.decode("utf-8"))
    except Exception:
        raise Refused("invalid_json") from None
    if type(obj) is not dict:
        raise Refused("json_object_required")
    return obj, raw

def _walk(module: dict[str, Any]):
    for row in module.get("resources", []):
        if type(row) is dict:
            yield row
    for child in module.get("child_modules", []):
        if type(child) is dict:
            yield from _walk(child)

def active_roles(plan: dict[str, Any]) -> dict[str, int]:
    root = plan.get("planned_values", {}).get("root_module")
    if type(root) is not dict:
        raise Refused("saved_plan_planned_values_missing")
    counts: dict[str, int] = {}
    for row in _walk(root):
        if type(row) is not dict or type(row.get("address")) is not str:
            continue
        match = re.search(r'aws_ecs_service\.service\["(query|graph|vector|ranking|synthesis|verification|worker)"\]$', row["address"])
        if not match:
            continue
        values = row.get("values")
        count = values.get("desired_count") if type(values) is dict else None
        if type(count) is int and count >= 0:
            counts[match.group(1)] = count
    if set(counts) != set(ROLES):
        raise Refused("all_seven_role_service_counts_required")
    return counts

def validate_activation_counts(plan: dict[str, Any]) -> dict[str, int]:
    counts = active_roles(plan)
    if any(value not in (0, 1, 2) for value in counts.values()) or sum(counts.values()) > 14:
        raise Refused("runtime_activation_count_outside_reviewed_bound")
    if any(counts.values()) and any(not 1 <= value <= 2 for value in counts.values()):
        raise Refused("all_seven_roles_must_activate_together")
    return counts

def detect_activation(plan_json: Path, stage_descriptor: Path | None = None) -> str:
    plan, _ = strict_json(plan_json)
    counts = validate_activation_counts(plan)
    if stage_descriptor is not None:
        descriptor, _ = strict_json(stage_descriptor)
        if descriptor.get("schema") == "scholarchain.phase12.oneoff-verification-prerequisite-zero-tasks.v1":
            expected = {role: 0 for role in ROLES}
            supplied = descriptor.get("desired_role_counts")
            if (type(supplied) is not dict or set(supplied) != set(ROLES)
                    or any(type(value) is not int or value != 0 for value in supplied.values()) or counts != expected):
                raise Refused("oneoff_verification_stage_requires_all_seven_roles_stopped")
            return "ONEOFF_VERIFICATION_PREREQUISITE_ZERO_TASKS"
        if descriptor.get("schema") in ("scholarchain.phase12.zero-task-prerequisite-stage.v1",
                                         "scholarchain.phase12.zero-task-dashboard-stage.v1"):
            if any(counts.values()):
                raise Refused("zero_task_prerequisite_stage_requires_all_services_stopped")
            return "METADATA_CREATE_ZERO_TASKS"
        if descriptor.get("schema") in ("scholarchain.phase12.emr-only-prerequisite-stage.v1",
                                         "scholarchain.phase12.emr-first-prerequisite-stage.v1"):
            if any(counts.values()):
                raise Refused("emr_only_stage_requires_all_services_stopped")
            return "EMR_ONLY_PREREQUISITE"
        if descriptor.get("schema") == "scholarchain.phase12.budget-monitor-stage.v1":
            if any(counts.values()):
                raise Refused("budget_monitor_stage_requires_all_services_stopped")
            return "BUDGET_MONITOR_ONLY"
        if descriptor.get("schema") == "scholarchain.phase12.zero-task-graph-seal-stage.v1":
            if any(counts.values()):
                raise Refused("graph_source_policy_seal_requires_all_services_stopped")
            return "GRAPH_SOURCE_POLICY_SEAL"
    rows = plan.get("resource_changes", [])
    metadata_create = any(
        type(row) is dict
        and row.get("type") == "aws_secretsmanager_secret"
        and "create" in row.get("change", {}).get("actions", [])
        for row in rows
    )
    if metadata_create and any(counts.values()):
        raise Refused("metadata_creation_must_be_separate_zero_task_stage")
    if metadata_create:
        return "METADATA_CREATE_ZERO_TASKS"
    return "ACTIVATION_REQUIRED" if any(counts.values()) else "NO_TASK_ACTIVATION"

def _approval(path: Path, independently_confirmed_sha: str, expected: dict[str, str]) -> dict[str, Any]:
    if not re.fullmatch(r"[0-9a-f]{64}", independently_confirmed_sha) or digest(path) != independently_confirmed_sha:
        raise Refused("independent_activation_approval_hash_mismatch")
    approval, _ = strict_json(path)
    required = {
        "schema", "status", "phase", "planSha256", "planJsonSha256", "sourceCommit", "sourceTree",
        "accountId", "region", "runtimeScopeSha256", "readinessReceiptSha256", "privateOperatorRequestSha256", "expiresUtc",
    }
    if set(approval) != required:
        raise Refused("activation_approval_schema_mismatch")
    if (approval.get("schema") != "scholarchain.phase15.runtime-activation-plan-gate.v1"
            or approval.get("status") != "HUMAN_APPROVED_EXACT_SAVED_PLAN"
            or approval.get("phase") != "activate"):
        raise Refused("exact_activation_plan_decision_required")
    for key, value in expected.items():
        if approval.get(key) != value:
            raise Refused("activation_approval_binding_mismatch")
    try:
        expiration = datetime.fromisoformat(approval["expiresUtc"].replace("Z", "+00:00"))
    except Exception:
        raise Refused("activation_approval_expiry_invalid") from None
    if expiration.tzinfo is None or expiration <= datetime.now(timezone.utc):
        raise Refused("activation_approval_expired")
    return approval

def run_gate(*, plan_bin: Path, plan_json: Path, scope: Path, receipt: Path, request: Path,
             approval_path: Path, approval_sha: str, source_commit: str, source_tree: str,
             account_id: str, region: str, validator: Path, python: str = sys.executable,
             runner=subprocess.run) -> dict[str, Any]:
    plan_hash, plan_json_hash = digest(plan_bin), digest(plan_json)
    plan_obj, _ = strict_json(plan_json)
    counts = validate_activation_counts(plan_obj)
    scope_hash, receipt_hash, request_hash = digest(scope), digest(receipt), digest(request)
    expected = {
        "planSha256": plan_hash, "planJsonSha256": plan_json_hash,
        "sourceCommit": source_commit, "sourceTree": source_tree,
        "accountId": account_id, "region": region,
        "runtimeScopeSha256": scope_hash, "readinessReceiptSha256": receipt_hash,
        "privateOperatorRequestSha256": request_hash,
    }
    _approval(approval_path, approval_sha, expected)
    command = [python, str(validator), "--plan-json", str(plan_json), "--scope", str(scope),
               "--receipt", str(receipt), "--approved-receipt-sha256", receipt_hash,
               "--private-operator-request", str(request),
               "--approved-private-operator-request-sha256", request_hash]
    result = runner(command, capture_output=True, text=True, check=False, timeout=30, env={})
    if result.returncode != 0:
        raise Refused("runtime_secret_preflight_refused")
    try:
        readiness = json.loads(result.stdout)
    except Exception:
        raise Refused("runtime_secret_preflight_output_invalid") from None
    if type(readiness) is not dict or readiness.get("status") != "ACTIVATION_READY_FOR_HUMAN_PLAN_REVIEW":
        raise Refused("runtime_secret_preflight_not_ready")
    return {"status": "RUNTIME_ACTIVATION_PREFLIGHT_PASSED", "planSha256": plan_hash,
            "planJsonSha256": plan_json_hash, "activeRoleCounts": counts,
            "receiptSha256": receipt_hash, "scopeSha256": scope_hash, "requestSha256": request_hash}

def main(argv=None) -> int:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--mode", choices=("detect", "activate"), required=True)
    p.add_argument("--stage-descriptor")
    for arg in ("plan-bin", "plan-json", "scope", "receipt", "request", "approval", "approval-sha256", "source-commit", "source-tree", "account-id", "region", "validator"):
        p.add_argument("--" + arg)
    a = p.parse_args(argv)
    try:
        if not a.plan_json:
            raise Refused("saved_plan_json_required")
        if a.mode == "detect":
            print(json.dumps({"status": detect_activation(Path(a.plan_json),
                Path(a.stage_descriptor) if a.stage_descriptor else None)}, separators=(",", ":")))
            return 0
        required = (a.plan_bin, a.scope, a.receipt, a.request, a.approval, a.approval_sha256,
                    a.source_commit, a.source_tree, a.account_id, a.region, a.validator)
        if any(not value for value in required):
            raise Refused("activation_bindings_incomplete")
        result = run_gate(plan_bin=Path(a.plan_bin), plan_json=Path(a.plan_json), scope=Path(a.scope),
            receipt=Path(a.receipt), request=Path(a.request), approval_path=Path(a.approval),
            approval_sha=a.approval_sha256, source_commit=a.source_commit, source_tree=a.source_tree,
            account_id=a.account_id, region=a.region, validator=Path(a.validator))
        print(json.dumps(result, sort_keys=True, separators=(",", ":")))
        return 0
    except Refused as exc:
        print(json.dumps({"status": "REFUSED", "reason": str(exc)}, separators=(",", ":")))
        return 2
    except Exception:
        print(json.dumps({"status": "REFUSED", "reason": "invalid_input"}, separators=(",", ":")))
        return 3

if __name__ == "__main__":
    raise SystemExit(main())

