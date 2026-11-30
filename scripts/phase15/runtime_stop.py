"""Offline-testable, narrowly scoped runtime stop protocol (candidate only).

This module deliberately has no AWS client or CLI adapter. A future reviewed
adapter must provide the EffectPort and the human must approve the exact plan.
"""
from __future__ import annotations

from dataclasses import asdict, dataclass
import hashlib
import json
import re
import time
from datetime import datetime, timedelta, timezone
from typing import Any, Protocol

ACCOUNT = "001531385091"
PROFILE = "scholarchain-readiness"
REGION = "us-east-2"
MAX_SECONDS = 900
MAX_CALLS = 160
MAX_OUTPUT = 256_000


class StopError(RuntimeError):
    def __init__(self, message: str, report: dict | None = None):
        super().__init__(message)
        self.report = report


@dataclass(frozen=True)
class Plan:
    approval_sha256: str
    account: str
    profile: str
    region: str
    admission_id: str
    autoscaling_ids: tuple[str, ...]
    services: tuple[tuple[str, str], ...]  # (cluster ARN, service ARN), exactly seven
    tasks: tuple[tuple[str, str], ...]     # (cluster ARN, task ARN), at most two
    emr_cluster_id: str
    emr_step_ids: tuple[str, ...]
    neptune_cluster_id: str
    new_interface_vpc_endpoint_ids: tuple[str, ...]  # exactly twelve
    preserved_endpoint_ids: tuple[str, ...]
    endpoint_deletion_human_confirmed: bool


class EffectPort(Protocol):
    def identity(self) -> dict: ...
    def inventory(self, plan: Plan) -> dict: ...
    def stop_admission(self, exact_id: str) -> dict: ...
    def disable_autoscaling(self, exact_ids: tuple[str, ...]) -> dict: ...
    def scale_service_zero(self, cluster: str, service: str) -> dict: ...
    def stop_task(self, cluster: str, task: str) -> dict: ...
    def emr_step_state(self, cluster: str, step: str) -> str: ...
    def cancel_emr_step(self, cluster: str, step: str) -> dict: ...
    def emr_cluster(self, cluster: str) -> dict: ...
    def set_emr_termination_protection(self, cluster: str, enabled: bool) -> dict: ...
    def terminate_emr(self, cluster: str) -> dict: ...
    def stop_neptune(self, cluster: str) -> dict: ...
    def delete_interface_endpoint(self, endpoint_id: str) -> dict: ...


def _valid_id(value: str, prefix: str) -> bool:
    return isinstance(value, str) and re.fullmatch(re.escape(prefix) + r"[A-Za-z0-9-]{3,120}", value) is not None


def plan_digest(plan: Plan) -> str:
    doc = asdict(plan)
    doc.pop("approval_sha256")
    body = json.dumps(doc, sort_keys=True, separators=(",", ":")).encode()
    return hashlib.sha256(body).hexdigest()


def validate_plan(plan: Plan) -> None:
    if (plan.account, plan.profile, plan.region) != (ACCOUNT, PROFILE, REGION):
        raise StopError("identity binding mismatch")
    if not re.fullmatch(r"[a-f0-9]{64}", plan.approval_sha256) or plan.approval_sha256 != plan_digest(plan):
        raise StopError("trusted approval hash mismatch")
    if (not isinstance(plan.admission_id, str) or not plan.admission_id.startswith("arn:aws:")
            or f":{ACCOUNT}:" not in plan.admission_id or len(plan.autoscaling_ids) > 7
            or len(set(plan.autoscaling_ids)) != len(plan.autoscaling_ids)):
        raise StopError("invalid admission/autoscaling scope")
    if len(plan.services) != 7 or len({s for _, s in plan.services}) != 7:
        raise StopError("exactly seven distinct approved services required")
    if len(plan.tasks) > 2 or len({t for _, t in plan.tasks}) != len(plan.tasks):
        raise StopError("task scope exceeds two or contains duplicates")
    if not _valid_id(plan.emr_cluster_id, "j-") or not plan.emr_step_ids or len(set(plan.emr_step_ids)) != len(plan.emr_step_ids):
        raise StopError("invalid exact EMR scope")
    if not _valid_id(plan.neptune_cluster_id, ""):
        raise StopError("invalid exact Neptune scope")
    eps = plan.new_interface_vpc_endpoint_ids
    if len(eps) != 12 or len(set(eps)) != 12 or any(not _valid_id(x, "vpce-") for x in eps):
        raise StopError("exactly twelve distinct new interface endpoints required")
    if set(eps) & set(plan.preserved_endpoint_ids):
        raise StopError("preserved endpoint overlaps deletion scope")
    if any("vpce-" not in x for x in plan.preserved_endpoint_ids):
        raise StopError("invalid preserved endpoint inventory")


def _safe_projection(value: Any) -> Any:
    """Retain state identifiers/statuses and opaque hashes; omit arbitrary bodies."""
    if isinstance(value, dict):
        safe = {}
        for key, val in value.items():
            if key.lower() in {"secret", "token", "password", "credential", "state_body", "raw_state", "config_body"}:
                continue
            if isinstance(val, (dict, list)):
                safe[key] = _safe_projection(val)
            elif isinstance(val, (str, int, float, bool)) or val is None:
                safe[key] = val
        return safe
    if isinstance(value, list):
        return [_safe_projection(v) for v in value]
    return value


def execute(plan: Plan, effects: EffectPort, *, endpoint_confirmation_hash: str | None = None,
            clock=time.monotonic, deadline_seconds: int = MAX_SECONDS,
            call_budget: int = MAX_CALLS, output_budget: int = MAX_OUTPUT) -> dict:
    validate_plan(plan)  # all static rejection precedes the first external effect
    if not (0 < deadline_seconds <= MAX_SECONDS and 1 <= call_budget <= MAX_CALLS and 256 <= output_budget <= MAX_OUTPUT):
        raise StopError("execution budget outside fixed ceiling")
    if plan.endpoint_deletion_human_confirmed and endpoint_confirmation_hash != plan.approval_sha256:
        raise StopError("endpoint deletion needs explicit invocation confirmation bound to this approval")
    started, calls, output = clock(), 0, 0
    records: list[dict] = []

    def invoke(name: str, fn, *args):
        nonlocal calls, output
        if calls >= call_budget or clock() - started >= deadline_seconds:
            raise StopError("bounded stop budget exhausted; outcome may be partial",
                            {"status": "partial-or-unknown", "complete": False, "operations": records, "calls": calls})
        calls += 1
        try:
            result = fn(*args)
        except Exception as exc:
            records.append({"operation": name, "result": "unknown; no retry"})
            raise StopError(f"{name} outcome unknown; no automatic retry",
                            {"status": "partial-or-unknown", "complete": False, "operations": records, "calls": calls}) from exc
        safe = _safe_projection(result)
        output += len(json.dumps(safe, default=str).encode())
        if output > output_budget:
            raise StopError("safe output budget exceeded; outcome may be partial",
                            {"status": "partial-or-unknown", "complete": False, "operations": records, "calls": calls})
        records.append({"operation": name, "result": safe})
        return result

    identity = invoke("identity", effects.identity)
    if (identity.get("Account"), identity.get("Profile"), identity.get("Region")) != (ACCOUNT, PROFILE, REGION):
        raise StopError("runtime identity mismatch; no mutation issued")
    before = invoke("inventory-before", effects.inventory, plan)
    # Forward order disables intake and scaling before reducing compute.
    invoke("stop-admission", effects.stop_admission, plan.admission_id)
    if plan.autoscaling_ids:
        invoke("disable-autoscaling", effects.disable_autoscaling, plan.autoscaling_ids)
    for cluster, service in plan.services:
        invoke("service-zero", effects.scale_service_zero, cluster, service)
    for cluster, task in plan.tasks:
        invoke("stop-task", effects.stop_task, cluster, task)
    for step in plan.emr_step_ids:
        state = invoke("emr-step-state", effects.emr_step_state, plan.emr_cluster_id, step)
        if state in {"PENDING", "RUNNING", "CANCEL_PENDING"}:
            invoke("cancel-emr-step", effects.cancel_emr_step, plan.emr_cluster_id, step)
        elif state not in {"CANCELLED", "COMPLETED", "FAILED", "INTERRUPTED"}:
            raise StopError("unknown EMR step state; stopping without retry")
    emr = invoke("emr-state", effects.emr_cluster, plan.emr_cluster_id)
    if emr.get("state") not in {"TERMINATED", "TERMINATED_WITH_ERRORS"}:
        if emr.get("terminationProtection") is True:
            invoke("disable-emr-termination-protection", effects.set_emr_termination_protection, plan.emr_cluster_id, False)
        invoke("terminate-emr", effects.terminate_emr, plan.emr_cluster_id)
        # This port call must return a terminal observation or the route fails closed.
        terminal = invoke("emr-terminal-observation", effects.emr_cluster, plan.emr_cluster_id)
        if terminal.get("state") not in {"TERMINATED", "TERMINATED_WITH_ERRORS"}:
            raise StopError("EMR termination not terminal; shutdown incomplete")
    np = invoke("neptune-stop", effects.stop_neptune, plan.neptune_cluster_id)
    if not isinstance(np, dict) or np.get("state") not in {"stopping", "stopped", "already-stopped"}:
        raise StopError("Neptune stop unconfirmed; shutdown incomplete")
    if np.get("state") == "stopped" and isinstance(np.get("observedStopTimeUtc"), str):
        try:
            stopped_at = datetime.fromisoformat(np["observedStopTimeUtc"].replace("Z", "+00:00"))
            if stopped_at.tzinfo is None:
                raise ValueError
            np["autorestartDeadlineUtc"] = (stopped_at.astimezone(timezone.utc) + timedelta(days=7)).isoformat().replace("+00:00", "Z")
        except ValueError:
            raise StopError("Neptune stopped but its observed UTC stop time is invalid; deadline unrecorded")
    endpoints_deleted = False
    if plan.endpoint_deletion_human_confirmed:
        # Ensure after-state proves compute drained before the destructive network step.
        after_compute = invoke("inventory-before-endpoint-delete", effects.inventory, plan)
        if not after_compute.get("compute_drained") or not after_compute.get("evidence_durable"):
            raise StopError("endpoint deletion preconditions unproven")
        for endpoint in plan.new_interface_vpc_endpoint_ids:
            invoke("delete-approved-interface-endpoint", effects.delete_interface_endpoint, endpoint)
        endpoints_deleted = True
    after = invoke("inventory-after", effects.inventory, plan)
    return {"status": "shutdown-requested" if endpoints_deleted else "compute-stopped-endpoints-retained",
            "complete": True, "endpointDeletionPerformed": endpoints_deleted,
            "before": _safe_projection(before), "after": _safe_projection(after), "operations": records,
            "calls": calls, "elapsedSeconds": clock() - started}
