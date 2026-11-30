#!/usr/bin/env python3
"""Fail-closed validation for distinct Phase 12 plan and apply approvals."""
import argparse
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation
import hashlib
import json
import re
import stat
import sys
from pathlib import Path

MAX = 64 * 1024
MAX_BINARY = 1024 * 1024 * 1024
MAX_PLAN_JSON = 50 * 1024 * 1024
MAX_PRIVATE_LOADER_CONFIG = 64 * 1024
HEX = re.compile(r"^[0-9a-f]{64}$")
GIT = re.compile(r"^[0-9a-f]{40}$")
COORDINATOR_PLAN_STATUS = "COORDINATOR_AUTHORIZED_KNOWN_STATE_REFRESH_PLAN_ONLY"
COORDINATOR_DECISION_SCHEMA = "scholarchain.phase12.coordinator-plan-decision.v1"
COORDINATOR_STANDING_AUTHORITY_REFERENCE = "coordinator-reported standing user direction in receipt timestamped 2026-11-25T17:50:54Z"


class Invalid(ValueError):
    pass


def _strict_json_equal(actual, expected):
    if type(actual) is not type(expected):
        return False
    if type(expected) is dict:
        return set(actual) == set(expected) and all(_strict_json_equal(actual[key], expected[key]) for key in expected)
    if type(expected) is list:
        return len(actual) == len(expected) and all(_strict_json_equal(a, e) for a, e in zip(actual, expected))
    return actual == expected


def validate_plan_authority(approval, mode, backend_schema):
    """Fail-closed mode/kind/state/refresh policy; returns the plan runtime and refresh choice."""
    if type(approval) is not dict:
        raise Invalid("approval must be an object")
    kind, status = approval.get("kind"), approval.get("status")
    if mode == "apply":
        if kind != "PHASE12_APPLY" or status != "HUMAN_APPROVED_EXACT_SAVED_PLAN_APPLY":
            raise Invalid("wrong apply approval kind or status")
        return {"first_use": False, "known_state_refresh": False, "refresh": False, "runtime": approval.get("max_runtime_seconds")}
    if mode != "plan":
        raise Invalid("unknown approval mode")
    if kind == "PHASE12_FIRST_USE_PLAN":
        if status != "HUMAN_APPROVED_ABSENT_STATE_PLAN_ONLY" or backend_schema != "scholarchain.phase12.backend-state.v2":
            raise Invalid("first-use plan requires its absent-state approval and receipt")
        runtime, refresh = 600, False
    elif kind == "PHASE12_PLAN":
        if status != "HUMAN_APPROVED_PLAN_ONLY" or backend_schema != "scholarchain.phase12.backend-state.v1":
            raise Invalid("legacy plan requires its existing-state approval and receipt")
        runtime, refresh = 600, False
    elif kind == "PHASE12_KNOWN_STATE_REFRESH_PLAN":
        if (status not in ("HUMAN_APPROVED_KNOWN_STATE_REFRESH_PLAN_ONLY", COORDINATOR_PLAN_STATUS)
                or backend_schema != "scholarchain.phase12.backend-state.v1"
                or approval.get("refresh_authorized") is not True):
            raise Invalid("known-state refresh requires explicit refresh authority and existing-state receipt")
        if status == COORDINATOR_PLAN_STATUS and (
                type(approval.get("coordinator_decision_path")) is not str
                or type(approval.get("coordinator_decision_sha256")) is not str):
            raise Invalid("coordinator plan-only status requires an exact external decision record")
        runtime, refresh = 1200, True
    else:
        raise Invalid("wrong plan approval kind")
    maximum = approval.get("max_runtime_seconds")
    if type(maximum) is not int or not 1 <= maximum <= runtime:
        raise Invalid("plan runtime exceeds kind-specific bound")
    return {"first_use": kind == "PHASE12_FIRST_USE_PLAN",
            "known_state_refresh": kind == "PHASE12_KNOWN_STATE_REFRESH_PLAN",
            "refresh": refresh, "runtime": maximum}


def pairs(items):
    out = {}
    for key, value in items:
        if key in out:
            raise Invalid("duplicate JSON key")
        out[key] = value
    return out


def read(path):
    p = Path(path)
    info = p.lstat()
    if not stat.S_ISREG(info.st_mode) or info.st_size > MAX:
        raise Invalid("approval or identity is not a bounded regular file")
    data = p.read_bytes()
    if len(data) > MAX:
        raise Invalid("approval file too large")
    return data


def obj(path):
    try:
        return json.loads(read(path).decode("utf-8"), object_pairs_hook=pairs,
                          parse_constant=lambda _: (_ for _ in ()).throw(Invalid("invalid JSON number")))
    except (UnicodeError, json.JSONDecodeError) as exc:
        raise Invalid("invalid approval JSON") from exc


def coordinator_request_projection(approval):
    """Canonical request bytes exclude only their external decision reference."""
    return {key: value for key, value in approval.items()
            if key not in {"coordinator_decision_path", "coordinator_decision_sha256"}}


def verify_coordinator_plan_decision(approval):
    """Bind coordinator plan authority to one separately hashed, exact request record."""
    raw_path = approval.get("coordinator_decision_path")
    digest = approval.get("coordinator_decision_sha256")
    if type(raw_path) is not str or type(digest) is not str or not HEX.fullmatch(digest):
        raise Invalid("coordinator plan decision requires an absolute record path and SHA-256")
    path = Path(raw_path)
    if not path.is_absolute():
        raise Invalid("coordinator plan decision requires an absolute record path and SHA-256")
    for part in (path, *path.parents):
        if part.is_symlink() or (hasattr(part, "is_junction") and part.is_junction()):
            raise Invalid("coordinator plan decision path contains a reparse component")
    try:
        if not stat.S_ISREG(path.lstat().st_mode) or path.stat().st_size > MAX:
            raise Invalid("coordinator decision must be a bounded regular file")
    except OSError as exc:
        raise Invalid("coordinator decision file is unavailable") from exc
    if sha(path) != digest:
        raise Invalid("coordinator plan decision record hash mismatch")
    decision = obj(path)
    expected = {"schema", "decision_kind", "approval_status", "authority_source",
                "standing_authority_reference", "human_personally_reviewed_request",
                "request_binding", "request_binding_sha256"}
    if type(decision) is not dict or set(decision) != expected:
        raise Invalid("coordinator plan decision schema is incomplete")
    if (decision["schema"] != COORDINATOR_DECISION_SCHEMA
            or decision["decision_kind"] != "PHASE12_KNOWN_STATE_REFRESH_PLAN_ONLY"
            or decision["approval_status"] != COORDINATOR_PLAN_STATUS
            or decision["authority_source"] != "COORDINATOR_REPORTED_STANDING_USER_DIRECTION"
            or decision["standing_authority_reference"] != COORDINATOR_STANDING_AUTHORITY_REFERENCE
            or decision["human_personally_reviewed_request"] is not False):
        raise Invalid("coordinator decision is not the bounded plan-only authority record")
    projection = coordinator_request_projection(approval)
    canonical = json.dumps(projection, sort_keys=True, separators=(",", ":"), ensure_ascii=False, allow_nan=False).encode("utf-8")
    if (decision["request_binding"] != projection
            or type(decision["request_binding_sha256"]) is not str
            or not HEX.fullmatch(decision["request_binding_sha256"])
            or hashlib.sha256(canonical).hexdigest() != decision["request_binding_sha256"]):
        raise Invalid("coordinator decision does not bind the exact canonical plan request")
    if (projection.get("kind") != "PHASE12_KNOWN_STATE_REFRESH_PLAN"
            or projection.get("status") != COORDINATOR_PLAN_STATUS
            or projection.get("refresh_authorized") is not True):
        raise Invalid("coordinator decision request is not known-state plan-only")


def json_limited(path, limit):
    p = Path(path)
    info = p.lstat()
    if not stat.S_ISREG(info.st_mode) or info.st_size > limit:
        raise Invalid("plan or review is not a bounded regular file")
    try:
        return json.loads(p.read_bytes().decode("utf-8"), object_pairs_hook=pairs,
                          parse_constant=lambda _: (_ for _ in ()).throw(Invalid("invalid JSON number")))
    except (UnicodeError, json.JSONDecodeError) as exc:
        raise Invalid("invalid plan or review JSON") from exc


def sha(path):
    p = Path(path)
    info = p.lstat()
    if not stat.S_ISREG(info.st_mode) or info.st_size > MAX_BINARY:
        raise Invalid("tool binary is not a bounded regular file")
    h = hashlib.sha256()
    with p.open("rb") as stream:
        for block in iter(lambda: stream.read(1024 * 1024), b""):
            h.update(block)
    return h.hexdigest()


def config_hash(root):
    root = Path(root)
    if any(any(root.glob(pattern)) for pattern in ("*.auto.tfvars", "*.auto.tfvars.json", "terraform.tfvars", "terraform.tfvars.json")):
        raise Invalid("implicit Terraform tfvars are prohibited")
    files = sorted([*root.glob("*.tf"), *root.glob("*.tf.json")], key=lambda p: p.name)
    if not files:
        raise Invalid("Terraform configuration files missing")
    entries = [(path.name, path) for path in files]
    dependency = root.parent.parent.parent / "scripts" / "phase14" / "private_loader_bootstrap.py"
    entries.append(("@scripts/phase14/private_loader_bootstrap.py", dependency))
    h = hashlib.sha256()
    for name, path in sorted(entries, key=lambda item: item[0]):
        try:
            info = path.lstat()
        except OSError:
            raise Invalid("Terraform configuration input missing") from None
        if not stat.S_ISREG(info.st_mode):
            raise Invalid("Terraform configuration input is unsafe")
        if name == "@scripts/phase14/private_loader_bootstrap.py" and info.st_size > MAX_PRIVATE_LOADER_CONFIG:
            raise Invalid("pinned private-loader configuration dependency is oversized")
        data = path.read_bytes()
        encoded = name.encode("utf-8")
        h.update(len(encoded).to_bytes(4, "big") + encoded + len(data).to_bytes(8, "big") + data)
    return h.hexdigest()


def _walk_planned_resources(module):
    for row in module.get("resources", []):
        if type(row) is dict:
            yield row
    for child in module.get("child_modules", []):
        if type(child) is dict:
            yield from _walk_planned_resources(child)


def _zero_task_address_resource_type(address):
    if address.startswith("module.runtime_secret_metadata.aws_secretsmanager_secret."):
        return "aws_secretsmanager_secret"
    if address.startswith("module.runtime_secret_bootstrap_iam.aws_iam_role_policy."):
        return "aws_iam_role_policy"
    return address.split(".", 1)[0]


def verify_metadata_stage_target(manifest, source_sha, account, region, plan_sha, plan_json_path):
    fields = {"schema", "source_sha", "account", "region", "plan_sha256", "plan_json_sha256",
              "desired_role_counts", "metadata_create_addresses"}
    if type(manifest) is not dict or set(manifest) != fields:
        raise Invalid("metadata-only stage descriptor schema invalid")
    if (manifest["schema"] != "scholarchain.phase12.metadata-only-stage.v1"
            or (manifest["source_sha"], manifest["account"], manifest["region"]) != (source_sha, account, region)
            or manifest["plan_sha256"] != plan_sha or manifest["plan_json_sha256"] != sha(plan_json_path)):
        raise Invalid("metadata-only descriptor plan/source/target binding mismatch")
    plan = json_limited(plan_json_path, MAX_PLAN_JSON)
    root = plan.get("planned_values", {}).get("root_module")
    if type(root) is not dict:
        raise Invalid("metadata-only plan desired service inventory missing")
    roles = ("query", "graph", "vector", "ranking", "synthesis", "verification", "worker")
    counts = {}
    for row in _walk_planned_resources(root):
        address = row.get("address")
        match = re.search(r'aws_ecs_service\.service\["(query|graph|vector|ranking|synthesis|verification|worker)"\]$', address or "")
        if match:
            value = row.get("values")
            desired = value.get("desired_count") if type(value) is dict else None
            if type(desired) is not int or match.group(1) in counts:
                raise Invalid("metadata-only service desired count malformed or duplicated")
            counts[match.group(1)] = desired
    if counts != {role: 0 for role in roles} or manifest["desired_role_counts"] != counts:
        raise Invalid("metadata-only stage requires exactly seven desired-zero ECS services")
    changes = plan.get("resource_changes")
    if type(changes) is not list or len(changes) > 10000:
        raise Invalid("metadata-only saved-plan action inventory invalid")
    allowed_creates = {
        "aws_iam_role": {"aws_iam_role.deployment[0]"},
        "aws_iam_role_policy": {
            "module.runtime_secret_bootstrap_iam.aws_iam_role_policy.metadata_creator[0]",
            "module.runtime_secret_bootstrap_iam.aws_iam_role_policy.metadata_creator_kms[0]",
        },
    }
    metadata_creates = []
    for row in changes:
        if type(row) is not dict or type(row.get("change")) is not dict:
            raise Invalid("metadata-only saved-plan action row invalid")
        kind, address = row.get("type"), row.get("address")
        actions = row["change"].get("actions")
        if kind == "aws_secretsmanager_secret_version":
            raise Invalid("metadata-only stage cannot create a secret version")
        if actions == ["no-op"] or (row.get("mode") == "data" and actions == ["read"]):
            continue
        if kind == "aws_secretsmanager_secret" and actions == ["create"] and type(address) is str and address.startswith("module.runtime_secret_metadata.aws_secretsmanager_secret.metadata["):
            metadata_creates.append(address)
            continue
        if type(kind) is str and kind in allowed_creates and actions == ["create"] and address in allowed_creates[kind]:
            continue
        raise Invalid("metadata-only plan contains an unapproved resource type or effect")
    metadata_creates = sorted(metadata_creates)
    if not 29 <= len(metadata_creates) <= 40 or manifest["metadata_create_addresses"] != metadata_creates:
        raise Invalid("metadata-only descriptor physical inventory differs from saved plan")
    return manifest


def apply_runtime_limit_for_manifest(manifest):
    return 1800 if type(manifest) is dict and manifest.get("schema") in (
        ZERO_TASK_DASHBOARD_STAGE_SCHEMA, EMR_ONLY_STAGE_SCHEMA, EMR_FIRST_STAGE_SCHEMA
    ) else 900


ZERO_TASK_STAGE_SCHEMA = "scholarchain.phase12.zero-task-prerequisite-stage.v1"
ZERO_TASK_GRAPH_SEAL_STAGE_SCHEMA = "scholarchain.phase12.zero-task-graph-seal-stage.v1"
BUDGET_MONITOR_STAGE_SCHEMA = "scholarchain.phase12.budget-monitor-stage.v1"
EMR_ONLY_STAGE_SCHEMA = "scholarchain.phase12.emr-only-prerequisite-stage.v1"
EMR_FIRST_STAGE_SCHEMA = "scholarchain.phase12.emr-first-prerequisite-stage.v1"
ONEOFF_VERIFICATION_STAGE_SCHEMA = "scholarchain.phase12.oneoff-verification-prerequisite-zero-tasks.v1"
ONEOFF_VERIFICATION_ROLE_NAMES = ("query", "graph", "vector", "ranking", "synthesis", "verification", "worker")
ONEOFF_VERIFICATION_IMAGE_LEAF = "sha256:241dd6a18e90ca516de48c209bc40ad31838c264c81ab763480b676be4af580e"
ONEOFF_VERIFICATION_CONFIG_SHA256 = "0644a0534d0d2fae0ac5af1cbfc1ec4bbe54f368e0fdcad87da41b40bc4fcf04"
ONEOFF_VERIFICATION_RUNNER_SHA256 = "b4d81d05bb5f658a11c06d5d8f8fd66e50abba59496999c09792eb7006abe1e8"
ONEOFF_VERIFICATION_TASK_ADDRESS = "aws_ecs_task_definition.verification_smoke[0]"
ONEOFF_VERIFICATION_SG_ADDRESS = "aws_security_group.verification_smoke[0]"
ONEOFF_VERIFICATION_EGRESS_ADDRESS = "aws_vpc_security_group_egress_rule.verification_smoke_https[0]"
ONEOFF_RETIRED_EMR_ID = "j-00092022ONU8QK8SSUTC"
ONEOFF_VERIFICATION_REQUIRED_CREATES = {
    ONEOFF_VERIFICATION_TASK_ADDRESS: "aws_ecs_task_definition",
    ONEOFF_VERIFICATION_SG_ADDRESS: "aws_security_group",
    ONEOFF_VERIFICATION_EGRESS_ADDRESS: "aws_vpc_security_group_egress_rule",
}
EMR_FIRST_ENDPOINT_NAMES = ("ecr.api", "ecr.dkr", "logs", "secretsmanager", "sqs", "s3vectors", "sts")
EMR_FIRST_STS_ENDPOINT_NAMES = ("sts",)
EMR_FIRST_ENDPOINT_CHOICES = (EMR_FIRST_STS_ENDPOINT_NAMES, EMR_FIRST_ENDPOINT_NAMES)
EMR_FIRST_SECURITY_RULE_ADDRESSES = frozenset({
    "aws_vpc_security_group_egress_rule.emr_core_endpoint[0]",
    "aws_vpc_security_group_egress_rule.emr_core_s3_gateway[0]",
    "aws_vpc_security_group_egress_rule.emr_core_service_access[0]",
    "aws_vpc_security_group_egress_rule.emr_core_to_primary[0]",
    "aws_vpc_security_group_egress_rule.emr_core_to_self[0]",
    "aws_vpc_security_group_egress_rule.emr_primary_endpoint[0]",
    "aws_vpc_security_group_egress_rule.emr_primary_service_access[0]",
    "aws_vpc_security_group_egress_rule.emr_primary_to_core[0]",
    "aws_vpc_security_group_egress_rule.emr_primary_to_self[0]",
    "aws_vpc_security_group_egress_rule.emr_s3_gateway[0]",
    "aws_vpc_security_group_egress_rule.emr_service_access_core[0]",
    "aws_vpc_security_group_egress_rule.emr_service_access_primary[0]",
    "aws_vpc_security_group_ingress_rule.emr_core_from_primary[0]",
    "aws_vpc_security_group_ingress_rule.emr_core_self[0]",
    "aws_vpc_security_group_ingress_rule.emr_core_service_access[0]",
    "aws_vpc_security_group_ingress_rule.emr_primary_from_core[0]",
    "aws_vpc_security_group_ingress_rule.emr_primary_self[0]",
    "aws_vpc_security_group_ingress_rule.emr_primary_service_access[0]",
    "aws_vpc_security_group_ingress_rule.emr_service_access_core[0]",
    "aws_vpc_security_group_ingress_rule.emr_service_access_primary[0]",
    "aws_vpc_security_group_ingress_rule.endpoint_emr_core[0]",
    "aws_vpc_security_group_ingress_rule.endpoint_emr_primary[0]",
})
EMR_ONLY_CREATE_ADDRESS = re.compile(
    r'(?:aws_emr_(?:cluster|security_configuration|managed_scaling_policy)\.main\[0\]'
    r'|aws_security_group\.emr_(?:primary|core|service_access)\[0\]'
    r'|aws_iam_role\.emr_(?:service|ec2)\[0\]'
    r'|aws_iam_instance_profile\.emr\[0\]'
    r'|aws_iam_role_policy\.emr_(?:service|node)\[0\]'
    r'|aws_vpc_security_group_(?:ingress|egress)_rule\.(?:emr_[a-z_]+|endpoint_emr_(?:primary|core))\[0\]'
    r'|aws_vpc_endpoint\.interface\["sts"\])\Z')
ZERO_TASK_DASHBOARD_STAGE_SCHEMA = "scholarchain.phase12.zero-task-dashboard-stage.v1"
REVIEWED_DASHBOARD = {
    "address": "aws_cloudwatch_dashboard.main",
    "name": "scholarchain-course",
    "name_expression": "local.name",
    "before_body_sha256": "c29d4b610c2bc486f60f49a44d5ec340f17d5ed0eec92ed1467de6f8a6b1bfe8",
    "after_body_unknown": True,
    "after_body_sha256": None,
}
REVIEWED_NEPTUNE_ALARMS = {
    "aws_cloudwatch_metric_alarm.neptune_cpu[0]": {
        "alarm_name": "scholarchain-course-neptune-cpu-high",
        "namespace": "AWS/Neptune", "metric_name": "CPUUtilization", "statistic": "Average",
        "period": 300, "evaluation_periods": 2, "threshold": 80,
        "comparison_operator": "GreaterThanOrEqualToThreshold", "treat_missing_data": "breaching",
    },
    "aws_cloudwatch_metric_alarm.neptune_memory[0]": {
        "alarm_name": "scholarchain-course-neptune-freeable-memory-low",
        "namespace": "AWS/Neptune", "metric_name": "FreeableMemory", "statistic": "Minimum",
        "period": 300, "evaluation_periods": 2, "threshold": 536870912,
        "comparison_operator": "LessThanThreshold", "treat_missing_data": "breaching",
    },
}
REVIEWED_NEPTUNE_ALARM_UNKNOWN = {
    "arn": True,
    "dimensions": True,
    "evaluate_low_sample_count_percentiles": True,
    "evaluation_criteria": [],
    "evaluation_window": [],
    "id": True,
    "metric_query": [],
    "tags": {},
    "tags_all": {},
    "warm_up_configuration": [],
}
REVIEWED_NEPTUNE_ALARM_AFTER_KEYS = frozenset({
    "actions_enabled", "alarm_actions", "alarm_description", "alarm_name", "comparison_operator",
    "datapoints_to_alarm", "evaluation_criteria", "evaluation_interval", "evaluation_periods",
    "evaluation_window", "extended_statistic", "insufficient_data_actions", "metric_name",
    "metric_query", "namespace", "ok_actions", "period", "region", "statistic", "tags",
    "tags_all", "threshold", "threshold_metric_id", "treat_missing_data", "unit",
    "warm_up_configuration",
})
REVIEWED_NEPTUNE_ALARM_AFTER_SHA256 = {
    "aws_cloudwatch_metric_alarm.neptune_cpu[0]": "ffe06c53739a2645b1cdbd9fadde0698a6c943ef7d40b8ecdaef8713da3514bc",
    "aws_cloudwatch_metric_alarm.neptune_memory[0]": "814cd65610559fed927cf566664de7041a7b25e8a0ab81f1b57f18caca599db6",
}
REVIEWED_NEPTUNE_ALARM_TAGS = {
    "CostCenter": "course-project",
    "Course": "CS441",
    "Environment": "course",
    "Expires": "human-managed",
    "GitSHA": "8780c115d5ac27563ab692809d8c61dc77ed337c",
    "Owner": "scholarchain",
    "Project": "scholarchain",
}
ZERO_TASK_PREREQUISITE_PATTERNS = (
    re.compile(r'aws_neptune_(?:subnet_group|cluster_parameter_group|parameter_group|cluster|cluster_instance)\.main(?:\[0\])?\Z'),
    re.compile(r'aws_vpc_endpoint\.(?:s3|dynamodb)\Z'),
    re.compile(r'aws_vpc_endpoint\.interface\["(?:ecr\.api|ecr\.dkr|logs|secretsmanager|sqs|s3vectors|bedrock|bedrock-runtime|states)"\]\Z'),
    re.compile(r'aws_security_group\.neptune\Z'),
    re.compile(r'aws_vpc_security_group_(?:ingress|egress)_rule\.(?:tasks_neptune|endpoint_tasks|tasks_endpoint|tasks_s3_gateway|tasks_dynamodb_gateway)\[0\]\Z'),
    re.compile(r'aws_iam_role\.(?:execution|neptune_s3_loader|neptune_loader_caller|vector_ingestion_writer|deployment)(?:\[0\])?\Z'),
    re.compile(r'aws_iam_role\.task\["(?:query|graph|vector|ranking|synthesis|verification|worker)"\]\Z'),
    re.compile(r'aws_iam_role_policy\.(?:execution|graph_reader|vector_reader|vector_writer|worker_semantic_text_and_vectors|worker_contract|query_contract|ranking_query_session_read|bedrock_runtime|bedrock_embedding|neptune_s3_loader|neptune_loader_caller|published_object_reads|workflow_dispatch|workflow|deployment)(?:\[0\])?\Z'),
    re.compile(r'module\.runtime_secret_bootstrap_iam\.aws_iam_role_policy\.(?:metadata_creator|metadata_creator_kms|secret_publisher|publisher_kms|execution_secret_cmk)\[0\]\Z'),
    re.compile(r'aws_ecs_cluster\.main\Z'),
    re.compile(r'aws_ecs_task_definition\.service\["(?:query|graph|vector|ranking|synthesis|verification|worker)"\]\Z'),
    re.compile(r'aws_ecs_service\.service\["(?:query|graph|vector|ranking|synthesis|verification|worker)"\]\Z'),
    re.compile(r'aws_service_discovery_private_dns_namespace\.runtime\Z'),
    re.compile(r'aws_service_discovery_service\.runtime\["(?:query|graph|vector|ranking|synthesis|verification|worker)"\]\Z'),
    re.compile(r'aws_cloudwatch_log_group\.app\["(?:query|graph|vector|ranking|synthesis|verification|worker)"\]\Z'),
    re.compile(r'aws_ecr_repository\.app\["(?:query|graph|vector|ranking|synthesis|verification|worker)"\]\Z'),
    re.compile(r'module\.runtime_secret_metadata\.aws_secretsmanager_secret\.metadata\["[A-Za-z0-9/_-]{1,160}"\]\Z'),
)


def _planned_bucket_arns(plan):
    root = plan.get("planned_values", {}).get("root_module")
    if type(root) is not dict:
        raise Invalid("campaign seal plan lacks planned bucket inventory")
    found = {}
    for row in _walk_planned_resources(root):
        address = row.get("address")
        if row.get("type") == "aws_s3_bucket" and address in ('aws_s3_bucket.lake["raw"]', 'aws_s3_bucket.lake["artifacts"]', 'aws_s3_bucket.lake["graph"]'):
            values = row.get("values")
            name = values.get("bucket") if type(values) is dict else None
            arn = values.get("arn") if type(values) is dict else None
            if type(name) is not str or not re.fullmatch(r"[a-z0-9.-]{3,63}", name) or arn != f"arn:aws:s3:::{name}":
                raise Invalid("campaign seal planned bucket identity is malformed")
            found[address.rsplit('["', 1)[1][:-2]] = {"name": name, "arn": arn}
    if set(found) != {"raw", "artifacts", "graph"}:
        raise Invalid("campaign seal plan lacks raw, artifacts, or graph bucket")
    return found








def _verify_loader_publish_receipt(graph_seal, plan):
    expected_fields = {"run_id", "source_prefixes", "publication_receipt_path",
                       "publication_receipt_sha256", "policy_update_address"}
    if type(graph_seal) is not dict or set(graph_seal) != expected_fields:
        raise Invalid("graph seal receipt binding schema invalid")
    run_id = graph_seal["run_id"]
    path_value, digest = graph_seal["publication_receipt_path"], graph_seal["publication_receipt_sha256"]
    if (type(run_id) is not str or not re.fullmatch(r"[A-Za-z0-9._=-]{1,128}", run_id)
            or type(path_value) is not str or type(digest) is not str or not HEX.fullmatch(digest)
            or graph_seal["policy_update_address"] != 'aws_s3_bucket_policy.tls["graph"]'):
        raise Invalid("graph seal run, path, hash, or planned address binding invalid")
    path = Path(path_value)
    if (not path.is_absolute() or path.is_symlink() or not path.is_file()
            or path.stat().st_size > MAX or sha(path) != digest):
        raise Invalid("graph loader publish receipt path/hash mismatch")
    receipt = json_limited(path, MAX)
    if (type(receipt) is not dict or receipt.get("mode") != "publish"
            or receipt.get("loadStatus") != "PUBLISHED_UNSEALED"
            or receipt.get("runId") != run_id
            or type(receipt.get("batchReceipts")) is not list
            or not 1 <= len(receipt["batchReceipts"]) <= 256
            or type(receipt.get("publishedArtifacts")) is not list
            or len(receipt["publishedArtifacts"]) != len(receipt["batchReceipts"])):
        raise Invalid("graph loader receipt is not a bounded publish-stage result")
    graph_bucket = _planned_bucket_arns(plan)["graph"]["name"]
    prefixes, artifact_sets = [], []
    for index, batch in enumerate(receipt["batchReceipts"]):
        if (type(batch) is not dict or batch.get("batchIndex") != index
                or batch.get("loadStatus") != "PUBLISHED_UNSEALED"
                or batch.get("loadTaskId") != ""
                or type(batch.get("vertices")) is not int or batch["vertices"] < 0
                or type(batch.get("edges")) is not int or batch["edges"] < 0):
            raise Invalid("graph loader batch is not an unsealed publish-only record")
        vertex_hash, edge_hash = batch.get("vertexCsvSha256"), batch.get("edgeCsvSha256")
        if (type(vertex_hash) is not str or not HEX.fullmatch(vertex_hash)
                or type(edge_hash) is not str or not HEX.fullmatch(edge_hash)):
            raise Invalid("graph loader batch CSV digest invalid")
        content_hash = hashlib.sha256(f"{vertex_hash}:{edge_hash}".encode("ascii")).hexdigest()
        prefix = f"graph/neptune-load/run_id={run_id}/content={content_hash}/"
        if batch.get("sourcePrefix") != prefix:
            raise Invalid("graph loader source prefix is not bound to current run and CSV content hashes")
        artifacts = batch.get("publishedArtifacts")
        if type(artifacts) is not dict or set(artifacts) != {"vertices", "edges", "applicationManifest"}:
            raise Invalid("graph loader batch artifact map invalid")
        for label, suffix, expected_hash in (("vertices", "vertices.csv", vertex_hash),
                                             ("edges", "edges.csv", edge_hash)):
            ref = artifacts[label]
            if (type(ref) is not dict or set(ref) != {"uri", "versionId", "sha256", "bytes"}
                    or ref.get("uri") != f"s3://{graph_bucket}/{prefix}{suffix}"
                    or type(ref.get("versionId")) is not str or not ref["versionId"] or ref["versionId"] == "null"
                    or ref.get("sha256") != expected_hash
                    or type(ref.get("bytes")) is not int or ref["bytes"] <= 0):
                raise Invalid("graph loader CSV artifact lacks exact URI/version/hash/bytes")
        app = artifacts["applicationManifest"]
        if (type(app) is not dict or set(app) != {"uri", "versionId", "sha256", "bytes"}
                or app.get("uri") != f"s3://{graph_bucket}/graph/neptune-load-manifests/run_id={run_id}/{content_hash}.json"
                or type(app.get("versionId")) is not str or not app["versionId"] or app["versionId"] == "null"
                or type(app.get("sha256")) is not str or not HEX.fullmatch(app["sha256"])
                or type(app.get("bytes")) is not int or app["bytes"] <= 0):
            raise Invalid("graph loader application-manifest artifact binding invalid")
        prefixes.append(prefix)
        artifact_sets.append(artifacts)
    if (len(set(prefixes)) != len(prefixes) or graph_seal["source_prefixes"] != sorted(prefixes)
            or not _strict_json_equal(receipt["publishedArtifacts"], artifact_sets)):
        raise Invalid("graph loader receipt batches differ from exact source-prefix inventory")
    return sorted(prefixes)


def _verify_graph_bucket_policy_update(row, prefixes, plan):
    change = row["change"]
    before, after = change.get("before"), change.get("after")
    if (row.get("mode") != "managed" or type(before) is not dict or type(after) is not dict
            or change.get("replace_paths") not in (None, [])
            or type(before.get("policy")) is not str or type(after.get("policy")) is not str
            or (type(change.get("after_unknown")) is dict and change["after_unknown"].get("policy") is True)):
        raise Invalid("graph bucket policy update is not a non-replacing known policy edit")
    try:
        old_doc, new_doc = json.loads(before["policy"]), json.loads(after["policy"])
    except Exception:
        raise Invalid("graph bucket policy JSON is malformed") from None
    if (type(old_doc) is not dict or type(new_doc) is not dict
            or old_doc.get("Version") != "2012-10-17" or new_doc.get("Version") != "2012-10-17"
            or type(old_doc.get("Statement")) is not list or type(new_doc.get("Statement")) is not list):
        raise Invalid("graph bucket policy shape is unsupported")
    graph = _planned_bucket_arns(plan)["graph"]
    required = {"Sid": "DenyMutationOfAcceptedNeptuneSource", "Effect": "Deny", "Principal": "*",
                "Action": ["s3:PutObject", "s3:DeleteObject", "s3:DeleteObjectVersion"],
                "Resource": [f"{graph['arn']}/{prefix}*" for prefix in prefixes]}
    old_statements, new_statements = old_doc["Statement"], new_doc["Statement"]
    if (len(new_statements) != len(old_statements) + 1
            or not _strict_json_equal(new_statements[:len(old_statements)], old_statements)
            or not _strict_json_equal(new_statements[-1], required)):
        raise Invalid("graph bucket policy must append only the exact accepted-source prefix deny")



def _emr_first_endpoint_names_for_addresses(addresses):
    if type(addresses) is not list:
        raise Invalid("EMR-first descriptor must select the exact STS-only or seven-endpoint set")
    for names in EMR_FIRST_ENDPOINT_CHOICES:
        expected = sorted(f'aws_vpc_endpoint.interface["{name}"]' for name in names)
        if addresses == expected:
            return names
    raise Invalid("EMR-first descriptor must select the exact STS-only or seven-endpoint set")


def _verify_emr_first_endpoints(resources, region, endpoint_names=EMR_FIRST_ENDPOINT_NAMES):
    if endpoint_names not in EMR_FIRST_ENDPOINT_CHOICES:
        raise Invalid("EMR-first stage permits only the exact STS-only or seven-endpoint set")
    expected_addresses = tuple(f'aws_vpc_endpoint.interface["{name}"]' for name in endpoint_names)
    actual_addresses = tuple(sorted(address for address, row in resources.items()
                                    if type(address) is str and address.startswith('aws_vpc_endpoint.interface[')))
    if set(actual_addresses) != set(expected_addresses):
        if endpoint_names == EMR_FIRST_ENDPOINT_NAMES:
            raise Invalid("EMR-first stage requires exactly the seven selected interface endpoints")
        raise Invalid("EMR-first STS-only stage requires exactly the descriptor-selected STS endpoint")
    vpc = resources.get("aws_vpc.main")
    sg = resources.get("aws_security_group.endpoint")
    app_subnets = [(address, row) for address, row in resources.items()
                   if type(address) is str and address.startswith("aws_subnet.app[") and address.endswith("]")]
    subnet_keys = {match.group(1) for address, _row in app_subnets
                   if (match := re.fullmatch(r'aws_subnet\.app\["([^"\\]+)"\]', address))}
    allowed_subnet_keysets = {frozenset(("us-east-2a", "us-east-2b"))}
    subnet_rows = [row for _address, row in app_subnets]
    if (type(vpc) is not dict or vpc.get("type") != "aws_vpc" or type(sg) is not dict
            or sg.get("type") != "aws_security_group" or len(subnet_rows) != 2
            or len(subnet_keys) != 2 or frozenset(subnet_keys) not in allowed_subnet_keysets
            or any(type(row) is not dict or row.get("type") != "aws_subnet" for row in subnet_rows)):
        raise Invalid("EMR-first endpoint VPC, exactly two app subnets, or endpoint security group is missing")
    vpc_values, sg_values = vpc.get("values"), sg.get("values")
    subnet_ids = [row.get("values", {}).get("id") if type(row.get("values")) is dict else None for row in subnet_rows]
    vpc_id = vpc_values.get("id") if type(vpc_values) is dict else None
    sg_id = sg_values.get("id") if type(sg_values) is dict else None
    if (type(vpc_id) is not str or not vpc_id or type(sg_id) is not str or not sg_id
            or any(type(value) is not str or not value for value in subnet_ids) or len(set(subnet_ids)) != 2):
        raise Invalid("EMR-first VPC, subnet, or SG identities are unavailable")
    for address, row in app_subnets:
        match = re.fullmatch(r'aws_subnet\.app\["([^"\\]+)"\]', address)
        values = row.get("values") if type(row) is dict else None
        if match is None or (type(values) is dict and "availability_zone" in values
                             and values["availability_zone"] != match.group(1)):
            raise Invalid("EMR-first app subnet availability zone does not match its address")
    expected_subnets = set(subnet_ids)
    for name in endpoint_names:
        address = f'aws_vpc_endpoint.interface["{name}"]'
        row = resources.get(address)
        values = row.get("values") if type(row) is dict else None
        if (type(row) is not dict or row.get("type") != "aws_vpc_endpoint" or type(values) is not dict
                or values.get("service_name") != f"com.amazonaws.{region}.{name}"
                or values.get("vpc_endpoint_type") != "Interface" or values.get("private_dns_enabled") is not True
                or values.get("vpc_id") != vpc_id or type(values.get("subnet_ids")) is not list
                or set(values["subnet_ids"]) != expected_subnets
                or values.get("security_group_ids") != [sg_id]):
            raise Invalid("EMR-first interface endpoint region/VPC/subnet/SG binding mismatch")
    return tuple(sorted(expected_addresses))


def _verify_published_graph_object_lock_create(row, plan):
    after = row["change"].get("after")
    graph = _planned_bucket_arns(plan)["graph"]
    rules = after.get("rule") if type(after) is dict else None
    if (row.get("mode") != "managed" or row["change"].get("before") is not None
            or row["change"].get("replace_paths") not in (None, []) or type(after) is not dict
            or after.get("bucket") != graph["name"] or type(rules) is not list or len(rules) != 1
            or type(rules[0]) is not dict or rules[0].get("default_retention") != [{"mode": "COMPLIANCE", "days": 7}]):
        raise Invalid("EMR-first graph Object Lock create must target only graph bucket with exact seven-day COMPLIANCE retention")


def _configuration_references(plan, address, expression):
    module = plan.get("configuration", {}).get("root_module", {})
    candidates = [item for item in module.get("resources", [])
                  if type(item) is dict and item.get("address") == address]
    if len(candidates) != 1:
        return None
    value = candidates[0].get("expressions", {}).get(expression)
    refs = value.get("references") if type(value) is dict else None
    return refs if type(refs) is list else None


def _verify_emr_alarm_create(row, address, plan, region):
    """Allow only the two source-defined, cluster-scoped EMR watchdog alarms."""
    specs = {
        "aws_cloudwatch_metric_alarm.emr_idle[0]": {
            "name": "scholarchain-course-emr-idle", "metric": "IsIdle", "statistic": "Maximum",
            "period": 300, "evaluation_periods": 2,
        },
        "aws_cloudwatch_metric_alarm.emr_unhealthy[0]": {
            "name": "scholarchain-course-emr-unhealthy-nodes", "metric": "YARNUnhealthyNodes",
            "statistic": "Maximum", "period": 300, "evaluation_periods": 1,
        },
    }
    spec = specs.get(address)
    if spec is None:
        return False
    after = row.get("change", {}).get("after")
    unknown = row.get("change", {}).get("after_unknown")
    if (row.get("type") != "aws_cloudwatch_metric_alarm" or row.get("mode") != "managed"
            or row.get("change", {}).get("actions") != ["create"]
            or row.get("change", {}).get("before") is not None
            or row.get("change", {}).get("replace_paths") not in (None, [])
            or type(after) is not dict or type(unknown) is not dict
            or after.get("alarm_name") != spec["name"]
            or after.get("namespace") != "AWS/ElasticMapReduce"
            or after.get("metric_name") != spec["metric"]
            or after.get("statistic") != spec["statistic"]
            or after.get("period") != spec["period"]
            or after.get("evaluation_periods") != spec["evaluation_periods"]
            or after.get("threshold") != 1
            or after.get("comparison_operator") != "GreaterThanOrEqualToThreshold"
            or after.get("treat_missing_data") != "breaching"
            or after.get("actions_enabled") is not True
            or after.get("region") != region
            or after.get("alarm_actions") not in (None, [])
            or unknown.get("dimensions") is not True
            or ("dimensions" in after and after.get("dimensions") is not None)
            or _configuration_references(plan, address.removesuffix("[0]"), "dimensions")
            != ["aws_emr_cluster.main[0].id", "aws_emr_cluster.main[0]", "aws_emr_cluster.main"]):
        raise Invalid("EMR watchdog alarm create differs from the two exact cluster-bound source alarms")
    return True


_EMR_TERMINATED_SCALING_CLUSTER_IDS = frozenset(("j-01744796UPYZB8FMVUQ", "j-04900163W308ZP0ECZQ3", "j-000769129I1DLPYCMRC3", "j-01233023RQ4X06H8EFY", "j-00910142TG7SQF5G3P8L", "j-01092102R0OXZJ4LKCLD", "j-05137892LY8QC8OLD1LV", "j-0108668W401KNME2JNJ", "j-00283231PI7EDQUXYF7I", "j-0487797N6MGGJGME4OO", "j-05122561UK36IJVR624V", "j-012304186K75HE9HBRJ", "j-00265591IG0OFTO6KOPZ", "j-01269891GH127TIYYI1T", "j-012651526IJ35B694O2Q", "j-00092022ONU8QK8SSUTC"))


def _verify_emr_scaling_policy_cluster_replacement(row, plan, region):
    """Allow only the exact scaling-policy rebind from the recorded terminated cluster."""
    if (type(row) is not dict or row.get("address") != "aws_emr_managed_scaling_policy.main[0]"
            or row.get("type") != "aws_emr_managed_scaling_policy" or row.get("mode") != "managed"):
        return False
    change = row.get("change")
    if type(change) is not dict:
        return False
    before, after, unknown = change.get("before"), change.get("after"), change.get("after_unknown")
    expected_limits = [{
        "minimum_capacity_units": 1,
        "maximum_capacity_units": 2,
        "maximum_ondemand_capacity_units": 2,
        "maximum_core_capacity_units": 2,
        "unit_type": "InstanceFleetUnits",
    }]
    expected_unknown = {"cluster_id": True, "compute_limits": [{}], "id": True}
    expected_refs = ["aws_emr_cluster.main[0].id", "aws_emr_cluster.main[0]", "aws_emr_cluster.main"]
    cluster_rows = [item for item in plan.get("resource_changes", [])
                    if type(item) is dict and item.get("address") == "aws_emr_cluster.main[0]"]
    if len(cluster_rows) != 1:
        return False
    cluster_change = cluster_rows[0].get("change")
    if (type(cluster_change) is not dict or cluster_rows[0].get("mode") != "managed"
            or cluster_rows[0].get("type") != "aws_emr_cluster"
            or cluster_change.get("actions") != ["create"]
            or cluster_change.get("before") is not None
            or type(cluster_change.get("after_unknown")) is not dict
            or cluster_change["after_unknown"].get("id") is not True):
        return False
    return (
        change.get("actions") == ["delete", "create"]
        and change.get("replace_paths") == [["cluster_id"]]
        and row.get("action_reason") == "replace_because_cannot_update"
        and type(before) is dict and set(before) == {
            "cluster_id", "compute_limits", "id", "region", "scaling_strategy", "utilization_performance_index"}
        and type(after) is dict and set(after) == {
            "compute_limits", "region", "scaling_strategy", "utilization_performance_index"}
        and before.get("cluster_id") == before.get("id")
        and before.get("cluster_id") in _EMR_TERMINATED_SCALING_CLUSTER_IDS
        and before.get("region") == region and after.get("region") == region
        and _strict_json_equal(before.get("compute_limits"), expected_limits)
        and _strict_json_equal(after.get("compute_limits"), expected_limits)
        and before.get("scaling_strategy") is None and after.get("scaling_strategy") is None
        and before.get("utilization_performance_index") is None
        and after.get("utilization_performance_index") is None
        and _strict_json_equal(unknown, expected_unknown)
        and _configuration_references(plan, "aws_emr_managed_scaling_policy.main", "cluster_id") == expected_refs
    )




def _verify_emr_s3_egress_create(row, address, plan, region):
    """Allow only primary/core HTTPS egress to the plan's S3 gateway endpoint."""
    group_for_address = {
        "aws_vpc_security_group_egress_rule.emr_s3_gateway[0]": "aws_security_group.emr_primary[0]",
        "aws_vpc_security_group_egress_rule.emr_core_s3_gateway[0]": "aws_security_group.emr_core[0]",
    }
    group_address = group_for_address.get(address)
    if group_address is None:
        return False
    endpoint = next((item for item in _walk_planned_resources(plan.get("planned_values", {}).get("root_module", {}))
                     if item.get("address") == "aws_vpc_endpoint.s3"), None)
    endpoint_values = endpoint.get("values") if type(endpoint) is dict else None
    prefix_list_id = endpoint_values.get("prefix_list_id") if type(endpoint_values) is dict else None
    expression_address = address.removesuffix("[0]")
    expected_group_refs = {
        "aws_vpc_security_group_egress_rule.emr_s3_gateway":
            ["aws_security_group.emr_primary[0].id", "aws_security_group.emr_primary[0]", "aws_security_group.emr_primary"],
        "aws_vpc_security_group_egress_rule.emr_core_s3_gateway":
            ["aws_security_group.emr_core[0].id", "aws_security_group.emr_core[0]", "aws_security_group.emr_core"],
    }[expression_address]
    after = row.get("change", {}).get("after")
    unknown = row.get("change", {}).get("after_unknown")
    if (type(prefix_list_id) is not str or not prefix_list_id
            or row.get("type") != "aws_vpc_security_group_egress_rule" or row.get("mode") != "managed"
            or row.get("change", {}).get("actions") != ["create"]
            or row.get("change", {}).get("before") is not None
            or row.get("change", {}).get("replace_paths") not in (None, [])
            or type(after) is not dict or type(unknown) is not dict
            or after.get("prefix_list_id") != prefix_list_id
            or after.get("ip_protocol") != "tcp" or after.get("from_port") != 443 or after.get("to_port") != 443
            or after.get("cidr_ipv4") is not None or after.get("cidr_ipv6") is not None
            or after.get("referenced_security_group_id") is not None
            or after.get("region") != region or unknown.get("security_group_id") is not True
            or ("security_group_id" in after and after.get("security_group_id") is not None)
            or _configuration_references(plan, expression_address, "security_group_id") != expected_group_refs
            or _configuration_references(plan, expression_address, "prefix_list_id")
            != ["aws_vpc_endpoint.s3.prefix_list_id", "aws_vpc_endpoint.s3"]):
        raise Invalid("EMR S3 gateway egress rule differs from the exact primary/core TCP 443 endpoint bindings")
    # The address fixes which source-owned security group is attached; the source commit is bound by the descriptor.
    planned_rows = {item.get("address"): item
                    for item in _walk_planned_resources(plan.get("planned_values", {}).get("root_module", {}))
                    if type(item) is dict}
    return (type(planned_rows.get(group_address)) is dict
            and planned_rows[group_address].get("type") == "aws_security_group")


def _emr_cluster_config_proves_computed_bindings(plan):
    """Check exact configuration references for EMR provider-computed role/SG IDs."""
    module = plan.get("configuration", {}).get("root_module", {})
    candidates = [row for row in module.get("resources", [])
                  if type(row) is dict and row.get("address") == "aws_emr_cluster.main"]
    if len(candidates) != 1:
        return False
    expressions = candidates[0].get("expressions")
    if type(expressions) is not dict:
        return False
    role_refs = expressions.get("service_role", {}).get("references")
    expected_role_refs = ["aws_iam_role.emr_service[0].arn", "aws_iam_role.emr_service[0]", "aws_iam_role.emr_service"]
    ec2_expressions = expressions.get("ec2_attributes")
    if (role_refs != expected_role_refs or type(ec2_expressions) is not list or len(ec2_expressions) != 1
            or type(ec2_expressions[0]) is not dict):
        return False
    expected_ec2_refs = {
        "instance_profile": ["aws_iam_instance_profile.emr[0].arn", "aws_iam_instance_profile.emr[0]", "aws_iam_instance_profile.emr"],
        "emr_managed_master_security_group": ["aws_security_group.emr_primary[0].id", "aws_security_group.emr_primary[0]", "aws_security_group.emr_primary"],
        "emr_managed_slave_security_group": ["aws_security_group.emr_core[0].id", "aws_security_group.emr_core[0]", "aws_security_group.emr_core"],
        "service_access_security_group": ["aws_security_group.emr_service_access[0].id", "aws_security_group.emr_service_access[0]", "aws_security_group.emr_service_access"],
        "subnet_id": ["aws_subnet.data", "var.emr_subnet_az"],
    }
    return (set(ec2_expressions[0]) == set(expected_ec2_refs)
            and all(type(ec2_expressions[0].get(key)) is dict
               and ec2_expressions[0][key].get("references") == refs
               for key, refs in expected_ec2_refs.items()))


def _emr_cluster_after_unknown_proves_computed_bindings(change):
    unknown = change.get("after_unknown")
    if type(unknown) is not dict or unknown.get("service_role") is not True:
        return False
    after = change.get("after")
    if type(after) is not dict or ("service_role" in after and after.get("service_role") is not None):
        return False
    ec2 = unknown.get("ec2_attributes")
    if type(ec2) is not list or len(ec2) != 1 or type(ec2[0]) is not dict:
        return False
    expected = {"instance_profile", "emr_managed_master_security_group", "emr_managed_slave_security_group",
                "service_access_security_group", "subnet_ids"}
    after_ec2 = after.get("ec2_attributes")
    if (set(ec2[0]) != expected or type(after_ec2) is not list or len(after_ec2) != 1
            or type(after_ec2[0]) is not dict):
        return False
    return all(ec2[0].get(key) is True
               and (key not in after_ec2[0] or after_ec2[0].get(key) is None)
               for key in expected)


def _verify_emr_sts_endpoint(resources, region, account):
    address = 'aws_vpc_endpoint.interface["sts"]'
    endpoint = resources.get(address)
    vpc = resources.get("aws_vpc.main")
    endpoint_sg = resources.get("aws_security_group.endpoint")
    emr_role = resources.get("aws_iam_role.emr_ec2[0]")
    if any(type(item) is not dict for item in (endpoint, vpc, endpoint_sg, emr_role)):
        raise Invalid("EMR-only plan must include the exact private STS endpoint and owner bindings")
    if (region != "us-east-2" or endpoint.get("type") != "aws_vpc_endpoint"
            or vpc.get("type") != "aws_vpc" or endpoint_sg.get("type") != "aws_security_group"
            or emr_role.get("type") != "aws_iam_role"):
        raise Invalid("EMR-only STS endpoint must use the Ohio endpoint and exact resource types")
    values = endpoint.get("values")
    vpc_values, sg_values, role_values = vpc.get("values"), endpoint_sg.get("values"), emr_role.get("values")
    if any(type(item) is not dict for item in (values, vpc_values, sg_values, role_values)):
        raise Invalid("EMR-only STS endpoint values are unavailable")
    vpc_id, endpoint_sg_id = vpc_values.get("id"), sg_values.get("id")
    role_name = role_values.get("name")
    role_arn = f"arn:aws:iam::{account}:role/{role_name}" if type(role_name) is str else None
    if (values.get("service_name") != f"com.amazonaws.{region}.sts"
            or values.get("vpc_endpoint_type") != "Interface" or values.get("private_dns_enabled") is not True
            or type(vpc_id) is not str or not vpc_id or values.get("vpc_id") != vpc_id
            or type(endpoint_sg_id) is not str or not endpoint_sg_id
            or values.get("security_group_ids") != [endpoint_sg_id]
            or type(role_name) is not str or not re.fullmatch(r"[A-Za-z0-9+=,.@_-]{1,128}-emr-ec2", role_name)):
        raise Invalid("EMR-only STS endpoint account/VPC/SG/service binding mismatch")
    app_subnets = []
    for addr, row in resources.items():
        if re.fullmatch(r'aws_subnet\.app\["[A-Za-z0-9-]{1,64}"\]', addr):
            sub_values = row.get("values") if type(row) is dict else None
            subnet_id = sub_values.get("id") if type(sub_values) is dict else None
            if row.get("type") != "aws_subnet" or type(subnet_id) is not str or not subnet_id:
                raise Invalid("EMR-only STS endpoint app-subnet identity missing")
            app_subnets.append(subnet_id)
    endpoint_subnets = values.get("subnet_ids")
    if (len(app_subnets) != 2 or len(set(app_subnets)) != 2
            or type(endpoint_subnets) is not list or len(endpoint_subnets) != 2
            or len(set(endpoint_subnets)) != 2 or set(endpoint_subnets) != set(app_subnets)):
        raise Invalid("EMR-only STS endpoint subnet placement differs from current application subnets")
    try:
        endpoint_policy = json.loads(values.get("policy", ""))
    except Exception:
        raise Invalid("EMR-only STS endpoint policy is malformed") from None
    expected_policy = {"Version": "2012-10-17", "Statement": [{
        "Sid": "EmrNodeIdentityCheckOnly", "Effect": "Allow", "Action": ["sts:GetCallerIdentity"],
        "Resource": ["*"], "Principal": "*",
        "Condition": {"StringEquals": {"aws:PrincipalArn": role_arn}},
    }]}
    if not _strict_json_equal(endpoint_policy, expected_policy):
        raise Invalid("EMR-only STS endpoint policy must allow only the exact EMR node identity check")
    emr_primary = resources.get("aws_security_group.emr_primary[0]")
    emr_core = resources.get("aws_security_group.emr_core[0]")
    primary_values = emr_primary.get("values") if type(emr_primary) is dict else None
    core_values = emr_core.get("values") if type(emr_core) is dict else None
    if type(primary_values) is not dict or type(core_values) is not dict:
        raise Invalid("EMR-only STS source security groups are missing")
    for kind, source_values in (("primary", primary_values), ("core", core_values)):
        source_name = source_values.get("name")
        if type(source_name) is not str or not re.fullmatch(rf"[A-Za-z0-9+=,.@_-]{{1,128}}-emr-{kind}", source_name):
            raise Invalid("EMR-only STS source security group identity missing")
        for direction, suffix in (("egress", "emr_" + kind + "_endpoint"),
                                  ("ingress", "endpoint_emr_" + kind)):
            rule = resources.get(f"aws_vpc_security_group_{direction}_rule.{suffix}[0]")
            rule_values = rule.get("values") if type(rule) is dict else None
            if (type(rule_values) is not dict
                    or (direction == "egress" and rule_values.get("referenced_security_group_id") != endpoint_sg_id)
                    or (direction == "ingress" and rule_values.get("security_group_id") != endpoint_sg_id)
                    or rule_values.get("ip_protocol") != "tcp" or rule_values.get("from_port") != 443
                    or rule_values.get("to_port") != 443):
                raise Invalid("EMR-only STS endpoint 443 security-group rule binding mismatch")


def _verify_zero_task_prerequisite_target(manifest, source_sha, account, region, plan_sha, plan_json_path,
                                         terraform_configuration_sha256=None):
    dashboard_stage = type(manifest) is dict and manifest.get("schema") == ZERO_TASK_DASHBOARD_STAGE_SCHEMA
    graph_stage = type(manifest) is dict and manifest.get("schema") == ZERO_TASK_GRAPH_SEAL_STAGE_SCHEMA
    fields = {"schema", "source_sha", "account", "region", "plan_sha256", "plan_json_sha256",
              "desired_role_counts", "metadata_create_addresses", "prerequisite_create_addresses"}
    if dashboard_stage:
        fields.update({"dashboard_update", "terraform_configuration_sha256", "dashboard_name_expression"})
    if graph_stage:
        fields.update({"terraform_configuration_sha256", "graph_source_seal"})
    if type(manifest) is not dict or set(manifest) != fields:
        raise Invalid("zero-task prerequisite descriptor schema invalid")
    if (manifest["schema"] not in (ZERO_TASK_STAGE_SCHEMA, ZERO_TASK_DASHBOARD_STAGE_SCHEMA,
                                    ZERO_TASK_GRAPH_SEAL_STAGE_SCHEMA)
            or (manifest["source_sha"], manifest["account"], manifest["region"]) != (source_sha, account, region)
            or manifest["plan_sha256"] != plan_sha or manifest["plan_json_sha256"] != sha(plan_json_path)):
        raise Invalid("zero-task prerequisite descriptor plan/source/target mismatch")
    if dashboard_stage and (manifest["dashboard_name_expression"] != REVIEWED_DASHBOARD["name_expression"]
                            or not HEX.fullmatch(str(manifest["terraform_configuration_sha256"]))
                            or manifest["terraform_configuration_sha256"] != terraform_configuration_sha256):
        raise Invalid("dashboard source/configuration binding mismatch")
    if graph_stage:
        graph_seal = manifest["graph_source_seal"]
        if (not HEX.fullmatch(str(manifest["terraform_configuration_sha256"]))
                or manifest["terraform_configuration_sha256"] != terraform_configuration_sha256
                or type(graph_seal) is not dict
                or set(graph_seal) != {"run_id", "source_prefixes", "publication_receipt_path",
                                       "publication_receipt_sha256", "policy_update_address"}
                or graph_seal["policy_update_address"] != 'aws_s3_bucket_policy.tls["graph"]'):
            raise Invalid("graph seal source/configuration/action descriptor mismatch")
    plan = json_limited(plan_json_path, MAX_PLAN_JSON)
    root = plan.get("planned_values", {}).get("root_module")
    if type(root) is not dict:
        raise Invalid("zero-task plan desired service inventory missing")
    graph_prefixes = _verify_loader_publish_receipt(manifest["graph_source_seal"], plan) if graph_stage else None
    roles = ("query", "graph", "vector", "ranking", "synthesis", "verification", "worker")
    counts = {}
    planned_addresses = set()
    for row in _walk_planned_resources(root):
        address = row.get("address")
        if type(address) is str:
            planned_addresses.add(address)
            if graph_stage and (str(row.get("type", "")).startswith("aws_emr_")
                               or row.get("type") in ("aws_nat_gateway", "aws_nat_instance")):
                raise Invalid("zero-task seal stage requires EMR and NAT to remain disabled")
            if "private_operator" in address:
                raise Invalid("private operator must remain disabled during the zero-task prerequisite stage")
        match = re.search(r'aws_ecs_service\.service\["(query|graph|vector|ranking|synthesis|verification|worker)"\]$', address or "")
        if match:
            values = row.get("values")
            desired = values.get("desired_count") if type(values) is dict else None
            if type(desired) is not int or match.group(1) in counts:
                raise Invalid("zero-task service desired count malformed or duplicated")
            counts[match.group(1)] = desired
        if address == "aws_neptune_cluster.main[0]" and row.get("type") != "aws_neptune_cluster":
            raise Invalid("Neptune cluster prerequisite address/type mismatch")
        if row.get("type") == "aws_emr_cluster":
            raise Invalid("EMR must remain disabled in the zero-task prerequisite stage")
        if row.get("type") == "aws_ecs_task_definition" and address and re.search(r'aws_ecs_task_definition\.service\["', address):
            values = row.get("values")
            try:
                definitions = json.loads(values.get("container_definitions", "[]"))
            except Exception:
                raise Invalid("zero-task service task definition is malformed") from None
            if type(definitions) is not list or len(definitions) != 1:
                raise Invalid("zero-task service definition must contain exactly one container")
            container = definitions[0]
            if (type(container) is not dict or container.get("secrets") not in (None, [])
                    or any(type(env) is dict and env.get("name") == "SCHOLARCHAIN_PRODUCTION_CONFIG_JSON"
                           for env in container.get("environment", []))):
                raise Invalid("zero-task stage cannot bind runtime secret versions or production config")
    if counts != {role: 0 for role in roles} or manifest["desired_role_counts"] != counts:
        raise Invalid("zero-task prerequisite stage requires exactly seven desired-zero ECS services")
    required_addresses = {
        'aws_ecs_task_definition.service["query"]', 'aws_ecs_task_definition.service["graph"]',
        'aws_ecs_task_definition.service["vector"]', 'aws_ecs_task_definition.service["ranking"]',
        'aws_ecs_task_definition.service["synthesis"]', 'aws_ecs_task_definition.service["verification"]',
        'aws_ecs_task_definition.service["worker"]', 'aws_neptune_cluster.main[0]',
        'aws_vpc_endpoint.s3', 'aws_vpc_endpoint.dynamodb', 'aws_neptune_cluster_instance.main[0]',
    }
    required_addresses.update(f'aws_ecs_service.service["{role}"]' for role in roles)
    required_addresses.update(f'aws_vpc_endpoint.interface["{key}"]' for key in
        ("ecr.api", "ecr.dkr", "logs", "secretsmanager", "sqs", "s3vectors", "bedrock", "bedrock-runtime", "states"))
    if not required_addresses.issubset(planned_addresses):
        raise Invalid("zero-task plan omits required Neptune, endpoint, service, or task-definition prerequisites")

    changes = plan.get("resource_changes")
    if type(changes) is not list or len(changes) > 10000:
        raise Invalid("zero-task prerequisite action inventory invalid")
    metadata_creates, prerequisite_creates = [], []
    dashboard_updates = []
    graph_policy_updates = []
    seen = set()
    for row in changes:
        if type(row) is not dict or type(row.get("change")) is not dict:
            raise Invalid("zero-task prerequisite action row invalid")
        kind, address = row.get("type"), row.get("address")
        actions = row["change"].get("actions")
        if kind == "aws_secretsmanager_secret_version":
            raise Invalid("zero-task stage cannot create a secret value or version")
        if actions == ["no-op"] or (row.get("mode") == "data" and actions == ["read"]):
            continue
        if (graph_stage and kind == "aws_s3_bucket_policy"
                and address == manifest["graph_source_seal"]["policy_update_address"] and actions == ["update"]):
            _verify_graph_bucket_policy_update(row, graph_prefixes, plan)
            graph_policy_updates.append(address)
            continue
        if dashboard_stage and kind == "aws_cloudwatch_dashboard" and address == REVIEWED_DASHBOARD["address"] and actions == ["update"]:
            change = row["change"]
            before, after, unknown = change.get("before"), change.get("after"), change.get("after_unknown")
            dashboard_binding = manifest["dashboard_update"]
            before_known = ({key: value for key, value in before.items() if key != "dashboard_body"}
                            if type(before) is dict else None)
            after_known = ({key: value for key, value in after.items() if key != "dashboard_body"}
                           if type(after) is dict else None)
            if (row.get("mode") != "managed" or type(before) is not dict or type(after) is not dict
                    or before.get("dashboard_name") != REVIEWED_DASHBOARD["name"]
                    or after.get("dashboard_name") != REVIEWED_DASHBOARD["name"]
                    or not _strict_json_equal(before_known, after_known)
                    or type(before.get("dashboard_body")) is not str
                    or not _strict_json_equal(unknown, {"dashboard_body": True})
                    or after.get("dashboard_body") is not None
                    or change.get("replace_paths") not in (None, [])):
                raise Invalid("dashboard update identity or unknown-after shape is outside the reviewed scope")
            before_hash = hashlib.sha256(before["dashboard_body"].encode("utf-8")).hexdigest()
            expected_dashboard = {"address": REVIEWED_DASHBOARD["address"],
                                  "name": REVIEWED_DASHBOARD["name"],
                                  "before_body_sha256": before_hash,
                                  "after_body_unknown": True,
                                  "after_body_sha256": None}
            if not _strict_json_equal(dashboard_binding, expected_dashboard) or before_hash != REVIEWED_DASHBOARD["before_body_sha256"]:
                raise Invalid("dashboard update preimage does not match the reviewed exact body")
            dashboard_updates.append(address)
            continue
        if address in REVIEWED_NEPTUNE_ALARMS:
            expected = REVIEWED_NEPTUNE_ALARMS[address]
            change = row["change"]
            after, unknown = change.get("after"), change.get("after_unknown")
            after_digest = (hashlib.sha256(json.dumps(after, sort_keys=True, separators=(",", ":"),
                                                     ensure_ascii=True).encode("utf-8")).hexdigest()
                            if type(after) is dict else None)
            if (kind != "aws_cloudwatch_metric_alarm" or row.get("mode") != "managed"
                    or actions != ["create"] or change.get("before") is not None
                    or type(after) is not dict or set(after) != REVIEWED_NEPTUNE_ALARM_AFTER_KEYS
                    or after_digest != REVIEWED_NEPTUNE_ALARM_AFTER_SHA256.get(address)
                    or not _strict_json_equal(after.get("tags"), REVIEWED_NEPTUNE_ALARM_TAGS)
                    or not _strict_json_equal(after.get("tags_all"), REVIEWED_NEPTUNE_ALARM_TAGS)
                    or not _strict_json_equal(unknown, REVIEWED_NEPTUNE_ALARM_UNKNOWN)):
                raise Invalid("Neptune alarm create identity or source-bound metric configuration mismatch")
            prerequisite_creates.append(address)
            continue
        if kind == "aws_secretsmanager_secret" and actions == ["create"] and type(address) is str and address.startswith("module.runtime_secret_metadata.aws_secretsmanager_secret.metadata["):
            metadata_creates.append(address)
            continue
        if (actions == ["create"] and type(address) is str and type(kind) is str
                and _zero_task_address_resource_type(address) == kind
                and any(pattern.fullmatch(address) for pattern in ZERO_TASK_PREREQUISITE_PATTERNS)):
            prerequisite_creates.append(address)
            continue
        raise Invalid("zero-task plan includes an unapproved action, resource type, or effect")
    metadata_creates.sort(); prerequisite_creates.sort()
    if (len(metadata_creates) > 40 or len(prerequisite_creates) > 128
            or (not graph_stage and not 1 <= len(metadata_creates) + len(prerequisite_creates) <= 128)
            or (graph_stage and (metadata_creates or prerequisite_creates))
            or len(metadata_creates) not in (0, *range(29, 41))
            or manifest["metadata_create_addresses"] != metadata_creates
            or manifest["prerequisite_create_addresses"] != prerequisite_creates
            or (dashboard_stage and dashboard_updates != [REVIEWED_DASHBOARD["address"]])
            or (not dashboard_stage and dashboard_updates)
            or (graph_stage and graph_policy_updates != [manifest["graph_source_seal"]["policy_update_address"]])):
        raise Invalid("zero-task descriptor create inventory differs from the bounded saved plan")
    return manifest



def _oneoff_role_counts(plan):
    root = plan.get("planned_values", {}).get("root_module")
    if type(root) is not dict:
        raise Invalid("one-off stage planned service inventory missing")
    counts = {}
    for row in _walk_planned_resources(root):
        address = row.get("address") if type(row) is dict else None
        match = re.fullmatch(r'aws_ecs_service\.service\["(query|graph|vector|ranking|synthesis|verification|worker)"\]', address if type(address) is str else "")
        if not match:
            continue
        role = match.group(1)
        values = row.get("values")
        count = values.get("desired_count") if type(values) is dict else None
        if type(count) is not int or role in counts:
            raise Invalid("one-off stage ECS desired count malformed or duplicated")
        counts[role] = count
    # A role absent from planned_values is stopped/disabled. Explicitly project
    # all seven roles so the descriptor and runtime gate still require zeros.
    return {role: counts.get(role, 0) for role in ONEOFF_VERIFICATION_ROLE_NAMES}


def _verify_oneoff_unknown_shape(value, allowed_identity_fields, label):
    """Allow only computed identity markers; operational after-values must be known."""
    if type(value) is not dict:
        raise Invalid(f"one-off verification {label} unknown-value inventory malformed")
    def walk(node, path=()):
        if node is True:
            if len(path) != 1 or path[0] not in allowed_identity_fields:
                raise Invalid(f"one-off verification {label} has an unknown operational field")
            return
        if node is False or node is None:
            return
        if type(node) is dict:
            for key, child in node.items():
                if type(key) is not str:
                    raise Invalid(f"one-off verification {label} unknown-value key malformed")
                walk(child, path + (key,))
            return
        if type(node) is list:
            for index, child in enumerate(node):
                walk(child, path + (str(index),))
            return
        raise Invalid(f"one-off verification {label} unknown-value shape malformed")
    walk(value)


def _verify_oneoff_dashboard_retirement(row):
    change = row.get("change") if type(row) is dict else None
    before = change.get("before") if type(change) is dict else None
    after = change.get("after") if type(change) is dict else None
    if (row.get("address") != "aws_cloudwatch_dashboard.main"
            or row.get("type") != "aws_cloudwatch_dashboard" or row.get("mode") != "managed"
            or type(before) is not dict or type(after) is not dict
            or before.get("dashboard_name") != "scholarchain-course"
            or after.get("dashboard_name") != "scholarchain-course"
            or change.get("actions") != ["update"] or change.get("replace_paths") not in (None, [])):
        return False
    before_known = {k:v for k,v in before.items() if k != "dashboard_body"}
    after_known = {k:v for k,v in after.items() if k != "dashboard_body"}
    if not _strict_json_equal(before_known, after_known):
        return False
    try:
        old_body = json.loads(before.get("dashboard_body"))
        new_body = json.loads(after.get("dashboard_body"))
    except Exception:
        return False
    old_widgets = old_body.get("widgets") if type(old_body) is dict else None
    new_widgets = new_body.get("widgets") if type(new_body) is dict else None
    if type(old_widgets) is not list or type(new_widgets) is not list:
        return False
    def title(widget):
        props = widget.get("properties") if type(widget) is dict else None
        return props.get("title") if type(props) is dict else None
    removed = [w for w in old_widgets if title(w) in ("EMR idle", "EMR unhealthy YARN nodes")]
    retained = [w for w in old_widgets if w not in removed]
    removed_titles = sorted(title(w) for w in removed)
    return (removed_titles == ["EMR idle", "EMR unhealthy YARN nodes"]
            and _strict_json_equal(retained, new_widgets)
            and not any(title(w) in ("EMR idle", "EMR unhealthy YARN nodes") for w in new_widgets))


def _verify_oneoff_verification_target(manifest, source_sha, account, region, plan_sha, plan_json_path,
                                       terraform_configuration_sha256=None):
    fields = {"schema", "source_sha", "account", "region", "plan_sha256", "plan_json_sha256",
              "terraform_configuration_sha256", "desired_role_counts", "resource_actions",
              "task_definition_address", "security_group_address", "https_egress_address",
              "app_image_leaf_digest", "synthetic_config_sha256", "runner_sha256"}
    if type(manifest) is not dict or set(manifest) != fields:
        raise Invalid("one-off verification descriptor schema invalid")
    if (manifest["schema"] != ONEOFF_VERIFICATION_STAGE_SCHEMA
            or (manifest["source_sha"], manifest["account"], manifest["region"]) != (source_sha, account, region)
            or manifest["plan_sha256"] != plan_sha or manifest["plan_json_sha256"] != sha(plan_json_path)
            or not HEX.fullmatch(str(manifest["terraform_configuration_sha256"]))
            or manifest["terraform_configuration_sha256"] != terraform_configuration_sha256
            or manifest["task_definition_address"] != ONEOFF_VERIFICATION_TASK_ADDRESS
            or manifest["security_group_address"] != ONEOFF_VERIFICATION_SG_ADDRESS
            or manifest["https_egress_address"] != ONEOFF_VERIFICATION_EGRESS_ADDRESS
            or manifest["app_image_leaf_digest"] != ONEOFF_VERIFICATION_IMAGE_LEAF
            or manifest["synthetic_config_sha256"] != ONEOFF_VERIFICATION_CONFIG_SHA256
            or manifest["runner_sha256"] != ONEOFF_VERIFICATION_RUNNER_SHA256):
        raise Invalid("one-off verification plan/source/configuration binding mismatch")
    expected_counts = {role: 0 for role in ONEOFF_VERIFICATION_ROLE_NAMES}
    if (type(manifest["desired_role_counts"]) is not dict
            or set(manifest["desired_role_counts"]) != set(ONEOFF_VERIFICATION_ROLE_NAMES)
            or any(type(value) is not int or value != 0 for value in manifest["desired_role_counts"].values())):
        raise Invalid("one-off verification stage requires seven explicitly stopped runtime roles")
    plan = json_limited(plan_json_path, MAX_PLAN_JSON)
    counts = _oneoff_role_counts(plan)
    if counts != expected_counts:
        raise Invalid("one-off verification stage cannot activate a runtime service")
    root = plan.get("planned_values", {}).get("root_module")
    planned = list(_walk_planned_resources(root))
    for row in planned:
        kind = row.get("type") if type(row) is dict else None
        if kind in ("aws_emr_cluster", "aws_emr_managed_scaling_policy", "aws_neptune_cluster",
                    "aws_neptune_cluster_instance", "aws_nat_gateway", "aws_nat_instance"):
            raise Invalid("one-off verification stage planned values include paid EMR, Neptune, or NAT compute")
    changes = plan.get("resource_changes")
    if type(changes) is not list or len(changes) > 10000:
        raise Invalid("one-off verification resource action inventory invalid")
    observed = []
    by_address = {}
    for row in changes:
        if type(row) is not dict or type(row.get("change")) is not dict:
            raise Invalid("one-off verification action row malformed")
        address = row.get("address"); kind=row.get("type"); actions=row["change"].get("actions")
        if type(address) is not str or address in by_address or type(actions) is not list:
            raise Invalid("one-off verification action identity malformed or duplicated")
        by_address[address]=row
        if actions in (["no-op"], ["read"]):
            continue
        observed.append({"address":address,"actions":actions})
    observed.sort(key=lambda x:x["address"])
    if (type(manifest["resource_actions"]) is not list
            or not _strict_json_equal(manifest["resource_actions"], observed)):
        raise Invalid("one-off descriptor resource inventory differs from exact saved plan")
    allowed_optional = {
        "aws_emr_managed_scaling_policy.main[0]": ("aws_emr_managed_scaling_policy", ["delete"]),
        "aws_cloudwatch_metric_alarm.emr_idle[0]": ("aws_cloudwatch_metric_alarm", ["delete"]),
        "aws_cloudwatch_metric_alarm.emr_unhealthy[0]": ("aws_cloudwatch_metric_alarm", ["delete"]),
        "aws_cloudwatch_dashboard.main": ("aws_cloudwatch_dashboard", ["update"]),
    }
    allowed = dict(ONEOFF_VERIFICATION_REQUIRED_CREATES)
    allowed.update({address:kind for address,(kind,_) in allowed_optional.items()})
    required = set(ONEOFF_VERIFICATION_REQUIRED_CREATES)
    if not required.issubset(by_address):
        raise Invalid("one-off verification stage omits a required task or security create")
    if set(item["address"] for item in observed) - set(allowed):
        raise Invalid("one-off verification plan contains an unrelated or destructive action")
    for address, kind in allowed.items():
        row=by_address.get(address)
        if row is None: continue
        change=row["change"]
        expected_actions=(allowed_optional[address][1] if address in allowed_optional else ["create"])
        if row.get("type") != kind or row.get("mode") != "managed" or change.get("actions") != expected_actions:
            raise Invalid("one-off verification resource action is outside its exact stage")
        if address in required:
            if change.get("before") is not None or change.get("replace_paths") not in (None, []):
                raise Invalid("one-off verification resource must be a non-replacement create")
    task_row=by_address[ONEOFF_VERIFICATION_TASK_ADDRESS]
    task_after=task_row["change"].get("after")
    task_unknown=task_row["change"].get("after_unknown")
    if type(task_after) is not dict or type(task_unknown) is not dict:
        raise Invalid("one-off verification task definition is not fully describable")
    _verify_oneoff_unknown_shape(task_unknown, {"arn", "arn_without_revision", "id", "revision", "tags_all"}, "task definition")
    try:
        containers=json.loads(task_after.get("container_definitions", "[]"))
    except Exception:
        raise Invalid("one-off verification container definition is invalid") from None
    expected_runtime_platform = {"operating_system_family":"LINUX","cpu_architecture":"X86_64"}
    actual_runtime_platform = task_after.get("runtime_platform")
    runtime_platform_matches = (actual_runtime_platform == expected_runtime_platform
                                or actual_runtime_platform == [expected_runtime_platform])
    if (task_after.get("requires_compatibilities") != ["FARGATE"] or task_after.get("network_mode") != "awsvpc"
            or str(task_after.get("cpu")) != "1024" or str(task_after.get("memory")) != "2048"
            or not runtime_platform_matches
            or task_after.get("enable_fault_injection") is not False
            or task_after.get("task_role_arn") not in (None, "")
            or task_after.get("execution_role_arn") != f"arn:aws:iam::{account}:role/scholarchain-course-ecs-execution"
            or task_unknown.get("task_role_arn") is True or type(containers) is not list or len(containers) != 1):
        raise Invalid("one-off verification task must be the exact one-container no-task-role Fargate task")
    container=containers[0]
    env=container.get("environment") if type(container) is dict else None
    env_map={item.get("name"):item.get("value") for item in env if type(item) is dict} if type(env) is list else {}
    config=env_map.get("SCHOLARCHAIN_PRODUCTION_CONFIG_JSON")
    image=container.get("image") if type(container) is dict else None
    expected_image=f"{account}.dkr.ecr.{region}.amazonaws.com/scholarchain-course/verification@{ONEOFF_VERIFICATION_IMAGE_LEAF}"
    expected_volume={"name":"verification-smoke-tmp","configure_at_launch":False,"host_path":"",
        "docker_volume_configuration":[],"efs_volume_configuration":[],
        "fsx_windows_file_server_volume_configuration":[],"s3files_volume_configuration":[]}
    expected_mount=[{"sourceVolume":"verification-smoke-tmp","containerPath":"/tmp","readOnly":False}]
    log=container.get("logConfiguration") if type(container) is dict else None
    log_options=log.get("options") if type(log) is dict else None
    if (container.get("name") != "verification-smoke" or image != expected_image
            or hashlib.sha256(config.encode("utf-8")).hexdigest() != ONEOFF_VERIFICATION_CONFIG_SHA256
            or type(env) is not list or len(env) != 2 or len(env_map) != 2
            or set(env_map) != {"SCHOLARCHAIN_SERVICE_ROLE","SCHOLARCHAIN_PRODUCTION_CONFIG_JSON"}
            or env_map.get("SCHOLARCHAIN_SERVICE_ROLE") != "verification"
            or container.get("entryPoint") != ["/usr/bin/python3.12","-c"]
            or type(container.get("command")) is not list or len(container["command"]) != 1
            or type(container["command"][0]) is not str
            or hashlib.sha256(container["command"][0].encode("utf-8")).hexdigest() != ONEOFF_VERIFICATION_RUNNER_SHA256):
        raise Invalid("one-off verification image, config, or runner bytes differ from the reviewed synthetic fixture")
    if (container.get("essential") is not True or container.get("readonlyRootFilesystem") is not True
            or container.get("user") != "10001:10001" or container.get("stopTimeout") != 30
            or container.get("privileged") is True or container.get("linuxParameters") != {"initProcessEnabled":True}
            or container.get("secrets") not in (None, []) or container.get("portMappings") not in (None, [])
            or container.get("mountPoints") != expected_mount
            or task_after.get("volume") != [expected_volume]
            or type(log_options) is not dict or log_options.get("awslogs-group") != "/scholarchain/course/verification"
            or log_options.get("awslogs-region") != region
            or log_options.get("awslogs-stream-prefix") != "plan31-verification-smoke"
            or log_options.get("mode") != "non-blocking" or log_options.get("max-buffer-size") != "1m"):
        raise Invalid("one-off verification task filesystem, ports, or bounded log contract mismatch")
    sg=by_address[ONEOFF_VERIFICATION_SG_ADDRESS]["change"].get("after")
    _verify_oneoff_unknown_shape(by_address[ONEOFF_VERIFICATION_SG_ADDRESS]["change"].get("after_unknown"),
                                 {"arn", "id", "name_prefix", "owner_id", "tags_all"}, "security group")
    if (type(sg) is not dict or sg.get("ingress") not in (None, []) or sg.get("egress") not in (None, [])
            or sg.get("name") != "scholarchain-course-verification-smoke"):
        raise Invalid("one-off verification security group must have no ingress and no inline egress")
    egress=by_address[ONEOFF_VERIFICATION_EGRESS_ADDRESS]["change"].get("after")
    _verify_oneoff_unknown_shape(by_address[ONEOFF_VERIFICATION_EGRESS_ADDRESS]["change"].get("after_unknown"),
                                 {"arn", "id", "security_group_id", "security_group_rule_id", "tags_all"}, "HTTPS egress rule")
    if (type(egress) is not dict or egress.get("ip_protocol") != "tcp"
            or egress.get("from_port") != 443 or egress.get("to_port") != 443
            or egress.get("cidr_ipv4") != "0.0.0.0/0"
            or egress.get("cidr_ipv6") not in (None, "") or egress.get("prefix_list_id") not in (None, "")):
        raise Invalid("one-off verification security group egress must be only HTTPS IPv4")
    for address,(kind,actions) in allowed_optional.items():
        row=by_address.get(address)
        if row is None or row["change"].get("actions") == ["no-op"]: continue
        if address == "aws_emr_managed_scaling_policy.main[0]":
            before=row["change"].get("before")
            if (type(before) is not dict or before.get("cluster_id") != ONEOFF_RETIRED_EMR_ID
                    or before.get("id") != ONEOFF_RETIRED_EMR_ID):
                raise Invalid("only the exact terminated predecessor scaling policy may be removed")
        elif address == "aws_cloudwatch_metric_alarm.emr_idle[0]" or address == "aws_cloudwatch_metric_alarm.emr_unhealthy[0]":
            before=row["change"].get("before")
            expected_name=("scholarchain-course-emr-idle" if address.endswith("emr_idle[0]")
                           else "scholarchain-course-emr-unhealthy-nodes")
            expected_metric=("IsIdle" if address.endswith("emr_idle[0]") else "YARNUnhealthyNodes")
            if (type(before) is not dict or before.get("alarm_name") != expected_name
                    or before.get("namespace") != "AWS/ElasticMapReduce" or before.get("metric_name") != expected_metric
                    or before.get("dimensions") != {"JobFlowId": ONEOFF_RETIRED_EMR_ID}):
                raise Invalid("only the two exact retired EMR alarms may be removed")
        elif not _verify_oneoff_dashboard_retirement(row):
            raise Invalid("dashboard change may only retire the two disabled EMR metric widgets")
    return manifest


def verify_budget_monitor_target(manifest, source_sha, account, region, plan_sha, plan_json_path,
                                 terraform_configuration_sha256=None):
    """Accept one exact opt-in cost-monitor create with every workload held stopped."""
    fields = {"schema", "source_sha", "account", "region", "plan_sha256", "plan_json_sha256",
              "terraform_configuration_sha256", "desired_role_counts", "budget_create_address",
              "recipient_sha256"}
    if type(manifest) is not dict or set(manifest) != fields:
        raise Invalid("budget monitor descriptor schema invalid")
    if (manifest["schema"] != BUDGET_MONITOR_STAGE_SCHEMA
            or (manifest["source_sha"], manifest["account"], manifest["region"]) != (source_sha, account, region)
            or manifest["plan_sha256"] != plan_sha or manifest["plan_json_sha256"] != sha(plan_json_path)
            or not HEX.fullmatch(str(manifest["terraform_configuration_sha256"]))
            or manifest["terraform_configuration_sha256"] != terraform_configuration_sha256
            or manifest["budget_create_address"] != "aws_budgets_budget.monthly_gross_monitor[0]"
            or not HEX.fullmatch(str(manifest["recipient_sha256"]))):
        raise Invalid("budget monitor source/configuration/plan binding mismatch")
    plan = json_limited(plan_json_path, MAX_PLAN_JSON)
    root = plan.get("planned_values", {}).get("root_module")
    if type(root) is not dict:
        raise Invalid("budget monitor planned resource inventory missing")
    roles = ("query", "graph", "vector", "ranking", "synthesis", "verification", "worker")
    counts, resources = {}, {}
    for row in _walk_planned_resources(root):
        address = row.get("address")
        if type(address) is not str:
            continue
        resources[address] = row
        match = re.search(r'aws_ecs_service\.service\["(query|graph|vector|ranking|synthesis|verification|worker)"\]$', address)
        if match:
            values = row.get("values")
            desired = values.get("desired_count") if type(values) is dict else None
            if type(desired) is not int or match.group(1) in counts:
                raise Invalid("budget monitor service counts malformed or duplicated")
            counts[match.group(1)] = desired
        if ("private_operator" in address or row.get("type") in ("aws_emr_cluster", "aws_nat_gateway", "aws_nat_instance")
                or str(row.get("type", "")).startswith("aws_neptune_")):
            raise Invalid("budget monitor stage must precede EMR, Neptune, NAT, and operator activation")
    expected_counts = {role: 0 for role in roles}
    if counts != expected_counts or manifest["desired_role_counts"] != expected_counts:
        raise Invalid("budget monitor requires exactly seven desired-zero ECS services")
    budget = resources.get(manifest["budget_create_address"])
    if type(budget) is not dict or budget.get("type") != "aws_budgets_budget":
        raise Invalid("budget monitor planned value missing")
    values = budget.get("values")
    if type(values) is not dict:
        raise Invalid("budget monitor planned values malformed")
    _verify_budget_values(values, manifest["recipient_sha256"], account)
    changes = plan.get("resource_changes")
    if type(changes) is not list or len(changes) > 10000:
        raise Invalid("budget monitor action inventory invalid")
    found = []
    for row in changes:
        if type(row) is not dict or type(row.get("change")) is not dict:
            raise Invalid("budget monitor action row malformed")
        actions = row["change"].get("actions")
        if actions == ["no-op"] or (row.get("mode") == "data" and actions == ["read"]):
            continue
        if (row.get("mode") != "managed" or row.get("address") != manifest["budget_create_address"]
                or row.get("type") != "aws_budgets_budget" or actions != ["create"]
                or row["change"].get("before") is not None
                or row["change"].get("replace_paths") not in (None, [])):
            raise Invalid("budget monitor plan contains an unapproved action")
        after = row["change"].get("after")
        if type(after) is not dict:
            raise Invalid("budget monitor create payload missing")
        _verify_budget_values(after, manifest["recipient_sha256"], account)
        found.append(row["address"])
    if found != [manifest["budget_create_address"]]:
        raise Invalid("budget monitor plan must create exactly the one reviewed monitor")
    return manifest


def _budget_amount_is_exact_twenty(value):
    if type(value) not in (str, int, float):
        return False
    if type(value) is str and not re.fullmatch(r"20(?:\.0+)?", value):
        return False
    try:
        return Decimal(str(value)) == Decimal("20")
    except (InvalidOperation, ValueError):
        return False


def _verify_budget_values(values, recipient_sha256, account):
    if (values.get("name") != "scholarchain-phase12-monthly-gross-monitor"
            or values.get("budget_type") != "COST" or values.get("time_unit") != "MONTHLY"
            or not _budget_amount_is_exact_twenty(values.get("limit_amount")) or values.get("limit_unit") != "USD"
            or values.get("account_id") not in (None, "", account)):
        raise Invalid("budget monitor amount, type, period, or name differs from reviewed scope")
    cost_types = values.get("cost_types")
    if (type(cost_types) is not list or len(cost_types) != 1
            or type(cost_types[0]) is not dict
            or cost_types[0].get("include_credit") is not False
            or cost_types[0].get("include_refund") is not False
            or cost_types[0].get("include_tax") is not True):
        raise Invalid("budget monitor must exclude credits/refunds and include tax")
    notifications = values.get("notification")
    if type(notifications) is not list or len(notifications) != 3:
        raise Invalid("budget monitor requires exactly three actual-cost email thresholds")
    observed = []
    for row in notifications:
        if type(row) is not dict:
            raise Invalid("budget notification malformed")
        subscribers = row.get("subscriber_email_addresses")
        if type(subscribers) not in (list, set) or len(subscribers) != 1 or type(next(iter(subscribers))) is not str:
            raise Invalid("budget notification must have one email subscriber")
        email = next(iter(subscribers))
        threshold = row.get("threshold")
        if type(threshold) is not int:
            raise Invalid("budget threshold type is invalid")
        observed.append((threshold, row.get("notification_type"), row.get("threshold_type"),
                         row.get("comparison_operator"), hashlib.sha256(email.strip().encode("utf-8")).hexdigest()))
        sns = row.get("subscriber_sns_topic_arns")
        if sns not in (None, []) and not (type(sns) in (list, set) and len(sns) == 0):
            raise Invalid("budget notifications cannot use SNS topics")
    expected = [(n, "ACTUAL", "ABSOLUTE_VALUE", "GREATER_THAN", recipient_sha256) for n in (10, 15, 20)]
    if sorted(observed) != expected:
        raise Invalid("budget thresholds or recipient binding differ from exact reviewed scope")


def _no_true_unknowns(value):
    if type(value) is dict:
        return all(_no_true_unknowns(item) for item in value.values())
    if type(value) is list:
        return all(_no_true_unknowns(item) for item in value)
    return value is None or value is False


def _expected_emr_service_policy(resources, account, region, updated, managed_network=False, fleet_contract=False):
    def value(address, key):
        row = resources.get(address)
        values = row.get("values") if type(row) is dict else None
        result = values.get(key) if type(values) is dict else None
        if type(result) is not str or not result:
            raise Invalid("EMR service policy update lacks exact planned resource identity")
        return result
    if region != "us-east-2" or not re.fullmatch(r"[0-9]{12}", account):
        raise Invalid("EMR service policy update is outside the exact Ohio account scope")
    node_role = value("aws_iam_role.emr_ec2[0]", "arn")
    profile = value("aws_iam_instance_profile.emr[0]", "arn")
    kms = value("aws_kms_key.data", "arn")
    cluster = resources.get("aws_emr_cluster.main[0]")
    cluster_values = cluster.get("values") if type(cluster) is dict else None
    ec2_attributes = cluster_values.get("ec2_attributes") if type(cluster_values) is dict else None
    selected_subnet = (ec2_attributes[0].get("subnet_id") if type(ec2_attributes) is list
                       and len(ec2_attributes) == 1 and type(ec2_attributes[0]) is dict else None)
    subnet_rows = [(address, row) for address, row in resources.items()
                   if type(address) is str and re.fullmatch(r'aws_subnet\.data\["[A-Za-z0-9-]{1,64}"\]', address)]
    matching_subnets = []
    for address, row in subnet_rows:
        values = row.get("values") if type(row) is dict else None
        if type(values) is dict and values.get("id") == selected_subnet:
            matching_subnets.append(values)
    subnet_id = matching_subnets[0].get("id") if len(matching_subnets) == 1 else None
    if type(selected_subnet) is not str or subnet_id != selected_subnet:
        raise Invalid("EMR service policy update lacks the exact selected subnet")
    sg = [value(a, "id") for a in ("aws_security_group.emr_primary[0]", "aws_security_group.emr_core[0]", "aws_security_group.emr_service_access[0]")]
    regional = "arn:aws:ec2:us-east-2:ACCOUNT:"
    def arn(suffix): return regional.replace("ACCOUNT", account) + suffix
    describe_actions = ["ec2:DescribeAvailabilityZones", "ec2:DescribeInstances", "ec2:DescribeImages", "ec2:DescribeKeyPairs", "ec2:DescribeSubnets", "ec2:DescribeSecurityGroups", "ec2:DescribeRouteTables", "ec2:DescribeVpcAttribute", "ec2:DescribeVpcs", "ec2:DescribeInternetGateways", "ec2:DescribeNatGateways", "ec2:DescribeVpcEndpoints", "ec2:DescribeTags", "ec2:DescribeLaunchTemplates", "ec2:DescribeInstanceTypes"]
    if updated: describe_actions += ["ec2:DescribeAccountAttributes", "ec2:DescribeNetworkInterfaces", "ec2:DescribeNetworkAcls"]
    if fleet_contract:
        describe_actions += ["ec2:DescribeInstanceTypeOfferings", "ec2:DescribeCapacityReservations",
                             "ec2:DescribeDhcpOptions", "ec2:DescribePlacementGroups",
                             "ec2:DescribeVolumes", "ec2:DescribeVolumeStatus"]
    template_actions = (["ec2:CreateFleet", "ec2:CreateLaunchTemplateVersion", "ec2:RunInstances"]
                        if updated else "ec2:CreateFleet")
    network_actions = (["ec2:CreateFleet", "ec2:RunInstances"] if updated else "ec2:CreateFleet")
    if managed_network:
        network_actions = ["ec2:CreateFleet", "ec2:RunInstances", "ec2:CreateLaunchTemplate", "ec2:CreateLaunchTemplateVersion"]
    network_resources = [arn("network-interface/*"), "arn:aws:ec2:us-east-2::image/ami-*"]
    exact_network_actions = ["ec2:CreateNetworkInterface", "ec2:RunInstances", "ec2:CreateFleet",
                             "ec2:CreateLaunchTemplate", "ec2:CreateLaunchTemplateVersion"]
    fleet_condition = {"aws:RequestedRegion":region}
    if not fleet_contract:
        fleet_condition["aws:RequestTag/for-use-with-amazon-emr-managed-policies"] = "true"
    tag_create_condition = {"aws:RequestedRegion":region,
                            "ec2:CreateAction":["RunInstances","CreateFleet","CreateLaunchTemplate","CreateNetworkInterface"]}
    if not fleet_contract:
        tag_create_condition["aws:RequestTag/for-use-with-amazon-emr-managed-policies"] = "true"
    return {"Version":"2012-10-17", "Statement":[
        {"Sid":"DescribeRegionalProvisioningResources","Effect":"Allow","Action":describe_actions,"Resource":"*","Condition":{"StringEquals":{"aws:RequestedRegion":region}}},
        {"Sid":"ReadExactConfiguredNodeIdentity","Effect":"Allow","Action":["iam:GetRole","iam:GetInstanceProfile"],"Resource":[node_role,profile]},
        {"Sid":"CreateOnDemandFleetInAccountRegion" if fleet_contract else "CreateOnDemandFleetWithEmrRequestTag","Effect":"Allow","Action":"ec2:CreateFleet","Resource":arn("fleet/*"),"Condition":{"StringEquals":fleet_condition}},
        {"Sid":"CreateTaggedLaunchTemplates","Effect":"Allow","Action":"ec2:CreateLaunchTemplate","Resource":arn("launch-template/*"),"Condition":{"StringEquals":{"aws:RequestedRegion":region,"aws:RequestTag/for-use-with-amazon-emr-managed-policies":"true"}}},
        {"Sid":"LaunchOnDemandInstancesAndVolumesWithEmrRequestTag","Effect":"Allow","Action":["ec2:RunInstances","ec2:CreateFleet"],"Resource":[arn("instance/*"),arn("volume/*")],"Condition":{"StringEquals":{"aws:RequestedRegion":region,"aws:RequestTag/for-use-with-amazon-emr-managed-policies":"true"}}},
        {"Sid":"CreateTaggedEmrNetworkInterfaces","Effect":"Allow","Action":"ec2:CreateNetworkInterface","Resource":arn("network-interface/*"),"Condition":{"StringEquals":{"aws:RequestedRegion":region,"aws:RequestTag/for-use-with-amazon-emr-managed-policies":"true"}}},
        {"Sid":"CreateFleetOnExactConfiguredNetworkAndRegionalImages","Effect":"Allow","Action":network_actions,"Resource":network_resources + ([] if managed_network else [arn(f"subnet/{subnet_id}"), *(arn(f"security-group/{i}") for i in sg)]),"Condition":{"StringEquals":{"aws:RequestedRegion":region}}},
        {"Sid":"CreateFleetFromEmrTaggedLaunchTemplate","Effect":"Allow","Action":template_actions,"Resource":arn("launch-template/*"),"Condition":{"StringEquals":{"aws:RequestedRegion":region,"aws:ResourceTag/for-use-with-amazon-emr-managed-policies":"true"}}},
        {"Sid":"CreateTagsDuringSupportedProvisioning","Effect":"Allow","Action":"ec2:CreateTags","Resource":[arn("instance/*"),arn("volume/*"),arn("network-interface/*"),arn("launch-template/*")],"Condition":{"StringEquals":tag_create_condition}},
        *([{"Sid":"TagExistingEmrManagedResources","Effect":"Allow","Action":"ec2:CreateTags","Resource":[arn("instance/*"),arn("volume/*"),arn("network-interface/*"),arn("launch-template/*")],"Condition":{"StringEquals":{"aws:RequestedRegion":region,"aws:ResourceTag/for-use-with-amazon-emr-managed-policies":"true"}}}] if fleet_contract else []),
        {"Sid":"ManageTaggedClusterCompute","Effect":"Allow","Action":["ec2:TerminateInstances","ec2:DeleteFleets","ec2:DeleteLaunchTemplate","ec2:DeleteNetworkInterface","ec2:AttachNetworkInterface","ec2:DetachNetworkInterface","ec2:DeleteTags"],"Resource":[arn("instance/*"),arn("volume/*"),arn("network-interface/*"),arn("launch-template/*"),arn("fleet/*")],"Condition":{"StringEquals":{"aws:RequestedRegion":region,"aws:ResourceTag/for-use-with-amazon-emr-managed-policies":"true"}}},
        {"Sid":"ManageRulesOnThreeConfiguredSecurityGroups","Effect":"Allow","Action":["ec2:AuthorizeSecurityGroupIngress","ec2:AuthorizeSecurityGroupEgress","ec2:RevokeSecurityGroupIngress","ec2:RevokeSecurityGroupEgress"],"Resource":[*(arn(f"security-group/{i}") for i in sg)],"Condition":{"StringEquals":{"aws:RequestedRegion":region}}},
        {"Sid":"PassOnlyEmrNodeProfileToEc2","Effect":"Allow","Action":"iam:PassRole","Resource":node_role,"Condition":{"StringEquals":{"iam:PassedToService":"ec2.amazonaws.com"}}},
        {"Sid":"DescribeEmrKmsKey","Effect":"Allow","Action":"kms:DescribeKey","Resource":kms},
        {"Sid":"GrantEmrUseOfDataKey","Effect":"Allow","Action":"kms:CreateGrant","Resource":kms,"Condition":{"Bool":{"kms:GrantIsForAWSResource":"true"}}},
        {"Sid":"UseEmrDataKey","Effect":"Allow","Action":["kms:Encrypt","kms:Decrypt","kms:GenerateDataKey*"],"Resource":kms},
    ]}


def _add_exact_managed_network_statement(policy, resources, account, region):
    cluster = resources.get("aws_emr_cluster.main[0]")
    values = cluster.get("values") if type(cluster) is dict else None
    attrs = values.get("ec2_attributes") if type(values) is dict else None
    selected = attrs[0].get("subnet_id") if type(attrs) is list and len(attrs) == 1 and type(attrs[0]) is dict else None
    subnet_rows = [row for address, row in resources.items()
                   if type(address) is str and re.fullmatch(r'aws_subnet\.data\["[A-Za-z0-9-]{1,64}"\]', address)
                   and type(row) is dict and type(row.get("values")) is dict and row["values"].get("id") == selected]
    if type(selected) is not str or len(subnet_rows) != 1:
        raise Invalid("managed-policy network rule requires the exact selected data subnet")
    subnet_id = subnet_rows[0]["values"]["id"]
    sg_ids = []
    for address in ("aws_security_group.emr_primary[0]", "aws_security_group.emr_core[0]", "aws_security_group.emr_service_access[0]"):
        row = resources.get(address)
        vals = row.get("values") if type(row) is dict else None
        identifier = vals.get("id") if type(vals) is dict else None
        if type(identifier) is not str or not re.fullmatch(r"sg-[0-9a-f]+", identifier):
            raise Invalid("managed-policy network rule requires the exact three EMR security groups")
        sg_ids.append(identifier)
    network = policy["Statement"]
    insert_at = next((index + 1 for index, item in enumerate(network)
                      if type(item) is dict and item.get("Sid") == "CreateFleetOnExactConfiguredNetworkAndRegionalImages"),
                     len(network))
    network.insert(insert_at, {"Sid":"CreateInExactEmrTaggedNetwork","Effect":"Allow",
                    "Action":["ec2:CreateNetworkInterface", "ec2:RunInstances", "ec2:CreateFleet",
                              "ec2:CreateLaunchTemplate", "ec2:CreateLaunchTemplateVersion"],
                    "Resource":[f"arn:aws:ec2:{region}:{account}:subnet/{subnet_id}",
                                *(f"arn:aws:ec2:{region}:{account}:security-group/{i}" for i in sg_ids)],
                    "Condition":{"StringEquals":{"aws:RequestedRegion":region,
                                  "aws:ResourceTag/for-use-with-amazon-emr-managed-policies":"true"}}})
    return policy


def _emr_service_policy_update_allowed(row, resources, account, region):
    if (row.get("address") != "aws_iam_role_policy.emr_service[0]"
            or row.get("type") != "aws_iam_role_policy" or row.get("mode") != "managed"):
        return False
    change = row.get("change")
    if (type(change) is not dict or change.get("actions") != ["update"]
            or change.get("replace_paths") not in (None, []) or not _no_true_unknowns(change.get("after_unknown"))):
        return False
    before, after = change.get("before"), change.get("after")
    if (type(before) is not dict or type(after) is not dict
            or type(before.get("name")) is not str or not before["name"].endswith("-emr-provisioning")
            or after.get("name") != before.get("name")
            or type(before.get("role")) is not str or not before["role"]
            or after.get("role") != before.get("role")
            or type(before.get("policy")) is not str or type(after.get("policy")) is not str):
        return False
    role = resources.get("aws_iam_role.emr_service[0]")
    role_values = role.get("values") if type(role) is dict else None
    if type(role_values) is not dict or before["role"] != role_values.get("id"):
        return False
    try:
        old_policy, new_policy = json.loads(before["policy"]), json.loads(after["policy"])
        # The current applied policy is the exact plan-09 policy (the prior
        # narrowly scoped provisioning update). The successor adds only the
        # documented tagged-network resource cells.
        expected_old = _add_exact_managed_network_statement(
            _expected_emr_service_policy(resources, account, region, updated=True, managed_network=True),
            resources, account, region)
        expected_new = _add_exact_managed_network_statement(
            _expected_emr_service_policy(resources, account, region, updated=True, managed_network=True, fleet_contract=True),
            resources, account, region)
    except Exception:
        return False
    if not _strict_json_equal(old_policy, expected_old) or not _strict_json_equal(new_policy, expected_new):
        return False
    if (type(old_policy) is not dict or type(new_policy) is not dict
            or set(old_policy) != {"Version", "Statement"} or set(new_policy) != {"Version", "Statement"}
            or old_policy.get("Version") != "2012-10-17" or new_policy.get("Version") != "2012-10-17"
            or type(old_policy.get("Statement")) is not list or type(new_policy.get("Statement")) is not list):
        return False
    return _strict_json_equal(new_policy, expected_new)


_EMR_MANAGED_POLICY_TAG = "for-use-with-amazon-emr-managed-policies"


def _emr_managed_tag_update_allowed(row, resources):
    """Admit only adding the EMR managed-policy tag to the selected cluster network."""
    if (type(row) is not dict or row.get("mode") != "managed"
            or row.get("change", {}).get("actions") != ["update"]
            or row.get("type") not in ("aws_subnet", "aws_security_group")):
        return False
    change = row["change"]
    if (change.get("replace_paths") not in (None, [])
            or not _no_true_unknowns(change.get("after_unknown"))):
        return False
    before, after = change.get("before"), change.get("after")
    if type(before) is not dict or type(after) is not dict:
        return False
    address = row.get("address")
    if type(address) is not str:
        return False
    allowed = {}
    cluster = resources.get("aws_emr_cluster.main[0]")
    values = cluster.get("values") if type(cluster) is dict else None
    attrs = values.get("ec2_attributes") if type(values) is dict else None
    subnet_id = attrs[0].get("subnet_id") if type(attrs) is list and len(attrs) == 1 and type(attrs[0]) is dict else None
    subnet_rows = [(name, item) for name, item in resources.items()
                   if type(name) is str and re.fullmatch(r'aws_subnet\.data\["[A-Za-z0-9-]{1,64}"\]', name)
                   and type(item) is dict and type(item.get("values")) is dict
                   and item["values"].get("id") == subnet_id]
    if (type(subnet_id) is not str or not re.fullmatch(r"subnet-[0-9a-f]+", subnet_id)
            or len(subnet_rows) != 1):
        return False
    allowed[subnet_rows[0][0]] = ("aws_subnet", subnet_id)
    for sg_address in ("aws_security_group.emr_primary[0]", "aws_security_group.emr_core[0]",
                       "aws_security_group.emr_service_access[0]"):
        sg_row = resources.get(sg_address)
        sg_values = sg_row.get("values") if type(sg_row) is dict else None
        sg_id = sg_values.get("id") if type(sg_values) is dict else None
        if type(sg_id) is not str or not re.fullmatch(r"sg-[0-9a-f]+", sg_id):
            return False
        allowed[sg_address] = ("aws_security_group", sg_id)
    expected_type, expected_id = allowed.get(address, (None, None))
    planned_row = resources.get(address)
    planned_values = planned_row.get("values") if type(planned_row) is dict else None
    if (expected_type is None or row.get("type") != expected_type
            or type(planned_values) is not dict or planned_values.get("id") != expected_id
            or before.get("id") != expected_id or after.get("id") != expected_id):
        return False
    if set(before) != set(after):
        return False
    for key in set(before) - {"tags", "tags_all"}:
        if before.get(key) != after.get(key):
            return False
    for key in ("tags", "tags_all"):
        old_tags, new_tags = before.get(key), after.get(key)
        if key == "tags" and (type(old_tags) is not dict or type(new_tags) is not dict):
            return False
        if old_tags is None and new_tags is None:
            continue
        if type(old_tags) is not dict or type(new_tags) is not dict:
            return False
        if _EMR_MANAGED_POLICY_TAG in old_tags or new_tags.get(_EMR_MANAGED_POLICY_TAG) != "true":
            return False
        expected = dict(old_tags)
        expected[_EMR_MANAGED_POLICY_TAG] = "true"
        if new_tags != expected:
            return False
    return True


def _verify_emr_managed_network_tags(resources):
    cluster = resources.get("aws_emr_cluster.main[0]")
    values = cluster.get("values") if type(cluster) is dict else None
    attrs = values.get("ec2_attributes") if type(values) is dict else None
    subnet_id = attrs[0].get("subnet_id") if type(attrs) is list and len(attrs) == 1 and type(attrs[0]) is dict else None
    subnet_rows = [(address, row) for address, row in resources.items()
                   if type(address) is str and re.fullmatch(r'aws_subnet\.data\["[A-Za-z0-9-]{1,64}"\]', address)
                   and type(row) is dict and type(row.get("values")) is dict
                   and row["values"].get("id") == subnet_id]
    if type(subnet_id) is not str or not re.fullmatch(r"subnet-[0-9a-f]+", subnet_id) or len(subnet_rows) != 1:
        raise Invalid("EMR managed-policy tag requires the unique selected data subnet")
    targets = [("EMR selected subnet", "aws_subnet", subnet_id, subnet_rows[0][1])]
    for address in ("aws_security_group.emr_primary[0]", "aws_security_group.emr_core[0]",
                    "aws_security_group.emr_service_access[0]"):
        row = resources.get(address)
        row_values = row.get("values") if type(row) is dict else None
        identifier = row_values.get("id") if type(row_values) is dict else None
        if type(identifier) is not str or not re.fullmatch(r"sg-[0-9a-f]+", identifier):
            raise Invalid(f"EMR managed-policy tag requires the exact identity at {address}")
        targets.append((address, "aws_security_group", identifier, row))
    for label, expected_type, expected_id, row in targets:
        if type(row) is not dict or row.get("type") != expected_type:
            raise Invalid(f"EMR managed-policy tag resource type differs at {label}")
        row_values = row.get("values") if type(row) is dict else None
        tags = row_values.get("tags") if type(row_values) is dict else None
        if (type(row_values) is not dict or row_values.get("id") != expected_id
                or type(tags) is not dict or tags.get(_EMR_MANAGED_POLICY_TAG) != "true"):
            raise Invalid(f"EMR managed-policy tag is missing on {label}")


def _is_exact_retained_sts_noop(row):
    if (type(row) is not dict or row.get("address") != 'aws_vpc_endpoint.interface["sts"]'
            or row.get("type") != "aws_vpc_endpoint" or row.get("mode") != "managed"):
        return False
    change = row.get("change")
    return (type(change) is dict and change.get("actions") == ["no-op"]
            and _strict_json_equal(change.get("before"), change.get("after"))
            and change.get("replace_paths") in (None, [])
            and _no_true_unknowns(change.get("after_unknown")))


def verify_emr_only_target(manifest, source_sha, account, region, plan_sha, plan_json_path):
    """Validate a narrowly scoped EMR producer stage with applications held stopped."""
    emr_first = type(manifest) is dict and manifest.get("schema") == EMR_FIRST_STAGE_SCHEMA
    fields = {"schema", "source_sha", "account", "region", "plan_sha256", "plan_json_sha256",
              "desired_role_counts", "emr_action_inventory", "emr_bindings_sha256",
              "stop_watchdog_path", "stop_watchdog_sha256"}
    if emr_first:
        fields.update({"interface_endpoint_addresses", "budget_monitor", "graph_object_lock_create_address"})
    if type(manifest) is not dict or set(manifest) != fields:
        raise Invalid("EMR-only descriptor schema invalid")
    if (manifest["schema"] not in (EMR_ONLY_STAGE_SCHEMA, EMR_FIRST_STAGE_SCHEMA)
            or (manifest["source_sha"], manifest["account"], manifest["region"]) != (source_sha, account, region)
            or manifest["plan_sha256"] != plan_sha or manifest["plan_json_sha256"] != sha(plan_json_path)
            or not HEX.fullmatch(manifest["emr_bindings_sha256"])
            or manifest["stop_watchdog_path"] != "scripts/phase6/emr/ohio-candidate-20261112/bound_watchdog.py"
            or not HEX.fullmatch(manifest["stop_watchdog_sha256"])):
        raise Invalid("EMR-only descriptor plan/source/target binding mismatch")
    root_path = Path(__file__).resolve().parents[2]
    watchdog = root_path / manifest["stop_watchdog_path"]
    if watchdog.is_symlink() or not watchdog.is_file() or sha(watchdog) != manifest["stop_watchdog_sha256"]:
        raise Invalid("EMR-only stop/watchdog helper is not present at its approved hash")
    plan = json_limited(plan_json_path, MAX_PLAN_JSON)
    root = plan.get("planned_values", {}).get("root_module")
    if type(root) is not dict:
        raise Invalid("EMR-only plan planned resources missing")
    roles = ("query", "graph", "vector", "ranking", "synthesis", "verification", "worker")
    counts, resources = {}, {}
    for row in _walk_planned_resources(root):
        address = row.get("address")
        if type(address) is not str:
            continue
        if "private_operator" in address or row.get("type") == "aws_secretsmanager_secret_version":
            raise Invalid("EMR-only stage forbids operator and secret version resources")
        if row.get("type") in ("aws_nat_gateway", "aws_eip"):
            raise Invalid("EMR-only stage forbids NAT and public egress resources")
        resources[address] = row
        match = re.search(r'aws_ecs_service\.service\["(query|graph|vector|ranking|synthesis|verification|worker)"\]$', address)
        if match:
            values = row.get("values")
            desired = values.get("desired_count") if type(values) is dict else None
            if type(desired) is not int or match.group(1) in counts:
                raise Invalid("EMR-only service desired count malformed or duplicated")
            counts[match.group(1)] = desired
    if counts != {role: 0 for role in roles} or manifest["desired_role_counts"] != counts:
        raise Invalid("EMR-only route requires exactly seven desired-zero services")
    emr_first_endpoint_addresses = None
    if emr_first:
        if any(type(row.get("type")) is str and row["type"].startswith("aws_neptune_") for row in resources.values()):
            raise Invalid("EMR-first stage must keep Neptune disabled")
        selected_endpoint_names = _emr_first_endpoint_names_for_addresses(manifest["interface_endpoint_addresses"])
        emr_first_endpoint_addresses = _verify_emr_first_endpoints(resources, region, selected_endpoint_names)
        if (manifest["interface_endpoint_addresses"] != list(emr_first_endpoint_addresses)
                or manifest["graph_object_lock_create_address"] not in (None, "aws_s3_bucket_object_lock_configuration.published_loader_graph[0]")
                or (manifest["budget_monitor"] is not None and (type(manifest["budget_monitor"]) is not dict
                    or set(manifest["budget_monitor"]) != {"address", "recipient_sha256"}
                    or manifest["budget_monitor"]["address"] != "aws_budgets_budget.monthly_gross_monitor[0]"
                    or not HEX.fullmatch(str(manifest["budget_monitor"]["recipient_sha256"])) ))):
            raise Invalid("EMR-first endpoint, budget, or graph retention descriptor differs from exact reviewed scope")
        budget_row = resources.get("aws_budgets_budget.monthly_gross_monitor[0]")
        if manifest["budget_monitor"] is not None:
            if type(budget_row) is not dict or budget_row.get("type") != "aws_budgets_budget":
                raise Invalid("EMR-first budget monitor planned value is missing")
            _verify_budget_values(budget_row.get("values", {}), manifest["budget_monitor"]["recipient_sha256"], account)
    cluster = resources.get("aws_emr_cluster.main[0]")
    if type(cluster) is not dict or cluster.get("type") != "aws_emr_cluster":
        raise Invalid("EMR-only route requires the source-owned cluster")
    values = cluster.get("values")
    cluster_change = next((row.get("change") for row in plan.get("resource_changes", [])
                          if type(row) is dict and row.get("address") == "aws_emr_cluster.main[0]"
                          and type(row.get("change")) is dict), None)
    computed_bindings_proven = (_emr_cluster_config_proves_computed_bindings(plan)
                                and type(cluster_change) is dict
                                and _emr_cluster_after_unknown_proves_computed_bindings(cluster_change))
    if (type(values) is not dict or values.get("release_label") != "emr-7.14.0"
            or values.get("termination_protection") is not True or values.get("ebs_root_volume_size", 0) < 32
            or "security_configuration" not in values or values.get("applications") != ["Hadoop", "Spark"]):
        raise Invalid("EMR release, encryption, or Hadoop/Spark binding is not approved")
    cluster_tags = values.get("tags")
    if type(cluster_tags) is not dict or cluster_tags.get(_EMR_MANAGED_POLICY_TAG) != "true":
        raise Invalid("EMR cluster must carry the exact managed-policy request tag")
    _verify_emr_managed_network_tags(resources)
    def one(value):
        if type(value) is list and len(value) == 1:
            value = value[0]
        return value if type(value) is dict else None
    binding_keys = ("release_label", "applications", "service_role", "ec2_attributes", "master_instance_fleet",
                    "core_instance_fleet", "security_configuration", "ebs_root_volume_size", "bootstrap_action",
                    "configurations_json", "log_uri", "tags")
    sec_resource = resources.get("aws_emr_security_configuration.main[0]")
    sec_values = sec_resource.get("values") if type(sec_resource) is dict else None
    if type(sec_values) is not dict or not sec_values.get("configuration"):
        raise Invalid("EMR security configuration resource is missing")
    try:
        security_configuration = json.loads(sec_values["configuration"])
    except (TypeError, ValueError):
        raise Invalid("EMR security configuration JSON is malformed") from None
    imds = security_configuration.get("InstanceMetadataServiceConfiguration") if type(security_configuration) is dict else None
    if (type(imds) is not dict or set(imds) != {"MinimumInstanceMetadataServiceVersion", "HttpPutResponseHopLimit"}
            or type(imds.get("MinimumInstanceMetadataServiceVersion")) is not int
            or imds.get("MinimumInstanceMetadataServiceVersion") != 2
            or type(imds.get("HttpPutResponseHopLimit")) is not int
            or imds.get("HttpPutResponseHopLimit") != 1):
        raise Invalid("EMR configuration must require IMDSv2 with hop limit 1")
    binding_projection = {key: values.get(key) for key in binding_keys}
    binding_projection["security_configuration_json"] = sec_values.get("configuration")
    scaling = resources.get("aws_emr_managed_scaling_policy.main[0]")
    scaling_values = scaling.get("values") if type(scaling) is dict else None
    compute = one(scaling_values.get("compute_limits")) if type(scaling_values) is dict else None
    if (compute is None or compute.get("unit_type") != "InstanceFleetUnits"
            or compute.get("minimum_capacity_units") != 1
            or type(compute.get("maximum_capacity_units")) not in (int, float)
            or type(compute.get("maximum_ondemand_capacity_units")) not in (int, float)
            or type(compute.get("maximum_core_capacity_units")) not in (int, float)
            or compute.get("maximum_capacity_units") != 2
            or compute.get("maximum_ondemand_capacity_units") != 2
            or compute.get("maximum_core_capacity_units") != 2):
        raise Invalid("EMR managed scaling must use exactly two total, on-demand, and core InstanceFleetUnits")
    binding_projection["managed_scaling_policy"] = scaling_values
    actual_binding_sha = hashlib.sha256(json.dumps(binding_projection, sort_keys=True, separators=(",", ":")).encode()).hexdigest()
    if actual_binding_sha != manifest["emr_bindings_sha256"]:
        raise Invalid("EMR artifact, network, role, TLS, or capacity bindings differ from descriptor")
    fleets = tuple(one(values.get(key)) for key in ("master_instance_fleet", "core_instance_fleet"))
    if any(type(f) is not dict or f.get("target_on_demand_capacity") != 1 or f.get("target_spot_capacity") != 0
           for f in fleets):
        raise Invalid("EMR fleets must be one fixed on-demand master and core")
    for fleet in fleets:
        configs = fleet.get("instance_type_configs")
        if (type(configs) is not list or len(configs) != 1 or configs[0].get("instance_type") != "m5.xlarge"
                or type(configs[0].get("weighted_capacity")) is not int
                or configs[0].get("weighted_capacity") != 1):
            raise Invalid("EMR fleets must use one m5.xlarge InstanceFleetUnit per instance")
        ebs = one(configs[0].get("ebs_config"))
        if type(ebs) is not dict or ebs.get("size") != 32 or ebs.get("type") != "gp3":
            raise Invalid("EMR data volumes differ from reviewed encrypted gp3 capacity")
    actions = values.get("bootstrap_action")
    if type(actions) is not list or len(actions) != 1 or type(actions[0]) is not dict:
        raise Invalid("EMR published runtime bootstrap binding missing")
    bootstrap = actions[0]
    args = bootstrap.get("args")
    if (type(bootstrap.get("path")) is not str or not bootstrap["path"].startswith("s3://")
            or type(args) is not list or len(args) != 6 or not all(type(x) is str and x for x in args)
            or not re.fullmatch(r"[0-9a-f]{64}", args[0])
            or not all(x.startswith(("s3://", "hdfs://", "viewfs://")) for x in args[1:])):
        raise Invalid("EMR bootstrap artifacts/configuration are not fully bound")
    try:
        emr_security = json.loads(sec_values.get("configuration", "{}"))
        encryption = emr_security["EncryptionConfiguration"]
        transit = encryption["InTransitEncryptionConfiguration"]["TLSCertificateConfiguration"]["S3Object"]
        disk = encryption["AtRestEncryptionConfiguration"]["LocalDiskEncryptionConfiguration"]
        s3_encryption = encryption["AtRestEncryptionConfiguration"]["S3EncryptionConfiguration"]
    except Exception:
        raise Invalid("EMR TLS or at-rest encryption configuration is missing") from None
    if (encryption.get("EnableInTransitEncryption") is not True or encryption.get("EnableAtRestEncryption") is not True
            or not isinstance(transit, str) or not transit.startswith("s3://")
            or disk.get("EnableEbsEncryption") is not True
            or s3_encryption.get("EncryptionMode") != "SSE-KMS"
            or type(disk.get("AwsKmsKey")) is not str
            or disk.get("AwsKmsKey") != s3_encryption.get("AwsKmsKey")
            or not re.fullmatch(rf"arn:aws:kms:{re.escape(region)}:{re.escape(account)}:key/[0-9a-fA-F-]{{36}}", disk.get("AwsKmsKey", ""))):
        raise Invalid("EMR TLS, root, or EBS encryption is not enabled")
    if (not one(values.get("ec2_attributes"))
            or ("service_role" not in values and not computed_bindings_proven)):
        raise Invalid("EMR subnet, security groups, profile, or service role binding missing")
    ec2 = one(values.get("ec2_attributes"))
    computed_ec2_keys = ("instance_profile", "emr_managed_master_security_group",
                         "emr_managed_slave_security_group", "service_access_security_group")
    missing_computed_ec2 = any(key not in ec2 for key in computed_ec2_keys)
    if missing_computed_ec2 and not computed_bindings_proven:
        raise Invalid("EMR computed profile or security-group bindings lack exact source references")
    planned_addresses = set(resources)
    fixed_prerequisites = {"aws_vpc.main", "aws_kms_key.data", "aws_iam_role.emr_service[0]",
                           "aws_iam_role.emr_ec2[0]", "aws_iam_instance_profile.emr[0]",
                           "aws_security_group.emr_primary[0]", "aws_security_group.emr_core[0]",
                           "aws_security_group.emr_service_access[0]", "aws_security_group.endpoint",
                           'aws_vpc_endpoint.interface["sts"]',
                           "aws_vpc_security_group_egress_rule.emr_primary_endpoint[0]",
                           "aws_vpc_security_group_ingress_rule.endpoint_emr_primary[0]",
                           "aws_vpc_security_group_egress_rule.emr_core_endpoint[0]",
                           "aws_vpc_security_group_ingress_rule.endpoint_emr_core[0]"}
    if (not fixed_prerequisites.issubset(planned_addresses)
            or not any(re.fullmatch(r'aws_subnet\.data\["[A-Za-z0-9-]{1,64}"\]', address) for address in planned_addresses)
            or "subnet_id" not in ec2
            or (not computed_bindings_proven and any(key not in ec2 for key in computed_ec2_keys))):
        raise Invalid("EMR exact private subnet, owning KMS/VPC, SG, profile, or role prerequisites are incomplete")
    _verify_emr_sts_endpoint(resources, region, account)
    changes = plan.get("resource_changes")
    if type(changes) is not list or len(changes) > 10000:
        raise Invalid("EMR-only saved-plan action inventory invalid")
    inventory = []
    retained_sts_noop = False
    for row in changes:
        if type(row) is not dict or type(row.get("change")) is not dict:
            raise Invalid("EMR-only action row malformed")
        address, kind, actions = row.get("address"), row.get("type"), row["change"].get("actions")
        if address == 'aws_vpc_endpoint.interface["sts"]' and actions == ["no-op"]:
            if not _is_exact_retained_sts_noop(row):
                raise Invalid("retained STS endpoint NoOp must preserve its exact validated configuration")
            retained_sts_noop = True
            continue
        if actions in (["no-op"], ["read"]):
            continue
        policy_update_allowed = (actions == ["update"] and _emr_service_policy_update_allowed(row, resources, account, region))
        create_allowed = (type(address) is str and type(kind) is str and actions == ["create"]
                          and EMR_ONLY_CREATE_ADDRESS.fullmatch(address))
        if emr_first and kind in ("aws_vpc_security_group_egress_rule", "aws_vpc_security_group_ingress_rule"):
            expected_kind = ("aws_vpc_security_group_egress_rule" if type(address) is str
                             and address.startswith("aws_vpc_security_group_egress_rule.")
                             else "aws_vpc_security_group_ingress_rule")
            create_allowed = (actions == ["create"] and address in EMR_FIRST_SECURITY_RULE_ADDRESSES
                              and kind == expected_kind)
        if emr_first and actions == ["create"]:
            if address in ("aws_cloudwatch_metric_alarm.emr_idle[0]",
                           "aws_cloudwatch_metric_alarm.emr_unhealthy[0]"):
                create_allowed = _verify_emr_alarm_create(row, address, plan, region)
            elif address in ("aws_vpc_security_group_egress_rule.emr_s3_gateway[0]",
                             "aws_vpc_security_group_egress_rule.emr_core_s3_gateway[0]"):
                create_allowed = _verify_emr_s3_egress_create(row, address, plan, region)
        if (emr_first and address in emr_first_endpoint_addresses and kind == "aws_vpc_endpoint"
                and actions == ["create"]):
            create_allowed = True
        if (emr_first and manifest["budget_monitor"] is not None
                and address == manifest["budget_monitor"]["address"] and kind == "aws_budgets_budget"
                and actions == ["create"]):
            after = row["change"].get("after")
            if (row.get("mode") != "managed" or row["change"].get("before") is not None
                    or row["change"].get("replace_paths") not in (None, []) or type(after) is not dict):
                raise Invalid("EMR-first budget action is not an exact create")
            _verify_budget_values(after, manifest["budget_monitor"]["recipient_sha256"], account)
            create_allowed = True
        graph_lock_address = manifest.get("graph_object_lock_create_address") if emr_first else None
        if (graph_lock_address and address == graph_lock_address
                and kind == "aws_s3_bucket_object_lock_configuration" and actions == ["create"]):
            _verify_published_graph_object_lock_create(row, plan)
            create_allowed = True
        shared_update_allowed = ((address == "aws_kms_key.data" and kind == "aws_kms_key")
                                 or (address == "aws_cloudwatch_dashboard.main" and kind == "aws_cloudwatch_dashboard"))
        scaling_policy_replacement_allowed = (
            emr_first and address == "aws_emr_managed_scaling_policy.main[0]"
            and kind == "aws_emr_managed_scaling_policy" and actions == ["delete", "create"]
            and _verify_emr_scaling_policy_cluster_replacement(row, plan, region))
        managed_tag_update_allowed = (actions == ["update"] and _emr_managed_tag_update_allowed(row, resources))
        allowed = (create_allowed or policy_update_allowed or scaling_policy_replacement_allowed
                   or managed_tag_update_allowed
                   or (type(actions) is list and actions == ["update"] and shared_update_allowed))
        if not allowed:
            raise Invalid("EMR-only plan includes an unapproved action or unrelated mutation")
        inventory.append({"address": address, "actions": actions})
    inventory.sort(key=lambda row: row["address"])
    addresses = {row["address"] for row in inventory}
    required_stage_addresses = {"aws_emr_cluster.main[0]", "aws_emr_managed_scaling_policy.main[0]"}
    sts_created = 'aws_vpc_endpoint.interface["sts"]' in addresses
    if not (sts_created or retained_sts_noop):
        raise Invalid("EMR-only plan must create or exactly retain the validated STS endpoint")
    if emr_first:
        emr_first_required_endpoints = set(emr_first_endpoint_addresses)
        if retained_sts_noop:
            emr_first_required_endpoints.discard('aws_vpc_endpoint.interface["sts"]')
        required_stage_addresses.update(emr_first_required_endpoints)
        if manifest["budget_monitor"] is not None:
            required_stage_addresses.add(manifest["budget_monitor"]["address"])
        if manifest["graph_object_lock_create_address"]:
            required_stage_addresses.add(manifest["graph_object_lock_create_address"])
    if (not required_stage_addresses.issubset(addresses) or inventory != manifest["emr_action_inventory"]):
        raise Invalid("EMR-only descriptor action inventory differs from saved plan")
    return manifest



def verify_manifest_target(path, source_sha, account, region, plan_sha=None, plan_json_path=None,
                           terraform_configuration_sha256=None):
    manifest = json_limited(path, MAX)
    if type(manifest) is dict and manifest.get("schema") == ONEOFF_VERIFICATION_STAGE_SCHEMA:
        if not plan_sha or not plan_json_path:
            raise Invalid("one-off verification descriptor requires exact saved-plan bindings")
        return _verify_oneoff_verification_target(manifest, source_sha, account, region, plan_sha,
                                                  plan_json_path, terraform_configuration_sha256)
    if type(manifest) is dict and manifest.get("schema") == BUDGET_MONITOR_STAGE_SCHEMA:
        if not plan_sha or not plan_json_path:
            raise Invalid("budget monitor descriptor requires exact saved-plan bindings")
        return verify_budget_monitor_target(manifest, source_sha, account, region, plan_sha, plan_json_path,
                                            terraform_configuration_sha256)
    if type(manifest) is dict and manifest.get("schema") in (
            ZERO_TASK_STAGE_SCHEMA, ZERO_TASK_DASHBOARD_STAGE_SCHEMA,
            ZERO_TASK_GRAPH_SEAL_STAGE_SCHEMA):
        if not plan_sha or not plan_json_path:
            raise Invalid("zero-task prerequisite descriptor requires exact saved-plan bindings")
        return _verify_zero_task_prerequisite_target(manifest, source_sha, account, region, plan_sha, plan_json_path,
                                                     terraform_configuration_sha256)
    if type(manifest) is dict and manifest.get("schema") in (EMR_ONLY_STAGE_SCHEMA, EMR_FIRST_STAGE_SCHEMA):
        if not plan_sha or not plan_json_path:
            raise Invalid("EMR descriptor requires exact saved-plan bindings")
        return verify_emr_only_target(manifest, source_sha, account, region, plan_sha, plan_json_path)
    if type(manifest) is dict and manifest.get("schema") == "scholarchain.phase12.metadata-only-stage.v1":
        if not plan_sha or not plan_json_path:
            raise Invalid("metadata-only descriptor requires exact saved-plan bindings")
        return verify_metadata_stage_target(manifest, source_sha, account, region, plan_sha, plan_json_path)
    roles = ("query", "graph", "vector", "ranking", "synthesis", "verification", "worker")
    if (type(manifest) is not dict or set(manifest) != {"source_sha", "roles"}
            or manifest["source_sha"] != source_sha or type(manifest["roles"]) is not dict
            or set(manifest["roles"]) != set(roles)):
        raise Invalid("deployment manifest source or role inventory invalid")
    arn_pattern = re.compile(r"^arn:aws(?:-[a-z0-9-]+)?:ecs:([a-z0-9-]+):([0-9]{12}):")
    repo_pattern = re.compile(r"^([0-9]{12})\.dkr\.ecr\.([a-z0-9-]+)\.amazonaws\.com(?:\.cn)?/")
    for role in roles:
        row = manifest["roles"][role]
        if type(row) is not dict:
            raise Invalid("deployment manifest role row invalid")
        for field in ("cluster_arn", "task_definition_arn"):
            match = arn_pattern.match(row.get(field, ""))
            if not match or match.groups() != (region, account):
                raise Invalid("deployment manifest target differs from approved account or region")
        match = repo_pattern.match(row.get("repository_uri", ""))
        if not match or match.groups() != (account, region):
            raise Invalid("deployment manifest target differs from approved account or region")


def verify_absent_state(backend, approval, args):
    """Validate a human-attested, plan-only first-use receipt; never grant apply."""
    expected = {"schema", "backend_type", "backend_key", "state_path", "tf_data_dir", "backend_metadata_sha256",
                "workspace", "account", "region", "state_lineage", "serial", "state_sha256",
                "backend_configuration_sha256", "observed_at", "state_status", "campaign_id"}
    if type(backend) is not dict or set(backend) != expected or backend.get("schema") != "scholarchain.phase12.backend-state.v2":
        raise Invalid("first-use backend receipt schema is incomplete")
    if (backend["backend_type"] != "local" or backend["state_status"] != "ABSENT_FIRST_USE"
            or backend["workspace"] != "default" or backend["backend_metadata_sha256"] != "ABSENT"
            or backend["state_lineage"] is not None or backend["serial"] is not None or backend["state_sha256"] is not None
            or approval["backend_metadata_sha256"] != "ABSENT"
            or (backend["account"], backend["region"]) != (approval["account"], approval["region"])
            or approval["tf_data_dir"] != backend["tf_data_dir"]
            or backend["tf_data_dir"] != args.tf_data_dir
            or backend["backend_configuration_sha256"] != config_hash(args.tf_root)):
        raise Invalid("first-use absence receipt does not bind the approved local plan context")
    if not isinstance(backend["campaign_id"], str) or not re.fullmatch(r"[a-z0-9][a-z0-9-]{2,47}", backend["campaign_id"]):
        raise Invalid("invalid first-use campaign identifier")
    try:
        observed = datetime.fromisoformat(backend["observed_at"].replace("Z", "+00:00"))
        if observed.tzinfo is None:
            raise Invalid("first-use absence observation requires UTC timezone")
    except (AttributeError, ValueError) as exc:
        raise Invalid("invalid first-use absence observation timestamp") from exc
    state_path = Path(backend["state_path"])
    data_dir = Path(args.tf_data_dir)
    tf_root = Path(args.tf_root)
    if (not state_path.is_absolute() or ".." in state_path.parts or state_path.is_symlink() or backend["backend_key"] != str(state_path)
            or not data_dir.is_absolute() or data_dir.is_symlink()):
        raise Invalid("first-use expected local state path is unsafe")
    for path in (state_path, data_dir, Path(args.output_path)):
        for parent in (path, *path.parents):
            if parent.is_symlink() or (hasattr(parent, "is_junction") and parent.is_junction()):
                raise Invalid("first-use state, data, and plan paths cannot traverse symlinks")
    if (backend["campaign_id"] not in state_path.parts or Path(args.output_path).parent.name != backend["campaign_id"]
            or state_path.parent.name != "state" or state_path.parent.parent != Path(args.output_path).parent):
        raise Invalid("first-use state and plan paths must use the approved campaign-specific directory")
    forbidden = (state_path, Path(str(state_path) + ".backup"), Path(str(state_path) + ".lock.info"),
                 state_path.parent / f".{state_path.name}.lock.info",
                 data_dir / "terraform.tfstate", data_dir / "terraform.tfstate.backup",
                 data_dir / "terraform.tfstate.lock.info", data_dir / "environment", data_dir / "workspaces",
                 data_dir / ".terraform.tfstate.lock.info",
                 tf_root / ".terraform" / "terraform.tfstate", tf_root / ".terraform" / "environment",
                 tf_root / ".terraform" / "terraform.tfstate.backup",
                 tf_root / ".terraform" / "terraform.tfstate.lock.info",
                 tf_root / ".terraform" / ".terraform.tfstate.lock.info",
                 tf_root / "terraform.tfstate.d", tf_root / ".terraform" / "workspace",
                 tf_root / ".terraform" / "workspaces", tf_root / "terraform.tfstate",
                 tf_root / "terraform.tfstate.backup", tf_root / "terraform.tfstate.lock.info",
                 tf_root / ".terraform.tfstate.lock.info",
                 Path(str(state_path) + ".tflock"))
    if any(p.exists() or p.is_symlink() for p in forbidden):
        raise Invalid("first-use plan requires state, backup, lock-info, and workspace metadata to remain absent")
    tf_files = [*tf_root.glob("*.tf"), *tf_root.glob("*.tf.json")]
    if any(re.search(r'\bbackend\s+"|"backend"\s*:', p.read_text(encoding="utf-8")) for p in tf_files):
        raise Invalid("first-use plan supports only Terraform's implicit local backend")
    if args.mode == "apply" or approval["kind"] != "PHASE12_FIRST_USE_PLAN" or approval["status"] != "HUMAN_APPROVED_ABSENT_STATE_PLAN_ONLY":
        raise Invalid("first-use absence approval is plan-only")


def check(args):
    approval = obj(args.approval)
    identity = obj(args.identity) if args.identity else None
    common = {"kind", "status", "source_sha", "source_tree_sha", "expires_at", "account", "region", "principal_arn", "aws_profile",
              "provider_lock_sha256", "tfvars_sha256", "backend_receipt_sha256",
              "configuration_sha256", "terraform_binary_sha256", "aws_cli_binary_sha256", "tf_data_dir", "backend_metadata_sha256", "max_runtime_seconds", "max_gross_cost_usd"}
    if type(approval) is not dict:
        raise Invalid("approval must be an object")
    if args.mode == "apply" and not args.manifest:
        raise Invalid("apply requires a deployment descriptor; a first-use plan-only approval cannot authorize apply")
    apply_manifest = json_limited(args.manifest, MAX) if args.mode == "apply" else None
    coordinator_plan = approval.get("status") == COORDINATOR_PLAN_STATUS
    if coordinator_plan and (args.mode != "plan" or approval.get("kind") != "PHASE12_KNOWN_STATE_REFRESH_PLAN"):
        raise Invalid("coordinator decision status is valid only for known-state plan mode")
    known_state_refresh = args.mode == "plan" and approval.get("kind") == "PHASE12_KNOWN_STATE_REFRESH_PLAN"
    expected_keys = common | {"plan_output_path"} if args.mode == "plan" else common | {"plan_sha256", "plan_receipt_sha256", "plan_review_sha256", "deployment_manifest_sha256", "apply_evidence_path", "max_stabilization_seconds"}
    if known_state_refresh:
        expected_keys = expected_keys | {"refresh_authorized"}
    if coordinator_plan:
        expected_keys = expected_keys | {"coordinator_decision_path", "coordinator_decision_sha256"}
    if set(approval) != expected_keys:
        raise Invalid("approval fields must match exact schema")
    first_use = approval.get("kind") == "PHASE12_FIRST_USE_PLAN"
    if not GIT.fullmatch(approval["source_sha"]) or approval["source_sha"] != args.source_sha:
        raise Invalid("source revision binding mismatch")
    if not re.fullmatch(r"[0-9a-f]{40}", approval["source_tree_sha"]) or approval["source_tree_sha"] != args.source_tree_sha:
        raise Invalid("source tree binding mismatch")
    try:
        expiry = datetime.fromisoformat(approval["expires_at"].replace("Z", "+00:00"))
        if expiry.tzinfo is None or expiry <= datetime.now(timezone.utc):
            raise Invalid("approval expired or lacks UTC timezone")
    except (AttributeError, ValueError) as exc:
        raise Invalid("invalid approval expiry") from exc
    if type(approval["account"]) is not str or not re.fullmatch(r"[0-9]{12}", approval["account"]):
        raise Invalid("invalid account binding")
    if type(approval["aws_profile"]) is not str or not approval["aws_profile"] or approval["aws_profile"] != args.profile:
        raise Invalid("AWS profile differs from approval")
    principal = approval["principal_arn"]
    principal_pattern = (r"arn:aws(?:-us-gov|-cn)?:iam::[0-9]{12}:(?:user|role)/[A-Za-z0-9+=,.@_/-]+"
                         r"|arn:aws(?:-us-gov|-cn)?:sts::[0-9]{12}:assumed-role/[A-Za-z0-9+=,.@_-]+/[A-Za-z0-9+=,.@_-]+")
    if (type(principal) is not str or not re.fullmatch(principal_pattern, principal)
            or principal.split(":")[4] != approval["account"]):
        raise Invalid("principal ARN does not bind to approved account")
    if type(approval["region"]) is not str or not re.fullmatch(r"[a-z]{2}(-gov)?-[a-z]+-[0-9]", approval["region"]):
        raise Invalid("invalid region binding")
    if identity is not None:
        if type(identity) is not dict or set(identity) != {"Account", "Arn"}:
            raise Invalid("AWS identity response schema mismatch")
        if identity["Account"] != approval["account"] or identity["Arn"] != approval["principal_arn"]:
            raise Invalid("AWS account or principal differs from approval")
    if args.region != approval["region"]:
        raise Invalid("AWS region differs from approval")
    bound_path = approval["plan_output_path"] if args.mode == "plan" else approval["apply_evidence_path"]
    actual_path = args.output_path if args.mode == "plan" else args.evidence_path
    if type(bound_path) is not str or not Path(bound_path).is_absolute() or str(Path(bound_path)) != actual_path:
        raise Invalid("approved artifact path differs from requested output path")
    if args.mode == "apply":
        verify_manifest_target(args.manifest, approval["source_sha"], approval["account"], approval["region"],
                               sha(args.plan), args.plan_json, config_hash(args.tf_root))
    backend = obj(args.backend)
    plan_policy = validate_plan_authority(approval, args.mode, backend.get("schema") if type(backend) is dict else None)
    if coordinator_plan:
        verify_coordinator_plan_decision(approval)
    first_use = plan_policy["first_use"]
    known_state_refresh = plan_policy["known_state_refresh"]
    if first_use:
        verify_absent_state(backend, approval, args)
        actual = {"provider_lock_sha256": sha(args.lock), "tfvars_sha256": sha(args.tfvars),
                  "backend_receipt_sha256": sha(args.backend), "configuration_sha256": config_hash(args.tf_root),
                  "terraform_binary_sha256": sha(args.terraform), "aws_cli_binary_sha256": sha(args.aws_cli)}
        if backend["backend_configuration_sha256"] != actual["configuration_sha256"]:
            raise Invalid("first-use receipt does not bind current Terraform configuration")
        for key, value in actual.items():
            if approval[key] != value or not HEX.fullmatch(value):
                raise Invalid(f"approval binding mismatch: {key}")
        if type(approval["max_runtime_seconds"]) is not int or not 1 <= approval["max_runtime_seconds"] <= 600:
            raise Invalid("approval runtime bound invalid")
        if type(approval["max_gross_cost_usd"]) not in (int, float) or not 0 <= approval["max_gross_cost_usd"] <= 25:
            raise Invalid("approval gross-before-credit cost bound invalid")
        return approval["max_runtime_seconds"], 0
    backend_keys = {"schema", "backend_type", "backend_key", "state_path", "tf_data_dir", "backend_metadata_sha256", "workspace", "account", "region", "state_lineage", "serial", "state_sha256", "backend_configuration_sha256", "observed_at"}
    if type(backend) is not dict or set(backend) != backend_keys or backend["schema"] != "scholarchain.phase12.backend-state.v1":
        raise Invalid("backend/state receipt schema is incomplete")
    if (backend["account"], backend["region"]) != (approval["account"], approval["region"]):
        raise Invalid("backend account or region differs from approval")
    if approval["tf_data_dir"] != args.tf_data_dir or approval["tf_data_dir"] != backend["tf_data_dir"]:
        raise Invalid("Terraform data directory differs from human approval or backend receipt")
    if (backend["backend_type"] != "local" or type(backend["backend_key"]) is not str or not backend["backend_key"] or
            type(backend["state_path"]) is not str or not Path(backend["state_path"]).is_absolute() or
            type(backend["tf_data_dir"]) is not str or not Path(backend["tf_data_dir"]).is_absolute() or
            type(backend["workspace"]) is not str or backend["workspace"] != "default" or
            type(backend["state_lineage"]) is not str or not backend["state_lineage"] or
            type(backend["serial"]) is not int or backend["serial"] < 0 or
            not isinstance(backend["state_sha256"], str) or not HEX.fullmatch(backend["state_sha256"])):
        raise Invalid("backend/state lineage fields invalid")
    state_path = Path(backend["state_path"])
    if state_path.is_symlink() or not state_path.is_file() or backend["backend_key"] != str(state_path):
        raise Invalid("approved local backend state path is missing or inconsistent")
    if sha(state_path) != backend["state_sha256"]:
        raise Invalid("local backend state fingerprint mismatch")
    data_dir = Path(args.tf_data_dir)
    metadata = data_dir / "terraform.tfstate"
    if not data_dir.is_absolute() or data_dir.is_symlink():
        raise Invalid("Terraform data directory is not an approved absolute directory")
    metadata_binding = backend["backend_metadata_sha256"]
    if metadata_binding == "ABSENT_IMPLICIT_LOCAL":
        tf_files = [*Path(args.tf_root).glob("*.tf"), *Path(args.tf_root).glob("*.tf.json")]
        if any(re.search(r'\bbackend\s+"|"backend"\s*:', p.read_text(encoding="utf-8")) for p in tf_files):
            raise Invalid("absent-metadata sentinel requires Terraform's implicit local backend")
        root_metadata = Path(args.tf_root) / ".terraform" / "terraform.tfstate"
        if metadata.exists() or metadata.is_symlink() or root_metadata.exists() or root_metadata.is_symlink():
            raise Invalid("backend metadata appeared after implicit-local approval")
        if approval["backend_metadata_sha256"] != metadata_binding:
            raise Invalid("approval/backend metadata absence sentinel mismatch")
    else:
        if not HEX.fullmatch(metadata_binding) or metadata.is_symlink() or not metadata.is_file():
            raise Invalid("initialized Terraform data directory metadata is missing or differs")
        metadata_sha = sha(metadata)
        if metadata_sha != metadata_binding or metadata_sha != approval["backend_metadata_sha256"]:
            raise Invalid("initialized backend metadata fingerprint mismatch")
        tf_files = [*Path(args.tf_root).glob("*.tf"), *Path(args.tf_root).glob("*.tf.json")]
        if any(re.search(r'\bbackend\s+"|"backend"\s*:', p.read_text(encoding="utf-8")) for p in tf_files):
            raise Invalid("initialized metadata route supports only the implicit local backend")
        metadata_obj = json_limited(metadata, MAX)
        backend_meta = metadata_obj.get("backend") if type(metadata_obj) is dict else None
        config_meta = backend_meta.get("config") if type(backend_meta) is dict else None
        if (type(backend_meta) is not dict or backend_meta.get("type") != "local"
                or type(config_meta) is not dict or type(config_meta.get("path")) is not str):
            raise Invalid("initialized backend metadata does not prove a local state path")
        configured_path = Path(config_meta["path"])
        if not configured_path.is_absolute():
            configured_path = Path(args.tf_root) / configured_path
        if configured_path.resolve() != state_path.resolve():
            raise Invalid("initialized local backend path differs from approved state path")
    actual = {
        "provider_lock_sha256": sha(args.lock), "tfvars_sha256": sha(args.tfvars),
        "backend_receipt_sha256": sha(args.backend), "configuration_sha256": config_hash(args.tf_root),
        "terraform_binary_sha256": sha(args.terraform), "aws_cli_binary_sha256": sha(args.aws_cli),
    }
    if backend["backend_configuration_sha256"] != actual["configuration_sha256"]:
        raise Invalid("backend receipt does not bind current Terraform configuration")
    for key, value in actual.items():
        if approval[key] != value or not HEX.fullmatch(value):
            raise Invalid(f"approval binding mismatch: {key}")
    runtime_limit = 1200 if known_state_refresh else (600 if args.mode == "plan" else apply_runtime_limit_for_manifest(apply_manifest))
    if type(approval["max_runtime_seconds"]) is not int or not 1 <= approval["max_runtime_seconds"] <= runtime_limit:
        raise Invalid("approval runtime bound invalid")
    if type(approval["max_gross_cost_usd"]) not in (int, float) or not 0 <= approval["max_gross_cost_usd"] <= 25:
        raise Invalid("approval gross-before-credit cost bound invalid")
    if args.mode == "apply" and (type(approval["max_stabilization_seconds"]) is not int or not 1 <= approval["max_stabilization_seconds"] <= 600):
        raise Invalid("apply stabilization bound invalid")
    if args.mode == "apply":
        for field, value in (("plan_sha256", sha(args.plan)), ("plan_receipt_sha256", sha(args.plan_receipt))):
            if approval[field] != value:
                raise Invalid(f"approval binding mismatch: {field}")
        if approval["deployment_manifest_sha256"] != sha(args.manifest):
            raise Invalid("deployment manifest approval binding mismatch")
        review = json_limited(args.plan_review, MAX)
        fields = {"kind", "source_sha", "account", "region", "plan_sha256", "plan_json_sha256",
                  "reviewed_controls", "resource_actions", "stateful_action_addresses", "reviewed_gross_cost_usd"}
        if type(review) is not dict or set(review) != fields or review["kind"] != "SCHOLARCHAIN_PHASE12_PLAN_REVIEW_V1":
            raise Invalid("plan action review receipt schema invalid")
        if (review["source_sha"], review["account"], review["region"], review["plan_sha256"]) != (approval["source_sha"], approval["account"], approval["region"], approval["plan_sha256"]):
            raise Invalid("plan action review identity mismatch")
        if approval["plan_review_sha256"] != sha(args.plan_review) or review["plan_json_sha256"] != sha(args.plan_json):
            raise Invalid("plan JSON or action review digest mismatch")
        if review["reviewed_controls"] != ["iam", "network", "encryption"]:
            raise Invalid("IAM/network/encryption review incomplete")
        plan_doc = json_limited(args.plan_json, MAX_PLAN_JSON)
        changes = plan_doc.get("resource_changes") if type(plan_doc) is dict else None
        if type(changes) is not list or len(changes) > 10000:
            raise Invalid("plan JSON resource change inventory invalid")
        inventory, stateful = [], []
        for change in changes:
            if type(change) is not dict or type(change.get("address")) is not str or type(change.get("change")) is not dict:
                raise Invalid("plan JSON resource change malformed")
            actions = change["change"].get("actions")
            if type(actions) is not list or any(type(action) is not str for action in actions):
                raise Invalid("plan JSON action list malformed")
            inventory.append({"address": change["address"], "actions": actions})
            if actions not in (["no-op"], ["read"]):
                stateful.append(change["address"])
        inventory.sort(key=lambda row: (row["address"], row["actions"]))
        if review["resource_actions"] != inventory or review["stateful_action_addresses"] != sorted(stateful):
            raise Invalid("plan action inventory or stateful action review mismatch")
        cost = review["reviewed_gross_cost_usd"]
        if type(cost) not in (int, float) or not 0 <= cost <= approval["max_gross_cost_usd"]:
            raise Invalid("reviewed gross cost exceeds independent approval bound")
    return (approval["max_runtime_seconds"], approval.get("max_stabilization_seconds", 0))


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--mode", choices=("plan", "apply"), required=True)
    p.add_argument("--preflight", action="store_true")
    for name in ("approval", "approval-sha256", "source-sha", "source-tree-sha", "region", "profile", "tf-data-dir", "tf-root", "lock", "tfvars", "backend", "terraform"):
        p.add_argument("--" + name, required=True)
    p.add_argument("--identity")
    p.add_argument("--output-path")
    p.add_argument("--evidence-path")
    p.add_argument("--aws-cli", required=True)
    p.add_argument("--plan")
    p.add_argument("--plan-receipt")
    p.add_argument("--plan-json")
    p.add_argument("--plan-review")
    p.add_argument("--manifest")
    a = p.parse_args()
    try:
        if not a.preflight and not a.identity:
            raise Invalid("live AWS identity file required")
        if a.preflight and a.identity:
            raise Invalid("identity is unavailable during preflight")
        if not HEX.fullmatch(a.approval_sha256) or sha(a.approval) != a.approval_sha256:
            raise Invalid("independently supplied approval hash mismatch")
        if a.mode == "apply" and (not a.plan or not a.plan_receipt or not a.plan_json or not a.plan_review or not a.manifest):
            raise Invalid("apply requires exact saved plan, receipt, plan JSON, action review, and manifest")
        if a.mode == "plan" and not a.output_path or a.mode == "apply" and not a.evidence_path:
            raise Invalid("approved output path is required")
        runtime, stabilization = check(a)
        print(f"{runtime}\t{stabilization}" if a.mode == "apply" else runtime)
        return 0
    except (Invalid, OSError, TypeError) as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())


