#!/usr/bin/env python3
"""Bounded local receipt and ECS evidence validation; performs no I/O beyond named files."""
import argparse
import hashlib
import json
import re
import sys
from pathlib import Path

MAX_BYTES = 1024 * 1024
MAX_PLAN_BYTES = 50 * 1024 * 1024
SHA = re.compile(r"^[0-9a-f]{64}$")
GIT_SHA = re.compile(r"^[0-9a-f]{40}$")
ARN = re.compile(r"^arn:(aws(?:-[a-z0-9-]+)?):([a-z0-9-]+):([a-z0-9-]+):([0-9]{12}):(.+)$")
ECR_URI = re.compile(r"^([0-9]{12})\.dkr\.ecr\.([a-z0-9-]+)\.amazonaws\.com(?:\.cn)?/([a-z0-9._/-]+)$")
ROLES = ("query", "graph", "vector", "ranking", "synthesis", "verification", "worker")


class Invalid(ValueError):
    pass


class Pending(Invalid):
    """Validated manifest-bound service is still converging."""
    pass


def reject_pairs(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise Invalid("duplicate JSON key")
        result[key] = value
    return result


def read_bytes(name, max_bytes=MAX_BYTES):
    path = Path(name)
    if path.is_symlink() or not path.is_file():
        raise Invalid(f"not a regular non-symlink file: {name}")
    if path.stat().st_size > max_bytes:
        raise Invalid(f"file exceeds {max_bytes} bytes: {name}")
    data = path.read_bytes()
    if len(data) > max_bytes:
        raise Invalid(f"file exceeds {max_bytes} bytes: {name}")
    return data


def digest(name, max_bytes=MAX_BYTES):
    return hashlib.sha256(read_bytes(name, max_bytes)).hexdigest()


def json_file(name):
    try:
        return json.loads(read_bytes(name).decode("utf-8"), object_pairs_hook=reject_pairs,
                          parse_constant=lambda _: (_ for _ in ()).throw(Invalid("invalid JSON number")))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise Invalid(f"invalid JSON file: {name}") from exc


def exact_object(value, keys, label):
    if type(value) is not dict or set(value) != set(keys):
        raise Invalid(f"{label} must contain exactly: {', '.join(keys)}")


def valid_hash(value, label):
    if not isinstance(value, str) or not SHA.fullmatch(value):
        raise Invalid(f"invalid {label} SHA-256")


def valid_arn(value, label):
    match = ARN.fullmatch(value) if isinstance(value, str) else None
    if not match:
        raise Invalid(f"invalid {label} ARN")
    return match.groups()


def receipt(name):
    data = read_bytes(name)
    try:
        text = data.decode("ascii")
    except UnicodeDecodeError as exc:
        raise Invalid("plan receipt must be ASCII") from exc
    result = {}
    allowed = {"source_sha", "provider_lock_sha256", "tfvars_sha256", "backend_receipt_sha256", "plan_sha256", "terraform_detailed_exit"}
    for line in text.splitlines():
        if not line or line.count("=") != 1:
            raise Invalid("malformed plan receipt line")
        key, value = line.split("=", 1)
        if key not in allowed or key in result or not value:
            raise Invalid("duplicate, empty, or unrecognized plan receipt field")
        result[key] = value
    if set(result) != allowed:
        raise Invalid("plan receipt fields are incomplete")
    if not GIT_SHA.fullmatch(result["source_sha"]):
        raise Invalid("invalid source Git SHA")
    for key in allowed - {"source_sha", "terraform_detailed_exit"}:
        valid_hash(result[key], key)
    if result["terraform_detailed_exit"] not in ("0", "2"):
        raise Invalid("invalid Terraform detailed exit code")
    return result


def verify_plan(args):
    r = receipt(args.receipt)
    actual = {
        "source_sha": args.source_sha,
        "plan_sha256": digest(args.plan, MAX_PLAN_BYTES),
        "provider_lock_sha256": digest(args.lock),
        "tfvars_sha256": digest(args.tfvars),
        "backend_receipt_sha256": digest(args.backend_receipt),
    }
    if not GIT_SHA.fullmatch(actual["source_sha"]):
        raise Invalid("invalid current source SHA")
    for field, value in actual.items():
        if r[field] != value:
            raise Invalid(f"plan receipt binding mismatch: {field}")
    signoff = json_file(args.signoff)
    fields = ("status", "source_sha", "plan_sha256", "provider_lock_sha256", "tfvars_sha256", "backend_receipt_sha256")
    exact_object(signoff, fields, "signoff")
    if signoff["status"] != "HUMAN_APPROVED_EXACT_PLAN":
        raise Invalid("signoff status is not HUMAN_APPROVED_EXACT_PLAN")
    for field, value in actual.items():
        if signoff[field] != value:
            raise Invalid(f"signoff binding mismatch: {field}")
    return r


def verify_manifest(name, source_sha):
    obj = json_file(name)
    exact_object(obj, ("source_sha", "roles"), "deployment manifest")
    if obj["source_sha"] != source_sha or not GIT_SHA.fullmatch(obj["source_sha"]):
        raise Invalid("deployment manifest source SHA mismatch")
    if type(obj["roles"]) is not dict or set(obj["roles"]) != set(ROLES):
        raise Invalid("manifest must define exactly the seven required roles")
    shared_cluster = None
    for role in ROLES:
        row = obj["roles"][role]
        keys = ("cluster_arn", "service_name", "task_definition_arn", "repository_uri", "image_digest", "expected_running_count")
        exact_object(row, keys, f"role {role}")
        cluster_partition, cluster_service, cluster_region, cluster_account, cluster_resource = valid_arn(row["cluster_arn"], f"{role} cluster")
        task_partition, task_service, task_region, task_account, task_resource = valid_arn(row["task_definition_arn"], f"{role} task definition")
        if (cluster_partition not in ("aws", "aws-us-gov", "aws-cn") or cluster_service != "ecs"
                or cluster_region == "" or cluster_account == "" or task_partition != cluster_partition
                or task_service != "ecs" or task_region != cluster_region or task_account != cluster_account
                or not cluster_resource.startswith("cluster/") or not task_resource.startswith("task-definition/")):
            raise Invalid(f"{role} cluster/task definition ARN partition, service, region, account, or resource is invalid")
        cluster_name = cluster_resource.removeprefix("cluster/")
        family_revision = task_resource.removeprefix("task-definition/")
        if not cluster_name or not re.fullmatch(r"[A-Za-z0-9_-]+", cluster_name):
            raise Invalid(f"invalid {role} ECS cluster name")
        if shared_cluster is None:
            shared_cluster = ((cluster_partition, cluster_service, cluster_region, cluster_account), cluster_name)
        elif shared_cluster != ((cluster_partition, cluster_service, cluster_region, cluster_account), cluster_name):
            raise Invalid("all roles must use the same ECS cluster ARN")
        if row["service_name"] != role:
            raise Invalid(f"{role} service name must match the Terraform service name")
        family_match = re.fullmatch(r"([A-Za-z0-9_-]+)-([A-Za-z0-9_-]+):([1-9][0-9]*)", family_revision)
        if not family_match or family_match.group(2) != role or family_match.group(1) != cluster_name:
            raise Invalid(f"{role} task definition family/revision does not match the shared cluster naming contract")
        ecr = ECR_URI.fullmatch(row["repository_uri"]) if isinstance(row["repository_uri"], str) else None
        if not ecr or ecr.group(1) != cluster_account or ecr.group(2) != cluster_region or ecr.group(3) != f"{cluster_name}/{role}":
            raise Invalid(f"{role} repository URI must match its account, region, cluster prefix, and role")
        if not isinstance(row["image_digest"], str) or not re.fullmatch(r"sha256:[0-9a-f]{64}", row["image_digest"]):
            raise Invalid(f"invalid {role} immutable image digest")
        if type(row["expected_running_count"]) is not int or row["expected_running_count"] <= 0:
            raise Invalid(f"{role} expected_running_count must be positive")
    return obj


def verify_role(args):
    manifest = verify_manifest(args.manifest, args.source_sha)
    row = manifest["roles"].get(args.role)
    if row is None:
        raise Invalid("unknown service role")
    cluster_partition, cluster_service, cluster_region, cluster_account, cluster_resource = valid_arn(row["cluster_arn"], "cluster")
    cluster_name = cluster_resource.removeprefix("cluster/")
    services, tasks, definition = (json_file(p) for p in (args.services, args.tasks, args.task_definition))
    if type(services) is not dict or services.get("failures") not in (None, []):
        raise Invalid("ECS describe-services response contains failures")
    sv = services.get("services")
    if type(sv) is not list or len(sv) != 1 or type(sv[0]) is not dict:
        raise Invalid("ECS describe-services response must contain exactly one service")
    service = sv[0]
    if service.get("serviceName") != row["service_name"] or service.get("clusterArn") != row["cluster_arn"]:
        raise Invalid("ECS service name or cluster ARN differs from the manifest")
    if service.get("status") != "ACTIVE":
        raise Invalid("ECS service status is not ACTIVE")
    expected_service_arn = ":".join(row["cluster_arn"].split(":")[:5]) + ":service/" + row["cluster_arn"].split(":", 5)[5].removeprefix("cluster/") + "/" + row["service_name"]
    if service.get("serviceArn") != expected_service_arn:
        raise Invalid("ECS service ARN differs from the manifest role and cluster")
    wanted_images = (row["repository_uri"] + ":" + manifest["source_sha"],
                     row["repository_uri"] + "@" + row["image_digest"])
    if service.get("taskDefinition") != row["task_definition_arn"]:
        raise Invalid("service current task definition differs from manifest")
    if service.get("desiredCount") != row["expected_running_count"]:
        raise Invalid("service desired count differs from manifest")
    running = service.get("runningCount")
    if type(running) is not int or running < 0:
        raise Invalid("service running count is malformed")
    if running > row["expected_running_count"]:
        raise Invalid("service running count exceeds manifest expected count")
    deployments = service.get("deployments")
    if type(deployments) is not list or len(deployments) != 1 or type(deployments[0]) is not dict:
        raise Invalid("service deployment inventory is malformed")
    deployment = deployments[0]
    if deployment.get("taskDefinition") != row["task_definition_arn"]:
        raise Invalid("service deployment revision differs from manifest")
    rollout_state = deployment.get("rolloutState")
    if rollout_state not in ("COMPLETED", "IN_PROGRESS"):
        raise Invalid("service rollout state is failed or unknown")
    if (type(definition) is not dict
            or definition.get("failures") is not None and definition.get("failures") != []):
        raise Invalid("ECS describe-task-definition response contains failures")
    taskdef = definition.get("taskDefinition")
    if type(taskdef) is not dict or taskdef.get("taskDefinitionArn") != row["task_definition_arn"]:
        raise Invalid("task definition ARN differs from the manifest")
    expected_family = row["task_definition_arn"].split(":task-definition/", 1)[1].rsplit(":", 1)[0]
    if taskdef.get("family") != expected_family:
        raise Invalid("task definition family differs from the manifest ARN")
    containers = taskdef.get("containerDefinitions")
    if (type(containers) is not list or len(containers) != 1 or type(containers[0]) is not dict
            or containers[0].get("name") != args.role or containers[0].get("image") not in wanted_images
            or containers[0].get("essential") is not True):
        raise Invalid("task definition must contain exactly the expected role container and manifest-bound image")
    listed = tasks.get("tasks") if type(tasks) is dict else None
    if type(tasks) is not dict or tasks.get("failures") not in (None, []):
        raise Invalid("ECS describe-tasks response contains failures")
    if tasks.get("evidence_kind") == "derived_empty_inventory":
        if (tasks.get("api_called") is not False or tasks.get("tasks") != []
                or not isinstance(tasks.get("source"), str)
                or not isinstance(tasks.get("source_sha256"), str)
                or not SHA.fullmatch(tasks["source_sha256"])):
            raise Invalid("derived empty inventory provenance is malformed")
        raise Pending("derived empty inventory is not DescribeTasks evidence")
    if type(listed) is not list or len(listed) > row["expected_running_count"]:
        raise Invalid("running task inventory exceeds expected count or is malformed")
    seen = set()
    for task in listed:
        task_arn = task.get("taskArn") if type(task) is dict else None
        task_match = ARN.fullmatch(task_arn) if isinstance(task_arn, str) else None
        if (type(task) is not dict or task.get("taskDefinitionArn") != row["task_definition_arn"]
                or task.get("clusterArn") != row["cluster_arn"] or task.get("lastStatus") != "RUNNING"
                or task.get("desiredStatus") != "RUNNING"
                or task.get("group") != "service:" + row["service_name"]
                or not task_match or task_match.group(1) != cluster_partition
                or task_match.group(2) != "ecs" or task_match.group(3) != cluster_region
                or task_match.group(4) != cluster_account
                or not re.fullmatch(rf"task/{re.escape(cluster_name)}/[0-9a-fA-F]{{32}}", task_match.group(5))
                or task_arn in seen):
            raise Invalid("running task identity, cluster, status, service, or uniqueness differs from manifest")
        seen.add(task["taskArn"])
        containers = task.get("containers")
        if (type(containers) is not list or len(containers) != 1 or type(containers[0]) is not dict
                or containers[0].get("name") != args.role or containers[0].get("image") not in wanted_images
                or containers[0].get("imageDigest") != row["image_digest"]
                or containers[0].get("lastStatus") != "RUNNING"):
            raise Invalid("running task must have exactly the expected role container, image, and digest")
    if (rollout_state == "IN_PROGRESS" or running < row["expected_running_count"]
            or len(listed) < row["expected_running_count"]):
        raise Pending("manifest-bound service is still stabilizing")
    if rollout_state != "COMPLETED":
        raise Invalid("service rollout is not complete")
    print(json.dumps({"role": args.role, "cluster_arn": row["cluster_arn"], "service_name": row["service_name"],
                      "task_definition_arn": row["task_definition_arn"], "expected_running_count": row["expected_running_count"]}, separators=(",", ":")))


def role_fields(args):
    obj = verify_manifest(args.manifest, args.source_sha)
    row = obj["roles"].get(args.role)
    if row is None:
        raise Invalid("unknown service role")
    print("\t".join((row["cluster_arn"], row["service_name"], row["task_definition_arn"],
                     row["repository_uri"], row["image_digest"], str(row["expected_running_count"]))))


def main():
    parser = argparse.ArgumentParser()
    subs = parser.add_subparsers(dest="command", required=True)
    p = subs.add_parser("verify-plan")
    for arg in ("receipt", "plan", "lock", "tfvars", "backend-receipt", "signoff", "source-sha"):
        p.add_argument("--" + arg, required=True)
    p = subs.add_parser("verify-manifest")
    p.add_argument("--manifest", required=True); p.add_argument("--source-sha", required=True)
    p = subs.add_parser("verify-role")
    for arg in ("manifest", "source-sha", "role", "services", "tasks", "task-definition"):
        p.add_argument("--" + arg, required=True)
    p = subs.add_parser("role-fields")
    for arg in ("manifest", "source-sha", "role"):
        p.add_argument("--" + arg, required=True)
    args = parser.parse_args()
    try:
        if args.command == "verify-plan":
            result = verify_plan(args)
            print(json.dumps(result, separators=(",", ":")))
        elif args.command == "verify-manifest":
            obj = verify_manifest(args.manifest, args.source_sha)
            print(json.dumps(obj, separators=(",", ":")))
        elif args.command == "verify-role":
            verify_role(args)
        else:
            role_fields(args)
    except Pending as exc:
        print(f"PENDING: {exc}", file=sys.stderr)
        return 3
    except (Invalid, OSError, AttributeError, TypeError) as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 2
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
