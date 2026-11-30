"""One-shot approved private storage-loader task launcher (source candidate).

Uses the committed Phase 12 Windows runtime context and Job Object bounded
command API. No SDK, profile discovery, arbitrary command, or retry path exists.
"""
from __future__ import annotations

import hashlib
import json
import os
from pathlib import Path
import re
import sys
import time
import types
from datetime import datetime, timezone

MAX_DOC = 65_536
MAX_PINNED_SOURCE = 1_048_576
MAX_CAPTURE = 65_536
MAX_RUNTIME_SECONDS = 7_200
STOP_RESERVE_SECONDS = 60
MAX_POLLS = 360
MAX_API_CALLS = 1 + 1 + 1 + MAX_POLLS + 1 + 3
ACCOUNT = "001531385091"
REGION = "us-east-2"
PROFILE = "scholarchain-readiness"
APP_BASE_SOURCE_COMMIT = "8edcd46c5dde47e29226bbf38a9de9515f5ffea1"
ARTIFACT_BUCKET = "scholarchain-course-artifacts-001531385091"
REQUEST_SCHEMA = "scholarchain.private-loader-launch-request.v1"
APPROVAL_SCHEMA = "scholarchain.private-loader-launch-approval.v1"
APPROVAL_STATUS = "COORDINATOR_AUTHORIZED_EXACT_LOADER_JOB_UNDER_STANDING_AUTHORITY"
SHA = re.compile(r"[0-9a-f]{64}")
GIT = re.compile(r"[0-9a-f]{40}")
TASKDEF = re.compile(r"arn:aws:ecs:us-east-2:([0-9]{12}):task-definition/([A-Za-z0-9_-]{1,255}):([0-9]{1,10})")
CLUSTER = re.compile(r"arn:aws:ecs:us-east-2:([0-9]{12}):cluster/[A-Za-z0-9_-]{1,255}")
ROLE = re.compile(r"arn:aws:iam::001531385091:role/[A-Za-z0-9+=,.@_/-]{1,128}")


class Refused(ValueError):
    pass


def _sha(raw: bytes) -> str:
    return hashlib.sha256(raw).hexdigest()


def _json(path: Path, limit=MAX_DOC):
    if not path.is_absolute() or _has_symlink_component(path) or not path.is_file() or path.stat().st_size > limit:
        raise Refused("bounded_absolute_regular_json_required")
    def pairs(rows):
        d = {}
        for k, v in rows:
            if k in d:
                raise Refused("duplicate_json_key")
            d[k] = v
        return d
    raw = path.read_bytes()
    try:
        value = json.loads(raw.decode("utf-8"), object_pairs_hook=pairs,
                           parse_constant=lambda _: (_ for _ in ()).throw(Refused("invalid_json_number")))
    except Refused:
        raise
    except Exception:
        raise Refused("json_invalid") from None
    if type(value) is not dict:
        raise Refused("json_object_required")
    return value, raw


def _has_symlink_component(path: Path) -> bool:
    current = path
    if current.exists() and current.is_symlink():
        return True
    for parent in current.parents:
        try:
            if parent.is_symlink():
                return True
        except OSError:
            return True
    return False


def _keys(value, keys, code):
    if type(value) is not dict or set(value) != set(keys):
        raise Refused(code)


def _utc(value):
    if type(value) is not str:
        raise Refused("utc_timestamp_invalid")
    try:
        dt = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except Exception:
        raise Refused("utc_timestamp_invalid") from None
    if dt.tzinfo is None:
        raise Refused("utc_timezone_required")
    return dt.astimezone(timezone.utc)


def _match(value, pattern, code):
    if type(value) is not str or not pattern.fullmatch(value):
        raise Refused(code)
    return value


def validate(request, approval, request_hash, approval_hash, expected_approval_hash, root, now=None):
    _keys(request, {"schema", "requestId", "createdUtc", "expiresUtc", "account", "region", "profile",
        "principalArn", "principalUserId", "source", "runtime", "plan", "task", "requestObject",
        "artifactScope", "bounds"}, "request_shape_invalid")
    if (request["schema"], request["account"], request["region"], request["profile"]) != (
        REQUEST_SCHEMA, ACCOUNT, REGION, PROFILE):
        raise Refused("request_target_or_schema_mismatch")
    now = now or datetime.now(timezone.utc)
    if _utc(request["createdUtc"]) > now or _utc(request["expiresUtc"]) <= now:
        raise Refused("request_expired_or_future")
    if type(request["requestId"]) is not str or not re.fullmatch(r"[A-Za-z0-9._:-]{1,128}", request["requestId"]):
        raise Refused("request_id_invalid")
    if type(request["principalArn"]) is not str or not re.fullmatch(
            r"arn:aws:(iam::001531385091:(?:user|role)/[A-Za-z0-9+=,.@_/-]{1,128}|sts::001531385091:assumed-role/[A-Za-z0-9+=,.@_-]{1,128}/[A-Za-z0-9+=,.@_-]{1,128})",
            request["principalArn"]):
        raise Refused("principal_arn_invalid")
    if type(request["principalUserId"]) is not str or not re.fullmatch(r"[A-Za-z0-9+=,.@_:-]{1,128}", request["principalUserId"]):
        raise Refused("principal_user_id_invalid")

    src = request["source"]
    _keys(src, {"commit", "tree", "launcherSha256", "bootstrapSha256", "operatorManifestSha256",
        "operatorImageSourceCommit", "operatorImageSourceTree", "appBaseSourceCommit"}, "source_shape_invalid")
    for k in ("commit", "tree", "operatorImageSourceCommit", "operatorImageSourceTree", "appBaseSourceCommit"):
        _match(src[k], GIT, "source_revision_invalid")
    for k in ("launcherSha256", "bootstrapSha256", "operatorManifestSha256"):
        _match(src[k], SHA, "source_digest_invalid")
    if src["appBaseSourceCommit"] != APP_BASE_SOURCE_COMMIT:
        raise Refused("application_base_source_mismatch")
    launcher = root / "scripts/phase14/private_loader_launch.py"
    bootstrap = root / "scripts/phase14/private_loader_bootstrap.py"
    if any(p.is_symlink() or not p.is_file() for p in (launcher, bootstrap)):
        raise Refused("source_file_unavailable")
    if _sha(launcher.read_bytes()) != src["launcherSha256"] or _sha(bootstrap.read_bytes()) != src["bootstrapSha256"]:
        raise Refused("source_file_hash_mismatch")

    plan = request["plan"]
    _keys(plan, {"sourceCommit", "sourceTree", "savedPlanSha256", "safeProjectionSha256", "reviewSha256",
        "backendStateSha256", "stateLineage", "stateSerial"}, "plan_shape_invalid")
    if (plan["sourceCommit"], plan["sourceTree"]) != (src["commit"], src["tree"]):
        raise Refused("plan_source_identity_mismatch")
    for k in ("savedPlanSha256", "safeProjectionSha256", "reviewSha256", "backendStateSha256"):
        _match(plan[k], SHA, "plan_digest_invalid")
    if type(plan["stateLineage"]) is not str or not re.fullmatch(r"[0-9a-f-]{36}", plan["stateLineage"]) or type(plan["stateSerial"]) is not int or plan["stateSerial"] < 0:
        raise Refused("plan_state_identity_invalid")

    task = request["task"]
    _keys(task, {"clusterArn", "taskDefinitionArn", "taskRoleArn", "executionRoleArn", "operatorImageUri",
        "operatorImageDigest", "loaderImageUri", "loaderImageDigest", "imageRepositoryUri", "logGroupName",
        "fargatePlatformVersion", "subnetIds", "securityGroupId", "runId"}, "task_shape_invalid")
    _match(task["clusterArn"], CLUSTER, "cluster_arn_invalid")
    _match(task["taskDefinitionArn"], TASKDEF, "task_definition_arn_invalid")
    if task["clusterArn"].split(":")[4] != ACCOUNT or task["taskDefinitionArn"].split(":")[4] != ACCOUNT:
        raise Refused("task_account_mismatch")
    for k in ("taskRoleArn", "executionRoleArn"):
        _match(task[k], ROLE, "task_role_arn_invalid")
    if (type(task["imageRepositoryUri"]) is not str or not re.fullmatch(
            rf"{ACCOUNT}\.dkr\.ecr\.{REGION}\.amazonaws\.com/[A-Za-z0-9._/-]{{1,256}}/worker", task["imageRepositoryUri"])):
        raise Refused("image_repository_scope_invalid")
    for image_field, digest_field in (("operatorImageUri", "operatorImageDigest"), ("loaderImageUri", "loaderImageDigest")):
        _match(task[digest_field], SHA, "image_digest_invalid")
        if type(task[image_field]) is not str or task[image_field] != task["imageRepositoryUri"] + "@sha256:" + task[digest_field]:
            raise Refused("immutable_image_uri_mismatch")
    if task["operatorImageUri"] == task["loaderImageUri"]:
        raise Refused("bootstrap_and_loader_images_must_differ")
    if type(task["logGroupName"]) is not str or not re.fullmatch(r"/scholarchain/(?:local|course|persistent)/published-storage-loader", task["logGroupName"]):
        raise Refused("loader_log_group_invalid")
    if task["fargatePlatformVersion"] not in ("LATEST", "1.4.0"):
        raise Refused("fargate_platform_version_invalid")
    if type(task["runId"]) is not str or not re.fullmatch(r"[A-Za-z0-9._=-]{1,128}", task["runId"]):
        raise Refused("run_id_invalid")
    if type(task["securityGroupId"]) is not str or not re.fullmatch(r"sg-[0-9a-f]{8,17}", task["securityGroupId"]):
        raise Refused("security_group_invalid")
    subnets = task["subnetIds"]
    if type(subnets) is not list or not 1 <= len(subnets) <= 3 or len(set(subnets)) != len(subnets) or any(type(x) is not str or not re.fullmatch(r"subnet-[0-9a-f]{8,17}", x) for x in subnets):
        raise Refused("private_subnets_invalid")

    runtime = request["runtime"]
    _keys(runtime, {"hostAwsCliPath", "hostAwsCliSha256", "containerAwsCliPath", "containerAwsCliSha256",
        "windowsPlanSha256", "boundedCommandSha256", "runtimeContextSha256"}, "runtime_shape_invalid")
    for k in ("hostAwsCliSha256", "containerAwsCliSha256", "windowsPlanSha256", "boundedCommandSha256", "runtimeContextSha256"):
        _match(runtime[k], SHA, "runtime_digest_invalid")
    if type(runtime["hostAwsCliPath"]) is not str or not re.fullmatch(r"[A-Za-z]:\\(?:[^\\:*?\"<>|\r\n]+\\)*aws\.exe", runtime["hostAwsCliPath"], re.IGNORECASE):
        raise Refused("host_aws_cli_path_invalid")
    if (type(runtime["containerAwsCliPath"]) is not str or
            not re.fullmatch(r"/[A-Za-z0-9._/-]{1,255}", runtime["containerAwsCliPath"]) or
            ".." in runtime["containerAwsCliPath"].split("/")):
        raise Refused("container_aws_cli_path_invalid")

    obj = request["requestObject"]
    _keys(obj, {"bucket", "key", "versionId", "sha256", "byteLength", "kmsKeyArn"}, "request_object_shape_invalid")
    if type(obj["bucket"]) is not str or not re.fullmatch(r"[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]", obj["bucket"]):
        raise Refused("request_bucket_invalid")
    prefix = f"phase15/loader-input/{task['runId']}/"
    if type(obj["key"]) is not str or not obj["key"].startswith(prefix) or "\\" in obj["key"] or any(x in ("", ".", "..") for x in obj["key"].split("/")):
        raise Refused("request_object_key_out_of_scope")
    if type(obj["versionId"]) is not str or obj["versionId"] == "null" or not re.fullmatch(r"[A-Za-z0-9+=/_.-]{1,1024}", obj["versionId"]):
        raise Refused("request_version_required")
    _match(obj["sha256"], SHA, "request_object_sha_invalid")
    if type(obj["byteLength"]) is not int or not 1 <= obj["byteLength"] <= 1_048_576:
        raise Refused("request_object_size_invalid")
    if obj["kmsKeyArn"] is not None and (type(obj["kmsKeyArn"]) is not str or not obj["kmsKeyArn"].startswith(f"arn:aws:kms:{REGION}:{ACCOUNT}:key/")):
        raise Refused("request_kms_key_invalid")

    artifact = request["artifactScope"]
    _keys(artifact, {"bucket", "artifactPrefix", "outputPrefix", "applicationManifestPrefix", "tableArns", "neptuneResourceArn"}, "artifact_scope_shape_invalid")
    if artifact["bucket"] != ARTIFACT_BUCKET or obj["bucket"] != ARTIFACT_BUCKET:
        raise Refused("artifact_bucket_mismatch")
    for k, expected in (("artifactPrefix", "graph/"), ("outputPrefix", "graph/neptune-load/"), ("applicationManifestPrefix", "graph/neptune-load-manifests/")):
        value = artifact[k]
        if type(value) is not str or not value.startswith(expected) or not value.endswith("/") or ".." in value.split("/"):
            raise Refused("artifact_prefix_invalid")
    tables = artifact["tableArns"]
    if type(tables) is not list or not 1 <= len(tables) <= 6 or len(set(tables)) != len(tables) or any(type(x) is not str or not x.startswith(f"arn:aws:dynamodb:{REGION}:{ACCOUNT}:table/") for x in tables):
        raise Refused("table_arns_invalid")
    if type(artifact["neptuneResourceArn"]) is not str or not re.fullmatch(
            rf"arn:aws:neptune-db:{REGION}:{ACCOUNT}:[A-Za-z0-9-]{{1,128}}/\*", artifact["neptuneResourceArn"]):
        raise Refused("neptune_resource_arn_invalid")

    bounds = request["bounds"]
    _keys(bounds, {"maxDurationSeconds", "pollIntervalSeconds", "maxOutputBytes"}, "bounds_shape_invalid")
    if type(bounds["maxDurationSeconds"]) is not int or not 60 <= bounds["maxDurationSeconds"] <= MAX_RUNTIME_SECONDS - STOP_RESERVE_SECONDS:
        raise Refused("duration_bound_invalid")
    if type(bounds["pollIntervalSeconds"]) is not int or not 5 <= bounds["pollIntervalSeconds"] <= 60:
        raise Refused("poll_interval_invalid")
    if (bounds["maxDurationSeconds"] + bounds["pollIntervalSeconds"] - 1) // bounds["pollIntervalSeconds"] > MAX_POLLS:
        raise Refused("poll_count_bound_invalid")
    if type(bounds["maxOutputBytes"]) is not int or not 1024 <= bounds["maxOutputBytes"] <= MAX_CAPTURE:
        raise Refused("output_cap_invalid")

    _keys(approval, {"schema", "status", "requestSha256", "expiresUtc", "coordinatorDecisionId",
        "coordinatorReceiptSha256", "planSha256", "taskDefinitionArn"}, "approval_shape_invalid")
    if approval["schema"] != APPROVAL_SCHEMA or approval["status"] != APPROVAL_STATUS:
        raise Refused("coordinator_exact_job_authority_required")
    if approval["requestSha256"] != request_hash or approval["taskDefinitionArn"] != task["taskDefinitionArn"] or approval["planSha256"] != plan["savedPlanSha256"]:
        raise Refused("approval_request_plan_or_task_mismatch")
    for k in ("requestSha256", "coordinatorReceiptSha256", "planSha256"):
        _match(approval[k], SHA, "approval_digest_invalid")
    if type(approval["coordinatorDecisionId"]) is not str or not re.fullmatch(r"[A-Za-z0-9._:-]{1,128}", approval["coordinatorDecisionId"]):
        raise Refused("coordinator_decision_id_invalid")
    expiry = _utc(approval["expiresUtc"])
    if expiry <= now or expiry > _utc(request["expiresUtc"]):
        raise Refused("approval_expired_or_outlives_request")
    if expected_approval_hash != approval_hash:
        raise Refused("approval_hash_confirmation_mismatch")
    return {"requestHash": request_hash, "approvalHash": approval_hash}


def _load_pinned_module(name, path: Path, root: Path, expected_sha256: str, mismatch_reason: str):
    """Verify bounded in-root source bytes before executing any module code."""
    root = Path(root).resolve(strict=True)
    path = Path(path)
    if not path.is_absolute() or _has_symlink_component(path) or not path.is_file():
        raise Refused("pinned_helper_path_invalid")
    try:
        resolved = path.resolve(strict=True)
        resolved.relative_to(root)
    except (OSError, ValueError):
        raise Refused("pinned_helper_path_invalid") from None
    try:
        import stat
        if not stat.S_ISREG(resolved.stat().st_mode) or resolved.stat().st_size > MAX_PINNED_SOURCE:
            raise Refused("pinned_helper_path_invalid")
        raw = resolved.read_bytes()
    except Refused:
        raise
    except OSError:
        raise Refused("pinned_helper_path_invalid") from None
    if _sha(raw) != expected_sha256:
        raise Refused(mismatch_reason)
    module = types.ModuleType(name)
    module.__file__ = str(resolved)
    module.__package__ = ""
    sys.modules[name] = module
    try:
        exec(compile(raw, str(resolved), "exec"), module.__dict__)
    except Exception:
        sys.modules.pop(name, None)
        raise Refused("pinned_helper_load_failed") from None
    return module


def _write(path: Path, raw: bytes):
    if path.exists() or path.is_symlink():
        raise Refused("refusing_to_overwrite_launch_artifact")
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, "O_NOFOLLOW", 0), 0o600)
    with os.fdopen(fd, "wb") as f:
        f.write(raw); f.flush(); os.fsync(f.fileno())
    if path.read_bytes() != raw:
        raise Refused("launch_artifact_readback_mismatch")


def _expected_containers(request, bootstrap_code):
    task, artifact, src = request["task"], request["artifactScope"], request["source"]
    env = {
        "SC_LOADER_ACCOUNT": request["account"], "SC_LOADER_REGION": REGION,
        "SC_LOADER_CLUSTER_ARN": task["clusterArn"], "SC_LOADER_BOOTSTRAP_CONTAINER": "loader-bootstrap",
        "SC_LOADER_BOOTSTRAP_IMAGE_DIGEST": "sha256:" + task["operatorImageDigest"],
        # The task's operator image is bound to its own historical app commit;
        # the launcher itself is bound to the separate current infra commit.
        "SC_LOADER_BOOTSTRAP_SOURCE_COMMIT": src["operatorImageSourceCommit"], "SC_LOADER_BOOTSTRAP_SOURCE_TREE": src["operatorImageSourceTree"],
        "SC_LOADER_BOOTSTRAP_SOURCE_SHA256": src["bootstrapSha256"],
        "SC_LOADER_OPERATOR_SOURCE_CONTENT_SHA256": src["operatorManifestSha256"],
        "SC_LOADER_APPLICATION_SOURCE_REVISION": src["appBaseSourceCommit"],
        "SC_LOADER_AWS_CLI_PATH": request["runtime"]["containerAwsCliPath"],
        "SC_LOADER_AWS_CLI_SHA256": request["runtime"]["containerAwsCliSha256"],
        "SC_LOADER_ARTIFACT_BUCKET": artifact["bucket"], "SC_LOADER_ARTIFACT_PREFIX": artifact["artifactPrefix"],
    }
    bootstrap = {"name": "loader-bootstrap", "image": task["operatorImageUri"],
        "entryPoint": ["/usr/bin/python3.12", "-B", "-c"], "command": [bootstrap_code],
        "workingDirectory": "/opt/scholarchain", "user": "0:10001", "essential": False,
        "readonlyRootFilesystem": False,
        "environment": [{"name": k, "value": v} for k, v in sorted(env.items())],
        "mountPoints": [{"sourceVolume": "loader_request", "containerPath": "/opt/scholarchain/production/loader/input", "readOnly": False}],
        "logConfiguration": {"logDriver": "awslogs", "options": {"awslogs-group": task["logGroupName"],
            "awslogs-region": REGION, "awslogs-stream-prefix": "bootstrap"}}}
    loader = {"name": "private-storage-loader", "image": task["loaderImageUri"],
        "entryPoint": ["/usr/local/bin/private-storage-loader-entrypoint"],
        "command": ["/opt/scholarchain/production/loader/input/request.json"],
        "workingDirectory": "/opt/scholarchain/production", "user": "10001:10001",
        "essential": True, "readonlyRootFilesystem": False,
        "dependsOn": [{"containerName": "loader-bootstrap", "condition": "SUCCESS"}],
        "mountPoints": [{"sourceVolume": "loader_request", "containerPath": "/opt/scholarchain/production/loader/input", "readOnly": True}],
        "logConfiguration": {"logDriver": "awslogs", "options": {"awslogs-group": task["logGroupName"],
            "awslogs-region": REGION, "awslogs-stream-prefix": "loader"}}}
    return {"loader-bootstrap": bootstrap, "private-storage-loader": loader}


def validate_task_definition(response, request, bootstrap_code):
    task = request["task"]
    td = response.get("taskDefinition")
    if type(td) is not dict or td.get("taskDefinitionArn") != task["taskDefinitionArn"]:
        raise Refused("task_definition_identity_mismatch")
    if (td.get("taskRoleArn"), td.get("executionRoleArn"), td.get("networkMode"), td.get("cpu"), td.get("memory")) != (
        task["taskRoleArn"], task["executionRoleArn"], "awsvpc", "1024", "4096"):
        raise Refused("task_definition_role_or_resource_mismatch")
    if td.get("runtimePlatform") != {"operatingSystemFamily": "LINUX", "cpuArchitecture": "X86_64"}:
        raise Refused("task_definition_platform_mismatch")
    if any(td.get(k) for k in ("proxyConfiguration", "pidMode", "ipcMode", "placementConstraints", "inferenceAccelerators")):
        raise Refused("task_definition_extra_runtime_surface")
    if "FARGATE" not in td.get("requiresCompatibilities", []) or td.get("volumes") != [{"name": "loader_request"}]:
        raise Refused("task_definition_runtime_or_volume_mismatch")
    actual = td.get("containerDefinitions")
    expected = _expected_containers(request, bootstrap_code)
    if type(actual) is not list or len(actual) != 2:
        raise Refused("task_definition_container_count_mismatch")
    by_name = {row.get("name"): row for row in actual if type(row) is dict}
    if set(by_name) != set(expected):
        raise Refused("task_definition_container_names_mismatch")
    for name, wanted in expected.items():
        allowed = {"name", "image", "entryPoint", "command", "workingDirectory", "user", "essential",
            "readonlyRootFilesystem", "environment", "mountPoints", "dependsOn", "logConfiguration",
            "secrets", "environmentFiles", "portMappings", "privileged", "linuxParameters", "repositoryCredentials",
            "volumesFrom", "links", "cpu", "memory", "memoryReservation", "healthCheck", "systemControls",
            "ulimits", "disableNetworking", "interactive", "pseudoTerminal", "extraHosts", "dnsServers",
            "dnsSearchDomains", "dockerSecurityOptions", "startTimeout", "stopTimeout", "credentialSpecs",
            "firelensConfiguration", "versionConsistency"}
        if set(by_name[name]) - allowed:
            raise Refused(f"task_definition_unknown_container_field_{name}")
        for key, value in wanted.items():
            if by_name[name].get(key) != value:
                raise Refused(f"task_definition_binding_mismatch_{name}_{key}")
        actual_env = by_name[name].get("environment", [])
        if type(actual_env) is not list or any(type(row) is not dict or set(row) != {"name", "value"} for row in actual_env):
            raise Refused(f"task_definition_environment_invalid_{name}")
        env_rows = {row["name"]: row["value"] for row in actual_env}
        wanted_env = {row["name"]: row["value"] for row in wanted.get("environment", [])}
        if len(env_rows) != len(actual_env) or env_rows != wanted_env:
            raise Refused(f"task_definition_environment_mismatch_{name}")
        if by_name[name].get("secrets", []) or by_name[name].get("environmentFiles", []):
            raise Refused(f"task_definition_external_environment_forbidden_{name}")
        if by_name[name].get("portMappings", []) or by_name[name].get("privileged", False):
            raise Refused(f"task_definition_privileged_or_network_surface_{name}")
        for key in ("linuxParameters", "repositoryCredentials", "volumesFrom", "links", "healthCheck", "systemControls",
                    "ulimits", "extraHosts", "dnsServers", "dnsSearchDomains", "dockerSecurityOptions", "credentialSpecs", "firelensConfiguration"):
            if by_name[name].get(key):
                raise Refused(f"task_definition_optional_surface_forbidden_{name}_{key}")
        if by_name[name].get("disableNetworking", False) or by_name[name].get("interactive", False) or by_name[name].get("pseudoTerminal", False):
            raise Refused(f"task_definition_interactive_surface_forbidden_{name}")


def _run_params(request):
    task, obj = request["task"], request["requestObject"]
    idem = hashlib.sha256((request["requestId"] + ":" + request["plan"]["savedPlanSha256"] + ":loader").encode()).hexdigest()
    parameters = {"cluster": task["clusterArn"], "taskDefinition": task["taskDefinitionArn"], "count": 1,
        "launchType": "FARGATE", "platformVersion": task["fargatePlatformVersion"], "clientToken": idem,
        "startedBy": "sc-loader-" + hashlib.sha256(task["runId"].encode()).hexdigest()[:24],
        "networkConfiguration": {"awsvpcConfiguration": {"subnets": task["subnetIds"],
            "securityGroups": [task["securityGroupId"]], "assignPublicIp": "DISABLED"}},
        "overrides": {"containerOverrides": [{"name": "loader-bootstrap", "environment": [
            {"name": key, "value": value} for key, value in sorted({
                "SC_LOADER_TASK_DEFINITION_ARN": task["taskDefinitionArn"],
                "SC_LOADER_REQUEST_BUCKET": obj["bucket"],
                "SC_LOADER_REQUEST_PREFIX": f"phase15/loader-input/{task['runId']}/",
                "SC_LOADER_REQUEST_KEY": obj["key"],
                "SC_LOADER_REQUEST_VERSION_ID": obj["versionId"],
                "SC_LOADER_REQUEST_SHA256": obj["sha256"],
                "SC_LOADER_REQUEST_BYTES": str(obj["byteLength"]),
            }.items())]}]},
        "enableExecuteCommand": False,
        "enableECSManagedTags": True,
        "tags": [{"key": "scholarchain:run-id", "value": task["runId"]},
            {"key": "scholarchain:plan-sha256", "value": request["plan"]["savedPlanSha256"]}]}
    if len(json.dumps(parameters, sort_keys=True, separators=(",", ":")).encode("utf-8")) > 8192:
        raise Refused("ecs_run_task_overrides_exceed_8192_bytes")
    return parameters


def _observe(task, request, *, require_image_digests=False):
    wanted = request["task"]
    if type(task) is not dict or task.get("clusterArn") != wanted["clusterArn"] or task.get("taskDefinitionArn") != wanted["taskDefinitionArn"]:
        raise Refused("launched_task_scope_mismatch")
    arn = task.get("taskArn")
    cluster_name = wanted["clusterArn"].rsplit("/", 1)[-1]
    if type(arn) is not str or not re.fullmatch(
            rf"arn:aws:ecs:{REGION}:{ACCOUNT}:task/{re.escape(cluster_name)}/[A-Za-z0-9-]{{1,64}}", arn):
        raise Refused("launched_task_arn_invalid")
    rows = task.get("tags")
    tags = {x.get("key"): x.get("value") for x in rows if type(x) is dict} if type(rows) is list else {}
    if tags.get("scholarchain:run-id") != wanted["runId"] or tags.get("scholarchain:plan-sha256") != request["plan"]["savedPlanSha256"]:
        raise Refused("launched_task_tags_mismatch")
    containers = task.get("containers")
    if type(containers) is not list or len(containers) != 2:
        raise Refused("launched_task_container_set_invalid")
    by = {x.get("name"): x for x in containers if type(x) is dict}
    if set(by) != {"loader-bootstrap", "private-storage-loader"}:
        raise Refused("launched_task_container_names_mismatch")
    for name, digest in (("loader-bootstrap", "sha256:" + wanted["operatorImageDigest"]),
                         ("private-storage-loader", "sha256:" + wanted["loaderImageDigest"])):
        observed_digest = by[name].get("imageDigest")
        if observed_digest is not None and observed_digest != digest:
            raise Refused("launched_task_image_digest_mismatch_" + name)
        if require_image_digests and observed_digest != digest:
            raise Refused("launched_task_image_digest_missing_" + name)
    return {"taskArn": arn, "lastStatus": task.get("lastStatus"), "desiredStatus": task.get("desiredStatus"),
        "containers": {name: {"lastStatus": by[name].get("lastStatus"), "exitCode": by[name].get("exitCode"),
            "imageDigest": by[name].get("imageDigest")} for name in by}}


def execute(request_path: Path, approval_path: Path, expected_approval_sha256: str, output: Path,
            *, source_root: Path | None = None, runner=None, clock=time.monotonic,
            wall_clock=lambda: datetime.now(timezone.utc), sleep=time.sleep):
    started = clock()
    request_path, approval_path, output = map(Path, (request_path, approval_path, output))
    if not all(p.is_absolute() for p in (request_path, approval_path, output)):
        raise Refused("absolute_paths_required")
    if output.exists() or _has_symlink_component(output) or not output.parent.is_dir():
        raise Refused("new_output_directory_required")
    req, req_raw = _json(request_path)
    approval, approval_raw = _json(approval_path)
    approval_hash = _sha(approval_raw)
    root = (source_root or Path(__file__).resolve().parents[2]).resolve(strict=True)
    bindings = validate(req, approval, _sha(req_raw), approval_hash, expected_approval_sha256, root, wall_clock())
    runtime = req["runtime"]
    if os.name != "nt" and runner is None:
        raise Refused("native_windows_job_object_required")
    if runner is None:
        planner_path = root / "scripts/phase12/windows-plan.py"
        planner = _load_pinned_module("phase12_loader_plan", planner_path, root,
            runtime["windowsPlanSha256"], "windows_plan_pin_mismatch")
        _commit, _tree, helpers = planner._bound_source(root, req["source"]["commit"], req["source"]["tree"])
        if _sha(helpers["bounded-command.py"].read_bytes()) != runtime["boundedCommandSha256"]:
            raise Refused("bounded_command_pin_mismatch")
        context = _load_pinned_module("phase12_loader_context", helpers["windows-runtime-context.py"], root,
            runtime["runtimeContextSha256"], "windows_context_pin_mismatch")
        aws = Path(runtime["hostAwsCliPath"])
        if not aws.is_file() or aws.is_symlink() or context.BINARIES["aws"][0].casefold() != str(aws).casefold() or context.BINARIES["aws"][1] != runtime["hostAwsCliSha256"]:
            raise Refused("aws_cli_context_pin_mismatch")
        py = Path(context.BINARIES["python"][0])
        if not py.is_file() or context.sha(py) != context.BINARIES["python"][1]:
            raise Refused("pinned_python_unavailable")
        bounder = _load_pinned_module("phase12_loader_bounded_command", helpers["bounded-command.py"], root,
            runtime["boundedCommandSha256"], "bounded_command_pin_mismatch")
        if not callable(getattr(bounder, "_native_windows_run", None)):
            raise Refused("native_job_object_api_unavailable")
    else:
        context = None
        aws = Path(runtime["hostAwsCliPath"])
        bounder = None
    output.mkdir(parents=True, exist_ok=False)
    output.chmod(0o700)
    expires = min(_utc(req["expiresUtc"]), _utc(approval["expiresUtc"]))
    wall_now = wall_clock().astimezone(timezone.utc)
    active_seconds = min(req["bounds"]["maxDurationSeconds"], int((expires - wall_now).total_seconds()) - STOP_RESERVE_SECONDS)
    if active_seconds < 60:
        raise Refused("insufficient_approval_window_for_bounded_task")
    deadline = started + active_seconds + STOP_RESERVE_SECONDS
    active_deadline = deadline - STOP_RESERVE_SECONDS
    def call(args, label, end):
        if runner is not None:
            return runner(args, label, end)
        out = output / (label + ".stdout")
        err = output / (label + ".stderr")
        command = ["env", "-i", f"AWS_PROFILE={PROFILE}", f"AWS_REGION={REGION}", str(aws),
            "--profile", PROFILE, "--region", REGION, "--no-cli-pager", "--no-cli-auto-prompt",
            "--no-paginate", "--cli-connect-timeout", "10", "--cli-read-timeout", "30", "--output", "json", *args]
        rc = bounder._native_windows_run(command, out, err, min(end, clock() + 45), req["bounds"]["maxOutputBytes"])
        stdout = out.read_bytes() if out.is_file() else b""
        stderr = err.read_bytes() if err.is_file() else b""
        for p in (out, err):
            if p.exists() and not p.is_symlink():
                p.unlink()
        if rc:
            raise Refused(f"aws_call_failed_{label}_{rc}_{len(stderr)}_{_sha(stderr)}")
        try:
            value = json.loads(stdout.decode("utf-8")) if stdout else {}
        except Exception:
            raise Refused(f"aws_response_invalid_{label}_{len(stdout)}_{_sha(stdout)}") from None
        if type(value) is not dict:
            raise Refused("aws_response_object_required")
        return value
    result = None
    stop_attempted = False
    run_file = output / "run-task.json"
    try:
        identity = call(["sts", "get-caller-identity"], "identity", deadline)
        if (identity.get("Account") != ACCOUNT or identity.get("Arn") != req["principalArn"] or identity.get("UserId") != req["principalUserId"]):
            raise Refused("actual_caller_identity_mismatch")
        bootstrap_path = root / "scripts/phase14/private_loader_bootstrap.py"
        bootstrap_code = bootstrap_path.read_text(encoding="utf-8")
        if _sha(bootstrap_code.encode("utf-8")) != req["source"]["bootstrapSha256"]:
            raise Refused("bootstrap_code_hash_mismatch")
        described = call(["ecs", "describe-task-definition", "--task-definition", req["task"]["taskDefinitionArn"]],
            "task-definition", deadline)
        validate_task_definition(described, req, bootstrap_code)
        params = _run_params(req)
        _write(run_file, json.dumps(params, sort_keys=True, separators=(",", ":")).encode())
        run = call(["ecs", "run-task", "--cli-input-json", f"file://{run_file}"], "run-task", deadline)
        failures, rows = run.get("failures"), run.get("tasks")
        if failures or type(rows) is not list or len(rows) != 1:
            # ECS may report a failure alongside a task that was nevertheless
            # accepted. If it returned exactly one task in the approved
            # cluster/revision, make one stop attempt rather than leave a
            # possibly billable task running. Never repeat RunTask or StopTask.
            partial_task_arn = None
            stop_hash = None
            if type(rows) is list and len(rows) == 1 and type(rows[0]) is dict:
                partial = rows[0]
                candidate = partial.get("taskArn")
                cluster_name = req["task"]["clusterArn"].rsplit("/", 1)[-1]
                if (partial.get("clusterArn") == req["task"]["clusterArn"] and
                        partial.get("taskDefinitionArn") == req["task"]["taskDefinitionArn"] and
                        type(candidate) is str and re.fullmatch(
                            rf"arn:aws:ecs:{REGION}:{ACCOUNT}:task/{re.escape(cluster_name)}/[A-Za-z0-9-]{{1,64}}", candidate)):
                    partial_task_arn = candidate
                    try:
                        stopped = call(["ecs", "stop-task", "--cluster", req["task"]["clusterArn"],
                            "--task", candidate, "--reason", "approved private storage loader launch result uncertain"],
                            "stop-after-run-task-uncertainty", deadline)
                        stop_hash = _sha(json.dumps(stopped, sort_keys=True, separators=(",", ":")).encode())
                    except Exception:
                        pass
            result = {"schema": "scholarchain.private-loader-launch-result.v1", "status": "UNKNOWN_NO_RETRY",
                "requestSha256": bindings["requestHash"], "approvalSha256": bindings["approvalHash"],
                "failureCount": len(failures) if type(failures) is list else None,
                "taskCount": len(rows) if type(rows) is list else None,
                "taskArn": partial_task_arn, "stopResponseSha256": stop_hash}
            _write(output / "result.json", json.dumps(result, sort_keys=True, separators=(",", ":")).encode() + b"\n")
            return result
        launch_row = rows[0]
        if (type(launch_row) is not dict or launch_row.get("clusterArn") != req["task"]["clusterArn"] or
                launch_row.get("taskDefinitionArn") != req["task"]["taskDefinitionArn"]):
            raise Refused("launched_task_scope_mismatch")
        candidate_arn = launch_row.get("taskArn")
        cluster_name = req["task"]["clusterArn"].rsplit("/", 1)[-1]
        if type(candidate_arn) is not str or not re.fullmatch(
                rf"arn:aws:ecs:{REGION}:{ACCOUNT}:task/{re.escape(cluster_name)}/[A-Za-z0-9-]{{1,64}}", candidate_arn):
            raise Refused("launched_task_arn_invalid")
        task_arn = candidate_arn
        latest = {"taskArn": task_arn, "lastStatus": launch_row.get("lastStatus"),
                  "desiredStatus": launch_row.get("desiredStatus"), "containers": {}}
        count = min(MAX_POLLS, (req["bounds"]["maxDurationSeconds"] + req["bounds"]["pollIntervalSeconds"] - 1) // req["bounds"]["pollIntervalSeconds"])
        for n in range(count):
            if clock() >= active_deadline:
                break
            state = call(["ecs", "describe-tasks", "--cluster", req["task"]["clusterArn"], "--tasks", task_arn, "--include", "TAGS"],
                f"describe-{n+1:03}", active_deadline)
            task_rows = state.get("tasks")
            if type(task_rows) is not list or len(task_rows) != 1:
                raise Refused("task_observation_incomplete_no_retry")
            latest = _observe(task_rows[0], req)
            if latest["lastStatus"] == "STOPPED":
                c = latest["containers"]
                ok = (c["loader-bootstrap"]["exitCode"] == 0 and c["private-storage-loader"]["exitCode"] == 0 and
                      all(c[name]["imageDigest"] == "sha256:" + req["task"][digest] for name, digest in (
                          ("loader-bootstrap", "operatorImageDigest"), ("private-storage-loader", "loaderImageDigest"))))
                result = {"schema": "scholarchain.private-loader-launch-result.v1",
                    "status": "LOADER_COMPLETED" if ok else "LOADER_FAILED_OR_INCOMPLETE",
                    "requestSha256": bindings["requestHash"], "approvalSha256": bindings["approvalHash"],
                    "task": latest, "pollCount": n + 1}
                _write(output / "result.json", json.dumps(result, sort_keys=True, separators=(",", ":")).encode() + b"\n")
                return result
            sleep(min(req["bounds"]["pollIntervalSeconds"], max(0, active_deadline - clock())))
        # One StopTask attempt only; unknown outcome is reported, never relaunched.
        stop_attempted = True
        stopped = call(["ecs", "stop-task", "--cluster", req["task"]["clusterArn"], "--task", task_arn,
            "--reason", "approved private storage loader deadline exceeded"], "stop-task", deadline)
        for i in range(3):
            if clock() >= deadline:
                break
            state = call(["ecs", "describe-tasks", "--cluster", req["task"]["clusterArn"], "--tasks", task_arn, "--include", "TAGS"],
                f"reap-{i+1}", deadline)
            task_rows = state.get("tasks")
            if type(task_rows) is not list or len(task_rows) != 1:
                break
            latest = _observe(task_rows[0], req)
            if latest["lastStatus"] == "STOPPED":
                break
            sleep(min(5, max(0, deadline - clock())))
        result = {"schema": "scholarchain.private-loader-launch-result.v1", "status": "UNKNOWN_STOP_REQUESTED",
            "requestSha256": bindings["requestHash"], "approvalSha256": bindings["approvalHash"],
            "task": latest, "stopResponseSha256": _sha(json.dumps(stopped, sort_keys=True, separators=(",", ":")).encode()),
            "taskStopped": latest.get("lastStatus") == "STOPPED"}
        _write(output / "result.json", json.dumps(result, sort_keys=True, separators=(",", ":")).encode() + b"\n")
        return result
    except Exception as exc:
        # Once RunTask yielded one in-scope ARN, a later observation failure
        # gets one bounded StopTask attempt. Never replay RunTask or StopTask.
        if "task_arn" in locals() and type(task_arn) is str and "call" in locals() and not stop_attempted:
            try:
                stop_attempted = True
                stop_reply = call(["ecs", "stop-task", "--cluster", req["task"]["clusterArn"], "--task", task_arn,
                    "--reason", "approved private storage loader observation failed"], "stop-after-error", deadline)
                stop_hash = _sha(json.dumps(stop_reply, sort_keys=True, separators=(",", ":")).encode())
            except Exception:
                stop_hash = None
        else:
            stop_hash = None
        result = {"schema": "scholarchain.private-loader-launch-result.v1", "status": "FAILED_OR_UNCERTAIN",
            "requestSha256": bindings["requestHash"], "approvalSha256": bindings["approvalHash"],
            "errorType": type(exc).__name__, "stopResponseSha256": stop_hash}
        if not (output / "result.json").exists():
            _write(output / "result.json", json.dumps(result, sort_keys=True, separators=(",", ":")).encode() + b"\n")
        return result
    finally:
        if run_file.is_file() and not run_file.is_symlink():
            run_file.unlink()


def main(argv=None):
    import argparse
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--request", required=True)
    parser.add_argument("--approval", required=True)
    parser.add_argument("--approval-sha256", required=True)
    parser.add_argument("--output", required=True)
    args = parser.parse_args(argv)
    try:
        result = execute(Path(args.request), Path(args.approval), args.approval_sha256, Path(args.output))
        summary = {k: result[k] for k in ("status", "requestSha256", "approvalSha256", "errorType", "pollCount", "taskStopped") if k in result}
        print(json.dumps(summary, sort_keys=True, separators=(",", ":")))
        return 0 if result["status"] == "LOADER_COMPLETED" else 2
    except Exception as exc:
        print(json.dumps({"status": "REFUSED", "errorType": type(exc).__name__}, sort_keys=True, separators=(",", ":")))
        return 3


if __name__ == "__main__":
    raise SystemExit(main())
