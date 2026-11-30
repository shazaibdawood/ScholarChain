"""Proposal gate for a single, saved-plan Phase 6 EMR attempt.

This file is preparation only. It never creates a plan, uploads artifacts, or
changes AWS unless the separate exact-plan authorization is supplied.
"""
from __future__ import annotations

import argparse
import copy
import hashlib
import importlib.util
import json
import os
from pathlib import Path
import subprocess
import threading
import sys
import time
import math
import re
from datetime import datetime, timezone

ACCOUNT = "001531385091"
REGION = "us-east-2"
PROFILE = "scholarchain-readiness"
RUN_ID = "p6s25-ohio-1112"
PURPOSE = "scholarchain-phase6-validation"
CLUSTER_NAME = "scholarchain-p6-ohio-p6s25-ohio-1112-validation"
ALLOWED_ADDRESSES = {
    "aws_iam_service_linked_role.emr_cleanup": ["create"],
    "terraform_data.publication_gate[0]": ["create"],
    "aws_emr_cluster.phase6[0]": ["create"],
}
REPAIR_RESOURCES = {
    "aws_iam_role_policy.emr_service": ["update"],
    "aws_iam_role_policy.ec2_run_scoped": ["update"],
    "aws_kms_key.phase6_ebs_encryption[0]": ["create"],
    "aws_emr_security_configuration.phase6_ebs_encryption[0]": ["create"],
    "terraform_data.publication_gate[0]": ["delete", "create"],
}
FOUNDATION_NOOPS = {
    "aws_vpc.run", "aws_internet_gateway.run", "aws_subnet.public", "aws_route_table.public",
    "aws_route_table_association.public", "aws_vpc_endpoint.s3", "aws_s3_bucket.run",
    "aws_s3_bucket_versioning.run", "aws_s3_bucket_public_access_block.run",
    "aws_s3_bucket_server_side_encryption_configuration.run", "aws_iam_role.emr_service",
    "aws_iam_role_policy_attachment.emr_service_official", "aws_iam_role_policy.emr_service",
    "aws_iam_role.ec2", "aws_iam_instance_profile.ec2", "aws_iam_role_policy.ec2_run_scoped",
    "aws_security_group.emr_primary", "aws_security_group.emr_core", "aws_security_group_rule.emr_primary_self",
    "aws_security_group_rule.emr_primary_from_core", "aws_security_group_rule.emr_core_self",
    "aws_security_group_rule.emr_core_from_primary",
}


class GateError(RuntimeError):
    pass


def sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for block in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def load_json(path: Path) -> dict:
    return json.loads(path.read_text(encoding="utf-8"))


def verify_plan(plan: Path, expected_plan_hash: str, plan_json: Path,
                expected_json_hash: str, source_commit: str,
                bootstrap_uri: str | None = None) -> dict:
    if sha256(plan) != expected_plan_hash.lower():
        raise GateError("saved plan SHA-256 mismatch")
    if sha256(plan_json) != expected_json_hash.lower():
        raise GateError("saved plan JSON-view SHA-256 mismatch")
    document = load_json(plan_json)
    if document.get("format_version") not in {"1.0", "1.1", "1.2", "1.3"}:
        raise GateError("unsupported Terraform JSON format")
    changes = document.get("resource_changes")
    if not isinstance(changes, list):
        raise GateError("Terraform JSON has no resource_changes list")
    repair_mode = bootstrap_uri is not None
    noops = set(FOUNDATION_NOOPS)
    allowed = dict(ALLOWED_ADDRESSES)
    if repair_mode:
        allowed = {"aws_emr_cluster.phase6[0]": ["create"], **REPAIR_RESOURCES}
        noops.add("aws_iam_service_linked_role.emr_cleanup")
        noops.difference_update({"aws_iam_role_policy.emr_service", "aws_iam_role_policy.ec2_run_scoped"})
    observed = {}
    for entry in changes:
        address = entry.get("address")
        actions = (entry.get("change") or {}).get("actions")
        if address in observed:
            raise GateError("duplicate resource address in plan JSON")
        if address in noops:
            if actions != ["no-op"]:
                raise GateError(f"foundation resource must remain unchanged: {address} {actions}")
            observed[address] = actions
            continue
        if address not in allowed or actions != allowed[address]:
            raise GateError(f"unapproved resource/action in saved plan: {address} {actions}")
        observed[address] = actions
    expected = {**allowed, **{address: ["no-op"] for address in noops}}
    if observed != expected:
        raise GateError("saved plan must create exactly the cleanup service-linked role, local gate, and one EMR cluster")
    cluster = next(x["change"].get("after") or {} for x in changes
                   if x.get("address") == "aws_emr_cluster.phase6[0]")
    if cluster.get("release_label") != "emr-7.14.0":
        raise GateError("EMR release label changed")
    for key in ("master_instance_group", "core_instance_group"):
        groups = cluster.get(key)
        if not isinstance(groups, list) or len(groups) != 1:
            raise GateError(f"expected one {key} group")
        group = groups[0]
        if group.get("instance_type") != "m5.xlarge" or group.get("instance_count") != 1:
            raise GateError(f"unexpected {key} shape")
    if cluster.get("ebs_root_volume_size") != 30:
        raise GateError("root volume bound changed")
    if cluster.get("keep_job_flow_alive_when_no_steps") is not False:
        raise GateError("cluster must terminate after its single complete Phase 6 wrapper step")
    tags = cluster.get("tags") or {}
    if tags.get("RunId") != RUN_ID or tags.get("Purpose") != PURPOSE:
        raise GateError("candidate run identity tags are absent")
    if not isinstance(source_commit, str) or re.fullmatch(r"[0-9a-f]{40}", source_commit) is None:
        raise GateError("source commit must be an exact 40-character Git SHA")
    if cluster.get("applications") != ["Hadoop"]:
        raise GateError("EMR must provide Hadoop only; Spark is supplied by the pinned custom runtime")
    if repair_mode:
        expected_security_name = "scholarchain-p6-ohio-p6s25-ohio-1112-ebs-encryption"
        if cluster.get("security_configuration") != expected_security_name:
            raise GateError("repair cluster does not bind the exact planned EBS security configuration")
        security_entry = next((x for x in changes if x.get("address") ==
                               "aws_emr_security_configuration.phase6_ebs_encryption[0]"), None)
        security_after = (security_entry or {}).get("change", {}).get("after") or {}
        security_unknown = (security_entry or {}).get("change", {}).get("after_unknown") or {}
        if security_after.get("name") != expected_security_name:
            raise GateError("planned EBS security configuration name differs from the exact repair binding")
        if security_unknown.get("configuration") is not True:
            raise GateError("saved plan must show the exact KMS ARN governed as unknown in the planned security configuration")
        key_entry = next((x for x in changes if x.get("address") ==
                          "aws_kms_key.phase6_ebs_encryption[0]"), None)
        key_unknown = (key_entry or {}).get("change", {}).get("after_unknown") or {}
        if key_unknown.get("arn") is not True:
            raise GateError("saved plan must expose the approved computed KMS key ARN as unknown")
    for key in ("master_instance_group", "core_instance_group"):
        ebs = (cluster[key][0].get("ebs_config") or [{}])[0]
        if ebs.get("size") != 32 or ebs.get("type") != "gp3" or ebs.get("volumes_per_instance") != 1:
            raise GateError(f"unexpected {key} EBS bound")
        if cluster[key][0].get("bid_price") not in (None, ""):
            raise GateError(f"Spot pricing is forbidden for {key}")
    if cluster.get("auto_termination_policy", [{}])[0].get("idle_timeout") != 300:
        raise GateError("idle termination timeout must be exactly 300 seconds")
    config_rows = json.loads(cluster.get("configurations_json", "[]"))
    yarn_rows = [x for x in config_rows if x.get("Classification") == "yarn-site"]
    if len(yarn_rows) != 1 or yarn_rows[0].get("Properties", {}).get("yarn.resourcemanager.am.max-attempts") != "1":
        raise GateError("YARN application-master attempts must be exactly one")
    if cluster.get("termination_protection") is not False:
        raise GateError("termination protection must remain disabled for bounded cleanup")
    if cluster.get("ebs_root_volume_size") != 30:
        raise GateError("root volume bound changed")
    hdfs_rows = [x for x in config_rows if x.get("Classification") == "hdfs-site"]
    if len(hdfs_rows) != 1 or hdfs_rows[0].get("Properties", {}).get("dfs.replication") != "1":
        raise GateError("HDFS replication must be exactly one")
    bootstrap = cluster.get("bootstrap_action") or []
    if len(bootstrap) != 1:
        raise GateError("exactly one sealed custom runtime bootstrap action is required")
    bootstrap_args = bootstrap[0].get("args") or []
    if len(bootstrap_args) != 6 or bootstrap_args[4] != "hdfs:///tmp/scholarchain-phase6/p6s25-ohio-1112/events/spark-events" or bootstrap_args[5] != "hdfs:///tmp/scholarchain-phase6/p6s25-ohio-1112/runtime/spark-yarn-archive.zip":
        raise GateError("bootstrap arguments differ from the exact HDFS event/runtime bindings")
    expected_bootstrap_uri = bootstrap_uri or (
        "s3://scholarchain-p6-ohio-p6s25-ohio-1112-20261113005802859200000001/"
        "runs/p6s25-ohio-1112/runtime/bootstrap_publication_complete.sh")
    if bootstrap[0].get("path") != expected_bootstrap_uri:
        raise GateError("bootstrap URI differs from the sealed base publication or repair proposal")
    steps = cluster.get("step") or []
    if len(steps) != 1 or steps[0].get("action_on_failure") != "TERMINATE_CLUSTER":
        raise GateError("exactly one fail-closed Phase 6 wrapper step is required")
    step = steps[0].get("hadoop_jar_step") or [{}]
    args = step[0].get("args") or []
    command = args[-1] if len(args) == 3 else ""
    for required in ("java -version", "hadoop version", "spark-submit\" --version",
                     "hdfs dfs -mkdir -p \"$PHASE6_EVENT_LOG_URI\"",
                     "exec \"$root/bin/submit_yarn_smoke_with_evidence.sh\""):
        if required not in command:
            raise GateError(f"EMR step is missing an approved runtime/evidence action: {required}")
    return {"sourceCommit": source_commit, "planSha256": expected_plan_hash.lower(),
            "planJsonSha256": expected_json_hash.lower(), "resourceActions": observed,
            "clusterName": CLUSTER_NAME, "releaseLabel": "emr-7.14.0",
            "masterNodes": 1, "coreNodes": 1, "instanceType": "m5.xlarge",
            "eventLogUri": bootstrap_args[4], "yarnArchiveUri": bootstrap_args[5],
            "wrapperStep": command}


def environment(*, tf_data_dir: Path | None = None, approved: bool = False) -> dict[str, str]:
    # Match the committed toolchain-bindings.json allowlist; never inherit
    # credential, endpoint, TF, proxy, or custom configuration overrides.
    allowed = ("APPDATA", "LOCALAPPDATA", "PROGRAMDATA", "SYSTEMROOT", "TEMP", "TMP",
               "USERPROFILE", "WINDIR")
    env = {key: os.environ[key] for key in allowed if key in os.environ}
    env.update({"AWS_PROFILE": PROFILE, "AWS_REGION": REGION,
                "AWS_DEFAULT_REGION": REGION, "AWS_MAX_ATTEMPTS": "1",
                "AWS_RETRY_MODE": "standard", "AWS_PAGER": "",
                "AWS_EC2_METADATA_DISABLED": "true", "PYTHONDONTWRITEBYTECODE": "1",
                "PATH": r"C:\Users\shaza\AppData\Local\Programs\Amazon\AWSCLIV2;C:\Program Files\Git\cmd;C:\WINDOWS\System32;C:\WINDOWS"})
    if tf_data_dir is not None:
        env.update({"TF_DATA_DIR": str(tf_data_dir.resolve()), "TF_INPUT": "0", "TF_IN_AUTOMATION": "1"})
    if approved:
        env["SCHOLARCHAIN_HUMAN_APPROVED"] = "YES"
    return env


def verify_pinned_tools(authorization: dict, supplied: dict[str, str]) -> dict[str, str]:
    bindings = authorization.get("toolchain")
    if not isinstance(bindings, dict):
        raise GateError("human approval must bind the exact pinned toolchain")
    verified = {}
    for name, actual in supplied.items():
        entry = bindings.get(name)
        if not isinstance(entry, dict) or not isinstance(entry.get("path"), str) or not isinstance(entry.get("sha256"), str):
            raise GateError(f"approval is missing the {name} tool binding")
        expected_path = Path(entry["path"]).resolve(strict=True)
        actual_path = Path(actual).resolve(strict=True)
        if actual_path != expected_path or sha256(actual_path) != entry["sha256"].lower():
            raise GateError(f"pinned {name} executable path or SHA-256 mismatch")
        verified[name] = str(actual_path)
    return verified


def verify_clean_source(source_root: Path, plan_source_root: Path, expected_commit: str,
                        patch_manifest: Path, patch_manifest_sha256: str,
                        git_exe: str, *, expected_base_source_commit: str = "d1d61727fb87fb7ac4dfe79bfbb3794e20647443") -> dict:
    source_root = source_root.resolve(strict=True)
    plan_source_root = plan_source_root.resolve(strict=True)
    if sha256(patch_manifest) != patch_manifest_sha256.lower():
        raise GateError("source patch manifest SHA-256 mismatch")
    binding = load_json(patch_manifest)
    git_env = environment()
    git_env.update({"GIT_OPTIONAL_LOCKS": "0", "GIT_CONFIG_COUNT": "2",
                    "GIT_CONFIG_KEY_0": "core.longpaths", "GIT_CONFIG_VALUE_0": "true",
                    "GIT_CONFIG_KEY_1": "core.autocrlf", "GIT_CONFIG_VALUE_1": "false"})
    git = subprocess.run([git_exe, "-C", str(source_root), "rev-parse", "HEAD"],
                         capture_output=True, text=True, timeout=30, env=git_env)
    if git.returncode or git.stdout.strip() != expected_commit:
        raise GateError("approved source commit does not match the exact clean checkout")
    status = subprocess.run([git_exe, "-C", str(source_root), "status", "--porcelain=v1", "--untracked-files=all"],
                            capture_output=True, text=True, timeout=30, env=git_env)
    if status.returncode or status.stdout.strip():
        raise GateError("execution checkout must be clean before the saved plan is applied")
    files = binding.get("files")
    if binding.get("baseSourceCommit") != expected_base_source_commit or not isinstance(files, dict) or not files:
        raise GateError("source patch manifest does not bind the approved base commit and nonempty file set")
    checked = {}
    for rel, expected in files.items():
        pure = Path(rel)
        if pure.is_absolute() or ".." in pure.parts or not isinstance(expected, str):
            raise GateError(f"unsafe source patch path: {rel}")
        committed = source_root / pure
        planned = plan_source_root / pure
        if committed.is_symlink() or planned.is_symlink() or not committed.is_file() or not planned.is_file():
            raise GateError(f"source patch file is absent or symlinked: {rel}")
        if sha256(committed) != expected.lower() or sha256(planned) != expected.lower():
            raise GateError(f"source patch bytes differ between clean commit and plan workroot: {rel}")
        checked[rel] = expected.lower()
    return {"sourceCommit": expected_commit, "patchManifestSha256": patch_manifest_sha256.lower(),
            "checkedFiles": checked}


def verify_direct_plan_json(terraform: str, module: Path, plan: Path, plan_json: Path,
                            expected_json_sha256: str, tf_data_dir: Path) -> None:
    result = subprocess.run([terraform, "-chdir=" + str(module), "show", "-json", str(plan)],
                            check=False, capture_output=True, timeout=120, env=environment(tf_data_dir=tf_data_dir))
    if result.returncode:
        raise GateError("terraform show -json failed on the saved plan")
    if hashlib.sha256(result.stdout).hexdigest() != expected_json_sha256.lower():
        raise GateError("direct terraform show -json bytes differ from the approved JSON view")
    if plan_json.read_bytes() != result.stdout:
        raise GateError("approved JSON view is not byte-identical to direct terraform show -json")


def aws_json(aws_exe: str, args: list[str]) -> dict:
    result = subprocess.run([aws_exe, *args, "--region", REGION, "--profile", PROFILE,
                             "--no-cli-pager", "--output", "json"],
                            check=False, capture_output=True, text=True, timeout=30,
                            env=environment())
    if result.returncode:
        raise GateError(f"bounded AWS read failed ({result.returncode}): {result.stderr[-800:]}")
    return json.loads(result.stdout)


def verify_identity(aws_exe: str) -> None:
    identity = aws_json(aws_exe, ["sts", "get-caller-identity"])
    arn = identity.get("Arn", "")
    if identity.get("Account") != ACCOUNT or not re.fullmatch(
            r"arn:aws:sts::001531385091:assumed-role/AccountFullAccessRole/[A-Za-z0-9+=,.@_-]+", arn):
        raise GateError("active profile did not resolve to the exact approved AccountFullAccessRole principal")


def read_live_terraform_state_bindings(module: Path, security_name: str) -> dict:
    """Read only the two public resource attributes needed to bind live EBS proof.

    The state file is never copied into evidence or logged. Missing/partially
    written state is retried briefly and reported as pending; present but
    conflicting bindings fail closed.
    """
    state_path = module / "terraform.tfstate"
    state_document = None
    state_digest = None
    for attempt in range(3):
        try:
            if state_path.is_symlink() or state_path.resolve().parent != module.resolve():
                raise GateError("active Terraform state path is not the module-local state file")
            raw_state = state_path.read_bytes()
            state_digest = hashlib.sha256(raw_state).hexdigest()
            state_document = json.loads(raw_state)
            break
        except FileNotFoundError:
            if attempt < 2:
                time.sleep(0.1 * (attempt + 1))
        except json.JSONDecodeError:
            if attempt < 2:
                time.sleep(0.1 * (attempt + 1))
        except OSError as exc:
            raise GateError("active Terraform state could not be read safely") from exc
    if state_document is None:
        return {"status": "PENDING_TERRAFORM_STATE", "detail": "active Terraform state is missing or being atomically written"}
    if (not isinstance(state_document, dict) or state_document.get("version") != 4
            or not isinstance(state_document.get("serial"), int)
            or not isinstance(state_document.get("resources"), list)):
        raise GateError("active Terraform state does not match the supported plaintext state schema")
    if any(not isinstance(resource, dict)
           or not isinstance(resource.get("mode"), str)
           or not isinstance(resource.get("type"), str)
           or not isinstance(resource.get("name"), str)
           or not isinstance(resource.get("instances"), list)
           for resource in state_document["resources"]):
        raise GateError("active Terraform state contains a malformed resource record")

    wanted = {
        "aws_kms_key.phase6_ebs_encryption[0]": ("aws_kms_key", "arn"),
        "aws_emr_security_configuration.phase6_ebs_encryption[0]": ("aws_emr_security_configuration", "name"),
    }
    selected = {}
    for address, (resource_type, public_attribute) in wanted.items():
        _, name = address.split(".", 1)
        name = name.split("[", 1)[0]
        candidates = [resource for resource in state_document["resources"]
                      if isinstance(resource, dict)
                      and resource.get("type") == resource_type
                      and resource.get("name") == name]
        if not candidates:
            return {"status": "PENDING_TERRAFORM_STATE", "detail": "approved encryption resources are not yet persisted"}
        if len(candidates) != 1:
            raise GateError("active Terraform state has duplicate encryption resource bindings")
        resource = candidates[0]
        if resource.get("mode") != "managed" or resource.get("module") not in (None, "root"):
            raise GateError("active Terraform state resource address differs from the exact root resource")
        instances = resource.get("instances")
        if not isinstance(instances, list) or any(not isinstance(instance, dict) for instance in instances):
            raise GateError("active Terraform state resource instances are malformed")
        exact = [instance for instance in instances
                 if instance.get("index_key") == 0]
        if not exact:
            if instances:
                raise GateError("active Terraform state resource index differs from the exact approved binding")
            return {"status": "PENDING_TERRAFORM_STATE", "detail": "approved encryption resources are not yet persisted"}
        if len(exact) != 1:
            raise GateError("active Terraform state has duplicate indexed encryption resource bindings")
        attributes = exact[0].get("attributes")
        if not isinstance(attributes, dict):
            return {"status": "PENDING_TERRAFORM_STATE", "detail": "approved encryption resource attributes are not yet persisted"}
        value = attributes.get(public_attribute)
        if not isinstance(value, str) or not value:
            return {"status": "PENDING_TERRAFORM_STATE", "detail": "approved encryption resource attributes are not yet persisted"}
        selected[address] = value

    key_arn = selected["aws_kms_key.phase6_ebs_encryption[0]"]
    observed_name = selected["aws_emr_security_configuration.phase6_ebs_encryption[0]"]
    if observed_name != security_name:
        raise GateError("active Terraform state security configuration name differs from the exact approved binding")
    if not re.fullmatch(r"arn:aws:kms:us-east-2:001531385091:key/[0-9a-f-]{36}", key_arn):
        raise GateError("active Terraform state KMS ARN differs from the exact same-account us-east-2 binding")
    return {"status": "READY", "sha256": state_digest, "bindings": selected}


def verify_live_ebs_encryption(aws_exe: str, cluster_id: str, *, terraform_exe: str,
                               module: Path, tf_data_dir: Path, evidence_root: Path) -> dict:
    """Read exact attempt EMR/EC2/EBS state and validate every EBS volume."""
    security_name = "scholarchain-p6-ohio-p6s25-ohio-1112-ebs-encryption"
    output = subprocess.run([terraform_exe, "-chdir=" + str(module), "output", "-json"],
                            check=False, capture_output=True, text=True, timeout=15,
                            env=environment(tf_data_dir=tf_data_dir))
    outputs = {}
    output_failure = None
    if output.returncode == 0:
        try:
            output_document = json.loads(output.stdout)
            outputs = {name: row.get("value") for name, row in output_document.items() if isinstance(row, dict)}
        except (json.JSONDecodeError, AttributeError, TypeError) as exc:
            output_failure = f"invalid Terraform output JSON: {type(exc).__name__}"
    else:
        output_failure = f"Terraform output exited {output.returncode}"
    expected_name = outputs.get("ebs_encryption_security_configuration_name")
    expected_key_arn = outputs.get("ebs_encryption_kms_key_arn")
    state_binding = None
    if not (isinstance(expected_name, str) and expected_name
            and isinstance(expected_key_arn, str) and expected_key_arn):
        state_binding = read_live_terraform_state_bindings(module, security_name)
        if state_binding.get("status") == "PENDING_TERRAFORM_STATE":
            return {"status": "PENDING_TERRAFORM_STATE_OUTPUT", "clusterId": cluster_id,
                    "detail": state_binding["detail"],
                    "terraformOutputFailure": output_failure or "exact encryption outputs are not yet observable"}
        state_name = state_binding["bindings"]["aws_emr_security_configuration.phase6_ebs_encryption[0]"]
        state_key_arn = state_binding["bindings"]["aws_kms_key.phase6_ebs_encryption[0]"]
        if ((expected_name not in (None, "") and not isinstance(expected_name, str))
                or (expected_key_arn not in (None, "") and not isinstance(expected_key_arn, str))):
            return {"status": "FAIL", "clusterId": cluster_id,
                    "detail": "Terraform output encryption bindings have an invalid value type"}
        if ((isinstance(expected_name, str) and expected_name and expected_name != state_name)
                or (isinstance(expected_key_arn, str) and expected_key_arn and expected_key_arn != state_key_arn)):
            return {"status": "FAIL", "clusterId": cluster_id,
                    "detail": "Terraform output and active state encryption bindings disagree"}
        expected_name = expected_name or state_name
        expected_key_arn = expected_key_arn or state_key_arn
    if not isinstance(expected_name, str) or not expected_name or not isinstance(expected_key_arn, str) or not expected_key_arn:
        return {"status": "PENDING_TERRAFORM_STATE_OUTPUT", "clusterId": cluster_id,
                "detail": "exact encryption outputs are not yet observable"}
    output_record_path = evidence_root / "terraform-output-readback.json"
    if output_record_path.exists() and output_record_path.stat().st_size == 0 and output.returncode == 0:
        write_record(output_record_path, {"terraformOutputs": outputs, "rawJson": output.stdout})
    if expected_name != security_name or not re.fullmatch(
            r"arn:aws:kms:us-east-2:001531385091:key/[0-9a-f-]{36}", expected_key_arn):
        return {"status": "FAIL", "clusterId": cluster_id, "terraformOutputs": outputs,
                "terraformOutputReadback": output.stdout if output.returncode == 0 else None,
                "detail": "Terraform state outputs differ from the exact approved encryption resource bindings"}
    security_payload = aws_json(aws_exe, ["emr", "describe-security-configuration", "--name", security_name])
    # AWS CLI returns Name, SecurityConfiguration (JSON text), and
    # CreationDateTime at the response top level for this command.
    security = security_payload
    if security.get("Name") != security_name:
        raise GateError("observed EMR security configuration name differs from the exact planned binding")
    try:
        config = json.loads(security.get("SecurityConfiguration", "{}"))
        encryption = config["EncryptionConfiguration"]
        at_rest = encryption["AtRestEncryptionConfiguration"]
        local = at_rest["LocalDiskEncryptionConfiguration"]
        key_arn = local["AwsKmsKey"]
    except (TypeError, KeyError, json.JSONDecodeError) as exc:
        raise GateError("observed EMR security configuration is incomplete or invalid") from exc
    recipe_path = (Path(__file__).resolve().parents[4] /
                   "docs/agent-runs/phase-06/emr-repair-20261113/encryption-recipe.json")
    if not recipe_path.is_file() or recipe_path.is_symlink() or sha256(recipe_path) != (
            "3986035b0ba251f55142ad25e4e47e5bda2a1924ccda629cc0242d4f5a3872fb"):
        raise GateError("source-controlled EBS encryption recipe differs from the exact approved recipe hash")
    expected_config = json.loads(recipe_path.read_text(encoding="utf-8"))
    governed_key = expected_config.get("EncryptionConfiguration", {}).get(
        "AtRestEncryptionConfiguration", {}).get("LocalDiskEncryptionConfiguration", {}).get("AwsKmsKey")
    if (not isinstance(governed_key, dict)
            or governed_key.get("resourceAddress") != "aws_kms_key.phase6_ebs_encryption[0]"
            or governed_key.get("terraformOutput") != "ebs_encryption_kms_key_arn"):
        raise GateError("EBS encryption recipe KMS ARN is not bound to the approved Terraform output")
    expected_config = copy.deepcopy(expected_config)
    expected_config["EncryptionConfiguration"]["AtRestEncryptionConfiguration"][
        "LocalDiskEncryptionConfiguration"]["AwsKmsKey"] = key_arn
    if (key_arn != expected_key_arn
            or not re.fullmatch(r"arn:aws:kms:us-east-2:001531385091:key/[0-9a-f-]{36}", key_arn)
            or config != expected_config):
        raise GateError("observed EMR security configuration does not bind the exact customer KMS key recipe")
    cluster_payload = aws_json(aws_exe, ["emr", "describe-cluster", "--cluster-id", cluster_id])
    cluster = cluster_payload.get("Cluster", {})
    if cluster.get("SecurityConfiguration") != security_name:
        raise GateError("cluster does not report the exact planned EBS security configuration")
    instances = aws_json(aws_exe, ["emr", "list-instances", "--cluster-id", cluster_id])
    listed = instances.get("Instances", [])
    if not isinstance(listed, list) or not listed:
        return {"status": "PENDING_INSTANCE_VISIBILITY", "clusterId": cluster_id}
    instance_ids = sorted({row.get("Ec2InstanceId") for row in listed if isinstance(row, dict)})
    if not instance_ids or None in instance_ids or instances.get("NextToken"):
        return {"status": "PENDING_COMPLETE_INSTANCE_LIST", "clusterId": cluster_id}
    ec2 = aws_json(aws_exe, ["ec2", "describe-instances", "--instance-ids", *instance_ids])
    reservations = ec2.get("Reservations", [])
    ec2_instances = [item for group in reservations if isinstance(group, dict)
                     for item in group.get("Instances", []) if isinstance(item, dict)]
    volume_ids = sorted({mapping.get("Ebs", {}).get("VolumeId")
                         for item in ec2_instances for mapping in item.get("BlockDeviceMappings", [])
                         if isinstance(mapping, dict) and isinstance(mapping.get("Ebs"), dict)
                         and mapping["Ebs"].get("VolumeId")})
    if len(ec2_instances) != len(instance_ids) or not volume_ids:
        return {"status": "PENDING_COMPLETE_EC2_BINDINGS", "clusterId": cluster_id}
    volumes = aws_json(aws_exe, ["ec2", "describe-volumes", "--volume-ids", *volume_ids])
    evidence = {"cluster": cluster_payload, "instances": instances,
                "ec2Instances": ec2, "volumes": volumes,
                "securityConfiguration": security_payload}
    helper_path = Path(__file__).resolve().with_name("verify_ebs_encryption.py")
    spec = importlib.util.spec_from_file_location("phase6_verify_ebs_encryption", helper_path)
    if spec is None or spec.loader is None:
        raise GateError("live EBS encryption verifier could not be loaded")
    helper = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(helper)
    try:
        verified = helper.verify(evidence, cluster_id=cluster_id, cluster_name=CLUSTER_NAME,
                                 run_id=RUN_ID, purpose=PURPOSE,
                                 security_configuration=security_name, kms_key_arn=key_arn)
    except helper.EvidenceError as exc:
        message = str(exc)
        if any(token in message for token in ("not confirmed encrypted", "does not use the exact approved KMS key")):
            return {"status": "FAIL", "clusterId": cluster_id, "securityConfigurationName": security_name,
                    "kmsKeyArn": key_arn, "evidence": evidence, "detail": message}
        return {"status": "PENDING_EBS_BINDINGS", "clusterId": cluster_id, "detail": message}
    result = {"status": "PASS", "securityConfigurationName": security_name,
            "terraformOutputs": outputs, "terraformOutputReadback": output.stdout,
            "kmsKeyArn": key_arn, "evidence": evidence, "verification": verified}
    if state_binding is not None:
        result["terraformBindingSource"] = "active-module-terraform-state"
        result["terraformStateSha256"] = state_binding["sha256"]
        result["terraformStateBindings"] = state_binding["bindings"]
    else:
        result["terraformBindingSource"] = "terraform-output-json"
    return result


def discover_cluster(aws_exe: str, start_epoch: float, *, window_end_epoch: float | None = None) -> tuple[str | None, str]:
    now = time.time() if window_end_epoch is None else window_end_epoch
    start = datetime.fromtimestamp(start_epoch, timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    end = datetime.fromtimestamp(now, timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    listing = aws_json(aws_exe, ["emr", "list-clusters", "--created-after", start,
                                "--created-before", end, "--cluster-states", "STARTING",
                                "BOOTSTRAPPING", "RUNNING", "WAITING", "TERMINATING",
                                "TERMINATED", "TERMINATED_WITH_ERRORS", "--max-items", "2"])
    if listing.get("NextToken"):
        return None, "ambiguous-more-than-two-candidates"
    candidates = [x for x in listing.get("Clusters", []) if x.get("Name") == CLUSTER_NAME]
    if len(candidates) > 1:
        return None, "ambiguous-candidate-name"
    if not candidates:
        return None, "not-yet-visible"
    cluster_id = candidates[0].get("Id")
    if not isinstance(cluster_id, str) or not cluster_id.startswith("j-"):
        return None, "invalid-cluster-id"
    detail = aws_json(aws_exe, ["emr", "describe-cluster", "--cluster-id", cluster_id])
    cluster = detail.get("Cluster", {})
    tags = {x.get("Key"): x.get("Value") for x in cluster.get("Tags", [])}
    created = cluster.get("Status", {}).get("Timeline", {}).get("CreationDateTime")
    if cluster.get("Id") != cluster_id or cluster.get("Name") != CLUSTER_NAME:
        return None, "candidate-identity-mismatch"
    if tags.get("RunId") != RUN_ID or tags.get("Purpose") != PURPOSE:
        return None, "candidate-tags-mismatch"
    if not isinstance(created, str):
        return None, "candidate-creation-time-missing"
    created_epoch = datetime.fromisoformat(created.replace("Z", "+00:00")).timestamp()
    if created_epoch < start_epoch:
        return None, "candidate-created-before-attempt"
    return cluster_id, "verified"


def write_record(path: Path, record: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(record, indent=2, sort_keys=True) + "\n", encoding="utf-8")


def reserve_stage_evidence(root: Path) -> None:
    """Exclusively reserve each run artifact before the first cloud mutation."""
    names = ("launch-progress.json", "launch-final.json", "terraform.stdout.txt",
             "terraform.stderr.txt", "watchdog.json", "watchdog.stdout.txt", "watchdog.stderr.txt",
             "ebs-encryption-evidence.json", "terraform-output-readback.json",
             "terraform-child-exit.json")
    created = []
    try:
        for name in names:
            path = root / name
            fd = os.open(path, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
            os.close(fd)
            created.append(path)
    except OSError as exc:
        for path in created:
            path.unlink(missing_ok=True)
        raise GateError("could not exclusively reserve the complete launch evidence set") from exc


_SECRET_PATTERNS = (
    (re.compile(r"(?i)(aws_secret_access_key\s*[=:]\s*)[^\s,]+"), r"\1[REDACTED]"),
    (re.compile(r"(?i)(aws_session_token\s*[=:]\s*)[^\s,]+"), r"\1[REDACTED]"),
    (re.compile(r"(?i)(authorization\s*:\s*bearer\s+)[^\s]+"), r"\1[REDACTED]"),
    (re.compile(r"\b(?:AKIA|ASIA)[A-Z0-9]{16}\b"), "[REDACTED_AWS_KEY]"),
)


def attach_child_result(record: dict, root: Path, apply) -> None:
    """Add durable, sanitized child streams and exit code to a partial/final result."""
    code = apply.poll()
    streams = {}
    for name in ("stdout", "stderr"):
        path = root / f"terraform.{name}.txt"
        content = path.read_text(encoding="utf-8", errors="replace") if path.exists() else ""
        for pattern, replacement in _SECRET_PATTERNS:
            content = pattern.sub(replacement, content)
        path.write_text(content, encoding="utf-8")
        streams[name] = content[-16000:]
    exit_path = root / "terraform-child-exit.json"
    exit_record = load_json(exit_path) if exit_path.is_file() and exit_path.stat().st_size else {}
    if code is None and isinstance(exit_record.get("exitCode"), int):
        code = exit_record["exitCode"]
    record["terraformChild"] = {"exitCode": code, "stdout": streams["stdout"],
                                "stderr": streams["stderr"], "status": "COMPLETE" if code is not None else "PARTIAL",
                                "exitEvidence": "terraform-child-exit.json" if code is not None else "UNKNOWN"}
    if code != 0:
        record["partialResult"] = True


def start_child_exit_recorder(apply, root: Path) -> threading.Thread:
    """Persist the actual child exit independently of later evidence processing."""
    def record_exit():
        try:
            code = apply.wait()
            payload = {"status": "COMPLETE", "pid": apply.pid, "exitCode": code}
        except Exception as exc:
            payload = {"status": "UNKNOWN", "pid": getattr(apply, "pid", None),
                       "exitCode": None, "reason": type(exc).__name__}
        try:
            (root / "terraform-child-exit.json").write_text(
                json.dumps(payload, sort_keys=True) + "\n", encoding="utf-8")
        except OSError:
            pass
    thread = threading.Thread(target=record_exit, name="terraform-exit-recorder", daemon=False)
    thread.start()
    return thread


def detached_child_options() -> dict:
    if os.name == "nt":
        flags = getattr(subprocess, "DETACHED_PROCESS", 0x00000008) | getattr(subprocess, "CREATE_NEW_PROCESS_GROUP", 0x00000200)
        return {"creationflags": flags}
    return {"start_new_session": True}


def stop_apply_tree(apply) -> int | None:
    """Stop the one Terraform process tree and persist its final status if observable."""
    if apply.poll() is None:
        subprocess.run(["taskkill.exe", "/PID", str(apply.pid), "/T", "/F"],
                       check=False, capture_output=True, text=True, timeout=30)
    try:
        return apply.wait(timeout=30)
    except subprocess.TimeoutExpired:
        return None


def verify_repair_proposal(path: Path | None, expected_sha256: str | None) -> tuple[str | None, str | None, str | None]:
    if path is None and expected_sha256 is None:
        return None, None, None
    if path is None or expected_sha256 is None or not re.fullmatch(r"[0-9a-fA-F]{64}", expected_sha256):
        raise GateError("repair proposal path and exact SHA-256 must be supplied together")
    path = path.resolve(strict=True)
    if sha256(path) != expected_sha256.lower():
        raise GateError("repair proposal SHA-256 mismatch")
    if expected_sha256.lower() != "db02ef4ad4ca2b5617046688333e9902202fcee403752c61a02f0b2f07085f3a":
        raise GateError("repair proposal is not the exact approved static proposal")
    proposal = load_json(path)
    if (proposal.get("schemaVersion") != 1 or proposal.get("kind") != "phase6-bootstrap-repair-publication"
            or (proposal.get("account"), proposal.get("region"), proposal.get("profile"),
                proposal.get("bucket"), proposal.get("runId")) !=
            (ACCOUNT, REGION, PROFILE,
             "scholarchain-p6-ohio-p6s25-ohio-1112-20261113005802859200000001", RUN_ID)
            or proposal.get("basePublicationSha256") != "7fd454ea41618bf445da8fec2ae8cc252c874c5658b7b19e681eb0361affa470"
            or proposal.get("baseReceiptSha256") != "aaf4135a4156d34b2890547fa01c2b9ebe174c9dbe0d620512a0399a0d5942a6"
            or proposal.get("previousFreezeCanonicalSha256") != "dd5314ddc99eb43277a4deb627a005c57da497d2d734d5addbb3d08354fff693"
            or proposal.get("effectiveFreezeCanonicalSha256") != "79196b2cf4a795d10b13d18e0eb69d9ac752cf4700549b9a087ae7225c417a1d"
            or proposal.get("encryptionRecipePath") != "docs/agent-runs/phase-06/emr-repair-20261113/encryption-recipe.json"
            or proposal.get("encryptionRecipeSha256") != "3986035b0ba251f55142ad25e4e47e5bda2a1924ccda629cc0242d4f5a3872fb"):
        raise GateError("repair proposal is not bound to the approved base publication")
    obj = proposal.get("object")
    if not isinstance(obj, dict) or obj.get("role") != "bootstrap-repair" or not isinstance(obj.get("uri"), str):
        raise GateError("repair proposal lacks one exact bootstrap-repair object")
    key = obj.get("key")
    content_sha = obj.get("sha256")
    if (not isinstance(key, str) or not key.startswith(f"runs/{RUN_ID}/repairs/bootstrap-")
            or not isinstance(content_sha, str) or re.fullmatch(r"[0-9a-f]{64}", content_sha) is None
            or key != f"runs/{RUN_ID}/repairs/bootstrap-{content_sha}.sh"
            or obj["uri"] != f"s3://scholarchain-p6-ohio-p6s25-ohio-1112-20261113005802859200000001/{key}"):
        raise GateError("repair bootstrap URI/key is not the exact content-addressed key")
    project_root = path.parents[4]
    recipe_path = project_root / proposal["encryptionRecipePath"]
    bootstrap_path = project_root / obj["localPath"]
    if (not recipe_path.is_file() or recipe_path.is_symlink()
            or sha256(recipe_path) != proposal["encryptionRecipeSha256"]):
        raise GateError("source-controlled encryption recipe differs from the approved recipe hash")
    if (not bootstrap_path.is_file() or bootstrap_path.is_symlink()
            or bootstrap_path.stat().st_size != obj["bytes"] or sha256(bootstrap_path) != obj["sha256"]):
        raise GateError("repair bootstrap local bytes differ from the approved content-addressed proposal")
    return obj["uri"], expected_sha256.lower(), None


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--terraform-exe", required=True)
    parser.add_argument("--aws-exe", required=True)
    parser.add_argument("--python-exe", required=True)
    parser.add_argument("--module-dir", type=Path, required=True)
    parser.add_argument("--plan", type=Path, required=True)
    parser.add_argument("--plan-sha256", required=True)
    parser.add_argument("--plan-json", type=Path, required=True)
    parser.add_argument("--plan-json-sha256", required=True)
    parser.add_argument("--plan-source-commit", required=True,
                        help="the base commit from which this uncommitted local overlay was derived")
    parser.add_argument("--source-root", type=Path, required=True,
                        help="future clean committed checkout containing the reviewed overlay")
    parser.add_argument("--patch-manifest", type=Path, required=True)
    parser.add_argument("--patch-manifest-sha256", required=True)
    parser.add_argument("--tf-data-dir", type=Path, required=True)
    parser.add_argument("--approval-json", type=Path, required=True)
    parser.add_argument("--approval-sha256", required=True)
    parser.add_argument("--evidence-root", type=Path, required=True)
    parser.add_argument("--repair-proposal", type=Path)
    parser.add_argument("--repair-proposal-sha256")
    parser.add_argument("--execute", action="store_true")
    parser.add_argument("--human-approved", action="store_true")
    args = parser.parse_args(argv)
    try:
        plan = args.plan.resolve(strict=True)
        plan_json = args.plan_json.resolve(strict=True)
        module = args.module_dir.resolve(strict=True)
        approval = args.approval_json.resolve(strict=True)
        repair_uri, repair_sha, repair_source_commit = verify_repair_proposal(args.repair_proposal, args.repair_proposal_sha256)
        approved = verify_plan(plan, args.plan_sha256, plan_json, args.plan_json_sha256,
                               args.plan_source_commit, bootstrap_uri=repair_uri)
        if sha256(approval) != args.approval_sha256.lower():
            raise GateError("approval-record SHA-256 mismatch")
        authorization = load_json(approval)
        for key, value in {"planSha256": args.plan_sha256.lower(),
                           "planJsonSha256": args.plan_json_sha256.lower(),
                           "planSourceCommit": args.plan_source_commit,
                           "patchManifestSha256": args.patch_manifest_sha256.lower(),
                           "account": ACCOUNT, "region": REGION, "runId": RUN_ID,
                           "maxRuntimeMinutes": 60}.items():
            if authorization.get(key) != value:
                raise GateError(f"human authorization does not bind {key}")
        if repair_sha is not None and authorization.get("repairProposalSha256") != repair_sha:
            raise GateError("human authorization does not bind the exact repair proposal")
        if repair_source_commit is not None and authorization.get("sourceCommit") != repair_source_commit:
            raise GateError("repair proposal source commit differs from the approved clean source")
        if repair_sha is not None:
            source_variable = (load_json(plan_json).get("variables", {})
                               .get("bootstrap_repair_source_commit", {})
                               .get("value"))
            if source_variable != authorization.get("sourceCommit"):
                raise GateError("saved plan does not bind the exact approved repair source commit variable")
        args.evidence_root.mkdir(parents=True, exist_ok=False)
        record = {**approved, "status": "PRECHECK_PASS",
                  "evidenceRoot": str(args.evidence_root.resolve()),
                  "terraformApplyInvoked": False, "awsCalls": 0}
        write_record(args.evidence_root / "launch-precheck.json", record)
        if not args.execute:
            print(json.dumps(record, indent=2, sort_keys=True))
            return 0
        if authorization.get("humanApproved") is not True:
            raise GateError("execution approval record must explicitly bind humanApproved=true")
        if not args.human_approved or os.environ.get("SCHOLARCHAIN_HUMAN_APPROVED") != "YES":
            raise GateError("execution requires explicit matching human approval")
        tools = verify_pinned_tools(authorization, {"terraform": args.terraform_exe,
                                                     "aws": args.aws_exe,
                                                     "python": args.python_exe,
                                                     "git": authorization.get("toolchain", {}).get("git", {}).get("path", "")})
        source_proof = verify_clean_source(args.source_root, module.parent.parent.parent,
                                           authorization.get("sourceCommit", ""),
                                           args.patch_manifest, args.patch_manifest_sha256,
                                           tools["git"], expected_base_source_commit=(
                                               "3f6a1bd512d61f9e48f3d08169ec995aa538e958" if repair_sha is not None
                                               else "d1d61727fb87fb7ac4dfe79bfbb3794e20647443"))
        if repair_sha is not None:
            proposal_path = args.repair_proposal.resolve(strict=True)
            source_root = args.source_root.resolve(strict=True)
            try:
                proposal_rel = proposal_path.relative_to(source_root).as_posix()
            except ValueError as exc:
                raise GateError("approved repair proposal must be inside the exact clean source checkout") from exc
            proposal_doc = load_json(proposal_path)
            required_source_files = {
                proposal_rel: repair_sha,
                proposal_doc["encryptionRecipePath"]: proposal_doc["encryptionRecipeSha256"],
                proposal_doc["object"]["localPath"]: proposal_doc["object"]["sha256"],
            }
            if any(source_proof["checkedFiles"].get(rel) != digest.lower()
                   for rel, digest in required_source_files.items()):
                raise GateError("clean source patch manifest does not bind the proposal, encryption recipe, and repair bootstrap")
        verify_direct_plan_json(tools["terraform"], module, plan, plan_json,
                                args.plan_json_sha256, args.tf_data_dir)
        verify_identity(args.aws_exe)
        attempt_start_epoch = time.time()
        attempt_start_monotonic = time.monotonic()
        if not math.isfinite(attempt_start_epoch) or not math.isfinite(attempt_start_monotonic):
            raise GateError("invalid attempt epoch")
        deadline = attempt_start_epoch + 60 * 60
        deadline_monotonic = attempt_start_monotonic + 60 * 60
        tail_deadline_monotonic = deadline_monotonic + TAIL_SECONDS
        record.update({"sourceProof": source_proof, "tools": tools,
                       "attemptStartEpoch": attempt_start_epoch,
                       "attemptStartMonotonic": attempt_start_monotonic,
                       "deadlineEpoch": deadline, "deadlineMonotonic": deadline_monotonic,
                       "status": "ATTEMPT_STARTED"})
        reserve_stage_evidence(args.evidence_root)
        write_record(args.evidence_root / "launch-progress.json", record)
        watchdog = subprocess.Popen([args.python_exe,
            str(module.parent.parent.parent / "scripts/phase6/emr/ohio-candidate-20261112/bound_watchdog.py"),
            "--discover-name", CLUSTER_NAME, "--discover-run-id", RUN_ID, "--discover-purpose", PURPOSE,
            "--attempt-start-epoch", str(attempt_start_epoch),
            "--attempt-start-monotonic", str(attempt_start_monotonic),
            "--max-runtime-minutes", "60", "--manifest-path",
            str(args.evidence_root / "watchdog.json"), "--execute", "--human-approved"],
            env=environment(approved=True),
            stdout=open(args.evidence_root / "watchdog.stdout.txt", "a", encoding="utf-8"),
            stderr=open(args.evidence_root / "watchdog.stderr.txt", "a", encoding="utf-8"),
            **detached_child_options())
        record["watchdogPid"] = watchdog.pid
        record["watchdogDiscoveryMode"] = "exact-name-tags-attempt-window"
        write_record(args.evidence_root / "launch-progress.json", record)
        apply = subprocess.Popen([args.terraform_exe, "-chdir=" + str(module), "apply",
                                  "-no-color", str(plan)], env=environment(tf_data_dir=args.tf_data_dir, approved=True),
                                 stdout=open(args.evidence_root / "terraform.stdout.txt", "a", encoding="utf-8"),
                                 stderr=open(args.evidence_root / "terraform.stderr.txt", "a", encoding="utf-8"))
        child_exit_recorder = start_child_exit_recorder(apply, args.evidence_root)
        record.update({"status": "APPLY_IN_PROGRESS", "terraformApplyInvoked": True,
                       "terraformPid": apply.pid, "supervision": []})
        write_record(args.evidence_root / "launch-progress.json", record)
        seen_id = None
        cluster_terminal = False
        encryption_result = None
        while time.monotonic() < deadline_monotonic and not cluster_terminal:
            monotonic_now = time.monotonic()
            projected_wall = attempt_start_epoch + (monotonic_now - attempt_start_monotonic)
            observed_wall = time.time()
            skew = observed_wall - projected_wall
            if abs(skew) > 30:
                record["wallClockAnomalySeconds"] = skew
                record["clockAnomalyFailClosed"] = True
                break
            cluster_id, status = discover_cluster(args.aws_exe, attempt_start_epoch, window_end_epoch=projected_wall)
            record["supervision"].append({"atEpoch": projected_wall, "monotonicElapsed": monotonic_now - attempt_start_monotonic,
                                           "clusterLookup": status})
            if cluster_id and seen_id is None:
                seen_id = cluster_id
                record.update({"clusterId": cluster_id, "watchdogPid": watchdog.pid})
                write_record(args.evidence_root / "launch-progress.json", record)
            if status.startswith("ambiguous") or status.endswith("mismatch"):
                code = stop_apply_tree(apply)
                record.update({"status": "CANDIDATE_DISCOVERY_AMBIGUOUS_OR_UNVERIFIED",
                               "discoveryStatus": status, "terraformExitCode": code})
                attach_child_result(record, args.evidence_root, apply)
                write_record(args.evidence_root / "launch-final.json", record)
                return 2
            if seen_id:
                if encryption_result is None or str(encryption_result.get("status", "")).startswith("PENDING"):
                    try:
                        encryption_result = verify_live_ebs_encryption(args.aws_exe, seen_id,
                            terraform_exe=tools["terraform"], module=module,
                            tf_data_dir=args.tf_data_dir, evidence_root=args.evidence_root)
                    except (GateError, OSError, ValueError, subprocess.SubprocessError) as exc:
                        encryption_result = {"status": "FAIL", "clusterId": seen_id,
                                             "detail": f"{type(exc).__name__}: {exc}"}
                    record["ebsEncryptionValidation"] = {key: value for key, value in encryption_result.items()
                                                         if key != "evidence"}
                    if encryption_result.get("status") in {"PASS", "FAIL"}:
                        write_record(args.evidence_root / "ebs-encryption-evidence.json", encryption_result)
                details = aws_json(args.aws_exe, ["emr", "describe-cluster", "--cluster-id", seen_id])
                state = details.get("Cluster", {}).get("Status", {}).get("State")
                cluster_terminal = state in {"TERMINATED", "TERMINATED_WITH_ERRORS"}
                record["clusterState"] = state
            if watchdog is not None and watchdog.poll() is not None:
                record["watchdogPrematureExit"] = watchdog.returncode
                if not cluster_terminal:
                    record["terraformExitCode"] = stop_apply_tree(apply)
                    record["status"] = "WATCHDOG_EXITED_BEFORE_TERMINAL_STATE"
                    attach_child_result(record, args.evidence_root, apply)
                    write_record(args.evidence_root / "launch-final.json", record)
                    return 2
            time.sleep(min(15, max(0, deadline_monotonic - time.monotonic())))
        if apply.poll() is None:
            subprocess.run(["taskkill.exe", "/PID", str(apply.pid), "/T", "/F"],
                           check=False, capture_output=True, text=True, timeout=30)
            record["terraformTreeStoppedAtDeadlineOrClockAnomaly"] = True
            try:
                apply.wait(timeout=30)
            except subprocess.TimeoutExpired:
                record["status"] = "UNCONFIRMED_RESIDUAL_STOPPED_NO_RETRY"
                attach_child_result(record, args.evidence_root, apply)
                write_record(args.evidence_root / "launch-final.json", record)
                return 2
        if seen_id is None:
            projected_wall = attempt_start_epoch + (time.monotonic() - attempt_start_monotonic)
            cluster_id, status = discover_cluster(args.aws_exe, attempt_start_epoch,
                                                  window_end_epoch=projected_wall)
            record["oneFinalLateClusterLookup"] = status
            if not cluster_id:
                record.update({"status": "UNCONFIRMED_RESIDUAL_STOPPED_NO_RETRY"})
                attach_child_result(record, args.evidence_root, apply)
                write_record(args.evidence_root / "launch-final.json", record)
                return 2
            seen_id = cluster_id
            record["clusterId"] = cluster_id
            record["watchdogPid"] = watchdog.pid
            write_record(args.evidence_root / "launch-progress.json", record)
        if encryption_result is None or str(encryption_result.get("status", "")).startswith("PENDING"):
            try:
                encryption_result = verify_live_ebs_encryption(args.aws_exe, seen_id,
                    terraform_exe=tools["terraform"], module=module,
                    tf_data_dir=args.tf_data_dir, evidence_root=args.evidence_root)
            except (GateError, OSError, ValueError, subprocess.SubprocessError) as exc:
                encryption_result = {"status": "FAIL", "clusterId": seen_id,
                                     "detail": f"{type(exc).__name__}: {exc}"}
            record["ebsEncryptionValidation"] = {key: value for key, value in encryption_result.items()
                                                 if key != "evidence"}
            if encryption_result.get("status") in {"PASS", "FAIL"}:
                write_record(args.evidence_root / "ebs-encryption-evidence.json", encryption_result)
        if watchdog:
            watchdog_result = watchdog.wait(timeout=max(1, int(tail_deadline_monotonic - time.monotonic())))
            watchdog_manifest = load_json(args.evidence_root / "watchdog.json")
            record["watchdogExitCode"] = watchdog_result
            record["watchdogTerminalState"] = watchdog_manifest.get("observedState")
            if watchdog_result != 0 or watchdog_manifest.get("observedState") != "TERMINATED" or \
                    watchdog_manifest.get("terminationTail", {}).get("status") not in {"terminal", "terminal-observed-before-request"}:
                record["status"] = ("PARTIAL_TERMINATED_WITH_ERRORS" if
                                     watchdog_manifest.get("observedState") == "TERMINATED_WITH_ERRORS"
                                     else "TERMINAL_OR_WATCHDOG_EVIDENCE_UNCONFIRMED")
                record["clusterTerminalObserved"] = watchdog_manifest.get("observedState") in {
                    "TERMINATED", "TERMINATED_WITH_ERRORS"}
                attach_child_result(record, args.evidence_root, apply)
                write_record(args.evidence_root / "launch-final.json", record)
                return 2
        result = apply.poll()
        if result is None:
            returncode = subprocess.run(["taskkill.exe", "/PID", str(apply.pid), "/T", "/F"],
                                        check=False, capture_output=True, text=True, timeout=30).returncode
            record["terraformTreeStopReturnCode"] = returncode
            result = apply.wait(timeout=30)
        record.update({"status": "APPLY_FINISHED" if result == 0 else "PARTIAL_APPLY_FAILURE",
                       "terraformExitCode": result,
                       "clusterId": seen_id, "deadlineEpoch": deadline,
                       "clusterTerminalObserved": cluster_terminal})
        lacks_terminal_proof = result == 0 and (not seen_id or not cluster_terminal)
        if lacks_terminal_proof:
            record["status"] = "APPLY_EXITED_WITHOUT_TERMINAL_CLUSTER_PROOF"
        if not encryption_result or encryption_result.get("status") != "PASS":
            record["status"] = "PARTIAL_ENCRYPTION_VALIDATION_FAILED_OR_UNCONFIRMED"
            record["partialResult"] = True
        attach_child_result(record, args.evidence_root, apply)
        write_record(args.evidence_root / "launch-final.json", record)
        if lacks_terminal_proof or not encryption_result or encryption_result.get("status") != "PASS":
            return 2
        return result if encryption_result and encryption_result.get("status") == "PASS" else 2
    except (OSError, ValueError, KeyError, GateError, subprocess.SubprocessError) as exc:
        pending_apply = locals().get("apply")
        pending_root = locals().get("args").evidence_root if locals().get("args") else None
        pending_record = locals().get("record")
        if pending_apply is not None and pending_root is not None and isinstance(pending_record, dict):
            try:
                pending_record["terraformExitCode"] = stop_apply_tree(pending_apply)
                pending_record.update({"status": "PARTIAL_SUPERVISION_FAILURE", "partialResult": True,
                                       "failure": f"{type(exc).__name__}: {exc}"})
                attach_child_result(pending_record, pending_root, pending_apply)
                write_record(pending_root / "launch-final.json", pending_record)
            except (OSError, ValueError, TypeError):
                pass
        print(f"launch gate failed closed: {type(exc).__name__}: {exc}", file=sys.stderr)
        return 2


TAIL_SECONDS = 15 * 60

if __name__ == "__main__":
    raise SystemExit(main())
