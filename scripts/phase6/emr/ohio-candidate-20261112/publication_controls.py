#!/usr/bin/env python3
"""Prepare and execute the tightly scoped Ohio S3 publication/freeze steps.

Default mode is offline. Cloud operations require both an explicit operation
flag and the future execution approval token. This module does not launch EMR.
"""
from __future__ import annotations

import argparse
import base64
import hashlib
import json
import os
from pathlib import Path
import re
import subprocess
import tempfile
from urllib.parse import urlparse

ACCOUNT = "001531385091"
REGION = "us-east-2"
BUCKET = "scholarchain-p6-ohio-p6s25-ohio-1112-20261113005802859200000001"
RUN_ID = "p6s25-ohio-1112"
RUNTIME = f"runs/{RUN_ID}/runtime/"
INPUT = f"runs/{RUN_ID}/input/"
RUN_PREFIX = f"runs/{RUN_ID}/"
MAX_OBJECT = 512 * 1024 * 1024
MAX_TOTAL = 2 * 1024 * 1024 * 1024
REQUIRED_FINAL_ROLES = {
    "bootstrap", "sealed-deployment-manifest", "runtime-closure-manifest", "application-bundle",
    "config", "input-manifest", "resolver-manifest", "policy-manifest", "code-manifest",
    "build-manifest", "source-manifest", "hdfs-stage-manifest", "hdfs-stage-tool",
    "hdfs-evidence-exporter", "hdfs-submit-wrapper",
}
SHA = re.compile(r"^[0-9a-f]{64}$")
SINGLETON_PUBLICATION_ROLES = {
    "sealed-deployment-manifest", "bootstrap", "application-bundle", "config",
}
ARN = re.compile(r"^arn:aws:iam::001531385091:role/[A-Za-z0-9+=,.@_/-]+$")
IMMUTABLE_OBJECT_ACTIONS = [
    "s3:PutObject", "s3:DeleteObject", "s3:DeleteObjectVersion",
    "s3:AbortMultipartUpload", "s3:PutObjectAcl", "s3:PutObjectTagging",
]
BUCKET_GUARD_ACTIONS = [
    "s3:PutBucketPolicy", "s3:DeleteBucketPolicy", "s3:PutBucketVersioning",
    "s3:PutLifecycleConfiguration", "s3:DeleteBucket",
]


class GateError(ValueError):
    pass


def sha256(path: Path) -> tuple[str, int]:
    digest = hashlib.sha256()
    size = 0
    with path.open("rb") as stream:
        for block in iter(lambda: stream.read(1024 * 1024), b""):
            size += len(block)
            digest.update(block)
    return digest.hexdigest(), size


def canonical_manifest(path: Path) -> tuple[dict, bytes]:
    raw = path.read_bytes()
    try:
        data = json.loads(raw)
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise GateError(f"invalid UTF-8 JSON manifest: {exc}") from exc
    if not isinstance(data, dict):
        raise GateError("manifest must be a JSON object")
    for name, expected in (("account", ACCOUNT), ("region", REGION), ("bucket", BUCKET), ("runId", RUN_ID)):
        if data.get(name) != expected:
            raise GateError(f"manifest {name} must exactly match {expected}")
    if data.get("profile") != "scholarchain-readiness":
        raise GateError("manifest profile must be the exact approved profile name")
    principals = data.get("principals")
    if not isinstance(principals, dict):
        raise GateError("exact principals block is required")
    required_principals = {"writerArn", "freezeOperatorArn", "executionArn", "emrRuntimeArn"}
    if set(principals) != required_principals:
        raise GateError("principals must contain exactly the four named roles")
    for field, value in principals.items():
        if not isinstance(value, str) or not ARN.fullmatch(value):
            raise GateError(f"invalid concrete account-bound {field}")
    if principals["writerArn"] != principals["freezeOperatorArn"]:
        raise GateError("current foundation provides no separate writer/freeze role; bind both to the exact human execution role")
    if principals["writerArn"] != principals["executionArn"]:
        raise GateError("current foundation provides no dedicated publisher role; bind publication to exact execution role")
    if principals["emrRuntimeArn"] != "arn:aws:iam::001531385091:role/scholarchain-p6-ohio-p6s25-ohio-1112-ec2":
        raise GateError("EMR principal must be the exact foundation EC2 role")
    objects = data.get("objects")
    if not isinstance(objects, list) or not objects:
        raise GateError("non-empty exact object allowlist is required")
    seen_keys: set[str] = set()
    seen_paths: set[str] = set()
    seen_singleton_roles: set[str] = set()
    total = 0
    for item in objects:
        required_fields = {"localPath", "key", "role", "sha256", "bytes"}
        allowed_fields = required_fields | {"uri", "versionId", "sourcePath"}
        if not isinstance(item, dict) or not required_fields.issubset(item) or set(item) - allowed_fields:
            raise GateError("each allowlist item must contain localPath/key/role/sha256/bytes and only known publication fields")
        local = item["localPath"]
        key = item["key"]
        role = item["role"]
        if not isinstance(local, str) or not local or "\\" in local or Path(local).is_absolute() or ".." in Path(local).parts:
            raise GateError("localPath must be a safe repository-relative path")
        if local in seen_paths:
            raise GateError(f"duplicate local path: {local}")
        if not isinstance(key, str) or not key.startswith((RUNTIME, INPUT)) or key.startswith("/") or "//" in key or any(p in ("", ".", "..") for p in key.split("/")):
            raise GateError(f"key must be a canonical key under runtime/input prefixes: {key!r}")
        if key in seen_keys:
            raise GateError(f"duplicate object key: {key}")
        if "uri" in item and item["uri"] != f"s3://{BUCKET}/{key}":
            raise GateError(f"URI/key/bucket mismatch for {key}")
        if "versionId" in item and (not isinstance(item["versionId"], str) or not item["versionId"] or item["versionId"] == "null"):
            raise GateError(f"versionId must be concrete for {key}")
        if not isinstance(role, str) or not role or "placeholder" in role.lower():
            raise GateError("object role must be concrete")
        if role in SINGLETON_PUBLICATION_ROLES:
            if role in seen_singleton_roles:
                raise GateError(f"duplicate singleton publication role: {role}")
            seen_singleton_roles.add(role)
        if not isinstance(item["bytes"], int) or isinstance(item["bytes"], bool) or not 0 <= item["bytes"] <= MAX_OBJECT:
            raise GateError(f"object byte size exceeds the verifier bound: {key}")
        if not isinstance(item["sha256"], str) or not SHA.fullmatch(item["sha256"]):
            raise GateError(f"invalid sha256 for {key}")
        seen_keys.add(key)
        seen_paths.add(local)
        total += item["bytes"]
        if total > MAX_TOTAL:
            raise GateError("object allowlist exceeds the 2 GiB publication bound")
    return data, raw


def verify_local_files(data: dict, root: Path) -> None:
    root = root.resolve()
    for item in data["objects"]:
        unresolved = root / item["localPath"]
        if unresolved.is_symlink():
            raise GateError(f"symlink is not allowed: {item['localPath']}")
        path = unresolved.resolve()
        if root not in path.parents or not path.is_file():
            raise GateError(f"missing/unsafe local object: {item['localPath']}")
        digest, size = sha256(path)
        if digest != item["sha256"] or size != item["bytes"]:
            raise GateError(f"local object changed from sealed hash/size: {item['localPath']}")


def freeze_policy(data: dict) -> dict:
    principal = data["principals"]["freezeOperatorArn"]
    resources = [f"arn:aws:s3:::{BUCKET}/{RUNTIME}*", f"arn:aws:s3:::{BUCKET}/{INPUT}*"]
    return {
        "Version": "2012-10-17",
        "Statement": [
            {
                "Sid": "DenyAllMutationOfFrozenRuntimeAndInput",
                "Effect": "Deny",
                "Principal": "*",
                "Action": IMMUTABLE_OBJECT_ACTIONS,
                "Resource": resources,
            },
            {
                "Sid": "DenyBucketPolicyVersioningLifecycleAndBucketDeletionExceptExactOperator",
                "Effect": "Deny",
                "Principal": "*",
                "Action": BUCKET_GUARD_ACTIONS,
                "Resource": f"arn:aws:s3:::{BUCKET}",
                "Condition": {"ArnNotEquals": {"aws:PrincipalArn": principal}},
            },
        ],
    }


def thaw_policy(data: dict) -> dict:
    """Allow exact operator cleanup only while retaining the account config guard."""
    principal = data["principals"]["freezeOperatorArn"]
    resources = [f"arn:aws:s3:::{BUCKET}/{RUNTIME}*", f"arn:aws:s3:::{BUCKET}/{INPUT}*"]
    return {
        "Version": "2012-10-17",
        "Statement": [
            {
                "Sid": "DenyFrozenPrefixMutationExceptExactApprovedCleanupOperator",
                "Effect": "Deny",
                "Principal": "*",
                "Action": IMMUTABLE_OBJECT_ACTIONS,
                "Resource": resources,
                "Condition": {"ArnNotEquals": {"aws:PrincipalArn": principal}},
            },
            {
                "Sid": "DenyBucketPolicyVersioningLifecycleAndBucketDeletionExceptExactOperator",
                "Effect": "Deny",
                "Principal": "*",
                "Action": BUCKET_GUARD_ACTIONS,
                "Resource": f"arn:aws:s3:::{BUCKET}",
                "Condition": {"ArnNotEquals": {"aws:PrincipalArn": principal}},
            },
        ],
    }


def validate_freeze_policy(policy: dict, data: dict) -> None:
    expected = freeze_policy(data)
    if policy != expected:
        raise GateError("freeze policy differs from exact generated policy; wildcard allows and policy exceptions are forbidden")
    if any(statement.get("Effect") == "Allow" for statement in policy.get("Statement", [])):
        raise GateError("freeze policy must not contain Allow statements")


def validate_thaw_policy(policy: dict, data: dict) -> None:
    if policy != thaw_policy(data) or any(statement.get("Effect") == "Allow" for statement in policy.get("Statement", [])):
        raise GateError("thaw policy must be the exact deny-only policy with the sole approved operator exception")


def aws(profile: str, *args: str, timeout: int = 120) -> subprocess.CompletedProcess[str]:
    env = {**os.environ, "AWS_MAX_ATTEMPTS": "1", "AWS_RETRY_MODE": "standard", "AWS_PAGER": ""}
    for name in ("AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "AWS_SESSION_TOKEN", "AWS_WEB_IDENTITY_TOKEN_FILE", "AWS_ROLE_ARN", "AWS_ROLE_SESSION_NAME"):
        env.pop(name, None)
    return subprocess.run(["aws", *args, "--profile", profile, "--region", REGION, "--no-cli-pager"], check=True, capture_output=True, text=True, timeout=timeout, env=env)


def atomic_json(path: Path, data: object) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temp = path.with_suffix(path.suffix + ".tmp")
    temp.write_text(json.dumps(data, sort_keys=True, indent=2) + "\n", encoding="utf-8")
    temp.replace(path)


def plan(data: dict, manifest_bytes: bytes, root: Path, profile: str) -> dict:
    objects = []
    for item in data["objects"]:
        objects.append({
            "source": item["localPath"], "sha256": item["sha256"], "bytes": item["bytes"], "role": item["role"],
            "s3Uri": f"s3://{BUCKET}/{item['key']}",
            "putArgv": ["aws", "s3api", "put-object", "--bucket", BUCKET, "--key", item["key"], "--body", item["localPath"], "--expected-bucket-owner", ACCOUNT, "--checksum-algorithm", "SHA256", "--if-none-match", "*", "--profile", profile, "--region", REGION],
            "readbackArgv": ["aws", "s3api", "get-object", "--bucket", BUCKET, "--key", item["key"], "--version-id", "<VersionId-from-put-response>", "--expected-bucket-owner", ACCOUNT, "--profile", profile, "--region", REGION, "<local-temp-file>"],
        })
    policy = freeze_policy(data)
    policy_bytes = (json.dumps(policy, sort_keys=True, separators=(",", ":")) + "\n").encode()
    return {
        "mode": "offline-plan",
        "status": "PREPARED_NOT_EXECUTED",
        "account": ACCOUNT,
        "region": REGION,
        "bucket": BUCKET,
        "profile": profile,
        "runId": RUN_ID,
        "inputManifestSha256": hashlib.sha256(manifest_bytes).hexdigest(),
        "objectCount": len(objects),
        "totalBytes": sum(x["bytes"] for x in data["objects"]),
        "objects": objects,
        "freezePolicy": policy,
        "freezePolicySha256": hashlib.sha256(policy_bytes).hexdigest(),
        "policyInstallArgv": ["aws", "s3api", "put-bucket-policy", "--bucket", BUCKET, "--expected-bucket-owner", ACCOUNT, "--policy", "file://<exact-policy-json>", "--profile", profile, "--region", REGION],
        "requiredReadbacks": ["get-bucket-versioning: Status=Enabled", "get-bucket-policy: exact canonical SHA256", "get-bucket-lifecycle-configuration: no rule can expire/transition/abort frozen prefixes", "full-version-pinned GET of every allowlisted object with exact size/SHA256/VersionId"],
        "publicationVerifier": "scripts/phase6/emr/ohio-candidate-20261112/verify_publication.py",
        "root": str(root),
        "limits": {"objectBytes": MAX_OBJECT, "totalBytes": MAX_TOTAL, "noOverwrite": True, "noDelete": True},
        "warning": "AWS policy denies ordinary prefix mutation; exact freezeOperatorArn can replace bucket policy for later approved thaw/cleanup, so privileged bypass remains possible and must be disclosed.",
    }


def require_execution(args: argparse.Namespace) -> None:
    if not args.execute or not args.human_approved or os.environ.get("SCHOLARCHAIN_HUMAN_APPROVED") != "YES":
        raise GateError("cloud operation requires --execute, --human-approved, and SCHOLARCHAIN_HUMAN_APPROVED=YES")


def publish(data: dict, root: Path, receipt: Path, profile: str) -> dict:
    entries: list[dict] = []
    versioning = json.loads(aws(profile, "s3api", "get-bucket-versioning", "--bucket", BUCKET, "--expected-bucket-owner", ACCOUNT).stdout)
    if versioning.get("Status") != "Enabled":
        raise GateError("bucket versioning is not Enabled; refusing create-only publication")
    for item in data["objects"]:
        local = (root / item["localPath"]).resolve()
        digest, size = sha256(local)
        if digest != item["sha256"] or size != item["bytes"]:
            raise GateError(f"local bytes changed during publication: {item['localPath']}")
        result = aws(profile, "s3api", "put-object", "--bucket", BUCKET, "--key", item["key"], "--body", str(local), "--expected-bucket-owner", ACCOUNT, "--checksum-algorithm", "SHA256", "--if-none-match", "*")
        response = json.loads(result.stdout)
        version = response.get("VersionId")
        if not isinstance(version, str) or not version or version == "null":
            raise GateError(f"S3 did not return a concrete VersionId for {item['key']}")
        entry = {**item, "uri": f"s3://{BUCKET}/{item['key']}", "versionId": version,
                 "putStatus": "SUCCEEDED", "readbackStatus": "PENDING"}
        entries.append(entry)
        atomic_json(receipt, {"status": "READBACK_PENDING_OR_INCOMPLETE", "account": ACCOUNT,
                              "region": REGION, "bucket": BUCKET, "runId": RUN_ID, "profile": profile,
                              "objects": entries})
        temp_fd, temp_name = tempfile.mkstemp(prefix="scholarchain-readback-")
        os.close(temp_fd)
        temp = Path(temp_name)
        try:
            readback = aws(profile, "s3api", "get-object", "--bucket", BUCKET, "--key", item["key"], "--version-id", version, "--expected-bucket-owner", ACCOUNT, str(temp))
            response_get = json.loads(readback.stdout)
            actual_sha, actual_size = sha256(temp)
            if response_get.get("VersionId") != version or actual_sha != item["sha256"] or actual_size != item["bytes"]:
                raise GateError(f"full-byte/version readback mismatch for {item['key']}")
            entry.update({"readbackSha256": actual_sha, "readbackBytes": actual_size,
                          "readbackStatus": "PASS"})
            atomic_json(receipt, {"status": "READBACK_PENDING_OR_INCOMPLETE", "account": ACCOUNT,
                                  "region": REGION, "bucket": BUCKET, "runId": RUN_ID, "profile": profile,
                                  "objects": entries})
        finally:
            temp.unlink(missing_ok=True)
    atomic_json(receipt, {"status": "COMPLETE_FULL_BYTE_READBACK", "account": ACCOUNT,
                          "region": REGION, "bucket": BUCKET, "runId": RUN_ID, "profile": profile,
                          "objects": entries})
    return json.loads(receipt.read_text(encoding="utf-8"))


def check_lifecycle(document: dict, prefixes: list[str]) -> None:
    for rule in document.get("Rules", []):
        if not isinstance(rule, dict) or rule.get("Status") != "Enabled":
            continue
        filt = rule.get("Filter", {})
        if not isinstance(filt, dict) or set(filt) - {"Prefix", "Tag", "ObjectSizeGreaterThan", "ObjectSizeLessThan", "And"}:
            raise GateError("unknown lifecycle filter; cannot prove immutable prefix retention")
        if "And" in filt:
            inner = filt["And"]
            if not isinstance(inner, dict) or set(inner) - {"Prefix", "Tags", "ObjectSizeGreaterThan", "ObjectSizeLessThan"}:
                raise GateError("unknown lifecycle And filter; cannot prove immutable prefix retention")
            prefix = inner.get("Prefix", "")
        else:
            prefix = filt.get("Prefix", "")
        if not isinstance(prefix, str):
            raise GateError("unknown lifecycle filter; cannot prove immutable prefix retention")
        if any(prefix == "" or prefix.startswith(target) or target.startswith(prefix) for target in prefixes):
            if any(key in rule for key in ("Expiration", "NoncurrentVersionExpiration", "Transitions", "NoncurrentVersionTransitions", "AbortIncompleteMultipartUpload")):
                raise GateError(f"enabled lifecycle action may affect frozen prefixes: {rule.get('ID', '<unnamed>')}")


def verify_complete_receipt(data: dict, receipt_path: Path, expected_sha: str) -> None:
    raw = receipt_path.read_bytes()
    if not SHA.fullmatch(expected_sha) or hashlib.sha256(raw).hexdigest() != expected_sha:
        raise GateError("readback receipt bytes do not match the separately approved receipt SHA-256")
    receipt = json.loads(raw)
    if (receipt.get("status") != "COMPLETE_FULL_BYTE_READBACK" or receipt.get("account") != ACCOUNT
            or receipt.get("region") != REGION or receipt.get("bucket") != BUCKET
            or receipt.get("runId") != RUN_ID or receipt.get("profile") != "scholarchain-readiness"):
        raise GateError("receipt is not a complete matching Ohio full-byte publication receipt")
    expected = {(x["key"], x["sha256"], x["bytes"], x.get("versionId")) for x in data["objects"]}
    actual = set()
    for item in receipt.get("objects", []):
        if item.get("readbackStatus") != "PASS" or item.get("readbackSha256") != item.get("sha256") or item.get("readbackBytes") != item.get("bytes"):
            raise GateError("receipt contains an object without successful exact full-byte readback")
        actual.add((item.get("key"), item.get("sha256"), item.get("bytes"), item.get("versionId")))
    if actual != expected or len(actual) != len(data["objects"]):
        raise GateError("receipt object/version closure differs from final allowlist")


def verify_executor_identity(profile: str, allowed_role_arn: str) -> dict:
    ident = json.loads(aws(profile, "sts", "get-caller-identity", "--output", "json", timeout=20).stdout)
    expected_name = allowed_role_arn.rsplit("/", 1)[-1]
    expected_prefix = f"arn:aws:sts::{ACCOUNT}:assumed-role/{expected_name}/"
    if ident.get("Account") != ACCOUNT or not isinstance(ident.get("Arn"), str) or not ident["Arn"].startswith(expected_prefix):
        raise GateError("active profile caller is not the exact approved account-bound execution role")
    return {"account": ident["Account"], "assumedRoleArn": ident["Arn"]}


def verify_effective_freeze(data: dict, policy_sha: str, profile: str) -> dict:
    versioning = json.loads(aws(profile, "s3api", "get-bucket-versioning", "--bucket", BUCKET, "--expected-bucket-owner", ACCOUNT).stdout)
    if versioning.get("Status") != "Enabled":
        raise GateError("bucket versioning readback is not Enabled")
    remote = json.loads(aws(profile, "s3api", "get-bucket-policy", "--bucket", BUCKET, "--expected-bucket-owner", ACCOUNT).stdout)["Policy"]
    parsed = json.loads(remote)
    validate_freeze_policy(parsed, data)
    canonical_hash = hashlib.sha256((json.dumps(parsed, sort_keys=True, separators=(",", ":")) + "\n").encode()).hexdigest()
    if canonical_hash != policy_sha:
        raise GateError("effective policy hash differs from the approved policy SHA256")
    try:
        lifecycle = json.loads(aws(profile, "s3api", "get-bucket-lifecycle-configuration", "--bucket", BUCKET, "--expected-bucket-owner", ACCOUNT).stdout)
    except subprocess.CalledProcessError as exc:
        if "NoSuchLifecycleConfiguration" in (exc.stderr or ""):
            lifecycle = {"Rules": []}
        else:
            raise
    check_lifecycle(lifecycle, [RUNTIME, INPUT])
    return {"versioning": versioning, "policySha256": canonical_hash, "lifecycle": lifecycle, "status": "PASS"}


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--manifest", type=Path, required=True)
    parser.add_argument("--root", type=Path, default=Path.cwd())
    parser.add_argument("--profile", default="scholarchain-readiness")
    parser.add_argument("--receipt", type=Path)
    parser.add_argument("--receipt-sha256")
    parser.add_argument("--policy-output", type=Path)
    parser.add_argument("--execute", action="store_true")
    parser.add_argument("--human-approved", action="store_true")
    parser.add_argument("--publish", action="store_true")
    parser.add_argument("--install-freeze", action="store_true")
    parser.add_argument("--verify-freeze", action="store_true")
    parser.add_argument("--approved-policy-sha256")
    parser.add_argument("--verify-publication", action="store_true")
    parser.add_argument("--approved-publication-sha256")
    parser.add_argument("--runtime-manifest-sha256")
    parser.add_argument("--bundle-sha256")
    args = parser.parse_args()
    try:
        data, raw = canonical_manifest(args.manifest)
        if args.profile != data["profile"]:
            raise GateError("--profile differs from the exact profile bound in the manifest")
        verify_local_files(data, args.root)
        policy = freeze_policy(data)
        policy_bytes = (json.dumps(policy, sort_keys=True, separators=(",", ":")) + "\n").encode()
        policy_hash = hashlib.sha256(policy_bytes).hexdigest()
        if args.policy_output:
            args.policy_output.parent.mkdir(parents=True, exist_ok=True)
            args.policy_output.write_bytes(policy_bytes)
        if args.publish or args.install_freeze or args.verify_freeze or args.verify_publication:
            require_execution(args)
            result_identity = verify_executor_identity(args.profile, data["principals"]["executionArn"])
        else:
            result_identity = None
        if args.publish:
            if not args.receipt:
                raise GateError("--publish requires a durable --receipt path")
            result = publish(data, args.root, args.receipt, args.profile)
        else:
            result = plan(data, raw, args.root, args.profile)
        if args.install_freeze:
            if args.approved_policy_sha256 != policy_hash:
                raise GateError("--install-freeze requires exact approved --approved-policy-sha256")
            roles = {item["role"] for item in data["objects"]}
            if REQUIRED_FINAL_ROLES - roles:
                raise GateError(f"freeze requires final complete publication closure; missing roles: {sorted(REQUIRED_FINAL_ROLES - roles)}")
            if not args.receipt or not args.receipt_sha256:
                raise GateError("freeze install requires an exact full-byte receipt path and approved SHA-256")
            verify_complete_receipt(data, args.receipt, args.receipt_sha256)
            validate_freeze_policy(policy, data)
            with tempfile.NamedTemporaryFile(prefix="scholarchain-policy-", suffix=".json", delete=False) as f:
                f.write(policy_bytes)
                policy_path = Path(f.name)
            try:
                aws(args.profile, "s3api", "put-bucket-policy", "--bucket", BUCKET, "--expected-bucket-owner", ACCOUNT, "--policy", f"file://{policy_path}")
            finally:
                policy_path.unlink(missing_ok=True)
            result["freezeInstallRequested"] = True
        if args.verify_freeze:
            if args.approved_policy_sha256 != policy_hash:
                raise GateError("--verify-freeze requires exact approved --approved-policy-sha256")
            roles = {item["role"] for item in data["objects"]}
            if REQUIRED_FINAL_ROLES - roles:
                raise GateError(f"freeze requires final complete publication closure; missing roles: {sorted(REQUIRED_FINAL_ROLES - roles)}")
            if not args.receipt or not args.receipt_sha256:
                raise GateError("freeze readback requires an exact full-byte receipt path and approved SHA-256")
            verify_complete_receipt(data, args.receipt, args.receipt_sha256)
            result["freezeReadback"] = verify_effective_freeze(data, policy_hash, args.profile)
        if args.verify_publication:
            if not args.approved_publication_sha256:
                raise GateError("--verify-publication requires exact --approved-publication-sha256")
            if not args.receipt or not args.receipt_sha256:
                raise GateError("publication readback requires an exact full-byte receipt path and approved SHA-256")
            verify_complete_receipt(data, args.receipt, args.receipt_sha256)
            from verify_publication import _aws_getter_factory, verify_publication
            os.environ.update({
                "SCHOLARCHAIN_PUBLICATION_PROFILE": args.profile,
                "SCHOLARCHAIN_PUBLICATION_REGION": REGION,
                "SCHOLARCHAIN_PUBLICATION_EXPECTED_BUCKET_OWNER": ACCOUNT,
            })
            expected = {
                "account": ACCOUNT, "expected_bucket_owner": ACCOUNT, "profile": args.profile,
                "region": REGION, "bucket": BUCKET, "runId": RUN_ID,
            }
            by_role = {item["role"]: item for item in data["objects"]}
            for field, role in (("runtime_manifest_uri", "sealed-deployment-manifest"), ("runtime_bootstrap_uri", "bootstrap"), ("bundle_uri", "application-bundle"), ("config_uri", "config")):
                if role not in by_role:
                    raise GateError(f"final publication is missing role {role}")
                expected[field] = by_role[role]["uri"]
            expected["runtime_manifest_sha256"] = by_role["sealed-deployment-manifest"]["sha256"]
            expected["bundle_sha256"] = by_role["application-bundle"]["sha256"]
            result["publicationReadback"] = verify_publication(args.manifest, args.approved_publication_sha256, expected, _aws_getter_factory())
        if result_identity:
            result["verifiedExecutionIdentity"] = result_identity
        print(json.dumps(result, indent=2, sort_keys=True))
        return 0
    except (OSError, GateError, json.JSONDecodeError, subprocess.SubprocessError) as exc:
        print(json.dumps({"status": "BLOCKED", "error": str(exc)}, sort_keys=True))
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
