"""Fail-closed future cancellation gate for the Ohio Phase 6 candidate.

Default invocation is an offline plan. Cleanup and Terraform destruction remain
blocked until exact policy and plan bindings are independently approved.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import shlex
import subprocess
import sys
import time
from typing import Callable, Sequence

ACCOUNT = "001531385091"
PROFILE = "scholarchain-readiness"
REGION = "us-east-2"
RUN_ID = "p6s25-ohio-1112"
PURPOSE = "scholarchain-phase6-validation"
REQUIRED_EVIDENCE = {
    "hdfs-input-manifest.json", "parquet-file-manifest.json", "run-manifest.json",
    "output-manifest.json", "spark-event-log-manifest.json",
}
TERMINAL = {"TERMINATED", "TERMINATED_WITH_ERRORS"}
PHYSICAL_SUFFIXES = {".parquet", ".log", ".out", ".err", ".bin", ".gz", ".snappy"}


class GateError(ValueError):
    pass


def aws_argv(*args: str) -> list[str]:
    """Every AWS command is pinned to the approved identity/region and no pager."""
    return ["aws", "--profile", PROFILE, "--region", REGION, "--no-cli-pager", *args]


def verify_evidence(path: Path, expected_sha256: str, *, bucket: str, prefix: str,
                    cluster_id: str) -> dict:
    if not re.fullmatch(r"[0-9a-fA-F]{64}", expected_sha256):
        raise GateError("evidence closure SHA-256 must be 64 hex characters")
    raw = path.read_bytes()
    if hashlib.sha256(raw).hexdigest() != expected_sha256.lower():
        raise GateError("evidence closure hash mismatch")
    doc = json.loads(raw)
    if (doc.get("mode") != "offline-evidence-closure" or doc.get("evidenceCollected") is not True
            or doc.get("clusterTerminated") is not True or doc.get("clusterState") not in TERMINAL
            or doc.get("bucket") != bucket or doc.get("runPrefix") != prefix
            or doc.get("clusterId") != cluster_id):
        raise GateError("evidence closure identity/scope/state mismatch")
    files = doc.get("files")
    if not isinstance(files, list):
        raise GateError("evidence file records missing")
    if not all(isinstance(row, dict) for row in files):
        raise GateError("invalid evidence file record")
    rel_paths = [str(row.get("path", "")) for row in files]
    if len(set(rel_paths)) != len(rel_paths):
        raise GateError("duplicate evidence file path")
    by_name = {Path(name).name: row for name, row in zip(rel_paths, files)}
    if len(by_name) != len(files):
        raise GateError("duplicate evidence file name")
    if not REQUIRED_EVIDENCE.issubset(by_name) or doc.get("preservesOriginalHdfsManifest") is not True:
        raise GateError("required durable evidence records are incomplete")
    physical = {name for name in by_name if Path(name).suffix.lower() in PHYSICAL_SUFFIXES}
    if not physical:
        raise GateError("physical output/log evidence is required in addition to the five manifests")
    root_raw = Path(str(doc.get("runRoot", "")))
    if not root_raw.is_dir() or root_raw.is_symlink():
        raise GateError("evidence root must be an existing non-symlink directory")
    absolute_root = root_raw.absolute()
    if any(parent.is_symlink() for parent in (absolute_root, *absolute_root.parents)):
        raise GateError("evidence root path contains a symlink")
    root = root_raw.resolve()
    verified: dict[str, Path] = {}
    for rel_text, row in zip(rel_paths, files):
        rel = Path(rel_text)
        if rel.is_absolute() or not rel_text or ".." in rel.parts:
            raise GateError("unsafe evidence path")
        cursor = root
        for part in rel.parts:
            cursor = cursor / part
            if cursor.is_symlink():
                raise GateError("symlinks are forbidden in evidence paths")
        file_path = cursor.resolve()
        if root not in file_path.parents or not file_path.is_file():
            raise GateError(f"evidence file missing/outside root: {rel_text}")
        digest = row.get("sha256")
        if (not isinstance(digest, str) or not re.fullmatch(r"[0-9a-f]{64}", digest)
                or not isinstance(row.get("bytes"), int) or isinstance(row.get("bytes"), bool)):
            raise GateError(f"invalid evidence hash/size record: {rel_text}")
        actual = file_path.read_bytes()
        if len(actual) != row["bytes"] or hashlib.sha256(actual).hexdigest() != digest:
            raise GateError(f"evidence file hash/size mismatch: {rel_text}")
        verified[rel_text.replace("\\", "/")] = file_path
    # Every manifest reference to a local physical artifact must occur at the
    # same normalized relative path in the closure; all rows above are rehashed.
    for name in REQUIRED_EVIDENCE:
        data = json.loads((root / by_name[name]["path"]).read_text(encoding="utf-8"))
        for ref in _physical_references(data):
            if Path(ref).as_posix() not in verified:
                raise GateError(f"manifest physical referent missing from closure: {ref}")
    return doc


def _physical_references(value: object):
    if isinstance(value, dict):
        for child in value.values():
            yield from _physical_references(child)
    elif isinstance(value, list):
        for child in value:
            yield from _physical_references(child)
    elif isinstance(value, str):
        path = value.removeprefix("file://")
        if Path(path).suffix.lower() in PHYSICAL_SUFFIXES:
            yield path.replace("\\", "/").lstrip("./")


def _json(result: subprocess.CompletedProcess[str]) -> dict:
    if result.returncode != 0:
        raise GateError(f"AWS read failed ({result.returncode}): {result.stderr[-1000:]}")
    try:
        return json.loads(result.stdout)
    except (TypeError, json.JSONDecodeError) as exc:
        raise GateError("AWS returned invalid JSON") from exc


def _tags(rows: list[dict]) -> dict[str, str]:
    return {str(x.get("Key")): str(x.get("Value")) for x in rows if isinstance(x, dict)}


def validate_version_delete_batch(inventory: dict, batch: dict, *, bucket: str,
                                  evidence_sha256: str, freeze_policy_sha256: str) -> dict:
    """Validate a future DeleteObjects batch against listed versions and bound hashes."""
    prefix = f"runs/{RUN_ID}/"
    if (inventory.get("Name") != bucket or batch.get("bucket") != bucket
            or inventory.get("Prefix") != prefix or batch.get("prefix") != prefix
            or batch.get("evidenceClosureSha256") != evidence_sha256
            or batch.get("freezePolicySha256") != freeze_policy_sha256):
        raise GateError("version deletion manifest bucket/prefix/evidence/policy binding mismatch")
    listed = set()
    for collection in ("Versions", "DeleteMarkers"):
        for item in inventory.get(collection, []):
            key, version = item.get("Key"), item.get("VersionId")
            if isinstance(key, str) and key.startswith(prefix) and isinstance(version, str) and version:
                listed.add((key, version))
    objects = batch.get("objects")
    if not isinstance(objects, list) or not objects:
        raise GateError("version deletion batch must contain reviewed listed versions")
    selected = []
    for item in objects:
        key, version = item.get("Key"), item.get("VersionId")
        if not isinstance(key, str) or not key.startswith(prefix) or not isinstance(version, str) or not version:
            raise GateError("version deletion batch contains an invalid/out-of-prefix key or version")
        if (key, version) not in listed:
            raise GateError("version deletion batch contains a version not present in scoped inventory")
        selected.append({"Key": key, "VersionId": version})
    if len({(x["Key"], x["VersionId"]) for x in selected}) != len(selected):
        raise GateError("duplicate version/delete-marker selection")
    return {"Objects": selected, "Quiet": True}


def validate_multipart_abort(inventory: dict, batch: dict, *, bucket: str,
                             evidence_sha256: str, freeze_policy_sha256: str) -> tuple[str, str]:
    prefix = f"runs/{RUN_ID}/"
    if (inventory.get("Bucket") != bucket or inventory.get("Prefix") != prefix
            or batch.get("bucket") != bucket or batch.get("prefix") != prefix
            or batch.get("evidenceClosureSha256") != evidence_sha256
            or batch.get("freezePolicySha256") != freeze_policy_sha256):
        raise GateError("multipart abort manifest bucket/prefix/evidence/policy binding mismatch")
    key, upload_id = batch.get("key"), batch.get("uploadId")
    listed = {(x.get("Key"), x.get("UploadId")) for x in inventory.get("Uploads", [])}
    if not isinstance(key, str) or not key.startswith(prefix) or not isinstance(upload_id, str) or not upload_id:
        raise GateError("multipart abort selection is outside prefix or missing UploadId")
    if (key, upload_id) not in listed:
        raise GateError("multipart abort selection is not present in scoped inventory")
    return key, upload_id


def verify_cluster_scope(cluster_id: str, runner: Callable = subprocess.run) -> dict:
    if not re.fullmatch(r"j-[A-Za-z0-9]+", cluster_id):
        raise GateError("invalid exact EMR cluster id")
    ident = _json(runner(aws_argv("sts", "get-caller-identity", "--output", "json"), capture_output=True, text=True, timeout=20))
    if ident.get("Account") != ACCOUNT:
        raise GateError("STS account mismatch")
    cluster = _json(runner(aws_argv("emr", "describe-cluster", "--cluster-id", cluster_id, "--output", "json"), capture_output=True, text=True, timeout=20)).get("Cluster", {})
    tags = _tags(cluster.get("Tags", []))
    if cluster.get("Id") != cluster_id or tags.get("RunId") != RUN_ID or tags.get("Purpose") != PURPOSE:
        raise GateError("cluster id/RunId/Purpose ownership mismatch")
    return cluster


def verify_bucket_scope(bucket: str, runner: Callable = subprocess.run) -> str:
    if not re.fullmatch(r"[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]", bucket):
        raise GateError("invalid exact generated bucket name")
    owner = ["--expected-bucket-owner", ACCOUNT]
    bucket_doc = _json(runner(aws_argv("s3api", "get-bucket-tagging", "--bucket", bucket, *owner, "--output", "json"), capture_output=True, text=True, timeout=20))
    btags = _tags(bucket_doc.get("TagSet", []))
    if btags.get("RunId") != RUN_ID or btags.get("Purpose") != PURPOSE:
        raise GateError("bucket RunId/Purpose ownership mismatch")
    location = _json(runner(aws_argv("s3api", "get-bucket-location", "--bucket", bucket, *owner, "--output", "json"), capture_output=True, text=True, timeout=20))
    if location.get("LocationConstraint") != REGION:
        raise GateError("bucket is not in the approved region")
    return bucket


def cancel_and_wait(cluster_id: str, *, runner: Callable = subprocess.run,
                    clock: Callable[[], float] = time.monotonic,
                    sleeper: Callable[[float], None] = time.sleep,
                    timeout_seconds: int = 900) -> str:
    """Request termination then wait for actual terminal state; TERMINATING is live."""
    record = {"terminationRequest": "not-attempted", "observedState": None, "pollCount": 0,
              "outcome": "failed", "errors": []}
    try:
        requested = runner(aws_argv("emr", "terminate-clusters", "--cluster-ids", cluster_id),
                           check=False, capture_output=True, text=True, timeout=30)
        record["terminationRequest"] = "succeeded" if requested.returncode == 0 else "failed"
        record["terminationReturnCode"] = requested.returncode
        if requested.stdout:
            record["terminationStdout"] = requested.stdout[-1000:]
        if requested.stderr:
            record["terminationStderr"] = requested.stderr[-1000:]
        if requested.returncode != 0:
            record["errors"].append("termination request failed")
            raise GateError(json.dumps(record, sort_keys=True))
        deadline = clock() + timeout_seconds
        while clock() < deadline:
            result = runner(aws_argv("emr", "describe-cluster", "--cluster-id", cluster_id, "--output", "json"),
                            check=False, capture_output=True, text=True, timeout=30)
            record["pollCount"] += 1
            if result.returncode != 0:
                record["errors"].append({"returnCode": result.returncode, "stderr": result.stderr[-1000:]})
                raise GateError(json.dumps(record, sort_keys=True))
            state = json.loads(result.stdout)["Cluster"]["Status"]["State"]
            record["observedState"] = state
            if state in TERMINAL:
                record["outcome"] = "terminal" if state == "TERMINATED" else "terminal-with-errors"
                return record
            sleeper(min(15, max(0, deadline - clock())))
        record["outcome"] = "timed-out-still-running"
        record["errors"].append("cluster did not reach terminal state before timeout")
        raise TimeoutError(json.dumps(record, sort_keys=True))
    except subprocess.TimeoutExpired as exc:
        record["errors"].append({"type": "TimeoutExpired", "command": exc.cmd})
        raise TimeoutError(json.dumps(record, sort_keys=True)) from exc


def main(argv: Sequence[str] | None = None) -> int:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--cluster-id", required=True)
    p.add_argument("--bucket", required=True, help="exact generated bucket from approved foundation outputs")
    p.add_argument("--evidence", type=Path)
    p.add_argument("--evidence-sha256")
    p.add_argument("--execute", action="store_true")
    p.add_argument("--human-approved", action="store_true")
    p.add_argument("--cleanup", action="store_true")
    a = p.parse_args(argv)
    bucket = a.bucket
    def cmd(*parts: str) -> list[str]:
        return aws_argv(*parts)
    prefix = f"runs/{RUN_ID}/"
    plan = {"mode": "offline-plan", "account": ACCOUNT, "profile": PROFILE, "region": REGION,
            "clusterId": a.cluster_id, "runId": RUN_ID, "purpose": PURPOSE,
            "bucket": bucket, "requiredPrefix": prefix,
            "awsInvocation": "aws --profile scholarchain-readiness --region us-east-2 --no-cli-pager ...",
            "cleanup": {"status": "BLOCKED_UNTIL_BINDINGS_APPROVED", "requires": ["actual account-owned bucket", "exact evidence closure SHA-256", "reviewed freeze-policy SHA-256 and thaw procedure", "versioned-object/delete-marker/UploadId selection manifest scoped to the exact prefix", "retained residual inventory and proof of approved cleanup scope"],
                "readOnlyCommands": [
                    cmd("s3api", "get-bucket-versioning", "--bucket", bucket, "--expected-bucket-owner", ACCOUNT),
                    cmd("s3api", "get-bucket-policy", "--bucket", bucket, "--expected-bucket-owner", ACCOUNT),
                    cmd("s3api", "get-bucket-lifecycle-configuration", "--bucket", bucket, "--expected-bucket-owner", ACCOUNT),
                    cmd("s3api", "list-object-versions", "--bucket", bucket, "--prefix", prefix, "--expected-bucket-owner", ACCOUNT),
                    cmd("s3api", "list-multipart-uploads", "--bucket", bucket, "--prefix", prefix, "--expected-bucket-owner", ACCOUNT),
                    cmd("ec2", "describe-volumes", "--filters", f"Name=tag:RunId,Values={RUN_ID}"),
                    cmd("ec2", "describe-network-interfaces", "--filters", f"Name=tag:RunId,Values={RUN_ID}")],
                "futureScopedDeletionTemplate": {"delete-versions": cmd("s3api", "delete-objects", "--bucket", bucket, "--expected-bucket-owner", ACCOUNT, "--delete", "file://<reviewed-prefix-bound-delete-versions-manifest.json>"),
                    "abort-multipart": cmd("s3api", "abort-multipart-upload", "--bucket", bucket, "--key", "<key-under-exact-prefix>", "--upload-id", "<listed-upload-id>", "--expected-bucket-owner", ACCOUNT)},
                "scopeChecks": [f"every key begins exactly {prefix}", "version/delete-marker VersionId and multipart UploadId must be selected from the reviewed inventory", "manifest bound to evidence SHA-256 and approved freeze-policy SHA-256", "delete batch must contain no keys outside exact prefix"],
                "actualDeletion": "blocked: policy hash/procedure and concrete version/upload inventory are unbound; no delete or thaw is issued"},
            "terraform": {"status": "BLOCKED", "requiredPlanSha256": "<human-reviewed exact candidate-only destroy plan SHA-256>",
                "planningCommand": ["terraform", "-chdir=infra/terraform/phase6-ohio-candidate-20261112", "plan", "-destroy", "-out=<candidate-destroy.tfplan>", "<separately-approved exact candidate inputs>"],
                "applyCommand": ["terraform", "-chdir=infra/terraform/phase6-ohio-candidate-20261112", "apply", "<candidate-destroy.tfplan>"],
                "scope": "separately authorized plan only; checksum and parsed resource set must match only candidate-owned resources before apply; saved-plan apply has no -destroy option; no Terraform invocation is made"}}
    if not a.execute:
        print(json.dumps(plan, indent=2, sort_keys=True))
        return 0
    if not a.human_approved or os.environ.get("SCHOLARCHAIN_HUMAN_APPROVED") != "YES":
        raise GateError("execution requires --human-approved and SCHOLARCHAIN_HUMAN_APPROVED=YES")
    if a.cleanup:
        if not a.evidence or not a.evidence_sha256:
            raise GateError("cleanup requires evidence closure and its exact SHA-256")
        verify_evidence(a.evidence, a.evidence_sha256, bucket=a.bucket,
                        prefix=f"runs/{RUN_ID}", cluster_id=a.cluster_id)
        verify_cluster_scope(a.cluster_id)
        verify_bucket_scope(a.bucket)
        raise GateError("cleanup execution blocked: versioned object semantics and exact freeze-policy thaw plan are unbound")
    verify_cluster_scope(a.cluster_id)
    record = cancel_and_wait(a.cluster_id)
    print(json.dumps({"mode": "cancel", "clusterId": a.cluster_id, **record}, sort_keys=True))
    return 1 if record["outcome"] == "terminal-with-errors" else 0


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except GateError as exc:
        print(f"BLOCKED: {exc}", file=sys.stderr)
        raise SystemExit(2)
