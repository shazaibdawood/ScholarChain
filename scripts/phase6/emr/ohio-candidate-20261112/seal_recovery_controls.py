#!/usr/bin/env python3
"""Bounded, fail-closed recovery for the three malformed Phase 6 seal versions.

This entrypoint is inert unless all future execution gates are independently
approved. It never retries a failed conditional write and never deletes data.
The AWS adapter is deliberately isolated so the test owner can inject an
offline fake client without invoking a real AWS process.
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
import sys
import tempfile
import time
from typing import Any, Mapping, Protocol

sys.dont_write_bytecode = True

ACCOUNT = "001531385091"
REGION = "us-east-2"
PROFILE = "scholarchain-readiness"
BUCKET = "scholarchain-p6-ohio-p6s25-ohio-1112-20261113005802859200000001"
RUN_ID = "p6s25-ohio-1112"
PREFIX = f"runs/{RUN_ID}/"
RUNTIME = PREFIX + "runtime/"
MAX_SEAL_BYTES = 1_048_576
EXPECTED_BASE = "e1f201b1115178983deac5f299bb116246d12948"
EXPECTED_PARENT = "2ace57535f179de128d4235fa33234dd072ceff9"
INCIDENT_ROOT = Path(r"C:\s6p3").resolve()
COMMIT_MANIFEST_REL = "docs/agent-runs/phase-06/seal-recovery-20261113/commit-manifest.json"
FIXED_COMMIT_PAYLOAD_PATHS = frozenset({
    "docs/agent-runs/phase-06/seal-recovery-20261113/focused-test-report.json",
    "docs/agent-runs/phase-06/seal-recovery-20261113/post-stage-helper-pins.json",
    "docs/agent-runs/phase-06/seal-recovery-20261113/recovery-binding.json",
    "docs/agent-runs/phase-06/seal-recovery-20261113/recovery-procedure.md",
    "docs/agent-runs/phase-06/seal-recovery-20261113/requirements-and-evidence.md",
    "scripts/phase6/emr/ohio-candidate-20261112/seal_recovery_controls.py",
    "scripts/phase6/emr/ohio-candidate-20261112/seal_recovery_guard.py",
    "tests/phase6/test_seal_recovery_control_gates.py",
    "tests/phase6/test_seal_recovery_controls.py",
    "tests/phase6/test_seal_recovery_guard.py",
    "tests/phase6/test_seal_recovery_verifier_integration.py",
})
AWS = Path(r"C:\Users\shaza\AppData\Local\Programs\Amazon\AWSCLIV2\aws.exe")
AWS_SHA256 = "a7396ba231e73fa9f3126486154301d15a1128780bc8cf27a7823658279a5b8d"
RECOVERY_BINDING_SHA256 = "1f95cf7076de8dcf5b0ecafef25befc89aaf87a619a0795a9d588ac541662004"
POST_STAGE_HELPER_PINS_SHA256 = "108c677861bb1371fcd007b699331ce40c7f91b06292e5d142c3c12d5e4d33b9"
EXECUTION_ROLE_ARN = "arn:aws:iam::001531385091:role/managed/AccountFullAccessRole"
GUARD_NAME = "seal_recovery_guard"

KEYS = (
    "runs/p6s25-ohio-1112/runtime/phase6-stage-manifest.json",
    "runs/p6s25-ohio-1112/runtime/runtime-closure-manifest.json",
    "runs/p6s25-ohio-1112/runtime/phase6-deployment-manifest.json",
)
BAD = {
    KEYS[0]: ("2.Jyl2ghRj.BGU2WS7WfcwbA4_HPe7tz", 18228, "1db35820bc0fd3d7d0a38f530bf0ea0b4df3a81547776c44faa001d161d1a0f3"),
    KEYS[1]: ("RNddEoyE3tfbf12yIkTfcuW_xcquVb5F", 2182, "80b95e33cd8230236552216e85f24a763e8cf12a427be7355c69167051f31962"),
    KEYS[2]: ("z3UJkPMtUtXwz0eNQzxXE5HuchrAUAZh", 5321, "588d582d61e5544fb401e1ccac351a6c1ed6c5132a4f93740749e84701a3b887"),
}


class RecoveryError(RuntimeError):
    """A gate failed; execution must stop without retry or cleanup."""


class S3Client(Protocol):
    def list_versions(self, prefix: str, key_marker: str | None = None,
                      version_marker: str | None = None) -> Mapping[str, Any]: ...
    def head(self, key: str) -> Mapping[str, Any]: ...
    def get_version(self, key: str, version_id: str) -> bytes: ...
    def put_if_match(self, key: str, body: bytes, etag: str, checksum_sha256: str) -> Mapping[str, Any]: ...
    def verify_identity(self) -> Mapping[str, Any]: ...
    def verify_bucket_controls(self, expected_freeze_sha256: str | None = None) -> Mapping[str, Any]: ...


def _write_no_replace(path: Path, value: Mapping[str, Any]) -> None:
    if path.exists() or path.is_symlink():
        raise RecoveryError(f"refusing to overwrite existing evidence file: {path}")
    atomic_receipt(path, value)


def _safe_relative(raw: object, label: str) -> tuple[str, ...]:
    if not isinstance(raw, str) or not raw or "\\" in raw or raw.startswith("/"):
        raise RecoveryError(f"{label} must be a safe POSIX relative path")
    parts = tuple(raw.split("/"))
    if any(part in ("", ".", "..") for part in parts):
        raise RecoveryError(f"{label} contains an unsafe path segment")
    return parts


def prepare_work_root(repository: Path, work_root: Path, binding: Mapping[str, Any]) -> dict[str, Any]:
    """Create a fresh bounded operation bundle and copy only the 45 hash-pinned static payloads."""
    root = work_root.resolve()
    committed_source_root = repository.resolve()
    source_root = INCIDENT_ROOT
    if root.exists() or work_root.is_symlink() or root == INCIDENT_ROOT or root.is_relative_to(INCIDENT_ROOT):
        raise RecoveryError("operation bundle root must be new and outside preserved C:\\s6p3")
    if root == committed_source_root or root.is_relative_to(committed_source_root) or committed_source_root.is_relative_to(root):
        raise RecoveryError("operation bundle and committed source checkout must be disjoint")
    index_binding = binding.get("inputFiles", {}).get("objectIndex")
    if not isinstance(index_binding, dict):
        raise RecoveryError("hash-pinned 45-object static index is missing")
    index_raw = Path(index_binding["path"]).read_bytes()
    if len(index_raw) != index_binding.get("bytes") or digest(index_raw) != index_binding.get("sha256"):
        raise RecoveryError("object index differs from its exact source-controlled recovery binding")
    index = strict_json_bytes(index_raw, index_binding["path"])
    principals = index.get("principals") if isinstance(index, dict) else None
    if not isinstance(principals, dict) or principals.get("executionArn") != EXECUTION_ROLE_ARN:
        raise RecoveryError("hash-pinned publication proposal does not bind the exact approved execution role ARN")
    proposal_binding = binding.get("inputFiles", {}).get("originalProposal")
    if not isinstance(proposal_binding, dict):
        raise RecoveryError("hash-pinned original proposal is missing")
    proposal_raw = Path(proposal_binding["path"]).read_bytes()
    if len(proposal_raw) != proposal_binding.get("bytes") or digest(proposal_raw) != proposal_binding.get("sha256"):
        raise RecoveryError("original publication proposal differs from its exact source binding")
    proposal = strict_json_bytes(proposal_raw, proposal_binding["path"])
    proposal_principals = proposal.get("principals") if isinstance(proposal, dict) else None
    if not isinstance(proposal_principals, dict) or proposal_principals.get("executionArn") != EXECUTION_ROLE_ARN or principals != proposal_principals:
        raise RecoveryError("object index principals do not exactly match the original hash-pinned proposal")
    static = index.get("objects") if isinstance(index, dict) else None
    if not isinstance(static, list) or len(static) != 45:
        raise RecoveryError("operation bundle requires exactly 45 approved static object rows")
    receipts = [_read_bound_receipt(binding, "w1Receipt"), _read_bound_receipt(binding, "w2Receipt")]
    receipt_rows = {row.get("key"): row for receipt in receipts for row in receipt.get("objects", []) if isinstance(row, dict)}
    if len(receipt_rows) != 45:
        raise RecoveryError("hash-pinned W1/W2 receipts must contain exactly 45 static object rows")
    for row in static:
        actual = receipt_rows.get(row.get("key"))
        if not isinstance(actual, dict) or any(actual.get(field) != row.get(field) for field in ("key", "sha256", "bytes")):
            raise RecoveryError(f"static index differs from the original W1/W2 receipts: {row.get('key')}")
    root.mkdir(parents=True, exist_ok=False)
    copied: list[dict[str, Any]] = []
    total = 0
    for row in static:
        if not isinstance(row, dict):
            raise RecoveryError("static object index contains a malformed row")
        parts = _safe_relative(row.get("localPath"), "static localPath")
        source = source_root.joinpath(*parts)
        resolved = source.resolve()
        if source.is_symlink() or source_root not in resolved.parents or not resolved.is_file():
            raise RecoveryError(f"static source is missing or unsafe: {row['localPath']}")
        destination = root.joinpath(*parts)
        destination.parent.mkdir(parents=True, exist_ok=True)
        digest_value = hashlib.sha256()
        size = 0
        try:
            with source.open("rb") as reader, destination.open("xb") as writer:
                while block := reader.read(1024 * 1024):
                    size += len(block)
                    if size > row.get("bytes", -1):
                        raise RecoveryError(f"static source grew beyond its bound: {row['localPath']}")
                    digest_value.update(block)
                    writer.write(block)
                writer.flush()
                os.fsync(writer.fileno())
        except OSError as exc:
            raise RecoveryError(f"cannot materialize static bundle object {row['localPath']}: {exc}") from exc
        if size != row.get("bytes") or digest_value.hexdigest() != row.get("sha256"):
            raise RecoveryError(f"static source/copy differs from exact approved size/SHA-256: {row['localPath']}")
        total += size
        if total > 2 * 1024 * 1024 * 1024:
            raise RecoveryError("static bundle copy exceeded the reviewed 2 GiB total bound")
        copied.append({"localPath": row["localPath"], "bytes": size, "sha256": digest_value.hexdigest()})
    code_rows = [row for row in static if row.get("role") == "code-file"]
    if len(code_rows) != 6 or sum(row.get("bytes", 0) for row in code_rows) != 113955:
        raise RecoveryError("the local code-root bundle requires the exact six-file/113955-byte closure")
    code_root = root / "runtime" / "code"
    code_digest = hashlib.sha256()
    code_total = 0
    for row in sorted(code_rows, key=lambda item: item.get("sourcePath", "")):
        relative = _safe_relative(row.get("sourcePath"), "codeRoot sourcePath")
        src = root.joinpath(*_safe_relative(row.get("localPath"), "code-file localPath"))
        dest = code_root.joinpath(*relative)
        payload = src.read_bytes()
        if len(payload) != row["bytes"] or digest(payload) != row["sha256"]:
            raise RecoveryError(f"copied code input changed before codeRoot materialization: {row['key']}")
        dest.parent.mkdir(parents=True, exist_ok=True)
        with dest.open("xb") as stream:
            stream.write(payload)
            stream.flush()
            os.fsync(stream.fileno())
        code_digest.update(row["sourcePath"].encode("utf-8"))
        code_digest.update(b"\0")
        code_digest.update(payload)
        code_total += len(payload)
    if code_digest.hexdigest() != "5bf64bdccb048f6aa15603051111111eb2825afcc3309b537f9d6d814e28e07a" or code_total != 113955:
        raise RecoveryError("materialized local runtime/code tree differs from the approved directory attestation")
    (root / "evidence").mkdir()
    (root / "publication").mkdir()
    return {"root": str(root), "staticObjectCount": len(copied), "staticBytes": total,
            "staticSourceRoot": str(source_root),
            "w1ReceiptSha256": binding["inputFiles"]["w1Receipt"]["sha256"],
            "w2ReceiptSha256": binding["inputFiles"]["w2Receipt"]["sha256"],
            "runtimeCodeRoot": {"path": str(code_root), "fileCount": len(code_rows),
                                "totalBytes": code_total, "sha256": code_digest.hexdigest()},
            "objects": copied, "status": "STATIC_45_COPIED_AND_HASH_VERIFIED"}


def digest(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def strict_json_bytes(raw: bytes, label: str) -> Any:
    def pairs(items: list[tuple[str, Any]]) -> dict[str, Any]:
        out: dict[str, Any] = {}
        for key, value in items:
            if key in out:
                raise RecoveryError(f"duplicate JSON field {key!r} in {label}")
            out[key] = value
        return out
    try:
        return json.loads(raw.decode("utf-8", errors="strict"), object_pairs_hook=pairs,
                          parse_constant=lambda x: (_ for _ in ()).throw(RecoveryError(f"invalid numeric constant {x}")))
    except (OSError, UnicodeError, json.JSONDecodeError) as exc:
        raise RecoveryError(f"cannot parse strict JSON {label}: {exc}") from exc


def strict_json(path: Path) -> Any:
    try:
        return strict_json_bytes(path.read_bytes(), str(path))
    except OSError as exc:
        raise RecoveryError(f"cannot read strict JSON {path}: {exc}") from exc


def atomic_receipt(path: Path, value: Mapping[str, Any]) -> None:
    """Durably replace the journal before any subsequent remote read."""
    path.parent.mkdir(parents=True, exist_ok=True)
    raw = (json.dumps(value, ensure_ascii=True, allow_nan=False, sort_keys=True, indent=2) + "\n").encode()
    fd, name = tempfile.mkstemp(prefix=path.name + ".", suffix=".pending", dir=path.parent)
    try:
        with os.fdopen(fd, "wb") as stream:
            stream.write(raw)
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(name, path)
        # Flush the containing directory where supported.
        try:
            dfd = os.open(path.parent, os.O_RDONLY)
            try:
                os.fsync(dfd)
            finally:
                os.close(dfd)
        except OSError:
            pass
    finally:
        try:
            os.unlink(name)
        except FileNotFoundError:
            pass


def assert_identity(binding: Mapping[str, Any]) -> None:
    expected = {"account": ACCOUNT, "profile": PROFILE, "region": REGION,
                "bucket": BUCKET, "runId": RUN_ID,
                "runtimePrefix": f"s3://{BUCKET}/{RUNTIME}"}
    identity = binding.get("identity")
    if not isinstance(identity, dict) or any(identity.get(k) != v for k, v in expected.items()):
        raise RecoveryError("recovery binding identity does not exactly match the fixed Ohio scope")
    source = binding.get("source")
    if not isinstance(source, dict) or source.get("commit") != EXPECTED_BASE or source.get("parent") != EXPECTED_PARENT:
        raise RecoveryError("source binding is not the reviewed clean Phase 6 base")
    if source.get("cleanStatus") != "verified-clean-including-ignored" or source.get("executionFromUncommittedPatchAllowed") is not False or source.get("futureRecoveryCommitRequired") is not True:
        raise RecoveryError("source cleanliness and future preparatory-commit gates differ from the approved binding")
    if source.get("closureReceiptSha256") != "e97cc2b03354898e5ca2f1170cfa64758c5b339433a2cb5c25e0a3379e7a5878" or source.get("toolchainBindingsSha256") != "b24696788b95785c324ecc689936330d23594987a7de075a1de5254986196050":
        raise RecoveryError("source closure/toolchain evidence differs from the approved binding")
    if binding.get("status") != "REVIEW_ONLY" or binding.get("schemaVersion") != 1:
        raise RecoveryError("recovery binding is not the exact review-only schema version")
    approved = binding.get("approvedPackage")
    if not isinstance(approved, dict) or approved.get("proposalSha256") != "4407d06a415e5adc3892f87727d20c1a7dacff19d3f02742069318b2b915c9d3" or approved.get("objectIndexSha256") != "d5f8819f61502b957e592c846b523e8bc2ab285b38a0ab53a1f0ede571359ad5" or approved.get("freezePolicySha256") != "dd5314ddc99eb43277a4deb627a005c57da497d2d734d5addbb3d08354fff693":
        raise RecoveryError("approved publication package or freeze-policy binding differs")
    concurrency = binding.get("concurrency")
    if not isinstance(concurrency, dict) or concurrency.get("expectedInitialVersionCount") != 48 or concurrency.get("expectedFinalVersionCount") != 51 or concurrency.get("keyCount") != 48 or concurrency.get("maximumListedVersions") != 64 or concurrency.get("maximumListPages") != 4 or concurrency.get("exclusiveOperatorWindowRequired") is not True or concurrency.get("conditionIsETagNotVersionIdCAS") is not True:
        raise RecoveryError("conditional-write and bounded complete-ledger contract differs")
    ledger = binding.get("initialLedger")
    if not isinstance(ledger, dict) or ledger.get("expectedObjectCount") != 48 or ledger.get("staticObjectCount") != 45:
        raise RecoveryError("initial 48-version/45-static ledger is missing")
    rows = ledger.get("objects")
    if not isinstance(rows, list) or len(rows) != 48:
        raise RecoveryError("initial object ledger must contain exactly 48 rows")
    by_key: dict[str, list[dict[str, Any]]] = {}
    for row in rows:
        if not isinstance(row, dict) or not all(k in row for k in ("key", "versionId", "bytes", "sha256", "role", "wave")):
            raise RecoveryError("malformed initial object ledger row")
        by_key.setdefault(row["key"], []).append(row)
    for key, (version, size, sha) in BAD.items():
        matches = by_key.get(key, [])
        if len(matches) != 1 or (matches[0]["versionId"], matches[0]["bytes"], matches[0]["sha256"]) != (version, size, sha):
            raise RecoveryError(f"bad-version ledger binding differs for {key}")


def load_publication_environment(binding: Mapping[str, Any]) -> tuple[dict[str, str], Path, Path, dict[str, Any]]:
    row = binding.get("inputFiles", {}).get("toolchainBindings")
    if not isinstance(row, dict) or not isinstance(row.get("path"), str):
        raise RecoveryError("hash-pinned publication toolchain environment binding is missing")
    raw = Path(row["path"]).read_bytes()
    if len(raw) != row.get("bytes") or digest(raw) != row.get("sha256") or row.get("sha256") != binding["source"].get("toolchainBindingsSha256"):
        raise RecoveryError("toolchain environment file differs from its exact recovery binding")
    data = strict_json_bytes(raw, row["path"])
    env = data.get("publicationParentEnvironment") if isinstance(data, dict) else None
    tools = data.get("tools") if isinstance(data, dict) else None
    if not isinstance(env, dict) or not isinstance(tools, list) or not all(isinstance(k, str) and isinstance(v, str) for k, v in env.items()):
        raise RecoveryError("toolchain environment allowlist has an unknown schema")
    by_tool = {tool.get("tool"): tool for tool in tools if isinstance(tool, dict)}
    aws = by_tool.get("aws", {})
    git = by_tool.get("git", {})
    python = by_tool.get("python", {})
    if aws.get("path") != str(AWS) or aws.get("sha256") != AWS_SHA256:
        raise RecoveryError("AWS CLI path/hash differs from the reviewed toolchain binding")
    git_path = Path(git.get("path", ""))
    if not git_path.is_file() or digest(git_path.read_bytes()) != git.get("sha256"):
        raise RecoveryError("pinned Git executable differs from its reviewed toolchain hash")
    python_path = Path(python.get("path", ""))
    if not python_path.is_file() or digest(python_path.read_bytes()) != python.get("sha256"):
        raise RecoveryError("pinned Python executable differs from its reviewed toolchain hash")
    required = {"AWS_PROFILE": PROFILE, "AWS_REGION": REGION, "AWS_DEFAULT_REGION": REGION,
                "AWS_MAX_ATTEMPTS": "1", "AWS_RETRY_MODE": "standard",
                "AWS_EC2_METADATA_DISABLED": "true", "PYTHONDONTWRITEBYTECODE": "1"}
    if any(env.get(key) != value for key, value in required.items()):
        raise RecoveryError("publication environment bindings differ from required fixed AWS/retry/Python values")
    env = dict(env)
    env["SCHOLARCHAIN_SEAL_RECOVERY_APPROVED"] = "YES"
    return env, git_path, python_path, data


def validate_source_commit(repository: Path, approval: Mapping[str, Any], script_path: Path,
                           git_executable: Path, env: Mapping[str, str]) -> None:
    """Require a real, clean, separately approved preparatory commit; never a guessed SHA."""
    if (approval.get("status") != "APPROVED_FOR_SEAL_RECOVERY"
            or approval.get("scope") != "THREE_CONDITIONAL_SEAL_SUPERSESSIONS_PLUS_REVIEWED_CLOSURE_FREEZE"
            or approval.get("humanApproved") is not True
            or approval.get("bindingSha256") != RECOVERY_BINDING_SHA256
            or approval.get("freezePolicySha256") != "dd5314ddc99eb43277a4deb627a005c57da497d2d734d5addbb3d08354fff693"
            or approval.get("allowFullVerifier") is not True
            or approval.get("allowInstallFreeze") is not True
            or approval.get("allowVerifyFreeze") is not True
            or approval.get("exclusiveOperatorWindowConfirmed") is not True):
        raise RecoveryError("separate exact human authorization for seal recovery, final verification, and freeze/readback is absent")
    manifest_path = repository.joinpath(*Path(COMMIT_MANIFEST_REL).parts)
    manifest_current = repository
    for part in Path(COMMIT_MANIFEST_REL).parts:
        manifest_current = manifest_current / part
        if manifest_current.is_symlink():
            raise RecoveryError("fixed source-controlled commit manifest path contains a symlink")
    if manifest_path.is_symlink() or not manifest_path.is_file() or manifest_path.resolve().relative_to(repository).as_posix() != COMMIT_MANIFEST_REL:
        raise RecoveryError("fixed source-controlled commit manifest is missing or symlinked")
    manifest_raw = manifest_path.read_bytes()
    manifest_sha = digest(manifest_raw)
    approved_manifest_sha = approval.get("commitManifestSha256")
    if (not isinstance(approved_manifest_sha, str) or len(approved_manifest_sha) != 64
            or approved_manifest_sha != approved_manifest_sha.lower() or approved_manifest_sha != manifest_sha
            or approval.get("commitManifestPath") != COMMIT_MANIFEST_REL):
        raise RecoveryError("human authorization does not bind the exact fixed-path commit manifest bytes")
    manifest = strict_json_bytes(manifest_raw, str(manifest_path))
    if (not isinstance(manifest, dict) or manifest.get("schemaVersion") != 1
            or manifest.get("status") != "PROPOSED_ONLY_NO_STAGING_OR_COMMIT"
            or manifest.get("baseCommit") != EXPECTED_BASE
            or manifest.get("manifestPath") != COMMIT_MANIFEST_REL
            or manifest.get("payloadFiles") != 11
            or manifest.get("changedPathsIncludingManifest") != 12):
        raise RecoveryError("commit manifest identity/base/count/status differs from the reviewed scope")
    rows = manifest.get("files")
    if not isinstance(rows, list) or len(rows) != 11:
        raise RecoveryError("commit manifest must contain exactly the fixed eleven payload records")
    row_by_path: dict[str, dict[str, Any]] = {}
    for row in rows:
        if not isinstance(row, dict) or set(row) != {"baseBlob", "bytes", "change", "gitBlobSha1", "gitMode", "owner", "path", "sha256"}:
            raise RecoveryError("commit manifest payload record fields differ from the reviewed schema")
        path = row.get("path")
        if not isinstance(path, str) or path in row_by_path:
            raise RecoveryError("commit manifest has duplicate or invalid payload path")
        row_by_path[path] = row
    if set(row_by_path) != FIXED_COMMIT_PAYLOAD_PATHS:
        raise RecoveryError("commit manifest payload path set differs from the fixed reviewed eleven paths")
    expected_changed = set(FIXED_COMMIT_PAYLOAD_PATHS) | {COMMIT_MANIFEST_REL}
    expected_blob_sha: dict[str, str] = {COMMIT_MANIFEST_REL: manifest_sha}
    for rel, row in row_by_path.items():
        if (row.get("baseBlob") is not None or row.get("change") != "add" or row.get("gitMode") != "100644"
                or not isinstance(row.get("bytes"), int) or isinstance(row.get("bytes"), bool) or row["bytes"] <= 0
                or not isinstance(row.get("sha256"), str) or len(row["sha256"]) != 64
                or row["sha256"] != row["sha256"].lower()
                or not isinstance(row.get("gitBlobSha1"), str) or len(row["gitBlobSha1"]) != 40):
            raise RecoveryError(f"commit manifest row has invalid add/mode/hash/size metadata: {rel}")
        expected_blob_sha[rel] = row["sha256"]
    if (not isinstance(approval.get("changedPaths"), list)
            or len(approval["changedPaths"]) != 12 or set(approval["changedPaths"]) != expected_changed
            or approval.get("blobSha256") != expected_blob_sha):
        raise RecoveryError("human approval changedPaths/blobSha256 must exactly match the fixed commit manifest plus its externally bound digest")
    commit = approval.get("commit")
    parent = approval.get("parent")
    if not isinstance(commit, str) or len(commit) != 40 or parent != EXPECTED_BASE:
        raise RecoveryError("approval must bind the actual preparatory commit and reviewed base parent")
    if approval.get("baseCommit") != EXPECTED_BASE:
        raise RecoveryError("human approval baseCommit differs from the fixed reviewed base")
    if approval.get("scriptPath") != "scripts/phase6/emr/ohio-candidate-20261112/seal_recovery_controls.py":
        raise RecoveryError("human approval does not identify the exact driver path")
    if approval.get("guardPath") != "scripts/phase6/emr/ohio-candidate-20261112/seal_recovery_guard.py":
        raise RecoveryError("human approval does not identify the exact independent guard path")

    def git_bytes(*args: str) -> bytes:
        result = subprocess.run([str(git_executable), "-C", str(repository), *args], check=True,
                                capture_output=True, env=dict(env))
        return result.stdout

    def git(*args: str) -> str:
        return git_bytes(*args).decode("utf-8", errors="strict").strip()
    head = git("rev-parse", "HEAD")
    if head != commit:
        raise RecoveryError("checked-out source commit differs from separately approved commit")
    if git("rev-parse", "HEAD^") != parent:
        raise RecoveryError("preparatory commit parent differs from the reviewed clean base")
    if git("status", "--porcelain", "--untracked-files=all", "--ignored=matching"):
        raise RecoveryError("source checkout is not clean; modified uncommitted code cannot execute")
    changed = git("diff-tree", "--no-commit-id", "--name-only", "-r", commit).splitlines()
    expected_paths = approval.get("changedPaths")
    script_rel = approval.get("scriptPath")
    required_script = "scripts/phase6/emr/ohio-candidate-20261112/seal_recovery_controls.py"
    if (not isinstance(expected_paths, list) or set(changed) != expected_changed
            or script_rel != required_script or script_rel not in changed):
        raise RecoveryError("commit path scope differs from the exact separately reviewed manifest")
    expected_script_path = repository.joinpath(*Path(required_script).parts)
    try:
        invoked_rel = script_path.absolute().relative_to(repository).as_posix()
    except ValueError as exc:
        raise RecoveryError("executing driver is outside the approved clean source checkout") from exc
    if (expected_script_path.is_symlink() or script_path.is_symlink()
            or invoked_rel != required_script
            or script_path.absolute() != script_path.resolve()
            or expected_script_path.resolve() != script_path.resolve()
            or script_path.resolve().relative_to(repository).as_posix() != required_script):
        raise RecoveryError("executing driver must be the exact non-symlink helper inside the approved clean repository")
    current = repository
    for part in Path(required_script).parts:
        current = current / part
        if current.is_symlink():
            raise RecoveryError("executing driver path contains a symlink component")
    actual_payloads = {**row_by_path, COMMIT_MANIFEST_REL: None}
    for rel in actual_payloads:
        if git_bytes("ls-tree", "-z", parent, "--", rel):
            raise RecoveryError(f"fixed commit path already exists in the base tree and is not an add: {rel}")
        raw = git_bytes("show", f"{commit}:{rel}")
        expected_sha = manifest_sha if rel == COMMIT_MANIFEST_REL else row_by_path[rel]["sha256"]
        expected_size = len(manifest_raw) if rel == COMMIT_MANIFEST_REL else row_by_path[rel]["bytes"]
        if len(raw) != expected_size or digest(raw) != expected_sha:
            raise RecoveryError(f"committed payload bytes differ from the bound manifest: {rel}")
        tree_records = [item for item in git_bytes("ls-tree", "-z", commit, "--", rel).split(b"\0") if item]
        if len(tree_records) != 1:
            raise RecoveryError(f"commit tree must contain exactly one entry for {rel}")
        metadata, separator, tree_path = tree_records[0].partition(b"\t")
        parts = metadata.decode("ascii").split()
        if not separator or tree_path.decode("utf-8") != rel or len(parts) != 3 or parts[0] != "100644" or parts[1] != "blob":
            raise RecoveryError(f"committed mode/type differs from reviewed 100644 regular-file requirement: {rel}")
        git_blob_sha1 = hashlib.sha1(b"blob " + str(len(raw)).encode("ascii") + b"\0" + raw).hexdigest()
        expected_git_sha1 = git_blob_sha1 if rel == COMMIT_MANIFEST_REL else row_by_path[rel]["gitBlobSha1"]
        if parts[2] != expected_git_sha1 or git_blob_sha1 != expected_git_sha1:
            raise RecoveryError(f"Git blob ID differs from bound manifest for {rel}")
    if digest(script_path.read_bytes()) != expected_blob_sha[script_rel]:
        raise RecoveryError("executing helper bytes differ from the separately approved committed blob")


def load_post_stage_helper_pins(repository: Path, python_path: Path) -> dict[str, Any]:
    pins_path = repository / "docs/agent-runs/phase-06/seal-recovery-20261113/post-stage-helper-pins.json"
    raw = pins_path.read_bytes()
    if digest(raw) != POST_STAGE_HELPER_PINS_SHA256:
        raise RecoveryError("source-controlled post-stage helper pin manifest differs from reviewed hash")
    pins = strict_json_bytes(raw, str(pins_path))
    if not isinstance(pins, dict) or pins.get("baseCommit") != EXPECTED_BASE:
        raise RecoveryError("post-stage helper pins are not bound to reviewed clean source base")
    py = pins.get("python", {})
    if py.get("path") != str(python_path) or py.get("sha256") != hashlib.sha256(python_path.read_bytes()).hexdigest() or py.get("args") != ["-B"]:
        raise RecoveryError("post-stage pinned Python executable/flags differ")
    expected_helpers = {
        "scripts/phase6/emr/ohio-candidate-20261112/publication_controls.py": ("9ce48d8e91c1230f82aaa4088bf913ec62259eb95bd520c5428a2a11bb48c5c0", 27163),
        "scripts/phase6/emr/ohio-candidate-20261112/verify_publication.py": ("922066be292bfa6be1e69960623490d8b9b20c1e8fc4c8f3b2c45874f2d15f56", 25344),
        "scripts/phase6/emr/ohio-candidate-20261112/assemble_publication_receipt.py": ("951052279676d52968321675d5fb087ed567d9d1613356435b9ba38cdd7c7d13", 5769),
    }
    rows = pins.get("helpers")
    if not isinstance(rows, list):
        raise RecoveryError("post-stage helper pin list is missing")
    by_path = {row.get("path"): row for row in rows if isinstance(row, dict)}
    if set(by_path) != set(expected_helpers):
        raise RecoveryError("post-stage helper pins do not contain exactly the three reviewed helpers")
    for rel, (sha, size) in expected_helpers.items():
        path = repository.joinpath(*Path(rel).parts)
        raw_helper = path.read_bytes()
        if len(raw_helper) != size or digest(raw_helper) != sha or by_path[rel].get("sha256") != sha or by_path[rel].get("bytes") != size:
            raise RecoveryError(f"committed post-stage helper differs from exact reviewed pin: {rel}")
    return pins


def verify_committed_support_blobs(repository: Path, approval: Mapping[str, Any],
                                  git_executable: Path, env: Mapping[str, str]) -> None:
    changed = approval.get("changedPaths", [])
    blobs = approval.get("blobSha256", {})
    required = {
        "docs/agent-runs/phase-06/seal-recovery-20261113/recovery-binding.json": RECOVERY_BINDING_SHA256,
        "docs/agent-runs/phase-06/seal-recovery-20261113/post-stage-helper-pins.json": POST_STAGE_HELPER_PINS_SHA256,
    }
    for rel, sha in required.items():
        if rel not in changed or blobs.get(rel) != sha:
            raise RecoveryError(f"preparatory commit approval does not bind required source-controlled evidence: {rel}")
        raw = subprocess.run([str(git_executable), "-C", str(repository), "show", f"HEAD:{rel}"],
                             check=True, capture_output=True, env=dict(env)).stdout
        if digest(raw) != sha:
            raise RecoveryError(f"committed evidence blob differs from its approved hash: {rel}")


def _read_bound_receipt(binding: Mapping[str, Any], name: str) -> dict[str, Any]:
    row = binding.get("inputFiles", {}).get(name)
    if not isinstance(row, dict) or not isinstance(row.get("path"), str):
        raise RecoveryError(f"pinned {name} receipt input is missing")
    raw = Path(row["path"]).read_bytes()
    if len(raw) != row.get("bytes") or digest(raw) != row.get("sha256"):
        raise RecoveryError(f"{name} receipt differs from its exact binding")
    value = strict_json_bytes(raw, row["path"])
    if not isinstance(value, dict) or value.get("status") != "COMPLETE_FULL_BYTE_READBACK":
        raise RecoveryError(f"{name} receipt is not complete full-byte readback")
    return value


def assemble_final_closure(repository: Path, work_root: Path, binding: Mapping[str, Any],
                           wave_receipts: Mapping[str, Path], final_publication: Path,
                           final_receipt: Path, helper_pins: Mapping[str, Any]) -> dict[str, Any]:
    """Build the exact 48-row publication closure and call the unchanged committed assembler."""
    index_binding = binding["inputFiles"]["objectIndex"]
    index_raw = Path(index_binding["path"]).read_bytes()
    if len(index_raw) != index_binding["bytes"] or digest(index_raw) != index_binding["sha256"]:
        raise RecoveryError("object index changed before final closure assembly")
    index = strict_json_bytes(index_raw, index_binding["path"])
    static = index["objects"]
    w1 = _read_bound_receipt(binding, "w1Receipt")
    w2 = _read_bound_receipt(binding, "w2Receipt")
    receipt_by_key: dict[str, dict[str, Any]] = {}
    for receipt in (w1, w2):
        for row in receipt.get("objects", []):
            if not isinstance(row, dict) or row.get("key") in receipt_by_key:
                raise RecoveryError("W1/W2 raw receipts contain duplicate or malformed object rows")
            receipt_by_key[row["key"]] = row
    if len(receipt_by_key) != 45:
        raise RecoveryError("W1/W2 raw receipts must account for the exact 45 static keys")
    objects: list[dict[str, Any]] = []
    for item in static:
        row = receipt_by_key.get(item["key"])
        if not isinstance(row, dict) or any(row.get(k) != item[k] for k in ("key", "sha256", "bytes")):
            raise RecoveryError(f"static index/receipt digest or size mismatch: {item['key']}")
        version = row.get("versionId")
        if not isinstance(version, str) or not version or version == "null":
            raise RecoveryError(f"static receipt lacks actual VersionId: {item['key']}")
        entry = {"key": item["key"], "uri": f"s3://{BUCKET}/{item['key']}",
                 "role": item["role"], "localPath": item["localPath"],
                 "sha256": item["sha256"], "bytes": item["bytes"], "versionId": version}
        if item.get("sourcePath") is not None:
            entry["sourcePath"] = item["sourcePath"]
        objects.append(entry)
    dynamic_details = {
        KEYS[0]: ("hdfs-stage-manifest", "experiments/phase6/ohio-candidate-20261112/phase6-stage-manifest.json"),
        KEYS[1]: ("runtime-closure-manifest", "experiments/phase6/ohio-candidate-20261112/runtime-closure-manifest.json"),
        KEYS[2]: ("sealed-deployment-manifest", "experiments/phase6/ohio-candidate-20261112/phase6-deployment-manifest.json"),
    }
    for key in KEYS:
        receipt = strict_json(wave_receipts[key])
        if receipt.get("status") != "COMPLETE_FULL_BYTE_READBACK":
            raise RecoveryError(f"corrected {key} receipt is incomplete")
        rows = [x for x in receipt.get("objects", []) if isinstance(x, dict) and x.get("key") == key]
        if len(rows) != 1:
            raise RecoveryError(f"corrected {key} receipt must contain exactly one row")
        row = rows[0]
        role, local_path = dynamic_details[key]
        body_path = work_root.joinpath(*_safe_relative(local_path, "dynamic localPath"))
        body = body_path.read_bytes()
        if row.get("readbackStatus") != "PASS" or row.get("sha256") != digest(body) or row.get("bytes") != len(body) or row.get("readbackSha256") != digest(body) or row.get("readbackBytes") != len(body):
            raise RecoveryError(f"corrected local bytes and exact S3 readback receipt differ: {key}")
        objects.append({"key": key, "uri": f"s3://{BUCKET}/{key}", "role": role,
                        "localPath": local_path, "sha256": row["sha256"],
                        "bytes": row["bytes"], "versionId": row["versionId"]})
    if len(objects) != 48 or len({x["key"] for x in objects}) != 48:
        raise RecoveryError("final publication must contain exactly 48 unique static+corrected keys")
    manifest = {"account": ACCOUNT, "profile": PROFILE, "region": REGION, "bucket": BUCKET,
                "runId": RUN_ID, "principals": index["principals"], "objects": objects,
                "attestations": {"codeRootSha256": "5bf64bdccb048f6aa15603051111111eb2825afcc3309b537f9d6d814e28e07a"}}
    raw = (json.dumps(manifest, sort_keys=True, indent=2, ensure_ascii=True, allow_nan=False) + "\n").encode("utf-8")
    final_publication.parent.mkdir(parents=True, exist_ok=True)
    if final_publication.exists() or final_publication.is_symlink():
        raise RecoveryError("final publication path already exists")
    with final_publication.open("xb") as stream:
        stream.write(raw)
        stream.flush()
        os.fsync(stream.fileno())
    assembler_entry = next(row for row in helper_pins["helpers"] if row["path"].endswith("assemble_publication_receipt.py"))
    assembler_path = repository.joinpath(*Path(assembler_entry["path"]).parts)
    assembler_bytes = assembler_path.read_bytes()
    if len(assembler_bytes) != assembler_entry["bytes"] or digest(assembler_bytes) != assembler_entry["sha256"]:
        raise RecoveryError("unchanged committed receipt assembler changed immediately before import")
    spec = __import__("importlib.util", fromlist=["spec_from_file_location"]).spec_from_file_location("phase6_receipt_assembler", assembler_path)
    if spec is None or spec.loader is None:
        raise RecoveryError("cannot load unchanged committed publication receipt assembler")
    module = __import__("importlib.util", fromlist=["module_from_spec"]).module_from_spec(spec)
    spec.loader.exec_module(module)
    source_receipts = [Path(binding["inputFiles"][name]["path"]) for name in ("w1Receipt", "w2Receipt")]
    source_receipts.extend(wave_receipts[key] for key in KEYS)
    assembled = module.assemble(final_publication, source_receipts)
    _write_no_replace(final_receipt, assembled)
    receipt_raw = final_receipt.read_bytes()
    return {"publicationPath": str(final_publication), "publicationBytes": len(raw),
            "publicationSha256": digest(raw), "receiptPath": str(final_receipt),
            "receiptBytes": len(receipt_raw), "receiptSha256": digest(receipt_raw),
            "objectCount": assembled["objectCount"], "status": assembled["status"]}


def run_committed_helper(name: str, repository: Path, python_path: Path, env: Mapping[str, str],
                         helper_pins: Mapping[str, Any], args: list[str], work_root: Path,
                         deadline: float) -> dict[str, Any]:
    helper = next((row for row in helper_pins["helpers"] if row["path"].endswith(name)), None)
    if not isinstance(helper, dict):
        raise RecoveryError(f"requested committed helper is not in the exact pin manifest: {name}")
    path = repository.joinpath(*Path(helper["path"]).parts)
    raw = path.read_bytes()
    if len(raw) != helper["bytes"] or digest(raw) != helper["sha256"]:
        raise RecoveryError(f"committed helper bytes changed immediately before use: {name}")
    remaining = deadline - time.monotonic()
    if remaining <= 0:
        raise RecoveryError("1800-second whole-operation deadline reached before committed helper stage")
    child_env = dict(env)
    child_env["SCHOLARCHAIN_HUMAN_APPROVED"] = "YES"
    command = [str(python_path), "-B", str(path), *args]
    try:
        result = subprocess.run(command, cwd=str(repository), env=child_env,
                                capture_output=True, text=True, encoding="utf-8",
                                timeout=remaining, check=False)
    except subprocess.TimeoutExpired as exc:
        raise RecoveryError(f"1800-second whole-operation deadline expired during {name}; no retry") from exc
    transcript = {"helper": helper["path"], "helperSha256": helper["sha256"],
                  "argv": command, "returnCode": result.returncode,
                  "stdout": result.stdout, "stderrSha256": digest((result.stderr or "").encode("utf-8"))}
    transcript_path = work_root / "evidence" / f"{Path(name).stem}-result.json"
    _write_no_replace(transcript_path, transcript)
    if result.returncode != 0:
        raise RecoveryError(f"committed helper failed: {name}; redacted transcript retained at {transcript_path}")
    try:
        value = strict_json_bytes(result.stdout.encode("utf-8"), f"{name} stdout")
    except RecoveryError as exc:
        raise RecoveryError(f"committed helper stdout was not one strict JSON result: {name}") from exc
    if not isinstance(value, dict):
        raise RecoveryError(f"committed helper result must be one JSON object: {name}")
    return value


def check_bound_cloud_state(client: S3Client, binding: Mapping[str, Any],
                            added: list[tuple[str, str]], expected_controls: Mapping[str, Any] | None,
                            *, phase: str, expected_freeze_sha256: str | None = None) -> dict[str, Any]:
    ledger = _assert_full_ledger(client, binding["initialLedger"]["objects"], added, phase=phase)
    current: list[dict[str, str]] = []
    for key, version in added:
        head = client.head(key)
        if head.get("VersionId") != version:
            raise RecoveryError(f"fresh HEAD does not bind the exact actual corrected version for {key}")
        etag = head.get("ETag")
        if not isinstance(etag, str) or not etag:
            raise RecoveryError(f"fresh HEAD lacks actual ETag for {key}")
        current.append({"key": key, "versionId": version, "etag": etag})
    controls = client.verify_bucket_controls(expected_freeze_sha256=expected_freeze_sha256)
    if expected_controls is not None and controls != expected_controls:
        raise RecoveryError("bucket identity/encryption/public-access/policy/lifecycle controls changed before freeze")
    return {"ledger": ledger, "currentHeads": current, "controls": controls}


def finalize_closure_and_freeze(repository: Path, work_root: Path, binding: Mapping[str, Any],
                                approval: Mapping[str, Any], client: S3Client,
                                journal: dict[str, Any], journal_path: Path,
                                wave_receipt_paths: Mapping[str, Path], helper_pins: Mapping[str, Any],
                                python_path: Path, environment: Mapping[str, str],
                                deadline: float) -> dict[str, Any]:
    # The existing verifier resolves every publication localPath from the
    # publication manifest's parent directory; keep the manifest at bundle root.
    final_publication = work_root / "phase6-publication.json"
    final_receipt = work_root / "publication" / "complete-publication-receipt.json"
    superseded = []
    for key in KEYS:
        bad = next(item for item in binding["supersededTargets"] if item["key"] == key)
        corrected = next(item for item in journal["objects"] if item["key"] == key)
        superseded.append({"key": key,
                           "retainedIncidentVersionId": bad["versionId"], "retainedIncidentBytes": bad["bytes"], "retainedIncidentSha256": bad["sha256"],
                           "correctedVersionId": corrected["versionId"], "correctedBytes": corrected["bytes"], "correctedSha256": corrected["sha256"]})
    original_receipt_shas = {name: binding["inputFiles"][name]["sha256"]
                             for name in ("badW3Receipt", "badW4Receipt", "badW5Receipt")}
    superseded_register = {"status": "SUPERSEDED_SEAL_VERSIONS_RETAINED", "cleanupAuthorized": False,
                           "deletePerformed": False, "versions": superseded,
                           "sourceOriginalReceiptsSha256": original_receipt_shas}
    _write_no_replace(work_root / "evidence" / "superseded-versions.json", superseded_register)
    closure = assemble_final_closure(repository, work_root, binding, wave_receipt_paths,
                                     final_publication, final_receipt, helper_pins)
    if closure.get("objectCount") != 48 or closure.get("status") != "COMPLETE_FULL_BYTE_READBACK":
        raise RecoveryError("unchanged assembler did not produce exact complete 48-object receipt")
    journal["finalClosure"] = closure
    atomic_receipt(journal_path, journal)
    new_versions = [(item["key"], item["versionId"]) for item in journal["objects"]]
    before_verify = check_bound_cloud_state(client, binding, new_versions, None, phase="BEFORE_FULL_48_OBJECT_VERIFIER")
    journal["beforeFullVerifier"] = before_verify
    atomic_receipt(journal_path, journal)
    common = ["--manifest", str(final_publication), "--root", str(work_root),
              "--profile", PROFILE, "--receipt", str(final_receipt),
              "--receipt-sha256", closure["receiptSha256"], "--execute", "--human-approved"]
    verify_result = run_committed_helper(
        "publication_controls.py", repository, python_path, environment, helper_pins,
        [*common, "--verify-publication", "--approved-publication-sha256", closure["publicationSha256"]],
        work_root, deadline)
    readback = verify_result.get("publicationReadback")
    if (not isinstance(readback, dict) or readback.get("status") != "PASS"
            or readback.get("objects") != 48 or readback.get("publicationSha256") != closure["publicationSha256"]):
        raise RecoveryError("full committed 48-object publication verifier did not return the exact required PASS evidence")
    journal["fullPublicationVerifier"] = verify_result
    journal["status"] = "FULL_48_OBJECT_VERIFIER_PASS_BEFORE_FREEZE"
    atomic_receipt(journal_path, journal)
    pre_freeze = check_bound_cloud_state(client, binding, new_versions, before_verify["controls"],
                                         phase="IMMEDIATELY_BEFORE_FREEZE_INSTALL")
    journal["immediatelyBeforeFreeze"] = pre_freeze
    atomic_receipt(journal_path, journal)
    freeze_sha = binding["approvedPackage"]["freezePolicySha256"]
    install_result = run_committed_helper(
        "publication_controls.py", repository, python_path, environment, helper_pins,
        [*common, "--install-freeze", "--approved-policy-sha256", freeze_sha], work_root, deadline)
    if install_result.get("freezeInstallRequested") is not True:
        raise RecoveryError("committed freeze helper did not report the exact requested policy installation")
    journal["freezeInstall"] = install_result
    journal["status"] = "FREEZE_INSTALL_REQUESTED_READBACK_PENDING"
    atomic_receipt(journal_path, journal)
    verify_freeze = run_committed_helper(
        "publication_controls.py", repository, python_path, environment, helper_pins,
        [*common, "--verify-freeze", "--approved-policy-sha256", freeze_sha], work_root, deadline)
    freeze_readback = verify_freeze.get("freezeReadback")
    if (not isinstance(freeze_readback, dict) or freeze_readback.get("status") != "PASS"
            or freeze_readback.get("policySha256") != freeze_sha
            or freeze_readback.get("versioning", {}).get("Status") != "Enabled"):
        raise RecoveryError("freeze helper did not return exact effective policy/versioning readback PASS")
    after_freeze_controls = client.verify_bucket_controls(expected_freeze_sha256=freeze_sha)
    final_state = check_bound_cloud_state(client, binding, new_versions, after_freeze_controls,
                                          phase="FINAL_AFTER_FREEZE_READBACK",
                                          expected_freeze_sha256=freeze_sha)
    journal["freezeReadback"] = verify_freeze
    journal["finalAfterFreeze"] = final_state
    journal["status"] = "COMPLETE_FULL_48_READBACK_FREEZE_READBACK_FINAL_51_VERSION_LEDGER_PASS"
    atomic_receipt(journal_path, journal)
    return journal


def _assert_full_ledger(client: S3Client, initial: list[dict[str, Any]], extra: list[tuple[str, str]] = (),
                        *, phase: str) -> dict[str, Any]:
    """Exhaustively paginate object versions; reject truncation, duplicates, extras, and markers."""
    expected = {(row["key"], row["versionId"]) for row in initial}
    expected.update(extra)
    observed: set[tuple[str, str]] = set()
    markers: set[tuple[str, str]] = set()
    key_marker = version_marker = None
    page_count = 0
    while True:
        page = client.list_versions(PREFIX, key_marker, version_marker)
        page_count += 1
        if page_count > 4:
            raise RecoveryError("version listing exceeded the approved four-page bound")
        if not isinstance(page.get("IsTruncated"), bool):
            raise RecoveryError("version listing omitted its truncation state")
        versions = page.get("Versions", [])
        deletes = page.get("DeleteMarkers", [])
        if not isinstance(versions, list) or not isinstance(deletes, list):
            raise RecoveryError("version listing schema is not recognized")
        for row in versions:
            pair = (row.get("Key"), row.get("VersionId"))
            if not all(isinstance(x, str) and x for x in pair) or pair in observed:
                raise RecoveryError("invalid or duplicate version row in complete ledger")
            observed.add(pair)
            if len(observed) + len(markers) > 64:
                raise RecoveryError("complete version listing exceeded the approved 64-version bound")
        for row in deletes:
            pair = (row.get("Key"), row.get("VersionId"))
            if not all(isinstance(x, str) and x for x in pair) or pair in markers:
                raise RecoveryError("invalid or duplicate delete marker")
            markers.add(pair)
            if len(observed) + len(markers) > 64:
                raise RecoveryError("complete version listing exceeded the approved 64-version bound")
        if page.get("IsTruncated") is not True:
            break
        next_pair = (page.get("NextKeyMarker"), page.get("NextVersionIdMarker"))
        if not all(isinstance(x, str) and x for x in next_pair) or next_pair == (key_marker, version_marker):
            raise RecoveryError("truncated version listing lacks progressing pagination markers")
        key_marker, version_marker = next_pair
    if len(observed) > 64 or markers or observed != expected:
        raise RecoveryError(f"version ledger differs: expected {len(expected)} object versions, observed {len(observed)}, delete markers {len(markers)}")
    return {"phase": phase, "versionCount": len(observed), "keyCount": len({key for key, _ in observed}),
            "pageCount": page_count, "versions": [{"key": key, "versionId": version}
                                                   for key, version in sorted(observed)],
            "deleteMarkers": []}


def _check_bad_current(client: S3Client, row: Mapping[str, Any]) -> dict[str, str]:
    key = row["key"]
    old = client.get_version(key, row["versionId"])
    if len(old) != row["bytes"] or digest(old) != row["sha256"]:
        raise RecoveryError(f"pinned bad version failed exact full-byte verification: {key}")
    head = client.head(key)
    if head.get("VersionId") != row["versionId"]:
        raise RecoveryError(f"current version is not the exact reviewed bad version: {key}")
    etag = head.get("ETag")
    if not isinstance(etag, str) or not etag or etag == '""':
        raise RecoveryError(f"fresh HEAD did not return a usable ETag for conditional write: {key}")
    # Do not infer ETag from content; S3 ETag is an opaque response value.
    return {"versionId": row["versionId"], "etag": etag}


def _guard_candidate(guard: Any, key: str, path: Path, binding: Mapping[str, Any],
                     guard_binding: Path, w3_receipt: Mapping[str, Any] | None,
                     w4_receipt: Mapping[str, Any] | None) -> bytes:
    """Invoke the independent semantic reconstructor on the exact bytes to be sent."""
    validator = getattr(guard, "validate_recovery_payload", None)
    if validator is None:
        raise RecoveryError("seal guard lacks the required independent per-key validate_recovery_payload API")
    payload = path.read_bytes()
    if not payload or len(payload) > MAX_SEAL_BYTES:
        raise RecoveryError("seal candidate is empty or exceeds the strict 1 MiB cap")
    result = validator(key, payload, guard_binding, corrected_w3_receipt=w3_receipt,
                       corrected_w4_receipt=w4_receipt)
    if not isinstance(result, Mapping) or result.get("status") != "PASS" or result.get("bytes") != len(payload) or result.get("sha256") != digest(payload):
        raise RecoveryError(f"independent guard did not attest exact candidate bytes for {key}")
    return payload


def _materialize_candidate(guard: Any, key: str, path: Path, binding: Mapping[str, Any],
                           guard_binding: Path, w3_receipt: Mapping[str, Any] | None,
                           w4_receipt: Mapping[str, Any] | None) -> bytes:
    """Produce bytes from preserved W3/W4/W5 templates; guard independently reconstructs semantics."""
    template_name = {KEYS[0]: "oldW3Payload", KEYS[1]: "oldW4Payload", KEYS[2]: "oldW5Payload"}[key]
    template_binding = binding.get("inputFiles", {}).get(template_name)
    if not isinstance(template_binding, dict) or not isinstance(template_binding.get("path"), str):
        raise RecoveryError(f"hash-pinned original template path is absent: {template_name}")
    template_path = Path(template_binding["path"])
    template = template_path.read_bytes()
    if len(template) != template_binding.get("bytes") or digest(template) != template_binding.get("sha256"):
        raise RecoveryError(f"preserved original template differs from its source-controlled hash binding: {template_name}")
    semantic = strict_json_bytes(template, str(template_path))
    if not isinstance(semantic, dict):
        raise RecoveryError(f"original seal template is not a JSON object: {template_name}")
    if key == KEYS[2]:
        if w3_receipt is None or w4_receipt is None:
            raise RecoveryError("W5 producer requires completed corrected W3 and W4 receipts")
        rows3 = [x for x in w3_receipt.get("objects", []) if isinstance(x, dict) and x.get("key") == KEYS[0]]
        rows4 = [x for x in w4_receipt.get("objects", []) if isinstance(x, dict) and x.get("key") == KEYS[1]]
        if len(rows3) != 1 or len(rows4) != 1:
            raise RecoveryError("W5 producer requires one actual completed receipt row for corrected W3 and W4")
        r3, r4 = rows3[0], rows4[0]
        for row in (r3, r4):
            if (set(row) != {"key", "sha256", "bytes", "versionId", "readbackSha256", "readbackBytes", "readbackStatus"}
                    or row["readbackStatus"] != "PASS" or row["versionId"] in (None, "", "null")
                    or row["sha256"] != row["readbackSha256"] or row["bytes"] != row["readbackBytes"]):
                raise RecoveryError("W5 producer received an incomplete/noncanonical actual seal receipt row")
        package = semantic.get("phase6OperationalPackage")
        if not isinstance(package, dict) or not isinstance(package.get("stageManifest"), dict):
            raise RecoveryError("original W5 template lacks the reviewed stageManifest package record")
        stage = package["stageManifest"]
        stage["sha256"], stage["versionId"] = r3["sha256"], r3["versionId"]
        semantic["runtimeClosureManifestSha256"] = r4["sha256"]
    # Producer uses its own standard-library encoder. It does not call the
    # independent guard's reconstruction or serialization functions.
    try:
        body = (json.dumps(semantic, ensure_ascii=True, allow_nan=False,
                           sort_keys=key != KEYS[0], indent=2,
                           separators=(",", ": ")) + "\n").encode("utf-8", errors="strict")
    except (TypeError, ValueError, UnicodeError) as exc:
        raise RecoveryError(f"cannot serialize regenerated seal template: {exc}") from exc
    if not body or len(body) > MAX_SEAL_BYTES:
        raise RecoveryError(f"reconstructed seal exceeds the strict 1 MiB cap: {key}")
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("xb") as stream:
        stream.write(body)
        stream.flush()
        os.fsync(stream.fileno())
    checked = _guard_candidate(guard, key, path, binding, guard_binding,
                               w3_receipt, w4_receipt)
    if checked != body:
        raise RecoveryError(f"independent guard payload differs from generated bytes: {key}")
    return checked


def _version_from_put(result: Mapping[str, Any], key: str, old_version: str) -> str:
    version = result.get("VersionId")
    if not isinstance(version, str) or not version or version == "null" or version == old_version:
        raise RecoveryError(f"conditional PUT did not return a distinct concrete version for {key}")
    return version


def recover(client: S3Client, binding: Mapping[str, Any], candidates: Mapping[str, Path],
            receipt_path: Path, guard: Any, guard_binding: Path,
            wave_receipt_paths: Mapping[str, Path], *, deadline_seconds: int = 1800,
            operation_deadline: float | None = None,
            exclusive_operator_window_confirmed: bool = False) -> dict[str, Any]:
    """Perform W3, W4, W5 in dependency order with exact durable checkpoints."""
    assert_identity(binding)
    if deadline_seconds != 1800:
        raise RecoveryError("the reviewed hard operation bound is exactly 1800 seconds")
    if exclusive_operator_window_confirmed is not True:
        raise RecoveryError("the human has not confirmed the required exclusive S3 operator window")
    if operation_deadline is None:
        operation_deadline = time.monotonic() + deadline_seconds
    elif operation_deadline <= time.monotonic():
        raise RecoveryError("whole-operation deadline has already expired")
    identity = client.verify_identity()
    assumed_prefix = f"arn:aws:sts::{ACCOUNT}:assumed-role/AccountFullAccessRole/"
    if (identity.get("Account") != ACCOUNT or not isinstance(identity.get("Arn"), str)
            or not identity["Arn"].startswith(assumed_prefix) or identity["Arn"] == assumed_prefix):
        raise RecoveryError("active profile is not the exact reviewed account-bound AccountFullAccessRole session")
    control_snapshot = client.verify_bucket_controls()
    initial = binding["initialLedger"]["objects"]
    if set(candidates) != set(KEYS):
        raise RecoveryError("candidate file map must contain exactly the fixed three seal keys")
    if set(wave_receipt_paths) != set(KEYS) or any(path.exists() or path.is_symlink() for path in wave_receipt_paths.values()):
        raise RecoveryError("three separate new W3/W4/W5 receipt paths are required; existing evidence is never replaced")
    if any(not isinstance(candidates[key], Path) or candidates[key].exists() or candidates[key].is_symlink()
           for key in KEYS):
        raise RecoveryError("all three candidate output paths must be new and non-symlink paths")
    old_paths = {Path(row["path"]).resolve() for name, row in binding.get("inputFiles", {}).items()
                 if name in {"oldW3Payload", "oldW4Payload", "oldW5Payload"} and isinstance(row, dict) and isinstance(row.get("path"), str)}
    all_candidate_paths = [candidates[key].resolve() for key in KEYS]
    if set(all_candidate_paths) & old_paths:
        raise RecoveryError("candidate output path aliases preserved incident payload")
    if len(set(all_candidate_paths)) != 3 or any(path == INCIDENT_ROOT or path.is_relative_to(INCIDENT_ROOT) for path in all_candidate_paths):
        raise RecoveryError("candidate paths must be distinct and outside the preserved C:\\s6p3 incident bundle")
    receipt_resolved = receipt_path.resolve()
    if receipt_path.exists() or receipt_path.is_symlink() or receipt_resolved in all_candidate_paths or receipt_resolved.is_relative_to(INCIDENT_ROOT):
        raise RecoveryError("durable recovery receipt must use a new, distinct path outside the preserved incident bundle")
    by_key = {row["key"]: row for row in initial}
    receipts: dict[str, dict[str, Any]] = {}
    new_versions: list[tuple[str, str]] = []
    journal: dict[str, Any] = {
        "status": "IN_PROGRESS_STOP_ON_ANY_FAILURE", "account": ACCOUNT, "region": REGION,
        "bucket": BUCKET, "runId": RUN_ID, "profile": PROFILE, "objects": [], "attempts": [],
        "notice": "S3 If-Match is conditional on opaque ETag, not atomic VersionId CAS; requires exclusive operator control.",
        "exclusiveOperatorWindowConfirmed": True,
        "preflight": {"identityArn": identity["Arn"], "bucketControls": control_snapshot,
                      "privilegedActorBypass": "AccountFullAccessRole can bypass the intended operator boundary."},
    }
    atomic_receipt(receipt_path, journal)
    if time.monotonic() >= operation_deadline:
        raise RecoveryError("operation deadline reached before initial version-ledger read")
    journal["ledgers"] = [_assert_full_ledger(client, initial, phase="INITIAL_BEFORE_W3")]
    atomic_receipt(receipt_path, journal)
    for index, key in enumerate(KEYS):
        if time.monotonic() >= operation_deadline:
            raise RecoveryError("1800-second operation deadline reached; stopping without retry")
        row = by_key[key]
        # W5 is checked only after durable, complete corrected W3/W4 readback receipts exist.
        w3 = receipts.get(KEYS[0])
        w4 = receipts.get(KEYS[1])
        candidate_path = candidates[key]
        if key == KEYS[2] and (w3 is None or w4 is None):
            raise RecoveryError("W5 reconstruction requires actual corrected W3/W4 receipts")
        body = _materialize_candidate(guard, key, candidate_path, binding,
                                      guard_binding, w3, w4)
        # Fresh exact ledger and HEAD immediately precede each conditional write.
        journal["ledgers"].append(_assert_full_ledger(client, initial, new_versions, phase=f"IMMEDIATELY_BEFORE_{row['wave']}_PUT"))
        atomic_receipt(receipt_path, journal)
        head_before = _check_bad_current(client, row)
        etag = head_before["etag"]
        expected_checksum = base64.b64encode(bytes.fromhex(digest(body))).decode("ascii")
        attempt = {"key": key, "expectedPriorVersionId": row["versionId"], "observedETag": etag,
                   "preconditionHeadVersionId": head_before["versionId"],
                   "sha256": digest(body), "bytes": len(body),
                   "state": "CONDITIONAL_PUT_CALL_STARTED_NO_AUTOMATIC_RESUME"}
        journal["attempts"].append(attempt)
        atomic_receipt(receipt_path, journal)
        result = client.put_if_match(key, body, etag, expected_checksum)  # one call; errors stop
        # Persist the complete provider JSON immediately: a malformed or missing
        # VersionId still may mean S3 created a new version.
        attempt["putResponse"] = dict(result)
        attempt["state"] = "PUT_RESPONSE_RECEIVED_NOT_YET_VALIDATED"
        atomic_receipt(receipt_path, journal)
        try:
            version = _version_from_put(result, key, row["versionId"])
        except RecoveryError as exc:
            journal["status"] = "STOPPED_AFTER_UNEXPECTED_PUT_RESPONSE"
            attempt["state"] = "STOPPED_UNEXPECTED_PUT_RESPONSE_NO_GET_NO_RETRY"
            attempt["versionValidationError"] = str(exc)
            atomic_receipt(receipt_path, journal)
            raise
        attempt["state"] = "PUT_RESPONSE_VERSIONID_VALIDATED"
        attempt["versionId"] = version
        attempt["putChecksumSHA256"] = result.get("ChecksumSHA256")
        entry = {"key": key, "sha256": digest(body), "bytes": len(body), "versionId": version,
                 "readbackSha256": None, "readbackBytes": None, "readbackStatus": "PENDING"}
        journal["objects"].append(entry)
        # The PUT version receipt is durable before any GET or next operation.
        atomic_receipt(receipt_path, journal)
        if result.get("ChecksumSHA256") != expected_checksum:
            raise RecoveryError(f"conditional PUT response checksum differs from independently verified bytes for {key}; durable VersionId receipt retained")
        actual = client.get_version(key, version)
        if len(actual) != len(body) or digest(actual) != digest(body) or actual != body:
            raise RecoveryError(f"exact returned-version full-byte GET failed for {key}; durable PUT receipt retained")
        entry.update({"readbackSha256": digest(actual), "readbackBytes": len(actual), "readbackStatus": "PASS"})
        journal["status"] = "IN_PROGRESS_STOP_ON_ANY_FAILURE"
        atomic_receipt(receipt_path, journal)
        # Confirm current version and complete version inventory after each successful readback.
        after_head = client.head(key)
        if after_head.get("VersionId") != version:
            raise RecoveryError(f"current HEAD no longer names the just-read-back version for {key}")
        if not isinstance(after_head.get("ETag"), str) or not after_head["ETag"]:
            raise RecoveryError(f"post-readback HEAD lacks its actual ETag for {key}")
        attempt["postReadbackETag"] = after_head["ETag"]
        atomic_receipt(receipt_path, journal)
        new_versions.append((key, version))
        journal["ledgers"].append(_assert_full_ledger(client, initial, new_versions, phase=f"POST_{row['wave']}_READBACK"))
        atomic_receipt(receipt_path, journal)
        receipts[key] = {"status": "COMPLETE_FULL_BYTE_READBACK", "account": ACCOUNT,
                         "region": REGION, "bucket": BUCKET, "runId": RUN_ID,
                         "profile": PROFILE, "objects": [dict(entry)]}
        _write_no_replace(wave_receipt_paths[key], receipts[key])
        if index < 2 and entry["readbackStatus"] != "PASS":
            raise RecoveryError("dependency receipt incomplete; stopping before next seal")
    if len(journal["objects"]) != 3 or any(x["readbackStatus"] != "PASS" for x in journal["objects"]):
        raise RecoveryError("not all three corrected seals have complete exact readback")
    journal["ledgers"].append(_assert_full_ledger(client, initial, new_versions, phase="POST_W5_BEFORE_CLOSURE"))
    journal["status"] = "THREE_CORRECTED_VERSIONS_FULL_BYTE_READBACK_PASS"
    atomic_receipt(receipt_path, journal)
    return journal


class AwsCliS3:
    """Pinned AWS CLI transport; instantiated only after every offline gate."""
    def __init__(self, executable: Path = AWS, *, deadline: float | None = None) -> None:
        raw = executable.read_bytes()
        if digest(raw) != AWS_SHA256:
            raise RecoveryError("AWS CLI executable hash differs from reviewed pin")
        self.executable = executable
        self.deadline = deadline

    def set_environment(self, environment: Mapping[str, str]) -> None:
        self.environment = dict(environment)

    def _call(self, *args: str) -> dict[str, Any]:
        if not hasattr(self, "environment"):
            raise RecoveryError("AWS CLI lacks the exact hash-pinned publication environment allowlist")
        env = dict(self.environment)
        timeout = 120
        if self.deadline is not None:
            remaining = self.deadline - time.monotonic()
            if remaining <= 0:
                raise RecoveryError("1800-second operation deadline reached")
            timeout = min(timeout, max(1, int(remaining)))
        command = [str(self.executable), *args, "--profile", PROFILE, "--region", REGION]
        if args and args[0] == "s3api":
            command += ["--expected-bucket-owner", ACCOUNT]
        command += ["--no-cli-pager"]
        if args and args[0] == "sts":
            timeout = min(timeout, 20)
        result = subprocess.run(command, check=True, capture_output=True, text=True, encoding="utf-8", timeout=timeout, env=env)
        try:
            value = json.loads(result.stdout)
        except json.JSONDecodeError as exc:
            raise RecoveryError(f"AWS CLI returned invalid JSON: {exc}") from exc
        if not isinstance(value, dict):
            raise RecoveryError("AWS CLI response must be a JSON object")
        return value

    def list_versions(self, prefix: str, key_marker: str | None = None, version_marker: str | None = None) -> Mapping[str, Any]:
        args = ["s3api", "list-object-versions", "--bucket", BUCKET, "--prefix", prefix,
                "--no-paginate", "--max-keys", "64"]
        if key_marker is not None:
            args += ["--key-marker", key_marker]
        if version_marker is not None:
            args += ["--version-id-marker", version_marker]
        return self._call(*args)

    def verify_identity(self) -> Mapping[str, Any]:
        # Identity is checked through one bounded STS request; credentials are never read by this process.
        return self._call("sts", "get-caller-identity")

    def _optional_control(self, operation: str) -> dict[str, Any] | None:
        try:
            return self._call("s3api", operation, "--bucket", BUCKET)
        except subprocess.CalledProcessError as exc:
            # Only these exact API responses mean that the protected configuration is absent.
            match = re.search(r"An error occurred \(([^)]+)\)", exc.stderr or "")
            expected = {"get-bucket-policy": "NoSuchBucketPolicy",
                        "get-bucket-lifecycle-configuration": "NoSuchLifecycleConfiguration"}.get(operation)
            if expected and match and match.group(1) == expected:
                return None
            raise

    def verify_bucket_controls(self, expected_freeze_sha256: str | None = None) -> Mapping[str, Any]:
        versioning = self._call("s3api", "get-bucket-versioning", "--bucket", BUCKET)
        if versioning.get("Status") != "Enabled":
            raise RecoveryError("bucket versioning is not Enabled")
        location = self._call("s3api", "get-bucket-location", "--bucket", BUCKET)
        if location.get("LocationConstraint") != REGION:
            raise RecoveryError("bucket location differs from the approved us-east-2 region")
        encryption = self._call("s3api", "get-bucket-encryption", "--bucket", BUCKET)
        rules = encryption.get("ServerSideEncryptionConfiguration", {}).get("Rules")
        if (not isinstance(rules, list) or len(rules) != 1 or not isinstance(rules[0], dict)
                or rules[0].get("ApplyServerSideEncryptionByDefault", {}).get("SSEAlgorithm") != "AES256"):
            raise RecoveryError("bucket default encryption is not the exact reviewed AES256 configuration")
        public = self._call("s3api", "get-public-access-block", "--bucket", BUCKET)
        block = public.get("PublicAccessBlockConfiguration")
        required = {"BlockPublicAcls": True, "IgnorePublicAcls": True,
                    "BlockPublicPolicy": True, "RestrictPublicBuckets": True}
        if not isinstance(block, dict) or any(block.get(name) is not value for name, value in required.items()):
            raise RecoveryError("all four S3 Block Public Access controls must be true")
        policy = self._optional_control("get-bucket-policy")
        lifecycle = self._optional_control("get-bucket-lifecycle-configuration")
        policy_sha = None
        if expected_freeze_sha256 is None and policy is not None:
            raise RecoveryError("bucket policy must be absent before the bounded recovery operation")
        if expected_freeze_sha256 is not None:
            if policy is None or not isinstance(policy.get("Policy"), str):
                raise RecoveryError("reviewed bucket freeze policy is absent after installation")
            try:
                parsed_policy = json.loads(policy["Policy"])
            except json.JSONDecodeError as exc:
                raise RecoveryError("installed bucket policy readback is invalid JSON") from exc
            policy_sha = digest((json.dumps(parsed_policy, sort_keys=True, separators=(",", ":")) + "\n").encode("utf-8"))
            if policy_sha != expected_freeze_sha256:
                raise RecoveryError("installed bucket policy readback hash differs from reviewed freeze policy")
        if lifecycle is not None:
            raise RecoveryError("bucket lifecycle configuration must be absent before the bounded recovery operation")
        return {"versioning": versioning, "location": location, "encryption": encryption,
                "publicAccessBlock": block, "bucketPolicy": "ABSENT" if policy is None else policy_sha,
                "lifecycle": "ABSENT", "policySha256": policy_sha}

    def head(self, key: str) -> Mapping[str, Any]:
        return self._call("s3api", "head-object", "--bucket", BUCKET, "--key", key)

    def get_version(self, key: str, version_id: str) -> bytes:
        fd, name = tempfile.mkstemp(prefix="seal-recovery-readback-")
        os.close(fd)
        path = Path(name)
        try:
            response = self._call("s3api", "get-object", "--bucket", BUCKET, "--key", key,
                                  "--version-id", version_id, str(path))
            if response.get("VersionId") != version_id:
                raise RecoveryError("version-pinned GET returned a different VersionId")
            return path.read_bytes()
        finally:
            path.unlink(missing_ok=True)

    def put_if_match(self, key: str, body: bytes, etag: str, checksum_sha256: str) -> Mapping[str, Any]:
        fd, name = tempfile.mkstemp(prefix="seal-recovery-put-")
        path = Path(name)
        try:
            with os.fdopen(fd, "wb") as stream:
                stream.write(body)
                stream.flush()
                os.fsync(stream.fileno())
            return self._call("s3api", "put-object", "--bucket", BUCKET, "--key", key,
                              "--body", str(path), "--if-match", etag, "--checksum-algorithm", "SHA256",
                              "--checksum-sha256", checksum_sha256)
        finally:
            path.unlink(missing_ok=True)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binding", type=Path, required=True)
    parser.add_argument("--repository", type=Path, required=True)
    parser.add_argument("--execution-approval", type=Path, required=True)
    parser.add_argument("--work-root", type=Path, required=True)
    parser.add_argument("--execute", action="store_true")
    parser.add_argument("--human-approved", action="store_true")
    args = parser.parse_args(argv)
    try:
        binding_raw = args.binding.read_bytes()
        if digest(binding_raw) != RECOVERY_BINDING_SHA256:
            raise RecoveryError("source-controlled recovery binding differs from its reviewed SHA-256")
        binding = strict_json_bytes(binding_raw, str(args.binding))
        assert_identity(binding)
        if not args.execute or not args.human_approved or os.environ.get("SCHOLARCHAIN_SEAL_RECOVERY_APPROVED") != "YES":
            raise RecoveryError("cloud path requires separately approved execution manifest, --execute, --human-approved, and SCHOLARCHAIN_SEAL_RECOVERY_APPROVED=YES")
        approval = strict_json(args.execution_approval)
        repository = args.repository.resolve()
        binding_rel = "docs/agent-runs/phase-06/seal-recovery-20261113/recovery-binding.json"
        binding_source_path = repository.joinpath(*Path(binding_rel).parts)
        if (args.binding.is_symlink() or args.binding.absolute() != args.binding.resolve()
                or args.binding.resolve() != binding_source_path.resolve()):
            raise RecoveryError("recovery binding must be the source-controlled file in the clean execution checkout")
        script = Path(__file__).absolute()
        environment, git_executable, python_path, _toolchain = load_publication_environment(binding)
        if Path(sys.executable).resolve() != python_path.resolve():
            raise RecoveryError("running interpreter path differs from the exact pinned Python executable; invoke it with -B")
        validate_source_commit(args.repository.resolve(), approval, script, git_executable, environment)
        verify_committed_support_blobs(repository, approval, git_executable, environment)
        helper_pins = load_post_stage_helper_pins(repository, python_path)
        expected_pin_path = repository / "docs/agent-runs/phase-06/seal-recovery-20261113/post-stage-helper-pins.json"
        if expected_pin_path.relative_to(repository).as_posix() not in approval.get("changedPaths", []):
            raise RecoveryError("post-stage helper pins are not in the separately approved commit scope")
        guard_path = script.with_name("seal_recovery_guard.py")
        spec = __import__("importlib.util", fromlist=["spec_from_file_location"])
        module_spec = spec.spec_from_file_location(GUARD_NAME, guard_path)
        if module_spec is None or module_spec.loader is None:
            raise RecoveryError("cannot load separately owned independent seal guard")
        guard = __import__("importlib.util", fromlist=["module_from_spec"]).module_from_spec(module_spec)
        module_spec.loader.exec_module(guard)
        guard_rel = approval.get("guardPath")
        if not isinstance(guard_rel, str) or guard_rel not in approval.get("changedPaths", []):
            raise RecoveryError("separately owned independent guard path is absent from approved preparatory commit scope")
        guard_raw = guard_path.read_bytes()
        if digest(guard_raw) != approval.get("blobSha256", {}).get(guard_rel):
            raise RecoveryError("loaded independent guard bytes differ from the approved source-control blob")
        # CLI/model capability proof is local file inspection only, never an AWS CLI invocation.
        cli_proof = guard.verify_local_cli_model()
        bound_cli = binding["cli"]
        if (cli_proof.get("executableSha256") != bound_cli.get("exeSha256")
                or cli_proof.get("modelSha256") != bound_cli.get("modelSha256")
                or cli_proof.get("awsCliVersion") != bound_cli.get("observedVersion")
                or cli_proof.get("putObjectIfMatch") != bound_cli.get("putObjectIfMatch", {}).get("locationName")
                or cli_proof.get("putObjectChecksumSHA256") != "x-amz-checksum-sha256"):
            raise RecoveryError("local AWS CLI/model capability proof differs from the exact recovery binding")
        bundle = prepare_work_root(repository, args.work_root, binding)
        work_root = Path(bundle["root"])
        candidate_paths = {
            KEYS[0]: work_root / "experiments/phase6/ohio-candidate-20261112/phase6-stage-manifest.json",
            KEYS[1]: work_root / "experiments/phase6/ohio-candidate-20261112/runtime-closure-manifest.json",
            KEYS[2]: work_root / "experiments/phase6/ohio-candidate-20261112/phase6-deployment-manifest.json",
        }
        wave_receipt_paths = {key: work_root / "evidence" / f"w{index + 3}-receipt.json" for index, key in enumerate(KEYS)}
        journal_path = work_root / "evidence" / "seal-recovery-journal.json"
        operation_deadline = time.monotonic() + 1800
        client = AwsCliS3(deadline=operation_deadline)
        client.set_environment(environment)
        result = recover(client, binding,
                         candidate_paths, journal_path, guard, args.binding.resolve(),
                         wave_receipt_paths, operation_deadline=operation_deadline,
                         exclusive_operator_window_confirmed=approval.get("exclusiveOperatorWindowConfirmed") is True)
        result["operationBundle"] = bundle
        atomic_receipt(journal_path, result)
        result = finalize_closure_and_freeze(repository, work_root, binding, approval, client,
                                             result, journal_path, wave_receipt_paths,
                                             helper_pins, python_path, environment, operation_deadline)
        print(json.dumps(result, sort_keys=True, indent=2))
        return 0
    except (OSError, RecoveryError, subprocess.SubprocessError, ValueError) as exc:
        print(json.dumps({"status": "STOPPED_NO_RETRY", "error": str(exc)}, sort_keys=True))
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
