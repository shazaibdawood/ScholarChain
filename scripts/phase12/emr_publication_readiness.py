"""Offline-bind a published EMR runtime closure and probe its unversioned S3 heads.

This reports an instantaneous current-head match only. EMR's S3 URI fetch remains
unversioned and an administrator can overwrite a key after the probe.
"""

from __future__ import annotations

import hashlib
import json
import re
import time
from pathlib import Path, PurePosixPath
from typing import Callable
from urllib.parse import urlparse

import importlib.util
import sys

_REPO = Path(__file__).resolve().parents[2]
_INTEGRATION_PATH = _REPO / "scripts" / "phase12" / "integration-repair.py"
_SPEC = importlib.util.spec_from_file_location("phase12_integration_repair", _INTEGRATION_PATH)
if _SPEC is None or _SPEC.loader is None:
    raise RuntimeError("bounded collection helper is unavailable")
_INTEGRATION = importlib.util.module_from_spec(_SPEC)
sys.modules[_SPEC.name] = _INTEGRATION
_SPEC.loader.exec_module(_INTEGRATION)

SHA256 = re.compile(r"^[0-9a-f]{64}$")
ACCOUNT = re.compile(r"^[0-9]{12}$")
MAX_FILE_BYTES = 8 * 1024 * 1024
MAX_PUBLICATION_OBJECTS = 64
MAX_HEADS = 32
MAX_TOTAL_BYTES = 2 * 1024 * 1024 * 1024
MAX_PROBE_SECONDS = 120
PRIMARY_ROLES = ("bootstrap", "sealed-deployment-manifest", "application-bundle", "config")


class ReadinessError(ValueError):
    pass


def _read_json(path: Path) -> tuple[dict, bytes]:
    if path.is_symlink() or not path.is_file() or path.stat().st_size > MAX_FILE_BYTES:
        raise ReadinessError("bounded regular descriptor input required")
    raw = path.read_bytes()
    def unique_object(pairs):
        result = {}
        for key, value in pairs:
            if key in result:
                raise ReadinessError("duplicate JSON key")
            result[key] = value
        return result
    try:
        value = json.loads(raw, object_pairs_hook=unique_object)
    except (ValueError, UnicodeDecodeError) as exc:
        raise ReadinessError("descriptor JSON is invalid") from exc
    if type(value) is not dict:
        raise ReadinessError("descriptor root must be an object")
    return value, raw


def _s3_uri(uri: object) -> tuple[str, str]:
    if not isinstance(uri, str) or "%" in uri or "\\" in uri or re.search(r"[\x00-\x20\x7f]", uri):
        raise ReadinessError("canonical S3 URI required")
    parsed = urlparse(uri)
    bucket, key = parsed.netloc, parsed.path.lstrip("/")
    if parsed.scheme != "s3" or not bucket or not key or parsed.query or parsed.fragment or parsed.username or parsed.password:
        raise ReadinessError("canonical S3 URI required")
    if not re.fullmatch(r"[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]", bucket) or any(part in ("", ".", "..") for part in key.split("/")):
        raise ReadinessError("S3 bucket/key segments are invalid")
    if uri != f"s3://{bucket}/{key}":
        raise ReadinessError("S3 URI must be canonical and unversioned")
    return bucket, key


def _relative_file(root: Path, value: object) -> Path:
    if not isinstance(value, str) or "\\" in value:
        raise ReadinessError("publication local path is invalid")
    rel = PurePosixPath(value)
    if rel.is_absolute() or any(part in ("", ".", "..") for part in rel.parts):
        raise ReadinessError("publication local path escapes its root")
    path = root.joinpath(*rel.parts)
    if any(part.is_symlink() for part in (path, *path.parents)) or not path.is_file() or path.stat().st_size > MAX_FILE_BYTES:
        raise ReadinessError("bounded regular publication artifact required")
    return path


def _object_index(publication: dict, expected: dict) -> tuple[dict[str, dict], int]:
    objects = publication.get("objects")
    if type(objects) is not list or not objects or len(objects) > MAX_PUBLICATION_OBJECTS:
        raise ReadinessError("publication object count is outside the finite limit")
    indexed: dict[str, dict] = {}
    total = 0
    for item in objects:
        if type(item) is not dict:
            raise ReadinessError("publication object record must be an object")
        uri = item.get("uri")
        bucket, key = _s3_uri(uri)
        digest, size, version = item.get("sha256"), item.get("bytes"), item.get("versionId")
        if bucket != expected["bucket"] or not isinstance(digest, str) or not SHA256.fullmatch(digest):
            raise ReadinessError("publication object identity/hash is invalid")
        if not key.startswith(f"runs/{expected['runId']}/"):
            raise ReadinessError("publication object is outside the exact run prefix")
        if type(size) is not int or size < 0 or size > 512 * 1024 * 1024:
            raise ReadinessError("publication object size is outside the per-object limit")
        if not isinstance(version, str) or not version or version == "null":
            raise ReadinessError("published VersionId is required")
        if uri in indexed:
            raise ReadinessError("duplicate publication URI")
        indexed[uri] = item
        total += size
        if total > MAX_TOTAL_BYTES:
            raise ReadinessError("publication total bytes exceed the finite limit")
    return indexed, total


def load_descriptor(*, publication_path: Path, publication_sha256: str,
                    verification_receipt_path: Path, verification_receipt_sha256: str,
                    expected: dict, tls_uri: str) -> dict:
    """Build a bounded descriptor from the exact local publication and readback receipt."""
    if not isinstance(publication_sha256, str) or not SHA256.fullmatch(publication_sha256):
        raise ReadinessError("publication SHA-256 binding is invalid")
    if not isinstance(verification_receipt_sha256, str) or not SHA256.fullmatch(verification_receipt_sha256):
        raise ReadinessError("readback receipt SHA-256 binding is invalid")
    if type(expected) is not dict or not ACCOUNT.fullmatch(expected.get("account", "")):
        raise ReadinessError("exact account binding is required")
    if expected.get("region") != "us-east-2" or not ACCOUNT.fullmatch(expected.get("expected_bucket_owner", "")):
        raise ReadinessError("Ohio region and expected bucket owner are mandatory")
    publication, publication_bytes = _read_json(publication_path)
    receipt, receipt_bytes = _read_json(verification_receipt_path)
    if hashlib.sha256(publication_bytes).hexdigest() != publication_sha256:
        raise ReadinessError("publication file hash mismatch")
    if hashlib.sha256(receipt_bytes).hexdigest() != verification_receipt_sha256:
        raise ReadinessError("readback receipt file hash mismatch")
    if receipt.get("status") != "PASS" or receipt.get("publicationSha256") != publication_sha256:
        raise ReadinessError("full-byte publication readback is not verified")
    for key in ("account", "region", "bucket", "runId"):
        value = publication.get(key)
        if not isinstance(value, str) or expected.get(key) != value:
            raise ReadinessError("publication account/region/bucket/run binding mismatch")
    if publication.get("account") != expected["expected_bucket_owner"]:
        raise ReadinessError("expected bucket owner differs from publication account")
    index, total = _object_index(publication, expected)
    roles = sorted({row.get("role") for row in index.values()})
    if receipt.get("objects") != len(index) or receipt.get("totalBytes") != total or receipt.get("roles") != roles:
        raise ReadinessError("readback receipt object count/bytes differ from publication")
    by_role: dict[str, list[dict]] = {}
    for item in index.values():
        by_role.setdefault(item.get("role"), []).append(item)
    for role in PRIMARY_ROLES:
        if len(by_role.get(role, [])) != 1:
            raise ReadinessError("required primary publication role is missing or ambiguous")
    tls_bucket, _ = _s3_uri(tls_uri)
    tls_obj = index.get(tls_uri)
    if tls_bucket != expected["bucket"] or type(tls_obj) is not dict or tls_obj.get("role") != "runtime-artifact":
        raise ReadinessError("TLS certificate must bind one published runtime artifact")

    sealed = by_role["sealed-deployment-manifest"][0]
    sealed_path = _relative_file(publication_path.parent, sealed.get("localPath"))
    sealed_doc, sealed_bytes = _read_json(sealed_path)
    if hashlib.sha256(sealed_bytes).hexdigest() != sealed["sha256"]:
        raise ReadinessError("sealed runtime manifest bytes differ from publication")
    artifacts = sealed_doc.get("artifacts")
    if type(artifacts) is not list or not artifacts or len(artifacts) > MAX_HEADS:
        raise ReadinessError("sealed runtime artifact closure is outside the finite limit")
    closure_hash = sealed_doc.get("runtimeClosureManifestSha256")
    closure_rows = by_role.get("runtime-closure-manifest", [])
    if not isinstance(closure_hash, str) or not SHA256.fullmatch(closure_hash) or len(closure_rows) != 1:
        raise ReadinessError("runtime closure manifest binding is missing")
    closure_obj = closure_rows[0]
    if closure_obj["sha256"] != closure_hash:
        raise ReadinessError("runtime closure hash differs from sealed manifest")
    closure_path = _relative_file(publication_path.parent, closure_obj.get("localPath"))
    closure_doc, closure_bytes = _read_json(closure_path)
    if hashlib.sha256(closure_bytes).hexdigest() != closure_hash or closure_doc.get("artifacts") != artifacts:
        raise ReadinessError("runtime closure manifest differs from sealed artifact list")

    targets: dict[str, dict] = {}
    for role in PRIMARY_ROLES:
        row = by_role[role][0]
        targets[row["uri"]] = {"role": role, "sha256": row["sha256"], "bytes": row["bytes"], "versionId": row["versionId"]}
    targets[tls_uri] = {"role": "tls-certificate", "sha256": tls_obj["sha256"], "bytes": tls_obj["bytes"], "versionId": tls_obj["versionId"]}
    for artifact in artifacts:
        if type(artifact) is not dict:
            raise ReadinessError("runtime closure artifact must be an object")
        uri = artifact.get("uri")
        row = index.get(uri)
        if type(row) is not dict or row.get("role") != "runtime-artifact" or row.get("sha256") != artifact.get("sha256") or row.get("bytes") != artifact.get("bytes"):
            raise ReadinessError("runtime closure artifact differs from publication")
        if uri in targets and (targets[uri]["sha256"] != row["sha256"] or targets[uri]["versionId"] != row["versionId"]):
            raise ReadinessError("primary and closure bindings conflict")
        targets[uri] = {"role": "runtime-artifact", "sha256": row["sha256"], "bytes": row["bytes"], "versionId": row["versionId"]}
    if len(targets) > MAX_HEADS:
        raise ReadinessError("head probe target count exceeds the finite limit")
    return {
        "schema": "scholarchain.phase12.emr-publication-current-head.v1",
        "account": publication["account"], "region": publication["region"], "bucket": publication["bucket"], "runId": publication["runId"],
        "publicationSha256": publication_sha256, "verificationReceiptSha256": verification_receipt_sha256,
        "publicationObjects": len(index), "publicationTotalBytes": total,
        "primaryRecords": sorted(({"uri": uri, **record} for uri, record in targets.items() if record["role"] != "runtime-artifact" and record["role"] != "tls-certificate"), key=lambda row: row["role"]),
        "tlsRecord": {"uri": tls_uri, **targets[tls_uri], "role": "tls-certificate"},
        "runtimeClosure": sorted(({"uri": uri, **record} for uri, record in targets.items() if record["role"] == "runtime-artifact"), key=lambda row: row["uri"]),
    }


def produce_current_head_receipt(descriptor: dict, *, executor: Callable, deadline: float,
                                 clock: Callable = time.monotonic) -> dict:
    """Probe each fixed unversioned S3 URI through the existing bounded read executor."""
    if type(descriptor) is not dict or descriptor.get("schema") != "scholarchain.phase12.emr-publication-current-head.v1":
        raise ReadinessError("typed current-head descriptor required")
    if (not isinstance(descriptor.get("account"), str) or not ACCOUNT.fullmatch(descriptor["account"]) or
        descriptor.get("region") != "us-east-2" or not isinstance(descriptor.get("bucket"), str) or
        not re.fullmatch(r"[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]", descriptor["bucket"]) or
        not isinstance(descriptor.get("runId"), str) or not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._-]{0,127}", descriptor["runId"]) or
        not isinstance(descriptor.get("publicationSha256"), str) or not SHA256.fullmatch(descriptor["publicationSha256"]) or
        not isinstance(descriptor.get("verificationReceiptSha256"), str) or not SHA256.fullmatch(descriptor["verificationReceiptSha256"])):
        raise ReadinessError("current-head descriptor identity/hash bindings are invalid")
    if not callable(executor) or not isinstance(deadline, (int, float)):
        raise ReadinessError("bounded existing read executor and deadline are required")
    started = clock()
    if deadline <= started or deadline - started > MAX_PROBE_SECONDS:
        raise ReadinessError("current-head probe deadline must be within 120 seconds")
    entries = descriptor.get("primaryRecords")
    tls = descriptor.get("tlsRecord")
    closure = descriptor.get("runtimeClosure")
    if type(entries) is not list or len(entries) != 4 or type(tls) is not dict or type(closure) is not list:
        raise ReadinessError("current-head descriptor target inventory is invalid")
    if {row.get("role") for row in entries if type(row) is dict} != set(PRIMARY_ROLES) or tls.get("role") != "tls-certificate" or any(type(row) is not dict or row.get("role") != "runtime-artifact" for row in closure):
        raise ReadinessError("current-head descriptor roles differ from exact primary/TLS/runtime closure")
    records = entries + [tls] + closure
    if not 5 <= len(records) <= MAX_HEADS:
        raise ReadinessError("current-head probe target count is outside the finite bound")
    seen: set[str] = set()
    total = 0
    results = []
    for record in records:
        if type(record) is not dict:
            raise ReadinessError("current-head target must be an object")
        uri = record.get("uri")
        bucket, key = _s3_uri(uri)
        if bucket != descriptor.get("bucket"):
            raise ReadinessError("current-head target is outside the bound bucket")
        if uri in seen:
            previous = next(item for item in results if item["uri"] == uri)
            if (previous["versionId"], previous["sha256"], previous["bytes"]) != (record.get("versionId"), record.get("sha256"), record.get("bytes")):
                raise ReadinessError("duplicate primary/closure bindings conflict")
            continue
        seen.add(uri)
        version = record.get("versionId")
        size = record.get("bytes")
        if not isinstance(version, str) or not version or version == "null" or not isinstance(record.get("sha256"), str) or not SHA256.fullmatch(record["sha256"]):
            raise ReadinessError("target lacks full-byte-verified VersionId/hash")
        if type(size) is not int or size < 0 or size > 512 * 1024 * 1024:
            raise ReadinessError("target byte count exceeds finite head-probe limits")
        total += size
        if total > MAX_TOTAL_BYTES:
            raise ReadinessError("head-probe total bytes exceed finite limit")
        if clock() >= deadline:
            raise ReadinessError("current-head overall deadline expired")
        response = _INTEGRATION.execute_collection_read("HeadObject", {
            "bucket": bucket, "key": key, "expectedBucketOwner": descriptor["account"], "region": descriptor["region"]
        }, deadline=deadline, runner=executor, clock=clock)
        current_version = response.get("VersionId")
        if not isinstance(current_version, str) or current_version == "null" or current_version != version:
            raise ReadinessError("current S3 object version differs from byte-verified publication VersionId")
        content_length = response.get("ContentLength")
        if type(content_length) is not int or content_length != size:
            raise ReadinessError("current S3 object size differs from byte-verified publication")
        evidence = response.get("_evidence")
        if type(evidence) is not dict or not isinstance(evidence.get("sha256"), str) or not SHA256.fullmatch(evidence["sha256"]):
            raise ReadinessError("bounded executor did not bind immutable head-response evidence")
        results.append({"uri": uri, "role": record["role"], "versionId": current_version,
                        "sha256": record["sha256"], "bytes": size, "headEvidence": evidence})
    if clock() >= deadline:
        raise ReadinessError("current-head probe exceeded overall deadline")
    return {"schema": "scholarchain.phase12.emr-current-head-receipt.v1", "status": "CURRENT_HEAD_MATCHED",
            "scope": "instantaneous current-key observation; unversioned S3 fetch can race with a later overwrite",
            "account": descriptor["account"], "region": descriptor["region"], "bucket": descriptor["bucket"],
            "runId": descriptor["runId"], "publicationSha256": descriptor["publicationSha256"],
            "verificationReceiptSha256": descriptor["verificationReceiptSha256"], "checkedObjects": results,
            "calls": len(results), "totalBytes": total}
