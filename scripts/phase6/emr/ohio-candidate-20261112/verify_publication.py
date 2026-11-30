#!/usr/bin/env python3
"""Verify the exact hash-bound publication before EMR creation."""

from __future__ import annotations

import argparse
import hashlib
import io
import json
import os
import pathlib
import re
import subprocess
import tempfile
from dataclasses import dataclass
from typing import BinaryIO, Callable
from urllib.parse import urlparse

SHA256 = re.compile(r"^[0-9a-fA-F]{64}$")
BUCKET = re.compile(r"^[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]$")
ACCOUNT = re.compile(r"^[0-9]{12}$")
MAX_OBJECT_BYTES = 512 * 1024 * 1024
MAX_TOTAL_BYTES = 2 * 1024 * 1024 * 1024
REQUIRED_ROLES = {"bootstrap", "sealed-deployment-manifest", "runtime-closure-manifest", "application-bundle", "config", "input-manifest", "resolver-manifest", "policy-manifest", "code-manifest", "build-manifest", "source-manifest", "hdfs-stage-manifest", "hdfs-stage-tool", "hdfs-evidence-exporter", "hdfs-submit-wrapper"}
OPTIONAL_ROLES = {"runtime-artifact", "input-file", "code-file"}


class VerificationError(ValueError):
    pass


@dataclass(frozen=True)
class ObjectRecord:
    local_path: str
    uri: str
    sha256: str
    bytes: int
    role: str
    source_path: str | None
    version_id: str


def _sha256_bytes(raw: bytes) -> str:
    return hashlib.sha256(raw).hexdigest()


def _load_json(path: pathlib.Path) -> tuple[dict, bytes]:
    raw = path.read_bytes()
    value = json.loads(raw.decode("utf-8"))
    if not isinstance(value, dict):
        raise VerificationError(f"{path} must contain a JSON object")
    return value, raw


def _reject_placeholder(value: object, field: str) -> None:
    if isinstance(value, str) and ("REQUIRED_" in value or "PENDING" in value.upper() or "PLACEHOLDER" in value.upper() or "EXAMPLE" in value.upper()):
        raise VerificationError(f"{field} contains a placeholder")


def _safe_relative(value: object, field: str) -> str:
    if not isinstance(value, str) or not value or "\\" in value:
        raise VerificationError(f"{field} must be a non-empty POSIX relative path")
    _reject_placeholder(value, field)
    path = pathlib.PurePosixPath(value)
    if path.is_absolute() or any(part in ("", ".", "..") for part in path.parts):
        raise VerificationError(f"{field} must not escape the publication root: {value!r}")
    return path.as_posix()


def _parse_s3(uri: object) -> tuple[str, str, str]:
    if not isinstance(uri, str) or not uri.startswith("s3://") or "%" in uri:
        raise VerificationError(f"invalid S3 URI: {uri!r}")
    parsed = urlparse(uri)
    if not parsed.netloc or not parsed.path or parsed.query or parsed.fragment or parsed.username or parsed.password:
        raise VerificationError(f"invalid S3 URI: {uri!r}")
    bucket = parsed.netloc
    key = parsed.path.lstrip("/")
    if not BUCKET.fullmatch(bucket) or not key or "//" in key:
        raise VerificationError(f"invalid S3 bucket/key: {uri!r}")
    if any(part in ("", ".", "..") for part in key.split("/")):
        raise VerificationError(f"invalid S3 key segments: {uri!r}")
    canonical = f"s3://{bucket}/{key}"
    if uri != canonical:
        raise VerificationError(f"non-canonical S3 URI: {uri!r}")
    return bucket, key, canonical


def _records(payload: dict) -> list[ObjectRecord]:
    raw_records = payload.get("objects")
    if not isinstance(raw_records, list) or not raw_records:
        raise VerificationError("publication.objects must be a non-empty list")
    result: list[ObjectRecord] = []
    seen_uri: set[str] = set()
    seen_local: set[str] = set()
    total = 0
    for raw in raw_records:
        if not isinstance(raw, dict):
            raise VerificationError("each publication object must be an object")
        local = _safe_relative(raw.get("localPath"), "localPath")
        _, _, canonical = _parse_s3(raw.get("uri"))
        digest = raw.get("sha256")
        size = raw.get("bytes")
        role = raw.get("role")
        if not isinstance(digest, str) or not SHA256.fullmatch(digest):
            raise VerificationError(f"invalid sha256 for {canonical!r}")
        if not isinstance(size, int) or isinstance(size, bool) or size < 0 or size > MAX_OBJECT_BYTES:
            raise VerificationError(f"invalid bounded byte count for {canonical!r}")
        if not isinstance(role, str) or not role or "placeholder" in role.lower():
            raise VerificationError(f"invalid object role for {canonical!r}")
        version_id = raw.get("versionId")
        if not isinstance(version_id, str) or not version_id or version_id == "null":
            raise VerificationError(f"exact S3 VersionId is required for {canonical!r}")
        source = raw.get("sourcePath")
        if source is not None:
            source = _safe_relative(source, "sourcePath")
        total += size
        if total > MAX_TOTAL_BYTES:
            raise VerificationError("publication total bytes exceed the bounded verifier limit")
        if canonical in seen_uri or local in seen_local:
            raise VerificationError(f"duplicate publication object: {canonical!r}")
        seen_uri.add(canonical)
        seen_local.add(local)
        result.append(ObjectRecord(local, canonical, digest.lower(), size, role, source, version_id))
    return result


def _hash_stream(stream: BinaryIO, expected_size: int, expected_hash: str) -> None:
    digest = hashlib.sha256()
    count = 0
    while True:
        chunk = stream.read(1024 * 1024)
        if not chunk:
            break
        count += len(chunk)
        if count > MAX_OBJECT_BYTES:
            raise VerificationError("object exceeded bounded streaming limit")
        digest.update(chunk)
    if count != expected_size or digest.hexdigest() != expected_hash:
        raise VerificationError("full object bytes do not match declared size/hash")


def _stream_value(value: object) -> BinaryIO:
    if isinstance(value, (bytes, bytearray)):
        return io.BytesIO(bytes(value))
    if hasattr(value, "read"):
        return value  # type: ignore[return-value]
    raise VerificationError("fake getter must return bytes or a binary stream")


class _OwnedRemoteFile:
    def __init__(self, path: pathlib.Path) -> None:
        self.path = path
        self.stream = path.open("rb")

    def __enter__(self) -> BinaryIO:
        return self.stream

    def read(self, size: int = -1) -> bytes:
        return self.stream.read(size)

    def close(self) -> None:
        self.stream.close()
        self.path.unlink(missing_ok=True)

    def __exit__(self, exc_type, exc, traceback) -> None:
        self.close()


def _local_file(root: pathlib.Path, relative: str) -> pathlib.Path:
    root_resolved = root.resolve()
    candidate = (root_resolved / pathlib.PurePosixPath(relative)).resolve()
    try:
        candidate.relative_to(root_resolved)
    except ValueError as exc:
        raise VerificationError(f"localPath escapes publication root: {relative}") from exc
    if not candidate.is_file():
        raise VerificationError(f"publication localPath does not exist: {relative}")
    return candidate


def _hash_local(path: pathlib.Path, expected_size: int, expected_hash: str) -> None:
    with path.open("rb") as stream:
        _hash_stream(stream, expected_size, expected_hash)


def _directory_attestation(files: list[tuple[str, pathlib.Path]]) -> tuple[str, int, int]:
    digest = hashlib.sha256()
    total = 0
    for relative, path in sorted(files, key=lambda item: item[0]):
        digest.update(relative.encode("utf-8"))
        digest.update(b"\0")
        with path.open("rb") as stream:
            while chunk := stream.read(1024 * 1024):
                digest.update(chunk)
                total += len(chunk)
    return digest.hexdigest(), len(files), total


def _manifest_hash(manifest: dict, key: str) -> str:
    value = manifest.get(key)
    if not isinstance(value, str) or not SHA256.fullmatch(value):
        raise VerificationError(f"sealed manifest requires valid {key}")
    return value.lower()


def _match_one(records: list[ObjectRecord], role: str, source_path: str | None = None) -> ObjectRecord:
    matches = [item for item in records if item.role == role and (source_path is None or item.source_path == source_path)]
    if len(matches) != 1:
        raise VerificationError(f"expected exactly one publication object for role={role!r}, sourcePath={source_path!r}")
    return matches[0]


def _role_exactly_one(records: list[ObjectRecord], role: str) -> ObjectRecord:
    matches = [item for item in records if item.role == role]
    if len(matches) != 1:
        raise VerificationError(f"expected exactly one publication object for role={role!r}")
    return matches[0]


def _verify_manifest_closure(manifest: dict, records: list[ObjectRecord], publication: dict) -> None:
    if manifest.get("sealedDeploymentManifest") is not True:
        raise VerificationError("sealed deployment manifest marker is required and must be boolean true")
    artifacts = manifest.get("artifacts")
    if not isinstance(artifacts, list) or not artifacts:
        raise VerificationError("sealed manifest artifacts must be a non-empty list")
    for artifact in artifacts:
        if not isinstance(artifact, dict):
            raise VerificationError("runtime artifact records must be objects")
        source = _safe_relative(artifact.get("path"), "runtime artifact path")
        digest = artifact.get("sha256")
        size = artifact.get("bytes")
        if not isinstance(digest, str) or not SHA256.fullmatch(digest) or not isinstance(size, int) or isinstance(size, bool) or size < 0:
            raise VerificationError(f"runtime artifact lacks exact hash/size: {source}")
        item = _match_one(records, "runtime-artifact", source)
        if item.sha256 != digest.lower() or item.bytes != size:
            raise VerificationError(f"runtime artifact binding mismatch: {source}")
        if artifact.get("uri") != item.uri:
            raise VerificationError(f"runtime artifact URI binding mismatch: {source}")
    expected_runtime_sources = {_safe_relative(item.get("path"), "runtime artifact path") for item in artifacts}
    actual_runtime_sources = {item.source_path for item in records if item.role == "runtime-artifact"}
    if actual_runtime_sources != expected_runtime_sources:
        raise VerificationError("runtime artifact publication set is not an exact match")
    hash_roles = {"bundleSha256": "application-bundle", "configSha256": "config", "inputManifestSha256": "input-manifest", "resolutionSha256": "resolver-manifest", "policySha256": "policy-manifest", "buildManifestSha256": "build-manifest", "sourceManifestSha256": "source-manifest"}
    for key, role in hash_roles.items():
        item = _match_one(records, role)
        if item.sha256 != _manifest_hash(manifest, key):
            raise VerificationError(f"sealed manifest {key} does not bind publication role {role}")
    _match_one(records, "code-manifest")
    package = manifest.get("phase6OperationalPackage")
    if not isinstance(package, dict):
        raise VerificationError("sealed manifest phase6OperationalPackage is required")
    raw_objects = publication.get("objects", [])
    package_roles = {
        "stageManifest": "hdfs-stage-manifest",
        "stageTool": "hdfs-stage-tool",
        "evidenceExporter": "hdfs-evidence-exporter",
        "submitWrapper": "hdfs-submit-wrapper",
    }
    for field, role in package_roles.items():
        entry = package.get(field)
        if not isinstance(entry, dict):
            raise VerificationError(f"sealed manifest operational package lacks {field}")
        item = _role_exactly_one(records, role)
        if entry.get("uri") != item.uri or entry.get("sha256") != item.sha256:
            raise VerificationError(f"operational package {field} URI/hash differs from publication")
        version = entry.get("versionId")
        if not isinstance(version, str) or not version or version == "null":
            raise VerificationError(f"operational package {field} requires exact VersionId")
        matching = [raw for raw in raw_objects if isinstance(raw, dict) and raw.get("role") == role]
        if len(matching) != 1 or matching[0].get("versionId") != version:
            raise VerificationError(f"operational package {field} VersionId differs from publication")


def verify_publication(publication_path: pathlib.Path, expected_publication_sha256: str, expected: dict[str, str], getter: Callable[[str], object]) -> dict[str, object]:
    publication, publication_bytes = _load_json(publication_path)
    if not SHA256.fullmatch(expected_publication_sha256) or _sha256_bytes(publication_bytes) != expected_publication_sha256.lower():
        raise VerificationError("publication JSON bytes do not match the approved hash")
    for field in ("account", "profile", "region", "bucket", "runId"):
        value = publication.get(field)
        if not isinstance(value, str) or not value.strip() or expected.get(field) != value:
            raise VerificationError(f"publication {field} is missing or differs from Terraform binding")
        _reject_placeholder(value, field)
    if not ACCOUNT.fullmatch(expected.get("expected_bucket_owner", "")):
        raise VerificationError("expected bucket owner must be a mandatory 12-digit binding")
    if publication["account"] != expected["expected_bucket_owner"]:
        raise VerificationError("publication account must equal the expected bucket owner")
    if not ACCOUNT.fullmatch(publication["account"]) or publication["region"] != "us-east-2" or not BUCKET.fullmatch(publication["bucket"]):
        raise VerificationError("publication account, region, or bucket binding is invalid")
    records = _records(publication)
    bucket = publication["bucket"]
    prefix = f"runs/{publication['runId']}/"
    roles = {item.role for item in records}
    missing = REQUIRED_ROLES - roles
    if missing:
        raise VerificationError(f"publication is missing required roles: {sorted(missing)}")
    for role in REQUIRED_ROLES:
        _role_exactly_one(records, role)
    by_role = {item.role: item for item in records}
    bindings = {"runtime_manifest_uri": by_role["sealed-deployment-manifest"].uri, "runtime_bootstrap_uri": by_role["bootstrap"].uri, "bundle_uri": by_role["application-bundle"].uri, "config_uri": by_role["config"].uri}
    for key, actual in bindings.items():
        if expected.get(key) != actual:
            raise VerificationError(f"publication {key} differs from Terraform binding")
    if by_role["sealed-deployment-manifest"].sha256 != expected.get("runtime_manifest_sha256", "").lower() or by_role["application-bundle"].sha256 != expected.get("bundle_sha256", "").lower():
        raise VerificationError("publication manifest or bundle hash differs from Terraform binding")
    total = 0
    for item in records:
        item_bucket, key, _ = _parse_s3(item.uri)
        if item_bucket != bucket or not key.startswith(prefix):
            raise VerificationError(f"object is outside the approved bucket/run prefix: {item.uri}")
        _hash_local(_local_file(publication_path.parent, item.local_path), item.bytes, item.sha256)
        remote = getter(item.uri, item.version_id) if getattr(getter, "supports_version_ids", False) else getter(item.uri)
        with _stream_value(remote) as stream:
            _hash_stream(stream, item.bytes, item.sha256)
        total += item.bytes
        if total > MAX_TOTAL_BYTES:
            raise VerificationError("publication total bytes exceed the bounded verifier limit")
    sealed = by_role["sealed-deployment-manifest"]
    manifest, _ = _load_json(_local_file(publication_path.parent, sealed.local_path))
    code_root = manifest.get("codeRoot")
    attestations = publication.get("attestations")
    if not isinstance(code_root, dict) or not isinstance(code_root.get("path"), str) or not isinstance(code_root.get("hashAlgorithm"), str):
        raise VerificationError("sealed manifest codeRoot must contain path and hashAlgorithm")
    root_hash = code_root.get("sha256")
    declared_root_hash = _manifest_hash(manifest, "codeRootSha256")
    if not isinstance(root_hash, str) or not SHA256.fullmatch(root_hash) or declared_root_hash != root_hash.lower() or not isinstance(attestations, dict) or attestations.get("codeRootSha256") != root_hash.lower():
        raise VerificationError("publication must bind codeRoot directory attestation separately")
    if "fileCount" in code_root and (not isinstance(code_root["fileCount"], int) or isinstance(code_root["fileCount"], bool) or code_root["fileCount"] < 0):
        raise VerificationError("sealed manifest codeRoot.fileCount is invalid")
    if "totalBytes" in code_root and (not isinstance(code_root["totalBytes"], int) or isinstance(code_root["totalBytes"], bool) or code_root["totalBytes"] < 0):
        raise VerificationError("sealed manifest codeRoot.totalBytes is invalid")
    closure_hash = manifest.get("runtimeClosureManifestSha256")
    if not isinstance(closure_hash, str) or not SHA256.fullmatch(closure_hash):
        raise VerificationError("sealed manifest runtimeClosureManifestSha256 must be a valid SHA-256")
    closure_record = _role_exactly_one(records, "runtime-closure-manifest")
    if closure_record.sha256 != closure_hash.lower():
        raise VerificationError("runtime closure manifest object does not match sealed hash")
    closure_manifest, _ = _load_json(_local_file(publication_path.parent, closure_record.local_path))
    def artifact_identity(value: object) -> tuple[str, str, int, str]:
        if not isinstance(value, dict) or not isinstance(value.get("path"), str) or not isinstance(value.get("uri"), str) or not isinstance(value.get("sha256"), str) or not isinstance(value.get("bytes"), int):
            raise VerificationError("runtime closure artifact is incomplete")
        return value["path"], value["uri"], value["bytes"], value["sha256"].lower()
    sealed_artifacts = manifest.get("artifacts")
    closure_artifacts = closure_manifest.get("artifacts")
    if not isinstance(sealed_artifacts, list) or not isinstance(closure_artifacts, list) or [artifact_identity(item) for item in sealed_artifacts] != [artifact_identity(item) for item in closure_artifacts]:
        raise VerificationError("runtime closure manifest content differs from sealed artifact closure")
    _verify_manifest_closure(manifest, records, publication)
    input_manifest, _ = _load_json(_local_file(publication_path.parent, by_role["input-manifest"].local_path))
    files = input_manifest.get("files")
    if not isinstance(files, list) or not files:
        raise VerificationError("input manifest must contain a non-empty files list")
    selected_sources: set[str] = set()
    for selected in files:
        if not isinstance(selected, dict):
            raise VerificationError("input manifest file records must be objects")
        source = _safe_relative(selected.get("path"), "input file path")
        if source in selected_sources:
            raise VerificationError(f"duplicate input manifest path: {source}")
        selected_sources.add(source)
        digest, size = selected.get("sha256"), selected.get("bytes")
        if not isinstance(digest, str) or not SHA256.fullmatch(digest) or not isinstance(size, int) or isinstance(size, bool):
            raise VerificationError(f"input selection lacks exact hash/size: {source}")
        item = _match_one(records, "input-file", source)
        if item.sha256 != digest.lower() or item.bytes != size:
            raise VerificationError(f"input file binding mismatch: {source}")
    expected_input_sources = {_safe_relative(item.get("path"), "input file path") for item in files}
    actual_input_sources = {item.source_path for item in records if item.role == "input-file"}
    if actual_input_sources != expected_input_sources:
        raise VerificationError("input publication set is not an exact match")
    code_record = by_role["code-manifest"]
    code_manifest, _ = _load_json(_local_file(publication_path.parent, code_record.local_path))
    code_files = code_manifest.get("files")
    if not isinstance(code_files, list) or not code_files:
        raise VerificationError("code manifest must contain a non-empty files list")
    code_sources: set[str] = set()
    attested_files: list[tuple[str, pathlib.Path]] = []
    for selected in code_files:
        if not isinstance(selected, dict):
            raise VerificationError("code manifest file records must be objects")
        source = _safe_relative(selected.get("path"), "code file path")
        if source in code_sources:
            raise VerificationError(f"duplicate code manifest path: {source}")
        code_sources.add(source)
        digest, size = selected.get("sha256"), selected.get("bytes")
        if not isinstance(digest, str) or not SHA256.fullmatch(digest) or not isinstance(size, int) or isinstance(size, bool) or size < 0:
            raise VerificationError(f"code manifest file lacks exact hash/size: {source}")
        item = _match_one(records, "code-file", source)
        local = _local_file(publication_path.parent, item.local_path)
        _hash_local(local, size, digest.lower())
        if item.sha256 != digest.lower() or item.bytes != size:
            raise VerificationError(f"code file binding mismatch: {source}")
        attested_files.append((source, local))
    actual_code_sources = {item.source_path for item in records if item.role == "code-file"}
    if actual_code_sources != code_sources:
        raise VerificationError("code publication set is not an exact match")
    code_root = manifest["codeRoot"]
    if code_root.get("fileCount") != len(attested_files) or code_root.get("totalBytes") != sum(item["bytes"] for item in code_files):
        raise VerificationError("codeRoot fileCount/totalBytes do not match code closure")
    computed_hash, _, computed_bytes = _directory_attestation(attested_files)
    if computed_hash != code_root["sha256"].lower() or computed_bytes != code_root["totalBytes"]:
        raise VerificationError("codeRoot directory attestation does not match code closure")
    allowed_roles = REQUIRED_ROLES | OPTIONAL_ROLES
    unknown_roles = roles - allowed_roles
    if unknown_roles:
        raise VerificationError(f"publication contains unknown roles: {sorted(unknown_roles)}")
    return {"status": "PASS", "objects": len(records), "totalBytes": total, "roles": sorted(roles), "publicationSha256": _sha256_bytes(publication_bytes)}


def _aws_getter_factory() -> Callable[[str], BinaryIO]:
    profile = os.environ["SCHOLARCHAIN_PUBLICATION_PROFILE"]
    region = os.environ["SCHOLARCHAIN_PUBLICATION_REGION"]
    owner = os.environ["SCHOLARCHAIN_PUBLICATION_EXPECTED_BUCKET_OWNER"]
    if not profile or not region or not ACCOUNT.fullmatch(owner):
        raise VerificationError("AWS readback requires profile, region, and 12-digit expected bucket owner")
    def getter(uri: str, version_id: str) -> BinaryIO:
        bucket, key, _ = _parse_s3(uri)
        with tempfile.NamedTemporaryFile(prefix="scholarchain-publication-", delete=False) as handle:
            target = pathlib.Path(handle.name)
        try:
            command = ["aws", "s3api", "get-object", "--profile", profile, "--region", region, "--expected-bucket-owner", owner, "--range", f"bytes=0-{MAX_OBJECT_BYTES}", "--bucket", bucket, "--key", key, "--version-id", version_id, "--no-cli-pager", str(target)]
            subprocess.run(command, check=True, timeout=120, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE, text=True, env={**os.environ, "AWS_MAX_ATTEMPTS": "1", "AWS_RETRY_MODE": "standard", "AWS_PAGER": ""})
            if target.stat().st_size > MAX_OBJECT_BYTES:
                raise VerificationError("bounded ranged read returned an oversized sentinel object")
            return _OwnedRemoteFile(target)  # type: ignore[return-value]
        except BaseException:
            target.unlink(missing_ok=True)
            raise
    getter.supports_version_ids = True  # type: ignore[attr-defined]
    return getter


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--publication", type=pathlib.Path)
    parser.add_argument("--expected-publication-sha256")
    args = parser.parse_args()
    publication = args.publication or pathlib.Path(os.environ.get("SCHOLARCHAIN_PUBLICATION_PATH", ""))
    expected_hash = args.expected_publication_sha256 or os.environ.get("SCHOLARCHAIN_PUBLICATION_HASH", "")
    expected = {key: os.environ.get(f"SCHOLARCHAIN_PUBLICATION_{key.upper()}", "") for key in ("account", "profile", "region", "bucket", "runId", "runtime_manifest_uri", "runtime_bootstrap_uri", "bundle_uri", "config_uri", "runtime_manifest_sha256", "bundle_sha256", "expected_bucket_owner")}
    if not str(publication) or not expected_hash:
        print(json.dumps({"status": "FAIL", "error": "publication path and exact hash are required"}, sort_keys=True))
        return 2
    try:
        result = verify_publication(publication, expected_hash, expected, _aws_getter_factory())
    except (OSError, VerificationError, json.JSONDecodeError, subprocess.SubprocessError) as exc:
        print(json.dumps({"status": "FAIL", "error": str(exc)}, sort_keys=True))
        return 1
    print(json.dumps(result, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
