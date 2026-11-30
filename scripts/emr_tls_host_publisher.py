#!/usr/bin/env python3
"""Windows-host approval-bound EMR TLS publisher with an isolated offline crypto child.

No operation is authorized by a generic environment flag. A future publish
requires the exact request bytes, their externally supplied exact-authorization
record hash, reviewed source hashes, the exact local image digest, and the
approved existing account principal. Private PEM bytes travel in memory only.
"""
from __future__ import annotations

import argparse
import base64
from datetime import datetime, timedelta, timezone
import hashlib
import importlib.metadata
import io
import json
import os
from pathlib import Path
import re
import shutil
import struct
import subprocess
import sys
import tempfile
import time
import uuid
import zipfile
import platform

REGION = "us-east-2"
ACCOUNT = "001531385091"
PUBLISHER_PROFILE = "scholarchain-readiness"
EXISTING_PUBLISHER_ROLE_ARN = "arn:aws:iam::001531385091:role/managed/AccountFullAccessRole"
ARTIFACTS_BUCKET = "scholarchain-course-artifacts-001531385091"
KMS_ARN = "arn:aws:kms:us-east-2:001531385091:key/3fb9464e-8360-4e47-b642-78b40cd9bb7d"
CRYPTO_IMAGE = "sha256:3fd55575990da8429f2d9f724f80b422419e4f3596274eaaf4c42b91b8db2434"
CRYPTO_VERSION = "46.0.5"
OHIO_WILDCARD = "*.us-east-2.compute.internal"
WINDOWS_DOCKER_HOST = "npipe:////./pipe/docker_engine"
MAX_BUNDLE_BYTES = 2 * 1024 * 1024
MAX_FRAME_BYTES = 4 * 1024 * 1024
MAX_TOTAL_DATA_BYTES = 6 * 1024 * 1024
MAX_AWS_CALLS = 5
MAX_DURATION_SECONDS = 180
MAX_DOCKER_SECONDS = 45
MAX_APPROVAL_TTL_SECONDS = 900
REQUIRED_ZIP = {"privateKey.pem", "certificateChain.pem"}
OPTIONAL_ZIP = {"trustedCertificates.pem"}
SHA256_RE = re.compile(r"^[0-9a-f]{64}$")
GIT_SHA_RE = re.compile(r"^[0-9a-f]{40}$")
PROFILE_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$")
ROLE_RE = re.compile(r"^arn:aws:iam::001531385091:role/([A-Za-z0-9+=,.@_-]+)$")
REQUEST_ID_RE = re.compile(r"^[0-9a-f]{32}$")
FORBIDDEN_AWS_ENV = ("AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "AWS_SESSION_TOKEN",
                     "AWS_WEB_IDENTITY_TOKEN_FILE", "AWS_ROLE_ARN", "AWS_ROLE_SESSION_NAME",
                     "AWS_PROFILE", "AWS_DEFAULT_PROFILE", "AWS_CONFIG_FILE",
                     "AWS_SHARED_CREDENTIALS_FILE", "AWS_CONTAINER_CREDENTIALS_RELATIVE_URI",
                     "AWS_CONTAINER_CREDENTIALS_FULL_URI", "AWS_EC2_METADATA_DISABLED",
                     "AWS_SDK_LOAD_CONFIG", "AWS_CA_BUNDLE", "AWS_DEFAULT_CA_BUNDLE",
                     "AWS_ENDPOINT_URL", "AWS_ENDPOINT_URL_S3", "AWS_ENDPOINT_URL_STS",
                     "AWS_USE_FIPS_ENDPOINT", "AWS_USE_DUALSTACK_ENDPOINT")


class GateError(ValueError):
    pass


def sha256(raw: bytes) -> str:
    return hashlib.sha256(raw).hexdigest()


def canonical_json(value: object) -> bytes:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=True).encode("ascii")


def host_runtime_identity() -> dict:
    def installed(package: str) -> str:
        try:
            return importlib.metadata.version(package)
        except importlib.metadata.PackageNotFoundError:
            return "not-installed"
    return {"platform": platform.system(), "pythonImplementation": sys.implementation.name,
            "pythonVersion": platform.python_version(), "boto3Version": installed("boto3"),
            "botocoreVersion": installed("botocore"), "awscrtVersion": installed("awscrt")}


def parse_utc(value: object) -> datetime:
    if not isinstance(value, str):
        raise GateError("UTC timestamp is required")
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError as exc:
        raise GateError("invalid UTC timestamp") from exc
    if parsed.tzinfo is None or parsed.utcoffset() != timedelta(0):
        raise GateError("timestamp must include UTC offset")
    return parsed.astimezone(timezone.utc)


def exact_baseline(account: str, bucket: str, region: str, kms_arn: str) -> None:
    if (account, bucket, region, kms_arn) != (ACCOUNT, ARTIFACTS_BUCKET, REGION, KMS_ARN):
        raise GateError("public accepted foundation baseline mismatch")


def make_request(*, credential_profile: str, publisher_role_arn: str,
                 infra_source_commit: str, runtime_source_commit: str,
                 runtime_image_digest: str, receipt_output_path: str,
                 generator_source: Path, child_source: Path,
                 now: datetime | None = None, request_id: str | None = None) -> dict:
    """Prepare an exact bounded request; this does not generate or contact anything."""
    now = (now or datetime.now(timezone.utc)).astimezone(timezone.utc)
    if credential_profile != PUBLISHER_PROFILE:
        raise GateError("the exact approved named profile is required")
    if publisher_role_arn != EXISTING_PUBLISHER_ROLE_ARN:
        raise GateError("the exact approved existing account role is required")
    if not GIT_SHA_RE.fullmatch(infra_source_commit) or not GIT_SHA_RE.fullmatch(runtime_source_commit):
        raise GateError("exact adopted infrastructure and runtime source commits are required")
    if not re.fullmatch(r"sha256:[0-9a-f]{64}", runtime_image_digest):
        raise GateError("exact qualified application image digest is required")
    if not receipt_output_path or "\x00" in receipt_output_path:
        raise GateError("a concrete receipt output path is required")
    request_id = request_id or uuid.uuid4().hex
    if not REQUEST_ID_RE.fullmatch(request_id):
        raise GateError("request id must be a lowercase 128-bit hex identifier")
    exact_baseline(ACCOUNT, ARTIFACTS_BUCKET, REGION, KMS_ARN)
    if not generator_source.is_file() or not child_source.is_file():
        raise GateError("reviewed generator and child source files are required")
    return {
        "schema": "scholarchain.emr-tls-publication-request.v3",
        "requestId": request_id,
        "createdAtUtc": now.isoformat().replace("+00:00", "Z"),
        "expiresAtUtc": (now + timedelta(seconds=MAX_APPROVAL_TTL_SECONDS)).isoformat().replace("+00:00", "Z"),
        "account": ACCOUNT,
        "region": REGION,
        "bucket": ARTIFACTS_BUCKET,
        "objectKey": f"artifacts/emr-tls/{request_id}/pem.zip",
        "kmsKeyArn": KMS_ARN,
        "publisherRoleArn": publisher_role_arn,
        "publisherPrincipalBinding": {"kind": "existing-account-role",
                                       "profileName": PUBLISHER_PROFILE,
                                       "roleArn": EXISTING_PUBLISHER_ROLE_ARN,
                                       "permissionScopeClaim": "existing account role; no dedicated least-privilege attachment is claimed"},
        "credentialSource": {"kind": "boto3-explicit-windows-profile", "profileName": credential_profile},
        "hostRuntime": host_runtime_identity(),
        "sourceBindings": {
            "infrastructureCommit": infra_source_commit,
            "runtimeSourceCommit": runtime_source_commit,
            "runtimeImageDigest": runtime_image_digest,
            "hostPublisherSha256": sha256(Path(__file__).read_bytes()),
            "generatorSourceSha256": sha256(generator_source.read_bytes()),
            "childSourceSha256": sha256(child_source.read_bytes()),
        },
        "certificate": {
            "commonName": OHIO_WILDCARD,
            "subjectAlternativeNames": [OHIO_WILDCARD],
            "sanBasis": "candidate inference: match documented Ohio wildcard CN; AWS PEM docs do not specify SAN recipe",
            "cryptoImage": CRYPTO_IMAGE,
            "cryptographyVersion": CRYPTO_VERSION,
            "validityDays": 7,
            "zipEntries": ["privateKey.pem", "certificateChain.pem", "trustedCertificates.pem"],
        },
        "limits": {
            "maxAwsCalls": MAX_AWS_CALLS,
            "maxBundleBytes": MAX_BUNDLE_BYTES,
            "maxTotalBodyBytes": MAX_TOTAL_DATA_BYTES,
            "maxDurationSeconds": MAX_DURATION_SECONDS,
            "maxDockerSeconds": MAX_DOCKER_SECONDS,
            "retryAttempts": 1,
        },
        "receiptOutputPath": str(Path(receipt_output_path).resolve()),
        "versionPinInEmrS3Object": False,
    }


def validate_request(raw: bytes, *, request_path: Path, generator_source: Path,
                     child_source: Path, host_source: Path | None = None,
                     now: datetime | None = None) -> dict:
    now = (now or datetime.now(timezone.utc)).astimezone(timezone.utc)
    try:
        request = json.loads(raw)
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise GateError("invalid request JSON") from exc
    if not isinstance(request, dict) or canonical_json(request) != raw:
        raise GateError("request must be a canonical JSON object")
    if request.get("schema") != "scholarchain.emr-tls-publication-request.v3":
        raise GateError("unsupported request schema")
    exact_baseline(request.get("account"), request.get("bucket"), request.get("region"), request.get("kmsKeyArn"))
    if not REQUEST_ID_RE.fullmatch(str(request.get("requestId", ""))) or request.get("objectKey") != f"artifacts/emr-tls/{request['requestId']}/pem.zip":
        raise GateError("object key must be the exact request-scoped publication key")
    if request.get("publisherRoleArn") != EXISTING_PUBLISHER_ROLE_ARN:
        raise GateError("request must bind the exact approved existing account role")
    principal = request.get("publisherPrincipalBinding")
    expected_principal = {"kind": "existing-account-role", "profileName": PUBLISHER_PROFILE,
                          "roleArn": EXISTING_PUBLISHER_ROLE_ARN,
                          "permissionScopeClaim": "existing account role; no dedicated least-privilege attachment is claimed"}
    if principal != expected_principal:
        raise GateError("existing principal binding differs from the approved account/profile context")
    credential = request.get("credentialSource")
    if credential != {"kind": "boto3-explicit-windows-profile", "profileName": PUBLISHER_PROFILE}:
        raise GateError("credential source must use the exact approved named profile")
    if request.get("hostRuntime") != host_runtime_identity() or request["hostRuntime"].get("platform") != "Windows":
        raise GateError("host Python/Boto3/Botocore/CRT runtime differs from the approved request")
    created = parse_utc(request.get("createdAtUtc"))
    expires = parse_utc(request.get("expiresAtUtc"))
    if expires <= created or (expires - created).total_seconds() > MAX_APPROVAL_TTL_SECONDS or not created <= now < expires:
        raise GateError("request is expired or outside its bounded validity window")
    expected_limits = {"maxAwsCalls": MAX_AWS_CALLS, "maxBundleBytes": MAX_BUNDLE_BYTES,
                       "maxTotalBodyBytes": MAX_TOTAL_DATA_BYTES, "maxDurationSeconds": MAX_DURATION_SECONDS,
                       "maxDockerSeconds": MAX_DOCKER_SECONDS, "retryAttempts": 1}
    if request.get("limits") != expected_limits:
        raise GateError("request limits differ from the enforced source bounds")
    cert = request.get("certificate")
    if not isinstance(cert, dict) or cert.get("commonName") != OHIO_WILDCARD or cert.get("subjectAlternativeNames") != [OHIO_WILDCARD] or cert.get("cryptoImage") != CRYPTO_IMAGE or cert.get("cryptographyVersion") != CRYPTO_VERSION or cert.get("validityDays") != 7:
        raise GateError("certificate generation profile differs from the reviewed Ohio profile")
    source = request.get("sourceBindings")
    if not isinstance(source, dict):
        raise GateError("all source/runtime bindings are required")
    for name in ("hostPublisherSha256", "generatorSourceSha256", "childSourceSha256"):
        if not isinstance(source.get(name), str) or not SHA256_RE.fullmatch(source[name]):
            raise GateError(f"missing source identity: {name}")
    if not isinstance(source.get("infrastructureCommit"), str) or not GIT_SHA_RE.fullmatch(source["infrastructureCommit"]):
        raise GateError("exact adopted infrastructure source commit required")
    if not isinstance(source.get("runtimeSourceCommit"), str) or not GIT_SHA_RE.fullmatch(source["runtimeSourceCommit"]):
        raise GateError("exact runtime source commit required")
    if not isinstance(source.get("runtimeImageDigest"), str) or not re.fullmatch(r"sha256:[0-9a-f]{64}", source["runtimeImageDigest"]):
        raise GateError("qualified runtime image digest required")
    if source["generatorSourceSha256"] != sha256(generator_source.read_bytes()) or source["childSourceSha256"] != sha256(child_source.read_bytes()):
        raise GateError("generator source bytes differ from reviewed request")
    host_source = host_source or Path(__file__)
    if source["hostPublisherSha256"] != sha256(host_source.read_bytes()):
        raise GateError("host publisher source bytes differ from reviewed request")
    if request.get("receiptOutputPath") != str(Path(request.get("receiptOutputPath", "")).resolve()):
        raise GateError("receipt path must be absolute and canonical")
    return request


def validate_approval(request_raw: bytes, approval_raw: bytes, expected_approval_sha256: str,
                      *, now: datetime | None = None) -> tuple[dict, str]:
    now = (now or datetime.now(timezone.utc)).astimezone(timezone.utc)
    if not SHA256_RE.fullmatch(expected_approval_sha256) or sha256(approval_raw) != expected_approval_sha256:
        raise GateError("authorization record bytes do not match the externally supplied exact hash")
    try:
        approval = json.loads(approval_raw)
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise GateError("invalid authorization record JSON") from exc
    if not isinstance(approval, dict) or canonical_json(approval) != approval_raw:
        raise GateError("authorization record must be canonical JSON")
    schema = approval.get("schema")
    if schema == "scholarchain.emr-tls-human-approval.v1":
        decision = "APPROVE_EXACT_REQUEST"
        reference_key = "humanApprovalReference"
        kind = "HUMAN_EXACT_REQUEST_APPROVAL"
    elif schema == "scholarchain.emr-tls-coordinator-authorization.v1":
        decision = "COORDINATOR_AUTHORIZE_EXACT_REQUEST"
        reference_key = "coordinatorAuthorizationReference"
        kind = "COORDINATOR_EXACT_REQUEST_AUTHORIZATION"
    else:
        raise GateError("unsupported exact-request authorization record")
    expected_keys = {"schema", "decision", "requestSha256", reference_key,
                     "issuedAtUtc", "expiresAtUtc", "limits"}
    if set(approval) != expected_keys or approval.get("decision") != decision:
        raise GateError("authorization record has an invalid schema or effect scope")
    if approval.get("requestSha256") != sha256(request_raw):
        raise GateError("authorization record is bound to another request")
    if not isinstance(approval.get(reference_key), str) or not approval[reference_key].strip():
        raise GateError("exact-request authorization reference is required")
    issued = parse_utc(approval.get("issuedAtUtc"))
    expires = parse_utc(approval.get("expiresAtUtc"))
    if expires <= issued or (expires - issued).total_seconds() > MAX_APPROVAL_TTL_SECONDS or not issued <= now < expires:
        raise GateError("authorization is expired or outside its bounded window")
    if approval.get("limits") != {"maxAwsCalls": MAX_AWS_CALLS, "maxBundleBytes": MAX_BUNDLE_BYTES,
                                   "maxTotalBodyBytes": MAX_TOTAL_DATA_BYTES, "maxDurationSeconds": MAX_DURATION_SECONDS,
                                   "maxDockerSeconds": MAX_DOCKER_SECONDS, "retryAttempts": 1}:
        raise GateError("authorization must explicitly accept every enforced call/byte/time bound")
    approval["_validatedAuthorizationKind"] = kind
    approval["_validatedAuthorizationReference"] = approval[reference_key]
    return approval, expected_approval_sha256


def _docker_env() -> dict[str, str]:
    env = {k: v for k, v in os.environ.items() if k in ("PATH", "SYSTEMROOT", "TEMP", "TMP")}
    if not env.get("PATH"):
        raise GateError("Docker executable path unavailable")
    return env


def _docker_call(args: list[str], *, timeout: int = 20) -> subprocess.CompletedProcess:
    return subprocess.run(["docker", "--host", WINDOWS_DOCKER_HOST, *args],
                          capture_output=True, timeout=timeout, env=_docker_env(), check=False)


def verify_local_image(*, runner=_docker_call) -> None:
    if os.name != "nt":
        raise GateError("the approved crypto publisher runs on the Windows Boto3 host")
    image_id = runner(["image", "inspect", "--format", "{{.Id}}", CRYPTO_IMAGE], timeout=20)
    envs = runner(["image", "inspect", "--format", "{{json .Config.Env}}", CRYPTO_IMAGE], timeout=20)
    if image_id.returncode != 0 or envs.returncode != 0:
        raise GateError("pinned crypto image ID is not locally inspectable; pull is forbidden")
    try:
        observed_image_id = image_id.stdout.decode("utf-8").strip()
        image_env = json.loads(envs.stdout.decode("utf-8"))
    except Exception as exc:
        raise GateError("local image identity output is malformed") from exc
    if observed_image_id != CRYPTO_IMAGE:
        raise GateError("local image ID does not match the exact reviewed image ID")
    if not isinstance(image_env, list) or any(isinstance(item, str) and item.split("=", 1)[0].startswith("AWS_") for item in image_env):
        raise GateError("crypto image contains AWS environment variables; refusing child execution")


def inspect_bundle(raw: bytes) -> dict:
    if not isinstance(raw, bytes) or not 0 < len(raw) <= MAX_BUNDLE_BYTES:
        raise GateError("generated PEM ZIP is empty or exceeds the 2 MiB limit")
    try:
        with zipfile.ZipFile(io.BytesIO(raw)) as archive:
            entries = archive.infolist()
            names = [item.filename for item in entries]
            if len(names) != len(set(names)) or not REQUIRED_ZIP.issubset(names) or set(names) - REQUIRED_ZIP - OPTIONAL_ZIP:
                raise GateError("generated PEM ZIP member list is invalid")
            for item in entries:
                mode = (item.external_attr >> 16) & 0xFFFF
                if item.is_dir() or item.flag_bits & 1 or item.file_size <= 0 or item.file_size > MAX_BUNDLE_BYTES or ".." in item.filename.split("/") or "/" in item.filename or "\\" in item.filename or (mode and (mode & 0o170000) == 0o120000):
                    raise GateError("generated PEM ZIP contains an unsafe member")
                content = archive.read(item.filename)
                if not content:
                    raise GateError("generated PEM ZIP contains an empty member")
                del content
    except (OSError, zipfile.BadZipFile, RuntimeError) as exc:
        raise GateError("generated PEM ZIP failed integrity checks") from exc
    return {"bundleSha256": sha256(raw), "bundleBytes": len(raw), "zipEntries": sorted(names)}


def parse_child_frame(frame: bytes, *, now: datetime | None = None) -> tuple[bytes, dict]:
    now = (now or datetime.now(timezone.utc)).astimezone(timezone.utc)
    if not isinstance(frame, bytes) or len(frame) < 5 or len(frame) > MAX_FRAME_BYTES:
        raise GateError("crypto child frame is empty or over the output bound")
    meta_len = struct.unpack("!I", frame[:4])[0]
    if not 1 <= meta_len <= 16384 or 4 + meta_len >= len(frame):
        raise GateError("crypto child frame header is invalid")
    try:
        metadata = json.loads(frame[4:4 + meta_len])
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise GateError("crypto child metadata is invalid") from exc
    if not isinstance(metadata, dict) or canonical_json(metadata) != frame[4:4 + meta_len]:
        raise GateError("crypto child metadata is not canonical")
    bundle = frame[4 + meta_len:]
    observed = inspect_bundle(bundle)
    for key, value in observed.items():
        if metadata.get(key) != value:
            raise GateError("crypto child metadata does not match output bytes")
    if (metadata.get("requiredCryptoRuntimeImage") != CRYPTO_IMAGE
            or metadata.get("cryptoVersion") != CRYPTO_VERSION
            or metadata.get("hostnamePattern") != OHIO_WILDCARD
            or metadata.get("subjectAlternativeNames") != [OHIO_WILDCARD]
            or metadata.get("hostnamePatternBasis") != "CN documented by EMR; identical SAN is candidate inference"
            or metadata.get("validityDays") != 7
            or not isinstance(metadata.get("caFingerprintSha256"), str)
            or not SHA256_RE.fullmatch(metadata["caFingerprintSha256"])
            or not isinstance(metadata.get("serverFingerprintSha256"), str)
            or not SHA256_RE.fullmatch(metadata["serverFingerprintSha256"])):
        raise GateError("crypto child identity or certificate profile mismatch")
    not_after = parse_utc(metadata.get("notAfterUtc"))
    if not now < not_after <= now + timedelta(days=7, minutes=5):
        raise GateError("certificate validity exceeds the reviewed lifetime")
    return bundle, metadata


def generate_in_pinned_child(request: dict, generator_source: Path, child_source: Path,
                             *, runner=_docker_call, image_verified: bool = False) -> tuple[bytes, dict]:
    if not image_verified:
        verify_local_image(runner=runner)
    if sha256(Path(__file__).read_bytes()) != request["sourceBindings"]["hostPublisherSha256"]:
        raise GateError("host publisher source changed after approval")
    # Only public, hash-bound source files are copied to host temp. PEM bytes
    # are emitted once into parent-process memory; they are never written here.
    with tempfile.TemporaryDirectory(prefix="scholarchain-emr-tls-code-") as source_dir:
        source_dir = Path(source_dir)
        gen_copy = source_dir / "generator.py"
        child_copy = source_dir / "child.py"
        gen_copy.write_bytes(generator_source.read_bytes())
        child_copy.write_bytes(child_source.read_bytes())
        if sha256(gen_copy.read_bytes()) != request["sourceBindings"]["generatorSourceSha256"] or sha256(child_copy.read_bytes()) != request["sourceBindings"]["childSourceSha256"]:
            raise GateError("source copy changed after approval")
        cidfile = source_dir / "container-id.txt"
        args = ["run", "--cidfile", str(cidfile), "--rm", "--pull=never", "--network", "none",
                "--read-only", "--user", "65534:65534", "--memory", "256m", "--cpus", "1",
                "--pids-limit", "32", "--security-opt", "no-new-privileges:true", "--cap-drop", "ALL",
                "--tmpfs", "/tmp:rw,noexec,nosuid,nodev,size=8m,mode=700",
                "--mount", f"type=bind,source={gen_copy},target=/source/generator.py,readonly",
                "--mount", f"type=bind,source={child_copy},target=/source/child.py,readonly",
                "--entrypoint", "python3", CRYPTO_IMAGE, "/source/child.py",
                "--generator", "/source/generator.py",
                "--generator-sha256", request["sourceBindings"]["generatorSourceSha256"],
                "--child-sha256", request["sourceBindings"]["childSourceSha256"],
                "--validity-days", "7"]
        try:
            result = runner(args, timeout=MAX_DOCKER_SECONDS)
        except subprocess.TimeoutExpired as exc:
            if cidfile.exists():
                cid = cidfile.read_text(encoding="ascii").strip()
                if re.fullmatch(r"[0-9a-f]{12,64}", cid):
                    runner(["kill", cid], timeout=10)
                    runner(["rm", "--force", cid], timeout=10)
            raise GateError("crypto child exceeded the approved runtime deadline") from exc
        if result.returncode != 0:
            raise GateError("crypto child failed; raw stderr suppressed")
        if len(result.stdout) > MAX_FRAME_BYTES:
            raise GateError("crypto child exceeded the approved stdout byte limit")
        return parse_child_frame(result.stdout)


def _read_stream_limited(body, max_bytes: int) -> bytes:
    try:
        chunks = []
        size = 0
        while True:
            chunk = body.read(min(64 * 1024, max_bytes + 1 - size))
            if not chunk:
                break
            size += len(chunk)
            if size > max_bytes:
                raise GateError("S3 readback exceeded the approved byte limit")
            chunks.append(chunk)
        return b"".join(chunks)
    finally:
        close = getattr(body, "close", None)
        if callable(close):
            close()


def _write_receipt(path: str, value: dict) -> None:
    # Receipt contains public metadata/hashes only, never PEM/private-key bytes.
    target = Path(path)
    target.parent.mkdir(parents=True, exist_ok=True)
    raw = canonical_json(value) + b"\n"
    temp = target.with_name(target.name + ".tmp")
    try:
        temp.write_bytes(raw)
        os.replace(temp, target)
    finally:
        try:
            temp.unlink(missing_ok=True)
        except OSError:
            pass


def _make_aws_session(profile_name: str):
    try:
        import boto3
        from botocore.config import Config
    except ImportError as exc:
        raise GateError("the preinstalled Windows Boto3 SDK is unavailable") from exc
    config = Config(retries={"total_max_attempts": 1, "mode": "standard"}, connect_timeout=5, read_timeout=15)
    session = boto3.Session(profile_name=profile_name, region_name=REGION)
    return (session.client("sts", config=config, endpoint_url=f"https://sts.{REGION}.amazonaws.com"),
            session.client("s3", config=config, endpoint_url=f"https://s3.{REGION}.amazonaws.com"))


def execute_approved_request(request_raw: bytes, approval_raw: bytes, expected_approval_sha256: str,
                             request_path: Path, approval_path: Path, generator_source: Path,
                             child_source: Path, *, aws_session_factory=_make_aws_session,
                             docker_runner=_docker_call, now_fn=lambda: datetime.now(timezone.utc),
                             monotonic_fn=time.monotonic, receipt_writer=_write_receipt) -> dict:
    started = monotonic_fn()
    request = validate_request(request_raw, request_path=request_path, generator_source=generator_source,
                               child_source=child_source, now=now_fn())
    approval, approval_hash = validate_approval(request_raw, approval_raw, expected_approval_sha256, now=now_fn())
    if request.get("receiptOutputPath") != str(Path(request.get("receiptOutputPath", "")).resolve()):
        raise GateError("receipt path is not canonical")
    verify_local_image(runner=docker_runner)
    if any(name in os.environ for name in FORBIDDEN_AWS_ENV):
        raise GateError("ambient AWS environment credential providers are disallowed; use the named approved Boto3 profile")
    sts, s3 = aws_session_factory(request["credentialSource"]["profileName"])
    call_count = 0

    request_expires = parse_utc(request["expiresAtUtc"])
    approval_expires = parse_utc(approval["expiresAtUtc"])

    def call(fn, **kwargs):
        nonlocal call_count
        if (call_count >= MAX_AWS_CALLS or monotonic_fn() - started > MAX_DURATION_SECONDS
                or now_fn() >= request_expires or now_fn() >= approval_expires):
            raise GateError("AWS call count, approval expiry, or overall duration limit exceeded")
        call_count += 1
        try:
            return fn(**kwargs)
        except Exception as exc:
            raise GateError("approved AWS operation failed; SDK diagnostics suppressed") from exc

    expected_role = request["publisherRoleArn"].rsplit("/", 1)[-1]
    identity = call(sts.get_caller_identity)
    expected_caller = re.compile(rf"^arn:aws:sts::{ACCOUNT}:assumed-role/{re.escape(expected_role)}/[A-Za-z0-9+=,.@_-]{{2,64}}$")
    if identity.get("Account") != ACCOUNT or not isinstance(identity.get("Arn"), str) or not expected_caller.fullmatch(identity["Arn"]):
        raise GateError("fresh caller identity does not match the exact approved existing account role")

    # Generation starts only after the exact request/approval/source/image and
    # fresh publisher identity all pass. The child has no AWS/network access.
    bundle, cert_metadata = generate_in_pinned_child(request, generator_source, child_source,
                                                      runner=docker_runner, image_verified=True)
    observed = inspect_bundle(bundle)
    if observed["bundleBytes"] > MAX_BUNDLE_BYTES or observed["bundleBytes"] * 3 > MAX_TOTAL_DATA_BYTES:
        raise GateError("generated bundle exceeds approved byte budget")
    if monotonic_fn() - started > MAX_DURATION_SECONDS or now_fn() >= parse_utc(approval["expiresAtUtc"]):
        raise GateError("approval expired or duration budget elapsed before publication")

    versioning = call(s3.get_bucket_versioning, Bucket=ARTIFACTS_BUCKET, ExpectedBucketOwner=ACCOUNT)
    if versioning.get("Status") != "Enabled":
        raise GateError("artifact bucket Versioning is not Enabled")
    if monotonic_fn() - started > MAX_DURATION_SECONDS or now_fn() >= parse_utc(approval["expiresAtUtc"]):
        raise GateError("approval expired before create-only object publication")

    base_receipt = {
        "schema": "scholarchain.emr-pem-publication-receipt.v2",
        "requestSha256": sha256(request_raw),
        "approvalRecordSha256": approval_hash,
        "requestId": request["requestId"],
        "account": ACCOUNT,
        "region": REGION,
        "bucket": ARTIFACTS_BUCKET,
        "key": request["objectKey"],
        "uri": f"s3://{ARTIFACTS_BUCKET}/{request['objectKey']}",
        "kmsKeyArn": KMS_ARN,
        "publisherRoleArn": request["publisherRoleArn"],
        "authorizationKind": approval["_validatedAuthorizationKind"],
        "authorizationReference": approval["_validatedAuthorizationReference"],
        "bundleSha256": observed["bundleSha256"],
        "bundleBytes": observed["bundleBytes"],
        "zipEntries": observed["zipEntries"],
        "certificateGeneration": cert_metadata,
        "putStatus": "NOT_STARTED",
        "readbackStatus": "NOT_STARTED",
        "emrS3ObjectVersionPin": False,
        "adminOverwriteAndToctouProtection": "NOT_ESTABLISHED",
    }
    put = None
    put_attempted = False
    try:
        base_receipt["putStatus"] = "STARTING"
        receipt_writer(request["receiptOutputPath"], base_receipt)
        put_attempted = True
        put = call(s3.put_object, Bucket=ARTIFACTS_BUCKET, Key=request["objectKey"], Body=bundle,
                   ExpectedBucketOwner=ACCOUNT, IfNoneMatch="*", ChecksumAlgorithm="SHA256",
                   ChecksumSHA256=base64.b64encode(bytes.fromhex(observed["bundleSha256"])).decode("ascii"),
                   ServerSideEncryption="aws:kms", SSEKMSKeyId=KMS_ARN)
        version = put.get("VersionId")
        base_receipt["putStatus"] = "SUCCEEDED"
        base_receipt["versionId"] = version
        base_receipt["readbackStatus"] = "PENDING_OR_INCOMPLETE"
        receipt_writer(request["receiptOutputPath"], base_receipt)
        if monotonic_fn() - started > MAX_DURATION_SECONDS or now_fn() >= request_expires or now_fn() >= approval_expires:
            raise GateError("approval or duration expired after PutObject; partial receipt retained")
        if not isinstance(version, str) or not version or version == "null":
            raise GateError("S3 returned no concrete VersionId")
        if put.get("ServerSideEncryption") != "aws:kms" or put.get("SSEKMSKeyId") != KMS_ARN:
            raise GateError("S3 did not confirm the exact approved SSE-KMS key")

        exact = call(s3.get_object, Bucket=ARTIFACTS_BUCKET, Key=request["objectKey"], VersionId=version,
                     ExpectedBucketOwner=ACCOUNT)
        exact_body = exact.get("Body")
        try:
            if exact.get("VersionId") != version or exact.get("ServerSideEncryption") != "aws:kms" or exact.get("SSEKMSKeyId") != KMS_ARN:
                raise GateError("exact object version/encryption readback metadata mismatch")
            exact_bytes = _read_stream_limited(exact_body, MAX_BUNDLE_BYTES)
        finally:
            close = getattr(exact_body, "close", None)
            if callable(close):
                close()
        if sha256(exact_bytes) != observed["bundleSha256"] or len(exact_bytes) != observed["bundleBytes"]:
            raise GateError("exact object version readback hash/size mismatch")
        if monotonic_fn() - started > MAX_DURATION_SECONDS:
            raise GateError("overall duration limit exceeded after exact-version readback")

        current = call(s3.get_object, Bucket=ARTIFACTS_BUCKET, Key=request["objectKey"],
                       ExpectedBucketOwner=ACCOUNT)
        current_body = current.get("Body")
        try:
            if current.get("VersionId") != version or current.get("ServerSideEncryption") != "aws:kms" or current.get("SSEKMSKeyId") != KMS_ARN:
                raise GateError("current unversioned S3 object differs from approved version/encryption")
            current_bytes = _read_stream_limited(current_body, MAX_BUNDLE_BYTES)
        finally:
            close = getattr(current_body, "close", None)
            if callable(close):
                close()
        if sha256(current_bytes) != observed["bundleSha256"] or len(current_bytes) != observed["bundleBytes"]:
            raise GateError("current unversioned S3 object hash/size mismatch")
        if (call_count != MAX_AWS_CALLS or monotonic_fn() - started > MAX_DURATION_SECONDS
                or now_fn() >= request_expires or now_fn() >= approval_expires):
            raise GateError("AWS call count, approval expiry, or duration bound failed")
        base_receipt.update({"readbackStatus": "PASS", "readbackSha256": observed["bundleSha256"],
                             "readbackBytes": observed["bundleBytes"],
                             "publicationStatus": "COMPLETE_VERSION_AND_CURRENT_OBJECT_READBACK",
                             "awsCallCount": call_count})
        receipt_writer(request["receiptOutputPath"], base_receipt)
        return base_receipt
    except Exception:
        if put is not None or put_attempted:
            base_receipt["putStatus"] = "SUCCEEDED"
            if put is None:
                base_receipt["putStatus"] = "FAILED_OR_UNKNOWN"
            base_receipt["readbackStatus"] = "PENDING_OR_INCOMPLETE"
            base_receipt["awsCallCount"] = call_count
            receipt_writer(request["receiptOutputPath"], base_receipt)
        raise
    finally:
        # Bundle and readback bodies have only existed in memory. Python cannot
        # promise reliable zeroization; never serialize or log these buffers.
        bundle = b""
        if put is not None:
            put = None


def _load_canonical(path: Path) -> bytes:
    raw = path.read_bytes()
    try:
        obj = json.loads(raw)
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise GateError("input record is invalid JSON") from exc
    if not isinstance(obj, dict) or canonical_json(obj) != raw:
        raise GateError("input record must be canonical JSON")
    return raw


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="command", required=True)
    request_cmd = sub.add_parser("prepare-request")
    request_cmd.add_argument("--credential-profile", required=True)
    request_cmd.add_argument("--publisher-role-arn", required=True)
    request_cmd.add_argument("--infra-source-commit", required=True)
    request_cmd.add_argument("--runtime-source-commit", required=True)
    request_cmd.add_argument("--runtime-image-digest", required=True)
    request_cmd.add_argument("--generator-source", type=Path, required=True)
    request_cmd.add_argument("--child-source", type=Path, required=True)
    request_cmd.add_argument("--receipt-output-path", required=True)
    request_cmd.add_argument("--request-output", type=Path, required=True)
    publish_cmd = sub.add_parser("publish-approved")
    publish_cmd.add_argument("--request", type=Path, required=True)
    publish_cmd.add_argument("--approval-record", type=Path, required=True)
    publish_cmd.add_argument("--expected-approval-sha256", required=True)
    publish_cmd.add_argument("--generator-source", type=Path, required=True)
    publish_cmd.add_argument("--child-source", type=Path, required=True)
    args = parser.parse_args()
    try:
        if args.command == "prepare-request":
            request = make_request(credential_profile=args.credential_profile,
                                   publisher_role_arn=args.publisher_role_arn,
                                   infra_source_commit=args.infra_source_commit,
                                   runtime_source_commit=args.runtime_source_commit,
                                   runtime_image_digest=args.runtime_image_digest,
                                   receipt_output_path=args.receipt_output_path,
                                   generator_source=args.generator_source, child_source=args.child_source)
            raw = canonical_json(request)
            args.request_output.parent.mkdir(parents=True, exist_ok=True)
            args.request_output.write_bytes(raw)
            print(json.dumps({"status": "REQUEST_PREPARED_ONLY", "requestSha256": sha256(raw),
                              "expiresAtUtc": request["expiresAtUtc"], "awsCalls": 0,
                              "keyGeneration": False, "publication": False}))
            return 0
        if os.name != "nt":
            raise GateError("publish-approved is limited to the authorized Windows Boto3 host")
        request_raw = _load_canonical(args.request)
        approval_raw = _load_canonical(args.approval_record)
        result = execute_approved_request(request_raw, approval_raw, args.expected_approval_sha256,
                                          args.request, args.approval_record, args.generator_source,
                                          args.child_source)
        print(json.dumps({"status": result["publicationStatus"], "requestId": result["requestId"],
                          "bundleSha256": result["bundleSha256"], "bundleBytes": result["bundleBytes"],
                          "versionId": result["versionId"], "uri": result["uri"],
                          "awsCallCount": result["awsCallCount"]}))
        return 0
    except (GateError, OSError, subprocess.TimeoutExpired):
        print("refused: EMR TLS operation stopped; see sanitized receipt if publication began")
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
