"""Bounded Linux/ECS bootstrap primitives for a future private Phase 15 operator.

This candidate does not launch AWS calls by itself. Production AWS operations are
limited to the explicit versioned S3 object functions below and the unchanged
Phase15 LiveRunner gate supplied by the embedding operator.
"""
from __future__ import annotations

import hashlib
import json
import os
import re
import signal
import stat
import subprocess
import tempfile
import threading
import urllib.request
from pathlib import Path
from typing import Callable


class Refused(ValueError):
    pass


_SHA = re.compile(r"[0-9a-f]{64}")
_REGION = re.compile(r"[a-z]{2}(?:-gov)?-[a-z]+-\d")
_ACCOUNT = re.compile(r"\d{12}")
_FAMILY = re.compile(r"[A-Za-z0-9_-]{1,255}")


def _digest(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as stream:
        for block in iter(lambda: stream.read(1024 * 1024), b""):
            h.update(block)
    return h.hexdigest()


def sanitized_ecs_environment(inherited: dict[str, str], *, expected_region: str,
                              aws_cli_path: str, aws_cli_sha256: str) -> dict[str, str]:
    """Build a deny-by-default Linux task-role CLI environment; never resolve creds here."""
    if not _REGION.fullmatch(expected_region):
        raise Refused("expected_region_invalid")
    if type(aws_cli_path) is not str or not Path(aws_cli_path).is_absolute() or "\x00" in aws_cli_path:
        raise Refused("aws_cli_absolute_path_required")
    if not _SHA.fullmatch(aws_cli_sha256):
        raise Refused("aws_cli_sha256_required")
    cli = Path(aws_cli_path)
    try:
        info = cli.lstat()
    except OSError:
        raise Refused("aws_cli_missing") from None
    if not stat.S_ISREG(info.st_mode) or (os.name != "nt" and not (info.st_mode & 0o111)) or _digest(cli) != aws_cli_sha256:
        raise Refused("aws_cli_identity_mismatch")
    relative = inherited.get("AWS_CONTAINER_CREDENTIALS_RELATIVE_URI")
    match = re.fullmatch(r"/v2/credentials/([A-Za-z0-9_-]{1,256})", relative or "")
    if not match:
        raise Refused("ecs_relative_credentials_uri_invalid")
    # All other inherited variables are intentionally discarded (including FULL_URI,
    # static keys, profiles, endpoint overrides, proxies, and JVM/native injection).
    return {
        "AWS_CONTAINER_CREDENTIALS_RELATIVE_URI": relative,
        "AWS_REGION": expected_region,
        "AWS_DEFAULT_REGION": expected_region,
        "AWS_MAX_ATTEMPTS": "1",
        "AWS_RETRY_MODE": "standard",
        "AWS_CLI_AUTO_PROMPT": "off",
        "AWS_EC2_METADATA_DISABLED": "true",
        "AWS_IGNORE_CONFIGURED_ENDPOINT_URLS": "true",
        "AWS_CONFIG_FILE": "/dev/null",
        "AWS_SHARED_CREDENTIALS_FILE": "/dev/null",
        "AWS_PAGER": "",
        "PATH": str(cli.parent),
        "LANG": "C.UTF-8",
    }


def ecs_metadata_task_url(metadata_uri_v4: str) -> str:
    """Validate the separately injected ECS v4 task metadata base URI."""
    if type(metadata_uri_v4) is not str:
        raise Refused("ecs_metadata_uri_v4_invalid")
    m = re.fullmatch(r"http://169\.254\.170\.2/v4/([A-Za-z0-9._-]{1,256})", metadata_uri_v4 or "")
    if not m:
        raise Refused("ecs_metadata_uri_v4_invalid")
    return "http://169.254.170.2/v4/" + m.group(1) + "/task"


def _read_json_bounded(url: str, *, opener: Callable | None = None, timeout: float = 2.0) -> dict:
    if type(url) is not str or not re.fullmatch(r"http://169\.254\.170\.2/v4/[A-Za-z0-9._-]{1,256}/task", url):
        raise Refused("metadata_url_not_fixed_link_local")
    open_fn = opener or urllib.request.urlopen
    try:
        if opener is None:
            class NoRedirect(urllib.request.HTTPRedirectHandler):
                def redirect_request(self, req, fp, code, msg, headers, newurl): return None
            open_fn = urllib.request.build_opener(urllib.request.ProxyHandler({}), NoRedirect()).open
        with open_fn(url, timeout=timeout) as response:
            raw = response.read(262145)
    except Exception:
        raise Refused("metadata_read_failed") from None
    if len(raw) > 262144:
        raise Refused("metadata_byte_bound")
    try:
        value = json.loads(raw.decode("utf-8"))
    except Exception:
        raise Refused("metadata_json_invalid") from None
    if type(value) is not dict:
        raise Refused("metadata_object_required")
    return value


def verify_task_metadata(metadata: dict, expected: dict) -> dict:
    """Check future human-supplied identity/image bindings; no caller assertion bypass."""
    required = {"account", "region", "clusterArn", "taskDefinitionFamily", "taskDefinitionRevision", "containerName", "imageDigest"}
    if type(expected) is not dict or set(expected) != required:
        raise Refused("expected_task_binding_shape_invalid")
    account, region = expected["account"], expected["region"]
    if not _ACCOUNT.fullmatch(str(account)) or not _REGION.fullmatch(str(region)):
        raise Refused("expected_account_or_region_invalid")
    cluster_arn = expected["clusterArn"]
    cluster_match = re.fullmatch(r"arn:aws:ecs:([a-z0-9-]+):(\d{12}):cluster/([A-Za-z0-9_-]{1,255})", str(cluster_arn))
    if not cluster_match or cluster_match.group(1) != region or cluster_match.group(2) != account:
        raise Refused("expected_cluster_arn_invalid")
    cluster_name = cluster_match.group(3)
    family = expected["taskDefinitionFamily"]
    revision = expected["taskDefinitionRevision"]
    if not isinstance(family, str) or not _FAMILY.fullmatch(family) or not isinstance(revision, str) or not re.fullmatch(r"\d{1,10}", revision):
        raise Refused("expected_task_definition_invalid")
    if not isinstance(expected["containerName"], str) or not re.fullmatch(r"[A-Za-z0-9_-]{1,255}", expected["containerName"]):
        raise Refused("expected_container_invalid")
    image_digest = expected["imageDigest"]
    if not isinstance(image_digest, str) or not re.fullmatch(r"sha256:[0-9a-f]{64}", image_digest):
        raise Refused("expected_image_digest_invalid")
    task_arn = metadata.get("TaskARN")
    family_observed = metadata.get("Family")
    revision_observed = metadata.get("Revision")
    if not isinstance(task_arn, str) or not isinstance(family_observed, str) or not isinstance(revision_observed, str):
        raise Refused("metadata_identity_missing")
    if family_observed != family or revision_observed != revision:
        raise Refused("task_definition_identity_mismatch")
    td_arn = f"arn:aws:ecs:{region}:{account}:task-definition/{family}:{revision}"
    arn = re.fullmatch(r"arn:aws:ecs:([a-z0-9-]+):(\d{12}):task/(?:([A-Za-z0-9_-]+)/)?([A-Za-z0-9-]+)", task_arn)
    if not arn or arn.group(1) != region or arn.group(2) != account:
        raise Refused("task_arn_account_region_mismatch")
    task_arn_cluster = arn.group(3)
    observed_cluster = metadata.get("Cluster")
    if observed_cluster not in (cluster_arn, cluster_name):
        raise Refused("metadata_cluster_mismatch")
    cluster_observation_kind = "cluster_arn" if observed_cluster == cluster_arn else "short_name_bound_to_expected_cluster_arn"
    if task_arn_cluster is not None and task_arn_cluster != cluster_name:
        raise Refused("task_arn_cluster_mismatch")
    containers = metadata.get("Containers")
    if type(containers) is not list:
        raise Refused("metadata_containers_missing")
    rows = [c for c in containers if type(c) is dict and c.get("Name") == expected["containerName"] and c.get("Type") == "NORMAL"]
    if len(rows) != 1:
        raise Refused("metadata_container_binding_missing_or_ambiguous")
    image = rows[0].get("ImageID")
    if image != image_digest:
        raise Refused("metadata_image_digest_mismatch")
    return {"status": "VERIFIED", "taskArn": task_arn, "taskDefinitionArn": td_arn,
            "containerName": expected["containerName"], "imageDigest": image_digest,
            "account": account, "region": region, "clusterArnExpected": cluster_arn,
            "clusterObserved": observed_cluster, "clusterObservationKind": cluster_observation_kind,
            "taskArnClusterName": task_arn_cluster,
            "taskArnClusterBinding": "MATCHED" if task_arn_cluster is not None else "NOT_PRESENT_IN_TASK_ARN"}


def bootstrap_identity(inherited: dict[str, str], *, expected: dict, expected_region: str,
                       aws_cli_path: str, aws_cli_sha256: str,
                       opener: Callable | None = None) -> tuple[dict[str, str], dict]:
    """Validate actual injected ECS endpoints, fetch bounded task metadata, and bind it."""
    relative = inherited.get("AWS_CONTAINER_CREDENTIALS_RELATIVE_URI")
    env = sanitized_ecs_environment(inherited, expected_region=expected_region,
        aws_cli_path=aws_cli_path, aws_cli_sha256=aws_cli_sha256)
    metadata_base = inherited.get("ECS_CONTAINER_METADATA_URI_V4")
    url = ecs_metadata_task_url(metadata_base)
    observed = _read_json_bounded(url, opener=opener)
    binding = verify_task_metadata(observed, expected)
    if binding["region"] != expected_region:
        raise Refused("metadata_expected_region_mismatch")
    if env.get("AWS_CONTAINER_CREDENTIALS_RELATIVE_URI") != relative:
        raise Refused("ecs_task_role_credential_binding_lost")
    return env, binding


def _object_binding(bucket: str, key: str, version_id: str, sha256: str) -> None:
    if not isinstance(bucket, str) or not re.fullmatch(r"[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]", bucket):
        raise Refused("s3_bucket_invalid")
    if not isinstance(key, str) or not key or len(key.encode()) > 1024 or key.startswith("/") or any(p in ("", ".", "..") for p in key.split("/")):
        raise Refused("s3_key_invalid")
    if not isinstance(version_id, str) or version_id == "null" or not re.fullmatch(r"[A-Za-z0-9+=/_.-]{1,1024}", version_id):
        raise Refused("s3_version_id_required")
    if not _SHA.fullmatch(sha256):
        raise Refused("s3_object_sha256_required")


def _bucket_key(bucket: str, key: str) -> None:
    if not isinstance(bucket, str) or not re.fullmatch(r"[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]", bucket):
        raise Refused("s3_bucket_invalid")
    if not isinstance(key, str) or not key or len(key.encode()) > 1024 or key.startswith("/") or any(p in ("", ".", "..") for p in key.split("/")):
        raise Refused("s3_key_invalid")


def _run_cli(cli_path: str, env: dict[str, str], args: list[str], *, runner: Callable | None = None,
             timeout: float = 15.0):
    if timeout <= 0 or timeout > 30:
        raise Refused("aws_cli_deadline_invalid")
    if runner is None:
        out, err, code = _bounded_subprocess([cli_path, *args], env, timeout=timeout)
    else:
        try:
            result = runner([cli_path, *args], env=env, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE,
                            stderr=subprocess.PIPE, timeout=timeout, check=False)
        except Exception:
            raise Refused("aws_cli_execution_failed") from None
        out, err, code = getattr(result, "stdout", b""), getattr(result, "stderr", b""), getattr(result, "returncode", 1)
        if type(out) is not bytes or type(err) is not bytes or len(out) > 65536 or len(err) > 4096:
            raise Refused("aws_cli_output_bound")
    if code != 0:
        raise Refused("aws_cli_nonzero")
    try:
        return json.loads(out.decode("utf-8")) if out else {}
    except Exception:
        raise Refused("aws_cli_json_invalid") from None


def _bounded_subprocess(argv: list[str], env: dict[str, str], *, timeout: float) -> tuple[bytes, bytes, int]:
    """Drain child pipes under hard caps and kill the process group at deadline."""
    try:
        process = subprocess.Popen(argv, env=env, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE,
            stderr=subprocess.PIPE, close_fds=True, start_new_session=(os.name != "nt"),
            creationflags=(getattr(subprocess, "CREATE_NEW_PROCESS_GROUP", 0) if os.name == "nt" else 0))
    except Exception:
        raise Refused("aws_cli_execution_failed") from None
    captured = {"out": bytearray(), "err": bytearray(), "out_bytes": 0, "err_bytes": 0, "overflow": False}
    def drain(stream, key, cap):
        while True:
            block = stream.read(8192)
            if not block: break
            target = captured[key]
            count_key = key + "_bytes"
            captured[count_key] += len(block)
            if len(target) < cap:
                target.extend(block[:cap - len(target)])
            if captured[count_key] > cap:
                captured["overflow"] = True
    threads = [threading.Thread(target=drain, args=(process.stdout, "out", 65536), daemon=True),
               threading.Thread(target=drain, args=(process.stderr, "err", 4096), daemon=True)]
    for thread in threads: thread.start()
    try:
        code = process.wait(timeout=timeout)
    except subprocess.TimeoutExpired:
        try:
            if os.name != "nt": os.killpg(process.pid, signal.SIGKILL)
            else: process.kill()
        except OSError: pass
        process.wait()
        for thread in threads: thread.join(timeout=1)
        process.stdout.close(); process.stderr.close()
        raise Refused("aws_cli_deadline_exceeded")
    for thread in threads: thread.join(timeout=1)
    if any(thread.is_alive() for thread in threads):
        process.stdout.close(); process.stderr.close()
        raise Refused("aws_cli_orphan_pipe")
    process.stdout.close(); process.stderr.close()
    if captured["overflow"]:
        raise Refused("aws_cli_output_bound")
    return bytes(captured["out"]), bytes(captured["err"]), code


def _new_file_outside_git_root(output_dir: str | Path, git_root: str | Path) -> Path:
    out_input = Path(output_dir)
    if out_input.is_symlink():
        raise Refused("local_output_directory_invalid")
    out = out_input.resolve(strict=True)
    root = Path(git_root).resolve(strict=True)
    if out == root or root in out.parents:
        raise Refused("local_evidence_must_be_outside_git_root")
    if not out.is_dir():
        raise Refused("local_output_directory_invalid")
    try:
        private = Path(tempfile.mkdtemp(prefix=".private-operator-", dir=out))
        private.chmod(0o700)
        return private / "object.blob"
    except OSError:
        raise Refused("local_output_directory_create_failed") from None


def _remove_temp(path: Path) -> None:
    try: path.unlink()
    except OSError: pass
    try: path.parent.rmdir()
    except OSError: pass


def load_versioned_input(*, cli_path: str, env: dict[str, str], bucket: str, key: str,
                         version_id: str, expected_sha256: str, output_dir: str | Path,
                         git_root: str | Path, expected_bucket_owner: str,
                         runner: Callable | None = None,
                         max_bytes: int = 1_048_576,
                         expected_sse_kms_key_arn: str | None = None) -> bytes:
    _object_binding(bucket, key, version_id, expected_sha256)
    if not _ACCOUNT.fullmatch(str(expected_bucket_owner)):
        raise Refused("s3_expected_bucket_owner_required")
    if type(max_bytes) is not int or not (1 <= max_bytes <= 1_048_576):
        raise Refused("input_object_max_bytes_invalid")
    path = _new_file_outside_git_root(output_dir, git_root)
    args = ["s3api", "get-object", "--bucket", bucket, "--expected-bucket-owner", expected_bucket_owner,
            "--key", key, "--version-id", version_id, "--range", f"bytes=0-{max_bytes - 1}",
            "--no-cli-pager", str(path)]
    try:
        result = _run_cli(cli_path, env, args, runner=runner)
        if not path.is_file() or path.is_symlink() or path.stat().st_size > max_bytes:
            raise Refused("input_object_byte_bound")
        raw = path.read_bytes()
        content_range = result.get("ContentRange")
        range_match = re.fullmatch(r"bytes 0-(\d+)/(\d+)", content_range or "")
        if (result.get("VersionId") != version_id or result.get("ContentLength") != len(raw)
                or not range_match or int(range_match.group(2)) > max_bytes
                or int(range_match.group(2)) != len(raw) or int(range_match.group(1)) + 1 != len(raw)):
            raise Refused("input_version_or_length_mismatch")
        if expected_sse_kms_key_arn is not None:
            _verify_encryption_metadata(result, expected_sse_kms_key_arn)
        if hashlib.sha256(raw).hexdigest() != expected_sha256:
            raise Refused("input_object_sha256_mismatch")
        return raw
    finally:
        _remove_temp(path)


def validate_launch_manifest(raw: bytes, *, expected: dict) -> dict:
    """Validate a small manifest; approval/request are opaque exact bytes and never logged."""
    if len(raw) > 1_048_576:
        raise Refused("launch_manifest_byte_bound")
    try: m = json.loads(raw.decode("utf-8"))
    except Exception: raise Refused("launch_manifest_json_invalid") from None
    fields = {"schema", "request", "approval", "requestSha256", "approvalSha256", "overrides"}
    if type(m) is not dict or set(m) != fields or m["schema"] != "private-operator-launch-v1":
        raise Refused("launch_manifest_schema_invalid")
    for name in ("request", "approval"):
        if not isinstance(m[name], str) or not m[name].startswith("s3://"):
            raise Refused("launch_manifest_object_binding_invalid")
    for name in ("requestSha256", "approvalSha256"):
        if not isinstance(m[name], str) or not _SHA.fullmatch(m[name]):
            raise Refused("launch_manifest_hash_invalid")
    if type(m["overrides"]) is not dict or len(json.dumps(m["overrides"], separators=(",", ":")).encode()) > 8192:
        raise Refused("launch_manifest_overrides_bound")
    # Allowlisted nonsecret fields only. No AWS identity, credentials, endpoint override,
    # executable/argv, arbitrary URL, or approval assertion can be supplied here.
    allowed = {"requestVersionId", "approvalVersionId", "deadlineSeconds"}
    if set(m["overrides"]) - allowed:
        raise Refused("launch_manifest_override_unknown")
    for k, v in m["overrides"].items():
        if type(v) is not str or len(v.encode()) > 2048 or re.search(r"(?i)token|secret|password|credential|private.?key", k):
            raise Refused("launch_manifest_override_invalid")
        if k == "deadlineSeconds" and not re.fullmatch(r"[1-9]\d{0,3}", v):
            raise Refused("launch_manifest_deadline_invalid")
    for name in ("requestVersionId", "approvalVersionId"):
        value = m["overrides"].get(name)
        if not isinstance(value, str) or not re.fullmatch(r"[A-Za-z0-9+=/_.-]{1,1024}", value):
            raise Refused("launch_manifest_object_version_missing")
    if expected is not None and type(expected) is dict:
        if m["requestSha256"] != expected.get("requestSha256") or m["approvalSha256"] != expected.get("approvalSha256"):
            raise Refused("launch_manifest_gate_hash_mismatch")
    def parse_s3(uri):
        match = re.fullmatch(r"s3://([a-z0-9][a-z0-9.-]{1,61}[a-z0-9])/([^?#]+)", uri)
        if not match or any(part in ("", ".", "..") for part in match.group(2).split("/")):
            raise Refused("launch_manifest_object_binding_invalid")
        return match.group(1), match.group(2)
    request_bucket, request_key = parse_s3(m["request"])
    approval_bucket, approval_key = parse_s3(m["approval"])
    return {"requestUri": m["request"], "approvalUri": m["approval"],
            "requestBucket": request_bucket, "requestKey": request_key,
            "approvalBucket": approval_bucket, "approvalKey": approval_key,
            "requestSha256": m["requestSha256"], "approvalSha256": m["approvalSha256"],
            "requestVersionId": m["overrides"]["requestVersionId"],
            "approvalVersionId": m["overrides"]["approvalVersionId"], "overrides": m["overrides"]}


def fetch_bundle(*, binding: dict, cli_path: str, env: dict[str, str],
                 output_dir: str | Path, git_root: str | Path,
                 runner: Callable | None = None) -> dict:
    """Fetch one pinned manifest and its exact pinned request/approval objects."""
    if type(binding) is not dict or set(binding) != {"bucket", "key", "versionId", "sha256", "requestSha256", "approvalSha256", "expectedAccount"}:
        raise Refused("input_bundle_binding_shape_invalid")
    manifest_raw = load_versioned_input(cli_path=cli_path, env=env, bucket=binding["bucket"],
        key=binding["key"], version_id=binding["versionId"], expected_sha256=binding["sha256"],
        output_dir=output_dir, git_root=git_root, expected_bucket_owner=binding["expectedAccount"], runner=runner)
    manifest = validate_launch_manifest(manifest_raw, expected={"requestSha256": binding["requestSha256"],
                                                                 "approvalSha256": binding["approvalSha256"]})
    request_raw = load_versioned_input(cli_path=cli_path, env=env, bucket=manifest["requestBucket"],
        key=manifest["requestKey"], version_id=manifest["requestVersionId"],
        expected_sha256=manifest["requestSha256"], output_dir=output_dir, git_root=git_root,
        expected_bucket_owner=binding["expectedAccount"], runner=runner)
    approval_raw = load_versioned_input(cli_path=cli_path, env=env, bucket=manifest["approvalBucket"],
        key=manifest["approvalKey"], version_id=manifest["approvalVersionId"],
        expected_sha256=manifest["approvalSha256"], output_dir=output_dir, git_root=git_root,
        expected_bucket_owner=binding["expectedAccount"], runner=runner)
    request_path = _write_new_local(output_dir, git_root, "request", request_raw)
    try:
        approval_path = _write_new_local(output_dir, git_root, "approval", approval_raw)
    except Exception:
        request_path.unlink(missing_ok=True)
        raise
    return {"requestPath": str(request_path), "approvalPath": str(approval_path),
            "requestSha256": manifest["requestSha256"], "approvalSha256": manifest["approvalSha256"],
            "overrides": manifest["overrides"], "bytesFetched": len(manifest_raw) + len(request_raw) + len(approval_raw),
            "manifestBytes": len(manifest_raw)}


def _write_new_local(output_dir: str | Path, git_root: str | Path, label: str, data: bytes) -> Path:
    if len(data) > 1_048_576:
        raise Refused("local_gate_file_byte_bound")
    output_input = Path(output_dir)
    if output_input.is_symlink():
        raise Refused("local_evidence_must_be_outside_git_root")
    base = output_input.resolve(strict=True)
    root = Path(git_root).resolve(strict=True)
    if base == root or root in base.parents or base.is_symlink():
        raise Refused("local_evidence_must_be_outside_git_root")
    for i in range(100):
        path = base / f"phase15-{label}-{os.getpid()}-{i}.json"
        try:
            fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, "O_NOFOLLOW", 0), 0o600)
        except FileExistsError:
            continue
        with os.fdopen(fd, "wb") as stream:
            stream.write(data); stream.flush(); os.fsync(stream.fileno())
        return path
    raise Refused("local_gate_name_exhausted")


def run_approved_phase15(*, request_path: str, approval_path: str, approval_sha256: str,
                         output_path: str, open_session: Callable) -> int:
    """Call the unchanged Phase15 CLI gate with the operator's genuine shared session factory."""
    _sha(approval_sha256, "approval_sha256")
    if not callable(open_session):
        raise Refused("shared_phase14_gate_required")
    from experiments.phase15.live_runner import run_cli
    return run_cli(["--request", request_path, "--approval", approval_path,
                    "--approval-sha256", approval_sha256, "--output", output_path], open_session=open_session)


def export_versioned_evidence(*, cli_path: str, env: dict[str, str], bucket: str, key: str,
                              version_prefix: str, expected_sha256: str, payload: bytes,
                              output_dir: str | Path, git_root: str | Path,
                              expected_bucket_owner: str,
                              kms_key_arn: str, expected_region: str,
                              runner: Callable | None = None) -> dict:
    """Create one immutable evidence object then read back that exact VersionId and hash."""
    _bucket_key(bucket, key)
    _sha(expected_sha256, "evidence_sha256")
    if not _ACCOUNT.fullmatch(str(expected_bucket_owner)):
        raise Refused("s3_expected_bucket_owner_required")
    if not _REGION.fullmatch(str(expected_region)):
        raise Refused("s3_expected_region_required")
    kms_match = re.fullmatch(r"arn:aws:kms:([a-z0-9-]+):(\d{12}):key/([0-9a-fA-F-]{36})", str(kms_key_arn))
    if not kms_match or kms_match.group(1) != expected_region or kms_match.group(2) != expected_bucket_owner:
        raise Refused("s3_kms_key_arn_account_region_invalid")
    if not isinstance(version_prefix, str) or not version_prefix or any(p in ("", ".", "..") for p in version_prefix.strip("/").split("/")):
        raise Refused("evidence_prefix_invalid")
    if not isinstance(key, str) or not key.startswith(version_prefix.rstrip("/") + "/"):
        raise Refused("evidence_prefix_mismatch")
    if len(payload) > 1_048_576 or hashlib.sha256(payload).hexdigest() != expected_sha256:
        raise Refused("evidence_payload_hash_or_size_invalid")
    # Local temp source is O_EXCL and outside the clean source checkout.
    body_path = _new_file_outside_git_root(output_dir, git_root)
    flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, "O_NOFOLLOW", 0)
    fd = os.open(body_path, flags, 0o600)
    put_started = False
    completed = False
    try:
        with os.fdopen(fd, "wb") as f:
            f.write(payload); f.flush(); os.fsync(f.fileno())
        put_started = True
        result = _run_cli(cli_path, env, ["s3api", "put-object", "--bucket", bucket,
            "--expected-bucket-owner", expected_bucket_owner, "--key", key,
            "--body", str(body_path), "--if-none-match", "*", "--server-side-encryption", "aws:kms",
            "--ssekms-key-id", kms_key_arn, "--bucket-key-enabled", "--no-cli-pager"], runner=runner)
        version = result.get("VersionId")
        if not isinstance(version, str) or not version or version == "null":
            raise Refused("evidence_put_version_missing")
        _verify_encryption_metadata(result, kms_key_arn)
        readback = load_versioned_input(cli_path=cli_path, env=env, bucket=bucket, key=key,
            version_id=version, expected_sha256=expected_sha256, output_dir=output_dir,
            git_root=git_root, expected_bucket_owner=expected_bucket_owner,
            runner=runner, max_bytes=1_048_576, expected_sse_kms_key_arn=kms_key_arn)
        completed = True
        return {"status": "VERIFIED", "bucket": bucket, "key": key, "versionId": version,
                "bytes": len(readback), "sha256": expected_sha256,
                "encryption": "aws:kms", "kmsKeyArn": kms_key_arn, "bucketKeyEnabled": True}
    except Exception as exc:
        if put_started:
            journal = {"schema": "private-evidence-export-partial-v1", "status": "UNCONFIRMED",
                       "bucket": bucket, "key": key, "expectedBucketOwner": expected_bucket_owner,
                       "bytes": len(payload), "sha256": expected_sha256, "errorType": type(exc).__name__}
            journal_path = body_path.parent / "partial.json"
            try:
                jfd = os.open(journal_path, flags, 0o600)
                with os.fdopen(jfd, "wb") as stream:
                    stream.write(json.dumps(journal, sort_keys=True, separators=(",", ":")).encode() + b"\n")
                    stream.flush(); os.fsync(stream.fileno())
            except OSError:
                pass
        raise
    finally:
        if completed or not put_started:
            _remove_temp(body_path)


def _sha(value: str, label: str) -> None:
    if not isinstance(value, str) or not _SHA.fullmatch(value):
        raise Refused("invalid_" + label)


def _verify_encryption_metadata(metadata: dict, kms_key_arn: str) -> None:
    if (type(metadata) is not dict or metadata.get("ServerSideEncryption") != "aws:kms"
            or metadata.get("SSEKMSKeyId") != kms_key_arn or metadata.get("BucketKeyEnabled") is not True):
        raise Refused("s3_kms_or_bucket_key_readback_mismatch")
