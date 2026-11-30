"""Fixed Python -c materializer for one approved Phase6 Spark step.

The outer operation supplies the reviewed binding and exact-version refs. The
materializer downloads only the fixed helper, stager, request, and pinned
selector into a private per-run directory before launching the helper.
"""
from __future__ import annotations

import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys
import tempfile
import threading
import time
import zlib
import base64
from datetime import datetime
from urllib.parse import urlsplit

SCHEMA = "scholarchain.phase6-step-bootstrap.v1"
REGION = "us-east-2"
APP_SOURCE = "8edcd46c5dde47e29226bbf38a9de9515f5ffea1"
APP_CANDIDATE = "49ecb766c45d91c0121a5bd246989737f1c82c24e7d8f91a412eb8f6470f840d"
REQUEST_SCHEMA = "scholarchain.phase6-stage-submit-export.v10"
RUN_RE = re.compile(r"run-[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}")
SHA_RE = re.compile(r"[0-9a-f]{64}")
VERSION_RE = re.compile(r"[A-Za-z0-9+=/_.-]{1,1024}")
MAX_BINDING = 16 * 1024
MAX_REQUEST = 2 * 1024 * 1024
MAX_HELPER = 256 * 1024
MAX_STAGER = 256 * 1024
MAX_SELECTOR = 256 * 1024
MAX_TOTAL = MAX_REQUEST + MAX_HELPER + MAX_STAGER + MAX_SELECTOR
DOWNLOAD_TIMEOUT = 180
CHILD_TIMEOUT = 8100
MAX_CHILD_OUTPUT = 65536
MAX_STEP_COMMAND_BYTES = 10240


class Refused(ValueError):
    pass


def require(ok: bool, message: str) -> None:
    if not ok:
        raise Refused(message)


def sha_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for block in iter(lambda: stream.read(65536), b""):
            digest.update(block)
    return digest.hexdigest()


def pairs(pairs):
    result = {}
    for key, value in pairs:
        require(key not in result, "binding_duplicate_key")
        result[key] = value
    return result


def parse(raw: bytes, limit: int, label: str):
    require(len(raw) <= limit, f"{label}_too_large")
    try:
        return json.loads(raw, object_pairs_hook=pairs, parse_constant=lambda _: (_ for _ in ()).throw(Refused("nonfinite_json")))
    except (json.JSONDecodeError, UnicodeDecodeError):
        raise Refused(f"{label}_invalid_json") from None


def validate_ref(ref, account: str, limit: int) -> dict:
    require(type(ref) is dict and set(ref) == {"uri", "versionId", "sha256", "bytes"}, "reference_fields_invalid")
    uri = ref["uri"]
    require(type(uri) is str and len(uri) <= 2048 and "?" not in uri and "#" not in uri and "%" not in uri, "reference_uri_invalid")
    parsed = urlsplit(uri)
    bucket = f"scholarchain-course-artifacts-{account}"
    require(parsed.scheme == "s3" and parsed.netloc == bucket and parsed.path.startswith("/artifacts/"), "reference_scope_invalid")
    key = parsed.path[1:].split("/")
    require(all(part not in ("", ".", "..") for part in key), "reference_key_invalid")
    require(type(ref["versionId"]) is str and VERSION_RE.fullmatch(ref["versionId"]) is not None and ref["versionId"] != "null", "reference_version_invalid")
    require(type(ref["sha256"]) is str and SHA_RE.fullmatch(ref["sha256"]) is not None, "reference_hash_invalid")
    require(type(ref["bytes"]) is int and 0 < ref["bytes"] <= limit, "reference_size_invalid")
    return ref


def validate_binding(value, *, now=None) -> dict:
    fields = {"schema", "account", "region", "clusterId", "runId", "operationId", "sourceCommit",
              "applicationSourceCommit", "candidateSha256", "planSha256", "expiresAtUtc", "helperRef", "stagerRef", "requestRef"}
    require(type(value) is dict and set(value) == fields and value["schema"] == SCHEMA, "binding_fields_invalid")
    account = value["account"]
    require(type(account) is str and re.fullmatch(r"[0-9]{12}", account) is not None and value["region"] == REGION, "account_region_invalid")
    require(type(value["clusterId"]) is str and re.fullmatch(r"j-[A-Za-z0-9]{8,24}", value["clusterId"]) is not None, "cluster_invalid")
    require(type(value["runId"]) is str and RUN_RE.fullmatch(value["runId"]) is not None, "run_id_invalid")
    require(type(value["operationId"]) is str and re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._:-]{0,127}", value["operationId"]) is not None, "operation_id_invalid")
    require(type(value["sourceCommit"]) is str and re.fullmatch(r"[0-9a-f]{40}", value["sourceCommit"]) is not None, "host_source_invalid")
    require(value["applicationSourceCommit"] == APP_SOURCE and value["candidateSha256"] == APP_CANDIDATE, "qualified_application_binding_invalid")
    require(type(value["planSha256"]) is str and SHA_RE.fullmatch(value["planSha256"]) is not None, "plan_digest_invalid")
    try:
        expiry = datetime.fromisoformat(value["expiresAtUtc"].replace("Z", "+00:00"))
        require(expiry.tzinfo is not None and expiry.utcoffset().total_seconds() == 0, "expiry_not_utc")
        expiry_ts = expiry.timestamp()
    except (AttributeError, TypeError, ValueError, OverflowError):
        raise Refused("expiry_invalid") from None
    require((time.time() if now is None else now) < expiry_ts, "binding_expired")
    for field, limit in (("helperRef", MAX_HELPER), ("stagerRef", MAX_STAGER), ("requestRef", MAX_REQUEST)):
        validate_ref(value[field], account, limit)
    refs = [value[k]["uri"] for k in ("helperRef", "stagerRef", "requestRef")]
    require(len(set(refs)) == 3, "references_must_be_distinct")
    total = sum(value[k]["bytes"] for k in ("helperRef", "stagerRef", "requestRef"))
    require(total <= MAX_TOTAL, "binding_total_bytes_exceeded")
    return value


def packed_python_c_args(binding_raw: bytes, source: bytes | None = None) -> list[str]:
    """Build the fixed command-runner arguments and enforce EMR's byte cap."""
    require(len(binding_raw) <= MAX_BINDING, "binding_too_large")
    binding = parse(binding_raw, MAX_BINDING, "binding")
    validate_binding(binding)
    require(json.dumps(binding, sort_keys=True, separators=(",", ":"), ensure_ascii=True).encode() == binding_raw,
            "binding_not_canonical")
    source = Path(__file__).read_bytes() if source is None else source
    packed = base64.b64encode(zlib.compress(source, 9)).decode("ascii")
    code = ("import base64,zlib;exec(compile(zlib.decompress(base64.b64decode('" + packed +
            "')),'phase6_step_bootstrap.py','exec'))")
    args = ["python3", "-c", code, "--binding-json", binding_raw.decode("utf-8")]
    total = len("command-runner.jar") + sum(len(arg.encode("utf-8")) + 1 for arg in args)
    require(total <= MAX_STEP_COMMAND_BYTES, "packed_command_exceeds_emr_10240_byte_limit")
    return args


def clean_env() -> dict[str, str]:
    return {"PATH": os.environ.get("PATH", "/usr/bin:/bin"), "HOME": "/nonexistent",
            "AWS_CONFIG_FILE": "/dev/null", "AWS_SHARED_CREDENTIALS_FILE": "/dev/null",
            "AWS_MAX_ATTEMPTS": "1", "AWS_RETRY_MODE": "standard", "AWS_PAGER": ""}


def fetch(ref: dict, account: str, region: str, path: Path) -> None:
    parsed = urlsplit(ref["uri"])
    key = parsed.path[1:]
    try:
        result = subprocess.run(["aws", "s3api", "get-object", "--bucket", parsed.netloc,
                                 "--key", key, "--version-id", ref["versionId"],
                                 "--expected-bucket-owner", account, "--region", region,
                                 "--no-cli-pager", "--output", "json", str(path)],
                                stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL,
                                stderr=subprocess.DEVNULL, env=clean_env(), timeout=DOWNLOAD_TIMEOUT, check=False)
    except subprocess.TimeoutExpired:
        raise Refused("exact_version_download_timeout_uncertain_no_retry") from None
    except OSError as exc:
        raise Refused(f"exact_version_download_process_error_{exc.errno}") from None
    require(result.returncode == 0, f"exact_version_download_failed_uncertain_no_retry_exit_{result.returncode}")
    info = path.lstat() if path.exists() else None
    require(info is not None and path.is_file() and not path.is_symlink() and info.st_size == ref["bytes"], "materialized_size_mismatch")
    require(sha_file(path) == ref["sha256"], "materialized_digest_mismatch")
    os.chmod(path, 0o600)


def validate_request(raw: bytes, binding: dict) -> dict:
    req = parse(raw, MAX_REQUEST, "request")
    require(type(req) is dict and req.get("schema") == REQUEST_SCHEMA, "request_schema_invalid")
    for key in ("account", "region", "clusterId", "runId", "operationId", "sourceCommit", "applicationSourceCommit", "candidateSha256", "planSha256", "expiresAtUtc"):
        require(req.get(key) == binding[key], f"request_{key}_binding_mismatch")
    require(req.get("toolPins", {}).get("helperSha256") == binding["helperRef"]["sha256"] and
            req.get("toolPins", {}).get("stagerSha256") == binding["stagerRef"]["sha256"], "request_tool_pin_mismatch")
    require(type(req.get("selectorModule")) is dict, "selector_reference_missing")
    validate_ref(req["selectorModule"], binding["account"], MAX_SELECTOR)
    require(req["selectorModule"]["uri"].startswith(f"s3://scholarchain-course-artifacts-{binding['account']}/artifacts/phase15/") and
            req["selectorModule"]["sha256"] == "8cac24e0790e5506c316e564f6e3faf6783b4d2d4115a535ecc44a9eeb4cc0f2", "selector_reference_invalid")
    resolver = req.get("resolverArtifact")
    require(type(resolver) is dict and set(resolver) == {"uri", "versionId", "sha256", "bytes"}, "resolver_reference_invalid")
    validate_ref(resolver, binding["account"], 512 * 1024 * 1024)
    require(resolver["uri"].startswith(f"s3://scholarchain-course-artifacts-{binding['account']}/artifacts/phase15/") and
            resolver["sha256"] == "16f51dce0f45ff7b0b605faa3b7e8514d4cf7e672c0093e56186005b501b05ab" and
            resolver["bytes"] == 10611351, "resolver_reference_pin_invalid")
    limits = req.get("resolverLimits")
    caps = {"maxUncompressedBytes": 536870912, "maxRecords": 1000000,
            "maxFiles": 4096, "maxOutputBytes": 16777216}
    require(type(limits) is dict and set(limits) == set(caps), "resolver_limits_shape_invalid")
    require(all(type(limits[key]) is int and 1 <= limits[key] <= cap for key, cap in caps.items()),
            "resolver_limits_out_of_bounds")
    return req


def run_child(argv: list[str], timeout: int):
    require(os.name == "posix", "phase6_materializer_requires_linux_process_groups")
    try:
        proc = subprocess.Popen(argv, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                                env=clean_env(), start_new_session=True, close_fds=True)
    except OSError:
        raise Refused("phase6_child_launch_failed") from None
    buffers = [bytearray(), bytearray()]
    overflow = threading.Event()
    errors = []

    def drain(pipe, index):
        try:
            while True:
                room = MAX_CHILD_OUTPUT - len(buffers[index]) + 1
                block = pipe.read(min(4096, max(1, room)))
                if not block:
                    return
                buffers[index].extend(block[:max(0, room)])
                if len(block) > room or len(buffers[index]) > MAX_CHILD_OUTPUT:
                    overflow.set()
                    return
        except OSError as exc:
            errors.append(exc)

    readers = [threading.Thread(target=drain, args=(proc.stdout, 0), daemon=True),
               threading.Thread(target=drain, args=(proc.stderr, 1), daemon=True)]
    for reader in readers:
        reader.start()
    end = time.monotonic() + timeout
    try:
        while proc.poll() is None and not overflow.is_set() and time.monotonic() < end:
            time.sleep(0.05)
        if proc.poll() is None:
            try:
                os.killpg(proc.pid, signal.SIGTERM)
                proc.wait(timeout=2)
            except (OSError, subprocess.TimeoutExpired):
                try:
                    os.killpg(proc.pid, signal.SIGKILL)
                except OSError:
                    pass
                try:
                    proc.wait(timeout=2)
                except subprocess.TimeoutExpired:
                    raise Refused("phase6_child_cleanup_uncertain_no_retry") from None
            if overflow.is_set():
                raise Refused("phase6_child_output_exceeded_no_retry")
            raise Refused("phase6_child_timeout_uncertain_no_retry")
        for reader in readers:
            reader.join(timeout=2)
        require(not any(reader.is_alive() for reader in readers), "phase6_child_output_cleanup_uncertain_no_retry")
        require(not overflow.is_set() and not errors, "phase6_child_output_exceeded_no_retry")
        return proc.returncode, bytes(buffers[0]), bytes(buffers[1])
    finally:
        if proc.poll() is None:
            try:
                os.killpg(proc.pid, signal.SIGKILL)
                proc.wait(timeout=2)
            except (OSError, subprocess.TimeoutExpired):
                pass
        for pipe in (proc.stdout, proc.stderr):
            if pipe:
                pipe.close()
        for reader in readers:
            reader.join(timeout=2)


def run(binding_raw: bytes, *, now=None, fetcher=None, child_runner=None) -> int:
    require(len(binding_raw) <= MAX_BINDING, "binding_too_large")
    binding = validate_binding(parse(binding_raw, MAX_BINDING, "binding"), now=now)
    require(json.dumps(binding, sort_keys=True, separators=(",", ":"), ensure_ascii=True).encode() == binding_raw, "binding_not_canonical")
    deadline = min(time.monotonic() + CHILD_TIMEOUT, _expiry(binding["expiresAtUtc"]) - time.time() + time.monotonic())
    root = Path(tempfile.mkdtemp(prefix=f"phase6-{binding['runId']}-", dir="/tmp"))
    os.chmod(root, 0o700)
    try:
        bin_dir = root / "bin"
        request_dir = root / "phase6" / binding["runId"]
        bin_dir.mkdir(mode=0o700)
        request_dir.mkdir(parents=True, mode=0o700)
        helper = bin_dir / "phase6_stage_submit_export.py"
        stager = bin_dir / "stage_hdfs_bundle.py"
        request = request_dir / "execution-request.json"
        fetch_object = fetch if fetcher is None else fetcher
        fetch_object(binding["helperRef"], binding["account"], binding["region"], helper)
        fetch_object(binding["stagerRef"], binding["account"], binding["region"], stager)
        fetch_object(binding["requestRef"], binding["account"], binding["region"], request)
        request_raw = request.read_bytes()
        req = validate_request(request_raw, binding)
        require(json.dumps(req, sort_keys=True, separators=(",", ":"), ensure_ascii=True).encode() == request_raw, "request_not_canonical")
        require(sum(binding[k]["bytes"] for k in ("helperRef", "stagerRef", "requestRef")) + req["selectorModule"]["bytes"] <= MAX_TOTAL,
                "materialized_total_bytes_exceeded")
        selector = bin_dir / "phase6_pair_selector_pinned.py"
        fetch_object(req["selectorModule"], binding["account"], binding["region"], selector)
        require(time.monotonic() < deadline, "materialization_deadline_expired")
        argv = [sys.executable, str(helper), "--request", str(request), "--request-sha256", binding["requestRef"]["sha256"], "--execute"]
        remaining = max(1, int(deadline - time.monotonic()))
        try:
            if child_runner is None:
                child = subprocess.CompletedProcess(argv, *run_child(argv, remaining))
            else:
                child = child_runner(argv, remaining)
        except (OSError, subprocess.TimeoutExpired):
            raise Refused("phase6_child_failed_uncertain_no_retry") from None
        require(len(child.stdout) <= 65536 and len(child.stderr) <= 65536, "phase6_child_output_exceeded")
        if child.stdout:
            sys.stdout.buffer.write(child.stdout)
            sys.stdout.buffer.flush()
        if child.returncode != 0:
            if child.stderr:
                sys.stderr.buffer.write(child.stderr)
                sys.stderr.buffer.flush()
            return child.returncode
        return 0
    finally:
        shutil.rmtree(root)


def _expiry(value: str) -> float:
    parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    require(parsed.tzinfo is not None and parsed.utcoffset().total_seconds() == 0, "expiry_not_utc")
    return parsed.timestamp()


def main(argv=None, *, fetcher=None, child_runner=None) -> int:
    import argparse
    parser = argparse.ArgumentParser()
    parser.add_argument("--binding-json", required=True)
    args = parser.parse_args(argv)
    try:
        raw = args.binding_json.encode("utf-8")
        return run(raw, fetcher=fetcher, child_runner=child_runner)
    except (Refused, OSError, ValueError, subprocess.SubprocessError) as exc:
        print(json.dumps({"status": "REFUSED", "reason": str(exc)}, sort_keys=True), file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
