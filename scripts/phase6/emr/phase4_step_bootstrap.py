"""Fixed Python -c payload for one approved Phase4 EMR command-runner step.

The deployment operation must embed these exact bytes in its closed argv
contract. The JSON argument is an existing approved operation/request binding,
not a new authorization token or approval file.
"""
from __future__ import annotations

import hashlib
import json
import os
from pathlib import Path
import re
import signal
import shutil
import subprocess
import sys
import tempfile
import threading
import time
from datetime import datetime, timezone
from urllib.parse import urlsplit

MAX_REQUEST_BYTES = 16 * 1024 * 1024
MAX_SMALL_BYTES = 2 * 1024 * 1024
MAX_JAR_BYTES = 2 * 1024**3
MAX_TOTAL_BYTES = 2 * 1024**3
DOWNLOAD_TIMEOUT = 180
HELPER_TIMEOUT = 1800
TOTAL_TIMEOUT = 2340
ACCOUNT_RE = re.compile(r"[0-9]{12}")
SHA_RE = re.compile(r"[0-9a-f]{64}")
RUN_RE = re.compile(r"run-[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}")
VERSION_RE = re.compile(r"[A-Za-z0-9+=/_.-]{1,1024}")
ARTIFACT_ROLE = "phase4-execution-archive"
YARN_HDFS_URI = "hdfs:///tmp/scholarchain-phase6/runtime/sha256/42b6c92f8b181d36b127ccb2112867ff8841a057000e834344636f1035e4ed27/spark-yarn-jars-3.5.7-scala2.13.zip"


class Refused(Exception):
    pass


def require(ok: bool, message: str) -> None:
    if not ok:
        raise Refused(message)


def unique_pairs(pairs):
    obj = {}
    for key, value in pairs:
        if key in obj:
            raise Refused("binding_duplicate_key")
        obj[key] = value
    return obj


def reject_constant(_value):
    raise Refused("binding_nonfinite_number")


def sha_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        for block in iter(lambda: f.read(65536), b""):
            h.update(block)
    return h.hexdigest()


def validate_ref(ref: object, *, account: str, max_bytes: int) -> dict:
    require(isinstance(ref, dict) and set(ref) == {"uri", "versionId", "sha256", "bytes"}, "reference_shape_invalid")
    uri = ref["uri"]
    require(isinstance(uri, str) and "?" not in uri and "#" not in uri, "reference_uri_invalid")
    parsed = urlsplit(uri)
    expected_bucket = f"scholarchain-course-artifacts-{account}"
    require(parsed.scheme == "s3" and parsed.netloc == expected_bucket and parsed.path.startswith("/artifacts/"), "reference_bucket_or_prefix_invalid")
    key = parsed.path[1:]
    require(all(x not in ("", ".", "..") for x in key.split("/")) and "*" not in key, "reference_key_invalid")
    require(isinstance(ref["versionId"], str) and VERSION_RE.fullmatch(ref["versionId"]) is not None and ref["versionId"] != "null", "reference_version_invalid")
    require(isinstance(ref["sha256"], str) and SHA_RE.fullmatch(ref["sha256"]) is not None, "reference_hash_invalid")
    require(type(ref["bytes"]) is int and 0 < ref["bytes"] <= max_bytes, "reference_size_invalid")
    return ref


def validate_binding(binding: object, *, now: float | None = None) -> dict:
    keys = {"schema", "account", "region", "clusterId", "runId", "operationId", "sourceCommit", "planSha256", "expiresAtUtc", "helper", "stager", "request", "runtimeArchive", "runtimeStageManifest"}
    require(isinstance(binding, dict) and set(binding) == keys, "binding_fields_invalid")
    require(binding["schema"] == "scholarchain.phase4-bootstrap-binding.v2", "binding_schema_invalid")
    account = binding["account"]
    require(isinstance(account, str) and ACCOUNT_RE.fullmatch(account) is not None and binding["region"] == "us-east-2", "account_or_region_invalid")
    require(isinstance(binding["clusterId"], str) and re.fullmatch(r"j-[A-Za-z0-9]{8,24}", binding["clusterId"]) is not None, "cluster_binding_invalid")
    run_id = binding["runId"]
    require(isinstance(run_id, str) and RUN_RE.fullmatch(run_id) is not None, "run_binding_invalid")
    require(isinstance(binding["operationId"], str) and re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._:-]{0,127}", binding["operationId"]) is not None, "operation_binding_invalid")
    require(isinstance(binding["sourceCommit"], str) and re.fullmatch(r"[0-9a-f]{40}", binding["sourceCommit"]) is not None, "source_commit_invalid")
    require(isinstance(binding["planSha256"], str) and SHA_RE.fullmatch(binding["planSha256"]) is not None, "plan_hash_invalid")
    try:
        expiry = datetime.fromisoformat(binding["expiresAtUtc"].replace("Z", "+00:00"))
        require(expiry.tzinfo is not None and expiry.utcoffset().total_seconds() == 0, "expiry_must_be_utc")
        expiry_ts = expiry.timestamp()
    except (AttributeError, TypeError, ValueError, OverflowError):
        raise Refused("expiry_invalid") from None
    require((now if now is not None else time.time()) < expiry_ts, "binding_expired")
    binding["helper"] = validate_ref(binding["helper"], account=account, max_bytes=MAX_SMALL_BYTES)
    binding["stager"] = validate_ref(binding["stager"], account=account, max_bytes=MAX_SMALL_BYTES)
    binding["request"] = validate_ref(binding["request"], account=account, max_bytes=MAX_REQUEST_BYTES)
    require(binding["helper"]["uri"] != binding["stager"]["uri"] and binding["request"]["uri"] not in (binding["helper"]["uri"], binding["stager"]["uri"]), "references_must_be_distinct")
    runtime = binding["runtimeArchive"]
    require(isinstance(runtime, dict) and set(runtime) == {"uri", "versionId", "sha256", "bytes", "hdfsUri"}, "runtime_archive_binding_invalid")
    runtime_ref = {key: runtime[key] for key in ("uri", "versionId", "sha256", "bytes")}
    binding["runtimeArchive"] = validate_ref(runtime_ref, account=account, max_bytes=MAX_JAR_BYTES)
    binding["runtimeArchive"]["hdfsUri"] = runtime["hdfsUri"]
    require(runtime["hdfsUri"] == YARN_HDFS_URI, "runtime_archive_destination_invalid")
    manifest = binding["runtimeStageManifest"]
    manifest_keys = {"schemaVersion", "mode", "account", "region", "bucket", "runId", "hdfsRoot", "maxTotalBytes", "objects"}
    require(isinstance(manifest, dict) and set(manifest) == manifest_keys, "runtime_manifest_shape_invalid")
    require(manifest["schemaVersion"] == 1 and manifest["mode"] == "phase4-exact-version-hdfs-stage"
            and manifest["account"] == account and manifest["region"] == binding["region"]
            and manifest["runId"] == run_id and manifest["bucket"] == urlsplit(runtime["uri"]).netloc,
            "runtime_manifest_context_invalid")
    require(manifest["hdfsRoot"] == runtime["hdfsUri"].rsplit("/", 1)[0]
            and type(manifest["maxTotalBytes"]) is int and runtime["bytes"] <= manifest["maxTotalBytes"] <= MAX_TOTAL_BYTES,
            "runtime_manifest_bounds_invalid")
    rows = manifest["objects"]
    require(isinstance(rows, list) and len(rows) == 1 and isinstance(rows[0], dict)
            and set(rows[0]) == {"role", "uri", "versionId", "destination", "relativePath", "sha256", "bytes"},
            "runtime_manifest_object_invalid")
    row = rows[0]
    require(row["role"] == "approved-yarn-runtime-archive" and row["uri"] == runtime["uri"]
            and row["versionId"] == runtime["versionId"] and row["sha256"] == runtime["sha256"]
            and type(row["bytes"]) is int and row["bytes"] == runtime["bytes"]
            and row["destination"] == runtime["hdfsUri"] and row["relativePath"] == runtime["hdfsUri"].rsplit("/", 1)[-1],
            "runtime_manifest_object_binding_invalid")
    return binding


def clean_env() -> dict[str, str]:
    # AWS SDK/CLI can use only the EMR instance profile provider.
    return {"PATH": os.environ.get("PATH", "/usr/bin:/bin"), "HOME": "/nonexistent",
            "AWS_CONFIG_FILE": "/dev/null", "AWS_SHARED_CREDENTIALS_FILE": "/dev/null",
            "AWS_MAX_ATTEMPTS": "1", "AWS_RETRY_MODE": "standard", "AWS_PAGER": ""}


def fetch(ref: dict, account: str, region: str, target: Path) -> None:
    parsed = urlsplit(ref["uri"])
    key = parsed.path[1:]
    try:
        cp = subprocess.run(["aws", "s3api", "get-object", "--bucket", parsed.netloc, "--key", key,
                             "--version-id", ref["versionId"], "--expected-bucket-owner", account,
                             "--region", region, "--no-cli-pager", "--output", "json", str(target)],
                            stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
                            env=clean_env(), timeout=DOWNLOAD_TIMEOUT, check=False)
    except subprocess.TimeoutExpired:
        raise Refused("exact_version_materialization_timeout_uncertain_no_retry") from None
    except OSError:
        raise Refused("aws_cli_unavailable") from None
    require(cp.returncode == 0, "exact_version_materialization_failed")
    info = target.lstat() if target.exists() else None
    require(info is not None and target.is_file() and not target.is_symlink() and info.st_size == ref["bytes"], "materialized_object_size_or_type_mismatch")
    require(sha_file(target) == ref["sha256"], "materialized_object_hash_mismatch")
    os.chmod(target, 0o600)


def run_bounded(argv: list[str], timeout: int, *, env: dict[str, str], output_limit: int = 32768) -> tuple[int, bytes, bytes]:
    try:
        proc = subprocess.Popen(argv, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                                env=env, start_new_session=True, close_fds=True)
    except OSError:
        raise Refused("phase4_helper_launch_failed") from None
    out = [bytearray(), bytearray()]
    overflow = [False, False]
    def drain(pipe, index):
        while True:
            block = pipe.read(4096)
            if not block:
                return
            room = output_limit - len(out[index])
            if room > 0:
                out[index].extend(block[:room])
            if len(block) > room:
                overflow[index] = True
    readers = [threading.Thread(target=drain, args=(proc.stdout, 0), daemon=True),
               threading.Thread(target=drain, args=(proc.stderr, 1), daemon=True)]
    for reader in readers:
        reader.start()
    try:
        try:
            code = proc.wait(timeout=timeout)
        except subprocess.TimeoutExpired:
            try:
                if hasattr(os, "killpg"):
                    os.killpg(proc.pid, signal.SIGTERM)
                else:
                    proc.terminate()
            except OSError:
                try:
                    proc.terminate()
                except OSError:
                    pass
            try:
                proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                try:
                    if hasattr(os, "killpg"):
                        os.killpg(proc.pid, signal.SIGKILL)
                    else:
                        proc.kill()
                except OSError:
                    try:
                        proc.kill()
                    except OSError:
                        pass
                try:
                    proc.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    raise Refused("phase4_helper_cleanup_uncertain_no_retry") from None
            raise Refused("phase4_helper_timeout_uncertain_no_retry") from None
    finally:
        for pipe in (proc.stdout, proc.stderr):
            if pipe:
                pipe.close()
        for reader in readers:
            reader.join(timeout=5)
    require(not any(overflow), "phase4_helper_output_exceeds_limit_uncertain_no_retry")
    return code, bytes(out[0]), bytes(out[1])


def run(binding: dict) -> int:
    deadline = time.monotonic() + TOTAL_TIMEOUT
    root = Path(tempfile.mkdtemp(prefix=f"phase4-{binding['runId']}-", dir="/tmp"))
    os.chmod(root, 0o700)
    try:
        bin_dir = root / "bin"
        request_dir = root / "phase4" / binding["runId"]
        bin_dir.mkdir(mode=0o700)
        request_dir.mkdir(parents=True, mode=0o700)
        helper = bin_dir / "phase4_stage_and_submit.py"
        stager = bin_dir / "stage_hdfs_bundle.py"
        request = request_dir / "execution-request.json"
        fetch(binding["helper"], binding["account"], binding["region"], helper)
        fetch(binding["stager"], binding["account"], binding["region"], stager)
        fetch(binding["request"], binding["account"], binding["region"], request)
        try:
            raw = request.read_bytes()
            document = json.loads(raw)
        except (OSError, json.JSONDecodeError):
            raise Refused("materialized_request_invalid") from None
        require(len(raw) == binding["request"]["bytes"] and sha_file(request) == binding["request"]["sha256"], "request_changed_after_materialization")
        for key in ("account", "region", "clusterId", "runId", "operationId", "sourceCommit", "planSha256", "expiresAtUtc"):
            require(document.get(key) == binding[key], f"request_{key}_binding_mismatch")
        require(document.get("helperSha256") == binding["helper"]["sha256"] and document.get("stagerSha256") == binding["stager"]["sha256"], "request_helper_pin_mismatch")
        require(document.get("runtimeArchive") == binding["runtimeArchive"]
                and document.get("runtimeStageManifest") == binding["runtimeStageManifest"],
                "request_runtime_binding_mismatch")
        require(document.get("resultPath") == f"phase4/{binding['runId']}/result.json", "request_result_path_not_per_run")
        args = [sys.executable, str(helper), "--request", str(request), "--request-sha256", binding["request"]["sha256"], "--execute"]
        remaining = int(deadline - time.monotonic())
        require(remaining > 0, "phase4_total_deadline_elapsed")
        code, stdout, stderr = run_bounded(args, min(HELPER_TIMEOUT, remaining), env=clean_env())
        if code != 0:
            # Forward only the helper's bounded, sanitized refusal JSON.
            if hasattr(sys.stderr, "buffer"):
                sys.stderr.buffer.write(stderr[:4096])
            else:
                sys.stderr.write(stderr[:4096].decode("utf-8", "replace"))
            return code
        result = request_dir / "result.json"
        require(result.is_file() and not result.is_symlink() and result.stat().st_size <= MAX_SMALL_BYTES, "phase4_result_missing_or_oversized")
        try:
            result_doc = json.loads(result.read_bytes())
        except json.JSONDecodeError:
            raise Refused("phase4_result_invalid") from None
        require(result_doc.get("status") == "SUBMITTED" and result_doc.get("operationId") == binding["operationId"] and result_doc.get("runId") == binding["runId"], "phase4_result_binding_mismatch")
        require(len(json.dumps(result_doc, separators=(",", ":")).encode()) <= 32768, "phase4_result_output_exceeds_limit")
        sys.stdout.write(json.dumps(result_doc, sort_keys=True, separators=(",", ":")) + "\n")
        return 0
    finally:
        try:
            shutil.rmtree(root)
        except OSError:
            if root.exists() or root.is_symlink():
                raise Refused("private_materialization_cleanup_uncertain") from None


def main(argv: list[str] | None = None) -> int:
    arguments = sys.argv[1:] if argv is None else argv
    if len(arguments) != 1:
        print(json.dumps({"status": "REFUSED", "reason": "one closed binding argument required"}), file=sys.stderr)
        return 2
    try:
        # canonical JSON string passed as the sole non-option Python -c argument
        binding_raw = arguments[0].encode("utf-8")
        if len(binding_raw) > 65536:
            raise Refused("binding_exceeds_limit")
        binding = json.loads(binding_raw, object_pairs_hook=unique_pairs, parse_constant=reject_constant)
        require(json.dumps(binding, sort_keys=True, separators=(",", ":"), ensure_ascii=True).encode("utf-8") == binding_raw, "binding_not_canonical_json")
        validate_binding(binding)
        return run(binding)
    except (Refused, json.JSONDecodeError) as exc:
        print(json.dumps({"status": "REFUSED", "reason": str(exc) if isinstance(exc, Refused) else "binding_json_invalid"}, sort_keys=True), file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
