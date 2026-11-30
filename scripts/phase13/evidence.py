"""Local-only bounded Phase 13 experiment fixtures and evidence archives."""
from __future__ import annotations

import hashlib
import json
import math
import os
from pathlib import Path, PurePosixPath
import re
import shutil
import stat
import subprocess
import sys
import time
import uuid
from datetime import datetime, timezone

from scripts.phase13 import common


_HEX = re.compile(r"[0-9a-f]{64}\Z")
_SAFE_EXT = {".json", ".md", ".txt", ".log", ".xml", ".sha256"}
_BANNED_PARTS = {".git", ".aws", "auth", "authhome", "credentials", "session", "sessions",
                 "history", "cache", "__pycache__", "node_modules", ".terraform", "state"}
_SECRET_PATTERNS = (
    re.compile(rb"-----BEGIN (?:RSA |EC |OPENSSH |DSA )?PRIVATE KEY-----", re.I),
    re.compile(rb"\bAKIA[0-9A-Z]{16}\b"),
    re.compile(rb"(?im)^\s*(?:AWS_ACCESS_KEY_ID|AWS_SECRET_ACCESS_KEY|AWS_SESSION_TOKEN|AWS_SECURITY_TOKEN|API_KEY|APIKEY|CLIENT_SECRET)\s*[:=]\s*[^\s#]+"),
    re.compile(rb"(?i)authorization\s*:\s*(?:bearer\s+)?[^\s#]+"),
    re.compile(rb"(?i)\bbearer\s+[A-Za-z0-9._~+/=-]{8,}"),
    re.compile(rb'(?i)["\'](?:secret|password|access_token|refresh_token)["\']\s*:\s*["\']\s*[^"\']+'),
)
_FIXTURE_IMAGE = "scholarchain-phase6-normal-check@sha256:0a591018858131241bf9d979d82b89f166aa041f02f6525131613db6d6a043bf"


def _identity(args):
    candidate = getattr(args, "candidate_manifest", None) or os.environ.get("PHASE13_CANDIDATE_MANIFEST")
    if not candidate:
        common.fail("PHASE13_CANDIDATE_MANIFEST (or --candidate-manifest) is required for bound evidence")
    return common.source_info(candidate), candidate


def _object(value, keys, label):
    if type(value) is not dict or set(value) != set(keys):
        common.fail(f"{label} schema keys mismatch")
    return value


def _int(value, low, high, label):
    if type(value) is not int or not low <= value <= high:
        common.fail(f"{label} must be an integer in [{low}, {high}]")
    return value


def _digest(value, label):
    if not isinstance(value, str) or not _HEX.fullmatch(value):
        common.fail(f"{label} must be a lowercase SHA-256")


def _bind(manifest, identity):
    if manifest["sourceCommit"] != identity["sourceCommit"]:
        common.fail("manifest sourceCommit does not match current source")
    expected = identity["candidateContentSha256"]
    if manifest["candidateContentSha256"] != expected:
        common.fail("manifest candidateContentSha256 does not match current source")
    return expected


def _docker_json(docker, args, timeout=15):
    try:
        result = subprocess.run([docker, *args], stdin=subprocess.DEVNULL, stdout=subprocess.PIPE,
                                stderr=subprocess.DEVNULL, timeout=timeout, check=False,
                                env=common.child_env())
    except (OSError, subprocess.TimeoutExpired) as exc:
        common.fail(f"managed Docker prerequisite failed: {type(exc).__name__}", 3)
    if len(result.stdout) > 16 * 1024 * 1024:
        common.fail("managed Docker inspection exceeded 16 MiB", 5)
    if result.returncode:
        common.fail("managed Docker inspection or operation failed", 3)
    try:
        return json.loads(result.stdout.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError):
        common.fail("managed Docker returned malformed inspection data", 3)


def _docker_call(docker, args, timeout, *, capture=True):
    try:
        result = subprocess.run([docker, *args], stdin=subprocess.DEVNULL,
                                stdout=subprocess.PIPE if capture else subprocess.DEVNULL,
                                stderr=subprocess.PIPE if capture else subprocess.DEVNULL,
                                timeout=timeout, check=False, env=common.child_env())
    except (OSError, subprocess.TimeoutExpired) as exc:
        common.fail(f"managed Docker command failed: {type(exc).__name__}", 3)
    if capture and (len(result.stdout) > 16 * 1024 * 1024 or len(result.stderr) > 16 * 1024 * 1024):
        common.fail("managed Docker command output exceeded 16 MiB", 5)
    return result


def _fixture_container(docker, name, expected_output):
    rows = _docker_json(docker, ["inspect", name])
    if type(rows) is not list or len(rows) != 1:
        common.fail("owned fixture container inspection mismatch", 5)
    row = rows[0]
    config, host = row.get("Config", {}), row.get("HostConfig", {})
    mounts = row.get("Mounts", [])
    def normalized(value):
        return os.path.normcase(os.path.normpath(str(value))).casefold()
    expected_mounts = {
        normalized(common.ROOT.resolve(strict=True)): ("/workspace", True),
        normalized(expected_output.resolve(strict=True)): ("/phase13-output", False),
    }
    actual_mounts = {}
    mounts_valid = isinstance(mounts, list) and len(mounts) == 2
    if mounts_valid:
        for mount in mounts:
            if type(mount) is not dict or not isinstance(mount.get("Source"), str) or not isinstance(mount.get("Destination"), str):
                mounts_valid = False
                break
            key = normalized(mount["Source"])
            if key in actual_mounts:
                mounts_valid = False
                break
            actual_mounts[key] = (mount["Destination"], mount.get("RW") is False)
    safe = (row.get("Name") == "/" + name and config.get("Image") == _FIXTURE_IMAGE
            and host.get("NetworkMode") == "none" and host.get("NanoCpus") == 1000000000
            and host.get("Memory") == 134217728 and host.get("PidsLimit") == 64
            and host.get("ReadonlyRootfs") is True and mounts_valid
            and actual_mounts == expected_mounts)
    if not safe:
        common.fail("managed fixture container isolation/limit inspection failed", 5)
    return {"containerId": row.get("Id"), "imageId": row.get("Image"), "networkMode": host["NetworkMode"],
            "nanoCpus": host["NanoCpus"], "memoryBytes": host["Memory"], "pidsLimit": host["PidsLimit"],
            "readOnlyRootfs": host["ReadonlyRootfs"],
            "mounts": [{"source": "<checkout>" if normalized(x.get("Source")) == normalized(common.ROOT.resolve(strict=True)) else "<owned-output>",
                        "destination": x.get("Destination"), "readOnly": x.get("RW") is False} for x in mounts]}


def _utc(epoch):
    return datetime.fromtimestamp(epoch, timezone.utc).isoformat().replace("+00:00", "Z")


def experiment(args):
    common.step("EXPERIMENT validate test-fixture manifest")
    if not args.manifest or not args.output:
        common.fail("run-experiment requires --manifest and --output")
    identity, candidate_manifest = _identity(args)
    m = common.read_json(args.manifest, max_bytes=65536)
    keys = {"schemaVersion", "designation", "fixtureId", "humanApproved", "modelFree", "region",
            "sourceCommit", "candidateContentSha256", "resourceLimits", "input"}
    _object(m, keys, "experiment manifest")
    if (type(m["schemaVersion"]) is not int or m["schemaVersion"] != 1 or
            m["designation"] != "local-test-fixture" or m["fixtureId"] != "phase13-bounded-collector-v1" or
            m["humanApproved"] is not False or m["modelFree"] is not True or m["region"] != "LOCAL"):
        common.fail("only the explicitly model-free, unapproved local test fixture is supported")
    content_hash = _bind(m, identity)
    limits = _object(m["resourceLimits"], {"maxSeconds", "maxOutputBytes", "maxItems", "cpuCount", "memoryMiB"}, "resourceLimits")
    seconds = _int(limits["maxSeconds"], 1, 30, "maxSeconds")
    output_cap = _int(limits["maxOutputBytes"], 1, 65536, "maxOutputBytes")
    items = _int(limits["maxItems"], 1, 10, "maxItems")
    if type(limits["cpuCount"]) is not int or limits["cpuCount"] != 1 or type(limits["memoryMiB"]) is not int or limits["memoryMiB"] != 64:
        common.fail("fixture requires cpuCount=1 and memoryMiB=64")
    inp = _object(m["input"], {"path", "bytes", "sha256"}, "input")
    if inp["path"] != "experiments/phase13/fixture-input.json":
        common.fail("fixture input path is not the pinned path")
    _int(inp["bytes"], 0, 65536, "input bytes")
    _digest(inp["sha256"], "input sha256")
    input_path = common.ROOT / inp["path"]
    common._safe_path(input_path, must_exist=True)
    if not input_path.is_file() or input_path.stat().st_size != inp["bytes"] or common.file_hash(input_path) != inp["sha256"]:
        common.fail("fixture input bytes/hash do not match manifest")
    if _secret(input_path.read_bytes()):
        common.fail("fixture input contains credential-like content")
    try:
        fixture_input = json.loads(input_path.read_text(encoding="utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError):
        common.fail("fixture input is not valid UTF-8 JSON")
    if (type(fixture_input) is not dict or
            set(fixture_input) != {"designation", "fixtureId", "modelFree", "observations"} or
            fixture_input["designation"] != "local-test-fixture" or
            fixture_input["fixtureId"] != "phase13-bounded-collector-v1" or fixture_input["modelFree"] is not True or
            type(fixture_input["observations"]) is not list or
            not 1 <= len(fixture_input["observations"]) <= items or
            any(type(row) is not dict or set(row) != {"id", "value"} or
                not isinstance(row["id"], str) or not re.fullmatch(r"synthetic-[0-9]{3}", row["id"]) or
                type(row["value"]) not in (int, float) or not math.isfinite(row["value"]) or
                abs(row["value"]) > 1_000_000
                for row in fixture_input["observations"])):
        common.fail("fixture input content does not match the bounded manifest")
    collector = common.ROOT / "experiments/phase13/fixture_collector.py"
    common._safe_path(collector, must_exist=True)
    if not collector.is_file():
        common.fail("pinned fixture collector is absent")
    output = common.new_output(args.output)
    docker = common.local_docker()
    image = _docker_json(docker, ["image", "inspect", _FIXTURE_IMAGE])
    if type(image) is not list or len(image) != 1 or image[0].get("Id") is None:
        common.fail("pinned fixture image is unavailable locally; pull is disabled", 3)
    image_id = image[0]["Id"]
    before = common.source_info(candidate_manifest)
    if before != identity:
        common.fail("source identity changed after manifest validation")
    output.mkdir(parents=True, exist_ok=False)
    metrics = output / "metrics.json"
    started = time.time()
    name = "phase13-fixture-" + uuid.uuid4().hex[:16]
    workspace = Path(common.ROOT).resolve(strict=True)
    container_output = "/phase13-output"
    rel_input = inp["path"]
    rel_collector = collector.relative_to(common.ROOT).as_posix()
    run_args = ["run", "--detach", "--name", name, "--pull=never", "--network=none", "--cpus=1",
                "--memory=128m", "--pids-limit=64", "--read-only", "--tmpfs", "/tmp:rw,nosuid,nodev,size=32m",
                "--mount", f"type=bind,source={workspace},target=/workspace,readonly",
                "--mount", f"type=bind,source={output},target={container_output}",
                _FIXTURE_IMAGE, "/bin/sh", "-c", "exec sleep 35"]
    owned_id = None
    receipt_boundary = None
    try:
        result = _docker_call(docker, run_args, 30)
        if result.returncode:
            common.fail("managed fixture container did not start", 3)
        owned_id = result.stdout.decode("ascii", "ignore").strip()
        if not re.fullmatch(r"[0-9a-f]{64}", owned_id):
            common.fail("managed fixture returned an invalid container identity", 5)
        receipt_boundary = _fixture_container(docker, name, output)
        if receipt_boundary["containerId"] != owned_id or receipt_boundary["imageId"] != image_id:
            common.fail("managed fixture container identity/image binding mismatch", 5)
        # Confirm network is actually disabled from inside the managed runtime.
        probe = _docker_call(docker, ["exec", owned_id, "python3", "-c",
                                     "import socket; names={n for _,n in socket.if_nameindex()}; print(sorted(names)); raise SystemExit(0 if names == {'lo'} else 9)"], 5)
        if probe.returncode:
            common.fail("managed fixture network-interface probe failed", 5)
        probe_text = probe.stdout.decode("utf-8", "replace").strip()
        limit_check = _docker_call(docker, ["exec", owned_id, "/usr/bin/prlimit", "--version"], 5)
        if limit_check.returncode:
            common.fail("managed Linux fixture prerequisite missing or unusable: /usr/bin/prlimit", 3)
        child_argv = ["python3", "-B", "/workspace/" + rel_collector, "--input", "/workspace/" + rel_input,
                      "--output", container_output + "/metrics.json", "--max-items", str(items)]
        child_command = ["/usr/bin/prlimit", f"--cpu={seconds}", "--as=67108864",
                         f"--fsize={output_cap}", "--", *child_argv]
        child_started = time.time()
        child_result = _docker_call(docker, ["exec", "--env", "PYTHONDONTWRITEBYTECODE=1", owned_id,
                                             *child_command], seconds + 3)
        child_stdout, child_stderr = child_result.stdout, child_result.stderr
        if child_stdout:
            (output / "collector.stdout.log").write_bytes(child_stdout[:common.MAX_LOG])
        if child_stderr:
            (output / "collector.stderr.log").write_bytes(child_stderr[:common.MAX_LOG])
        if len(child_stdout) > common.MAX_LOG or len(child_stderr) > common.MAX_LOG:
            common.fail("collector output exceeded bounded log size", 5)
        child = {"command": "docker exec /usr/bin/prlimit python3", "safeArgv": ["docker", "exec", *child_command],
                 "exitCode": child_result.returncode, "startedEpoch": child_started, "endedEpoch": time.time(),
                 "durationSeconds": time.time() - child_started, "timedOut": False, "outputLimitExceeded": False,
                 "stdout": {"path": "collector.stdout.log", "bytes": len(child_stdout), "sha256": hashlib.sha256(child_stdout).hexdigest()},
                 "stderr": {"path": "collector.stderr.log", "bytes": len(child_stderr), "sha256": hashlib.sha256(child_stderr).hexdigest()}}
        if child_result.returncode:
            raise common.Failure(f"bounded collector failed with exit code {child_result.returncode}",
                                 child_result.returncode if 1 <= child_result.returncode <= 125 else 5)
        if not metrics.is_file() or metrics.stat().st_size > output_cap:
            common.fail("collector metric output missing or exceeds declared byte limit", 5)
        metric = common.read_json(metrics, max_bytes=output_cap)
        expected_metric_keys = {"designation", "fixtureId", "modelFree", "metrics", "inputBytes", "interpretation"}
        if (type(metric) is not dict or set(metric) != expected_metric_keys or
                metric["designation"] != "local-test-fixture" or
                metric["fixtureId"] != "phase13-bounded-collector-v1" or metric["modelFree"] is not True or
                metric["inputBytes"] != inp["bytes"] or
                metric["interpretation"] != "synthetic model-free fixture metrics; not experiment quality, model output, or human evaluation"):
            common.fail("collector metric schema or input provenance mismatch", 5)
        metric_values = metric["metrics"]
        input_values = [row["value"] for row in fixture_input["observations"]]
        expected_sum = sum(input_values)
        if (type(metric_values) is not dict or set(metric_values) != {"count", "sum", "mean"} or
                type(metric_values["count"]) is not int or not 1 <= metric_values["count"] <= items or
                type(metric_values["sum"]) not in (int, float) or type(metric_values["mean"]) not in (int, float) or
                metric_values["count"] != len(input_values) or metric_values["sum"] != expected_sum or
                metric_values["mean"] != expected_sum / len(input_values)):
            common.fail("collector metrics do not match bounded fixture input", 5)
        metric_hash = common.file_hash(metrics)
        if common.source_info(candidate_manifest) != before:
            common.fail("source identity changed during fixture execution", 5)
        receipt = {"kind": "PHASE13_LOCAL_TEST_FIXTURE", "designation": m["designation"], "fixtureId": m["fixtureId"],
                   "humanApproved": False, "modelFree": True, "sourceCommit": identity["sourceCommit"],
                   "candidateContentSha256": content_hash, "manifestSha256": common.file_hash(args.manifest),
                   "input": {"path": inp["path"], "bytes": inp["bytes"], "sha256": inp["sha256"]},
                   "resourceLimitsDeclared": limits, "resourceLimitsEnforced": {"containerCpuCount": 1, "containerMemoryBytes": 134217728,
                   "containerPids": 64, "readOnlyRoot": True, "network": "none", "childCpuSeconds": seconds,
                   "childAddressSpaceBytes": 67108864, "wallSeconds": seconds, "outputBytes": output_cap, "items": items},
                   "managedBoundary": receipt_boundary, "networkInterfaceProbe": {"command": "python3 -c socket.if_nameindex() inside managed container", "interfaces": probe_text, "passed": True},
                   "prlimitCheck": {"command": "/usr/bin/prlimit --version inside managed container", "exitCode": limit_check.returncode}, "region": "LOCAL",
                   "startedEpoch": started, "endedEpoch": time.time(), "startedUtc": _utc(started), "endedUtc": _utc(time.time()),
                   "metricLocations": [{"path": metrics.name, "bytes": metrics.stat().st_size, "sha256": metric_hash}], "child": child,
                   "interpretation": "synthetic scripted fixture; not scientific evidence, model output, or human evaluation"}
        (output / "receipt.json").write_text(json.dumps(receipt, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    except Exception as exc:
        if owned_id and not (output / "receipt.json").exists():
            code = exc.code if isinstance(exc, common.Failure) else 5
            failure = {"kind": "PHASE13_LOCAL_TEST_FIXTURE_FAILURE", "designation": "synthetic local test fixture",
                       "sourceCommit": identity["sourceCommit"], "candidateContentSha256": content_hash,
                       "status": "FAILED", "failureType": type(exc).__name__, "failureCode": code,
                       "networkInterfaceProbe": locals().get("probe_text"),
                       "retainedLogs": sorted(p.name for p in output.glob("*.log"))}
            try:
                receipt_path = output / "failure-receipt.json"
                if not receipt_path.exists():
                    receipt_path.write_text(json.dumps(failure, indent=2, sort_keys=True) + "\n", encoding="utf-8")
            except OSError:
                pass
        # Retain output and original failure; never retry or erase partial receipts/logs.
        raise
    finally:
        if owned_id:
            # Stop/remove only the exact ID returned for this invocation and verified above.
            try:
                inspect = _docker_call(docker, ["inspect", "--format", "{{.Id}} {{.Name}}", name], 15)
                fields = inspect.stdout.decode("ascii", "ignore").strip().split()
                if inspect.returncode == 0 and len(fields) == 2 and fields == [owned_id, "/" + name]:
                    _docker_call(docker, ["stop", "--time", "2", owned_id], 8, capture=False)
                    _docker_call(docker, ["rm", owned_id], 8, capture=False)
            except Exception:
                pass


def _safe_rel(raw):
    if not isinstance(raw, str) or not raw or "\\" in raw or ":" in raw or raw.startswith("/"):
        common.fail("archive file path must be an unambiguous relative POSIX path")
    p = PurePosixPath(raw)
    if any(part in ("", ".", "..") for part in raw.split("/")) or p.is_absolute():
        common.fail("archive file path contains traversal or absolute component")
    low_parts = {x.lower() for x in p.parts}
    if low_parts & _BANNED_PARTS or any(x.startswith(".") and x.lower() not in {".well-known"} for x in p.parts):
        common.fail("archive file path selects a prohibited hidden, cache, credential, or state location")
    if p.suffix.lower() not in _SAFE_EXT:
        common.fail("archive file extension is not allowlisted")
    return p


def _secret(data):
    from scripts.phase13.content_safety import contains_credential
    return contains_credential(data)


def _ancestors(path):
    absolute = Path(os.path.abspath(path))
    for p in reversed((absolute, *absolute.parents)):
        try:
            st = p.lstat()
        except FileNotFoundError:
            continue
        if stat.S_ISLNK(st.st_mode) or getattr(st, "st_file_attributes", 0) & getattr(stat, "FILE_ATTRIBUTE_REPARSE_POINT", 0x400):
            common.fail("symlink or reparse point in archive path")
    return absolute


def archive(args):
    common.step("ARCHIVE validate explicit file allowlist")
    if not args.source or not args.manifest or not args.output:
        common.fail("archive-evidence requires --source, --manifest, and --output")
    identity, candidate_manifest = _identity(args)
    manifest = common.read_json(args.manifest, max_bytes=1024 * 1024)
    _object(manifest, {"kind", "sourceCommit", "candidateContentSha256", "files", "missingOrDeferred"}, "archive manifest")
    if manifest["kind"] != "PHASE13_EVIDENCE_ARCHIVE":
        common.fail("archive manifest kind mismatch")
    content_hash = _bind(manifest, identity)
    if not Path(args.source).is_absolute():
        common.fail("archive source path must be absolute")
    source = _ancestors(args.source)
    if not source.is_dir() or source.is_symlink():
        common.fail("archive source must be an absolute regular directory without links")
    output = common.new_output(args.output)
    output = _ancestors(output)
    if output == source or source in output.parents or output in source.parents:
        common.fail("archive output must be external and disjoint from source")
    rows = manifest["files"]
    if type(rows) is not list or not 1 <= len(rows) <= 512:
        common.fail("archive files must contain 1..512 allowlisted rows")
    deferred = manifest["missingOrDeferred"]
    if type(deferred) is not list or len(deferred) > 128 or any(not isinstance(x, str) or not x or len(x) > 500 for x in deferred):
        common.fail("missingOrDeferred must be a bounded list of nonempty descriptions")
    seen, total, prepared = set(), 0, []
    for row in rows:
        _object(row, {"path", "bytes", "sha256", "kind"}, "archive file row")
        rel = _safe_rel(row["path"])
        key = rel.as_posix()
        if key in seen:
            common.fail("duplicate archive path")
        seen.add(key)
        size = _int(row["bytes"], 0, 8 * 1024 * 1024, "archive file bytes")
        total += size
        if total > 64 * 1024 * 1024:
            common.fail("archive exceeds 64 MiB total")
        _digest(row["sha256"], "archive file sha256")
        if not isinstance(row["kind"], str) or not row["kind"] or len(row["kind"]) > 100:
            common.fail("archive file kind is invalid")
        path = source.joinpath(*rel.parts)
        _ancestors(path)
        if not path.is_file() or path.is_symlink():
            common.fail(f"archive input is not a regular file: {key}")
        st = path.stat()
        if st.st_size != size:
            common.fail(f"archive size mismatch: {key}")
        data = path.read_bytes()
        if len(data) != size or hashlib.sha256(data).hexdigest() != row["sha256"]:
            common.fail(f"archive hash mismatch: {key}")
        if _secret(data):
            common.fail(f"credential-like content rejected from archive input: {key}")
        prepared.append((key, path, data, row))
    if "archive-manifest.json" in seen:
        common.fail("selected input conflicts with generated archive-manifest.json")
    # All content is validated before the first output write.
    output.mkdir(parents=True, exist_ok=False)
    provenance = []
    for key, path, data, row in prepared:
        _ancestors(path)
        if path.stat().st_size != row["bytes"] or common.file_hash(path) != row["sha256"]:
            common.fail(f"archive source changed before copy: {key}", 5)
        dest = output.joinpath(*PurePosixPath(key).parts)
        dest.parent.mkdir(parents=True, exist_ok=True)
        if dest.exists():
            common.fail("archive destination unexpectedly exists", 5)
        # Use validated in-memory bytes, never a second unverified source read.
        dest.write_bytes(data)
        provenance.append({"sourcePath": key, "path": key, "bytes": len(data), "sha256": row["sha256"], "kind": row["kind"]})
    payload = {"kind": "PHASE13_ARCHIVE_RECEIPT", "designation": "LOCAL_ALLOWLISTED_ARCHIVE", "sourceCommit": identity["sourceCommit"],
               "candidateContentSha256": content_hash, "archiveManifestSha256": common.file_hash(args.manifest),
               "files": provenance, "missingOrDeferred": deferred, "cloudExports": "NOT_COLLECTED", "uploaded": False}
    (output / "archive-manifest.json").write_text(json.dumps(payload, indent=2, sort_keys=True) + "\n", encoding="utf-8")
