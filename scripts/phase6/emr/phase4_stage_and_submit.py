"""Fixed, bounded two-bucket Phase4 staging and submission adapter.

This is a candidate host-side operational tool. It deliberately has one
operation and a closed request schema; authority remains with the existing
deployment operation validator. Default invocation is plan-only.
"""
from __future__ import annotations

import argparse
import hashlib
import importlib.util
import json
import os
from pathlib import Path, PurePosixPath
import re
import signal
import subprocess
import sys
import threading
import tempfile
import time
from datetime import datetime
from typing import Any
from urllib.parse import urlsplit

REGION = "us-east-2"
RAW_ROLES = ("dblp-input", "openalex-input", "crossref-input", "orcid-input")
ARTIFACT_ROLES = ("dblp-sidecar", "openalex-sidecar", "crossref-sidecar", "orcid-sidecar", "input-manifest")
YARN_ROLE = "approved-yarn-runtime-archive"
MAX_TOTAL_BYTES = 2 * 1024**3
MAX_SMALL_FILE = 2 * 1024**2
MAX_OPERATION_SECONDS = 1800
MAX_CHILD_SECONDS = 600
MAX_DOWNLOAD_SECONDS = 180
MAX_OUTPUT_BYTES = 65536
MAIN_CLASS = "edu.uic.scholarchain.hadoop.Phase4Main"
REQUEST_SCHEMA = "scholarchain.phase4-stage-and-submit.v2"
APPLICATION_SOURCE = "8edcd46c5dde47e29226bbf38a9de9515f5ffea1"
APPLICATION_CANDIDATE_SHA256 = "49ecb766c45d91c0121a5bd246989737f1c82c24e7d8f91a412eb8f6470f840d"
NATIVE_BINDING_SCHEMA = "scholarchain.native-execution-binding.v1"
NATIVE_BINDING_RELATIVE_PATH = "input/provenance/execution-binding.json"
RUNTIME_ROOT = "/opt/scholarchain-phase6/runtime"
JAVA_HOME = f"{RUNTIME_ROOT}/jdk"
HADOOP_CONF_DIR = "/etc/hadoop/conf"
RUNTIME_YARN_HDFS_URI = "hdfs:///tmp/scholarchain-phase6/runtime/sha256/42b6c92f8b181d36b127ccb2112867ff8841a057000e834344636f1035e4ed27/spark-yarn-jars-3.5.7-scala2.13.zip"


class RequestError(ValueError):
    pass


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for block in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def sha256_bytes(raw: bytes) -> str:
    return hashlib.sha256(raw).hexdigest()


def _unique_pairs(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise RequestError("duplicate JSON key")
        result[key] = value
    return result


def _reject_constant(_value):
    raise RequestError("non-finite JSON number is forbidden")


def _need(condition: bool, reason: str) -> None:
    if not condition:
        raise RequestError(reason)


def _object(item: object, role: str, bucket: str, root: str) -> dict[str, Any]:
    _need(isinstance(item, dict) and set(item) == {"role", "uri", "versionId", "destination", "relativePath", "sha256", "bytes"} and item.get("role") == role, f"expected exact role {role}")
    uri = item.get("uri")
    _need(isinstance(uri, str) and len(uri) <= 2048, f"role {role} URI missing or oversized")
    parsed = urlsplit(uri)
    _need(parsed.scheme == "s3" and parsed.netloc == bucket and not parsed.query and not parsed.fragment and parsed.path.startswith("/") and "%" not in uri, f"role {role} URI bucket/shape mismatch")
    key = parsed.path[1:]
    _need(key and uri == f"s3://{bucket}/{key}" and all(part not in ("", ".", "..") for part in key.split("/")) and "*" not in key and "?" not in key, f"role {role} key unsafe")
    version = item.get("versionId")
    _need(isinstance(version, str) and 0 < len(version) <= 1024 and version != "null", f"role {role} requires an exact version")
    digest, size = item.get("sha256"), item.get("bytes")
    _need(isinstance(digest, str) and re.fullmatch(r"[0-9a-f]{64}", digest) is not None, f"role {role} digest invalid")
    _need(type(size) is int and 0 < size <= MAX_TOTAL_BYTES, f"role {role} byte count invalid")
    dest, relative = item.get("destination"), item.get("relativePath")
    _need(isinstance(dest, str) and len(dest) <= 4096 and dest.startswith(root.rstrip("/") + "/") and ".." not in dest.split("/"), f"role {role} destination outside run root")
    _need(isinstance(relative, str) and len(relative) <= 512 and "\\" not in relative and "//" not in relative and relative and not relative.startswith("/") and ".." not in relative.split("/"), f"role {role} relative path invalid")
    _need(dest[len(root.rstrip("/") + "/"):] == relative, f"role {role} relative destination mismatch")
    return item


def _artifact_uri(uri: object, bucket: str) -> bool:
    if not isinstance(uri, str) or len(uri) > 2048 or "%" in uri:
        return False
    parsed = urlsplit(uri)
    if parsed.scheme != "s3" or parsed.netloc != bucket or parsed.query or parsed.fragment or not parsed.path.startswith("/artifacts/"):
        return False
    key = parsed.path[1:]
    return uri == f"s3://{bucket}/{key}" and all(part not in ("", ".", "..") for part in key.split("/")) and "*" not in key and "?" not in key


def validate_request(req: object, *, helper_path: Path, stager_path: Path, now: float | None = None) -> dict[str, Any]:
    _need(isinstance(req, dict) and req.get("schema") == REQUEST_SCHEMA, "unsupported request schema")
    allowed = {"schema", "operationId", "account", "region", "clusterId", "runId", "expiresAtUtc", "sourceCommit", "planSha256", "rawManifest", "artifactManifest", "expectedDestinations", "phase4Jar", "config", "executionBinding", "runtimeArchive", "runtimeStageManifest", "stagerSha256", "helperSha256", "resultPath", "hadoopExecutable"}
    _need(set(req) == allowed, "request has missing or unknown fields")
    account, region, run_id = req["account"], req["region"], req["runId"]
    _need(isinstance(account, str) and re.fullmatch(r"\d{12}", account) is not None, "account must be 12 digits")
    _need(region == REGION, "region must be the approved Ohio region")
    _need(isinstance(req["clusterId"], str) and re.fullmatch(r"j-[A-Za-z0-9]{8,24}", req["clusterId"]) is not None, "cluster id invalid")
    _need(isinstance(run_id, str) and re.fullmatch(r"run-[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}", run_id) is not None, "run id must be run- UUIDv4")
    _need(isinstance(req["operationId"], str) and re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._:-]{0,127}", req["operationId"]) is not None, "operation id invalid")
    _need(isinstance(req["sourceCommit"], str) and re.fullmatch(r"[0-9a-f]{40}", req["sourceCommit"]) is not None, "source commit invalid")
    _need(isinstance(req["planSha256"], str) and re.fullmatch(r"[0-9a-f]{64}", req["planSha256"]) is not None, "plan digest invalid")
    try:
        expiry = datetime.fromisoformat(str(req["expiresAtUtc"]).replace("Z", "+00:00"))
    except ValueError as exc:
        raise RequestError("expiry must be ISO-8601 UTC") from exc
    _need(expiry.tzinfo is not None and expiry.utcoffset().total_seconds() == 0, "expiry must be UTC")
    _need((now if now is not None else time.time()) < expiry.timestamp(), "request expired")
    _need(req["helperSha256"] == sha256_file(helper_path), "helper source hash mismatch")
    _need(req["stagerSha256"] == sha256_file(stager_path), "stager source hash mismatch")
    raw = req["rawManifest"]; art = req["artifactManifest"]
    _need(isinstance(raw, dict) and isinstance(art, dict), "both manifests are required")
    manifest_keys = {"schemaVersion", "mode", "account", "region", "bucket", "runId", "hdfsRoot", "maxTotalBytes", "objects"}
    _need(set(raw) == manifest_keys and set(art) == manifest_keys, "manifest fields differ from maintained builder contract")
    _need(raw.get("account") == account and art.get("account") == account and raw.get("region") == region and art.get("region") == region, "manifest account/region mismatch")
    _need(raw.get("runId") == run_id and art.get("runId") == run_id, "manifest run mismatch")
    _need(raw.get("mode") == "phase4-exact-version-hdfs-stage" and art.get("mode") == "phase4-exact-version-hdfs-stage", "manifest mode mismatch")
    expected_raw_bucket = f"scholarchain-course-raw-{account}"
    expected_art_bucket = f"scholarchain-course-artifacts-{account}"
    _need(raw.get("bucket") == expected_raw_bucket and art.get("bucket") == expected_art_bucket, "manifest buckets mismatch")
    root = f"hdfs:///scholarchain/phase4/{run_id}"
    _need(raw.get("hdfsRoot") == root and art.get("hdfsRoot") == root, "manifest HDFS root mismatch")
    _need(type(raw.get("schemaVersion")) is int and raw["schemaVersion"] == 1 and type(art.get("schemaVersion")) is int and art["schemaVersion"] == 1, "manifest schema mismatch")
    raw_objs, art_objs = raw.get("objects"), art.get("objects")
    _need(isinstance(raw_objs, list) and len(raw_objs) == 4 and isinstance(art_objs, list) and len(art_objs) == 5, "manifest object count mismatch")
    _need(type(raw.get("maxTotalBytes")) is int and 0 < raw["maxTotalBytes"] <= MAX_TOTAL_BYTES and type(art.get("maxTotalBytes")) is int and 0 < art["maxTotalBytes"] <= MAX_TOTAL_BYTES, "manifest byte limit invalid")
    checked = [_object(x, role, expected_raw_bucket, root) for x, role in zip(raw_objs, RAW_ROLES)]
    checked += [_object(x, role, expected_art_bucket, root) for x, role in zip(art_objs, ARTIFACT_ROLES)]
    for item in checked[:4]:
        filename = urlsplit(item["uri"]).path.rsplit("/", 1)[-1]
        _need(item["destination"] == f"{root}/input/source/{item['role']}.{filename}", f"raw role {item['role']} HDFS target differs from maintained builder")
    for item in checked[4:]:
        filename = urlsplit(item["uri"]).path.rsplit("/", 1)[-1]
        _need(item["destination"] == f"{root}/input/provenance/{item['role']}.{filename}", f"artifact role {item['role']} HDFS target differs from maintained builder")
    _need(len({x["destination"] for x in checked}) == 9, "duplicate HDFS destination")
    total = sum(x["bytes"] for x in checked)
    _need(total <= MAX_TOTAL_BYTES and raw.get("maxTotalBytes", 0) >= sum(x["bytes"] for x in raw_objs) and art.get("maxTotalBytes", 0) >= sum(x["bytes"] for x in art_objs), "aggregate size bound invalid")
    expected = req["expectedDestinations"]
    _need(isinstance(expected, list) and len(expected) == 9, "exact nine-destination binding required")
    expected_by_role = {x.get("role"): x for x in expected if isinstance(x, dict)}
    _need(len(expected_by_role) == 9 and set(expected_by_role) == set(RAW_ROLES + ARTIFACT_ROLES), "destination role set mismatch")
    for item in checked:
        e = expected_by_role[item["role"]]
        _need(set(e) == {"role", "uri", "versionId", "destination", "sha256", "bytes"}, "destination binding fields invalid")
        for key in ("uri", "versionId", "destination", "sha256", "bytes"):
            _need(type(e[key]) is type(item[key]) and e[key] == item[key], f"destination binding mismatch for {item['role']}")
    _need(isinstance(req["phase4Jar"], dict) and set(req["phase4Jar"]) == {"sha256", "bytes", "uri", "versionId"}, "jar binding invalid")
    jar = req["phase4Jar"]
    _need(_artifact_uri(jar["uri"], expected_art_bucket), "jar must bind a canonical artifacts-prefix object")
    _need(isinstance(jar["versionId"], str) and jar["versionId"] and jar["versionId"] != "null", "jar exact version required")
    _need(isinstance(jar["sha256"], str) and re.fullmatch(r"[0-9a-f]{64}", jar["sha256"]) is not None and type(jar["bytes"]) is int and 0 < jar["bytes"] <= MAX_TOTAL_BYTES, "jar digest/size invalid")
    _need(isinstance(req["config"], dict) and set(req["config"]) == {"sha256", "bytes", "uri", "versionId"}, "config binding invalid")
    config = req["config"]
    _need(_artifact_uri(config["uri"], expected_art_bucket), "config must bind a canonical artifacts-prefix object")
    _need(isinstance(config["versionId"], str) and config["versionId"] and config["versionId"] != "null", "config exact version required")
    _need(isinstance(config["sha256"], str) and re.fullmatch(r"[0-9a-f]{64}", config["sha256"]) is not None and type(config["bytes"]) is int and 0 < config["bytes"] <= MAX_SMALL_FILE, "config digest/size invalid")
    binding = req["executionBinding"]
    _need(isinstance(binding, dict) and set(binding) == {"uri", "versionId", "sha256", "bytes", "hdfsUri", "rawUtf8"}, "execution binding exact-version reference invalid")
    _need(_artifact_uri(binding["uri"], expected_art_bucket), "execution binding must use a canonical artifacts-prefix object")
    _need(isinstance(binding["versionId"], str) and 0 < len(binding["versionId"]) <= 1024 and binding["versionId"] != "null", "execution binding exact version required")
    _need(isinstance(binding["sha256"], str) and re.fullmatch(r"[0-9a-f]{64}", binding["sha256"]) is not None, "execution binding digest invalid")
    _need(type(binding["bytes"]) is int and 0 < binding["bytes"] <= MAX_SMALL_FILE, "execution binding byte count invalid")
    _need(isinstance(binding["rawUtf8"], str), "execution binding rawUtf8 invalid")
    try:
        binding_raw = binding["rawUtf8"].encode("utf-8", "strict")
    except UnicodeEncodeError:
        raise RequestError("execution binding rawUtf8 is not strict UTF-8") from None
    binding_uri = f"hdfs:///scholarchain/phase4/{run_id}/{NATIVE_BINDING_RELATIVE_PATH}"
    _need(binding["hdfsUri"] == binding_uri and len(binding_raw) == binding["bytes"] and sha256_bytes(binding_raw) == binding["sha256"], "execution binding URI/bytes/hash mismatch")
    try:
        binding_doc = json.loads(binding_raw, object_pairs_hook=_unique_pairs, parse_constant=_reject_constant)
    except (json.JSONDecodeError, UnicodeDecodeError) as exc:
        raise RequestError("execution binding rawUtf8 is not valid strict JSON") from exc
    binding_fields = {"schema", "sourceCommit", "candidateSha256", "inputManifestSha256", "configSha256", "executionId", "runId", "inputManifestPath"}
    _need(isinstance(binding_doc, dict) and set(binding_doc) == binding_fields and binding_doc["schema"] == NATIVE_BINDING_SCHEMA, "native execution binding document schema invalid")
    input_manifest = next((x for x in art_objs if x["role"] == "input-manifest"), None)
    _need(input_manifest is not None, "input manifest destination missing")
    _need(binding["hdfsUri"] not in {x["destination"] for x in checked}, "execution binding destination overlaps one of the nine staged objects")
    _need(binding_doc["sourceCommit"] == APPLICATION_SOURCE and binding_doc["candidateSha256"] == APPLICATION_CANDIDATE_SHA256, "native execution binding application provenance mismatch")
    _need(binding_doc["inputManifestSha256"] == input_manifest["sha256"] and binding_doc["inputManifestPath"] == input_manifest["destination"], "native execution binding input manifest mismatch")
    _need(binding_doc["configSha256"] == config["sha256"] and binding_doc["runId"] == run_id, "native execution binding config/run mismatch")
    _need(isinstance(binding_doc["executionId"], str) and re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._:-]{0,127}", binding_doc["executionId"]) is not None, "native execution binding executionId invalid")
    _need(config["uri"] != binding["uri"], "config and execution binding artifacts must be distinct")
    runtime = req["runtimeArchive"]
    _need(isinstance(runtime, dict) and set(runtime) == {"uri", "versionId", "sha256", "bytes", "hdfsUri"}, "YARN runtime archive binding invalid")
    _need(isinstance(runtime["uri"], str) and len(runtime["uri"]) <= 2048 and "%" not in runtime["uri"], "YARN runtime archive URI invalid")
    runtime_uri = urlsplit(runtime["uri"])
    _need(runtime_uri.scheme == "s3" and runtime_uri.netloc and runtime_uri.path.startswith("/") and not runtime_uri.query and not runtime_uri.fragment and runtime["uri"] == f"s3://{runtime_uri.netloc}/{runtime_uri.path.lstrip('/')}", "YARN runtime archive URI is not canonical S3")
    runtime_bucket = runtime_uri.netloc
    _need(all(part not in ("", ".", "..") for part in runtime_uri.path[1:].split("/")) and "*" not in runtime_uri.path, "YARN runtime archive key invalid")
    _need(isinstance(runtime["versionId"], str) and runtime["versionId"] and runtime["versionId"] != "null", "YARN runtime archive exact version required")
    _need(isinstance(runtime["sha256"], str) and re.fullmatch(r"[0-9a-f]{64}", runtime["sha256"]) is not None and type(runtime["bytes"]) is int and 0 < runtime["bytes"] <= MAX_TOTAL_BYTES, "YARN runtime archive digest/size invalid")
    _need(runtime["hdfsUri"] == RUNTIME_YARN_HDFS_URI, "YARN archive destination differs from the approved shared runtime URI")
    runtime_manifest = req["runtimeStageManifest"]
    _need(isinstance(runtime_manifest, dict) and set(runtime_manifest) == manifest_keys, "YARN runtime manifest fields differ from maintained builder contract")
    _need(isinstance(runtime_manifest, dict) and runtime_manifest.get("schemaVersion") == 1 and runtime_manifest.get("mode") == "phase4-exact-version-hdfs-stage", "YARN runtime stage manifest invalid")
    runtime_rows = runtime_manifest.get("objects")
    _need(isinstance(runtime_rows, list) and len(runtime_rows) == 1, "exactly one YARN runtime object is allowed")
    runtime_obj = _object(runtime_rows[0], YARN_ROLE, runtime_bucket, runtime_manifest.get("hdfsRoot", ""))
    _need(runtime_manifest.get("account") == account and runtime_manifest.get("region") == region and runtime_manifest.get("runId") == run_id and runtime_manifest.get("bucket") == runtime_bucket, "YARN runtime manifest context mismatch")
    _need(runtime_obj["uri"] == runtime["uri"] and runtime_obj["versionId"] == runtime["versionId"] and runtime_obj["sha256"] == runtime["sha256"] and runtime_obj["bytes"] == runtime["bytes"] and runtime_obj["destination"] == runtime["hdfsUri"], "YARN runtime manifest differs from approved runtime binding")
    _need(runtime_manifest["hdfsRoot"] == runtime["hdfsUri"].rsplit("/", 1)[0], "YARN runtime manifest root differs from the fixed archive destination")
    _need(type(runtime_manifest.get("maxTotalBytes")) is int and runtime_manifest["maxTotalBytes"] >= runtime["bytes"] and runtime_manifest["maxTotalBytes"] <= MAX_TOTAL_BYTES and total + jar["bytes"] + config["bytes"] + binding["bytes"] + runtime["bytes"] <= MAX_TOTAL_BYTES, "all source/runtime inputs exceed aggregate bound")
    _need(req["resultPath"] == f"phase4/{run_id}/result.json", "result path must be exact per-run path")
    _need(req["hadoopExecutable"] == "hadoop", "only pinned Hadoop executable name is allowed")
    return {"rawObjects": checked[:4], "artifactObjects": checked[4:], "allObjects": checked, "runtimeObject": runtime_obj, "totalBytes": total}


def load_stager(path: Path):
    spec = importlib.util.spec_from_file_location("phase4_exact_version_stager", path)
    if spec is None or spec.loader is None:
        raise RequestError("cannot load the pinned stage tool")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _safe_result(req: dict[str, Any], root: Path) -> Path:
    rel = PurePosixPath(req["resultPath"])
    _need(not rel.is_absolute() and all(x not in ("", ".", "..") for x in rel.parts), "result path escapes install root")
    result = root.joinpath(*rel.parts)
    _need(result.resolve().is_relative_to(root.resolve()), "result path escapes install root")
    _need(not result.exists() and not result.is_symlink(), "result path already exists")
    return result


class Runner:
    def __init__(self, execute: bool, deadline: float):
        self.execute = execute
        self.deadline = deadline
        self.effects: list[str] = []
        self.last_output_truncated = False

    @staticmethod
    def child_environment() -> dict[str, str]:
        # Match bootstrap_publication_complete.sh's fixed runtime installation.
        # No caller-supplied environment map is accepted: the instance profile
        # remains the only AWS credential source.
        return {"PATH": f"{JAVA_HOME}/bin:{RUNTIME_ROOT}/spark/bin:/usr/bin:/bin", "HOME": "/nonexistent",
                "JAVA_HOME": JAVA_HOME, "HADOOP_CONF_DIR": HADOOP_CONF_DIR,
                "AWS_CONFIG_FILE": "/dev/null", "AWS_SHARED_CREDENTIALS_FILE": "/dev/null",
                "AWS_MAX_ATTEMPTS": "1", "AWS_RETRY_MODE": "standard", "AWS_PAGER": ""}

    def run(self, argv: list[str], timeout: int, effect: str, allowed_exit_codes: tuple[int, ...] = (0,)) -> tuple[int, str]:
        if not self.execute:
            return 0, "PLAN_ONLY"
        remaining = self.deadline - time.monotonic()
        _need(remaining > 0, "overall deadline elapsed")
        env = self.child_environment()
        # Only the instance/task role provider remains available to AWS CLI.
        # User profiles, credential files, static tokens, proxies and endpoint
        # overrides are deliberately absent from this child environment.
        captured = [bytearray(), bytearray()]
        output_overflow = [False, False]
        def drain(pipe, index):
            while True:
                block = pipe.read(4096)
                if not block:
                    return
                room = MAX_OUTPUT_BYTES - len(captured[index])
                if room > 0:
                    captured[index].extend(block[:room])
                if len(block) > room:
                    output_overflow[index] = True
        try:
            proc = subprocess.Popen(argv, stdout=subprocess.PIPE, stderr=subprocess.PIPE, env=env,
                                    start_new_session=True, close_fds=True)
        except OSError as exc:
            raise RequestError(f"{effect} executable unavailable") from exc
        readers = [threading.Thread(target=drain, args=(proc.stdout, 0), daemon=True),
                   threading.Thread(target=drain, args=(proc.stderr, 1), daemon=True)]
        for reader in readers:
            reader.start()
        try:
            try:
                code = proc.wait(timeout=min(timeout, int(remaining)))
            except subprocess.TimeoutExpired as exc:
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
                        raise RequestError(f"{effect} cleanup could not confirm child reap; outcome uncertain; do not retry") from None
                raise RequestError(f"{effect} timed out; outcome may be partial; do not retry") from exc
        finally:
            for pipe in (proc.stdout, proc.stderr):
                if pipe:
                    pipe.close()
            for reader in readers:
                reader.join(timeout=5)
        out = (captured[0] + captured[1]).decode("utf-8", "replace")
        self.last_output_truncated = any(output_overflow)
        _need(not self.last_output_truncated or effect == "phase4_main", f"{effect} output exceeded bound; outcome may be partial; do not retry")
        _need(code in allowed_exit_codes, f"{effect} failed with exit {code}; do not retry")
        self.effects.append(effect)
        return code, out


def _receipt(path: Path, manifest: dict[str, Any], expected: list[dict[str, Any]]) -> list[dict[str, Any]]:
    _need(path.is_file() and not path.is_symlink(), "stage receipt missing")
    raw = path.read_bytes()
    _need(len(raw) <= MAX_SMALL_FILE, "stage receipt exceeds bound")
    try:
        receipt = json.loads(raw)
    except json.JSONDecodeError as exc:
        raise RequestError("stage receipt is invalid JSON") from exc
    _need(receipt.get("mode") == "hdfs-stage-complete" and receipt.get("account") == manifest["account"] and receipt.get("region") == manifest["region"] and receipt.get("runId") == manifest["runId"], "stage receipt identity mismatch")
    _need(type(receipt.get("totalBytes")) is int and receipt["totalBytes"] == sum(item["bytes"] for item in expected), "stage receipt byte total mismatch")
    rows = receipt.get("objects")
    _need(isinstance(rows, list) and len(rows) == len(expected), "stage receipt object count mismatch")
    for row, item in zip(rows, expected):
        for key in ("role", "uri", "versionId", "destination", "sha256", "bytes"):
            _need(row.get(key) == item[key], "stage receipt object binding mismatch")
        _need(row.get("s3ToLocal") == "PASS" and row.get("hdfsReadback") == "PASS", "stage receipt lacks byte/hash/readback proof")
    return [{key: row[key] for key in ("role", "uri", "versionId", "destination", "sha256", "bytes", "s3ToLocal", "hdfsReadback")} for row in rows]


def _download_exact(runner: Runner, uri: str, version: str, account: str, region: str, dest: Path, expected_sha: str, expected_bytes: int, timeout: int) -> None:
    parsed = urlsplit(uri)
    _need(parsed.scheme == "s3" and parsed.netloc and parsed.path.startswith("/"), "versioned source URI invalid")
    runner.run(["aws", "s3api", "get-object", "--bucket", parsed.netloc, "--key", parsed.path[1:], "--version-id", version, "--expected-bucket-owner", account, "--region", region, "--no-cli-pager", "--output", "json", str(dest)], timeout, "download_exact_version")
    _need(dest.is_file() and not dest.is_symlink() and dest.stat().st_size == expected_bytes and sha256_file(dest) == expected_sha, "exact-version download byte/hash mismatch; no submit")


def _validate_downloaded_binding_and_config(req: dict[str, Any], config_path: Path, binding_path: Path) -> dict[str, Any]:
    config_raw = config_path.read_bytes()
    binding_raw = binding_path.read_bytes()
    config = json.loads(config_raw, object_pairs_hook=_unique_pairs, parse_constant=_reject_constant)
    binding = req["executionBinding"]
    _need(isinstance(config, dict) and config.get("executionBindingFile") == binding["hdfsUri"],
          "Phase4 config executionBindingFile differs from approved native binding destination")
    _need(binding_raw == binding["rawUtf8"].encode("utf-8"), "downloaded execution binding differs from approved rawUtf8")
    _need(len(binding_raw) == binding["bytes"] and sha256_bytes(binding_raw) == binding["sha256"],
          "downloaded execution binding bytes/hash mismatch")
    document = json.loads(binding_raw, object_pairs_hook=_unique_pairs, parse_constant=_reject_constant)
    _need(document["configSha256"] == req["config"]["sha256"], "native binding config hash differs from downloaded config")
    return document


def execute_request(req: dict[str, Any], checked: dict[str, Any], *, stager_path: Path, runner: Runner, stager_module=None) -> dict[str, Any]:
    stager = stager_module or load_stager(stager_path)
    manifests = (("raw", req["rawManifest"], checked["rawObjects"]), ("artifacts", req["artifactManifest"], checked["artifactObjects"]))
    for label, manifest, _ in manifests:
        try:
            stager.validate_manifest(manifest)
        except SystemExit as exc:
            raise RequestError(f"{label} manifest rejected by maintained stager") from exc
    try:
        stager.validate_manifest(req["runtimeStageManifest"])
    except SystemExit as exc:
        raise RequestError("YARN runtime manifest rejected by maintained stager") from exc
    if not runner.execute:
        return {"status": "PLAN_ONLY", "operationId": req["operationId"], "runId": req["runId"], "account": req["account"], "region": req["region"], "clusterId": req["clusterId"], "stagedObjectCount": 9, "runtimeArchiveDestination": req["runtimeArchive"]["hdfsUri"], "stagerSourceSha256": req["stagerSha256"], "helperSourceSha256": req["helperSha256"], "configSourceUri": req["config"]["uri"], "configVersionId": req["config"]["versionId"], "configSha256": req["config"]["sha256"], "configBytes": req["config"]["bytes"], "configSubmittedAs": "verified-local-file-uri", "jarSourceUri": req["phase4Jar"]["uri"], "jarVersionId": req["phase4Jar"]["versionId"], "jarSha256": req["phase4Jar"]["sha256"], "effects": [], "hadoopExit": None, "hadoopOutputSha256": None}
    stage_proofs: list[dict[str, Any]] = []
    with tempfile.TemporaryDirectory(prefix="phase4-stage-receipts-") as tmp:
        base = Path(tmp)
        jar_path = base / "phase4.jar"
        config_path = base / "phase4-config.json"
        binding_path = base / "execution-binding.json"
        # Fetch both executable inputs by immutable S3 VersionId and verify bytes
        # before the staged files or Hadoop process can be affected.
        _download_exact(runner, req["phase4Jar"]["uri"], req["phase4Jar"]["versionId"], req["account"], req["region"], jar_path, req["phase4Jar"]["sha256"], req["phase4Jar"]["bytes"], MAX_DOWNLOAD_SECONDS)
        _download_exact(runner, req["config"]["uri"], req["config"]["versionId"], req["account"], req["region"], config_path, req["config"]["sha256"], req["config"]["bytes"], MAX_DOWNLOAD_SECONDS)
        _download_exact(runner, req["executionBinding"]["uri"], req["executionBinding"]["versionId"], req["account"], req["region"], binding_path, req["executionBinding"]["sha256"], req["executionBinding"]["bytes"], MAX_DOWNLOAD_SECONDS)
        binding_doc = _validate_downloaded_binding_and_config(req, config_path, binding_path)

        # Refuse pre-existing or uncertain per-run inputs before any stage write.
        for _, manifest, expected in manifests:
            for item in expected:
                code, output = runner.run(["hdfs", "dfs", "-test", "-e", item["destination"]], 30, "check_phase4_destination_absent", (0, 1))
                _need(code == 1 and not output.strip(), "Phase4 input destination exists or its state is uncertain; no overwrite")
        binding_exists, binding_existence_output = runner.run(["hdfs", "dfs", "-test", "-e", req["executionBinding"]["hdfsUri"]], 30, "check_phase4_binding_absent", (0, 1))
        _need(binding_exists == 1 and not binding_existence_output.strip(), "Phase4 execution binding destination exists or its state is uncertain; no overwrite")
        runtime = req["runtimeArchive"]
        runtime_dest = runtime["hdfsUri"]
        exists_code, existence_output = runner.run(["hdfs", "dfs", "-test", "-e", runtime_dest], 30, "check_yarn_archive_exists", (0, 1))
        runtime_proof: dict[str, Any] | None = None
        if exists_code == 0:
            readback = base / "yarn-runtime-existing.readback"
            runner.run(["hdfs", "dfs", "-get", runtime_dest, str(readback)], MAX_CHILD_SECONDS, "readback_existing_yarn_archive")
            _need(readback.is_file() and readback.stat().st_size == runtime["bytes"] and sha256_file(readback) == runtime["sha256"], "existing YARN archive differs from approved immutable binding; stop without overwrite")
            runtime_proof = {"mode": "EXISTING_EXACT_READBACK_REUSE", "destination": runtime_dest, "uri": runtime["uri"], "versionId": runtime["versionId"], "sha256": runtime["sha256"], "bytes": runtime["bytes"], "hdfsReadback": "PASS"}
        else:
            _need(not existence_output.strip(), "YARN HDFS existence check returned an error; outcome uncertain, no overwrite or retry")
        for bucket_name, manifest, expected in manifests:
            manifest_path = base / f"{bucket_name}.manifest.json"
            receipt_path = base / f"{bucket_name}.receipt.json"
            manifest_path.write_text(json.dumps(manifest, separators=(",", ":")), encoding="utf-8")
            command = [sys.executable, str(stager_path), "--manifest", str(manifest_path), "--receipt", str(receipt_path), "--execute-stage"]
            runner.run(command, MAX_CHILD_SECONDS, f"stage_{bucket_name}")
            verified_rows = _receipt(receipt_path, manifest, expected)
            stage_proofs.append({"bucket": manifest["bucket"], "receiptSha256": sha256_file(receipt_path), "objects": verified_rows})
        # Confirm the exact nine destinations again before submission.
        _need(sum(len(x[2]) for x in manifests) == 9, "all nine destinations were not staged")
        if runtime_proof is None:
            runtime_manifest = req["runtimeStageManifest"]
            manifest_path = base / "yarn-runtime.manifest.json"
            receipt_path = base / "yarn-runtime.receipt.json"
            manifest_path.write_text(json.dumps(runtime_manifest, separators=(",", ":")), encoding="utf-8")
            runner.run([sys.executable, str(stager_path), "--manifest", str(manifest_path), "--receipt", str(receipt_path), "--execute-stage"], MAX_CHILD_SECONDS, "stage_yarn_runtime")
            verified = _receipt(receipt_path, runtime_manifest, [checked["runtimeObject"]])
            runtime_proof = {"mode": "STAGED_EXACT_VERSION", "receiptSha256": sha256_file(receipt_path), "object": verified[0]}
        runner.run(["hdfs", "dfs", "-put", str(binding_path), req["executionBinding"]["hdfsUri"]], MAX_CHILD_SECONDS, "publish_phase4_execution_binding")
        binding_readback = base / "execution-binding.readback.json"
        runner.run(["hdfs", "dfs", "-get", req["executionBinding"]["hdfsUri"], str(binding_readback)], MAX_CHILD_SECONDS, "readback_phase4_execution_binding")
        _need(binding_readback.is_file() and not binding_readback.is_symlink() and binding_readback.stat().st_size == req["executionBinding"]["bytes"] and sha256_file(binding_readback) == req["executionBinding"]["sha256"] and binding_readback.read_bytes() == binding_path.read_bytes(), "Phase4 execution binding HDFS readback mismatch; no Hadoop submit")
        _, output = runner.run([req["hadoopExecutable"], "jar", str(jar_path), MAIN_CLASS,
                                config_path.as_uri(), req["config"]["sha256"], str(req["config"]["bytes"])],
                               MAX_CHILD_SECONDS, "phase4_main")
        result = {"status": "SUBMITTED" if runner.execute else "PLAN_ONLY", "operationId": req["operationId"], "runId": req["runId"], "account": req["account"], "region": req["region"], "clusterId": req["clusterId"], "stagedObjectCount": 9, "runtimeArchiveProof": runtime_proof, "stagerSourceSha256": req["stagerSha256"], "helperSourceSha256": req["helperSha256"], "configSourceUri": req["config"]["uri"], "configVersionId": req["config"]["versionId"], "configSha256": req["config"]["sha256"], "configBytes": req["config"]["bytes"], "configSubmittedAs": "verified-local-file-uri", "executionBindingUri": req["executionBinding"]["uri"], "executionBindingVersionId": req["executionBinding"]["versionId"], "executionBindingSha256": req["executionBinding"]["sha256"], "executionBindingBytes": req["executionBinding"]["bytes"], "executionBindingHdfsReadback": "PASS" if runner.execute else None, "executionId": binding_doc["executionId"], "jarSourceUri": req["phase4Jar"]["uri"], "jarVersionId": req["phase4Jar"]["versionId"], "jarSha256": req["phase4Jar"]["sha256"], "stagingProofs": stage_proofs, "effects": list(runner.effects), "hadoopExit": 0 if runner.execute else None, "hadoopOutputSha256": sha256_bytes(output.encode("utf-8")) if runner.execute else None, "hadoopOutputTruncated": runner.last_output_truncated}
        _need(len(json.dumps(result, sort_keys=True, separators=(",", ":")).encode("utf-8")) <= MAX_SMALL_FILE, "sanitized result exceeds byte limit")
        return result


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--request", required=True, type=Path)
    parser.add_argument("--request-sha256", required=True)
    parser.add_argument("--execute", action="store_true")
    args = parser.parse_args(argv)
    requested_path = args.request.absolute()
    _need(not requested_path.is_symlink(), "request symlink is forbidden")
    request_path = requested_path.resolve()
    _need(request_path.is_file() and not request_path.is_symlink(), "request must be a regular non-symlink file")
    _need(0 < request_path.stat().st_size <= 16 * 1024 * 1024, "request exceeds byte limit")
    with request_path.open("rb") as stream:
        raw = stream.read(16 * 1024 * 1024 + 1)
    _need(len(raw) == request_path.stat().st_size and len(raw) <= 16 * 1024 * 1024, "request changed or exceeds byte limit")
    _need(re.fullmatch(r"[0-9a-f]{64}", args.request_sha256) is not None and sha256_bytes(raw) == args.request_sha256, "literal request SHA-256 mismatch")
    try:
        req = json.loads(raw, object_pairs_hook=_unique_pairs, parse_constant=_reject_constant)
    except json.JSONDecodeError as exc:
        raise RequestError("request is invalid JSON") from exc
    script = Path(__file__).resolve()
    root = script.parent.parent
    _need(request_path == (root / "phase4" / str(req.get("runId", "")) / "execution-request.json").resolve(), "request must use the immutable per-run request path")
    stager = script.parent / "stage_hdfs_bundle.py"
    checked = validate_request(req, helper_path=script, stager_path=stager)
    result_path = _safe_result(req, root)
    deadline = time.monotonic() + MAX_OPERATION_SECONDS
    runner = Runner(args.execute, deadline)
    result = execute_request(req, checked, stager_path=stager, runner=runner)
    result_path.parent.mkdir(parents=True, exist_ok=True)
    temp = result_path.with_suffix(result_path.suffix + ".tmp")
    _need(not temp.exists() and not temp.is_symlink(), "result temporary path already exists")
    temp.write_text(json.dumps(result, sort_keys=True, separators=(",", ":")) + "\n", encoding="utf-8")
    temp.replace(result_path)
    print(json.dumps({"status": result["status"], "result": str(result_path), "runId": req["runId"], "stagedObjectCount": 9}, sort_keys=True))
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except RequestError as exc:
        print(json.dumps({"status": "REFUSED", "reason": str(exc)}, sort_keys=True), file=sys.stderr)
        raise SystemExit(2)
