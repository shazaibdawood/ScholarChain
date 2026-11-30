"""Fixed Phase 6 template derivation, Spark submission, and evidence export.

This candidate reuses the adopted exact-version S3/HDFS stager and bounded
Phase6 evidence exporter. It does not own deployment authority. It accepts one
externally approved request and never retries an operation after effects.
"""
from __future__ import annotations

import argparse
import gzip
import hashlib
import json
import os
from pathlib import Path, PurePosixPath
import re
import signal
import shutil
import subprocess
import sys
import tempfile
import threading
import time
import zipfile
from datetime import datetime
from urllib.parse import urlsplit

REGION = "us-east-2"
APPLICATION_SOURCE = "8edcd46c5dde47e29226bbf38a9de9515f5ffea1"
REQUEST_SCHEMA = "scholarchain.phase6-stage-submit-export.v10"
MAIN_CLASS = "edu.uic.scholarchain.spark.Phase6Main"
SPARK_JAR_SHA256 = "f2864aaeff69f171f4ffdbd46965c9f89485beca96f3cc0ff57ba8949c3a3baf"
SPARK_JAR_BYTES = 10252089
RESOLVER_MAIN_CLASS = "edu.uic.scholarchain.entityresolution.BoundedLocalResolverCli"
# Current deterministic v03 build candidate. Replace only after the builder's
# final file-cap review; this pin is not a claim of runtime qualification.
RESOLVER_JAR_SHA256: str | None = "16f51dce0f45ff7b0b605faa3b7e8514d4cf7e672c0093e56186005b501b05ab"
RESOLVER_JAR_BYTES = 10611351
RESOLVER_JAR_MAX_BYTES = 512 * 1024 * 1024
RESOLVER_MAX_UNCOMPRESSED_BYTES = 512 * 1024 * 1024
RESOLVER_MAX_RECORDS = 1_000_000
RESOLVER_MAX_FILES = 4096
RESOLVER_MAX_OUTPUT_BYTES = 16 * 1024 * 1024
RESOLVER_INPUT_KINDS = ("match-candidate", "work", "author-mention", "profile", "metadata", "exact-index")
RESOLVER_OUTPUT_FIELDS = {"accepted", "rejected", "unresolved", "conflicts", "humanQueue",
                          "duplicateOccurrences", "retainedCandidates", "policyVersion", "runId",
                          "originalCandidates", "candidateAliases", "auditTrace"}
SELECTOR_SOURCE_SHA256 = "8cac24e0790e5506c316e564f6e3faf6783b4d2d4115a535ecc44a9eeb4cc0f2"
SELECTOR_POLICY_SHA256 = "8b9373347b87842ac2cc665f25eb0f3c3e686652966fd1139b1707e8225024a3"
SELECTOR_SOURCE = Path(__file__).with_name("phase6_pair_selector_pinned.py")
ARTIFACT_BUCKET = "scholarchain-course-artifacts-001531385091"
LOGS_BUCKET = "scholarchain-course-logs-001531385091"
YARN_ARCHIVE_SHA256 = "42b6c92f8b181d36b127ccb2112867ff8841a057000e834344636f1035e4ed27"
YARN_ARCHIVE_BYTES = 231989229
YARN_ARCHIVE_HDFS = "hdfs:///tmp/scholarchain-phase6/runtime/sha256/42b6c92f8b181d36b127ccb2112867ff8841a057000e834344636f1035e4ed27/spark-yarn-jars-3.5.7-scala2.13.zip"
INSTALL_ROOT = Path("/opt/scholarchain-phase6")
STAGER = Path(__file__).with_name("stage_hdfs_bundle.py")
RUNTIME_ENV = INSTALL_ROOT / "runtime-env.sh"
MAX_REQUEST_BYTES = 2 * 1024 * 1024
MAX_CONFIG_BYTES = 1024 * 1024
MAX_BINDING_BYTES = 65536
MAX_SMALL_BYTES = 2 * 1024 * 1024
MAX_OBJECT_BYTES = 2 * 1024**3
MAX_CODE_ARCHIVE_BYTES = 64 * 1024 * 1024
MAX_TOTAL_BYTES = 2 * 1024**3
MAX_STAGE_OBJECTS = 10000
MAX_DISCOVERED_HDFS_NODES = MAX_STAGE_OBJECTS * 2 + 512
MAX_OUTPUT_BYTES = 65536
MAX_OUTPUT_MANIFEST_BYTES = 2 * 1024 * 1024
MAX_OPERATION_SECONDS = 8100
RUN_RE = re.compile(r"run-[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}")
SHA_RE = re.compile(r"[0-9a-f]{64}")
VERSION_RE = re.compile(r"[A-Za-z0-9+=/_.-]{1,1024}")
STAGE_ROLE_TO_REF = {
    "phase6-input-manifest": "inputManifest",
    "phase6-policy-file": "policyFile",
    "phase6-build-file": "buildFile",
    "phase6-yarn-archive": "runtimeYarnArchive",
}
NATIVE_RELATIONS = frozenset({
    "nodes", "researchers", "works", "work-observations", "work-year-conflicts",
    "topics", "institutions", "venues", "authorships", "authorship-observations",
    "resolution-decisions", "pair-candidates", "edges", "edge-evidence", "metrics",
    "maximum-team-evidence", "components", "communities", "community-edges",
    "participation", "coreness", "temporal-community-overlap", "temporal-component-overlap",
    "temporal-metric-deltas", "paths", "semantic-summaries", "source-validation",
    "source-integrity-violations", "load-manifests",
})
PHASE4_EXPORT_KINDS = (
    "work", "author-mention", "metadata", "profile", "topic", "institution",
    "team", "author-paper", "pair-candidate", "match-candidate", "exact-index",
    "block-report", "reject",
)
PHASE4_REQUIRED_JOBS = (
    "normalize-dblp", "normalize-openalex", "normalize-crossref", "normalize-orcid",
    "exact-identifiers", "blocking", "candidates", "teams", "graph-export",
)


class RequestError(ValueError):
    pass


def need(condition: bool, reason: str) -> None:
    if not condition:
        raise RequestError(reason)


def sha256_bytes(raw: bytes) -> str:
    return hashlib.sha256(raw).hexdigest()


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for block in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def _pairs(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise RequestError("duplicate JSON key")
        result[key] = value
    return result


def _constant(_value):
    raise RequestError("non-finite JSON number")


def parse_json(raw: bytes, limit: int, label: str):
    need(len(raw) <= limit, f"{label} exceeds byte limit")
    try:
        return json.loads(raw, object_pairs_hook=_pairs, parse_constant=_constant)
    except (json.JSONDecodeError, UnicodeDecodeError):
        raise RequestError(f"{label} JSON invalid") from None


def canonical_json(value: object) -> bytes:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=True, allow_nan=False).encode("utf-8")


def _expiry(value: object) -> float:
    need(type(value) is str, "expiry invalid")
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
        need(parsed.tzinfo is not None and parsed.utcoffset().total_seconds() == 0, "expiry must be UTC")
        return parsed.timestamp()
    except (AttributeError, TypeError, ValueError, OverflowError):
        raise RequestError("expiry invalid") from None


def validate_ref(ref: object, *, max_bytes: int = MAX_OBJECT_BYTES) -> dict:
    need(type(ref) is dict and set(ref) == {"uri", "versionId", "sha256", "bytes"}, "S3 reference fields invalid")
    uri = ref["uri"]
    need(type(uri) is str and len(uri) <= 2048 and "%" not in uri, "S3 reference URI invalid")
    parsed = urlsplit(uri)
    need(parsed.scheme == "s3" and parsed.netloc and parsed.path.startswith("/") and not parsed.query and not parsed.fragment, "S3 reference URI invalid")
    parts = parsed.path[1:].split("/")
    need(all(part not in ("", ".", "..") for part in parts) and uri == f"s3://{parsed.netloc}/{'/'.join(parts)}", "S3 reference key invalid")
    need(type(ref["versionId"]) is str and VERSION_RE.fullmatch(ref["versionId"]) is not None and ref["versionId"] != "null", "S3 reference requires a non-null VersionId")
    need(type(ref["sha256"]) is str and SHA_RE.fullmatch(ref["sha256"]) is not None, "S3 reference SHA-256 invalid")
    need(type(ref["bytes"]) is int and 0 < ref["bytes"] <= max_bytes, "S3 reference byte size invalid")
    return ref


def _hdfs(uri: object, *, run_id: str | None = None) -> str:
    need(type(uri) is str and len(uri) <= 4096 and uri.startswith("hdfs:///"), "HDFS URI invalid")
    parsed = urlsplit(uri)
    need(parsed.scheme == "hdfs" and not parsed.netloc and not parsed.query and not parsed.fragment and ".." not in parsed.path.split("/"), "HDFS URI unsafe")
    if run_id is not None:
        need(run_id in parsed.path.split("/"), "HDFS URI is not run-scoped")
    return uri


def _template_ref(value: object, name: str, limit: int) -> dict:
    ref = validate_ref(value, max_bytes=limit)
    return ref


def validate_request(req: object, *, now: float | None = None, resolver_sha256: str | None = None,
                     resolver_bytes: int | None = None) -> dict:
    required = {
        "schema", "account", "region", "clusterId", "runId", "operationId", "sourceCommit",
        "applicationSourceCommit", "candidateSha256", "planSha256", "expiresAtUtc", "sparkBundle",
        "phase6ConfigTemplate", "executionBindingTemplate", "pairSelection", "inputManifest",
        "policyFile", "buildFile", "codeRootArchive",
        "runtimeYarnArchive", "runtimeManifest", "phase4Outputs", "stageManifests", "paths",
        "export", "toolPins", "selectorModule", "sparkResources", "resolverArtifact", "resolverLimits",
    }
    need(type(req) is dict and set(req) == required and req.get("schema") == REQUEST_SCHEMA, "request schema or fields invalid")
    account, run_id = req["account"], req["runId"]
    need(type(account) is str and re.fullmatch(r"[0-9]{12}", account) is not None and req["region"] == REGION, "account/region invalid")
    need(type(req["clusterId"]) is str and re.fullmatch(r"j-[A-Za-z0-9]{8,24}", req["clusterId"]) is not None, "cluster id invalid")
    need(type(run_id) is str and RUN_RE.fullmatch(run_id) is not None, "run id must be run-UUIDv4")
    need(type(req["operationId"]) is str and re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._:-]{0,127}", req["operationId"]) is not None, "operation id invalid")
    need(type(req["sourceCommit"]) is str and re.fullmatch(r"[0-9a-f]{40}", req["sourceCommit"]) is not None, "host source commit invalid")
    need(req["applicationSourceCommit"] == APPLICATION_SOURCE, "application source commit is not qualified 8ed")
    need(type(req["candidateSha256"]) is str and SHA_RE.fullmatch(req["candidateSha256"]) is not None, "candidate digest invalid")
    need(type(req["planSha256"]) is str and SHA_RE.fullmatch(req["planSha256"]) is not None, "plan digest invalid")
    expiry = _expiry(req["expiresAtUtc"])
    need((time.time() if now is None else now) < expiry, "request expired")

    for field, limit in (("sparkBundle", MAX_OBJECT_BYTES), ("phase6ConfigTemplate", MAX_CONFIG_BYTES), ("executionBindingTemplate", MAX_BINDING_BYTES), ("inputManifest", MAX_CONFIG_BYTES), ("policyFile", MAX_SMALL_BYTES), ("buildFile", MAX_SMALL_BYTES), ("runtimeYarnArchive", MAX_OBJECT_BYTES), ("runtimeManifest", MAX_SMALL_BYTES)):
        ref = req[field]
        if field in {"phase6ConfigTemplate", "executionBindingTemplate"}:
            _template_ref(ref, field, limit)
        elif field in {"inputManifest", "runtimeYarnArchive"}:
            need(type(ref) is dict and set(ref) == {"uri", "versionId", "sha256", "bytes", "hdfsUri"}, f"{field} fields invalid")
            validate_ref({k: ref[k] for k in ("uri", "versionId", "sha256", "bytes")}, max_bytes=limit)
            _hdfs(ref["hdfsUri"], run_id=None if field == "runtimeYarnArchive" else run_id)
            if field != "runtimeYarnArchive":
                need(ref["hdfsUri"].startswith(f"hdfs:///scholarchain/phase6/{run_id}/"), f"{field} HDFS destination outside fixed Phase6 run root")
        elif field in {"policyFile", "buildFile"}:
            need(type(ref) is dict and set(ref) == {"uri", "versionId", "sha256", "bytes", "hdfsUri", "localAlias"}, f"{field} fields invalid")
            validate_ref({k: ref[k] for k in ("uri", "versionId", "sha256", "bytes")}, max_bytes=limit)
            _hdfs(ref["hdfsUri"], run_id=run_id)
            need(ref["hdfsUri"].startswith(f"hdfs:///scholarchain/phase6/{run_id}/"), f"{field} HDFS destination outside fixed Phase6 run root")
            expected_alias = "phase5-policy.conf" if field == "policyFile" else "build.sbt"
            need(ref["localAlias"] == expected_alias, f"{field} local alias invalid")
        else:
            validate_ref(ref, max_bytes=limit)
    need(req["policyFile"]["bytes"] <= 64 * 1024,
         "Phase5 policy HOCON exceeds the fixed resolver input limit")

    selector = req["pairSelection"]
    need(type(selector) is dict and set(selector) == {"procedureSha256", "minimumSelectedPairs", "maximumSelectedPairs", "windowLabel"}, "pair selector binding fields invalid")
    need(type(selector["procedureSha256"]) is str and selector["procedureSha256"] == SELECTOR_SOURCE_SHA256, "pair selector source pin mismatch")
    need(type(selector["minimumSelectedPairs"]) is int and selector["minimumSelectedPairs"] == 1 and type(selector["maximumSelectedPairs"]) is int and selector["maximumSelectedPairs"] == 1, "exactly one pair required")
    need(type(selector["windowLabel"]) is str and re.fullmatch(r"[A-Za-z0-9._-]{1,64}", selector["windowLabel"]) is not None, "selector window label invalid")
    validate_spark_resources(req["sparkResources"])
    selector_ref = validate_ref(req["selectorModule"], max_bytes=256 * 1024)
    need(selector_ref["sha256"] == SELECTOR_SOURCE_SHA256, "selector module reference differs from pinned source")
    resolver_pin = RESOLVER_JAR_SHA256 if resolver_sha256 is None else resolver_sha256
    resolver_size = RESOLVER_JAR_BYTES if resolver_bytes is None else resolver_bytes
    resolver_ref = validate_ref(req["resolverArtifact"], max_bytes=RESOLVER_JAR_MAX_BYTES)
    resolver_uri = urlsplit(resolver_ref["uri"])
    need(resolver_uri.netloc == ARTIFACT_BUCKET and resolver_uri.path.startswith("/artifacts/phase15/"),
         "Phase5 resolver FATJAR is outside the fixed owned artifact prefix")
    need(resolver_pin is not None and SHA_RE.fullmatch(resolver_pin) is not None and
         type(resolver_size) is int and resolver_size > 0 and
         resolver_ref["sha256"] == resolver_pin and resolver_ref["bytes"] == resolver_size,
         "Phase5 resolver FATJAR reference differs from the fixed build candidate pin")
    limits = req["resolverLimits"]
    limit_keys = {"maxUncompressedBytes", "maxRecords", "maxFiles", "maxOutputBytes"}
    need(type(limits) is dict and set(limits) == limit_keys, "Phase5 resolver limits fields invalid")
    limits_caps = {"maxUncompressedBytes": RESOLVER_MAX_UNCOMPRESSED_BYTES,
                   "maxRecords": RESOLVER_MAX_RECORDS, "maxFiles": RESOLVER_MAX_FILES,
                   "maxOutputBytes": RESOLVER_MAX_OUTPUT_BYTES}
    for key, cap in limits_caps.items():
        need(type(limits[key]) is int and 1 <= limits[key] <= cap, f"Phase5 resolver {key} exceeds its fixed bound")
    spark_jar = req["sparkBundle"]
    need(type(spark_jar) is dict and set(spark_jar) == {"uri", "versionId", "sha256", "bytes"}, "Spark bundle reference invalid")
    validate_ref(spark_jar, max_bytes=MAX_OBJECT_BYTES)
    need(spark_jar["sha256"] == SPARK_JAR_SHA256 and spark_jar["bytes"] == SPARK_JAR_BYTES, "Spark bundle is not the qualified Phase6 jar")
    need(sha256_file(SELECTOR_SOURCE) == SELECTOR_SOURCE_SHA256, "selector source bytes differ from metadata-owner pin")
    code = req["codeRootArchive"]
    need(type(code) is dict and set(code) == {"uri", "versionId", "sha256", "bytes", "subtreePath", "treeSha256"}, "code-root archive fields invalid")
    validate_ref({k: code[k] for k in ("uri", "versionId", "sha256", "bytes")}, max_bytes=MAX_CODE_ARCHIVE_BYTES)
    need(type(code["subtreePath"]) is str and code["subtreePath"] and ".." not in code["subtreePath"].split("/"), "code-root subtree invalid")
    need(type(code["treeSha256"]) is str and SHA_RE.fullmatch(code["treeSha256"]) is not None, "code-root tree digest invalid")

    phase4 = req["phase4Outputs"]
    phase4_fields = {"producerRunId", "snapshot", "hadoopOutputRoot", "hadoopConfigSha256", "inputManifestSha256", "executionId", "nativeGraphRoot", "resolutionPath"}
    need(type(phase4) is dict and set(phase4) == phase4_fields, "Phase4 output fields invalid")
    need(type(phase4["producerRunId"]) is str and RUN_RE.fullmatch(phase4["producerRunId"]) is not None, "Phase4 producer run invalid")
    need(type(phase4["snapshot"]) is str and re.fullmatch(r"[A-Za-z0-9._-]{1,128}", phase4["snapshot"]) is not None, "Phase4 snapshot invalid")
    need(type(phase4["executionId"]) is str and re.fullmatch(r"[A-Za-z0-9._:-]{1,128}", phase4["executionId"]) is not None, "Phase4 execution ID invalid")
    for field in ("hadoopConfigSha256", "inputManifestSha256"):
        need(type(phase4[field]) is str and SHA_RE.fullmatch(phase4[field]) is not None, f"Phase4 {field} invalid")
    # The maintained producer encodes its run binding as `run=<uuid>` rather
    # than a bare UUID path segment. Validate HDFS URI safety here, then bind
    # that exact run and snapshot in the suffix check below. Other request
    # paths continue to use `_hdfs(..., run_id=...)` unchanged.
    _hdfs(phase4["hadoopOutputRoot"])
    expected_p4_root = phase4["hadoopOutputRoot"].rstrip("/")
    need(expected_p4_root.endswith(f"/run={phase4['producerRunId']}/snapshot={phase4['snapshot']}"), "Phase4 output root does not bind run/snapshot")
    _hdfs(phase4["nativeGraphRoot"])
    need(phase4["nativeGraphRoot"] == expected_p4_root + "/graph-export/schema_version=1", "Phase4 graph root omits exact schema_version=1 hierarchy")
    _hdfs(phase4["resolutionPath"])

    manifests = req["stageManifests"]
    need(type(manifests) is list and 1 <= len(manifests) <= 2, "one or two bucket stage manifests required")
    buckets = set()
    for item in manifests:
        need(type(item) is dict and set(item) == {"bucket", "manifest"}, "stage manifest reference invalid")
        bucket = item["bucket"]
        expected_buckets = {f"scholarchain-course-raw-{account}", ARTIFACT_BUCKET}
        need(type(bucket) is str and bucket in expected_buckets and bucket not in buckets, "stage bucket invalid or duplicated")
        ref = validate_ref(item["manifest"], max_bytes=MAX_CONFIG_BYTES)
        need(urlsplit(ref["uri"]).netloc == bucket, "stage manifest URI bucket mismatch")
        buckets.add(bucket)

    paths = req["paths"]
    need(type(paths) is dict and set(paths) == {"nativeGraphRoot", "resolutionPath", "outputRoot", "checkpointDir", "eventLogDir", "inputManifestPath", "derivationReceiptPath", "phase4GraphInventoryPath"}, "Phase6 paths invalid")
    need(paths["nativeGraphRoot"] == phase4["nativeGraphRoot"] and paths["resolutionPath"] == phase4["resolutionPath"], "Phase6 input path differs from Phase4 outputs")
    for key in paths:
        expected_run = phase4["producerRunId"] if key == "nativeGraphRoot" else (None if key == "resolutionPath" else run_id)
        if key == "nativeGraphRoot":
            # Exact equality with the Phase4 graph-export hierarchy above binds
            # this path to producerRunId using the producer's `run=<uuid>` form.
            _hdfs(paths[key])
        else:
            _hdfs(paths[key], run_id=expected_run)
    exp = req["export"]
    need(type(exp) is dict and set(exp) == {"bucket", "hdfsRoot", "destinationPrefix"}, "export fields invalid")
    need(type(exp["bucket"]) is str and re.fullmatch(r"[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]", exp["bucket"]) is not None, "export bucket invalid")
    _hdfs(exp["hdfsRoot"], run_id=run_id)
    root = exp["hdfsRoot"].rstrip("/")
    need(paths["outputRoot"] == root + "/output" and paths["checkpointDir"] == root + "/checkpoints" and paths["eventLogDir"] == root + "/events", "Phase6 output roots invalid")
    need(paths["inputManifestPath"] == req["inputManifest"]["hdfsUri"], "input manifest path mismatch")
    need(paths["derivationReceiptPath"] == root + "/input/phase6-derivation.json", "derivation receipt path invalid")
    need(paths["phase4GraphInventoryPath"] == root + "/input/phase4-graph-inventory.json", "Phase4 graph inventory path invalid")
    need(exp["bucket"] == LOGS_BUCKET, "Phase6 evidence must use the approved logs bucket")
    need(exp["destinationPrefix"] == f"emr/{run_id}/phase15-native-ab-20261126-01", "Phase6 evidence prefix differs from approved run-scoped target")
    yarn = req["runtimeYarnArchive"]
    need(yarn["sha256"] == YARN_ARCHIVE_SHA256 and yarn["bytes"] == YARN_ARCHIVE_BYTES and yarn["hdfsUri"] == YARN_ARCHIVE_HDFS, "YARN runtime archive differs from approved runtime profile")
    for field in ("inputManifest", "policyFile", "buildFile", "codeRootArchive", "selectorModule", "sparkBundle", "phase6ConfigTemplate", "executionBindingTemplate", "runtimeYarnArchive", "runtimeManifest"):
        ref = req[field]
        ref_uri = ref["uri"]
        expected_bucket = ARTIFACT_BUCKET
        need(urlsplit(ref_uri).netloc == expected_bucket and urlsplit(ref_uri).path.startswith("/artifacts/"), f"{field} must use the owned artifacts prefix")
    need(urlsplit(req["selectorModule"]["uri"]).path.startswith("/artifacts/phase15/"), "selector source is outside fixed package prefix")
    pins = req["toolPins"]
    need(type(pins) is dict and set(pins) == {"helperSha256", "stagerSha256", "runtimeEnvSha256"}, "tool pin fields invalid")
    need(all(type(v) is str and SHA_RE.fullmatch(v) is not None for v in pins.values()), "tool SHA pin invalid")
    return req


def load_selector(module_path: Path):
    need(module_path.is_file() and not module_path.is_symlink(), "pinned selector module missing")
    need(sha256_file(module_path) == SELECTOR_SOURCE_SHA256, "pinned selector module digest mismatch")
    import importlib.util
    spec = importlib.util.spec_from_file_location("phase6_pair_selector_pinned", module_path)
    need(spec is not None and spec.loader is not None, "cannot load pinned selector")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    need(module.policy_sha256() == SELECTOR_POLICY_SHA256, "selector policy differs from approved policy pin")
    return module


def validate_spark_resources(value: object) -> dict:
    keys = {"profile", "executorCores", "executorMemoryMiB", "executorMemoryOverheadMiB",
            "driverCores", "driverMemoryMiB", "driverMemoryOverheadMiB", "dynamicAllocation",
            "executorInstances", "defaultParallelism", "sqlShufflePartitions"}
    need(type(value) is dict and set(value) == keys, "Spark resource profile fields invalid")
    profile = value["profile"]
    need(type(profile) is str and profile in {"A", "B"}, "Spark resource profile is not approved A/B")
    profile_values = {
        "A": {"dynamicAllocation": False, "executorInstances": 2,
              "defaultParallelism": 8, "sqlShufflePartitions": 8},
        "B": {"dynamicAllocation": True, "executorInstances": 2,
              "defaultParallelism": 20, "sqlShufflePartitions": 20},
    }[profile]
    expected = {"profile": profile, "executorCores": 1, "executorMemoryMiB": 2048,
                "executorMemoryOverheadMiB": 512, "driverCores": 1, "driverMemoryMiB": 2048,
                "driverMemoryOverheadMiB": 512, **profile_values}
    need(value == expected and all(type(value[k]) is type(expected[k]) for k in keys),
         "Spark resource profile differs from fixed reviewed A/B settings")
    return value


def spark_resource_conf(value: dict, event_log_dir: str) -> list[str]:
    value = validate_spark_resources(value)
    rows = {
        "spark.executor.cores": str(value["executorCores"]),
        "spark.executor.memory": f"{value['executorMemoryMiB']}m",
        "spark.executor.memoryOverhead": f"{value['executorMemoryOverheadMiB']}m",
        "spark.driver.cores": str(value["driverCores"]),
        "spark.driver.memory": f"{value['driverMemoryMiB']}m",
        "spark.driver.memoryOverhead": f"{value['driverMemoryOverheadMiB']}m",
        "spark.executor.instances": str(value["executorInstances"]),
        "spark.default.parallelism": str(value["defaultParallelism"]),
        "spark.sql.shuffle.partitions": str(value["sqlShufflePartitions"]),
        "spark.dynamicAllocation.enabled": str(value["dynamicAllocation"]).lower(),
        "spark.shuffle.service.enabled": "false",
        "spark.eventLog.enabled": "true",
        "spark.eventLog.dir": event_log_dir,
        "spark.authenticate": "true",
        "spark.network.crypto.enabled": "true",
        "spark.network.crypto.saslFallback": "false",
        "spark.network.crypto.authEngineVersion": "2",
        "spark.network.crypto.cipher": "AES/GCM/NoPadding",
    }
    if value["profile"] == "B":
        rows.update({
            "spark.dynamicAllocation.initialExecutors": "2",
            "spark.dynamicAllocation.minExecutors": "2",
            "spark.dynamicAllocation.maxExecutors": "5",
            "spark.dynamicAllocation.shuffleTracking.enabled": "true",
        })
    return [item for key, setting in rows.items() for item in ("--conf", key + "=" + setting)]


def command_spark_configuration(argv: list[str]) -> dict[str, str]:
    """Return effective --conf values from the fixed command, rejecting overrides."""
    result: dict[str, str] = {}
    index = 0
    while index < len(argv):
        if argv[index] == "--conf":
            need(index + 1 < len(argv), "Spark --conf missing value")
            row = argv[index + 1]
            need(type(row) is str and "=" in row, "Spark --conf malformed")
            key, value = row.split("=", 1)
            need(bool(key) and key not in result, "duplicate Spark --conf key")
            result[key] = value
            index += 2
        else:
            index += 1
    return result


MAX_GRAPH_ROW_BYTES = 64 * 1024
MAX_AUTHOR_ROWS = 250000
MAX_WORK_ROWS = 300000
MAX_PAIR_ROWS = 400000
MAX_AUTHOR_BYTES = 128 * 1024 * 1024
MAX_WORK_BYTES = 128 * 1024 * 1024
MAX_PAIR_BYTES = 512 * 1024 * 1024


def _iter_relation_rows(runner, relation_root: str, *, expected_kind: str, max_bytes: int, max_rows: int, scratch: Path, local_parts: list[Path] | None = None):
    required = {
        "author-paper": {"mentionId", "workId", "provenance"},
        "work": {"workId", "provenance"},
        "pair-candidate": {"mentionA", "mentionB", "workId", "year", "provenance"},
    }.get(expected_kind)
    need(required is not None, "unknown fixed Phase4 relation kind")
    if local_parts is None:
        files = _hdfs_files(runner, relation_root)
        need(files, f"Phase4 {expected_kind} relation is empty")
        sized = []
        compressed_total = 0
        for source in files:
            value = runner.capture(["hdfs", "dfs", "-stat", "%b", source], timeout=60, effect="stat_phase4_graph_file", max_bytes=128)
            try:
                size = int(value.decode("ascii").strip())
            except (UnicodeDecodeError, ValueError):
                raise RequestError("Phase4 graph file size is invalid") from None
            need(size >= 0 and compressed_total + size <= max_bytes, f"Phase4 {expected_kind} compressed-byte cap exceeded")
            compressed_total += size
            sized.append((source, size, None))
    else:
        need(local_parts, f"Phase4 {expected_kind} relation is empty")
        sized = []
        total = 0
        for local in local_parts:
            need(local.is_file() and not local.is_symlink(), "Phase4 inventory cache file missing or unsafe")
            size = local.stat().st_size
            total += size
            need(total <= max_bytes, f"Phase4 {expected_kind} compressed-byte cap exceeded")
            sized.append((None, size, local))

    def rows():
        row_count = 0
        decoded_total = 0
        for index, (source, expected_bytes, cached_local) in enumerate(sized):
            local = cached_local or scratch / f"phase4-{expected_kind}-{index:05d}.part"
            if cached_local is None:
                runner.run(["hdfs", "dfs", "-get", source, str(local)], timeout=300, effect="download_phase4_graph_part")
            need(local.is_file() and not local.is_symlink() and local.stat().st_size == expected_bytes, "Phase4 graph part differs from HDFS stat")
            with local.open("rb") as probe:
                compressed = probe.read(2) == b"\x1f\x8b"
            try:
                stream_context = gzip.open(local, "rb") if compressed else local.open("rb")
                with stream_context as stream:
                    while True:
                        line = stream.readline(MAX_GRAPH_ROW_BYTES + 1)
                        if not line:
                            break
                        need(len(line) <= MAX_GRAPH_ROW_BYTES, f"Phase4 {expected_kind} row-byte cap exceeded")
                        decoded_total += len(line)
                        need(decoded_total <= max_bytes, f"Phase4 {expected_kind} decoded-byte cap exceeded")
                        if line in (b"\n", b"\r\n"):
                            continue
                        row = parse_json(line, MAX_GRAPH_ROW_BYTES, "Phase4 graph row")
                        need(type(row) is dict and required.issubset(row), "Phase4 row fields do not match fixed relation directory")
                        row_count += 1
                        need(row_count <= max_rows, f"Phase4 {expected_kind} row-count cap exceeded")
                        yield row
            except (OSError, EOFError):
                raise RequestError(f"Phase4 {expected_kind} JSONL part is unreadable") from None
        need(row_count > 0, f"Phase4 {expected_kind} relation is empty")
    return rows()


def _validate_phase4_summary(raw: bytes, req: dict) -> dict:
    summary = parse_json(raw, MAX_SMALL_BYTES, "Phase4 Hadoop summary")
    need(type(summary) is dict and set(summary) == {"schemaVersion", "runId", "snapshot", "status", "output", "jobs", "counters", "nativeBinding"}, "Phase4 summary fields invalid")
    p4 = req["phase4Outputs"]
    need(summary["schemaVersion"] == 1 and summary["runId"] == p4["producerRunId"] and summary["snapshot"] == p4["snapshot"], "Phase4 summary run/snapshot mismatch")
    need(summary["status"] == "SUCCEEDED" and summary["output"] == p4["hadoopOutputRoot"], "Phase4 summary is not successful or output root differs")
    jobs = summary["jobs"]
    need(type(jobs) is list and len(jobs) == len(PHASE4_REQUIRED_JOBS), "Phase4 job summary count invalid")
    seen = set()
    for row in jobs:
        need(type(row) is dict and set(row) == {"name", "jobId", "status", "counters"}, "Phase4 job row fields invalid")
        need(row["name"] in PHASE4_REQUIRED_JOBS and row["name"] not in seen, "Phase4 job name missing or duplicated")
        need(type(row["jobId"]) is str and row["jobId"] and row["status"] == "SUCCEEDED" and type(row["counters"]) is dict, "Phase4 job did not succeed")
        seen.add(row["name"])
    need(seen == set(PHASE4_REQUIRED_JOBS), "Phase4 required jobs differ")
    need(type(summary["counters"]) is dict, "Phase4 counters invalid")
    binding = summary["nativeBinding"]
    binding_fields = {"schemaVersion", "sourceCommit", "candidateSha256", "inputManifestSha256", "configSha256", "executionId", "runId", "inputs", "jobs", "counters", "status"}
    need(type(binding) is dict and set(binding) == binding_fields, "Phase4 native binding fields invalid")
    need(binding["schemaVersion"] == 1 and binding["sourceCommit"] == req["applicationSourceCommit"] and binding["candidateSha256"] == req["candidateSha256"], "Phase4 native binding source/candidate mismatch")
    need(binding["inputManifestSha256"] == p4["inputManifestSha256"] and binding["configSha256"] == p4["hadoopConfigSha256"] and binding["executionId"] == p4["executionId"] and binding["runId"] == p4["producerRunId"] and binding["status"] == "SUCCEEDED", "Phase4 native binding identity/status mismatch")
    need(binding["jobs"] == jobs and binding["counters"] == summary["counters"], "Phase4 native binding summary differs from producer summary")
    inputs = binding["inputs"]
    need(type(inputs) is dict and set(inputs) == {"dblp", "openalex", "crossref", "orcid"}, "Phase4 native input families invalid")
    for role, item in inputs.items():
        need(type(item) is dict and set(item) == {"path", "sha256", "sidecarPath", "sidecarSha256"}, f"Phase4 {role} input binding fields invalid")
        need(type(item["path"]) is str and item["path"] and type(item["sidecarPath"]) is str and item["sidecarPath"], f"Phase4 {role} input path invalid")
        need(type(item["sha256"]) is str and SHA_RE.fullmatch(item["sha256"]) is not None and type(item["sidecarSha256"]) is str and SHA_RE.fullmatch(item["sidecarSha256"]) is not None, f"Phase4 {role} input digest invalid")
    return summary


def _phase4_graph_inventory(runner, graph_root: str, scratch: Path) -> tuple[dict, dict[str, list[str]], dict[str, list[Path]]]:
    records = []
    by_kind: dict[str, list[str]] = {}
    local_by_kind: dict[str, list[Path]] = {}
    total_bytes = 0
    total_decoded_bytes = 0
    total_files = 0
    kind_bytes: dict[str, int] = {}
    kind_rows: dict[str, int] = {}
    # List the verified graph root once. KindExportReducer creates a directory
    # only when that kind emitted rows, so per-kind `hdfs dfs -find` calls
    # incorrectly turn a valid zero-row kind into a command failure.
    for kind in PHASE4_EXPORT_KINDS:
        by_kind[kind] = []
        local_by_kind[kind] = []
        kind_bytes[kind] = 0
        kind_rows[kind] = 0
    graph_base = graph_root.rstrip("/")
    discovered = _hdfs_files(runner, graph_base)
    for source in discovered:
        relative = source[len(graph_base):].lstrip("/").split("/")
        need(len(relative) == 2 and relative[0].startswith("kind="),
             "Phase4 graph inventory path shape invalid")
        kind = relative[0][len("kind="):]
        need(kind in by_kind and relative[1], "Phase4 graph inventory contains an unsupported kind")
        by_kind[kind].append(source)
    need(by_kind["work"] and by_kind["author-paper"] and by_kind["pair-candidate"],
         "Phase4 graph lacks required selector source relations")
    for kind in PHASE4_EXPORT_KINDS:
        for index, source in enumerate(by_kind[kind]):
            stat = runner.capture(["hdfs", "dfs", "-stat", "%b", source], timeout=60, effect="stat_phase4_inventory", max_bytes=128)
            try:
                size = int(stat.decode("ascii").strip())
            except (UnicodeDecodeError, ValueError):
                raise RequestError("Phase4 inventory file size invalid") from None
            need(size > 0 and total_bytes + size <= MAX_TOTAL_BYTES, "Phase4 graph inventory exceeds aggregate bytes")
            total_bytes += size
            kind_bytes[kind] += size
            total_files += 1
            need(total_files <= MAX_STAGE_OBJECTS, "Phase4 graph inventory exceeds file count")
            local = scratch / f"inventory-{kind}-{index:05d}.part"
            runner.run(["hdfs", "dfs", "-get", source, str(local)], timeout=300, effect="download_phase4_inventory")
            need(local.is_file() and not local.is_symlink() and local.stat().st_size == size, "Phase4 inventory object changed after stat")
            raw_sha = sha256_file(local)
            local_by_kind[kind].append(local)
            decoded_rows = 0
            decoded_bytes = 0
            last_byte = b""
            with local.open("rb") as probe:
                compressed = probe.read(2) == b"\x1f\x8b"
            try:
                stream_context = gzip.open(local, "rb") if compressed else local.open("rb")
                with stream_context as stream:
                    while True:
                        chunk = stream.read(1024 * 1024)
                        if not chunk:
                            break
                        decoded_bytes += len(chunk)
                        total_decoded_bytes += len(chunk)
                        last_byte = chunk[-1:]
                        need(total_decoded_bytes <= MAX_TOTAL_BYTES, "Phase4 decoded inventory exceeds aggregate bytes")
                        decoded_rows += chunk.count(b"\n")
                    if decoded_bytes and last_byte != b"\n":
                        decoded_rows += 1
            except (OSError, EOFError):
                raise RequestError("Phase4 graph inventory part unreadable") from None
            records.append({"kind": kind, "path": source, "bytes": size, "sha256": raw_sha, "rows": decoded_rows})
            kind_rows[kind] += decoded_rows
    kinds = [{"kind": kind, "files": len(by_kind[kind]), "bytes": kind_bytes[kind], "rows": kind_rows[kind]} for kind in PHASE4_EXPORT_KINDS]
    inventory = {"schema": "scholarchain.phase4-graph-inventory.v1", "kinds": kinds, "files": records}
    inventory_raw = canonical_json(inventory)
    return {"document": inventory, "raw": inventory_raw, "sha256": sha256_bytes(inventory_raw)}, by_kind, local_by_kind


def _materialize_resolver_graph(graph_root: str, files_by_kind: dict[str, list[str]],
                                local_by_kind: dict[str, list[Path]], destination: Path) -> dict:
    """Copy complete required Phase4 relation directories without row filtering."""
    need(not destination.exists() and not destination.is_symlink(), "resolver graph destination already exists")
    need(set(files_by_kind) == set(PHASE4_EXPORT_KINDS) and
         set(local_by_kind) == set(PHASE4_EXPORT_KINDS), "complete Phase4 graph inventory required")
    copied = []
    total_bytes = 0
    for kind in RESOLVER_INPUT_KINDS:
        sources = files_by_kind.get(kind, [])
        locals_for_kind = local_by_kind.get(kind, [])
        need(len(sources) == len(locals_for_kind), f"Phase4 resolver relation incomplete: {kind}")
        need(kind != "work" or sources, "Phase4 resolver work relation is empty")
        target_dir = destination / "schema_version=1" / f"kind={kind}"
        target_dir.mkdir(parents=True, exist_ok=True)
        seen_names = set()
        for source, local in zip(sources, locals_for_kind):
            name = PurePosixPath(source).name
            need(name and name not in seen_names and name.lower().endswith((".gz", ".jsonl", ".json", ".tsv")),
                 f"Phase4 resolver input filename unsupported: {kind}")
            seen_names.add(name)
            need(local.is_file() and not local.is_symlink(), "verified Phase4 input part missing")
            target = target_dir / name
            need(not target.exists() and not target.is_symlink(), "resolver input part collision")
            shutil.copyfile(local, target)
            size = target.stat().st_size
            total_bytes += size
            need(total_bytes <= MAX_TOTAL_BYTES, "Phase4 resolver input aggregate exceeds fixed bound")
            source_sha = sha256_file(local)
            target_sha = sha256_file(target)
            need(source_sha == target_sha, "Phase4 resolver input copy changed source bytes")
            copied.append({"kind": kind, "sourceHdfsPath": source, "localRelativePath": target.relative_to(destination).as_posix(),
                           "bytes": size, "sha256": target_sha})
    need(len(copied) <= RESOLVER_MAX_FILES, "Phase4 resolver input file count exceeds fixed bound")
    return {"root": str(destination), "files": copied, "fileCount": len(copied), "totalBytes": total_bytes,
            "sourceGraphRoot": graph_root}


def _run_phase5_resolver(req: dict, runner, *, graph_files: dict[str, list[str]],
                         local_graph_parts: dict[str, list[Path]], resolver_jar: Path,
                         policy_file: Path, scratch: Path) -> dict:
    limits = req["resolverLimits"]
    need(policy_file.is_file() and not policy_file.is_symlink() and
         0 < policy_file.stat().st_size <= 64 * 1024, "Phase5 HOCON policy file outside fixed bound")
    need(resolver_jar.is_file() and not resolver_jar.is_symlink() and
         resolver_jar.stat().st_size == req["resolverArtifact"]["bytes"] and
         sha256_file(resolver_jar) == req["resolverArtifact"]["sha256"], "Phase5 resolver FATJAR local bytes mismatch")
    graph_root = scratch / "phase4-graph-export"
    graph_proof = _materialize_resolver_graph(req["phase4Outputs"]["nativeGraphRoot"], graph_files,
                                               local_graph_parts, graph_root)
    output = scratch / "phase5-resolution.json"
    need(not output.exists() and not output.is_symlink(), "Phase5 resolver output already exists")
    run_id = req["phase4Outputs"]["producerRunId"]
    destination = req["phase4Outputs"]["resolutionPath"]
    runner.assert_absent_hdfs(destination)
    command = [
        str(INSTALL_ROOT / "runtime" / "jdk" / "bin" / "java"), "-Xmx4g", "-jar", str(resolver_jar),
        "--input", str(graph_root), "--output", str(output), "--policy", str(policy_file), "--run-id", run_id,
        "--max-uncompressed-bytes", str(limits["maxUncompressedBytes"]),
        "--max-records", str(limits["maxRecords"]), "--max-files", str(limits["maxFiles"]),
        "--max-output-bytes", str(limits["maxOutputBytes"]),
    ]
    stdout = runner.run(command, timeout=MAX_OPERATION_SECONDS, effect="phase5_bounded_resolver")
    need(output.is_file() and not output.is_symlink(), "Phase5 resolver did not create its new output")
    raw = _bounded_read(output, limits["maxOutputBytes"])
    document = parse_json(raw, limits["maxOutputBytes"], "Phase5 resolver output")
    need(type(document) is dict and set(document) == RESOLVER_OUTPUT_FIELDS and document.get("runId") == run_id,
         "Phase5 resolver output schema or run ID mismatch")
    need(all(type(document[key]) is list for key in ("accepted", "rejected", "unresolved", "conflicts",
         "humanQueue", "retainedCandidates", "originalCandidates", "auditTrace")) and
         type(document["candidateAliases"]) is dict and type(document["policyVersion"]) is str and
         type(document["duplicateOccurrences"]) is int and document["duplicateOccurrences"] >= 0,
         "Phase5 resolver output field types invalid")
    output_sha = sha256_bytes(raw)
    line = stdout.decode("utf-8", "strict").strip()
    match = re.fullmatch(r"PHASE5_RESOLUTION_COMPLETE runId=(run-[0-9a-f-]{36}) records=([1-9][0-9]*) inputBytes=([1-9][0-9]*) outputBytes=([1-9][0-9]*) sha256=([0-9a-f]{64})", line)
    need(match is not None and match.group(1) == run_id and int(match.group(4)) == len(raw) and
         match.group(5) == output_sha and int(match.group(2)) <= limits["maxRecords"] and
         int(match.group(3)) <= limits["maxUncompressedBytes"], "Phase5 resolver success receipt mismatch")
    # Recheck immediately before the create-only write in case another actor
    # created the path while the bounded local resolver was running.
    runner.assert_absent_hdfs(destination)
    runner.run(["hdfs", "dfs", "-put", str(output), destination], timeout=180,
               effect="publish_phase5_resolution_create_only")
    readback = scratch / "phase5-resolution-hdfs-readback.json"
    runner.run(["hdfs", "dfs", "-get", destination, str(readback)], timeout=180,
               effect="readback_phase5_resolution")
    readback_raw = _bounded_read(readback, limits["maxOutputBytes"])
    need(readback_raw == raw and sha256_bytes(readback_raw) == output_sha,
         "Phase5 resolution HDFS readback mismatch")
    return {"mainClass": RESOLVER_MAIN_CLASS, "jarSha256": req["resolverArtifact"]["sha256"],
            "jarBytes": req["resolverArtifact"]["bytes"], "limits": dict(limits),
            "input": graph_proof, "outputHdfsPath": destination, "outputBytes": len(raw),
            "outputSha256": output_sha, "outputRunId": run_id, "readback": "PASS"}


def derive_actual_inputs(req: dict, runner, *, selector_module, scratch: Path,
                         resolver_jar: Path | None = None, policy_file: Path | None = None):
    """Validate Phase4 outputs, run the bounded resolver, then select."""
    phase4 = req["phase4Outputs"]
    summary_path = phase4["hadoopOutputRoot"].rstrip("/") + "/summary.json"
    summary_file = scratch / "phase4-summary.json"
    runner.run(["hdfs", "dfs", "-get", summary_path, str(summary_file)], timeout=180, effect="download_phase4_summary")
    summary_raw = _bounded_read(summary_file, MAX_SMALL_BYTES)
    _validate_phase4_summary(summary_raw, req)
    graph = phase4["nativeGraphRoot"].rstrip("/")
    graph_inventory, inventory_paths, local_parts = _phase4_graph_inventory(runner, graph, scratch)
    resolver_proof = None
    if resolver_jar is not None or policy_file is not None:
        need(resolver_jar is not None and policy_file is not None, "Phase5 resolver inputs incomplete")
        resolver_proof = _run_phase5_resolver(req, runner, graph_files=inventory_paths,
            local_graph_parts=local_parts, resolver_jar=resolver_jar, policy_file=policy_file, scratch=scratch)
    authors = _iter_relation_rows(runner, graph + "/kind=author-paper", expected_kind="author-paper", max_bytes=MAX_AUTHOR_BYTES, max_rows=MAX_AUTHOR_ROWS, scratch=scratch, local_parts=local_parts["author-paper"])
    works = _iter_relation_rows(runner, graph + "/kind=work", expected_kind="work", max_bytes=MAX_WORK_BYTES, max_rows=MAX_WORK_ROWS, scratch=scratch, local_parts=local_parts["work"])
    pairs = _iter_relation_rows(runner, graph + "/kind=pair-candidate", expected_kind="pair-candidate", max_bytes=MAX_PAIR_BYTES, max_rows=MAX_PAIR_ROWS, scratch=scratch, local_parts=local_parts["pair-candidate"])
    resolution_file = scratch / ("phase5-resolution-hdfs.json" if resolver_proof is not None else "phase5-resolution.json")
    runner.run(["hdfs", "dfs", "-get", phase4["resolutionPath"], str(resolution_file)], timeout=180, effect="download_phase5_resolution")
    resolution_raw = _bounded_read(resolution_file, 16 * 1024 * 1024)
    parse_json(resolution_raw, 16 * 1024 * 1024, "Phase5 resolver output")
    config_ref = req["phase6ConfigTemplate"]
    binding_ref = req["executionBindingTemplate"]
    config_raw = runner.download(config_ref, "phase6ConfigTemplate", MAX_CONFIG_BYTES)
    binding_raw = runner.download(binding_ref, "executionBindingTemplate", MAX_BINDING_BYTES)
    need(type(config_raw) is bytes and sha256_bytes(config_raw) == config_ref["sha256"] and len(config_raw) == config_ref["bytes"], "config template download mismatch")
    need(type(binding_raw) is bytes and sha256_bytes(binding_raw) == binding_ref["sha256"] and len(binding_raw) == binding_ref["bytes"], "binding template download mismatch")
    context = {"host": req["sourceCommit"], "app": req["applicationSourceCommit"], "runId": req["runId"], "clusterId": req["clusterId"], "planSha256": req["planSha256"], "operation": req["operationId"]}
    provenance = {
        "phase4RunId": phase4["producerRunId"],
        "phase4OutputManifestSha256": sha256_bytes(summary_raw),
        "graphRelationInventorySha256": graph_inventory["sha256"],
        "resolutionSha256": sha256_bytes(resolution_raw),
    }
    window_label = req["pairSelection"]["windowLabel"]
    selector_receipt = selector_module.derive_phase6_inputs(config_raw.decode("utf-8"), binding_raw.decode("utf-8"), expected_policy_sha256=selector_module.policy_sha256(), config_template_ref=config_ref, binding_template_ref=binding_ref, authority_context=context, phase4_provenance=provenance, author_papers=authors, work_rows=works, pair_candidates=pairs, resolution_json_utf8=resolution_raw.decode("utf-8", errors="strict"), window_label=window_label)
    if resolver_proof is not None:
        graph_inventory["resolverProof"] = resolver_proof
    return selector_receipt, graph_inventory


class Runner:
    def __init__(self, deadline: float, *, execute: bool, account: str, export_prefix: str):
        self.deadline = deadline
        self.execute = execute
        self.account = account
        self.export_prefix = export_prefix
        self.calls: list[str] = []

    def _kill_process_group(self, proc: subprocess.Popen) -> None:
        try:
            if os.name == "posix":
                os.killpg(proc.pid, signal.SIGTERM)
            else:
                proc.terminate()
            proc.wait(timeout=2)
        except (OSError, subprocess.TimeoutExpired):
            try:
                if os.name == "posix":
                    os.killpg(proc.pid, signal.SIGKILL)
                else:
                    proc.kill()
            except OSError:
                pass
            try:
                proc.wait(timeout=2)
            except subprocess.TimeoutExpired:
                raise RequestError("child process group could not be reaped") from None

    def _call(self, argv: list[str], timeout: int, effect: str, *, output_limit: int = MAX_OUTPUT_BYTES, expected_codes: frozenset[int] = frozenset({0})) -> bytes:
        need(self.execute, "execution disabled")
        remaining = self.deadline - time.monotonic()
        need(remaining > 0, "overall operation deadline expired")
        timeout = max(1, min(timeout, int(remaining)))
        need(argv and all(type(v) is str and v and "\x00" not in v for v in argv), "fixed command arguments invalid")
        self.calls.append(effect)
        try:
            proc = subprocess.Popen(argv, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                                    env=child_environment(), start_new_session=(os.name == "posix"))
        except OSError:
            raise RequestError(f"{effect} failed or timed out; no retry") from None
        buffers = {"stdout": bytearray(), "stderr": bytearray()}
        limits = {"stdout": output_limit, "stderr": MAX_OUTPUT_BYTES}
        completed = {"stdout": False, "stderr": False}
        lock = threading.Lock()
        overflow = threading.Event()
        reader_errors: list[BaseException] = []
        assert proc.stdout is not None and proc.stderr is not None

        def drain(name: str, pipe) -> None:
            try:
                while True:
                    with lock:
                        remaining = limits[name] - len(buffers[name]) + 1
                    chunk = pipe.read(min(65536, max(1, remaining)))
                    if not chunk:
                        with lock:
                            completed[name] = True
                        return
                    with lock:
                        buffers[name].extend(chunk)
                        if len(buffers[name]) > limits[name]:
                            overflow.set()
                            return
            except BaseException as exc:
                with lock:
                    reader_errors.append(exc)
                    completed[name] = True

        readers = [
            threading.Thread(target=drain, args=("stdout", proc.stdout), daemon=True),
            threading.Thread(target=drain, args=("stderr", proc.stderr), daemon=True),
        ]
        for reader in readers:
            reader.start()
        call_deadline = min(self.deadline, time.monotonic() + timeout)
        try:
            while True:
                if overflow.is_set():
                    self._kill_process_group(proc)
                    raise RequestError(f"{effect} output exceeded bound; process group stopped; no retry")
                remaining = call_deadline - time.monotonic()
                if remaining <= 0:
                    self._kill_process_group(proc)
                    raise RequestError(f"{effect} timed out; process group stopped; no retry")
                with lock:
                    all_done = all(completed.values())
                    errors = bool(reader_errors)
                if errors:
                    self._kill_process_group(proc)
                    raise RequestError(f"{effect} output pipe failed; process group stopped; no retry")
                if all_done:
                    break
                overflow.wait(min(remaining, 0.05))
            try:
                return_code = proc.wait(timeout=max(0.1, call_deadline - time.monotonic()))
            except subprocess.TimeoutExpired:
                self._kill_process_group(proc)
                raise RequestError(f"{effect} did not exit after closing pipes; no retry") from None
        finally:
            if proc.poll() is None:
                self._kill_process_group(proc)
            for pipe in (proc.stdout, proc.stderr):
                if pipe is not None and not pipe.closed:
                    pipe.close()
            for reader in readers:
                reader.join(timeout=1)
        need(return_code in expected_codes, f"{effect} failed; no retry")
        return bytes(buffers["stdout"])

    def capture(self, argv: list[str], *, timeout: int, effect: str, max_bytes: int = MAX_OUTPUT_BYTES) -> bytes:
        return self._call(argv, timeout, effect, output_limit=max_bytes)

    def run(self, argv: list[str], *, timeout: int, effect: str) -> bytes:
        return self._call(argv, timeout, effect, output_limit=MAX_OUTPUT_BYTES)

    def assert_absent_hdfs(self, uri: str) -> None:
        _hdfs(uri)
        self._call(["hdfs", "dfs", "-test", "-e", uri], 60, "assert_hdfs_absent", expected_codes=frozenset({1}))

    def download(self, ref: dict, effect: str, max_bytes: int) -> bytes:
        validate_ref(ref, max_bytes=max_bytes)
        bucket, key = urlsplit(ref["uri"]).netloc, urlsplit(ref["uri"]).path[1:]
        with tempfile.TemporaryDirectory(prefix="phase6-object-") as temp:
            target = Path(temp) / "object.bin"
            self._call([
                "aws", "s3api", "get-object", "--bucket", bucket, "--key", key,
                "--version-id", ref["versionId"], "--expected-bucket-owner", self.account,
                "--region", REGION, "--no-cli-pager", "--output", "json", str(target),
            ], 300, effect)
            need(target.is_file() and not target.is_symlink() and target.stat().st_size <= max_bytes, f"{effect} response exceeds bound")
            return target.read_bytes()

    def download_to_path(self, ref: dict, dest: Path, effect: str, max_bytes: int) -> None:
        validate_ref(ref, max_bytes=max_bytes)
        uri = urlsplit(ref["uri"])
        need(uri.netloc == ARTIFACT_BUCKET and uri.path.startswith("/artifacts/"), "large exact-version download is outside the approved artifact prefix")
        need(not dest.exists() and not dest.is_symlink(), "exact-version destination already exists")
        dest.parent.mkdir(parents=True, exist_ok=True)
        self._call([
            "aws", "s3api", "get-object", "--bucket", uri.netloc, "--key", uri.path[1:],
            "--version-id", ref["versionId"], "--expected-bucket-owner", self.account,
            "--region", REGION, "--no-cli-pager", "--output", "json", str(dest),
        ], 300, effect)
        need(dest.is_file() and not dest.is_symlink() and dest.stat().st_size == ref["bytes"] and sha256_file(dest) == ref["sha256"], f"{effect} exact-version bytes/hash mismatch")

    def get_version_to_path(self, bucket: str, key: str, version_id: str, dest: Path, limit: int, effect: str) -> None:
        need(bucket == LOGS_BUCKET and key.startswith(self.export_prefix + "/"), "version read is outside approved evidence prefix")
        self._call(["aws", "s3api", "get-object", "--bucket", bucket, "--key", key, "--version-id", version_id,
                    "--expected-bucket-owner", self.account, "--region", REGION, "--no-cli-pager", "--output", "json",
                    str(dest)], 300, effect)
        need(dest.is_file() and not dest.is_symlink() and dest.stat().st_size <= limit, f"{effect} response exceeds bound")

    def put_file(self, bucket: str, key: str, source: Path, effect: str) -> str:
        need(bucket == LOGS_BUCKET and key.startswith(self.export_prefix + "/"), "write is outside approved evidence prefix")
        response = self._call(["aws", "s3api", "put-object", "--bucket", bucket, "--key", key, "--body", str(source),
                               "--expected-bucket-owner", self.account, "--checksum-algorithm", "SHA256",
                               "--if-none-match", "*", "--region", REGION, "--no-cli-pager", "--output", "json"],
                              300, effect)
        doc = parse_json(response, MAX_OUTPUT_BYTES, "S3 put response")
        version = doc.get("VersionId") if type(doc) is dict else None
        need(type(version) is str and version and version != "null", "S3 write returned no immutable VersionId")
        return version


def child_environment() -> dict[str, str]:
    home = os.path.expanduser("~")
    need(home.startswith("/") and home != "/", "runtime user home is unresolved")
    env = {
        "PATH": "/opt/scholarchain-phase6/runtime/jdk/bin:/opt/scholarchain-phase6/runtime/spark/bin:/usr/local/bin:/usr/bin:/bin",
        "HOME": home,
        "JAVA_HOME": "/opt/scholarchain-phase6/runtime/jdk",
        "HADOOP_CONF_DIR": "/etc/hadoop/conf",
        "AWS_DEFAULT_REGION": REGION,
        "AWS_REGION": REGION,
        "AWS_PAGER": "",
    }
    return env


def _bounded_read(path: Path, limit: int) -> bytes:
    need(path.is_file() and not path.is_symlink(), "fixed input file missing or unsafe")
    size = path.stat().st_size
    need(0 < size <= limit, "fixed input file size outside bound")
    raw = path.read_bytes()
    need(len(raw) == size, "fixed input file changed during read")
    return raw


def materialize_exact(runner: Runner, ref: dict, dest: Path, limit: int) -> None:
    runner.download_to_path(ref, dest, "download_" + dest.name, limit)


def validate_manifest_objects(req: dict, bucket_item: dict, raw: bytes) -> dict:
    doc = parse_json(raw, MAX_CONFIG_BYTES, "stage manifest")
    need(type(doc) is dict and set(doc) == {"schemaVersion", "mode", "account", "region", "bucket", "runId", "hdfsRoot", "maxTotalBytes", "objects"}, "stage manifest fields invalid")
    need(doc["schemaVersion"] == 1 and doc["mode"] == "phase4-exact-version-hdfs-stage", "stage manifest contract invalid")
    need(doc["account"] == req["account"] and doc["region"] == REGION and doc["runId"] == req["runId"] and doc["bucket"] == bucket_item["bucket"], "stage manifest context mismatch")
    expected_root = f"hdfs:///scholarchain/phase6/{req['runId']}"
    need(doc["hdfsRoot"] == expected_root, "stage manifest root differs from fixed Phase6 run root")
    need(type(doc["objects"]) is list and doc["objects"], "stage manifest has no objects")
    expected_refs = {}
    for field in ("inputManifest", "policyFile", "buildFile"):
        ref = req[field]
        role = next(role for role, name in STAGE_ROLE_TO_REF.items() if name == field)
        expected_refs[ref["uri"]] = (ref, field, role)
    rows = []
    for item in doc["objects"]:
        need(type(item) is dict and set(item) == {"role", "uri", "versionId", "destination", "relativePath", "sha256", "bytes"}, "staged object descriptor invalid")
        need(item["uri"] in expected_refs, "stage manifest contains an unapproved object")
        ref, field, expected_role = expected_refs[item["uri"]]
        need(item["role"] == expected_role, "stage manifest role differs from fixed Phase6 object role")
        need(item["versionId"] == ref["versionId"] and item["sha256"] == ref["sha256"] and item["bytes"] == ref["bytes"], "staged object differs from approved exact version")
        need(item["destination"] == ref["hdfsUri"], "staged object destination differs from approved HDFS path")
        rows.append(field)
    need(len(set(rows)) == len(rows), "duplicate stage manifest object")
    return doc


def verify_and_extract_code_archive(archive_path: Path, subtree: str, expected_tree_sha: str, destination: Path) -> None:
    need(archive_path.is_file() and not archive_path.is_symlink(), "code archive missing")
    subtree = subtree.strip("/")
    need(subtree and ".." not in subtree.split("/") and "\\" not in subtree, "code archive subtree invalid")
    digest = hashlib.sha256()
    count = 0
    total = 0
    destination.mkdir(mode=0o700, parents=True, exist_ok=False)
    try:
        with zipfile.ZipFile(archive_path) as archive:
            members = sorted(archive.infolist(), key=lambda value: value.filename)
            for info in members:
                name = info.filename
                need(not name.startswith("/") and "\\" not in name and ".." not in name.split("/"), "code archive contains unsafe member")
                mode = (info.external_attr >> 16) & 0o170000
                need(mode != 0o120000, "code archive symlink is forbidden")
                if info.is_dir():
                    continue
                prefix = subtree + "/"
                if not name.startswith(prefix):
                    continue
                relative = name[len(prefix):]
                need(relative and not relative.startswith("/") and ".." not in relative.split("/"), "code subtree member path invalid")
                count += 1
                total += info.file_size
                need(count <= MAX_STAGE_OBJECTS and total <= MAX_TOTAL_BYTES, "code subtree exceeds count or byte bound")
                out = destination.joinpath(*PurePosixPath(relative).parts)
                out.parent.mkdir(parents=True, exist_ok=True)
                raw = archive.read(info)
                need(len(raw) == info.file_size, "code archive member size mismatch")
                with out.open("xb") as stream:
                    stream.write(raw)
                digest.update(relative.replace("\\", "/").encode("utf-8"))
                digest.update(raw)
    except (OSError, zipfile.BadZipFile, RuntimeError):
        raise RequestError("code archive is invalid") from None
    need(count > 0 and digest.hexdigest() == expected_tree_sha, "code subtree content hash mismatch")


def verify_phase6_config(config_raw: bytes, binding_raw: bytes, req: dict) -> None:
    config = parse_json(config_raw, MAX_CONFIG_BYTES, "derived Phase6 config")
    binding = parse_json(binding_raw, MAX_BINDING_BYTES, "derived execution binding")
    paths = req["paths"]
    need(config.get("runId") == req["runId"], "derived config run ID mismatch")
    need(config.get("nativeGraphRoot") == paths["nativeGraphRoot"] and config.get("resolutionPath") == paths["resolutionPath"], "derived config Phase4 inputs mismatch")
    need(config.get("outputRoot") == paths["outputRoot"], "derived config output root mismatch")
    need(config.get("checkpointDir") == paths["checkpointDir"], "derived config checkpoint path mismatch")
    need(type(config.get("partitions")) is int and
         config["partitions"] == req["sparkResources"]["sqlShufflePartitions"],
         "derived config partitions differ from the approved Spark profile")
    need(binding.get("inputManifestPath") == paths["inputManifestPath"], "execution binding input manifest mismatch")
    need(binding.get("sourceCommit") == APPLICATION_SOURCE, "execution binding application source mismatch")
    need(binding.get("candidateSha256") == req["candidateSha256"], "execution binding candidate digest mismatch")
    need(config.get("policyPath") == "phase5-policy.conf" and config.get("buildPath") == "build.sbt", "derived config localized file aliases mismatch")
    code_path = config.get("codeRoot")
    expected_code_path = "code/" + req["codeRootArchive"]["subtreePath"].strip("/")
    need(code_path == expected_code_path, "derived config codeRoot differs from approved archive subtree")
    need(binding.get("runId") == req["runId"] and binding.get("configSha256") == sha256_bytes(config_raw), "execution binding does not pin exact derived config")
    need(config.get("sourceHash") == "unavailable" and config.get("resolutionHash") == "unavailable", "template must leave HDFS-computed hashes unavailable")


def _hdfs_files(runner: Runner, root: str) -> list[str]:
    # Hadoop 3.4.2 Find supports -print but not Unix find's -type predicate.
    # Bound all discovered nodes, then use the documented %F type format to
    # retain regular files and exclude directories without masking errors.
    raw = runner.capture(["hdfs", "dfs", "-find", root, "-print"], timeout=300,
                         effect="list_export_root", max_bytes=8 * 1024 * 1024)
    lines = [line for line in raw.decode("utf-8", "strict").splitlines() if line]
    need(len(lines) <= MAX_DISCOVERED_HDFS_NODES, "HDFS root exceeds discovered node count bound")
    need(len(set(lines)) == len(lines), "HDFS finder returned duplicate paths")
    files = []
    base = root.rstrip("/")
    for path in lines:
        need((path == base or path.startswith(base + "/")) and not any(ch.isspace() for ch in path) and ".." not in path.split("/"), "HDFS finder returned an unsafe/out-of-root path")
        entry_type = runner.capture(["hdfs", "dfs", "-stat", "%F", path], timeout=60,
                                    effect="stat_hdfs_entry_type", max_bytes=128)
        try:
            entry_type_text = entry_type.decode("ascii").strip()
        except UnicodeDecodeError:
            raise RequestError("HDFS finder entry type is invalid") from None
        if entry_type_text == "directory":
            continue
        need(entry_type_text == "regular file", "HDFS finder returned an unsupported entry type")
        files.append(path)
        need(len(files) <= MAX_STAGE_OBJECTS, "HDFS root exceeds export file count bound")
    return sorted(files)


def export_phase6_evidence(req: dict, runner: Runner, work: Path, *, spark_log: bytes, phase4_summary_sha256: str) -> dict:
    paths = req["paths"]
    input_root = paths["derivationReceiptPath"].rsplit("/", 1)[0]
    roots = [
        (f"phase4-summary/run={req['phase4Outputs']['producerRunId']}/snapshot={req['phase4Outputs']['snapshot']}", req["phase4Outputs"]["hadoopOutputRoot"].rstrip("/") + "/summary.json"),
        ("phase4-graph", req["phase4Outputs"]["nativeGraphRoot"]),
        ("phase4-resolution", req["phase4Outputs"]["resolutionPath"]),
        ("input", input_root),
        ("input-manifest", paths["inputManifestPath"]),
        ("output", paths["outputRoot"]),
        ("checkpoints", paths["checkpointDir"]),
        ("events", paths["eventLogDir"]),
    ]
    for kind in ("author-paper", "work", "pair-candidate"):
        found = _hdfs_files(runner, req["phase4Outputs"]["nativeGraphRoot"].rstrip("/") + f"/kind={kind}")
        need(found, f"Phase4 {kind} evidence is missing")
    for relation in sorted(NATIVE_RELATIONS):
        found = _hdfs_files(runner, paths["outputRoot"].rstrip("/") + "/" + relation)
        need(found, f"Phase6 relation evidence missing: {relation}")
    output_manifest = _hdfs_files(runner, paths["outputRoot"].rstrip("/") + "/manifests")
    need(any(p.endswith("/run.json") for p in output_manifest) and any(p.endswith("/native-execution.json") for p in output_manifest), "Phase6 run/native execution manifests missing")

    planned = []
    total = 0
    seen = set()
    for label, root in roots:
        files = _hdfs_files(runner, root)
        need(files, f"required evidence root is empty: {label}")
        prefix = root.rstrip("/") + "/"
        for source in files:
            if source in seen:
                continue
            seen.add(source)
            relative = source[len(prefix):] if source.startswith(prefix) else source.rsplit("/", 1)[-1]
            need(relative and ".." not in relative.split("/") and not any(c.isspace() for c in relative), "export relative path invalid")
            size_raw = runner.capture(["hdfs", "dfs", "-stat", "%b", source], timeout=60, effect="stat_export_file", max_bytes=128)
            try:
                size = int(size_raw.decode("ascii").strip())
            except (UnicodeDecodeError, ValueError):
                raise RequestError("HDFS file size is invalid") from None
            need(size >= 0 and total + size <= MAX_TOTAL_BYTES and len(planned) < MAX_STAGE_OBJECTS - 1, "Phase6 evidence exceeds fixed file/byte cap")
            total += size
            planned.append({"label": label, "source": source, "relative": label + "/" + relative, "bytes": size})
    need(planned and total <= MAX_TOTAL_BYTES, "no bounded Phase6 evidence to export")
    need(len(spark_log) <= MAX_OUTPUT_BYTES, "Spark command receipt exceeds bound")
    prefix = req["export"]["destinationPrefix"]
    bucket = req["export"]["bucket"]
    uploaded = []
    for index, item in enumerate(planned):
        local = work / f"export-{index:05d}.bin"
        runner.run(["hdfs", "dfs", "-get", item["source"], str(local)], timeout=300, effect="download_hdfs_evidence")
        need(local.stat().st_size == item["bytes"], "HDFS exported size changed after stat")
        sha = sha256_file(local)
        if item["source"] == req["phase4Outputs"]["hadoopOutputRoot"].rstrip("/") + "/summary.json":
            need(sha == phase4_summary_sha256, "Phase4 summary changed after its validation read")
        key = prefix + "/" + item["relative"]
        version = runner.put_file(bucket, key, local, "put_evidence_file")
        check = work / f"readback-{index:05d}.bin"
        runner.get_version_to_path(bucket, key, version, check, item["bytes"], "readback_evidence_file")
        need(check.stat().st_size == item["bytes"] and sha256_file(check) == sha, "evidence object exact-version readback mismatch")
        uploaded.append({"key": key, "uri": f"s3://{bucket}/{key}", "versionId": version, "sourceHdfsPath": item["source"], "relativePath": item["relative"], "bytes": item["bytes"], "sha256": sha, "readback": "PASS"})
    manifest = {
        "schema": "scholarchain.phase6-evidence-export.v1", "account": req["account"], "region": REGION,
        "runId": req["runId"], "applicationSourceCommit": req["applicationSourceCommit"], "clusterId": req["clusterId"],
        "bucket": bucket, "destinationPrefix": prefix, "files": uploaded, "totalBytes": total,
        "limits": {"maxFilesIncludingManifest": MAX_STAGE_OBJECTS, "maxBytes": MAX_TOTAL_BYTES},
        "sparkCommandExit": 0, "sparkCommandOutputSha256": sha256_bytes(spark_log),
        "completeEvidenceClosure": False, "terminalClusterState": "not observed; independent coordinator closure required",
    }
    manifest_raw = canonical_json(manifest)
    need(len(uploaded) + 1 <= MAX_STAGE_OBJECTS and len(manifest_raw) <= MAX_SMALL_BYTES, "evidence manifest exceeds bound")
    manifest_path = work / "phase6-evidence-manifest.json"
    manifest_path.write_bytes(manifest_raw)
    manifest_key = prefix + "/phase6-evidence-manifest.json"
    manifest_version = runner.put_file(bucket, manifest_key, manifest_path, "put_evidence_manifest")
    manifest_readback = work / "phase6-evidence-manifest-readback.json"
    runner.get_version_to_path(bucket, manifest_key, manifest_version, manifest_readback, MAX_SMALL_BYTES, "readback_evidence_manifest")
    need(sha256_file(manifest_readback) == sha256_bytes(manifest_raw), "evidence manifest readback mismatch")
    return {"manifestUri": f"s3://{bucket}/{manifest_key}", "manifestVersionId": manifest_version,
            "manifestSha256": sha256_bytes(manifest_raw), "uploadedFiles": len(uploaded),
            "totalBytes": total, "completeEvidenceClosure": False}


def export_phase6_failure_diagnostics(req: dict, runner: Runner, work: Path, *, failure_code: str) -> dict:
    """Best-effort bounded evidence export after Spark failure; never marks success."""
    need(failure_code == "spark_step_failed_no_retry", "failure diagnostic code invalid")
    roots = [
        ("phase4-summary", req["phase4Outputs"]["hadoopOutputRoot"].rstrip("/") + "/summary.json"),
        ("phase4-graph", req["phase4Outputs"]["nativeGraphRoot"]),
        ("phase4-resolution", req["phase4Outputs"]["resolutionPath"]),
        ("phase6-input", req["paths"]["derivationReceiptPath"].rsplit("/", 1)[0]),
        ("phase6-output", req["paths"]["outputRoot"]),
        ("phase6-checkpoints", req["paths"]["checkpointDir"]),
        ("phase6-events", req["paths"]["eventLogDir"]),
    ]
    planned = []
    total = 0
    seen = set()
    for label, root in roots:
        try:
            found = _hdfs_files(runner, root)
        except RequestError:
            found = []
        for source in found:
            if source in seen:
                continue
            seen.add(source)
            relative = source[len(root.rstrip("/") + "/"):] if source.startswith(root.rstrip("/") + "/") else source.rsplit("/", 1)[-1]
            need(relative and ".." not in relative.split("/"), "failure evidence relative path invalid")
            stat = runner.capture(["hdfs", "dfs", "-stat", "%b", source], timeout=60,
                                  effect="stat_failure_evidence", max_bytes=128)
            try:
                size = int(stat.decode("ascii").strip())
            except (UnicodeDecodeError, ValueError):
                raise RequestError("failure evidence size invalid") from None
            need(size >= 0 and total + size <= MAX_TOTAL_BYTES and len(planned) < MAX_STAGE_OBJECTS - 1,
                 "failure evidence exceeds fixed bounds")
            total += size
            planned.append({"label": label, "source": source, "relative": label + "/" + relative, "bytes": size})

    uploaded = []
    prefix = req["export"]["destinationPrefix"] + "/failure-diagnostics"
    for index, item in enumerate(planned):
        local = work / f"failure-{index:05d}.bin"
        runner.run(["hdfs", "dfs", "-get", item["source"], str(local)], timeout=300,
                   effect="download_failure_diagnostic")
        need(local.is_file() and local.stat().st_size == item["bytes"], "failure diagnostic changed after stat")
        digest = sha256_file(local)
        key = prefix + "/" + item["relative"]
        version = runner.put_file(req["export"]["bucket"], key, local, "put_failure_diagnostic")
        check = work / f"failure-readback-{index:05d}.bin"
        runner.get_version_to_path(req["export"]["bucket"], key, version, check, item["bytes"], "readback_failure_diagnostic")
        need(check.stat().st_size == item["bytes"] and sha256_file(check) == digest,
             "failure diagnostic version readback mismatch")
        uploaded.append({"key": key, "versionId": version, "sourceHdfsPath": item["source"],
                         "bytes": item["bytes"], "sha256": digest, "readback": "PASS"})
    manifest = {"schema": "scholarchain.phase6-failure-diagnostics.v1", "runId": req["runId"],
                "clusterId": req["clusterId"], "applicationSourceCommit": req["applicationSourceCommit"],
                "status": "SPARK_STEP_FAILED", "failureCode": failure_code, "files": uploaded,
                "totalBytes": total, "completeEvidenceClosure": False}
    raw = canonical_json(manifest)
    manifest_path = work / "phase6-failure-diagnostics.json"
    manifest_path.write_bytes(raw)
    manifest_key = prefix + "/phase6-failure-diagnostics.json"
    version = runner.put_file(req["export"]["bucket"], manifest_key, manifest_path, "put_failure_manifest")
    check = work / "phase6-failure-manifest-readback.json"
    runner.get_version_to_path(req["export"]["bucket"], manifest_key, version, check, MAX_SMALL_BYTES,
                               "readback_failure_manifest")
    need(sha256_file(check) == sha256_bytes(raw), "failure manifest version readback mismatch")
    return {"manifestUri": f"s3://{req['export']['bucket']}/{manifest_key}", "manifestVersionId": version,
            "manifestSha256": sha256_bytes(raw), "uploadedFiles": len(uploaded), "totalBytes": total,
            "completeEvidenceClosure": False, "status": "SPARK_STEP_FAILED"}


def execute_request(req: dict, request_sha: str, *, helper_path: Path | None = None,
                    stager_path: Path | None = None, runtime_env_path: Path | None = None,
                    selector_source: Path | None = None, runner_factory=None,
                    yarn_verifier=None, resolver_sha256: str | None = None,
                    resolver_bytes: int | None = None) -> dict:
    helper_path = (helper_path or Path(__file__)).resolve()
    stager_path = (stager_path or STAGER).resolve()
    runtime_env_path = (runtime_env_path or RUNTIME_ENV).resolve()
    need(sha256_file(helper_path) == req["toolPins"]["helperSha256"], "published Phase6 helper source digest mismatch")
    need(stager_path.is_file() and sha256_file(stager_path) == req["toolPins"]["stagerSha256"], "installed exact-version HDFS stager mismatch")
    need(runtime_env_path.is_file() and sha256_file(runtime_env_path) == req["toolPins"]["runtimeEnvSha256"], "installed runtime environment script mismatch")
    need(SHA_RE.fullmatch(request_sha) is not None, "request SHA-256 is invalid")
    deadline = min(time.monotonic() + MAX_OPERATION_SECONDS, _expiry(req["expiresAtUtc"]) - time.time() + time.monotonic())
    need(deadline > time.monotonic(), "request has insufficient remaining execution window")
    runner = (Runner(deadline, execute=True, account=req["account"], export_prefix=req["export"]["destinationPrefix"])
              if runner_factory is None else runner_factory(deadline, execute=True, account=req["account"], export_prefix=req["export"]["destinationPrefix"]))
    with tempfile.TemporaryDirectory(prefix="phase6-" + req["runId"] + "-") as temp_text:
        work = Path(temp_text)
        os.chmod(work, 0o700)
        selector_path = (selector_source or SELECTOR_SOURCE).resolve()
        selector_module = load_selector(selector_path)
        expected_resolver_sha = RESOLVER_JAR_SHA256 if resolver_sha256 is None else resolver_sha256
        expected_resolver_bytes = RESOLVER_JAR_BYTES if resolver_bytes is None else resolver_bytes
        need(req["resolverArtifact"]["sha256"] == expected_resolver_sha and
             req["resolverArtifact"]["bytes"] == expected_resolver_bytes,
             "Phase5 resolver FATJAR request pin mismatch")
        resolver_jar_path = work / "phase5-resolver.jar"
        materialize_exact(runner, req["resolverArtifact"], resolver_jar_path, RESOLVER_JAR_MAX_BYTES)
        need(resolver_jar_path.stat().st_size == expected_resolver_bytes and
             sha256_file(resolver_jar_path) == expected_resolver_sha,
             "Phase5 resolver FATJAR differs from fixed source pin")
        policy_local = work / "phase5-policy.conf"
        materialize_exact(runner, req["policyFile"], policy_local, 64 * 1024)
        staged = stage_inputs(req, runner, work, stager_path=stager_path)
        yarn_proof = (verify_existing_yarn_archive(req, runner, work) if yarn_verifier is None
                      else yarn_verifier(req, runner, work))
        jar_path = work / "phase6-app.jar"
        materialize_exact(runner, req["sparkBundle"], jar_path, SPARK_JAR_BYTES)
        code_path = work / "phase6-code-root.zip"
        materialize_exact(runner, req["codeRootArchive"], code_path, MAX_CODE_ARCHIVE_BYTES)
        extracted = work / "verified-code-root"
        verify_and_extract_code_archive(code_path, req["codeRootArchive"]["subtreePath"], req["codeRootArchive"]["treeSha256"], extracted)
        receipt, graph_inventory = derive_actual_inputs(req, runner, selector_module=selector_module, scratch=work,
            resolver_jar=resolver_jar_path, policy_file=policy_local)
        config_raw = receipt["actualConfig"]["rawUtf8"].encode("utf-8")
        binding_raw = receipt["actualExecutionBinding"]["rawUtf8"].encode("utf-8")
        inventory_raw = canonical_json(graph_inventory["document"])
        need(sha256_bytes(inventory_raw) == graph_inventory["sha256"], "Phase4 graph inventory document binding mismatch")
        verify_phase6_config(config_raw, binding_raw, req)
        derived_receipt_raw = canonical_json(receipt)
        need(len(derived_receipt_raw) <= MAX_SMALL_BYTES, "derived-input receipt exceeds bound")
        input_root = req["paths"]["derivationReceiptPath"].rsplit("/input/", 1)[0] + "/input"
        config_hdfs = input_root + "/phase6-config.json"
        binding_hdfs = input_root + "/execution-binding.json"
        receipt_hdfs = req["paths"]["derivationReceiptPath"]
        inventory_hdfs = req["paths"]["phase4GraphInventoryPath"]
        for target in (config_hdfs, binding_hdfs, receipt_hdfs, inventory_hdfs,
                       req["paths"]["outputRoot"], req["paths"]["eventLogDir"]):
            runner.assert_absent_hdfs(target)
        config_local = work / "phase6-config.json"; config_local.write_bytes(config_raw)
        binding_local = work / "execution-binding.json"; binding_local.write_bytes(binding_raw)
        receipt_local = work / "phase6-derivation.json"; receipt_local.write_bytes(derived_receipt_raw)
        inventory_local = work / "phase4-graph-inventory.json"; inventory_local.write_bytes(inventory_raw)
        for local, target in ((config_local, config_hdfs), (binding_local, binding_hdfs), (receipt_local, receipt_hdfs), (inventory_local, inventory_hdfs)):
            runner.run(["hdfs", "dfs", "-put", str(local), target], timeout=180, effect="publish_derived_hdfs_input")
        runner.run(["hdfs", "dfs", "-mkdir", "-p", req["paths"]["eventLogDir"]], timeout=60,
                   effect="create_phase6_event_log_directory")
        files_arg = ",".join((
            config_hdfs + "#phase6-config.json",
            binding_hdfs + "#execution-binding.json",
            req["policyFile"]["hdfsUri"] + "#phase5-policy.conf",
            req["buildFile"]["hdfsUri"] + "#build.sbt",
        ))
        command = [
            "spark-submit", "--class", MAIN_CLASS, "--master", "yarn", "--deploy-mode", "cluster",
            "--conf", "spark.yarn.archive=" + req["runtimeYarnArchive"]["hdfsUri"],
            *spark_resource_conf(req["sparkResources"], req["paths"]["eventLogDir"]),
            "--files", files_arg, "--archives", str(code_path) + "#code",
            str(jar_path), "--config", "phase6-config.json", "--execution-binding", "execution-binding.json",
        ]
        effective_spark_configuration = command_spark_configuration(command)
        need(effective_spark_configuration.get("spark.authenticate") == "true" and
             effective_spark_configuration.get("spark.network.crypto.enabled") == "true" and
             effective_spark_configuration.get("spark.network.crypto.saslFallback") == "false" and
             effective_spark_configuration.get("spark.network.crypto.authEngineVersion") == "2" and
             effective_spark_configuration.get("spark.network.crypto.cipher") == "AES/GCM/NoPadding",
             "fixed Spark RPC security settings are absent from command")
        try:
            spark_log = runner.run(command, timeout=MAX_OPERATION_SECONDS, effect="phase6_spark_submit")
        except RequestError:
            try:
                export_phase6_failure_diagnostics(req, runner, work, failure_code="spark_step_failed_no_retry")
            except RequestError:
                raise RequestError("Spark step failed; failure-diagnostic export incomplete; no retry") from None
            raise RequestError("Spark step failed; bounded diagnostics exported; no retry") from None
        exported = export_phase6_evidence(req, runner, work, spark_log=spark_log, phase4_summary_sha256=receipt["phase4Outputs"]["phase4OutputManifestSha256"])
        return {
            "status": "PHASE6_SUBMITTED_AND_EVIDENCE_EXPORTED",
            "runId": req["runId"], "clusterId": req["clusterId"],
            "helperSha256": sha256_file(helper_path), "selectorSha256": sha256_file(selector_path),
            "resolver": graph_inventory["resolverProof"],
            "derivedInputsSha256": sha256_bytes(derived_receipt_raw),
            "effectiveSparkConfiguration": {
                "source": "actual spark-submit --conf argv",
                "sha256": sha256_bytes(canonical_json(effective_spark_configuration)),
                "values": effective_spark_configuration,
            },
            "selectedPair": receipt["selectedPair"], "staging": staged, "yarnArchive": yarn_proof,
            "evidence": exported, "completeEvidenceClosure": False,
            "next": "independent full-version audit is required before native archival or terminal claims",
        }


def stage_inputs(req: dict, runner: Runner, work: Path, *, stager_path: Path | None = None) -> list[dict]:
    stager_path = (stager_path or STAGER).resolve()
    need(sha256_file(stager_path) == req["toolPins"]["stagerSha256"], "installed exact-version stager source mismatch")
    staged = []
    expected_all = set()
    for index, item in enumerate(req["stageManifests"]):
        manifest_raw = runner.download(item["manifest"], f"stage_manifest_{index}", MAX_CONFIG_BYTES)
        need(len(manifest_raw) == item["manifest"]["bytes"] and sha256_bytes(manifest_raw) == item["manifest"]["sha256"], "stage manifest exact-version mismatch")
        manifest = validate_manifest_objects(req, item, manifest_raw)
        for row in manifest["objects"]:
            expected_all.add(row["uri"])
        manifest_path = work / f"stage-{index}.json"
        receipt_path = work / f"stage-{index}-receipt.json"
        manifest_path.write_bytes(manifest_raw)
        runner.run([sys.executable, str(stager_path), "--manifest", str(manifest_path), "--receipt", str(receipt_path), "--execute-stage"], timeout=MAX_OPERATION_SECONDS, effect=f"stage_bucket_{index}")
        receipt_raw = _bounded_read(receipt_path, MAX_SMALL_BYTES)
        receipt = parse_json(receipt_raw, MAX_SMALL_BYTES, "stager receipt")
        need(type(receipt) is dict and receipt.get("mode") == "hdfs-stage-complete" and receipt.get("runId") == req["runId"] and receipt.get("account") == req["account"] and receipt.get("region") == REGION, "stager receipt identity mismatch")
        rows = receipt.get("objects")
        need(type(rows) is list and len(rows) == len(manifest["objects"]), "stager receipt object count mismatch")
        for actual, expected in zip(rows, manifest["objects"]):
            need(type(actual) is dict and all(actual.get(k) == expected.get(k) for k in ("role", "uri", "versionId", "destination", "sha256", "bytes")) and actual.get("s3ToLocal") == "PASS" and actual.get("hdfsReadback") == "PASS", "stager receipt lacks exact-version HDFS readback")
        staged.append({"manifestSha256": sha256_bytes(manifest_raw), "receiptSha256": sha256_bytes(receipt_raw), "objects": len(rows)})
    need(expected_all == {req[k]["uri"] for k in ("inputManifest", "policyFile", "buildFile")}, "stage manifests do not cover exactly all required HDFS inputs")
    return staged


def verify_existing_yarn_archive(req: dict, runner: Runner, work: Path) -> dict:
    ref = req["runtimeYarnArchive"]
    need(ref["sha256"] == YARN_ARCHIVE_SHA256 and ref["bytes"] == YARN_ARCHIVE_BYTES and ref["hdfsUri"] == YARN_ARCHIVE_HDFS, "YARN archive differs from fixed runtime profile")
    local = work / "verified-yarn-runtime.zip"
    runner.run(["hdfs", "dfs", "-get", ref["hdfsUri"], str(local)], timeout=300, effect="verify_shared_yarn_archive")
    need(local.is_file() and not local.is_symlink() and local.stat().st_size == ref["bytes"] and sha256_file(local) == ref["sha256"], "shared YARN archive exact bytes/hash mismatch")
    return {"hdfsUri": ref["hdfsUri"], "bytes": ref["bytes"], "sha256": ref["sha256"], "verification": "HDFS_READBACK_PASS"}


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--request", type=Path, required=True)
    parser.add_argument("--request-sha256", required=True)
    parser.add_argument("--execute", action="store_true")
    args = parser.parse_args(argv)
    try:
        path = args.request.absolute()
        need(not path.is_symlink() and path.is_file() and path.stat().st_size <= MAX_REQUEST_BYTES, "request file invalid")
        raw = path.read_bytes()
        need(SHA_RE.fullmatch(args.request_sha256) is not None and sha256_bytes(raw) == args.request_sha256, "request digest mismatch")
        req = parse_json(raw, MAX_REQUEST_BYTES, "request")
        need(canonical_json(req) == raw, "request must be canonical JSON")
        validate_request(req)
        if not args.execute:
            print(json.dumps({"status": "PLAN_ONLY", "runId": req["runId"], "class": MAIN_CLASS, "derivation": "one connected pair; no cloud execution"}, sort_keys=True))
            return 0
        result = execute_request(req, args.request_sha256)
        print(json.dumps(result, sort_keys=True, separators=(",", ":")))
        return 0
    except (RequestError, ValueError, OSError, subprocess.SubprocessError) as exc:
        print(json.dumps({"status": "REFUSED", "reason": str(exc)}, sort_keys=True), file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
