"""Local verification of a built production candidate image.

This deliberately proves image identity, bounded refusal-before-binding for the
real Main, and the production Scala MiniLM provider against its packaged CPU worker. It never supplies runtime or AWS
credentials and never presents refusal as successful service readiness. Positive
durable/query/evidence/replay composition remains covered by the named contract
suites, which are reported separately from this image check.
"""
from __future__ import annotations

import hashlib
import json
import math
import os
from contextlib import contextmanager
from pathlib import Path
import re
import secrets
import subprocess
import sys

from . import common

ROOT = common.ROOT
ROLES = ("query", "graph", "vector", "ranking", "synthesis", "verification", "worker")
MAIN = "edu.uic.scholarchain.services.ProductionServiceMain"
SCALA_PROBE_TEXT = "What is the publication date?"
SCALA_PROBE_MODEL_VERSION = "f56dae01210b8de3a6b78bd2e0e645635c5c2ab8f2728aceb57dc81ba6da6712"
SCALA_PROBE_MODEL_ID = "sentence-transformers/all-MiniLM-L6-v2"
SCALA_PROBE_SETTINGS_HASH = "1f6e0b43457af0de62578e61de51d87cb7cee0a98d47ed074e5b7f375691ab7e"
SERVICE_TESTS = (
    "root/testOnly edu.uic.scholarchain.services.ProductionHttpRagRpcBoundarySuite",
    "root/testOnly edu.uic.scholarchain.storage.ProductionDurableHttpWorkerIntegrationSuite",
)
SERVICE_SUITE_CLASSES = (
    "edu.uic.scholarchain.services.ProductionHttpRagRpcBoundarySuite",
    "edu.uic.scholarchain.storage.ProductionDurableHttpWorkerIntegrationSuite",
)
MAX_PACKAGE_MANIFEST = 4 * 1024 * 1024
MAX_CONFIG_BYTES = 1024
MAX_WORKER_WALL_SECONDS = 300
MAX_SCALA_PROBE_WALL_SECONDS = 330
MAX_CONTRACT_TEST_WALL_SECONDS = 190
POSITIVE_VERIFICATION_SECRET_ENV = "SCHOLARCHAIN_PHASE13_VERIFICATION_BEARER"


def _sha(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def validate_package_manifest(manifest: dict, source: dict, requested_image: str | None) -> dict:
    """Validate the source-owned package receipt before contacting local Docker."""
    if not isinstance(manifest, dict) or manifest.get("kind") != "phase13-local-production-role-package":
        raise ValueError("production package manifest kind mismatch")
    if manifest.get("status") != "BUILT_LOCAL_PRODUCTION_ROLE_CANDIDATE_ONLY":
        raise ValueError("production package manifest does not record a built local candidate")
    if tuple(manifest.get("roles", ())) != ROLES or manifest.get("smoke") != "not_run" or manifest.get("cloud") is not False:
        raise ValueError("production package manifest role or local-only status mismatch")
    for key in ("sourceCommit", "candidateContentSha256", "sourceKind"):
        if manifest.get(key) != source.get(key):
            raise ValueError("production package source identity differs from the selected candidate")
    commit = manifest.get("sourceCommit")
    candidate = manifest.get("candidateContentSha256")
    if (not isinstance(commit, str) or not re.fullmatch(r"[0-9a-f]{40}", commit)
            or not isinstance(candidate, str) or not re.fullmatch(r"[0-9a-f]{64}", candidate)):
        raise ValueError("production package source or candidate digest is malformed")
    runtime_stage = manifest.get("runtimeStage")
    cpu_runtime = manifest.get("cpuRuntime")
    application_binding = manifest.get("applicationBinding")
    contract_test_runtime = manifest.get("contractTestRuntime")
    image = manifest.get("productionImage")
    if (not isinstance(runtime_stage, dict) or tuple(runtime_stage.get("roles", ())) != ROLES
            or runtime_stage.get("main") != MAIN
            or not re.fullmatch(r"[0-9a-f]{64}", str(runtime_stage.get("manifestSha256", "")))):
        raise ValueError("production package runtime stage does not bind the exact main and seven roles")
    artifacts = manifest.get("applicationArtifacts")
    expected_artifact_paths = {"target/phase4-jobs/hadoop-bundle.jar", "target/phase6-bundle/spark-bundle.jar"}
    if not isinstance(artifacts, list) or {row.get("path") for row in artifacts if isinstance(row, dict)} != expected_artifact_paths:
        raise ValueError("production package manifest does not bind the required Hadoop and Spark artifacts")
    for row in artifacts:
        if (not isinstance(row, dict) or row.get("sourceCommit") != commit
                or row.get("candidateContentSha256") != candidate or type(row.get("bytes")) is not int
                or row["bytes"] <= 0 or not re.fullmatch(r"[0-9a-f]{64}", str(row.get("sha256", "")))):
            raise ValueError("production application artifact identity or checksum is malformed")
        artifact_path = common._safe_path(ROOT / row["path"], must_exist=True)
        if (artifact_path.stat().st_size != row["bytes"] or common.file_hash(artifact_path) != row["sha256"]):
            raise ValueError("production application artifact bytes differ from the package receipt")
    if (not isinstance(cpu_runtime, dict) or cpu_runtime.get("status") != "READY"
            or not re.fullmatch(r"[0-9a-f]{64}", str(cpu_runtime.get("manifestSha256", "")))):
        raise ValueError("production package is missing a verified CPU runtime binding")
    expected_binding_fields = {"schema": "scholarchain.phase13.application-binding.v1",
                               "sourceCommit": commit,
                               "candidateContentSha256": candidate,
                               "sourceKind": source["sourceKind"],
                               "productionRuntimeManifestSha256": runtime_stage.get("manifestSha256")}
    if (not isinstance(application_binding, dict)
            or application_binding.get("path") != "target/phase13-production/application-binding.json"
            or type(application_binding.get("bytes")) is not int
            or not 0 < application_binding["bytes"] <= 4096
            or not re.fullmatch(r"[0-9a-f]{64}", str(application_binding.get("sha256", "")))
            or any(application_binding.get(key) != value for key, value in expected_binding_fields.items())):
        raise ValueError("production application binding does not bind this candidate and runtime manifest")
    expected_binding_bytes = (json.dumps(expected_binding_fields, sort_keys=True, separators=(",", ":")) + "\n").encode("utf-8")
    if (len(expected_binding_bytes) != application_binding["bytes"]
            or _sha(expected_binding_bytes) != application_binding["sha256"]):
        raise ValueError("production application binding byte identity is malformed")
    required_contract_test_fields = {"schema", "sourceCommit", "candidateContentSha256", "sourceKind",
                                     "productionRuntimeManifestSha256", "stageRelativePath", "manifestSha256",
                                     "main", "suites", "classpath", "fileCount", "totalBytes", "files",
                                     "frameworkJars"}
    if (not isinstance(contract_test_runtime, dict) or set(contract_test_runtime) != required_contract_test_fields
            or contract_test_runtime.get("schema") != "scholarchain.phase13.production-contract-test-binding.v1"
            or contract_test_runtime.get("sourceCommit") != commit
            or contract_test_runtime.get("candidateContentSha256") != candidate
            or contract_test_runtime.get("sourceKind") != source["sourceKind"]
            or contract_test_runtime.get("productionRuntimeManifestSha256") != runtime_stage["manifestSha256"]
            or contract_test_runtime.get("stageRelativePath") != "target/phase13-production-contract-tests"
            or contract_test_runtime.get("main") != "edu.uic.scholarchain.tests.phase13.ProductionImageTestRunner"
            or contract_test_runtime.get("suites") != list(SERVICE_SUITE_CLASSES)
            or contract_test_runtime.get("classpath") != "classes:lib/*"
            or not re.fullmatch(r"[0-9a-f]{64}", str(contract_test_runtime.get("manifestSha256", "")))
            or type(contract_test_runtime.get("fileCount")) is not int
            or not 1 <= contract_test_runtime["fileCount"] <= 128
            or type(contract_test_runtime.get("totalBytes")) is not int
            or not 0 < contract_test_runtime["totalBytes"] <= 128 * 1024 * 1024
            or not isinstance(contract_test_runtime.get("files"), list)
            or len(contract_test_runtime["files"]) != contract_test_runtime["fileCount"]
            or not isinstance(contract_test_runtime.get("frameworkJars"), list)):
        raise ValueError("production contract-test runtime binding is malformed or belongs to another candidate")
    if not isinstance(image, dict):
        raise ValueError("production package image identity is missing")
    tag, image_id, labels = image.get("tag"), image.get("imageId"), image.get("labels")
    expected_tag = f"scholarchain:phase13-production-{commit[:12]}-{candidate[:12]}"
    package_labels = {
        "org.opencontainers.image.revision": commit,
        "io.scholarchain.candidate-content-sha256": candidate,
        "io.scholarchain.source-kind": source["sourceKind"],
        "io.scholarchain.runtime-kind": "production-role-candidate",
        "io.scholarchain.production.roles": ",".join(ROLES),
        "io.scholarchain.cpu-runtime-manifest-sha256": cpu_runtime["manifestSha256"],
    }
    image_labels = {
        **package_labels,
        "io.scholarchain.production.java-runtime": "17.0.20+8",
        "io.scholarchain.production.python-runtime": "3.12.3",
        "io.scholarchain.production.prlimit": "2.39.3",
        "io.scholarchain.production.prlimit-sha256": "17064f67e650d6152a6902b013aab496b54c87587c8eea6f5023aafee6154069",
    }
    if (tag != expected_tag or (requested_image is not None and requested_image != tag)
            or not isinstance(image_id, str) or not re.fullmatch(r"sha256:[0-9a-f]{64}", image_id)
            or not isinstance(labels, dict) or any(labels.get(k) != v for k, v in package_labels.items())
            or image.get("pushed") is not False or image.get("buildNetwork") != "none"):
        raise ValueError("production image tag, ID, labels, or local-only build binding mismatch")
    return {"tag": tag, "imageId": image_id, "labels": image_labels,
            "cpuRuntimeManifestSha256": cpu_runtime["manifestSha256"],
            "applicationBinding": expected_binding_fields,
            "applicationBindingSha256": application_binding["sha256"],
            "applicationBindingBytes": application_binding["bytes"]}


def validate_role_refusal(role: str, exit_code: int, output: str, *, unknown: bool = False) -> None:
    if unknown:
        if role != "invalid-role" or exit_code != 64 or "invalid SCHOLARCHAIN_SERVICE_ROLE" not in output:
            raise ValueError("unknown-role entrypoint did not produce its expected refusal")
    elif (role not in ROLES or exit_code != 1 or not _has_empty_config_refusal(output)):
        raise ValueError(f"{role} production main did not refuse the empty configuration before binding")


def _has_empty_config_refusal(output: str) -> bool:
    """Accept only the two exact Main/service-parser errors for an empty config."""
    expected = {"production configuration is invalid", "invalid production service configuration"}
    return any(line.strip() in expected for line in output.splitlines())


def validate_role_refusal_streams(role: str, exit_code: int, stdout: bytes, stderr: bytes,
                                  *, unknown: bool = False) -> bytes:
    """Docker logs may place Main diagnostics in either captured stream."""
    combined = stdout + b"\n[DOCKER STDERR STREAM]\n" + stderr
    validate_role_refusal(role, exit_code, combined.decode("utf-8", errors="replace"), unknown=unknown)
    return combined


def validate_config_source_probe(mode: str, exit_code: int, stdout: bytes, stderr: bytes) -> bytes:
    """Validate config-source selection and retain the two bounded Docker log streams."""
    if mode not in {"json-only", "both", "neither"}:
        raise ValueError("unsupported production config-source probe")
    combined = stdout + b"\n[DOCKER STDERR STREAM]\n" + stderr
    text = combined.decode("utf-8", errors="replace").lower()
    if mode == "json-only":
        if exit_code != 1 or not _has_empty_config_refusal(text):
            raise ValueError("JSON-only config source did not reach Main and refuse the empty configuration")
    else:
        expected_message = ("set only one production configuration source" if mode == "both"
                            else "production configuration is required")
        if exit_code != 64 or expected_message not in text:
            raise ValueError(f"{mode} config source did not produce its expected entrypoint refusal")
    return combined


def _load_manifest(path_value: str | None, source: dict, requested_image: str | None) -> tuple[Path, dict, dict]:
    if not path_value:
        common.fail("production smoke requires --production-manifest or PHASE13_PRODUCTION_MANIFEST", 3)
    path = common._safe_path(Path(path_value), must_exist=True)
    try:
        path.relative_to(ROOT)
    except ValueError:
        pass
    else:
        common.fail("production package manifest must be outside the source checkout")
    manifest = common.read_json(path, max_bytes=MAX_PACKAGE_MANIFEST)
    try:
        binding = validate_package_manifest(manifest, source, requested_image)
    except (TypeError, ValueError, KeyError) as exc:
        common.fail(f"production package manifest refused: {exc}", 3)
    from .production_runtime import inspect_production_contract_test_stage
    try:
        current_contract_binding = inspect_production_contract_test_stage(
            source, manifest["runtimeStage"]["manifestSha256"])
    except (OSError, TypeError, ValueError, KeyError) as exc:
        common.fail(f"production contract-test mount refused: {type(exc).__name__}: {exc}", 3)
    if current_contract_binding != manifest.get("contractTestRuntime"):
        common.fail("production contract-test stage differs from the source/package-bound manifest", 3)
    binding["contractTestRuntime"] = current_contract_binding
    return path, manifest, binding


def _inspect_image(docker_prefix: list[str], image: dict, labels: dict, out: Path) -> dict:
    # Render the inspect object as one JSON document.  A shell Entrypoint can
    # legitimately contain `|` (for example `set -eu; ... || ...`), so using
    # a delimiter between rendered fields corrupts otherwise valid JSON.
    fmt = "{{json .}}"
    common.run([*docker_prefix, "image", "inspect", "--format", fmt, image["tag"]],
               out, "production-smoke-image-inspect", timeout=30)
    raw = (out / "production-smoke-image-inspect.stdout.log").read_text(encoding="utf-8").strip()
    try:
        inspected = json.loads(raw)
    except json.JSONDecodeError:
        common.fail("production image inspect output is malformed JSON", 3)
    if not isinstance(inspected, dict) or not isinstance(inspected.get("Config"), dict):
        common.fail("production image inspect output is malformed", 3)
    actual_id = inspected.get("Id")
    entrypoint = inspected["Config"].get("Entrypoint")
    actual_labels = inspected["Config"].get("Labels")
    if (actual_id != image["imageId"] or not isinstance(entrypoint, list)
            or "ProductionServiceMain" not in " ".join(str(x) for x in entrypoint)
            or not isinstance(actual_labels, dict)
            or any(actual_labels.get(k) != v for k, v in labels.items())):
        common.fail("selected image is not the package-bound production main with exact source/role/runtime labels", 3)
    return {"imageId": actual_id, "entrypoint": entrypoint,
            "labels": {key: actual_labels[key] for key in labels}}


def _inspect_owned_container(docker_prefix: list[str], container_id: str, image_id: str,
                              name: str, run_id: str, config_path: str | None, out: Path,
                              memory_bytes: int = 1024**3, pids_limit: int = 64,
                              cpu_count: int = 1, contract_test_path: Path | None = None,
                              config_mode: str | None = None) -> dict:
    # As above, serialize Docker's inspect record as a single JSON object so
    # arbitrary entrypoint or mount strings cannot collide with separators.
    # Config.Env contains injected credentials. Select only the fields required
    # for ownership checks so Docker never writes environment values to logs.
    fmt = "{{json .Id}}\n{{json .Image}}\n{{json .Name}}\n{{json .HostConfig}}\n{{json .Config.Entrypoint}}\n{{json .Config.Labels}}\n{{json .Mounts}}"
    common.run([*docker_prefix, "inspect", "--format", fmt, container_id], out,
               name + "-inspect", timeout=20)
    raw = (out / f"{name}-inspect.stdout.log").read_text(encoding="utf-8").strip()
    try:
        fields = [json.loads(line) for line in raw.splitlines()]
        if len(fields) != 7:
            raise ValueError("field count")
        inspected = {"Id": fields[0], "Image": fields[1], "Name": fields[2],
                     "HostConfig": fields[3], "Config": {"Entrypoint": fields[4], "Labels": fields[5]},
                     "Mounts": fields[6]}
    except (json.JSONDecodeError, ValueError):
        common.fail("production smoke container inspection is malformed", 3)
    if (not isinstance(inspected, dict) or not isinstance(inspected.get("HostConfig"), dict)
            or not isinstance(inspected.get("Config"), dict) or not isinstance(inspected.get("Mounts"), list)
            or not isinstance(inspected["Config"].get("Labels"), dict)):
        common.fail("production smoke container inspection is malformed", 3)
    actual_id = inspected.get("Id")
    actual_image = inspected.get("Image")
    actual_name = inspected.get("Name")
    host = inspected["HostConfig"]
    network, cpu, memory, pids, readonly = (host.get("NetworkMode"), host.get("NanoCpus"),
                                             host.get("Memory"), host.get("PidsLimit"),
                                             host.get("ReadonlyRootfs"))
    entrypoint = inspected["Config"].get("Entrypoint")
    mounts = inspected["Mounts"]
    run_label = inspected["Config"]["Labels"].get("io.scholarchain.phase13.smoke-run")
    if (actual_id != container_id or actual_image != image_id or actual_name != "/" + name
            or network != "none" or type(cpu) is not int or cpu != cpu_count * 1_000_000_000
            or type(memory) is not int or memory != memory_bytes or type(pids) is not int
            or pids != pids_limit or readonly is not True or run_label != run_id):
        common.fail("production smoke container differs from the enforced local resource policy", 3)
    if config_mode is not None:
        if not isinstance(entrypoint, list) or MAIN not in " ".join(str(value) for value in entrypoint):
            common.fail("production role probe is not configured to start the package-bound Main", 3)
        config_mount = next((row for row in mounts if row.get("Destination") == "/phase13-output/empty-config.json"), None)
        if config_mode in {"file", "both"}:
            if (not isinstance(config_mount, dict) or config_mount.get("RW") is not False
                    or Path(config_mount.get("Source", "")).resolve() != Path(config_path or "").resolve()):
                common.fail("production empty-config mount is missing or writable", 3)
        elif config_mount is not None:
            common.fail("production config-source probe unexpectedly mounted a config file", 3)
    if contract_test_path is not None:
        test_mount = next((row for row in mounts if row.get("Destination") == "/phase13-contract-tests"), None)
        if (not isinstance(test_mount, dict) or test_mount.get("Type") != "bind" or test_mount.get("RW") is not False
                or Path(test_mount.get("Source", "")).resolve() != Path(contract_test_path).resolve()):
            common.fail("read-only production contract-test mount differs from the verified staged root", 3)
    return {"id": actual_id, "imageId": actual_image, "name": actual_name,
            "networkMode": network, "nanoCpus": cpu, "cpuCount": cpu_count, "memoryBytes": memory,
            "pidsLimit": pids, "readOnlyRootfs": True, "entrypoint": entrypoint}


def _run_entrypoint_probe(docker_prefix: list[str], image_id: str, out: Path, run_id: str,
                          role: str, config_path: Path, *, unknown: bool = False,
                          config_mode: str = "file") -> dict:
    safe_role = role if role in ROLES else "invalid-role"
    if config_mode not in {"file", "json-only", "both", "neither"}:
        common.fail("unsupported production config-source probe mode", 3)
    probe_name = safe_role + "-" + config_mode
    name = "phase13-prod-smoke-" + run_id[:8] + "-" + probe_name
    env = {"SCHOLARCHAIN_SERVICE_ROLE": role}
    env_names = ["SCHOLARCHAIN_SERVICE_ROLE"]
    if config_mode in {"file", "both"}:
        env["SCHOLARCHAIN_PRODUCTION_CONFIG"] = "/phase13-output/empty-config.json"
        env_names.append("SCHOLARCHAIN_PRODUCTION_CONFIG")
    if config_mode in {"json-only", "both"}:
        # This empty object is nonsensitive; pass only the environment variable name in argv.
        env["SCHOLARCHAIN_PRODUCTION_CONFIG_JSON"] = "{}"
        env_names.append("SCHOLARCHAIN_PRODUCTION_CONFIG_JSON")
    command = [*docker_prefix, "create", "--name", name, "--network=none", "--cpus=1", "--memory=1g",
               "--pids-limit=64", "--read-only", "--tmpfs", "/tmp:rw,nosuid,nodev,size=64m",
               "--label", "io.scholarchain.phase13.smoke-run=" + run_id,
               *[arg for env_name in env_names for arg in ("--env", env_name)]]
    if config_mode in {"file", "both"}:
        command.extend(["--mount", f"type=bind,source={config_path},target=/phase13-output/empty-config.json,readonly"])
    command.append(image_id)
    common.run(command, out, probe_name + "-container-create", timeout=30, env=env)
    container_id = (out / f"{probe_name}-container-create.stdout.log").read_text(encoding="ascii").strip()
    if not re.fullmatch(r"[0-9a-f]{64}", container_id):
        common.fail("Docker did not return an exact production probe container ID", 3)
    cleanup = {"attempted": False, "stopExitCode": None, "removeExitCode": None, "failure": None}
    with _container_cleanup(docker_prefix, container_id, out, probe_name, cleanup):
        container = _inspect_owned_container(docker_prefix, container_id, image_id, name, run_id,
                                             str(config_path) if config_mode in {"file", "both"} else None,
                                             out, config_mode=config_mode)
        common.run([*docker_prefix, "start", container_id], out, probe_name + "-container-start", timeout=30)
        common.run([*docker_prefix, "wait", container_id], out, probe_name + "-container-wait", timeout=45)
        wait_raw = (out / f"{probe_name}-container-wait.stdout.log").read_text(encoding="ascii").strip()
        expected_codes = ({64} if unknown or config_mode in {"both", "neither"}
                          else {1})
        if wait_raw not in {str(code) for code in expected_codes}:
            common.fail("production entrypoint probe returned an unexpected process exit", 5)
        exit_code = int(wait_raw)
        common.run([*docker_prefix, "logs", "--tail", "64", container_id], out,
                   probe_name + "-container-logs", timeout=15)
        stdout_path = out / f"{probe_name}-container-logs.stdout.log"
        stderr_path = out / f"{probe_name}-container-logs.stderr.log"
        stdout_bytes = stdout_path.read_bytes()
        stderr_bytes = stderr_path.read_bytes()
        try:
            if config_mode in {"json-only", "both", "neither"}:
                log_bytes = validate_config_source_probe(config_mode, exit_code, stdout_bytes, stderr_bytes)
            else:
                log_bytes = validate_role_refusal_streams(role, exit_code, stdout_bytes, stderr_bytes, unknown=unknown)
        except ValueError as exc:
            common.fail(f"production entrypoint refusal probe failed: {exc}", 3)
        return {"role": role, "container": container, "exitCode": exit_code,
                "configSourceMode": config_mode,
                "expectedRefusal": ("json-config-reached-main-invalid-empty-config" if config_mode == "json-only"
                                    else "config-source-exclusivity-entrypoint-refusal" if config_mode in {"both", "neither"}
                                    else "unknown-role-entrypoint" if unknown
                                    else "empty-production-config-before-credential-binding"),
                "logSha256": _sha(log_bytes), "logBytes": len(log_bytes),
                "stdoutLogSha256": _sha(stdout_bytes), "stderrLogSha256": _sha(stderr_bytes),
                "network": "none", "credentialsInjected": False,
                "credentialLookupExpected": False if not unknown else None,
                "cleanup": cleanup,
                "configSha256": common.file_hash(config_path) if config_mode in {"file", "both"} else None,
                "jsonConfigSha256": _sha(env["SCHOLARCHAIN_PRODUCTION_CONFIG_JSON"].encode("utf-8"))
                if config_mode in {"json-only", "both"} else None}


def _positive_verification_config(source: dict, manifest: dict) -> dict:
    """Build the strict local verification role config from the accepted test fixture contract."""
    h = "a" * 64
    run_id = "run-550e8400-e29b-41d4-a716-446655440000"
    expected_run = {"runId": run_id, "sourceSnapshot": "synthetic-test-source", "policyVersion": "synthetic-policy-v1",
                    "windowLabel": None, "windowStart": None, "windowEnd": None,
                    "sourceHash": h, "identityResolutionHash": h, "policyHash": h, "codeHash": h, "buildHash": h}
    source_obj = {"uri": "s3://phase13-test-bucket/reports/phase6/synthetic-proof.json",
                  "versionId": "synthetic-version-1", "sha256": h, "bytes": 1}
    proof = {"evidenceRun": "synthetic-phase6-test", "runId": run_id, "bindingFileSha256": h,
             "relationInventorySha256": h, "artifactInventorySha256": h, "storageAuditSha256": h,
             "files": [{"path": "synthetic-proof.json", "bytes": 1, "sha256": h}]}
    published = {"bucket": "phase13-test-bucket", "prefix": "reports/phase6/",
                 "fixture": {"key": "reports/phase6/synthetic-fixture.json", "versionId": "synthetic-fixture-version",
                             "sha256": h, "bytes": 1, "sources": [source_obj]},
                 "fixtureSha256": h, "expectedRun": expected_run, "expectedProof": proof,
                 "proofObjectsByPath": {"synthetic-proof.json": source_obj},
                 "maxFixtureBytes": 1024, "maxProofObjectBytes": 1024}
    indexes = ["researcher-profile-v1", "collaboration-community-v1", "paper-abstract-v1",
               "collaboration-path-v1", "topic-institution-summary-v1"]
    vector_indexes = [{"name": name, "dimension": 384, "modelVersion": "synthetic-model-v1",
                       "distanceMetric": "cosine"} for name in indexes]
    provenance = {"sourceType": "ScholarChain", "sourceName": "synthetic-test-source",
                  "sourceRecordId": "synthetic-record-1", "snapshotVersion": "synthetic-snapshot-v1",
                  "sourceUri": None, "schemaVersion": 1, "runId": run_id,
                  "derivation": "synthetic-validation-only", "policyVersion": "synthetic-policy-v1",
                  "parentIds": [], "observedAt": "2026-11-20T00:00:00Z"}
    runtime = {
        "credentialMode": "explicit-session",
        "awsCredentialEnvironmentNames": {"accessKeyId": "SCHOLARCHAIN_TEST_ACCESS",
                                           "secretAccessKey": "SCHOLARCHAIN_TEST_SECRET",
                                           "sessionToken": "SCHOLARCHAIN_TEST_SESSION"},
        "ecsCredentialsRelativeUriEnvironmentName": None,
        "accountId": "123456789012", "taskRoleArn": "arn:aws:iam::123456789012:role/phase13-local-verification",
        "storage": {"evidenceBucket": "phase13-test-bucket", "evidencePrefix": "reports/",
                    "metricIndexBindings": {name: name for name in indexes},
                    "semanticModelId": "synthetic-semantic-model-v1", "semanticDimension": 384,
                    "maximumRequestBytes": 65536, "maximumResponseBytes": 65536, "maximumRequests": 4,
                    "maxScopeBytes": 1048576, "scopeTimeoutMillis": 10000, "perRequestTimeoutMillis": 3000},
        "publishedRun": published, "neptuneEndpoint": "https://synthetic.invalid:8182",
        "vectorBucketName": "phase13-test-vectors", "vectorIndexes": vector_indexes,
        "models": {"plannerModelId": "synthetic-planner-v1", "synthesisModelId": "synthetic-synthesis-v1",
                   "allowedModelIds": ["synthetic-planner-v1", "synthetic-synthesis-v1"]},
        "workflow": {"graphRunId": run_id, "identityRunId": run_id, "maxResults": 10,
                     "maxExpandedNodes": 20, "maxPathDepth": 2, "stageDeadlineMillis": 10000,
                     "defaultWindow": None, "auditProvenance": provenance, "maxEvidenceItems": 10,
                     "maxEvidenceBytes": 65536, "maxModelCalls": 2, "maxModelInputUtf8Bytes": 65536,
                     "maxModelOutputTokens": 1024},
        "stateMachineArn": None, "stateMachineDefinitionSha256": None,
        "applicationSourceRevision": source["sourceCommit"],
        "applicationSourceKind": source["sourceKind"],
        "applicationCandidateContentSha256": source["candidateContentSha256"],
        "applicationArtifactSha256": manifest["runtimeStage"]["manifestSha256"],
        "workerBusinessId": "synthetic-test-business", "sourceId": "synthetic-test-source", "runId": run_id,
        "queue": None, "miniLm": None,
        "tls": {"serverKeyStore": None, "serverPasswordEnvironmentName": None,
                "peerTrustStore": None, "peerTrustPasswordEnvironmentName": None}}
    top = {"role": "verification", "bindHost": "127.0.0.1", "port": 8080, "allowNonLoopback": False,
           "rpcTargets": {}, "rpcTargetHosts": [],
            "credentialBindings": [{"envName": POSITIVE_VERIFICATION_SECRET_ENV,
                                    "principalId": "synthetic-verification-probe",
                                    "scopes": ["internal:verification", "metrics:read"]}],
           "region": "us-east-2",
           "physicalTables": {name: "synthetic-" + name.lower() for name in
                              ("RunLedger", "EntityLinkCache", "QuerySession", "EvidenceBundle", "ArtifactRegistry")},
           "indexes": {name: name for name in indexes},
           "embeddingModelId": "sentence-transformers/all-MiniLM-L6-v2",
           "embeddingModelRevision": "1110a243fdf4706b3f48f1d95db1a4f5529b4d41",
           "embeddingArtifactSha256": "6fd5d72fe4589f189f8ebc006442dbb529bb7ce38f8082112682524616046452",
           "embeddingLicenseId": "Apache-2.0", "embeddingDimension": 384,
           "embeddingSettings": {"normalization": "l2", "pooling": "attention-mask-mean",
                                 "inputLimitTokens": "256", "chunkerVersion": "unicode-utf8-codepoint-v1",
                                 "templateVersion": "phase8-template-v1",
                                 "settingsHash": SCALA_PROBE_SETTINGS_HASH},
           "runtime": runtime}
    return {"scholarchain": {"production": top}}


def validate_positive_verification_probe(exit_code: int, stdout: bytes, bearer: str) -> dict:
    """Accept only the fixed bounded HTTP status receipt and reject secret leakage."""
    if not bearer or len(stdout) > 512 or bearer.encode("ascii") in stdout:
        raise ValueError("verification probe output leaked its synthetic bearer")
    try:
        receipt = json.loads(stdout.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError):
        raise ValueError("verification probe receipt is malformed") from None
    expected = {"health": 200, "ready": 200, "metricsUnauthorized": 401, "metricsAuthorized": 200}
    if exit_code != 0 or receipt != expected:
        raise ValueError("verification entrypoint HTTP probe did not meet its status contract")
    return receipt


def _positive_verification_probe_code() -> str:
    return (
        "import json,os,time,urllib.request,urllib.error,sys\n"
        "base='http://127.0.0.1:8080'\n"
        "token=os.environ['" + POSITIVE_VERIFICATION_SECRET_ENV + "']\n"
        "def status(path,auth=False):\n"
        " request=urllib.request.Request(base+path,headers=({'Authorization':'Bearer '+token} if auth else {}))\n"
        " try: return urllib.request.urlopen(request,timeout=2).status\n"
        " except urllib.error.HTTPError as error: return error.code\n"
        "expected={'health':200,'ready':200,'metricsUnauthorized':401,'metricsAuthorized':200}\n"
        "result={'health':0,'ready':0,'metricsUnauthorized':0,'metricsAuthorized':0}\n"
        "deadline=time.monotonic()+25\n"
        "while time.monotonic()<deadline:\n"
        " try:\n"
        "  result={'health':status('/healthz'),'ready':status('/readyz'),'metricsUnauthorized':status('/metrics'),'metricsAuthorized':status('/metrics',True)}\n"
        "  if result==expected: break\n"
        " except Exception: pass\n"
        " time.sleep(.2)\n"
        "print(json.dumps(result,sort_keys=True,separators=(',',':')))\n"
        "sys.exit(0 if result==expected else 1)\n"
    )


def _execute_positive_verification_http_probe(docker_prefix: list[str], container_id: str,
                                              out: Path, bearer: str) -> bytes:
    """Send fixed probe code over bounded stdin; argv contains no code or bearer."""
    label = "verification-positive-http-probe"
    try:
        common.run([*docker_prefix, "exec", "-i", "--env", POSITIVE_VERIFICATION_SECRET_ENV,
                    container_id, "python3", "-"], out, label, timeout=35,
                   env={POSITIVE_VERIFICATION_SECRET_ENV: bearer},
                   input_data=_positive_verification_probe_code().encode("utf-8"))
    except BaseException:
        _collect_positive_probe_failure_diagnostics(docker_prefix, container_id, out, bearer)
        raise
    stdout = (out / f"{label}.stdout.log").read_bytes()
    stderr_path = out / f"{label}.stderr.log"
    if not stderr_path.exists() or stderr_path.read_bytes():
        common.fail("positive verification HTTP probe emitted unsafe or unexpected stderr", 3)
    try:
        validate_positive_verification_probe(0, stdout, bearer)
    except ValueError as exc:
        common.fail(str(exc), 3)
    return stdout


def _collect_positive_probe_failure_diagnostics(docker_prefix: list[str], container_id: str,
                                                 out: Path, bearer: str) -> dict:
    """Capture bounded failure logs and four safe Docker State fields, withholding the bearer."""
    token = bearer.encode("ascii")
    captured = {}

    def collect(label: str, argv: list[str]) -> None:
        error = False
        try:
            common.run(argv, out, label, timeout=10)
        except BaseException:
            error = True
        # common.run bounds each stream and owns the command lifecycle. Scrub its
        # retained bytes before any later failure can leave them as evidence.
        for stream in ("stdout", "stderr"):
            path = out / f"{label}.{stream}.log"
            if not path.exists():
                continue
            try:
                raw = path.read_bytes()
                digest = _sha(raw)
                secret_seen = bool(token and token in raw)
                lines = raw.splitlines(keepends=True)
                redacted = b"".join(
                    b"[WITHHELD: bearer-bearing diagnostic line]\n"
                    if (token and token in line) or b"authorization:" in line.lower() else line
                    for line in lines
                )
                path.write_bytes(redacted)
                captured[f"{label}.{stream}"] = {"sha256": digest, "bytes": len(raw),
                                                  "withheld": secret_seen, "commandFailed": error}
            except OSError:
                captured[f"{label}.{stream}"] = {"withheld": True, "commandFailed": error}

    collect("verification-positive-failure-logs",
            [*docker_prefix, "logs", "--tail", "32", container_id])
    state_format = "{{json .State.Running}}\n{{json .State.ExitCode}}\n{{json .State.OOMKilled}}\n{{json .State.Error}}"
    collect("verification-positive-failure-state",
            [*docker_prefix, "inspect", "--format", state_format, container_id])
    receipt_path = out / "verification-positive-failure-diagnostics.json"
    try:
        encoded = (json.dumps({"kind": "phase13-positive-verification-failure-diagnostics",
                               "containerId": container_id, "bearerValueRecorded": False,
                               "logsAndState": captured}, sort_keys=True, separators=(",", ":")) + "\n").encode()
        if len(encoded) <= 4096 and not receipt_path.exists():
            receipt_path.write_bytes(encoded)
    except OSError:
        pass
    return captured


def _run_positive_verification_probe(docker_prefix: list[str], image_id: str, out: Path,
                                     run_id: str, source: dict, manifest: dict) -> dict:
    name = "phase13-prod-smoke-" + run_id[:8] + "-verification-positive"
    bearer = secrets.token_urlsafe(40)
    config_json = json.dumps(_positive_verification_config(source, manifest), separators=(",", ":"))
    env_delta = {"SCHOLARCHAIN_SERVICE_ROLE": "verification",
                 "SCHOLARCHAIN_PRODUCTION_CONFIG_JSON": config_json,
                 POSITIVE_VERIFICATION_SECRET_ENV: bearer}
    create = [*docker_prefix, "create", "--name", name, "--network=none", "--cpus=1", "--memory=1g",
              "--pids-limit=64", "--read-only", "--tmpfs", "/tmp:rw,nosuid,nodev,size=64m",
              "--label", "io.scholarchain.phase13.smoke-run=" + run_id,
              "--env", "SCHOLARCHAIN_SERVICE_ROLE", "--env", "SCHOLARCHAIN_PRODUCTION_CONFIG_JSON",
              "--env", POSITIVE_VERIFICATION_SECRET_ENV, image_id]
    create_label = "verification-positive-container-create"
    common.run(create, out, create_label, timeout=30, env=env_delta)
    cid = (out / f"{create_label}.stdout.log").read_text(encoding="ascii").strip()
    if not re.fullmatch(r"[0-9a-f]{64}", cid):
        common.fail("Docker did not return an exact positive verification container ID", 3)
    cleanup = {"attempted": False, "stopExitCode": None, "removeExitCode": None, "failure": None}
    with _container_cleanup(docker_prefix, cid, out, "verification-positive", cleanup):
        container = _inspect_owned_container(docker_prefix, cid, image_id, name, run_id, None, out)
        if not isinstance(container.get("entrypoint"), list) or MAIN not in " ".join(container["entrypoint"]):
            common.fail("positive verification container is not using the packaged ProductionServiceMain entrypoint", 3)
        common.run([*docker_prefix, "start", cid], out, "verification-positive-container-start", timeout=30)
        probe_label = "verification-positive-http-probe"
        stdout = _execute_positive_verification_http_probe(docker_prefix, cid, out, bearer)
        statuses = validate_positive_verification_probe(0, stdout, bearer)
        common.run([*docker_prefix, "logs", "--tail", "32", cid], out,
                   "verification-positive-container-logs", timeout=15)
        log_paths = [out / "verification-positive-container-logs.stdout.log",
                     out / "verification-positive-container-logs.stderr.log"]
        for path in log_paths:
            data = path.read_bytes()
            if bearer.encode("ascii") in data or b"Authorization" in data:
                common.fail("positive verification container logs contain bearer material", 3)
        return {"role": "verification", "container": container, "httpStatuses": statuses,
                "secretValueRecorded": False, "network": "none", "credentialsInjected": "synthetic-scoped-bearer-only",
                "cleanup": cleanup}


def _cleanup_container(docker_prefix: list[str], container_id: str, out: Path,
                       safe_role: str, receipt: dict) -> str | None:
    # Only the exact ID returned by this invocation is ever stopped or removed.
    for operation, args in (("stop", [*docker_prefix, "stop", "--time", "2", container_id]),
                            ("remove", [*docker_prefix, "rm", container_id])):
        try:
            proc = subprocess.run(args, stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL,
                                  stderr=subprocess.DEVNULL, timeout=15, check=False,
                                  env=common.child_env())
            receipt["stopExitCode" if operation == "stop" else "removeExitCode"] = proc.returncode
            if proc.returncode and receipt.get("failure") is None:
                receipt["failure"] = f"container {operation} returned {proc.returncode}"
        except Exception as exc:
            receipt["failure"] = f"container {operation} failed: {type(exc).__name__}"
    return receipt.get("failure")


@contextmanager
def _container_cleanup(docker_prefix: list[str], container_id: str, out: Path,
                       safe_role: str, receipt: dict):
    """Always clean the exact owned ID; preserve a primary probe failure."""
    receipt["containerId"] = container_id
    receipt["role"] = safe_role
    primary = None
    try:
        yield
    except BaseException as exc:
        primary = exc
        raise
    finally:
        receipt["attempted"] = True
        try:
            failure = _cleanup_container(docker_prefix, container_id, out, safe_role, receipt)
        except Exception as exc:
            failure = f"container cleanup failed: {type(exc).__name__}"
            receipt["failure"] = failure
        if failure:
            receipt["failure"] = failure
        cleanup_path = out / f"cleanup-evidence-{safe_role}.json"
        try:
            common._safe_path(cleanup_path, must_exist=False)
            cleanup_bytes = (json.dumps(receipt, sort_keys=True, separators=(",", ":")) + "\n").encode("utf-8")
            if len(cleanup_bytes) > 4096:
                raise ValueError("cleanup receipt exceeds its fixed byte bound")
            with cleanup_path.open("xb") as handle:
                handle.write(cleanup_bytes)
        except Exception as exc:
            if primary is None:
                common.fail(f"owned container cleanup receipt could not be persisted: {type(exc).__name__}", 5)
        if failure and primary is None:
            common.fail("owned production smoke container cleanup failed: " + failure, 5)


def _exec_probe(docker_prefix: list[str], container_id: str, image_id: str,
                out: Path, label: str, argv: list[str], *, timeout: int = 30) -> bytes:
    common.run([*docker_prefix, "exec", container_id, *argv], out, label, timeout=timeout)
    return (out / f"{label}.stdout.log").read_bytes()


def _verify_runtime_in_image(docker_prefix: list[str], container_id: str, image_id: str,
                             out: Path, expected_assets: dict[str, str],
                             expected_binding: dict) -> dict:
    versions_code = (
        "import importlib.metadata as m,json,platform,sys,numpy,onnxruntime as ort,tokenizers; "
        "rows=json.load(open('/opt/scholarchain/production/python-runtime-provenance/manifest.json',encoding='utf-8'))['wheels']; "
        "versions={r['name']:m.version(r['name']) for r in rows}; "
        "expected={r['name']:r['version'] for r in rows}; assert len(rows)==29 and versions==expected; "
        "assert (sys.version.split()[0],numpy.__version__,ort.__version__,tokenizers.__version__)==('3.12.3','2.4.1','1.24.2','0.22.2'); "
        "assert 'CPUExecutionProvider' in ort.get_available_providers(); "
        "print(json.dumps({'python':sys.version.split()[0],'implementation':platform.python_implementation(),'machine':platform.machine(),'packages':versions,'availableProviders':ort.get_available_providers()},sort_keys=True))"
    )
    raw = _exec_probe(docker_prefix, container_id, image_id, out, "production-runtime-version-probe",
                      ["/usr/bin/python3.12", "-I", "-B", "-c", versions_code], timeout=45)
    try:
        versions = json.loads(raw.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError):
        common.fail("production image Python version probe returned malformed JSON", 5)
    if (versions.get("python") != "3.12.3" or versions.get("implementation") != "CPython"
            or versions.get("machine") != "x86_64" or len(versions.get("packages", {})) != 29):
        common.fail("production image Python runtime identity does not match the ledger", 5)
    binding_raw = _exec_probe(docker_prefix, container_id, image_id, out, "production-application-binding-probe",
                              ["/bin/cat", "/opt/scholarchain/production/application-binding.json"], timeout=15)
    try:
        binding = json.loads(binding_raw.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError):
        common.fail("production image application binding is malformed", 5)
    if (binding != expected_binding["applicationBinding"]
            or len(binding_raw) != expected_binding["applicationBindingBytes"]
            or _sha(binding_raw) != expected_binding["applicationBindingSha256"]):
        common.fail("production image application binding differs from the selected source/runtime identity", 5)
    java = _exec_probe(docker_prefix, container_id, image_id, out, "production-java-version-probe",
                       ["/opt/java/openjdk/bin/java", "-version"], timeout=15)
    java_stderr = (out / "production-java-version-probe.stderr.log").read_bytes()
    if b"17.0.20" not in java_stderr:
        common.fail("production image Java runtime version probe did not report the pinned runtime", 5)
    worker = "/opt/scholarchain/production/bin/local_minilm_worker.py"
    asset_root = "/opt/scholarchain/production/model"
    assets_code = (
        "import json,runpy; from pathlib import Path; "
        f"m=runpy.run_path({worker!r}); "
        f"print(json.dumps(m['verify_assets'](Path({asset_root!r})),sort_keys=True))"
    )
    assets_raw = _exec_probe(docker_prefix, container_id, image_id, out, "production-model-asset-probe",
                             ["/usr/bin/python3.12", "-I", "-B", "-c", assets_code], timeout=30)
    try:
        assets = json.loads(assets_raw.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError):
        common.fail("production image model asset probe returned malformed JSON", 5)
    if assets != expected_assets or len(assets) != 6:
        common.fail("production image model assets differ from the accepted six asset pins", 5)
    prlimit_raw = _exec_probe(docker_prefix, container_id, image_id, out, "production-prlimit-version-probe",
                              ["/usr/bin/prlimit", "--version"], timeout=15)
    if b"2.39.3" not in prlimit_raw:
        common.fail("production image prlimit version probe did not report the pinned utility", 5)
    prlimit_sha = _exec_probe(docker_prefix, container_id, image_id, out, "production-prlimit-hash-probe",
                              ["/usr/bin/sha256sum", "/usr/bin/prlimit"], timeout=15).decode("ascii", errors="strict").split()[0]
    if prlimit_sha != "17064f67e650d6152a6902b013aab496b54c87587c8eea6f5023aafee6154069":
        common.fail("production image prlimit SHA-256 differs from the pinned utility", 5)
    return {"runtime": versions, "runtimeProbeLogSha256": _sha(raw),
            "applicationBinding": binding, "applicationBindingSha256": _sha(binding_raw),
            "javaRuntimeVersion": "17.0.20+8", "javaVersionLogSha256": _sha(java_stderr),
            "prlimitVersion": "2.39.3", "prlimitSha256": prlimit_sha,
            "prlimitVersionLogSha256": _sha(prlimit_raw),
            "assets": assets, "assetProbeLogSha256": _sha(assets_raw)}


def validate_scala_probe_response(raw: bytes) -> dict:
    try:
        value = json.loads(raw.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise ValueError("Scala MiniLM provider probe returned malformed JSON") from exc
    fields = {"status", "modelVersion", "modelId", "settingsHash", "textSha256",
              "vectorSha256", "vectorEncoding", "dimension", "l2Norm"}
    expected_text_hash = _sha(SCALA_PROBE_TEXT.encode("utf-8"))
    norm = value.get("l2Norm") if isinstance(value, dict) else None
    valid_norm = type(norm) in (int, float)
    try:
        valid_norm = valid_norm and math.isfinite(norm) and abs(norm - 1.0) <= 1e-3
    except (OverflowError, TypeError):
        valid_norm = False
    if (not isinstance(value, dict) or set(value) != fields or value.get("status") != "OK"
            or value.get("modelVersion") != SCALA_PROBE_MODEL_VERSION
            or value.get("modelId") != SCALA_PROBE_MODEL_ID
            or value.get("settingsHash") != SCALA_PROBE_SETTINGS_HASH
            or value.get("textSha256") != expected_text_hash
            or not re.fullmatch(r"[0-9a-f]{64}", str(value.get("vectorSha256", "")))
            or value.get("vectorEncoding") != "float32-big-endian"
            or type(value.get("dimension")) is not int or value["dimension"] != 384
            or not valid_norm):
        raise ValueError("Scala MiniLM provider probe identity, vector, or normalization mismatch")
    return value


def _run_scala_provider_probe(docker_prefix: list[str], container_id: str, out: Path) -> dict:
    args = ["/usr/bin/prlimit", "17064f67e650d6152a6902b013aab496b54c87587c8eea6f5023aafee6154069",
            "/usr/bin/python3.12", "/opt/scholarchain/production/bin/local_minilm_worker.py",
            "/opt/scholarchain/production/model", "/opt/scholarchain/production"]
    shell = ("unset JAVA_TOOL_OPTIONS JDK_JAVA_OPTIONS _JAVA_OPTIONS; "
             "exec /opt/java/openjdk/bin/java -XX:ActiveProcessorCount=1 -XX:+UseSerialGC "
             "-Xms128m -Xmx512m -Djava.io.tmpdir=/tmp "
             "-cp \"$(cat /opt/scholarchain/production/classpath.txt)\" "
             "edu.uic.scholarchain.storage.ProductionMiniLmLocalProbeMain \"$@\"")
    label = "production-scala-minilm-provider-probe"
    common.run([*docker_prefix, "exec", container_id, "/bin/sh", "-c", shell, "phase13-provider-probe", *args],
               out, label, timeout=MAX_SCALA_PROBE_WALL_SECONDS)
    stdout = (out / f"{label}.stdout.log").read_bytes()
    stderr = (out / f"{label}.stderr.log").read_bytes()
    try:
        response = validate_scala_probe_response(stdout)
    except ValueError as exc:
        common.fail(str(exc), 5)
    if stderr:
        common.fail("Scala MiniLM provider probe emitted unexpected stderr", 5)
    return {"status": "ACTUAL_SCALA_PRODUCTION_PROVIDER_MINILM_INFERENCE",
            "probeMain": "edu.uic.scholarchain.storage.ProductionMiniLmLocalProbeMain",
            **response, "stdoutSha256": _sha(stdout), "stderrSha256": _sha(stderr),
            "resourceBounds": {"providerCpuTimeSeconds": MAX_WORKER_WALL_SECONDS,
                               "providerProcesses": 512,
                               "effectiveContainerPids": 32,
                               "memoryEnforcement": "Docker cgroup memory limit",
                               "containerCpus": 1, "containerMemoryBytes": 2 * 1024**3,
                               "containerPids": 32, "javaMaxHeapBytes": 512 * 1024**2,
                               "javaActiveProcessorCount": 1, "network": "none"}}


def validate_contract_test_summary(raw: bytes) -> dict:
    if len(raw) > 16 * 1024:
        raise ValueError("production image contract-test summary exceeds 16 KiB")
    try:
        value = json.loads(raw.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise ValueError("production image contract-test runner returned malformed JSON") from exc
    fields = {"runner", "suites", "suiteEvents", "events", "success", "failure", "error",
              "canceled", "pending", "skipped", "ignored", "fixture", "aws", "failed",
              "errorType", "exitCode"}
    raw_suite_events = value.get("suiteEvents") if isinstance(value, dict) else None
    suite_events = {name: raw_suite_events.get(name) for name in SERVICE_SUITE_CLASSES} if isinstance(raw_suite_events, dict) else {}
    counts_ok = isinstance(value, dict) and all(type(value.get(key)) is int and 0 <= value[key] <= 10000
        for key in ("events", "success", "failure", "error", "canceled", "pending", "skipped", "ignored"))
    if (not isinstance(value, dict) or set(value) != fields
            or value.get("runner") != "phase13-production-image-tests" or value.get("suites") != 2
            or not isinstance(value.get("suiteEvents"), dict)
            or set(value["suiteEvents"]) != set(SERVICE_SUITE_CLASSES)
            or not all(type(count) is int and count > 0 for count in suite_events.values())
            or not counts_ok or value["events"] <= 0 or value["success"] != value["events"]
            or sum(suite_events.values()) != value["events"]
            or any(value[key] != 0 for key in ("failure", "error", "canceled", "pending", "skipped", "ignored"))
            or value.get("fixture") != "loopback-synthetic" or value.get("aws") != "none"
            or value.get("failed") != [] or value.get("errorType") != "" or value.get("exitCode") != 0):
        raise ValueError("production image contract-test runner reported missing or failed suite events")
    return value


def _run_production_contract_tests(docker_prefix: list[str], container_id: str, out: Path) -> dict:
    shell = ("unset JAVA_TOOL_OPTIONS JDK_JAVA_OPTIONS _JAVA_OPTIONS; "
             "prod=$(cat /opt/scholarchain/production/classpath.txt); "
             "exec /opt/java/openjdk/bin/java -XX:ActiveProcessorCount=2 -XX:+UseSerialGC "
             "-Xms128m -Xmx768m -Djava.io.tmpdir=/tmp "
             "-cp \"$prod:/phase13-contract-tests/classes:/phase13-contract-tests/lib/*\" "
             "edu.uic.scholarchain.tests.phase13.ProductionImageTestRunner")
    label = "production-image-contract-tests"
    common.run([*docker_prefix, "exec", container_id, "/bin/sh", "-c", shell],
               out, label, timeout=MAX_CONTRACT_TEST_WALL_SECONDS)
    stdout = (out / f"{label}.stdout.log").read_bytes()
    stderr = (out / f"{label}.stderr.log").read_bytes()
    try:
        summary = validate_contract_test_summary(stdout)
    except ValueError as exc:
        common.fail(str(exc), 5)
    return {"status": "PASS", "runner": summary["runner"],
            "suites": summary["suiteEvents"], "events": summary["events"],
            "success": summary["success"], "failure": summary["failure"],
            "error": summary["error"], "canceled": summary["canceled"],
            "pending": summary["pending"], "skipped": summary["skipped"],
            "ignored": summary["ignored"], "fixture": summary["fixture"],
            "aws": summary["aws"], "stdoutBytes": len(stdout), "stdoutSha256": _sha(stdout),
            "stderrBytes": len(stderr), "stderrSha256": _sha(stderr),
            "stderrMeaning": "bounded logs from tests using only synthetic loopback protocol fixtures",
            "mainClasspathOrder": "actual production classpath first; read-only staged test classes/framework JARs second",
            "resourceBounds": {"runnerDeadlineSeconds": 170, "outerWallSeconds": MAX_CONTRACT_TEST_WALL_SECONDS,
                               "containerCpus": 2, "containerMemoryBytes": 2 * 1024**3,
                               "containerPids": 256, "javaMaxHeapBytes": 768 * 1024**2,
                               "network": "none"}}


def _run_contract_test_container(docker_prefix: list[str], image_id: str, out: Path, run_id: str,
                                 source: dict, contract_binding: dict) -> tuple[dict, dict]:
    stage = common._safe_path(ROOT / contract_binding["stageRelativePath"], must_exist=True)
    name = "phase13-prod-smoke-" + run_id[:8] + "-contracts"
    create = [*docker_prefix, "create", "--name", name, "--network=none", "--cpus=2", "--memory=2g",
              "--pids-limit=256", "--read-only", "--tmpfs", "/tmp:rw,nosuid,nodev,size=128m",
              "--label", "io.scholarchain.phase13.smoke-run=" + run_id,
              "--mount", f"type=bind,source={stage},target=/phase13-contract-tests,readonly",
              "--entrypoint", "/bin/sh", image_id, "-c", "sleep 240"]
    common.run(create, out, "production-contract-container-create", timeout=30)
    container_id = (out / "production-contract-container-create.stdout.log").read_text(encoding="ascii").strip()
    if not re.fullmatch(r"[0-9a-f]{64}", container_id):
        common.fail("Docker did not return an exact production contract-test container ID", 3)
    cleanup = {"attempted": False, "stopExitCode": None, "removeExitCode": None, "failure": None}
    with _container_cleanup(docker_prefix, container_id, out, "contracts", cleanup):
        container = _inspect_owned_container(docker_prefix, container_id, image_id, name, run_id, None, out,
                                             memory_bytes=2 * 1024**3, pids_limit=256, cpu_count=2,
                                             contract_test_path=stage)
        from .production_runtime import inspect_production_contract_test_stage
        current_binding = inspect_production_contract_test_stage(
            source, contract_binding["productionRuntimeManifestSha256"])
        if current_binding != contract_binding:
            common.fail("read-only contract-test stage changed after package verification", 3)
        common.run([*docker_prefix, "start", container_id], out, "production-contract-container-start", timeout=30)
        result = _run_production_contract_tests(docker_prefix, container_id, out)
    return {"container": container, "cleanup": cleanup,
            "mount": {"source": str(stage), "destination": "/phase13-contract-tests", "readOnly": True}}, result


def production_smoke(args) -> None:
    if getattr(args, "endpoint", None) is not None:
        common.fail("--endpoint is not accepted by production image smoke; it probes only the package-bound local image", 3)
    source = common.source_info(getattr(args, "candidate_manifest", None))
    package_path, package, image = _load_manifest(getattr(args, "production_manifest", None), source,
                                                   getattr(args, "image", None))
    output_value = args.output or os.environ.get("PHASE13_SMOKE_DIR")
    if not output_value:
        common.fail("production smoke requires --output or PHASE13_SMOKE_DIR", 3)
    output = common.new_output(Path(output_value))
    output.mkdir(parents=True)
    run_id = secrets.token_hex(16)
    config_path = output / "empty-production-config.json"
    config_path.write_bytes(b"{}\n")
    if config_path.stat().st_size > MAX_CONFIG_BYTES:
        common.fail("production refusal config exceeds its fixed byte bound")
    # Isolate Docker's empty client config; inspection/start need no registry credentials.
    docker_config_dir = output / "docker-cli-config"
    docker_config_dir.mkdir()
    docker_config_file = docker_config_dir / "config.json"
    docker_config_bytes = b'{"auths":{}}\n'
    docker_config_file.write_bytes(docker_config_bytes)
    docker, context, endpoint = common.local_docker(return_context=True)
    docker_prefix = [docker, "--config", str(docker_config_dir), "--host", endpoint]
    image_identity = _inspect_image(docker_prefix, image, image["labels"], output)
    from .production_runtime import load_ledger_pins
    pins, pins_sha = load_ledger_pins()
    expected_assets = {row["path"]: row["sha256"] for row in pins["acceptedMiniLm"]["assets"]}
    if len(expected_assets) != 6:
        common.fail("accepted model asset pin set is incomplete", 3)
    role_probes = []
    for role in ROLES:
        role_probes.append(_run_entrypoint_probe(docker_prefix, image["imageId"], output, run_id,
                                                 role, config_path))
    unknown_probe = _run_entrypoint_probe(docker_prefix, image["imageId"], output, run_id,
                                          "invalid-role", config_path, unknown=True)
    config_source_probes = [
        _run_entrypoint_probe(docker_prefix, image["imageId"], output, run_id, "query", config_path,
                              config_mode=mode)
        for mode in ("json-only", "both", "neither")
    ]
    positive_main_probe = _run_positive_verification_probe(
        docker_prefix, image["imageId"], output, run_id, source, package)

    infer_name = "phase13-prod-smoke-" + run_id[:8] + "-minilm"
    inference_create = [*docker_prefix, "create", "--name", infer_name, "--network=none", "--cpus=1",
                "--memory=2g", "--pids-limit=32", "--read-only", "--tmpfs", "/tmp:rw,nosuid,nodev,size=128m",
                "--label", "io.scholarchain.phase13.smoke-run=" + run_id,
                "--entrypoint", "/bin/sh"]
    inference_create.extend([image["imageId"], "-c", "sleep 600"])
    common.run(inference_create, output, "production-inference-container-create", timeout=30)
    infer_id = (output / "production-inference-container-create.stdout.log").read_text(encoding="ascii").strip()
    if not re.fullmatch(r"[0-9a-f]{64}", infer_id):
        common.fail("Docker did not return an exact production inference container ID", 3)
    cleanup = {"attempted": False, "stopExitCode": None, "removeExitCode": None, "failure": None}
    with _container_cleanup(docker_prefix, infer_id, output, "minilm", cleanup):
        infer_container = _inspect_owned_container(docker_prefix, infer_id, image["imageId"], infer_name,
                                                   run_id, None, output, memory_bytes=2 * 1024**3,
                                                   pids_limit=32)
        common.run([*docker_prefix, "start", infer_id], output, "production-inference-container-start", timeout=30)
        runtime_and_assets = _verify_runtime_in_image(docker_prefix, infer_id, image["imageId"], output,
                                                      expected_assets, image)
        inference = _run_scala_provider_probe(docker_prefix, infer_id, output)
    contract_container, contract_tests = _run_contract_test_container(
        docker_prefix, image["imageId"], output, run_id, source, image["contractTestRuntime"])
    common.run([*docker_prefix, "image", "inspect", "--format", "{{.Id}}", image["tag"]],
               output, "production-smoke-image-identity-after", timeout=30)
    image_after = (output / "production-smoke-image-identity-after.stdout.log").read_text(encoding="ascii").strip()
    if image_after != image["imageId"]:
        common.fail("production candidate image identity changed during smoke verification", 5)
    receipt = {
        "kind": "phase13-local-production-image-smoke",
        "status": "IMAGE_IDENTITY_PROVIDER_INFERENCE_LOOPBACK_COMPOSITION_REFUSAL_AND_POSITIVE_MAIN_PROBES_PASS",
        **source, "packageManifest": {"path": str(package_path), "sha256": common.file_hash(package_path)},
        "image": {**image_identity, "tag": image["tag"], "packageManifestImageId": image["imageId"],
                  "sourceLabels": image["labels"], "localDockerContext": context,
                  "localDockerEndpoint": endpoint, "networkDuringProbe": "none"},
        "roleEntryPointProbes": role_probes,
        "unknownRoleProbe": unknown_probe,
        "configSourceProbes": config_source_probes,
        "configSourceProbeMeaning": "JSON-only reached ProductionServiceMain with empty nonsensitive config; file-plus-JSON and neither-source cases were refused by the fixed entrypoint; no valid cloud config or credential values were supplied",
        "entryPointProbeMeaning": "each valid role reached ProductionServiceMain and refused the deliberately empty config before named credentials or dependency binding; this is not readiness or positive query proof",
        "unknownRoleMeaning": "actual image shell entrypoint rejected unknown role before JVM startup",
        "pythonRuntimeAndAssets": runtime_and_assets,
        "actualScalaProviderInference": inference,
        "inferenceContainer": {**infer_container, "cleanup": cleanup},
        "positiveServiceContractSuites": {**contract_tests,
                                           "requiredSuites": list(SERVICE_SUITE_CLASSES),
                                           "stage": image["contractTestRuntime"],
                                           "container": {**contract_container,
                                                         "purpose": "test-only classpath mounted read-only into the exact production image ID"},
                                           "coverage": ["authenticated HTTP query submit", "durable replay",
                                                        "evidence and audit readback", "role readiness and auth/error paths",
                                                        "authenticated typed RAG RPC and denial/error paths"],
                                           "meaning": "positive role composition through loopback synthetic protocol fixtures; scripted model and data only"},
        "productionServiceMainPositiveStartup": positive_main_probe,
        "liveCloudOrExternalProviderQuery": "NOT_PERFORMED; positive service suites use loopback synthetic protocol fixtures",
        "awsCredentialValuesInjected": False,
        "syntheticBearerInjectedForVerificationRole": True,
        "productionMainDependencyBinding": "verification-role local accepted claim-verification binding; verification factory branch returns before AWS signer setup",
        "externalNetworkAccess": "disabled by each container network=none; this is not a syscall trace",
        "cpuRuntimePinsSectionSha256": pins_sha,
        "dockerCliConfigSha256": _sha(docker_config_bytes),
        "logs": {p.name: common.file_hash(p) for p in sorted(set(output.glob("*.stdout.log")) | set(output.glob("*.stderr.log")))},
        "cloud": False, "pushed": False,
    }
    (output / "production-smoke-receipt.json").write_text(
        json.dumps(receipt, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    print(f"RESULT production candidate image/provider/loopback composition/refusal probes verified; evidence={output / 'production-smoke-receipt.json'}")
