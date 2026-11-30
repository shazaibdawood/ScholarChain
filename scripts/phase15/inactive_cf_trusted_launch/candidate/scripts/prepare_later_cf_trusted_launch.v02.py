#!/usr/bin/env python3
"""Prepare a CF one-shot trusted-launch binding; never launches a task/model.

This candidate is intentionally fail-closed until a future reviewed, governed
operator work order pins an actual human/Root decision and the service receiver.
Command-line digests are consistency inputs, not authority by themselves.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import stat
import sys
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

MAX_RECORD_BYTES = 2 * 1024 * 1024
SHA = re.compile(r"^[0-9a-f]{64}$")
EXPECTED_OPERATOR_WORK_ORDER_SHA256: str | None = None
APPROVAL_SCHEMA = "scholarchain.semantic-manifest-inference-approval.v1"
LAUNCH_SCHEMA = "scholarchain.semantic-manifest-inference-launch.v1"
WORK_ORDER_SCHEMA = "scholarchain.semantic-manifest-operator-work-order.v1"
HUMAN_SCHEMA = "scholarchain.semantic-manifest-human-decision.v1"
ROOT_SCHEMA = "scholarchain.semantic-manifest-root-go.v1"
REQUEST_SCHEMA = "scholarchain.semantic-manifest-execution-request.v1"
BINDING_SCHEMA = "scholarchain.semantic-manifest-execution-binding.v1"

APPROVAL_FIELDS = {
    "schema", "decision", "approvalId", "approverId", "approvedAtUtc", "expiresAtUtc",
    "experimentManifestSha256", "sourceSealSha256", "runtimeConfigSha256",
    "publishedRunBindingSha256", "publishedRunId", "semanticManifestSha256",
    "vectorBucketName", "indexNames", "model", "applicationArtifactSha256", "limits", "deadlineUtc",
}
MODEL_FIELDS = {"provider", "modelId", "version", "artifactSha256", "settingsSha256", "dimension"}
LIMIT_FIELDS = {
    "maxManifestBytes", "maxDocuments", "maxTotalTextBytes", "maxBatchDocuments", "maxBatchBytes",
    "maxAttempts", "maxStageCalls", "maxTotalGuardedCalls", "maxReadbackCalls",
    "maxExpectedVectorBytes", "maxDurationMillis", "maxPerCallTimeoutMillis",
}
REQUEST_FIELDS = {
    "schema", "configPath", "configSha256", "manifestPath", "manifestSha256",
    "bindingPath", "bindingSha256", "outputPath",
}
BINDING_FIELDS = {
    "schema", "decision", "runtimeConfigSha256", "publishedRunBindingSha256", "manifestSha256",
    "humanInferenceApprovalSha256", "experimentManifestSha256", "sourceSealSha256",
    "applicationArtifactSha256", "runId", "modelVersion", "settingsSha256", "dimension",
    "deadlineEpochMillis", "vectorBucketName", "indexNames", "limits",
}

# Exact local Titan V2 identity from the pinned storage source. The approval's
# model.version is the provider revision; the execution binding's modelVersion
# is EmbeddingModelIdentity.version(settings), a digest over model AND settings.
TITAN_IDENTITY = {
    "provider": "amazon-bedrock",
    "modelId": "amazon.titan-embed-text-v2:0",
    "revision": "provider-managed",
    "artifactSha256": "32b4614118e3cde71ee68b9bbf4f77e6f6ef9f5ab6a1d9a3df00f8a3ecbc427f",
    "licenseId": "aws-bedrock-provider-managed",
    "dimension": 512,
    "artifactKind": "descriptor",
}
TITAN_SETTINGS = {
    "normalization": "l2",
    "pooling": "provider-titan-v2",
    "inputLimitTokens": 8192,
    "chunkerVersion": "unicode-utf8-codepoint-v1",
    "templateVersion": "phase8-template-v1",
    "settingsHash": "32b4614118e3cde71ee68b9bbf4f77e6f6ef9f5ab6a1d9a3df00f8a3ecbc427f",
}


def _titan_combined_model_version() -> str:
    identity = {**TITAN_IDENTITY, **TITAN_SETTINGS}
    return _canonical_sha(identity)


def _validate_approved_model_identity(model: dict[str, Any]) -> str:
    if model["provider"] != TITAN_IDENTITY["provider"] or model["modelId"] != TITAN_IDENTITY["modelId"]:
        raise Refused("approval model does not match the pinned Titan provider identity")
    if model["version"] != TITAN_IDENTITY["revision"]:
        raise Refused("approval model version must equal the provider-managed revision")
    if model["artifactSha256"] != TITAN_IDENTITY["artifactSha256"]:
        raise Refused("approval model artifact descriptor differs from the pinned Titan identity")
    if model["settingsSha256"] != TITAN_SETTINGS["settingsHash"] or model["dimension"] != TITAN_IDENTITY["dimension"]:
        raise Refused("approval model settings or dimension differ from the pinned Titan identity")
    return _titan_combined_model_version()
WORK_ORDER_FIELDS = {
    "schema", "status", "launchId", "packet", "humanDecision", "rootGo", "approvalRecord",
    "experimentManifest", "sourceSeal", "publishedRunBinding", "request", "applicationArtifact",
    "deployment", "tupleSha256", "issuedAtUtc", "expiresAtUtc",
    "outputs",
}
ARTIFACT_REF_FIELDS = {"path", "sha256"}
OUTPUT_FIELDS = {"trustedLaunchPath", "provenancePath"}
HUMAN_FIELDS = {
    "schema", "decision", "approvalId", "approverId", "observedAtUtc", "expiresAtUtc",
    "approvedPacketSha256", "requestSha256", "approvalRecordSha256", "applicationArtifactSha256",
    "accountId", "region", "tupleSha256",
}
ROOT_FIELDS = {
    "schema", "decision", "humanDecisionSha256", "approvedPacketSha256", "requestSha256",
    "approvalRecordSha256", "applicationArtifactSha256", "accountId", "region", "tupleSha256",
    "issuedAtUtc", "expiresAtUtc",
}
DEPLOYMENT_FIELDS = {"accountId", "region", "taskDefinitionArn", "taskDefinitionSha256", "containerName", "imageDigest", "entrypointSha256"}


class Refused(ValueError):
    """Fail-closed input refusal."""


def _sha(raw: bytes) -> str:
    return hashlib.sha256(raw).hexdigest()


def _exact(obj: Any, fields: set[str], label: str) -> dict[str, Any]:
    if type(obj) is not dict or set(obj) != fields:
        raise Refused(f"{label}: unknown or missing fields")
    return obj


def _digest(value: Any, label: str) -> str:
    if type(value) is not str or not SHA.fullmatch(value):
        raise Refused(f"{label}: invalid SHA-256")
    return value


def _image_digest(value: Any, label: str) -> str:
    if type(value) is not str or not re.fullmatch(r"sha256:[0-9a-f]{64}", value):
        raise Refused(f"{label}: invalid OCI image digest")
    return value


def _text(value: Any, label: str) -> str:
    if type(value) is not str or not value.strip():
        raise Refused(f"{label}: empty text")
    return value


def _time(value: Any, label: str) -> datetime:
    if type(value) is not str:
        raise Refused(f"{label}: timestamp required")
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError as exc:
        raise Refused(f"{label}: invalid timestamp") from exc
    if parsed.tzinfo is None:
        raise Refused(f"{label}: timestamp must be timezone-aware")
    return parsed.astimezone(timezone.utc)


def _read_raw(path_value: Any, expected_sha: Any, label: str, max_bytes: int = MAX_RECORD_BYTES) -> tuple[Path, bytes]:
    path = Path(_text(path_value, f"{label} path"))
    if not path.is_absolute() or path.resolve(strict=False) != path:
        raise Refused(f"{label}: expected normalized absolute regular non-symlink file")
    try:
        before = path.stat(follow_symlinks=False)
    except OSError as exc:
        raise Refused(f"{label}: unavailable") from exc
    reparse = getattr(before, "st_file_attributes", 0) & getattr(stat, "FILE_ATTRIBUTE_REPARSE_POINT", 0)
    if path.is_symlink() or reparse or not stat.S_ISREG(before.st_mode):
        raise Refused(f"{label}: expected regular non-symlink file")
    size = before.st_size
    if size <= 0 or size > max_bytes:
        raise Refused(f"{label}: outside bounded byte limit")
    flags = os.O_RDONLY | getattr(os, "O_BINARY", 0) | getattr(os, "O_NOFOLLOW", 0)
    try:
        fd = os.open(path, flags)
        with os.fdopen(fd, "rb") as stream:
            opened = os.fstat(stream.fileno())
            if (opened.st_dev, opened.st_ino, opened.st_size) != (before.st_dev, before.st_ino, before.st_size) or not stat.S_ISREG(opened.st_mode):
                raise Refused(f"{label}: changed during open")
            raw = stream.read(max_bytes + 1)
            if len(raw) > max_bytes:
                raise Refused(f"{label}: grew beyond byte bound")
            after = path.stat(follow_symlinks=False)
            if (after.st_dev, after.st_ino, after.st_size) != (before.st_dev, before.st_ino, before.st_size):
                raise Refused(f"{label}: changed during read")
    except OSError as exc:
        raise Refused(f"{label}: safe read failed") from exc
    if len(raw) != size or _sha(raw) != _digest(expected_sha, f"{label} pin"):
        raise Refused(f"{label}: exact raw bytes do not match pinned digest")
    return path, raw


def _read(path_value: Any, expected_sha: Any, label: str) -> tuple[Path, bytes, Any]:
    path, raw = _read_raw(path_value, expected_sha, label)
    try:
        value = json.loads(raw.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise Refused(f"{label}: invalid UTF-8 JSON") from exc
    return path, raw, value


def _canonical_sha(value: Any) -> str:
    raw = json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode("utf-8")
    return _sha(raw)


def _validate_approval(value: Any) -> dict[str, Any]:
    approval = _exact(value, APPROVAL_FIELDS, "approval record")
    if approval["schema"] != APPROVAL_SCHEMA or approval["decision"] != "APPROVED":
        raise Refused("approval record is not approved semantic-manifest authority")
    for key in ("approvalId", "approverId", "publishedRunId", "vectorBucketName"):
        _text(approval[key], f"approval.{key}")
    for key in ("approvedAtUtc", "expiresAtUtc", "deadlineUtc"):
        _time(approval[key], f"approval.{key}")
    for key in ("experimentManifestSha256", "sourceSealSha256", "runtimeConfigSha256",
                "publishedRunBindingSha256", "semanticManifestSha256", "applicationArtifactSha256"):
        _digest(approval[key], f"approval.{key}")
    if type(approval["indexNames"]) is not list or not approval["indexNames"] or len(set(approval["indexNames"])) != len(approval["indexNames"]) or any(type(x) is not str or not x for x in approval["indexNames"]):
        raise Refused("approval index set invalid")
    model = _exact(approval["model"], MODEL_FIELDS, "approval.model")
    for key in ("provider", "modelId", "version"):
        _text(model[key], f"approval.model.{key}")
    for key in ("artifactSha256", "settingsSha256"):
        _digest(model[key], f"approval.model.{key}")
    if type(model["dimension"]) is not int or model["dimension"] != 512:
        raise Refused("approval model dimension must be 512")
    limits = _exact(approval["limits"], LIMIT_FIELDS, "approval.limits")
    maxes = {"maxManifestBytes": 134217728, "maxDocuments": 10000, "maxTotalTextBytes": 67108864,
             "maxBatchDocuments": 50, "maxBatchBytes": 67108864, "maxAttempts": 5,
             "maxStageCalls": 80000, "maxTotalGuardedCalls": 100000, "maxReadbackCalls": 10000,
             "maxExpectedVectorBytes": 67108864, "maxDurationMillis": 7200000, "maxPerCallTimeoutMillis": 30000}
    for key, maximum in maxes.items():
        if type(limits[key]) is not int or not (1 <= limits[key] <= maximum):
            raise Refused(f"approval limit outside enforced bound: {key}")
    if _time(approval["approvedAtUtc"], "approvedAtUtc") >= _time(approval["expiresAtUtc"], "expiresAtUtc"):
        raise Refused("approval expiry must follow approval time")
    if _time(approval["deadlineUtc"], "deadlineUtc") > _time(approval["expiresAtUtc"], "expiresAtUtc"):
        raise Refused("execution deadline exceeds approval expiry")
    return approval


def _validate_request_binding(request_value: Any, request_raw_sha: str, approval: dict[str, Any], approval_sha: str) -> dict[str, Any]:
    request = _exact(request_value, REQUEST_FIELDS, "request")
    if request["schema"] != REQUEST_SCHEMA:
        raise Refused("unsupported request schema")
    for key in ("configSha256", "manifestSha256", "bindingSha256"):
        _digest(request[key], f"request.{key}")
    for key in ("configPath", "manifestPath", "bindingPath", "outputPath"):
        path = Path(_text(request[key], f"request.{key}"))
        if not path.is_absolute() or path.resolve(strict=False) != path:
            raise Refused(f"request.{key} must be normalized absolute path")
    binding_path, binding_raw, binding_value = _read(request["bindingPath"], request["bindingSha256"], "execution binding")
    binding = _exact(binding_value, BINDING_FIELDS, "execution binding")
    if binding["schema"] != BINDING_SCHEMA or binding["decision"] != "APPROVED":
        raise Refused("execution binding is not approved")
    expected_model_version = _validate_approved_model_identity(approval["model"])
    expected = {
        "runtimeConfigSha256": request["configSha256"],
        "manifestSha256": request["manifestSha256"],
        "humanInferenceApprovalSha256": approval_sha,
        "experimentManifestSha256": approval["experimentManifestSha256"],
        "sourceSealSha256": approval["sourceSealSha256"],
        "publishedRunBindingSha256": approval["publishedRunBindingSha256"],
        "applicationArtifactSha256": approval["applicationArtifactSha256"],
        "runId": approval["publishedRunId"],
        "modelVersion": expected_model_version,
        "settingsSha256": approval["model"]["settingsSha256"],
        "dimension": approval["model"]["dimension"],
        "vectorBucketName": approval["vectorBucketName"],
        "indexNames": approval["indexNames"],
        "limits": approval["limits"],
    }
    for key, expected_value in expected.items():
        actual = binding.get(key)
        if key == "indexNames" and type(actual) is list:
            actual = sorted(actual)
            expected_value = sorted(expected_value)
        if actual != expected_value:
            raise Refused(f"execution binding tuple mismatch: {key}")
    if binding.get("manifestSha256") != approval["semanticManifestSha256"]:
        raise Refused("semantic manifest digest mismatch")
    if type(binding.get("deadlineEpochMillis")) is not int or binding["deadlineEpochMillis"] <= 0:
        raise Refused("execution binding deadline missing")
    deadline = datetime.fromtimestamp(binding["deadlineEpochMillis"] / 1000, timezone.utc)
    if deadline != _time(approval["deadlineUtc"], "approval.deadlineUtc"):
        raise Refused("execution binding deadline differs from approved deadline")
    return {"path": str(binding_path), "sha256": _sha(binding_raw), "bytes": len(binding_raw), "requestSha256": request_raw_sha}


def validate_work_order_bundle(work_order_path: str, expected_work_order_sha256: str | None, now: datetime | None = None,
                               allow_synthetic_fixture: bool = False) -> dict[str, Any]:
    """Verify governed records and derive launch bytes; returns no side effects."""
    if allow_synthetic_fixture:
        if expected_work_order_sha256 is None:
            raise Refused("synthetic test fixture still requires its fixed expected digest")
    elif EXPECTED_OPERATOR_WORK_ORDER_SHA256 is None or expected_work_order_sha256 != EXPECTED_OPERATOR_WORK_ORDER_SHA256:
        raise Refused("no reviewed operator work-order digest is pinned; launch preparation is disabled")
    wo_path = Path(work_order_path)
    _, wo_raw, wo_value = _read(str(wo_path), expected_work_order_sha256, "operator work order")
    wo = _exact(wo_value, WORK_ORDER_FIELDS, "operator work order")
    valid_status = wo.get("status") == "ROOT_GO_AND_HUMAN_APPROVED_EXACT_CF_TUPLE"
    fixture_status = allow_synthetic_fixture and wo.get("status") == "SYNTHETIC_TEST_ONLY"
    if wo["schema"] != WORK_ORDER_SCHEMA or not (valid_status or fixture_status):
        raise Refused("operator work order is not a governed approved tuple")
    launch_id = _text(wo["launchId"], "launchId")
    issued = _time(wo["issuedAtUtc"], "issuedAtUtc")
    expires = _time(wo["expiresAtUtc"], "expiresAtUtc")
    current = now or datetime.now(timezone.utc)
    if current.tzinfo is None or not (issued <= current < expires):
        raise Refused("operator work order is absent, expired, or not yet effective")
    if issued > _time(wo["expiresAtUtc"], "expiresAtUtc"):
        raise Refused("operator work-order time window is invalid")

    refs = {}
    for label in ("packet", "humanDecision", "rootGo", "approvalRecord", "experimentManifest", "sourceSeal",
                  "publishedRunBinding", "request", "applicationArtifact"):
        ref = _exact(wo[label], ARTIFACT_REF_FIELDS, f"{label} reference")
        if label == "applicationArtifact":
            refs[label] = _read_raw(ref["path"], ref["sha256"], label, 1024 * 1024 * 1024)
        else:
            refs[label] = _read(ref["path"], ref["sha256"], label)
    packet_path, packet_raw, packet = refs["packet"]
    human_path, human_raw, human_value = refs["humanDecision"]
    root_path, root_raw, root_value = refs["rootGo"]
    approval_path, approval_raw, approval_value = refs["approvalRecord"]
    _experiment_path, experiment_raw, _ = refs["experimentManifest"]
    _seal_path, seal_raw, _ = refs["sourceSeal"]
    _published_binding_path, published_binding_raw, _ = refs["publishedRunBinding"]
    request_path, request_raw, request_value = refs["request"]
    artifact_path, artifact_raw = refs["applicationArtifact"]
    approval = _validate_approval(approval_value)
    if _sha(experiment_raw) != approval["experimentManifestSha256"]:
        raise Refused("experiment-manifest bytes differ from approved tuple")
    if _sha(seal_raw) != approval["sourceSealSha256"]:
        raise Refused("source-seal bytes differ from approved tuple")
    if _sha(published_binding_raw) != approval["publishedRunBindingSha256"]:
        raise Refused("published-run binding bytes differ from approved tuple")
    human = _exact(human_value, HUMAN_FIELDS, "human decision")
    root = _exact(root_value, ROOT_FIELDS, "Root GO")
    if human["schema"] != HUMAN_SCHEMA or human["decision"] != "APPROVED":
        raise Refused("human record does not contain an experiment approval")
    if root["schema"] != ROOT_SCHEMA or root["decision"] != "GO":
        raise Refused("Root record does not authorize this experiment tuple")

    # Work-order tuple is the exact approved execution tuple plus the account/region
    # envelope. Human and Root records bind the canonical tuple digest and all input pins.
    deployment = _exact(wo["deployment"], DEPLOYMENT_FIELDS, "deployment identity")
    for key in ("accountId", "region", "taskDefinitionArn", "containerName"):
        _text(deployment[key], f"deployment.{key}")
    for key in ("taskDefinitionSha256", "entrypointSha256"):
        _digest(deployment[key], f"deployment.{key}")
    _image_digest(deployment["imageDigest"], "deployment.imageDigest")
    tuple_value = {"approvalRecord": approval, "deployment": deployment}
    tuple_sha = _canonical_sha(tuple_value)
    if _digest(wo["tupleSha256"], "tupleSha256") != tuple_sha:
        raise Refused("work-order execution tuple digest mismatch")
    expected_claims = {
        "approvalId": approval["approvalId"], "approverId": approval["approverId"],
        "observedAtUtc": approval["approvedAtUtc"], "expiresAtUtc": approval["expiresAtUtc"],
        "approvedPacketSha256": _sha(packet_raw), "requestSha256": _sha(request_raw),
        "approvalRecordSha256": _sha(approval_raw), "applicationArtifactSha256": _sha(artifact_raw),
        "accountId": deployment["accountId"], "region": deployment["region"], "tupleSha256": tuple_sha,
    }
    for key, expected in expected_claims.items():
        if human.get(key) != expected:
            raise Refused(f"human approval binding mismatch: {key}")
    root_claims = {
        "humanDecisionSha256": _sha(human_raw), "approvedPacketSha256": _sha(packet_raw),
        "requestSha256": _sha(request_raw), "approvalRecordSha256": _sha(approval_raw),
        "applicationArtifactSha256": _sha(artifact_raw), "accountId": deployment["accountId"],
        "region": deployment["region"], "tupleSha256": tuple_sha,
    }
    for key, expected in root_claims.items():
        if root.get(key) != expected:
            raise Refused(f"Root GO binding mismatch: {key}")
    if _time(root["issuedAtUtc"], "Root issuedAtUtc") > current or _time(root["expiresAtUtc"], "Root expiresAtUtc") <= current:
        raise Refused("Root GO is outside its effective window")
    if _time(approval["expiresAtUtc"], "approval expiresAtUtc") <= current:
        raise Refused("experiment approval expired")
    if _time(approval["approvedAtUtc"], "approval approvedAtUtc") > current:
        raise Refused("experiment approval is not yet effective")
    if expires > min(_time(root["expiresAtUtc"], "Root expiresAtUtc"), _time(human["expiresAtUtc"], "human expiresAtUtc"), _time(approval["expiresAtUtc"], "approval expiresAtUtc")):
        raise Refused("operator work-order expiry exceeds approval envelope")

    request = _exact(request_value, REQUEST_FIELDS, "request")
    if request["configSha256"] != approval["runtimeConfigSha256"]:
        raise Refused("runtime configuration digest differs from approved tuple")
    if request["manifestSha256"] != approval["semanticManifestSha256"]:
        raise Refused("semantic manifest digest differs from approved tuple")
    binding_receipt = _validate_request_binding(request, _sha(request_raw), approval, _sha(approval_raw))
    _read_raw(request["configPath"], request["configSha256"], "runtime config", 1024 * 1024)
    _read_raw(request["manifestPath"], request["manifestSha256"], "semantic manifest", 128 * 1024 * 1024)
    output_path = Path(request["outputPath"])
    if output_path.exists() or output_path.is_symlink() or output_path.parent.is_symlink():
        raise Refused("requested report target or parent is not create-only")
    for ref_name, ref_sha in (("request", _sha(request_raw)), ("approvalRecord", _sha(approval_raw))):
        _digest(wo[ref_name]["sha256"], f"{ref_name} pinned digest")
    app_sha = _sha(artifact_raw)
    if approval["applicationArtifactSha256"] != app_sha:
        raise Refused("application artifact differs from human-approved tuple")
    if _digest(wo["applicationArtifact"]["sha256"], "application artifact pin") != app_sha:
        raise Refused("application artifact raw-byte digest mismatch")
    outputs = _exact(wo["outputs"], OUTPUT_FIELDS, "outputs")
    launch_path = Path(_text(outputs["trustedLaunchPath"], "trustedLaunchPath"))
    provenance_path = Path(_text(outputs["provenancePath"], "provenancePath"))
    if not launch_path.is_absolute() or not provenance_path.is_absolute() or launch_path == provenance_path:
        raise Refused("launch outputs must be distinct absolute paths")
    if launch_path.exists() or provenance_path.exists() or launch_path.is_symlink() or provenance_path.is_symlink():
        raise Refused("launch outputs must be absent for create-only materialization")
    if _digest(approval["applicationArtifactSha256"], "application artifact digest") != app_sha:
        raise Refused("approved application artifact digest mismatch")
    if request["manifestSha256"] != approval["semanticManifestSha256"]:
        raise Refused("request semantic-manifest digest differs from approval")

    launch = {
        "schema": LAUNCH_SCHEMA,
        "launchId": launch_id,
        "approvalRecordSha256": _sha(approval_raw),
        "requestSha256": _sha(request_raw),
        "applicationArtifactSha256": app_sha,
        "issuedAtUtc": issued.isoformat().replace("+00:00", "Z"),
        "expiresAtUtc": min(expires, _time(root["expiresAtUtc"], "Root expiresAtUtc"), _time(approval["expiresAtUtc"], "approval expiresAtUtc")).isoformat().replace("+00:00", "Z"),
    }
    launch_raw = (json.dumps(launch, sort_keys=True, indent=2) + "\n").encode("utf-8")
    launch_sha = _sha(launch_raw)
    service_argv = [
        "java", "-cp", "<pinned-task-classpath>", "edu.uic.scholarchain.services.SemanticManifestExecutionMain",
        "run", "--request", str(request_path), "--request-sha256", _sha(request_raw),
        "--approval-record", str(approval_path), "--trusted-launch", str(launch_path),
        "--trusted-launch-sha256", launch_sha,
    ]
    provenance = {
        "schema": "scholarchain.semantic-manifest-operator-launch-provenance.v1",
        "status": "PREPARED_NOT_EXECUTED",
        "authority": "NOT_ASSERTED_BY_MATERIALIZER",
        "evidenceClass": wo["status"],
        "humanDecisionArtifactVerified": True,
        "rootGoArtifactVerified": True,
        "actualTaskLaunch": False,
        "workOrderPath": str(wo_path), "workOrderSha256": _sha(wo_raw),
        "packetPath": str(packet_path), "packetSha256": _sha(packet_raw),
        "humanDecisionPath": str(human_path), "humanDecisionSha256": _sha(human_raw),
        "rootGoPath": str(root_path), "rootGoSha256": _sha(root_raw),
        "approvalRecordPath": str(approval_path), "approvalRecordSha256": _sha(approval_raw),
        "requestPath": str(request_path), "requestSha256": _sha(request_raw),
        "binding": binding_receipt,
        "applicationArtifactPath": str(artifact_path), "applicationArtifactSha256": app_sha,
        "task": deployment,
        "trustedLaunchPath": str(launch_path), "trustedLaunchSha256": launch_sha,
        "serviceArgv": service_argv,
        "executionPerformed": False,
        "awsCalls": 0, "modelCalls": 0, "vectorWrites": 0,
        "notes": [
            "Synthetic tests do not create authority; only this future materializer invoked by the authorized operator after direct human approval and Root GO may prepare a task handoff.",
            "The current repository package ENTRYPOINT is hard-wired to ProductionServiceMain; this argv is a contract sketch and is not launchable until a reviewed fixed one-shot task receiver and qualified artifact are supplied.",
        ],
    }
    return {"launch": launch, "launchRaw": launch_raw, "launchSha256": launch_sha, "provenance": provenance,
            "launchPath": launch_path, "provenancePath": provenance_path}


def _write_create_only(path: Path, raw: bytes) -> None:
    if not path.is_absolute() or path.resolve(strict=False) != path:
        raise Refused("output path must be normalized and absolute")
    path.parent.mkdir(parents=True, exist_ok=True)
    if path.parent.resolve(strict=True) != path.parent or path.parent.is_symlink():
        raise Refused("output parent must not traverse symlinks")
    with path.open("xb") as stream:
        stream.write(raw)
        stream.flush()
        os.fsync(stream.fileno())


def materialize(work_order_path: str, expected_work_order_sha256: str | None,
                allow_synthetic_fixture: bool = False, now: datetime | None = None) -> dict[str, Any]:
    prepared = validate_work_order_bundle(work_order_path, expected_work_order_sha256,
                                          now=now, allow_synthetic_fixture=allow_synthetic_fixture)
    provenance_raw = (json.dumps(prepared["provenance"], sort_keys=True, indent=2) + "\n").encode("utf-8")
    # Both final paths are create-only. If the second create fails, the first is
    # preserved and the partial state is reported; no overwrite/retry occurs.
    _write_create_only(prepared["launchPath"], prepared["launchRaw"])
    _write_create_only(prepared["provenancePath"], provenance_raw)
    return {"launchPath": str(prepared["launchPath"]), "launchSha256": prepared["launchSha256"],
            "provenancePath": str(prepared["provenancePath"]), "provenanceSha256": _sha(provenance_raw),
        "status": prepared["provenance"]["status"]}


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--prepare-only", action="store_true", help="validate a governed work order and create launch-binding/provenance files; never execute")
    parser.add_argument("--operator-work-order", required=True)
    parser.add_argument("--operator-work-order-sha256", required=True)
    args = parser.parse_args(argv)
    if not args.prepare_only:
        print("refused: only prepare-only mode exists", file=sys.stderr)
        return 2
    if EXPECTED_OPERATOR_WORK_ORDER_SHA256 is None or args.operator_work_order_sha256 != EXPECTED_OPERATOR_WORK_ORDER_SHA256:
        print("refused: no reviewed operator work-order digest is pinned; launch preparation is disabled", file=sys.stderr)
        return 2
    try:
        result = materialize(args.operator_work_order, EXPECTED_OPERATOR_WORK_ORDER_SHA256)
    except (OSError, Refused, ValueError) as exc:
        print(f"refused: {exc}", file=sys.stderr)
        return 2
    print(json.dumps(result, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
