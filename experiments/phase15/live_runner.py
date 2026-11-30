"""Approval-bound live Phase 15 orchestration.

This module is deliberately separate from the synthetic harness and proposal
validator.  It only calls transports on a Session returned by the shared
Phase 14 approval gate; it has no direct AWS, socket, credential, or inference
client of its own.
"""
from __future__ import annotations

import argparse
import base64
import copy
import concurrent.futures
import hashlib
import json
import math
import os
import random
import re
import sys
import threading
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[2]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))
from experiments.phase15.native_batch_archive import NativeArchiveError, collect_completed_batch_run
EXPERIMENT_SCHEMA = "scholarchain.phase15-live-experiment.v1"
RAW_SCHEMA = "scholarchain.phase15-live-raw.v1"
MAX_EXPERIMENT_BYTES = 1_048_576
MAX_QUERY_COUNT = 10_000
MAX_QUERY_BYTES = 16_384
HASH_RE = re.compile(r"^[0-9a-f]{64}$")
PHASE_IDS = {"A", "B", "C", "D", "E", "F"}
_EMBEDDING_PROFILES = {
    "local-minilm-v1": {
        "modelSha256": "6fd5d72fe4589f189f8ebc006442dbb529bb7ce38f8082112682524616046452",
        "embeddingSettingsSha256": "1f6e0b43457af0de62578e61de51d87cb7cee0a98d47ed074e5b7f375691ab7e",
        "versionSha256": "f56dae01210b8de3a6b78bd2e0e645635c5c2ab8f2728aceb57dc81ba6da6712",
        "artifactKind": "weights",
        "model": {"provider": "onnxruntime-cpu", "modelId": "sentence-transformers/all-MiniLM-L6-v2",
            "revision": "1110a243fdf4706b3f48f1d95db1a4f5529b4d41",
            "artifactSha256": "6fd5d72fe4589f189f8ebc006442dbb529bb7ce38f8082112682524616046452",
            "licenseId": "Apache-2.0", "dimension": 384},
        "settings": {"normalization": "l2", "pooling": "attention-mask-mean", "inputLimitTokens": 256,
            "chunkerVersion": "unicode-utf8-codepoint-v1", "templateVersion": "phase8-template-v1",
            "settingsHash": "1f6e0b43457af0de62578e61de51d87cb7cee0a98d47ed074e5b7f375691ab7e"}},
    "bedrock-titan-v2-512": {
        "modelSha256": "32b4614118e3cde71ee68b9bbf4f77e6f6ef9f5ab6a1d9a3df00f8a3ecbc427f",
        "embeddingSettingsSha256": "32b4614118e3cde71ee68b9bbf4f77e6f6ef9f5ab6a1d9a3df00f8a3ecbc427f",
        "versionSha256": "c40e707737663e4456f6ee04473076665dc7a52d9363f3733d5a89cd9bd6f3e6",
        "artifactKind": "descriptor",
        "model": {"provider": "amazon-bedrock", "modelId": "amazon.titan-embed-text-v2:0",
            "revision": "provider-managed",
            "artifactSha256": "32b4614118e3cde71ee68b9bbf4f77e6f6ef9f5ab6a1d9a3df00f8a3ecbc427f",
            "licenseId": "aws-bedrock-provider-managed", "dimension": 512, "artifactKind": "descriptor"},
        "settings": {"normalization": "l2", "pooling": "provider-titan-v2", "inputLimitTokens": 8192,
            "chunkerVersion": "unicode-utf8-codepoint-v1", "templateVersion": "phase8-template-v1",
            "settingsHash": "32b4614118e3cde71ee68b9bbf4f77e6f6ef9f5ab6a1d9a3df00f8a3ecbc427f"}}
}


class LiveContractError(ValueError):
    """A live request is malformed or its approved scope cannot support it."""


class LiveHTTPStatusError(LiveContractError):
    def __init__(self, status: int):
        self.status = status
        super().__init__(f"http_status_{status}")


def _canonical(value: Any) -> bytes:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False, allow_nan=False).encode("utf-8")


def _sha(value: Any, name: str) -> str:
    if type(value) is not str or not HASH_RE.fullmatch(value):
        raise LiveContractError(f"{name}_sha256_invalid")
    return value


def _exact(value: Any, keys: set[str], name: str) -> dict:
    if type(value) is not dict or set(value) != keys:
        raise LiveContractError(f"{name}_keys_invalid")
    return value


def _required_metrics(phase: str) -> set[str]:
    if phase in ("A", "B"):
        metrics = {"input_records", "output_records", "map_tasks", "reduce_tasks", "spark_tasks", "shuffle_bytes", "failures",
                   "requested_capacity", "desired_capacity", "provisioned_capacity", "running_capacity"}
        if phase == "B": metrics.add("released_capacity")
        return metrics
    if phase == "C":
        return {"sqs_visible", "sqs_inflight", "sqs_delayed", "embedding_desired", "embedding_running", "embedding_active",
            "embedding_completed", "embedding_retries", "embedding_idempotent_skips", "embedding_dlq"}
    if phase in ("D", "E"):
        return {"ecs_desired_tasks", "ecs_running_tasks", "ecs_cpu_percent", "ecs_memory_percent", "neptune_latency_ms",
                "dynamodb_throttles", "vector_latency_ms", "llm_latency_ms"}
    return {"logical_operations", "physical_attempts", "dead_letter_count", "sqs_visible", "sqs_inflight", "worker_poison_receive_delta"}


def _phase_c_call_bound(max_polls: int, max_rows: int = 100, max_pages: int = 1) -> int:
    """Conservative shared-call bound including per-task native metrics HTTP."""
    tasks = min(max_rows, 100)
    service_calls = 2 + min(max_pages, 64) + math.ceil(tasks / 10) + tasks
    return 29 + 100 + (max_polls + 1) * (2 + service_calls)


def _phase_f_call_bound(max_polls: int, max_rows: int, max_pages: int, sentinel_polls: int) -> int:
    """Bound F's identity, queue, HTTP and two native per-task metric snapshots."""
    tasks = min(max_rows, 100)
    pages = min(max_pages, 64)
    worker_refresh = 2 + pages + math.ceil(tasks / 10) + tasks
    return 29 + 2 + 2 * worker_refresh + 1 + 1 + max_polls + 3 * (sentinel_polls + 3)


def _phase_ab_call_bound(repetitions: int, max_polls: int, *, paired_capacity: bool) -> int:
    """Keep the established 62 non-poll calls and count every bounded API poll.

    Each job run has Hadoop and Spark step loops: 2 * repetitions * max_polls
    DescribeStep calls, each followed by one collection. A/B legacy collection
    costs one recipe call; paired fleet/instance collection costs two.
    """
    step_polls = 2 * repetitions * max_polls
    calls_per_collection = 2 if paired_capacity else 1
    return 62 + step_polls + step_polls * calls_per_collection


_RETRIEVAL_STAGES = {
    "SemanticContextAgent", "CollaborationMetricsAgent", "PathFinderAgent", "CommunityAnalystAgent",
}
_GRAPH_RETRIEVAL_STAGES = {"CollaborationMetricsAgent", "PathFinderAgent", "CommunityAnalystAgent"}


def _validate_retrieval_result(result: dict, mode: str) -> dict:
    """Validate reported stage outcomes; they are not proof of direct backend calls."""
    if result.get("retrievalMode") != mode:
        raise LiveContractError("retrieval_mode_result_mismatch")
    stages = result.get("actualRetrievalStages")
    if type(stages) is not list or not stages or len(stages) > len(_RETRIEVAL_STAGES):
        raise LiveContractError("retrieval_stage_outcomes_missing_or_incomplete")
    by_name = {}
    for row in stages:
        if type(row) is not dict or set(row) != {"stage", "status", "detailCode"}:
            raise LiveContractError("retrieval_stage_outcome_shape_invalid")
        name, status, detail = row["stage"], row["status"], row["detailCode"]
        if name not in _RETRIEVAL_STAGES or name in by_name or status not in {"Succeeded", "Failed", "Skipped", "Partial"}:
            raise LiveContractError("retrieval_stage_outcome_identity_invalid")
        if detail is not None and (type(detail) is not str or not re.fullmatch(r"[a-z][a-z0-9_.:-]{0,127}", detail)):
            raise LiveContractError("retrieval_stage_detail_code_invalid")
        by_name[name] = {"stage": name, "status": status, "detailCode": detail}
    semantic = by_name.get("SemanticContextAgent")
    graph = [by_name[name] for name in sorted(_GRAPH_RETRIEVAL_STAGES) if name in by_name]
    if mode == "s3-vectors-only":
        exclusions_complete = set(by_name) == _RETRIEVAL_STAGES and all(
            by_name[name]["status"] == "Skipped" and
            by_name[name]["detailCode"] == "mode-excluded:s3-vectors-only"
            for name in _GRAPH_RETRIEVAL_STAGES)
        active = [semantic]
        required_observed = (semantic is not None and semantic["status"] == "Succeeded" and exclusions_complete)
    elif mode == "graph-only":
        if semantic is None or semantic["status"] != "Skipped" or semantic["detailCode"] != "mode-excluded:graph-only":
            raise LiveContractError("retrieval_mode_exclusion_not_observed")
        active = graph
        required_observed = bool(graph) and any(item["status"] == "Succeeded" for item in graph)
    elif mode == "fused":
        if semantic is None:
            raise LiveContractError("retrieval_semantic_stage_not_observed")
        active = [semantic, *graph]
        required_observed = semantic["status"] == "Succeeded" and any(item["status"] == "Succeeded" for item in graph)
    else:
        raise LiveContractError("retrieval_mode_invalid")
    mode_outcome = "COMPLETE" if required_observed and all(item is not None and item["status"] == "Succeeded" for item in active) else "INCOMPLETE"
    return {"modeOutcome": mode_outcome, "stages": [by_name[name] for name in sorted(by_name)]}


def _validate_metric_projection(projection: Any, required: set[str]) -> dict[str, str]:
    if type(projection) is not dict or not projection:
        raise LiveContractError("metric_projection_required")
    if set(projection.values()) != required or len(projection) != len(required):
        raise LiveContractError("metric_projection_must_bind_each_required_metric_once")
    for query_id, metric in projection.items():
        if type(query_id) is not str or not re.fullmatch(r"[A-Za-z][A-Za-z0-9_]{0,63}", query_id):
            raise LiveContractError("metric_query_id_invalid")
        if type(metric) is not str or metric not in required:
            raise LiveContractError("metric_projection_name_invalid")
    return projection


_DE_CLOUDWATCH_METRICS = {
    "ecs_cpu_percent", "ecs_memory_percent", "dynamodb_read_throttles", "dynamodb_write_throttles",
}


def _validate_de_metric_projection(projection: Any, request: dict, telemetry_action: str) -> None:
    """Bind D/E CloudWatch samples to fixed AWS metrics and their exact resources."""
    if type(projection) is not dict or not projection or any(type(k) is not str or type(v) is not str for k, v in projection.items()):
        raise LiveContractError("D_E_cloudwatch_projection_invalid")
    resources = request.get("deployment", {}).get("resources", {})
    def unique_pairs(pairs):
        parsed = {}
        for key, value in pairs:
            if key in parsed: raise ValueError("duplicate key")
            parsed[key] = value
        return parsed
    try:
        roles = json.loads(resources["serviceMetricsRoles"], object_pairs_hook=unique_pairs,
            parse_constant=lambda _: (_ for _ in ()).throw(ValueError("nonfinite number")))
    except Exception:
        raise LiveContractError("D_E_service_metrics_roles_invalid") from None
    if type(roles) is not list or not roles or any(type(role) is not str for role in roles) or len(set(roles)) != len(roles):
        raise LiveContractError("D_E_service_metrics_roles_invalid")
    cluster_arn = resources.get("ecsClusterArn")
    cluster_match = re.fullmatch(r"arn:aws:ecs:[a-z0-9-]+:\d{12}:cluster/([A-Za-z0-9_-]+)", cluster_arn or "")
    table = resources.get("dynamodbMetricsTable")
    if not cluster_match or type(table) is not str or not table:
        raise LiveContractError("D_E_metric_resource_binding_missing")
    recipes = [row for row in request.get("recipes", []) if type(row) is dict and row.get("action") == telemetry_action and row.get("service") == "cloudwatch" and row.get("operation") == "GetMetricData"]
    if len(recipes) != 1:
        raise LiveContractError("D_E_requires_one_exact_cloudwatch_recipe")
    queries = recipes[0].get("parameters", {}).get("metricDataQueries")
    if type(queries) is not list or len(queries) != len(projection):
        raise LiveContractError("D_E_cloudwatch_query_projection_count_invalid")
    by_id = {row.get("Id"): row for row in queries if type(row) is dict}
    if set(by_id) != set(projection):
        raise LiveContractError("D_E_cloudwatch_query_ids_invalid")
    seen_roles: dict[str, set[str]] = {role: set() for role in roles}
    ddb_tables: dict[str, set[str]] = {"dynamodb_read_throttles": set(), "dynamodb_write_throttles": set()}
    periods = set()
    for query_id, logical in projection.items():
        row = by_id[query_id]
        stat = row.get("MetricStat") if type(row) is dict else None
        metric = stat.get("Metric") if type(stat) is dict else None
        dims = metric.get("Dimensions") if type(metric) is dict else None
        if (type(stat) is not dict or set(stat) != {"Metric", "Period", "Stat"} or type(metric) is not dict or
                set(metric) != {"Namespace", "MetricName", "Dimensions"} or type(dims) is not list or
                row.get("ReturnData") is not True):
            raise LiveContractError("D_E_cloudwatch_metric_stat_invalid")
        dimensions = {item.get("Name"): item.get("Value") for item in dims if type(item) is dict}
        if len(dimensions) != len(dims):
            raise LiveContractError("D_E_cloudwatch_dimensions_invalid")
        periods.add(stat.get("Period"))
        metric_name, namespace, statistic = metric.get("MetricName"), metric.get("Namespace"), stat.get("Stat")
        if logical in ("ecs_cpu_percent", "ecs_memory_percent"):
            expected_name = "CPUUtilization" if logical == "ecs_cpu_percent" else "MemoryUtilization"
            if namespace != "AWS/ECS" or metric_name != expected_name or statistic != "Average" or set(dimensions) != {"ClusterName", "ServiceName"} or dimensions["ClusterName"] != cluster_match.group(1):
                raise LiveContractError("D_E_cloudwatch_ecs_metric_identity_invalid")
            role = next((candidate for candidate in roles if resources.get(candidate + "ServiceName") == dimensions["ServiceName"]), None)
            if role is None: raise LiveContractError("D_E_cloudwatch_ecs_service_unbound")
            seen_roles[role].add(logical)
        elif logical in ("dynamodb_read_throttles", "dynamodb_write_throttles"):
            expected_name = "ReadThrottleEvents" if logical == "dynamodb_read_throttles" else "WriteThrottleEvents"
            if namespace != "AWS/DynamoDB" or metric_name != expected_name or statistic != "Sum" or dimensions != {"TableName": table}:
                raise LiveContractError("D_E_cloudwatch_dynamodb_metric_identity_invalid")
            ddb_tables[logical].add(table)
        else:
            raise LiveContractError("D_E_cloudwatch_metric_not_allowlisted")
    if any(pair != {"ecs_cpu_percent", "ecs_memory_percent"} for pair in seen_roles.values()):
        raise LiveContractError("D_E_cloudwatch_ecs_role_coverage_incomplete")
    if ddb_tables["dynamodb_read_throttles"] != {table} or ddb_tables["dynamodb_write_throttles"] != {table}:
        raise LiveContractError("D_E_cloudwatch_dynamodb_pair_incomplete")
    if len(periods) != 1 or type(next(iter(periods))) is not int or not 60 <= next(iter(periods)) <= 3600:
        raise LiveContractError("D_E_cloudwatch_periods_must_match")


def _semantic_document_identity(document: dict) -> str:
    run = document["run"]
    material = {key: document[key] for key in (
        "documentId", "index", "entityId", "sourceDataset", "documentType", "windowLabel",
        "windowStartYear", "windowEndYear", "topicId", "institutionId", "researcherId", "communityId")}
    material.update({"run": run, "sources": document["sources"], "templateVersion": document["templateVersion"],
        "chunkerVersion": document["chunkerVersion"], "chunkOrdinal": document["chunkOrdinal"],
        "sourceArtifacts": document["sourceArtifacts"], "licenseEvidence": sorted(document["licenseEvidence"])})
    return hashlib.sha256(_canonical(material)).hexdigest()


def _strict_json_object(raw: str | bytes, label: str) -> dict:
    def unique(pairs):
        result = {}
        for key, value in pairs:
            if key in result: raise LiveContractError(label + "_duplicate_json_key")
            result[key] = value
        return result
    try:
        text = raw.decode("utf-8") if isinstance(raw, bytes) else raw
        value = json.loads(text, object_pairs_hook=unique,
            parse_constant=lambda _: (_ for _ in ()).throw(LiveContractError(label + "_invalid_number")))
    except (UnicodeError, json.JSONDecodeError) as exc:
        raise LiveContractError(label + "_invalid_json") from exc
    if type(value) is not dict: raise LiveContractError(label + "_must_be_object")
    return value


def _validate_semantic_chunk(body: Any, request: dict, bindings: dict) -> dict:
    """Validate one producer-side SemanticChunkEnvelopeCodec payload."""
    from scripts.phase14.operations import ACCEPTED_EMBEDDING_MODEL_SHA256, ACCEPTED_EMBEDDING_SETTINGS_SHA256
    profile = _embedding_profile(bindings)
    if (profile["modelSha256"] != bindings.get("modelSha256") or
            profile["embeddingSettingsSha256"] != bindings.get("embeddingSettingsSha256")):
        raise LiveContractError("C_semantic_embedding_pins_not_accepted")
    if type(body) is not str or len(body.encode("utf-8")) > 64 * 1024:
        raise LiveContractError("C_semantic_envelope_byte_bound_invalid")
    envelope = _strict_json_object(body, "C_semantic_envelope")
    if set(envelope) != {"schema", "sourceId", "runId", "chunkId", "manifestSha256", "manifest", "infraGate"}:
        raise LiveContractError("C_semantic_envelope_keys_invalid")
    if envelope.get("schema") != "scholarchain.semantic-chunk.v1":
        raise LiveContractError("C_semantic_envelope_schema_invalid")
    resources = request["deployment"]["resources"]
    if (envelope.get("sourceId") != resources.get("applicationSourceId") or
            envelope.get("runId") != request["runId"] or request["runId"] != resources.get("applicationRunId")):
        raise LiveContractError("C_semantic_source_or_run_binding_invalid")
    _sha(envelope.get("manifestSha256"), "semantic_manifest_bytes")
    if type(envelope.get("manifest")) is not str:
        raise LiveContractError("C_semantic_manifest_must_be_utf8_string")
    manifest_bytes = envelope["manifest"].encode("utf-8")
    if len(manifest_bytes) > 48 * 1024 or hashlib.sha256(manifest_bytes).hexdigest() != envelope["manifestSha256"]:
        raise LiveContractError("C_semantic_manifest_bytes_hash_mismatch")
    if envelope.get("infraGate") != {"productionReady": True}:
        raise LiveContractError("C_semantic_production_gate_marker_invalid")
    manifest = _strict_json_object(manifest_bytes, "C_semantic_manifest")
    if set(manifest) != {"schemaVersion", "manifestId", "run", "documents", "model", "settings", "bounds", "manifestSha256"} or manifest.get("schemaVersion") != "scholarchain.semantic-manifest.v1":
        raise LiveContractError("C_semantic_manifest_schema_invalid")
    inner = manifest.get("manifestSha256"); _sha(inner, "semantic_manifest_inner")
    if hashlib.sha256(_canonical({key: value for key, value in manifest.items() if key != "manifestSha256"})).hexdigest() != inner:
        raise LiveContractError("C_semantic_inner_manifest_digest_mismatch")
    docs = manifest.get("documents")
    if type(docs) is not list or len(docs) != 1:
        raise LiveContractError("C_semantic_document_count_must_be_one")
    document = docs[0]
    doc_fields = {"index", "documentId", "entityId", "textBase64", "textHash", "sourceDataset", "documentType",
        "windowLabel", "windowStartYear", "windowEndYear", "topicId", "institutionId", "researcherId", "communityId",
        "run", "sources", "templateVersion", "chunkerVersion", "chunkOrdinal", "sourceArtifacts", "licenseEvidence"}
    if type(document) is not dict or set(document) != doc_fields:
        raise LiveContractError("C_semantic_document_keys_invalid")
    run_fields = {"runId", "sourceSnapshot", "policyVersion", "windowLabel", "windowStart", "windowEnd", "sourceHash",
        "identityResolutionHash", "policyHash", "codeHash", "buildHash"}
    run = manifest.get("run")
    if type(run) is not dict or set(run) != run_fields or document["run"] != run:
        raise LiveContractError("C_semantic_run_provenance_invalid")
    if run.get("runId") != envelope["runId"] or run.get("sourceSnapshot") not in request["dataset"]["snapshotIds"]:
        raise LiveContractError("C_semantic_manifest_run_or_snapshot_mismatch")
    if any(type(run.get(key)) is not str or not run[key] for key in ("runId", "sourceSnapshot", "policyVersion")):
        raise LiveContractError("C_semantic_run_provenance_invalid")
    for key in ("sourceHash", "identityResolutionHash", "policyHash", "codeHash", "buildHash"):
        _sha(run.get(key), "semantic_run_" + key)
    model = manifest.get("model")
    model_fields = {"provider", "modelId", "revision", "artifactSha256", "licenseId", "dimension"}
    if profile["artifactKind"] == "descriptor": model_fields.add("artifactKind")
    if type(model) is not dict or set(model) != model_fields:
        raise LiveContractError("C_semantic_model_identity_invalid")
    settings = manifest.get("settings")
    if type(settings) is not dict or set(settings) != {"normalization", "pooling", "inputLimitTokens", "chunkerVersion", "templateVersion", "settingsHash"}:
        raise LiveContractError("C_semantic_embedding_settings_invalid")
    if model.get("artifactSha256") != bindings["modelSha256"] or settings.get("settingsHash") != bindings["embeddingSettingsSha256"]:
        raise LiveContractError("C_semantic_model_or_settings_pin_mismatch")
    if (model != profile["model"] or settings != profile["settings"] or
            model.get("artifactSha256") != bindings["modelSha256"] or
            settings.get("settingsHash") != bindings["embeddingSettingsSha256"]):
        raise LiveContractError("C_semantic_embedding_identity_not_accepted")
    version_material = {key: model[key] for key in ("provider", "modelId", "revision", "artifactSha256", "licenseId", "dimension")}
    version_material.update({key: settings[key] for key in ("normalization", "pooling", "inputLimitTokens", "chunkerVersion", "templateVersion", "settingsHash")})
    if profile["artifactKind"] != "weights": version_material["artifactKind"] = profile["artifactKind"]
    version_sha256 = hashlib.sha256(_canonical(version_material)).hexdigest()
    if version_sha256 != profile["versionSha256"]:
        raise LiveContractError("C_semantic_embedding_version_mismatch")
    bounds = manifest.get("bounds")
    bound_fields = {"maxDocuments", "maxTextBytes", "maxBatchDocuments", "maxBatchBytes", "maxAttempts", "deadlineEpochMillis", "maxStageCalls", "perCallTimeoutMillis"}
    if type(bounds) is not dict or set(bounds) != bound_fields or bounds.get("maxDocuments") != 1 or bounds.get("maxBatchDocuments") != 1:
        raise LiveContractError("C_semantic_ingestion_bounds_invalid")
    if (type(bounds.get("maxTextBytes")) is not int or not 1 <= bounds["maxTextBytes"] <= 48 * 1024 or
        type(bounds.get("maxBatchBytes")) is not int or not 1 <= bounds["maxBatchBytes"] <= 48 * 1024 or
        type(bounds.get("maxAttempts")) is not int or not 1 <= bounds["maxAttempts"] <= 5 or
        type(bounds.get("maxStageCalls")) is not int or not 1 <= bounds["maxStageCalls"] <= 256 or
        type(bounds.get("perCallTimeoutMillis")) is not int or not 1 <= bounds["perCallTimeoutMillis"] <= 30000 or
            type(bounds.get("deadlineEpochMillis")) is not int or not int(time.time() * 1000) < bounds["deadlineEpochMillis"] <= int(time.time() * 1000) + 15 * 60 * 1000):
        raise LiveContractError("C_semantic_ingestion_bound_value_invalid")
    if type(document.get("textBase64")) is not str or type(document.get("textHash")) is not str:
        raise LiveContractError("C_semantic_document_text_invalid")
    try:
        text_bytes = base64.b64decode(document["textBase64"], validate=True)
        text_bytes.decode("utf-8")
    except (ValueError, UnicodeError):
        raise LiveContractError("C_semantic_document_text_encoding_invalid") from None
    if (base64.b64encode(text_bytes).decode("ascii") != document["textBase64"] or not text_bytes or
            len(text_bytes) > min(bounds["maxTextBytes"], bounds["maxBatchBytes"]) or
            hashlib.sha256(text_bytes).hexdigest() != document["textHash"]):
        raise LiveContractError("C_semantic_document_text_hash_mismatch")
    if any(type(document.get(key)) is not str or not document[key] for key in ("index", "documentId", "entityId", "sourceDataset", "documentType", "templateVersion", "chunkerVersion")):
        raise LiveContractError("C_semantic_document_identity_fields_invalid")
    if type(document.get("chunkOrdinal")) is not int or document["chunkOrdinal"] < 0:
        raise LiveContractError("C_semantic_document_chunk_ordinal_invalid")
    if type(document.get("sources")) is not list or type(document.get("sourceArtifacts")) is not list or type(document.get("licenseEvidence")) is not list:
        raise LiveContractError("C_semantic_document_source_evidence_invalid")
    for source in document["sources"]:
        if type(source) is not dict or set(source) != {"uri", "versionId", "sha256", "bytes"} or source.get("versionId") in (None, "null"):
            raise LiveContractError("C_semantic_source_reference_invalid")
        if type(source.get("uri")) is not str or not source["uri"] or type(source.get("bytes")) is not int or source["bytes"] < 0:
            raise LiveContractError("C_semantic_source_reference_invalid")
        _sha(source.get("sha256"), "semantic_source_reference")
    for artifact in document["sourceArtifacts"]:
        if type(artifact) is not dict or set(artifact) != {"path", "bytes", "sha256"} or type(artifact.get("path")) is not str or not artifact["path"] or type(artifact.get("bytes")) is not int or artifact["bytes"] < 0:
            raise LiveContractError("C_semantic_source_artifact_invalid")
        _sha(artifact.get("sha256"), "semantic_source_artifact")
    if (any(type(item) is not str or not item for item in document["licenseEvidence"]) or
            len(set(document["sourceArtifacts"][i]["path"] for i in range(len(document["sourceArtifacts"])))) != len(document["sourceArtifacts"])):
        raise LiveContractError("C_semantic_document_license_or_artifact_invalid")
    if document.get("windowStartYear") != run.get("windowStart") or document.get("windowEndYear") != run.get("windowEnd") or document.get("windowLabel") != run.get("windowLabel"):
        raise LiveContractError("C_semantic_document_window_provenance_mismatch")
    identity = _semantic_document_identity(document)
    if envelope.get("chunkId") != "chunk:" + identity:
        raise LiveContractError("C_semantic_chunk_identity_mismatch")
    return {"chunkId": envelope["chunkId"], "sourceId": envelope["sourceId"], "runId": envelope["runId"],
        "manifestSha256": envelope["manifestSha256"], "modelSha256": model["artifactSha256"],
        "embeddingSettingsSha256": settings["settingsHash"], "embeddingVersionSha256": version_sha256,
        "modelArtifactKind": profile["artifactKind"], "documentIdentitySha256": identity}


def _embedding_profile(bindings: dict) -> dict:
    """Resolve one closed C embedding profile; legacy omitted bindings mean historical weights only."""
    from scripts.phase14.operations import ACCEPTED_EMBEDDING_MODEL_SHA256, ACCEPTED_EMBEDDING_SETTINGS_SHA256
    profile_name = bindings.get("embeddingProfile")
    artifact_kind = bindings.get("modelArtifactKind")
    has_profile = "embeddingProfile" in bindings
    has_kind = "modelArtifactKind" in bindings
    if not has_profile and not has_kind:
        name = "local-minilm-v1"
    elif (has_profile and has_kind and type(profile_name) is str and type(artifact_kind) is str and
            profile_name in _EMBEDDING_PROFILES and artifact_kind == _EMBEDDING_PROFILES[profile_name]["artifactKind"]):
        name = profile_name
    else:
        raise LiveContractError("C_embedding_profile_binding_invalid")
    profile = _EMBEDDING_PROFILES[name]
    if name == "local-minilm-v1" and (profile["modelSha256"] != ACCEPTED_EMBEDDING_MODEL_SHA256 or
            profile["embeddingSettingsSha256"] != ACCEPTED_EMBEDDING_SETTINGS_SHA256):
        raise LiveContractError("C_legacy_embedding_profile_source_pin_mismatch")
    return profile


def _validate_job_run_matrix(experiment: dict, request: dict, bindings: dict, plan: dict) -> list[dict]:
    """Validate the approved one- or three-row Hadoop/Spark matrix before adapter construction."""
    from scripts.phase14.operations import GateError, _s3_uri, _validate_phase4_step, _validate_phase6_step
    fields = {"runId", "hadoopSubmitRecipeIndex", "sparkSubmitRecipeIndex", "outputBucket",
        "hadoopOutputPrefix", "sparkOutputPrefix", "snapshotId", "hadoopConfigUri", "hadoopConfigSha256",
        "hadoopConfigBytes", "sparkConfigUri", "sparkConfigSha256", "sparkBindingUri", "sparkBindingSha256",
        "executionId", "sourceCommit", "candidateSha256", "inputManifestSha256", "eventLogBucket", "eventLogPrefix"}
    rows = plan.get("jobRuns")
    recipes = request.get("recipes")
    if (type(rows) is not list or len(rows) not in (1, 3) or
            type(plan.get("repetitions")) is not int or len(rows) != plan["repetitions"] or
            type(recipes) is not list):
        raise LiveContractError("approved_one_or_three_job_run_rows_matching_repetitions_required")
    resource = request.get("deployment", {}).get("resources", {})
    for field in ("hadoopBundleUri", "sparkBundleUri"):
        try:
            _s3_uri(resource.get(field), "approved_" + field)
        except GateError as exc:
            raise LiveContractError("job_run_" + str(exc)) from None
    for field in ("hadoopBundleSha256", "sparkBundleSha256"):
        _sha(resource.get(field), "approved_" + field)
    run_ids, execution_ids, prefixes, used_indices = set(), set(), set(), set()
    ordered_submit = []
    for row in rows:
        _exact(row, fields, "job_run")
        for field in ("runId", "outputBucket", "hadoopOutputPrefix", "sparkOutputPrefix", "snapshotId",
                      "hadoopConfigUri", "sparkConfigUri", "sparkBindingUri", "executionId", "eventLogBucket", "eventLogPrefix"):
            if type(row[field]) is not str or not row[field]:
                raise LiveContractError("job_run_binding_value_invalid")
        for field in ("hadoopConfigSha256", "sparkConfigSha256", "sparkBindingSha256", "candidateSha256", "inputManifestSha256"):
            _sha(row[field], "job_run_" + field)
        if type(row["hadoopConfigBytes"]) is not int or not 1 <= row["hadoopConfigBytes"] <= 1_048_576:
            raise LiveContractError("hadoop_config_bytes_invalid")
        if row["runId"] in run_ids or row["executionId"] in execution_ids:
            raise LiveContractError("job_run_identity_not_unique")
        if row["snapshotId"] not in request.get("dataset", {}).get("snapshotIds", []):
            raise LiveContractError("job_run_snapshot_not_approved")
        if (row["sourceCommit"] != resource.get("applicationSourceRevision") or
                row["candidateSha256"] != resource.get("applicationCandidateContentSha256") or
                row["inputManifestSha256"] != request.get("dataset", {}).get("manifestSha256")):
            raise LiveContractError("job_run_source_or_input_mismatch")
        run_ids.add(row["runId"]); execution_ids.add(row["executionId"])
        for uri_field in ("hadoopConfigUri", "sparkConfigUri", "sparkBindingUri"):
            try:
                _s3_uri(row[uri_field], uri_field)
            except GateError as exc:
                raise LiveContractError("job_run_" + str(exc)) from None
        for bucket, prefix in ((row["outputBucket"], row["hadoopOutputPrefix"]),
                               (row["outputBucket"], row["sparkOutputPrefix"]),
                               (row["eventLogBucket"], row["eventLogPrefix"])):
            normalized = (bucket, prefix.strip("/"))
            if not normalized[1] or normalized in prefixes:
                raise LiveContractError("job_run_output_prefix_reused_or_empty")
            prefixes.add(normalized)
        for stage in ("hadoop", "spark"):
            index = row[stage + "SubmitRecipeIndex"]
            if type(index) is not int or not 0 <= index < len(recipes) or index in used_indices:
                raise LiveContractError("job_run_submit_recipe_index_invalid")
            recipe = recipes[index]
            if (recipe.get("action"), recipe.get("service"), recipe.get("operation"), recipe.get("maxCalls")) != (
                    "launch_emr", "emr", "AddJobFlowSteps", 1):
                raise LiveContractError("job_run_submit_recipe_not_exact")
            try:
                if stage == "hadoop":
                    _validate_phase4_step(recipe, row, resource)
                else:
                    _validate_phase6_step(recipe, row, resource)
            except GateError as exc:
                raise LiveContractError("job_run_native_cli_contract_" + str(exc)) from None
            used_indices.add(index); ordered_submit.append(index)
    if len(used_indices) != 2 * len(rows):
        raise LiveContractError("job_run_submit_recipes_not_distinct")
    # Bind each row and its exact Hadoop/Spark submit parameters, not reusable recipes.
    material = {"jobRuns": rows, "submitRecipes": [recipes[index]["parameters"] for index in ordered_submit]}
    digest = hashlib.sha256(_canonical(material)).hexdigest()
    if plan.get("jobConfigSha256") != digest or bindings.get("jobConfigSha256") != digest:
        raise LiveContractError("job_run_matrix_config_hash_mismatch")
    return rows


def _uses_paired_native_emr_telemetry(request: dict, plan: dict, actions: dict) -> bool:
    """Recognize only the complete, single-page A/B fleet+instance telemetry pair."""
    if (type(plan) is not dict or type(actions) is not dict or
            actions.get("telemetry") != "collect_metrics" or
            plan.get("nativeBatchMode", "required") != "required" or
            type(plan.get("nativeBatches")) is not list or
            len(plan["nativeBatches"]) != plan.get("repetitions") or
            "collect_metrics" not in request.get("actions", [])):
        return False
    cluster_id = request.get("deployment", {}).get("resources", {}).get("emrClusterId")
    if type(cluster_id) is not str or not cluster_id:
        return False
    telemetry = [row for row in request.get("recipes", []) if type(row) is dict and
        row.get("action") == "collect_metrics"]
    if len(telemetry) != 2:
        return False
    expected = {"ListInstanceFleets", "ListInstances"}
    if {row.get("operation") for row in telemetry} != expected:
        return False
    for row in telemetry:
        if (row.get("service") != "emr" or row.get("parameters") != {"clusterId": cluster_id} or
                row.get("allowPageToken") is not False or row.get("maxPages") != 1 or
                type(row.get("maxCalls")) is not int or row["maxCalls"] < 1):
            return False
    if any(type(row) is dict and row.get("action") == "collect_metrics" and
           row.get("service") == "cloudwatch" and row.get("operation") == "GetMetricData"
           for row in request.get("recipes", [])):
        return False
    return True


def _validate_native_batch_matrix(request: dict, plan: dict, rows: list[dict]) -> list[dict] | None:
    """Validate optional exact per-run native archive bindings before any calls."""
    specs = plan.get("nativeBatches")
    if specs is None:
        return None
    if type(specs) is not list or len(specs) != len(rows):
        raise LiveContractError("A_B_native_batch_matrix_invalid")
    recipes = request.get("recipes")
    top_fields = {"schema", "runId", "executionId", "sourceCommit", "candidateSha256",
        "inputManifestSha256", "selectedRecordCount", "roots", "directFiles", "bounds", "planPath", "planSha256"}
    root_fields = {"rootId", "bucket", "prefix", "pathPrefix", "maxObjects", "maxBytes", "maxPages",
        "pageSize", "maxSeconds", "listRecipeIndex", "getRecipeIndex"}
    for index, (spec, row) in enumerate(zip(specs, rows)):
        if type(spec) is not dict or set(spec) != top_fields or spec.get("schema") != "scholarchain.native-roots-collection.v1":
            raise LiveContractError("A_B_native_batch_spec_shape_invalid")
        for field in ("runId", "executionId", "sourceCommit", "candidateSha256", "inputManifestSha256"):
            if spec.get(field) != row.get(field):
                raise LiveContractError("A_B_native_batch_run_binding_mismatch")
        if type(spec.get("selectedRecordCount")) is not int or not 1 <= spec["selectedRecordCount"] <= 50_000:
            raise LiveContractError("A_B_native_batch_selected_count_invalid")
        if type(spec.get("roots")) is not list or not 4 <= len(spec["roots"]) <= 8:
            raise LiveContractError("A_B_native_batch_roots_invalid")
        roots = {}; paths = set()
        root_object_budget = root_byte_budget = root_page_budget = 0
        for root in spec["roots"]:
            if type(root) is not dict or set(root) != root_fields:
                raise LiveContractError("A_B_native_batch_root_shape_invalid")
            rid, role, bucket, prefix = (root.get("rootId"), root.get("pathPrefix"), root.get("bucket"), root.get("prefix"))
            if type(rid) is not str or rid in roots or type(role) is not str or role not in {"source", "hadoop", "spark", "steps"} or role in paths:
                raise LiveContractError("A_B_native_batch_root_identity_invalid")
            if type(bucket) is not str or type(prefix) is not str or not prefix.endswith("/") or ".." in prefix.split("/"):
                raise LiveContractError("A_B_native_batch_root_prefix_invalid")
            root_caps = ("maxObjects", "maxBytes", "maxPages", "pageSize", "maxSeconds")
            if any(type(root.get(k)) is not int or root[k] <= 0 for k in root_caps):
                raise LiveContractError("A_B_native_batch_root_bounds_invalid")
            if (root["maxObjects"] > 50_000 or root["maxBytes"] > 2_147_483_648 or root["maxPages"] > 2_000 or
                    root["pageSize"] > 1_000 or root["maxSeconds"] > 1_800 or
                    root["pageSize"] * root["maxPages"] < root["maxObjects"]):
                raise LiveContractError("A_B_native_batch_root_bounds_exceed_protocol")
            root_object_budget += root["maxObjects"]; root_byte_budget += root["maxBytes"]; root_page_budget += root["maxPages"]
            for key, operation in (("listRecipeIndex", "ListObjectVersions"), ("getRecipeIndex", "GetObject")):
                recipe_index = root.get(key)
                if type(recipe_index) is not int or not 0 <= recipe_index < len(recipes):
                    raise LiveContractError("A_B_native_batch_recipe_index_invalid")
                recipe = recipes[recipe_index]
                expected_key = "$nativeBatch:" + rid if operation == "GetObject" else None
                if (recipe.get("action"), recipe.get("service"), recipe.get("operation")) != ("collect_emr", "s3", operation):
                    raise LiveContractError("A_B_native_batch_recipe_not_approved")
                parameters = recipe.get("parameters")
                if type(parameters) is not dict or parameters.get("bucket") != bucket:
                    raise LiveContractError("A_B_native_batch_recipe_bucket_mismatch")
                if operation == "ListObjectVersions":
                    if parameters.get("prefix") != prefix or parameters.get("maxKeys") != root["pageSize"]:
                        raise LiveContractError("A_B_native_batch_list_prefix_mismatch")
                    if (recipe.get("allowPageToken") is not True or recipe.get("maxPages", 0) < root["maxPages"] or
                            recipe.get("maxCalls", 0) < root["maxPages"]):
                        raise LiveContractError("A_B_native_batch_list_recipe_caps_insufficient")
                if operation == "GetObject":
                    if parameters.get("key") != expected_key or recipe.get("maxCalls", 0) < root["maxObjects"]:
                        raise LiveContractError("A_B_native_batch_get_marker_or_cap_mismatch")
            roots[rid] = root; paths.add(role)
        if paths != {"source", "hadoop", "spark", "steps"}:
            raise LiveContractError("A_B_native_batch_root_roles_incomplete")
        for role, expected_bucket, expected_prefix in (
                ("hadoop", row["outputBucket"], row["hadoopOutputPrefix"].rstrip("/") + "/"),
                ("spark", row["outputBucket"], row["sparkOutputPrefix"].rstrip("/") + "/")):
            root = next(item for item in roots.values() if item["pathPrefix"] == role)
            if root["bucket"] != expected_bucket or root["prefix"] != expected_prefix:
                raise LiveContractError("A_B_native_batch_output_root_not_run_bound")
        bounds = spec.get("bounds")
        if type(bounds) is not dict or set(bounds) != {"maxObjects", "maxBytes", "maxPages", "maxSeconds", "pageSize"}:
            raise LiveContractError("A_B_native_batch_bounds_invalid")
        approved = request.get("bounds", {})
        if (any(type(bounds.get(k)) is not int or bounds[k] <= 0 for k in bounds) or
                bounds["maxObjects"] > min(50_000, approved.get("maxRows", 50_000)) or
                bounds["maxBytes"] > min(MAX_EXPERIMENT_BYTES * 2048, approved.get("maxBytes", MAX_EXPERIMENT_BYTES * 2048)) or
                bounds["maxPages"] > approved.get("maxPages", bounds["maxPages"]) or
                bounds["maxSeconds"] > approved.get("timeoutSeconds", bounds["maxSeconds"])):
            raise LiveContractError("A_B_native_batch_bounds_exceed_approval")
        if (root_object_budget > bounds["maxObjects"] or root_byte_budget > bounds["maxBytes"] or
                root_page_budget > bounds["maxPages"]):
            raise LiveContractError("A_B_native_batch_root_budget_sum_exceeds_total")
        if type(spec.get("directFiles")) is not list or len(spec["directFiles"]) != 3:
            raise LiveContractError("A_B_native_batch_source_refs_invalid")
        direct_paths = set()
        for ref in spec["directFiles"]:
            if type(ref) is not dict or set(ref) != {"rootId", "path", "key", "versionId", "bytes", "sha256"}:
                raise LiveContractError("A_B_native_batch_source_ref_shape_invalid")
            root = roots.get(ref.get("rootId"))
            if (root is None or root["pathPrefix"] != "source" or type(ref.get("path")) is not str or
                    ref["path"] not in {"hadoop/input-manifest", "configs/hadoop.conf", "configs/spark.json"} or
                    ref["path"] in direct_paths or type(ref.get("key")) is not str or
                    "\\" in ref["key"] or ".." in ref["key"].split("/") or not ref["key"].startswith(root["prefix"]) or
                    type(ref.get("versionId")) is not str or not ref["versionId"] or len(ref["versionId"]) > 1024 or
                    type(ref.get("bytes")) is not int or not 0 < ref["bytes"] <= 1_048_576):
                raise LiveContractError("A_B_native_batch_source_ref_invalid")
            _sha(ref.get("sha256"), "native_batch_source_ref")
            direct_paths.add(ref["path"])
        if direct_paths != {"hadoop/input-manifest", "configs/hadoop.conf", "configs/spark.json"}:
            raise LiveContractError("A_B_native_batch_source_refs_incomplete")
        if type(spec.get("planPath")) is not str or not spec["planPath"]:
            raise LiveContractError("A_B_native_batch_plan_path_invalid")
        _sha(spec.get("planSha256"), "native_batch_plan")
        plan_path = Path(spec["planPath"])
        if plan_path.is_symlink() or not plan_path.is_file() or plan_path.stat().st_size > 1_048_576:
            raise LiveContractError("A_B_native_batch_plan_file_invalid")
        try:
            plan_bytes = plan_path.read_bytes()
            plan_doc = json.loads(plan_bytes.decode("utf-8"))
        except (OSError, UnicodeError, json.JSONDecodeError):
            raise LiveContractError("A_B_native_batch_plan_file_invalid") from None
        source_doc = plan_doc.get("source") if type(plan_doc) is dict and type(plan_doc.get("source")) is dict else {}
        config_hashes = plan_doc.get("stageConfigSha256") if type(plan_doc) is dict and type(plan_doc.get("stageConfigSha256")) is dict else {}
        ref_hashes = {ref["path"]: ref["sha256"] for ref in spec["directFiles"]}
        if (hashlib.sha256(plan_bytes).hexdigest() != spec["planSha256"] or
                plan_doc.get("schema") != "scholarchain.native-batch-plan.v1" or
                plan_doc.get("runId") != row["runId"] or plan_doc.get("executionId") != row["executionId"] or
                source_doc.get("commit") != row["sourceCommit"] or source_doc.get("candidateSha256") != row["candidateSha256"] or
                plan_doc.get("inputRawManifestSha256") != row["inputManifestSha256"] or
                plan_doc.get("selectedRecordCount") != spec["selectedRecordCount"] or
                ref_hashes.get("hadoop/input-manifest") != row["inputManifestSha256"] or
                ref_hashes.get("configs/hadoop.conf") != row["hadoopConfigSha256"] or
                ref_hashes.get("configs/spark.json") != row["sparkConfigSha256"] or
                config_hashes.get("hadoop") != row["hadoopConfigSha256"] or
                config_hashes.get("spark") != row["sparkConfigSha256"]):
            raise LiveContractError("A_B_native_batch_plan_or_input_binding_mismatch")
    return specs


_PHASE6_RECEIPT_AUTHORITY_FIELDS = {"host", "app", "runId", "clusterId", "planSha256", "operation"}


def _expected_phase6_receipt_authority(request: dict, row: dict) -> dict:
    """Derive the selector authority from validated outer request and Spark argv.

    The Phase12 native plan hash is a separate binding and is intentionally not
    used here. The outer Phase6 bootstrap argv ties the six selector authority
    values back to this request and row before they are compared with a receipt.
    """
    deployment = request.get("deployment")
    resources = deployment.get("resources") if type(deployment) is dict else None
    if type(resources) is not dict or type(request.get("source")) is not dict:
        raise LiveContractError("phase6_receipt_outer_authority_context_invalid")
    recipes = request.get("recipes")
    index = row.get("sparkSubmitRecipeIndex")
    if type(recipes) is not list or type(index) is not int or not 0 <= index < len(recipes):
        raise LiveContractError("phase6_receipt_outer_authority_recipe_invalid")
    try:
        recipe = recipes[index]
        step = recipe["parameters"]["steps"][0]["HadoopJarStep"]
        args = step["Args"]
        if (step.get("Jar") != "command-runner.jar" or type(args) is not list or len(args) != 5 or
                args[:2] != ["python3", "-c"] or args[3] != "--binding-json"):
            raise ValueError
        outer = json.loads(args[4])
    except (KeyError, IndexError, TypeError, ValueError, json.JSONDecodeError):
        raise LiveContractError("phase6_receipt_outer_authority_binding_invalid") from None
    if type(outer) is not dict:
        raise LiveContractError("phase6_receipt_outer_authority_binding_invalid")
    expected = {
        "host": request["source"].get("commit"),
        "app": resources.get("applicationSourceRevision"),
        "runId": row.get("runId"),
        "clusterId": resources.get("emrClusterId"),
        "planSha256": deployment.get("planSha256"),
        "operation": request.get("runId"),
    }
    outer_projection = {
        "host": outer.get("sourceCommit"),
        "app": outer.get("applicationSourceCommit"),
        "runId": outer.get("runId"),
        "clusterId": outer.get("clusterId"),
        "planSha256": outer.get("planSha256"),
        "operation": outer.get("operationId"),
    }
    if (any(type(value) is not str or not value for value in expected.values()) or
            outer_projection != expected or row.get("sourceCommit") != expected["app"] or
            row.get("candidateSha256") != resources.get("applicationCandidateContentSha256")):
        raise LiveContractError("phase6_receipt_outer_authority_binding_mismatch")
    return expected


def _validated_derived_inputs(derived_inputs: Any, row: dict, *, plan_path: str,
                              expected_authority: dict) -> tuple[dict, bytes, dict]:
    """Validate the operations-owned receipt projection and derive a local Phase 12 plan.

    The approved plan and template refs remain immutable inputs. This helper creates
    a distinct local provenance plan whose only changed field is the Spark config
    digest, bound to the actual config bytes in the already verified receipt.
    It does not create an S3 version or alter the Terraform authorization plan.
    """
    def reject(code: str) -> None:
        raise LiveContractError(code)

    if (type(expected_authority) is not dict or set(expected_authority) != _PHASE6_RECEIPT_AUTHORITY_FIELDS or
            any(type(value) is not str or not value for value in expected_authority.values())):
        reject("A_B_phase6_validated_expected_authority_invalid")
    if type(derived_inputs) is not dict or set(derived_inputs) != {
            "schema", "receiptObject", "receiptRawUtf8"} or derived_inputs.get("schema") != \
            "scholarchain.phase6-validated-derived-inputs.v1":
        reject("A_B_phase6_validated_derived_inputs_shape_invalid")
    ref = derived_inputs.get("receiptObject")
    raw_text = derived_inputs.get("receiptRawUtf8")
    if (type(ref) is not dict or set(ref) != {"bucket", "key", "versionId", "sha256", "bytes"} or
            type(raw_text) is not str or type(ref.get("bucket")) is not str or
            type(ref.get("key")) is not str or type(ref.get("versionId")) is not str or not ref["versionId"] or
            type(ref.get("bytes")) is not int or ref["bytes"] <= 0):
        reject("A_B_phase6_validated_derived_receipt_ref_invalid")
    raw = raw_text.encode("utf-8")
    _sha(ref.get("sha256"), "phase6_derivation_receipt")
    export_prefix = row["sparkOutputPrefix"].rsplit("/output", 1)[0]
    if (ref["bucket"] != row["outputBucket"] or
            ref["key"] != export_prefix + "/input/phase6-derivation.json" or
            len(raw) > 1_048_576 or len(raw) != ref["bytes"] or hashlib.sha256(raw).hexdigest() != ref["sha256"]):
        reject("A_B_phase6_validated_derived_receipt_binding_mismatch")
    try:
        receipt = json.loads(raw_text)
    except (UnicodeError, json.JSONDecodeError):
        reject("A_B_phase6_validated_derived_receipt_invalid")
    receipt_keys = {"schema", "authority", "templateConfig", "templateExecutionBinding", "selectorSourceSha256",
        "selectionPolicySha256", "selectedPair", "phase4Outputs", "actualConfig", "actualExecutionBinding", "jsonPathDiff"}
    if type(receipt) is not dict or set(receipt) != receipt_keys or receipt.get("schema") != \
            "scholarchain.phase6-derived-inputs.v1":
        reject("A_B_phase6_validated_derived_receipt_schema_invalid")

    def raw_document(name: str, template: bool) -> tuple[dict, dict | None]:
        item = receipt.get(name)
        wanted = {"rawUtf8", "sha256", "bytes", "uri", "versionId"} if template else {"rawUtf8", "sha256", "bytes"}
        if type(item) is not dict or set(item) != wanted or type(item.get("rawUtf8")) is not str:
            reject("A_B_phase6_validated_derived_document_shape_invalid")
        doc_raw = item["rawUtf8"].encode("utf-8")
        _sha(item.get("sha256"), "phase6_derived_document")
        if (len(doc_raw) > 1_048_576 or type(item.get("bytes")) is not int or
                item["bytes"] != len(doc_raw) or hashlib.sha256(doc_raw).hexdigest() != item["sha256"]):
            reject("A_B_phase6_validated_derived_document_hash_invalid")
        try:
            doc = json.loads(item["rawUtf8"])
        except (UnicodeError, json.JSONDecodeError):
            reject("A_B_phase6_validated_derived_document_json_invalid")
        if type(doc) is not dict:
            reject("A_B_phase6_validated_derived_document_not_object")
        if template and (type(item.get("uri")) is not str or type(item.get("versionId")) is not str or not item["versionId"]):
            reject("A_B_phase6_template_document_ref_invalid")
        if not template and json.dumps(doc, sort_keys=True, separators=(",", ":"), ensure_ascii=True) != item["rawUtf8"]:
            reject("A_B_phase6_actual_document_not_canonical")
        return (item, doc)

    template_config_item, template_config = raw_document("templateConfig", True)
    template_binding_item, template_binding = raw_document("templateExecutionBinding", True)
    actual_config_item, actual_config = raw_document("actualConfig", False)
    actual_binding_item, actual_binding = raw_document("actualExecutionBinding", False)
    if ((template_config_item["uri"], template_config_item["sha256"]) != (row["sparkConfigUri"], row["sparkConfigSha256"]) or
            (template_binding_item["uri"], template_binding_item["sha256"]) != (row["sparkBindingUri"], row["sparkBindingSha256"])):
        reject("A_B_phase6_template_document_not_job_row_bound")

    def diff_paths(before: Any, after: Any, path: str = "") -> list[str]:
        if type(before) is not type(after):
            return [path or "/"]
        if type(before) is dict:
            result = []
            for key in sorted(set(before) | set(after)):
                child = (path + "/" + str(key).replace("~", "~0").replace("/", "~1"))
                if key not in before or key not in after:
                    result.append(child)
                else:
                    result.extend(diff_paths(before[key], after[key], child))
            return result
        if type(before) is list:
            return [] if before == after else [path or "/"]
        return [] if before == after else [path or "/"]

    if (diff_paths(template_config, actual_config) != ["/selectedQueries"] or
            diff_paths(template_binding, actual_binding) != ["/configSha256"] or
            receipt.get("jsonPathDiff") != {"config": ["/selectedQueries"], "executionBinding": ["/configSha256"]} or
            actual_binding.get("configSha256") != actual_config_item["sha256"]):
        reject("A_B_phase6_derived_document_diff_not_allowlisted")
    selected_pair = receipt.get("selectedPair")
    if (type(selected_pair) is not dict or type(selected_pair.get("source")) is not str or
            type(selected_pair.get("target")) is not str or
            actual_config.get("selectedQueries") != [{"source": selected_pair["source"], "target": selected_pair["target"]}]):
        reject("A_B_phase6_derived_selected_pair_mismatch")
    authority = receipt.get("authority")
    if type(authority) is not dict or set(authority) != _PHASE6_RECEIPT_AUTHORITY_FIELDS or authority != expected_authority:
        reject("A_B_phase6_derived_receipt_authority_outer_binding_mismatch")
    native_binding_identity = {
        "sourceCommit": row["sourceCommit"], "candidateSha256": row["candidateSha256"],
        "inputManifestSha256": row["inputManifestSha256"], "runId": row["runId"],
        "executionId": row["executionId"],
    }
    if any(actual_binding.get(key) != value for key, value in native_binding_identity.items()):
        reject("A_B_phase6_derived_actual_native_binding_identity_mismatch")

    try:
        frozen = Path(plan_path)
        if frozen.is_symlink() or not frozen.is_file() or frozen.stat().st_size > 1_048_576:
            reject("A_B_native_batch_plan_file_invalid")
        template_plan_bytes = frozen.read_bytes()
        template_plan = json.loads(template_plan_bytes.decode("utf-8"))
    except (OSError, UnicodeError, json.JSONDecodeError):
        reject("A_B_native_batch_plan_file_invalid")
    if type(template_plan) is not dict or type(template_plan.get("stageConfigSha256")) is not dict:
        reject("A_B_native_batch_plan_schema_invalid")
    actual_plan = copy.deepcopy(template_plan)
    actual_plan["stageConfigSha256"]["spark"] = actual_config_item["sha256"]
    capsule_bytes = json.dumps({"schema": "scholarchain.native-config-capsule.v1",
        "stageConfigSha256": actual_plan["stageConfigSha256"]}, sort_keys=True).encode("utf-8")
    actual_plan["configGlobalSha256"] = hashlib.sha256(capsule_bytes).hexdigest()
    derived_bytes = json.dumps(actual_plan, sort_keys=True, separators=(",", ":"), ensure_ascii=True).encode("utf-8")
    if len(derived_bytes) > 1_048_576:
        reject("A_B_phase6_derived_native_plan_oversized")
    provenance = {"schema": "scholarchain.phase15-derived-native-plan.v1",
        "templatePlanSha256": hashlib.sha256(template_plan_bytes).hexdigest(),
        "templatePlanBytes": len(template_plan_bytes), "derivedPlanSha256": hashlib.sha256(derived_bytes).hexdigest(),
        "derivedPlanBytes": len(derived_bytes), "actualConfigSha256": actual_config_item["sha256"],
        "actualBindingSha256": actual_binding_item["sha256"], "receiptObject": copy.deepcopy(ref),
        "allowedDiff": {"stageConfigSha256.spark": actual_config_item["sha256"],
            "configGlobalSha256": actual_plan["configGlobalSha256"]}}
    return actual_plan, derived_bytes, provenance


_METRIC_UNITS = {
    "input_records": "count", "output_records": "count", "map_tasks": "count", "reduce_tasks": "count",
    "spark_tasks": "count", "shuffle_bytes": "bytes", "failures": "count", "requested_capacity": "count",
    "desired_capacity": "count", "provisioned_capacity": "count", "running_capacity": "count", "released_capacity": "count",
    "sqs_visible": "count", "sqs_inflight": "count", "sqs_delayed": "count", "embedding_desired": "count", "embedding_running": "count",
    "embedding_active": "count", "embedding_completed": "count", "embedding_retries": "count", "embedding_idempotent_skips": "count",
    "embedding_dlq": "count", "ecs_desired_tasks": "count",
    "ecs_running_tasks": "count", "ecs_cpu_percent": "percent", "ecs_memory_percent": "percent", "neptune_latency_ms": "milliseconds",
    "dynamodb_read_throttles": "count", "dynamodb_write_throttles": "count", "dynamodb_throttles": "count", "vector_latency_ms": "milliseconds", "llm_latency_ms": "milliseconds",
    "logical_operations": "count", "physical_attempts": "count", "dead_letter_count": "count", "failure_poison_counter_total": "count", "worker_poison_receive_delta": "count",
}


def _integer(value: Any, low: int, high: int, name: str) -> int:
    if type(value) is not int or not low <= value <= high:
        raise LiveContractError(f"{name}_bound_invalid")
    return value


def _read_json(path: str | Path, limit: int = MAX_EXPERIMENT_BYTES) -> tuple[dict, bytes]:
    # Reuse the shared guarded parser so sensitive lexical paths and every
    # reparse ancestor are rejected before the file is opened.
    from scripts.phase14.operations import GateError, _json_file
    try:
        value, raw = _json_file(path)
    except GateError as exc:
        raise LiveContractError("request_" + str(exc)) from None
    except (OSError, UnicodeError, json.JSONDecodeError) as exc:
        raise LiveContractError("request_unreadable_or_invalid_json") from exc
    if len(raw) > limit:
        raise LiveContractError("request_byte_limit")
    return value, raw


def _query_set(queries: Any, expected_hash: str) -> list[dict]:
    if type(queries) is not list or not 1 <= len(queries) <= MAX_QUERY_COUNT:
        raise LiveContractError("query_set_count_invalid")
    seen = set()
    total = 0
    copied = []
    for index, row in enumerate(queries):
        _exact(row, {"queryId", "request"}, f"query_{index}")
        if type(row["queryId"]) is not str or not re.fullmatch(r"[A-Za-z0-9._:-]{1,128}", row["queryId"]) or row["queryId"] in seen:
            raise LiveContractError("query_id_invalid_or_duplicate")
        payload = row["request"]
        _exact(payload, {"question", "constraints", "analysis", "retrieval", "output", "mode"}, f"query_request_{index}")
        if type(payload["question"]) is not str or not payload["question"].strip() or len(payload["question"].encode("utf-8")) > MAX_QUERY_BYTES:
            raise LiveContractError("query_text_invalid_or_too_large")
        if payload["mode"] != "asynchronous": raise LiveContractError("live_query_must_use_approved_async_mode")
        _exact(payload["constraints"], {"yearFrom", "yearTo", "topics", "institutions", "venues"}, "query_constraints")
        _exact(payload["analysis"], {"rankingMetric", "includeTeamSize", "includeBridgeMetrics", "includeCommunities", "includePaths"}, "query_analysis")
        _exact(payload["retrieval"], {"graphLimit", "vectorLimit", "maxPathDepth"}, "query_retrieval")
        _exact(payload["output"], {"includeEvidence", "includeScores", "includeUncertainty"}, "query_output")
        if payload["output"].get("includeScores") is not False or payload["output"].get("includeEvidence") is not True:
            raise LiveContractError("query_output_not_accepted")
        for key in ("graphLimit", "vectorLimit"):
            _integer(payload["retrieval"][key], 1, 100, key)
        _integer(payload["retrieval"]["maxPathDepth"], 1, 32, "maxPathDepth")
        seen.add(row["queryId"])
        total += len(_canonical(payload))
        copied.append({"queryId": row["queryId"], "request": payload})
    if total > 4_000_000 or hashlib.sha256(_canonical(copied)).hexdigest() != expected_hash:
        raise LiveContractError("query_set_hash_or_size_mismatch")
    return copied


def _validate_f_native_telemetry(plan: dict, actions: dict, request: dict) -> None:
    """F telemetry is native queue state plus runner-counted HTTP events, never arbitrary CW relabeling."""
    if plan.get("metricProjection") != {}:
        raise LiveContractError("F_cloudwatch_relabeling_not_accepted_use_native_queue_and_http_observations")
    if actions.get("pollDlq") != "read_dlq" or actions.get("telemetry") != "collect_service_metrics":
        raise LiveContractError("F_telemetry_must_use_native_worker_counter_and_dlq_receive")
    if "collect_service_metrics" not in request.get("actions", []):
        raise LiveContractError("F_native_worker_counter_action_missing")
    resources = request.get("deployment", {}).get("resources", {})
    try: roles = json.loads(resources.get("serviceMetricsRoles", "[]"))
    except (TypeError, json.JSONDecodeError): roles = []
    if type(roles) is not list or "worker" not in roles or type(resources.get("workerServiceDiscoveryArn")) is not str:
        raise LiveContractError("F_worker_native_counter_discovery_binding_missing")
    recipes = request.get("recipes", [])
    resources = request.get("deployment", {}).get("resources", {})
    expected_attrs = {"QueueArn", "FifoQueue", "RedrivePolicy", "ApproximateNumberOfMessages",
        "ApproximateNumberOfMessagesNotVisible", "ApproximateNumberOfMessagesDelayed"}
    for queue_key in ("failureQueueUrl", "failureDlqQueueUrl"):
        target = resources.get(queue_key)
        matches = [row for row in recipes if type(row) is dict and row.get("action") == "read_dlq" and
            row.get("service") == "sqs" and row.get("operation") == "GetQueueAttributes" and
            row.get("parameters", {}).get("queueUrl") == target and
            set(row.get("parameters", {}).get("attributeNames", [])) == expected_attrs]
        if type(target) is not str or len(matches) != 1:
            raise LiveContractError("F_exact_native_source_and_dlq_queue_attribute_recipes_required")
    receive_index = plan.get("dlqReceiveRecipeIndex")
    if type(receive_index) is not int or not 0 <= receive_index < len(recipes):
        raise LiveContractError("F_dlq_receive_recipe_index_invalid")
    receive = recipes[receive_index]
    if (type(receive) is not dict or receive.get("action") != "read_dlq" or receive.get("service") != "sqs" or
        receive.get("operation") != "ReceiveMessage" or
        receive.get("parameters", {}).get("queueUrl") != resources.get("failureDlqQueueUrl") or
        receive.get("parameters", {}).get("visibilityTimeout") != 0 or
        receive.get("parameters", {}).get("waitTimeSeconds") != 0):
        raise LiveContractError("F_dlq_receive_recipe_binding_invalid")
    if any(type(recipe) is dict and recipe.get("service") == "cloudwatch" and recipe.get("operation") == "GetMetricData"
           for recipe in recipes):
        raise LiveContractError("F_cloudwatch_projection_not_accepted_use_native_worker_poison_counter")


def validate_experiment(experiment: Any, request: dict) -> dict:
    """Validate the owner's closed Phase 15 payload against the enclosing approval."""
    if "export" not in request.get("actions", []):
        raise LiveContractError("phase15_export_action_required")
    required_artifacts = request.get("evidence", {}).get("requiredArtifacts", [])
    if type(required_artifacts) is not list or set(required_artifacts) != {"cost-inputs.json", "interruption.json", "phase15-live-raw.json"} or len(required_artifacts) != 3:
        raise LiveContractError("phase15_export_artifacts_must_be_exact")
    _exact(experiment, {"schema", "experimentId", "bindings", "plan", "actions", "queries"}, "experiment")
    if experiment["schema"] != EXPERIMENT_SCHEMA:
        raise LiveContractError("experiment_schema_invalid")
    experiment_id = experiment["experimentId"]
    if type(experiment_id) is not str or experiment_id not in {f"phase15-{x}" for x in PHASE_IDS}:
        raise LiveContractError("experiment_id_invalid")
    phase = experiment_id[-1]
    bindings = experiment["bindings"]
    if type(bindings) is not dict or any(not isinstance(k, str) for k in bindings):
        raise LiveContractError("bindings_invalid")
    if phase not in ("C", "D", "E") and ("embeddingProfile" in bindings or "modelArtifactKind" in bindings):
        raise LiveContractError("embedding_profile_binding_phase_invalid")
    # Every input identity is content-addressed; pending placeholders are never accepted.
    for name, digest in bindings.items():
        if not re.fullmatch(r"[A-Za-z][A-Za-z0-9]{0,63}", name):
            raise LiveContractError("binding_name_invalid")
        if name == "embeddingProfile":
            if type(digest) is not str or digest not in _EMBEDDING_PROFILES: raise LiveContractError("C_embedding_profile_binding_invalid")
        elif name == "modelArtifactKind":
            if type(digest) is not str or digest not in {"weights", "descriptor"}: raise LiveContractError("C_embedding_profile_binding_invalid")
        else:
            _sha(digest, f"binding_{name}")
    required_bindings = {
        "A": {"datasetSnapshotSha256", "jobConfigSha256"},
        "B": {"datasetSnapshotSha256", "jobConfigSha256", "largerInputSha256", "scalingPolicySha256"},
        "C": {"datasetSnapshotSha256", "chunkSetSha256", "workerPolicySha256", "modelSha256", "embeddingSettingsSha256"},
        "D": {"datasetSnapshotSha256", "modelSha256", "promptSha256", "retrievalSha256", "identityPolicySha256", "cacheProtocolSha256"},
        "E": {"datasetSnapshotSha256", "modelSha256", "promptSha256", "retrievalSha256", "identityPolicySha256", "cacheProtocolSha256"},
        "F": {"datasetSnapshotSha256", "identityPolicySha256"},
    }[phase]
    if not required_bindings.issubset(bindings):
        raise LiveContractError("required_input_binding_missing")
    if phase in ("C", "D", "E"):
        has_profile_fields = "embeddingProfile" in bindings or "modelArtifactKind" in bindings
        profile = _embedding_profile(bindings) if phase == "C" or has_profile_fields else None
        native_profile = _EMBEDDING_PROFILES["bedrock-titan-v2-512"]
        if phase in ("D", "E") and profile is None and (
                bindings.get("modelSha256") == native_profile["modelSha256"] or
                bindings.get("embeddingSettingsSha256") == native_profile["embeddingSettingsSha256"]):
            raise LiveContractError("CDE_embedding_profile_binding_required")
        if profile is not None and (bindings["modelSha256"] != profile["modelSha256"] or
                bindings.get("embeddingSettingsSha256") != profile["embeddingSettingsSha256"]):
            raise LiveContractError("CDE_embedding_profile_pins_not_accepted")
    if bindings["datasetSnapshotSha256"] != request.get("dataset", {}).get("manifestSha256"):
        raise LiveContractError("dataset_snapshot_binding_mismatch")
    plan = experiment["plan"]
    actions = experiment["actions"]
    if type(actions) is not dict or any(type(k) is not str or type(v) is not str for k, v in actions.items()):
        raise LiveContractError("action_binding_invalid")
    recipe_actions = {r["action"] for r in request.get("recipes", []) if type(r) is dict and type(r.get("action")) is str}
    virtual_actions = {"collect_service_metrics"} if "collect_service_metrics" in request.get("actions", []) else set()
    if set(actions.values()) - recipe_actions - virtual_actions:
        raise LiveContractError("phase15_recipe_not_in_approved_request")
    approved = request["bounds"]
    if phase in ("A", "B"):
        expected = {"repetitions", "warmupSeconds", "measurementSeconds", "concurrency", "maxLogicalOperations", "jobConfigSha256", "minimumCapacity", "metricProjection", "jobRuns"}
        if phase == "B": expected |= {"largerInputSha256", "scalingPolicySha256"}
        plan_shapes = (expected, expected | {"nativeBatches"}, expected | {"nativeBatchMode"},
            expected | {"nativeBatches", "nativeBatchMode"})
        if set(plan) not in plan_shapes:
            raise LiveContractError("batch_plan_keys_invalid")
        if plan.get("nativeBatchMode", "required") not in ("required", "legacy-diagnostic"):
            raise LiveContractError("A_B_native_batch_mode_invalid")
        if plan.get("nativeBatchMode") == "legacy-diagnostic" and "nativeBatches" in plan:
            raise LiveContractError("A_B_legacy_diagnostic_cannot_claim_native_batch_receipts")
        if (type(plan["repetitions"]) is not int or plan["repetitions"] not in (1, 3) or
                plan["warmupSeconds"] != 0 or plan["measurementSeconds"] != 60 or plan["concurrency"] != 1):
            raise LiveContractError("A_B_protocol_not_accepted")
        if (type(plan["maxLogicalOperations"]) is not int or
                plan["maxLogicalOperations"] != plan["repetitions"]):
            raise LiveContractError("A_B_logical_jobs_must_match_approved_repetitions")
        _sha(plan["jobConfigSha256"], "job_config")
        if plan["jobConfigSha256"] != bindings["jobConfigSha256"]:
            raise LiveContractError("job_config_binding_mismatch")
        job_runs = _validate_job_run_matrix(experiment, request, bindings, plan)
        _validate_native_batch_matrix(request, plan, job_runs)
        paired_native_telemetry = _uses_paired_native_emr_telemetry(request, plan, actions)
        if paired_native_telemetry:
            if plan["metricProjection"] != {}:
                raise LiveContractError("A_B_native_emr_metric_projection_must_be_empty")
        else:
            _validate_metric_projection(plan["metricProjection"], _required_metrics(phase))
        _integer(plan["minimumCapacity"], 1, 100, "minimum_capacity")
        if phase == "B":
            _sha(plan["largerInputSha256"], "larger_input")
            _sha(plan["scalingPolicySha256"], "scaling_policy")
            if plan["largerInputSha256"] != bindings["largerInputSha256"] or plan["scalingPolicySha256"] != bindings["scalingPolicySha256"]:
                raise LiveContractError("B_input_or_scaling_policy_binding_mismatch")
        if set(actions) != {"submit", "poll", "telemetry"}:
            raise LiveContractError("A_B_actions_invalid")
        recipes = request["recipes"]
        heads = [r for r in recipes if r.get("action") == "collect_emr" and r.get("service") == "s3" and r.get("operation") == "HeadObject" and r.get("parameters", {}).get("key") == "$counterOutput"]
        gets = [r for r in recipes if r.get("action") == "collect_emr" and r.get("service") == "s3" and r.get("operation") == "GetObject" and r.get("parameters", {}).get("key") == "$counterOutput"]
        spark_heads = [r for r in recipes if r.get("service") == "s3" and r.get("operation") == "HeadObject" and r.get("parameters", {}).get("key") == "$sparkNativeManifest"]
        spark_gets = [r for r in recipes if r.get("service") == "s3" and r.get("operation") == "GetObject" and r.get("parameters", {}).get("key") == "$sparkNativeManifest"]
        event_heads = [r for r in recipes if r.get("service") == "s3" and r.get("operation") == "HeadObject" and r.get("parameters", {}).get("key") == "$sparkEventLog"]
        event_gets = [r for r in recipes if r.get("service") == "s3" and r.get("operation") == "GetObject" and r.get("parameters", {}).get("key") == "$sparkEventLog"]
        describes = [r for r in recipes if r.get("action") == "collect_emr" and r.get("service") == "emr" and r.get("operation") == "DescribeStep"]
        if any(len(group) != len(job_runs) for group in (heads, gets, spark_heads, spark_gets, event_heads, event_gets)) or len(describes) != 1:
            raise LiveContractError("A_B_version_pinned_native_hadoop_spark_read_recipes_required")
        max_polls = request["bounds"]["maxPolls"]
        telemetry_recipes = [r for r in recipes if r.get("action") == actions.get("telemetry")]
        cluster_reads = [r for r in telemetry_recipes if r.get("service") == "emr" and
                         r.get("operation") in ("ListInstanceFleets", "ListInstances")]
        legacy_telemetry = [r for r in telemetry_recipes if r.get("service") == "cloudwatch" and
                            r.get("operation") == "GetMetricData"]
        if (describes[0]["maxCalls"] < 6 * max_polls or
                len(telemetry_recipes) != (2 if cluster_reads else 1) or
                len(cluster_reads) not in (0, 2) or
                (cluster_reads and {r.get("operation") for r in cluster_reads} != {"ListInstanceFleets", "ListInstances"}) or
                (cluster_reads and any(r.get("parameters", {}).get("clusterId") != request["deployment"]["resources"].get("emrClusterId") for r in cluster_reads)) or
                (not cluster_reads and len(legacy_telemetry) != 1) or
                any(r.get("maxCalls", 0) < 6 * max_polls for r in (cluster_reads or legacy_telemetry)) or
                (cluster_reads and any(r.get("allowPageToken") is not False for r in cluster_reads)) or
                request["bounds"]["maxCalls"] < _phase_ab_call_bound(plan["repetitions"], max_polls,
                    paired_capacity=bool(cluster_reads))):
            raise LiveContractError("A_B_shared_call_budget_cannot_cover_all_stage_polling")
        if type(experiment["queries"]) is not list or experiment["queries"]:
            raise LiveContractError("A_B_query_set_must_be_empty")
    elif phase == "C":
        _exact(plan, {"chunkCount", "chunkSetSha256", "workerPolicySha256", "chunkActions", "chunkRecipeIndices", "queueRecipeIndex", "dlqRecipeIndex", "maxPolls", "pollIntervalSeconds", "metricProjection"}, "embedding_plan")
        if plan["chunkCount"] != 100: raise LiveContractError("C_requires_100_logical_chunks")
        _sha(plan["chunkSetSha256"], "chunk_set"); _sha(plan["workerPolicySha256"], "worker_policy")
        if plan["chunkSetSha256"] != bindings["chunkSetSha256"] or plan["workerPolicySha256"] != bindings["workerPolicySha256"]:
            raise LiveContractError("C_chunk_or_worker_policy_binding_mismatch")
        if type(plan["metricProjection"]) is not dict or plan["metricProjection"]:
            raise LiveContractError("C_uses_native_metric_interfaces_not_cloudwatch_projection")
        _integer(plan["maxPolls"], 2, 100, "C_poll_count")
        _integer(plan["pollIntervalSeconds"], 1, 30, "C_poll_interval")
        if plan["maxPolls"] > approved["maxPolls"] or plan["maxPolls"] * plan["pollIntervalSeconds"] > 600:
            raise LiveContractError("C_poll_or_wall_bound_invalid")
        # Include shared identity/deployment verification, 100 unique sends,
        # one pre-enqueue counter baseline and queue+counter reads per poll.
        # Keep the derived Phase C workload finite even when approval is higher.
        c_call_bound = _phase_c_call_bound(plan["maxPolls"], request["bounds"]["maxRows"], request["bounds"]["maxPages"])
        if c_call_bound > 10_000 or approved["maxCalls"] < c_call_bound:
            raise LiveContractError("C_shared_call_cap_cannot_cover_identity_baseline_and_polling")
        chunk_actions = plan["chunkActions"]
        if type(chunk_actions) is not list or len(chunk_actions) != 100 or len(set(chunk_actions)) != 100 or any(type(a) is not str for a in chunk_actions):
            raise LiveContractError("C_requires_100_distinct_chunk_actions")
        chunk_recipe_indices = plan["chunkRecipeIndices"]
        if type(chunk_recipe_indices) is not list or len(chunk_recipe_indices) != 100 or len(set(chunk_recipe_indices)) != 100 or any(type(i) is not int or not 0 <= i < len(request["recipes"]) for i in chunk_recipe_indices):
            raise LiveContractError("C_requires_100_distinct_chunk_recipe_indices")
        if set(actions) != set(chunk_actions) | {"queue", "dlq", "telemetry"}: raise LiveContractError("C_actions_invalid")
        if "collect_service_metrics" not in request.get("actions", []) or "collect_deployment" not in request.get("actions", []) or actions["telemetry"] != "collect_service_metrics":
            raise LiveContractError("C_native_worker_metrics_action_required")
        chunk_recipes = [request["recipes"][index] for index in chunk_recipe_indices]
        if any(not recipe or recipe.get("action") != actions[action] or recipe.get("service") != "sqs" or recipe.get("operation") != "SendMessage" or recipe.get("maxCalls") != 1 for action, recipe in zip(chunk_actions, chunk_recipes)):
            raise LiveContractError("C_each_chunk_requires_one_exact_approved_fifo_send")
        queue_index, dlq_index = plan["queueRecipeIndex"], plan["dlqRecipeIndex"]
        if type(queue_index) is not int or type(dlq_index) is not int or queue_index == dlq_index or any(not 0 <= i < len(request["recipes"]) for i in (queue_index, dlq_index)):
            raise LiveContractError("C_queue_recipe_indices_invalid")
        queue_recipe, dlq_recipe = request["recipes"][queue_index], request["recipes"][dlq_index]
        if (queue_recipe.get("action") != actions["queue"] or queue_recipe.get("service") != "sqs" or queue_recipe.get("operation") != "GetQueueAttributes" or
                dlq_recipe.get("action") != actions["dlq"] or dlq_recipe.get("service") != "sqs" or dlq_recipe.get("operation") != "GetQueueAttributes"):
            raise LiveContractError("C_queue_recipe_binding_invalid")
        dlq_url = request.get("deployment", {}).get("resources", {}).get("semanticDlqQueueUrl")
        send_url = chunk_recipes[0]["parameters"].get("queueUrl")
        if queue_recipe.get("parameters", {}).get("queueUrl") != send_url or dlq_recipe.get("parameters", {}).get("queueUrl") != dlq_url:
            raise LiveContractError("C_source_or_dlq_queue_binding_invalid")
        if queue_recipe["maxCalls"] < plan["maxPolls"] + 1 or dlq_recipe["maxCalls"] < plan["maxPolls"] + 1:
            raise LiveContractError("C_queue_or_dlq_recipe_budget_insufficient")
        queue_urls = set()
        chunk_ids = set()
        canonical_chunk_set = []
        for action, recipe_index, recipe in zip(chunk_actions, chunk_recipe_indices, chunk_recipes):
            params = recipe["parameters"]
            if not str(params.get("queueUrl", "")).endswith(".fifo"): raise LiveContractError("C_chunk_target_must_be_fifo")
            envelope = _validate_semantic_chunk(params.get("messageBody"), request, bindings)
            chunk_id = envelope["chunkId"]
            if type(chunk_id) is not str or not re.fullmatch(r"[A-Za-z0-9._:-]{1,128}", chunk_id) or chunk_id in chunk_ids:
                raise LiveContractError("C_chunk_id_missing_or_duplicate")
            if params.get("messageGroupId") != request["runId"] or params.get("messageDeduplicationId") != request["runId"] + ":" + chunk_id:
                raise LiveContractError("C_chunk_fifo_idempotency_binding_invalid")
            queue_urls.add(params["queueUrl"]); chunk_ids.add(chunk_id)
            canonical_chunk_set.append({"chunkId": chunk_id, "body": params["messageBody"],
                "recipeIndex": recipe_index, "parameters": params})
        if len(queue_urls) != 1 or hashlib.sha256(_canonical(canonical_chunk_set)).hexdigest() != plan["chunkSetSha256"]:
            raise LiveContractError("C_chunk_set_or_target_binding_invalid")
        if type(experiment["queries"]) is not list or experiment["queries"]: raise LiveContractError("C_query_set_must_be_empty")
    elif phase in ("D", "E"):
        _exact(plan, {"seed", "repetitions", "warmupSeconds", "measurementSeconds", "concurrency", "modes", "maxLogicalRequests", "maxRetries", "maxPollsPerQuery", "pollIntervalSeconds", "maxFailures", "querySetSha256", "path", "cacheProtocolSha256", "metricProjection"}, "http_plan")
        _integer(plan["seed"], 0, 2**31 - 1, "seed")
        repetition_count = plan["repetitions"]
        if (type(repetition_count) is not int or
                (phase == "D" and repetition_count not in (1, 3)) or
                (phase == "E" and repetition_count != 3) or
                plan["warmupSeconds"] != 10 or plan["measurementSeconds"] != 60):
            raise LiveContractError("D_E_timing_not_accepted")
        _integer(plan["maxLogicalRequests"], 1, 1000, "max_logical_requests")
        _integer(plan["maxRetries"], 0, 2, "max_retries")
        _integer(plan["maxPollsPerQuery"], 1, 128, "http_poll_count")
        _integer(plan["pollIntervalSeconds"], 0, 10, "http_poll_interval")
        _integer(plan["maxFailures"], 0, 100, "http_failure_budget")
        _sha(plan["querySetSha256"], "query_set")
        _sha(plan["cacheProtocolSha256"], "cache_protocol")
        _validate_de_metric_projection(plan["metricProjection"], request, actions["telemetry"])
        if "collect_service_metrics" not in request.get("actions", []) or "collect_deployment" not in request.get("actions", []):
            raise LiveContractError("D_E_native_service_metrics_and_deployment_actions_required")
        if type(plan["path"]) is not str or plan["path"] not in request["http"]["paths"]:
            raise LiveContractError("HTTP_path_not_in_approved_allowlist")
        if set(actions) - {"telemetry"} or set(actions) != {"telemetry"}:
            raise LiveContractError("D_E_action_binding_invalid")
        modes = plan["modes"]
        expected_modes = ["graph-only", "s3-vectors-only", "fused"] if phase == "E" else ["default"]
        if modes != expected_modes:
            raise LiveContractError("D_E_modes_not_accepted")
        expected_concurrency = [1] if phase == "E" else plan["concurrency"]
        if phase == "D":
            levels = plan["concurrency"]
            if (type(levels) is not list or len(levels) != 4 or
                    any(type(level) is not int or not 1 <= level <= 100 for level in levels) or
                    levels != sorted(set(levels)) or
                    levels[-1] > approved["maxConcurrency"]):
                raise LiveContractError("D_concurrency_levels_not_accepted")
        elif plan["concurrency"] != expected_concurrency:
            raise LiveContractError("D_E_concurrency_not_accepted")
        queries = _query_set(experiment["queries"], plan["querySetSha256"])
        if phase == "E":
            # These API flags become explicit required graph operations. Ranking
            # metrics remain eligible when the request does not require a graph op.
            for row in queries:
                analysis = row["request"]["analysis"]
                if any(analysis[key] for key in ("includeTeamSize", "includeBridgeMetrics", "includeCommunities", "includePaths")):
                    raise LiveContractError("E_query_requires_graph_operation_excluded_from_fair_mode_set")
        # Every selected repetition contains one warmup and measurement wave
        # per approved mode and D concurrency level. E remains three repetitions.
        minimum = (2 * plan["repetitions"] * sum(plan["concurrency"]) if phase == "D" else 18)
        if plan["maxLogicalRequests"] < minimum:
            raise LiveContractError("D_E_request_count_below_minimum")
        required_calls = plan["maxLogicalRequests"] * (1 + plan["maxPollsPerQuery"] + 2) + len(modes) * len(expected_concurrency) * plan["repetitions"] + 1
        if approved["maxCalls"] < max(minimum, required_calls) or approved["maxConcurrency"] < max(expected_concurrency):
            raise LiveContractError("shared_approval_bounds_cannot_support_A_F_workload")
        if plan["maxLogicalRequests"] > approved["maxCalls"]:
            raise LiveContractError("experiment_exceeds_approved_call_cap")
        if plan["maxRetries"] != 0 or plan["maxRetries"] > approved["maxRetries"]:
            raise LiveContractError("retry_budget_binding_invalid")
        if phase == "D" and approved["maxDurationSeconds"] < 1200:
            raise LiveContractError("D_approved_wall_time_too_short")
        if phase == "E" and approved["maxDurationSeconds"] < 900:
            raise LiveContractError("E_approved_wall_time_too_short")
        experiment = dict(experiment); experiment["queries"] = queries
    else:
        _exact(plan, {"maxPolls", "maxPollsPerSentinel", "pollIntervalSeconds", "maxObservationSeconds", "sentinelBusinessKey", "sentinelPath", "sentinelPayload", "sentinelPayloadSha256", "recoveryBusinessKey", "recoveryPayload", "recoveryPayloadSha256", "poisonBody", "poisonBodySha256", "expectedPhysicalReceivesMaximum", "metricProjection", "dlqReceiveRecipeIndex"}, "failure_plan")
        if set(actions) != {"append", "pollDlq", "telemetry"}: raise LiveContractError("F_actions_invalid")
        if type(plan["sentinelBusinessKey"]) is not str or not plan["sentinelBusinessKey"].startswith(request["runId"] + ":") or not re.fullmatch(r"[A-Za-z0-9._:-]{1,128}", plan["sentinelBusinessKey"]): raise LiveContractError("F_sentinel_key_invalid")
        if type(plan["poisonBody"]) is not str or not 1 <= len(plan["poisonBody"].encode()) <= 4096: raise LiveContractError("F_poison_body_invalid")
        if hashlib.sha256(plan["poisonBody"].encode()).hexdigest() != _sha(plan["poisonBodySha256"], "poison_body"):
            raise LiveContractError("F_poison_body_hash_mismatch")
        if hashlib.sha256(_canonical(plan["sentinelPayload"])).hexdigest() != _sha(plan["sentinelPayloadSha256"], "sentinel_payload"):
            raise LiveContractError("F_sentinel_payload_hash_mismatch")
        if type(plan["recoveryBusinessKey"]) is not str or not plan["recoveryBusinessKey"].startswith(request["runId"] + ":") or plan["recoveryBusinessKey"] == plan["sentinelBusinessKey"] or not re.fullmatch(r"[A-Za-z0-9._:-]{1,128}", plan["recoveryBusinessKey"]):
            raise LiveContractError("F_recovery_key_invalid")
        if hashlib.sha256(_canonical(plan["recoveryPayload"])).hexdigest() != _sha(plan["recoveryPayloadSha256"], "recovery_payload"):
            raise LiveContractError("F_recovery_payload_hash_mismatch")
        _validate_f_native_telemetry(plan, actions, request)
        _integer(plan["maxPolls"], 1, 100, "F_poll_count")
        _integer(plan["maxPollsPerSentinel"], 1, 4, "F_sentinel_poll_count")
        _integer(plan["maxObservationSeconds"], 1, 600, "F_observation_seconds")
        if plan["expectedPhysicalReceivesMaximum"] != 3:
            raise LiveContractError("F_protocol_not_accepted")
        dlq_index = plan["dlqReceiveRecipeIndex"]
        if type(dlq_index) is not int or not 0 <= dlq_index < len(request.get("recipes", [])):
            raise LiveContractError("F_dlq_receive_recipe_index_invalid")
        dlq_recipe = request["recipes"][dlq_index]
        if (dlq_recipe.get("action") != actions["pollDlq"] or dlq_recipe.get("service") != "sqs" or
                dlq_recipe.get("operation") != "ReceiveMessage" or
                dlq_recipe.get("parameters", {}).get("queueUrl") != request.get("deployment", {}).get("resources", {}).get("failureDlqQueueUrl") or
                dlq_recipe.get("parameters", {}).get("visibilityTimeout") != 0 or
                dlq_recipe.get("parameters", {}).get("waitTimeSeconds") != 0 or
                dlq_recipe.get("maxCalls", 0) < plan["maxPolls"] + 1):
            raise LiveContractError("F_dlq_receive_recipe_binding_invalid")
        _integer(plan["pollIntervalSeconds"], 1, 10, "F_poll_interval")
        if plan["maxPolls"] > approved["maxPolls"] or plan["maxPolls"] * plan["pollIntervalSeconds"] > plan["maxObservationSeconds"]:
            raise LiveContractError("F_poll_interval_exceeds_observation_deadline")
        # Includes identity/deployment verification, baseline/append/DLQ reads,
        # three bounded async resolutions (baseline, fresh recovery, same-key replay),
        # and one telemetry read. This is preflighted before adapter construction.
        required_calls = _phase_f_call_bound(plan["maxPolls"], request["bounds"]["maxRows"],
            request["bounds"]["maxPages"], plan["maxPollsPerSentinel"])
        if approved["maxCalls"] > 512 or approved["maxCalls"] < required_calls or approved["maxDurationSeconds"] < 1200:
            raise LiveContractError("shared_approval_bounds_cannot_support_A_F_workload")
        if approved["maxRetries"] != 0:
            raise LiveContractError("F_retries_must_be_zero")
        if type(plan["sentinelPath"]) is not str or plan["sentinelPath"] not in request["http"]["paths"]:
            raise LiveContractError("F_sentinel_path_not_approved")
        if type(experiment["queries"]) is not list or experiment["queries"]:
            raise LiveContractError("F_query_set_must_be_empty")
    if phase not in ("D", "E", "F") and request["bounds"]["maxDurationSeconds"] < 600:
        raise LiveContractError("A_C_approved_wall_time_too_short")
    declared_metric_ids = set()
    for recipe in request.get("recipes", []):
        if type(recipe) is dict and recipe.get("service") == "cloudwatch" and recipe.get("operation") == "GetMetricData":
            queries = recipe.get("parameters", {}).get("metricDataQueries", [])
            if type(queries) is list:
                declared_metric_ids.update(q.get("id", q.get("Id")) for q in queries if type(q) is dict)
    if phase != "C" and set(plan.get("metricProjection", {})) - declared_metric_ids:
        raise LiveContractError("metric_projection_query_id_not_in_approved_cloudwatch_recipe")
    if phase == "C":
        chunk_actions = experiment["plan"]["chunkActions"]
        chunk_values = [actions[key] for key in chunk_actions]
        queue_values = {actions["queue"], actions["dlq"]}
        if len(set(chunk_values)) != 1 or set(chunk_values) & (queue_values | {actions["telemetry"]}) or actions["telemetry"] in queue_values:
            raise LiveContractError("C_chunk_recipe_aliases_invalid")
    elif phase == "F":
        if len(set(actions.values())) != len(actions):
            raise LiveContractError("F_action_recipe_reused")
    elif len(set(actions.values())) != len(actions):
        raise LiveContractError("phase15_action_recipe_reused")
    if phase == "F":
        for label in ("sentinel", "recovery"):
            payload = plan[label + "Payload"]
            rows = _query_set([{"queryId": label, "request": payload}], hashlib.sha256(_canonical([{"queryId": label, "request": payload}])).hexdigest())
            if rows[0]["request"]["mode"] != "asynchronous":
                raise LiveContractError("F_sentinel_payload_must_use_public_async_query_schema")
        append_recipe = next(r for r in request["recipes"] if r["action"] == actions["append"])
        if append_recipe.get("service") != "sqs" or append_recipe.get("operation") != "SendMessage" or append_recipe.get("parameters", {}).get("messageBody") != plan["poisonBody"]:
            raise LiveContractError("F_poison_payload_not_exactly_bound_to_append_recipe")
    return experiment


def _utc() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def _safe_sha_body(body: Any) -> str:
    return hashlib.sha256(body if type(body) is bytes else _canonical(body)).hexdigest()


class LiveRunner:
    """Runs a previously validated experiment using only its approved Session."""
    def __init__(self, session, *, monotonic=None, sleep=None):
        self.session = session
        self.clock = monotonic or session.clock
        self.sleep = sleep or time.sleep
        self.request = session.request
        self._failures = 0
        self._rows = []
        self._telemetry = []
        self._lock = threading.Lock()
        self._http_local = threading.local()
        self._http_calls = 0
        self._attempts = 0
        self._cell_timings = {}
        self._recipe_calls = {}
        self._batch_attempts = []
        self._stop_admission = threading.Event()
        self._started = self.clock()
        self._started_utc = _utc()
        self._experiment = validate_experiment(self.request.get("experiment"), self.request)
        self._phase = self._experiment["experimentId"][-1]
        self._recipes = {r["action"]: r for r in self.request["recipes"]
                         if sum(1 for candidate in self.request["recipes"] if candidate.get("action") == r["action"]) == 1}

    def _remaining(self) -> float:
        deadline = min(self.session.budget.deadline, self._started + self.request["bounds"]["maxDurationSeconds"])
        return max(0.0, deadline - self.clock())

    def _guard(self, *, calls: int = 0, rows: int = 0) -> None:
        self._http_calls = max(self._http_calls, getattr(self.session, "calls", 0))
        if self._remaining() <= 0: raise LiveContractError("live_run_deadline_reached")
        if self._http_calls + calls > self.request["bounds"]["maxCalls"]: raise LiveContractError("live_call_cap_reached")
        if len(self._rows) + rows > self.request["bounds"]["maxRows"]: raise LiveContractError("live_row_cap_reached")
        if len(self._rows) * 2048 > self.request["bounds"]["maxBytes"]: raise LiveContractError("live_output_byte_cap_reached")

    def _call_recipe(self, action: str, *, overrides: dict | None = None) -> dict:
        matches = [r for r in self.request["recipes"] if r.get("action") == action]
        if len(matches) != 1:
            raise LiveContractError("approved_recipe_action_missing_or_ambiguous:" + action)
        recipe = matches[0]
        if not recipe: raise LiveContractError("approved_recipe_missing:" + action)
        if self._recipe_calls.get(action, 0) >= recipe["maxCalls"]: raise LiveContractError("approved_recipe_call_cap_reached")
        params = dict(recipe["parameters"])
        if overrides:
            # Runtime values may only be identities returned by an earlier call in this
            # same run, and only in fields explicitly declared by this recipe.
            for key, value in overrides.items():
                if key == "stepId" and recipe["service"] == "emr" and recipe["operation"] == "DescribeStep":
                    params[key] = value
                    continue
                if key not in params or params[key] not in ("$runtime", None):
                    raise LiveContractError("runtime_recipe_override_not_declared")
                params[key] = value
        with self._lock:
            self._guard(calls=1)
            self._recipe_calls[action] = self._recipe_calls.get(action, 0) + 1
            self._http_calls += 1
        recipe_index = self.request["recipes"].index(recipe)
        result = self.session.aws(recipe["service"], recipe["operation"], params, recipe_index=recipe_index)
        if recipe.get("allowPageToken"):
            merged = dict(result)
            while True:
                params = self.session.next_page_parameters(result, recipe_index)
                if params is None:
                    break
                with self._lock:
                    self._guard(calls=1)
                    if self._recipe_calls[action] >= recipe["maxCalls"]:
                        raise LiveContractError("approved_recipe_call_cap_reached")
                    self._recipe_calls[action] += 1
                    self._http_calls += 1
                page = self.session.aws(recipe["service"], recipe["operation"], params, recipe_index=recipe_index)
                for key, value in page.items():
                    if type(value) is list and type(merged.get(key)) is list: merged[key] = merged[key] + value
                    else: merged[key] = value
                result = page
            return merged
        return result

    def _call_recipe_index(self, recipe_index: int, *, overrides: dict | None = None) -> dict:
        recipes = self.request["recipes"]
        if type(recipe_index) is not int or not 0 <= recipe_index < len(recipes):
            raise LiveContractError("approved_recipe_index_invalid")
        recipe = recipes[recipe_index]
        params = dict(recipe["parameters"])
        if overrides:
            for key, value in overrides.items():
                if key != "stepId" or recipe.get("service") != "emr" or recipe.get("operation") != "DescribeStep":
                    raise LiveContractError("runtime_recipe_override_not_declared")
                params[key] = value
        with self._lock:
            self._guard(calls=1)
            key = f"index:{recipe_index}"
            if self._recipe_calls.get(key, 0) >= recipe["maxCalls"]:
                raise LiveContractError("approved_recipe_call_cap_reached")
            self._recipe_calls[key] = self._recipe_calls.get(key, 0) + 1
            self._http_calls += 1
        return self.session.aws(recipe["service"], recipe["operation"], params, recipe_index=recipe_index)

    def _collect(self, label: str) -> dict:
        action = self._experiment.get("actions", {})["telemetry"]
        if action == "collect_service_metrics":
            if "collect_service_metrics" not in self.request.get("actions", []) or not callable(getattr(self.session, "collect_service_metrics", None)):
                raise LiveContractError("native_service_metrics_action_unavailable")
            result = self.session.collect_service_metrics(roles=["worker"] if self._phase in ("C", "F") else None)
            native_snapshot = result
            self._http_calls = max(self._http_calls, getattr(self.session, "calls", 0))
            values, samples = self._project_service_metrics(result, label)
            result_for_hash = {"schema": result.get("schema"), "status": result.get("status"),
                "capturedAtUtc": result.get("capturedAtUtc"), "taskBindings": [
                    {key: row.get(key) for key in ("role", "taskArnSha256", "taskDefinitionArn", "imageDigest", "configSha256", "privateAddressSha256", "bodySha256")}
                    for row in result.get("tasks", []) if type(row) is dict]}
        else:
            telemetry_recipes = [(i, recipe) for i, recipe in enumerate(self.request["recipes"])
                                 if recipe.get("action") == action]
            capacity_pair = [(i, recipe) for i, recipe in telemetry_recipes
                             if recipe.get("service") == "emr" and recipe.get("operation") in
                             ("ListInstanceFleets", "ListInstances")]
            if capacity_pair:
                if {row[1].get("operation") for row in capacity_pair} != {"ListInstanceFleets", "ListInstances"} or len(capacity_pair) != 2:
                    samples = _capacity_unknown_samples("capacity_recipe_pair_incomplete")
                    result_for_hash = {"capacityPair": "incomplete"}
                else:
                    by_operation = {recipe["operation"]: (index, recipe) for index, recipe in capacity_pair}
                    fleet_index, fleet_recipe = by_operation["ListInstanceFleets"]
                    instance_index, instance_recipe = by_operation["ListInstances"]
                    fleet_result = self._call_recipe_index(fleet_index)
                    instance_result = self._call_recipe_index(instance_index)
                    samples = _project_emr_capacity(fleet_recipe, fleet_result, instance_recipe, instance_result,
                                                     self.request["deployment"]["resources"].get("emrClusterId"))
                    result_for_hash = {"fleets": _sanitize_telemetry(fleet_result),
                                       "instances": _sanitize_telemetry(instance_result)}
            else:
                result = self._call_recipe(action)
                recipe = self._recipes[action]
                samples = _project_observations(recipe, result, self._experiment["plan"]["metricProjection"])
                result_for_hash = _sanitize_telemetry(result)
            values = {}
            for row in samples:
                if row["value"] is not None: values[row["metric"]] = row["value"]
            if self._phase in ("D", "E") and "collect_service_metrics" in self.request.get("actions", []):
                native = self.session.collect_service_metrics()
                native_snapshot = native
                self._http_calls = max(self._http_calls, getattr(self.session, "calls", 0))
                native_values, native_samples = self._project_service_metrics(native, label)
                for row in samples:
                    if row.get("metric") in ("ecs_cpu_percent", "ecs_memory_percent") and row.get("queryId"):
                        query = next((q for q in recipe.get("parameters", {}).get("metricDataQueries", []) if q.get("Id") == row["queryId"]), None)
                        dims = query.get("MetricStat", {}).get("Metric", {}).get("Dimensions", []) if type(query) is dict else []
                        service_name = next((d.get("Value") for d in dims if d.get("Name") == "ServiceName"), None)
                        role = next((r for r in json.loads(self.request["deployment"]["resources"]["serviceMetricsRoles"])
                            if self.request["deployment"]["resources"].get(r + "ServiceName") == service_name), None)
                        row["role"] = role
                        row["aggregation"] = "max_service_average_percent"
                values.update(native_values)
                values.update(_combine_de_cloudwatch_samples(samples, self._experiment["plan"]["metricProjection"],
                    recipe, self.request, label, getattr(self, "_cell_timings", {})))
                samples.extend(native_samples)
                result_for_hash = {"cloudwatch": result_for_hash, "native": {"schema": native.get("schema"),
                    "status": native.get("status"), "capturedAtUtc": native.get("capturedAtUtc"),
                    "taskBindings": [{key: row.get(key) for key in ("role", "taskArnSha256", "taskDefinitionArn", "imageDigest", "configSha256", "privateAddressSha256", "bodySha256")}
                        for row in native.get("tasks", []) if type(row) is dict],
                    "services": [{key: row.get(key) for key in ("role", "desiredCount", "runningCount", "pendingCount", "physicalTables")}
                        for row in native.get("services", []) if type(row) is dict]}}
        missing = sorted(_required_metrics(self._phase) - set(values))
        item = {"label": label, "atUtc": _utc(), "samples": samples, "values": values,
                "missingMetrics": missing, "resultSha256": _safe_sha_body(_canonical(result_for_hash))}
        if "native_snapshot" in locals():
            item["nativeServiceSnapshot"] = _sanitize_native_service_snapshot(native_snapshot)
            item["nativeServiceSnapshotSha256"] = _safe_sha_body(_canonical(item["nativeServiceSnapshot"]))
        self._telemetry.append(item)
        return item

    def _project_service_metrics(self, result: Any, label: str) -> tuple[dict, list[dict]]:
        required = _required_metrics(self._phase)
        if (type(result) is not dict or result.get("schema") != "scholarchain.service-metrics.v1" or
                result.get("status") not in ("COMPLETE", "INCOMPLETE")):
            return {}, [{"metric": metric, "value": None, "missingReason": "native_service_snapshot_incomplete", "source": "Session.collect_service_metrics"} for metric in sorted(required)]
        services = [row for row in result.get("services", []) if type(row) is dict and
            (row.get("role") == "worker" if self._phase == "C" else True)]
        tasks = [row for row in result.get("tasks", []) if type(row) is dict and
            (row.get("role") == "worker" if self._phase == "C" else True)]
        values = {}; samples = []; at_utc = result.get("capturedAtUtc", _utc())
        if self._phase == "C":
            if len(services) == 1:
                svc = services[0]
                for source, target in (("desiredCount", "embedding_desired"), ("runningCount", "embedding_running")):
                    value = svc.get(source)
                    if type(value) is int and value >= 0: values[target] = value
            else:
                services = []
            current_service_count = services[0].get("runningCount") if len(services) == 1 else None
            task_coverage_complete = type(current_service_count) is int and current_service_count == len(tasks) and current_service_count > 0
            names = {"embedding_active": "scholarchain_semantic_chunk_active_workers",
                "embedding_completed": "scholarchain_semantic_chunk_completed_total",
                "embedding_retries": "scholarchain_semantic_chunk_retries_total",
                "embedding_idempotent_skips": "scholarchain_semantic_chunk_idempotent_skips_total"}
            snapshot_index = getattr(self, "_native_service_snapshot_index", 0)
            self._native_service_snapshot_index = snapshot_index + 1
            current_task_ids = {row.get("taskArnSha256") for row in tasks if type(row.get("taskArnSha256")) is str and HASH_RE.fullmatch(row["taskArnSha256"])}
            active_state = getattr(self, "_service_active_last", None)
            if active_state is None: self._service_active_last = {}; active_state = self._service_active_last
            active_points = {}
            for task in tasks:
                task_id = task.get("taskArnSha256")
                series = task.get("metrics", {}).get(names["embedding_active"]) if type(task.get("metrics")) is dict else None
                point = series[0] if type(series) is list and len(series) == 1 else None
                if (type(task_id) is str and HASH_RE.fullmatch(task_id) and type(point) is dict and point.get("status") == "OBSERVED" and
                        type(point.get("value")) is int and point["value"] >= 0 and point.get("labels") == {}):
                    active_points[task_id] = point["value"]
                    active_state[task_id] = {"value": point["value"], "atUtc": at_utc}
            if task_coverage_complete and len(active_points) == len(tasks):
                values["embedding_active"] = sum(active_points.values())
            counter_states = getattr(self, "_service_counter_states", None)
            if counter_states is None: self._service_counter_states = {}; counter_states = self._service_counter_states
            counter_coverage = {}
            for target, native_name in names.items():
                if target == "embedding_active": continue
                current_keys = set(); valid = task_coverage_complete; lower_bound = 0
                for task in tasks:
                    task_id = task.get("taskArnSha256")
                    series = task.get("metrics", {}).get(native_name) if type(task.get("metrics")) is dict else None
                    point = series[0] if type(series) is list and len(series) == 1 else None
                    if (type(task_id) is not str or not HASH_RE.fullmatch(task_id) or type(point) is not dict or
                            point.get("status") != "OBSERVED" or type(point.get("value")) is not int or point["value"] < 0 or point.get("labels") != {}):
                        valid = False; continue
                    key = (native_name, task_id, "{}")
                    current_keys.add(key); previous = counter_states.get(key); value = point["value"]
                    if previous is None:
                        # The initial whole-run snapshot is the baseline. A task
                        # appearing later is baseline-known only when its first
                        # observed cumulative value is exactly zero.
                        known = snapshot_index == 0 or value == 0
                        previous = {"base": value, "last": value, "knownBaseline": known, "reset": False,
                            "retired": False, "finalNotObserved": False, "lastSampleAtUtc": at_utc}
                        counter_states[key] = previous
                    elif previous.get("retired") or value < previous.get("last", value):
                        previous["reset"] = True; valid = False
                    else:
                        previous["last"] = value; previous["lastSampleAtUtc"] = at_utc
                    if not previous.get("knownBaseline") or previous.get("reset"):
                        valid = False
                    else:
                        lower_bound += max(0, previous["last"] - previous["base"])
                for key, previous in counter_states.items():
                    if key[0] != native_name or key[1] in current_task_ids: continue
                    if not previous.get("retired"):
                        previous["retired"] = True
                        previous["finalNotObserved"] = True
                        previous["retiredAfterActiveZero"] = active_state.get(key[1], {}).get("value") == 0
                        if not previous["retiredAfterActiveZero"] or not previous.get("knownBaseline") or previous.get("reset"):
                            valid = False
                    if previous.get("reset") or not previous.get("knownBaseline") or not previous.get("retiredAfterActiveZero", True):
                        valid = False
                    else:
                        lower_bound += max(0, previous.get("last", previous["base"]) - previous["base"])
                counter_coverage[target] = {"lowerBound": lower_bound, "coverageComplete": bool(valid),
                    "retiredTaskCount": sum(1 for key, state in counter_states.items() if key[0] == native_name and state.get("retired")),
                    "retiredFinalNotObserved": any(key[0] == native_name and state.get("retired") for key, state in counter_states.items()),
                    "unknownBaselineOrReset": not bool(valid)}
                if valid: values[target] = lower_bound
            for metric in ("embedding_desired", "embedding_running", "embedding_active", "embedding_completed", "embedding_retries", "embedding_idempotent_skips"):
                value = values.get(metric)
                samples.append({"atUtc": at_utc, "metric": metric, "unit": _METRIC_UNITS[metric], "value": value,
                    "missingReason": None if value is not None else "native_worker_metric_unknown_or_task_coverage_changed",
                    "source": "Session.collect_service_metrics",
                    "counterCoverage": counter_coverage.get(metric)})
        elif self._phase == "F":
            services = [row for row in services if row.get("role") == "worker"]
            tasks = [row for row in tasks if row.get("role") == "worker"]
            complete = (result.get("status") == "COMPLETE" and len(services) == 1 and
                type(services[0].get("runningCount")) is int and services[0]["runningCount"] > 0 and
                services[0]["runningCount"] == len(tasks))
            by_task = {}; native_name = "scholarchain_mixed_queue_poison_total"
            for task in tasks:
                task_id = task.get("taskArnSha256")
                series = task.get("metrics", {}).get(native_name) if type(task.get("metrics")) is dict else None
                point = series[0] if type(series) is list and len(series) == 1 else None
                if (type(task_id) is not str or not HASH_RE.fullmatch(task_id) or task_id in by_task or
                    type(point) is not dict or point.get("status") != "OBSERVED" or
                    type(point.get("value")) is not int or point["value"] < 0 or point.get("labels") != {}):
                    complete = False; continue
                by_task[task_id] = int(point["value"])
            total = sum(by_task.values()) if complete and len(by_task) == len(tasks) else None
            if total is not None: values["failure_poison_counter_total"] = total
            samples.append({"atUtc": at_utc, "metric": "failure_poison_counter_total", "unit": "count", "value": total,
                "missingReason": None if total is not None else "native_worker_poison_counter_or_task_coverage_unknown",
                "source": "Session.collect_service_metrics:scholarchain_mixed_queue_poison_total",
                "counterTasks": [{"taskArnSha256": task_id, "value": value} for task_id, value in sorted(by_task.items())] if complete else [],
                "taskCoverageComplete": bool(complete)})
        else:
            declared_roles = json.loads(self.request["deployment"]["resources"]["serviceMetricsRoles"])
            if len(services) == len(declared_roles) and {row.get("role") for row in services} == set(declared_roles):
                values["ecs_desired_tasks"] = sum(row["desiredCount"] for row in services if type(row.get("desiredCount")) is int)
                values["ecs_running_tasks"] = sum(row["runningCount"] for row in services if type(row.get("runningCount")) is int)
            else:
                services = []
            selected_table = self.request["deployment"]["resources"].get("dynamodbMetricsTable")
            actual_tables = {table for row in services for table in (row.get("physicalTables", {}).values() if type(row.get("physicalTables")) is dict else []) if type(table) is str}
            self._de_table_binding_verified = type(selected_table) is str and selected_table in actual_tables
            task_coverage_complete = bool(services) and len(tasks) == sum(row.get("runningCount", 0) for row in services if type(row.get("runningCount")) is int)
            # Native worker counters are cumulative. D/E must use a fresh baseline
            # per measured cell so warmups and earlier retrieval modes never leak
            # into later interval means. C uses its separate run-wide ACK accounting.
            counter_names = ("scholarchain_llm_requests_total", "scholarchain_llm_latency_milliseconds_sum",
                "scholarchain_storage_requests_total", "scholarchain_storage_latency_milliseconds_sum")
            def snapshot_points() -> tuple[dict[str, dict[tuple[str, str], float]], dict[str, bool], dict[str, set[str]]]:
                points_by_name = {}; valid_by_name = {}; roles_by_name = {}
                snapshot_complete = task_coverage_complete and bool(tasks)
                for task in tasks:
                    task_id = task.get("taskArnSha256"); role = task.get("role")
                    if type(task_id) is not str or not HASH_RE.fullmatch(task_id) or type(role) is not str:
                        snapshot_complete = False
                for native_name in counter_names:
                    points = {}; participant_roles = set(); valid = snapshot_complete
                    for task in tasks:
                        task_id = task.get("taskArnSha256"); role = task.get("role")
                        metrics = task.get("metrics") if type(task.get("metrics")) is dict else {}
                        series = metrics.get(native_name)
                        if series is None or series == []: continue
                        if type(series) is not list:
                            valid = False; continue
                        participant_roles.add(role)
                        if type(task_id) is not str or not HASH_RE.fullmatch(task_id):
                            valid = False; continue
                        for point in series:
                            if (type(point) is not dict or point.get("status") != "OBSERVED" or
                                    type(point.get("labels")) is not dict or type(point.get("value")) not in (int, float) or
                                    not math.isfinite(point["value"]) or point["value"] < 0):
                                valid = False; continue
                            labels = _canonical(point["labels"]).decode("utf-8")
                            key = (task_id, labels)
                            if key in points: valid = False
                            points[key] = float(point["value"])
                    points_by_name[native_name] = points
                    valid_by_name[native_name] = bool(valid)
                    roles_by_name[native_name] = participant_roles
                return points_by_name, valid_by_name, roles_by_name

            current_points, current_valid, current_roles = snapshot_points()
            pre_suffix = ":pre-measure"
            if label.endswith(pre_suffix):
                cell_id = label[:-len(pre_suffix)]
                if cell_id:
                    baselines = getattr(self, "_de_interval_baselines", None)
                    if baselines is None: self._de_interval_baselines = {}; baselines = self._de_interval_baselines
                    baselines[cell_id] = {"points": current_points, "valid": current_valid, "roles": current_roles}
            else:
                baselines = getattr(self, "_de_interval_baselines", {})
                baseline = baselines.pop(label, None) if type(baselines) is dict else None
                baseline_points = baseline.get("points", {}) if type(baseline) is dict else {}
                baseline_valid = baseline.get("valid", {}) if type(baseline) is dict else {}
                baseline_roles = baseline.get("roles", {}) if type(baseline) is dict else {}
                interval: dict[str, dict[tuple[str, str], float]] = {}
                interval_valid = {}; interval_roles = {}
                for native_name in counter_names:
                    before = baseline_points.get(native_name, {}); after = current_points.get(native_name, {})
                    valid = (type(baseline) is dict and baseline_valid.get(native_name) is True and
                        current_valid.get(native_name) is True and bool(before) and set(before) == set(after))
                    deltas = {}
                    if valid:
                        for key, value in after.items():
                            if value < before[key]: valid = False; break
                            deltas[key] = value - before[key]
                    if valid: interval[native_name] = deltas
                    interval_valid[native_name] = bool(valid)
                    interval_roles[native_name] = sorted(set(baseline_roles.get(native_name, set())) & set(current_roles.get(native_name, set())))
                def paired_mean(count_name: str, sum_name: str, *, operation: str | None = None) -> float | None:
                    if not interval_valid.get(count_name) or not interval_valid.get(sum_name): return None
                    counts, sums = interval.get(count_name), interval.get(sum_name)
                    if not counts or not sums or set(counts) != set(sums): return None
                    total_count = total_sum = 0.0
                    for key in counts:
                        try: labels = json.loads(key[1])
                        except Exception: return None
                        if operation is not None and labels.get("operation") != operation: continue
                        total_count += counts[key]; total_sum += sums[key]
                    return total_sum / total_count if total_count > 0 else None
                llm = paired_mean("scholarchain_llm_requests_total", "scholarchain_llm_latency_milliseconds_sum")
                vector = paired_mean("scholarchain_storage_requests_total", "scholarchain_storage_latency_milliseconds_sum", operation="VectorsQueryVectors")
                neptune = paired_mean("scholarchain_storage_requests_total", "scholarchain_storage_latency_milliseconds_sum", operation="NeptuneOpenCypherRead")
                self._last_de_interval_coverage = {"cell": label, "snapshotTaskCoverageComplete": task_coverage_complete,
                    "metrics": {
                        "llm_latency_ms": {"complete": bool(interval_valid.get("scholarchain_llm_requests_total") and interval_valid.get("scholarchain_llm_latency_milliseconds_sum")),
                            "participantRoles": interval_roles.get("scholarchain_llm_requests_total", []), "participantTaskSeries": len(interval.get("scholarchain_llm_requests_total", {}))},
                        "vector_latency_ms": {"complete": bool(interval_valid.get("scholarchain_storage_requests_total") and interval_valid.get("scholarchain_storage_latency_milliseconds_sum")),
                            "participantRoles": interval_roles.get("scholarchain_storage_requests_total", []), "participantTaskSeries": len(interval.get("scholarchain_storage_requests_total", {}))},
                        "neptune_latency_ms": {"complete": bool(interval_valid.get("scholarchain_storage_requests_total") and interval_valid.get("scholarchain_storage_latency_milliseconds_sum")),
                            "participantRoles": interval_roles.get("scholarchain_storage_requests_total", []), "participantTaskSeries": len(interval.get("scholarchain_storage_requests_total", {}))}}}
                for metric, value in (("llm_latency_ms", llm), ("vector_latency_ms", vector), ("neptune_latency_ms", neptune)):
                    if value is not None and math.isfinite(value) and value >= 0: values[metric] = value
            for metric in ("ecs_desired_tasks", "ecs_running_tasks", "llm_latency_ms", "vector_latency_ms", "neptune_latency_ms"):
                value = values.get(metric)
                samples.append({"atUtc": at_utc, "metric": metric, "unit": _METRIC_UNITS[metric], "value": value,
                    "missingReason": None if value is not None else "native_service_metric_missing_or_interval_unknown",
                    "source": "Session.collect_service_metrics"})
        missing = required - set(values)
        for metric in sorted(missing):
            if not any(type(row) is dict and row.get("metric") == metric for row in samples):
                samples.append({"atUtc": at_utc, "metric": metric, "unit": _METRIC_UNITS[metric], "value": None,
                    "missingReason": "native_service_metric_not_observed", "source": "Session.collect_service_metrics"})
        return values, samples

    def _reserve_http(self, *, rows: int = 0) -> None:
        with self._lock:
            self._guard(calls=1, rows=rows)
            self._http_calls += 1

    def _http(self, method: str, path: str, payload: dict | None = None, *, key: str | None = None, rows: int = 0) -> dict:
        self._reserve_http(rows=rows)
        try:
            result = self.session.http(method, path, payload, idempotency_key=key) if method == "POST" else self.session.http(method, path, payload)
            if type(result) is dict and type(result.get("status")) is int:
                statuses = getattr(self._http_local, "statuses", None)
                if statuses is not None: statuses.append(result["status"])
            return result
        finally:
            with self._lock: self._attempts += 1
            self._http_local.attempts = getattr(self._http_local, "attempts", 0) + 1

    def _record_http(self, logical_id: str, query: dict, mode: str, warmup: bool) -> dict:
        key = f"{self.request['runId']}:{logical_id}"
        payload = json.loads(_canonical(query["request"]).decode("utf-8"))
        self._http_local.attempts = 0
        self._http_local.statuses = []
        if self._phase == "E": payload["retrieval"]["mode"] = mode
        started = self.clock()
        accepted = False
        polls = 0
        outcome = "failed"
        job_id = query_id = result_hash = evidence_hash = None
        retrieval_stages = None
        http_status = None
        try:
            response = self._http("POST", self._experiment["plan"]["path"], payload, key=key, rows=1)
            if type(response) is dict:
                http_status = response.get("status")
                if type(http_status) is int and not 200 <= http_status < 300: raise LiveHTTPStatusError(http_status)
            body = response.get("body")
            if type(body) is not dict: raise LiveContractError("async_query_ack_not_object")
            job_id, query_id = body.get("jobId"), body.get("queryId")
            if type(job_id) is not str or not re.fullmatch(r"job-[0-9a-f-]{36}", job_id) or type(query_id) is not str or not re.fullmatch(r"query:[a-z][a-z0-9_-]{0,31}:[0-9a-f]{64}", query_id):
                raise LiveContractError("async_query_ack_identity_invalid")
            accepted = True
            if body.get("mode") != "asynchronous" or body.get("status") not in ("PENDING", "QUEUED", "RUNNING", "ACCEPTED"):
                raise LiveContractError("async_query_ack_state_invalid")
            state = None
            for polls in range(1, self._experiment["plan"]["maxPollsPerQuery"] + 1):
                job_response = self._http("GET", f"/v1/jobs/{job_id}")
                http_status = job_response.get("status") if type(job_response) is dict else None
                if type(http_status) is int and not 200 <= http_status < 300: raise LiveHTTPStatusError(http_status)
                job = job_response["body"]
                if type(job) is not dict or job.get("jobId") != job_id or job.get("queryId") != query_id:
                    raise LiveContractError("async_job_identity_mismatch")
                state = job.get("state", job.get("status"))
                if state == "SUCCEEDED": break
                if state in ("FAILED", "CANCELLED", "TIMED_OUT", "INTERRUPTED"):
                    outcome = "failed"
                    break
                if state not in ("PENDING", "QUEUED", "RUNNING"):
                    raise LiveContractError("async_job_state_unknown")
                if polls < self._experiment["plan"]["maxPollsPerQuery"]:
                    self.sleep(self._experiment["plan"]["pollIntervalSeconds"])
            if state == "SUCCEEDED":
                result_response = self._http("GET", f"/v1/query-results/{query_id}")
                evidence_response = self._http("GET", f"/v1/queries/{query_id}/evidence")
                for completed_response in (result_response, evidence_response):
                    http_status = completed_response.get("status") if type(completed_response) is dict else None
                    if type(http_status) is int and not 200 <= http_status < 300: raise LiveHTTPStatusError(http_status)
                result, evidence = result_response["body"], evidence_response["body"]
                if type(result) is not dict or result.get("queryId") != query_id or type(evidence) is not dict or evidence.get("queryId") != query_id or type(evidence.get("evidence")) is not list:
                    raise LiveContractError("async_result_or_evidence_identity_invalid")
                retrieval_stages = _validate_retrieval_result(result, mode) if self._phase == "E" else None
                result_hash, evidence_hash = _safe_sha_body(result), _safe_sha_body(evidence)
                outcome = "success" if retrieval_stages is None or retrieval_stages["modeOutcome"] == "COMPLETE" else "retrieval_stage_incomplete"
            elif state in ("FAILED", "CANCELLED", "TIMED_OUT", "INTERRUPTED"):
                outcome = "failed"
            else:
                outcome = "pending_poll_limit"
        except Exception as exc:
            outcome = "definitive_http_error" if isinstance(exc, LiveHTTPStatusError) else ("pending_unknown" if accepted else "uncertain_post_outcome")
            error_type = type(exc).__name__
        else:
            error_type = None
        row = {"logicalId": logical_id, "queryId": query["queryId"], "mode": mode, "warmup": warmup,
               "outcome": outcome, "logicalSuccess": outcome == "success", "jobIdSha256": hashlib.sha256(job_id.encode()).hexdigest() if job_id else None,
               "serverQueryIdSha256": hashlib.sha256(query_id.encode()).hexdigest() if query_id else None,
               "pollCount": polls, "resultSha256": result_hash, "evidenceSha256": evidence_hash,
               "retrievalStages": retrieval_stages,
               "latencySeconds": max(0.0, self.clock() - started), "physicalAttempts": self._http_local.attempts,
               "completedMonotonic": self.clock(),
               "httpStatuses": list(self._http_local.statuses), "httpStatus": http_status,
               "outcomeUncertain": outcome in ("uncertain_post_outcome", "pending_unknown"), "errorType": error_type, "atUtc": _utc()}
        with self._lock:
            self._rows.append(row)
            if not row["logicalSuccess"]:
                self._failures += 1
                budget = self._experiment["plan"]["maxFailures"]
                if self._failures >= max(1, budget): self._stop_admission.set()
        return row

    def _query_order(self, seed: int, cell: str) -> list[dict]:
        items = list(self._experiment["queries"])
        random.Random(seed ^ int(hashlib.sha256(cell.encode()).hexdigest()[:8], 16)).shuffle(items)
        return items

    def _http_cell(self, mode: str, concurrency: int, repetition: int, warmup: bool, duration: int, request_budget: int,
                   query_offset: int | None = None) -> list[dict]:
        cell = f"{mode}:{concurrency}:{repetition}:{'warmup' if warmup else 'measure'}"
        started = self.clock()
        started_utc = _utc()
        deadline = started + duration
        overall_deadline = min(deadline, started + self._remaining())
        last_admission = None
        cap_exhausted_while_open = False
        # D uses a reproducible cyclic allocation per repetition so multiple
        # small concurrency cells do not repeatedly sample overlapping shuffled prefixes.
        # Other phases retain the existing cell-specific seeded shuffle.
        queries = (self._experiment["queries"] if query_offset is not None else
                   self._query_order(self._experiment["plan"]["seed"], cell))
        rows_before = len(self._rows)
        pool = concurrent.futures.ThreadPoolExecutor(max_workers=concurrency)
        try:
            futures = set()
            next_idx = 0
            # Fill a bounded wave, then admit one replacement when each request completes.
            while (self.clock() < overall_deadline and not self._stop_admission.is_set()) or futures:
                if self.clock() < overall_deadline and not self._stop_admission.is_set() and request_budget > 0:
                    self._guard()
                while (not self._stop_admission.is_set() and request_budget > 0
                       and len(futures) < concurrency and self.clock() < overall_deadline):
                    query_index = (query_offset + next_idx) % len(queries) if query_offset is not None else next_idx % len(queries)
                    query = queries[query_index]; logical_id = f"{cell}:{next_idx}"
                    futures.add(pool.submit(self._record_http, logical_id, query, mode, warmup))
                    last_admission = self.clock()
                    next_idx += 1; request_budget -= 1
                if not futures:
                    if self._stop_admission.is_set() or self.clock() >= overall_deadline:
                        break
                    if request_budget <= 0:
                        cap_exhausted_while_open = self.clock() < deadline and self._remaining() > 0
                        remaining_window = min(deadline - self.clock(), self._remaining())
                        if remaining_window > 0:
                            self.sleep(remaining_window)
                        continue
                    break
                done, futures = concurrent.futures.wait(futures, timeout=max(0.0, min(.1, overall_deadline - self.clock())), return_when=concurrent.futures.FIRST_COMPLETED)
                for future in done: future.result()
            for future in futures: future.result()
        finally:
            pool.shutdown(wait=True, cancel_futures=False)
        completed = self.clock()
        rows = self._rows[rows_before:]
        for row in rows:
            row["completedWithinWindow"] = bool(not warmup and row.get("completedMonotonic", completed) <= overall_deadline)
            row.pop("completedMonotonic", None)
        observed_end = min(completed, overall_deadline)
        observed_interval = max(0.0, observed_end - started)
        last_admission_elapsed = max(0.0, ((last_admission if last_admission is not None else started) - started))
        cap_limited = cap_exhausted_while_open and not self._stop_admission.is_set()
        stop_reason = ("failure_stop" if self._stop_admission.is_set() else
                       "global_deadline" if completed >= overall_deadline and overall_deadline < deadline else
                       "request_cap_exhausted" if cap_limited else "window_end")
        self._cell_timings[cell] = {"startedAtUtc": started_utc, "endedAtUtc": _utc(), "requestedSeconds": duration,
            "admissionWindowSeconds": observed_interval, "lastAdmissionElapsedSeconds": last_admission_elapsed,
            "observedIntervalSeconds": observed_interval,
            "requestCapExhaustedBeforeDeadline": cap_limited, "admissionStopReason": stop_reason,
            "completionSpanSeconds": max(0.0, completed - started),
            "deadlineReached": completed >= deadline, "coverageComplete": completed >= deadline and not self._stop_admission.is_set()}
        return rows

    def _run_http(self) -> dict:
        plan = self._experiment["plan"]
        modes = plan["modes"]
        levels = plan["concurrency"]
        if "collect_service_metrics" in self.request.get("actions", []):
            preflight = self.session.collect_service_metrics()
            if type(preflight) is not dict or preflight.get("status") != "COMPLETE":
                raise LiveContractError("D_E_native_service_metrics_preflight_incomplete")
            preflight_values, preflight_samples = self._project_service_metrics(preflight, "D_E_preflight")
            if not getattr(self, "_de_table_binding_verified", False):
                raise LiveContractError("D_E_metrics_table_not_in_actual_service_configuration")
            self._http_calls = max(self._http_calls, getattr(self.session, "calls", 0))
            self._telemetry.append({"label": "D_E_preflight", "atUtc": _utc(), "samples": preflight_samples,
                "values": preflight_values, "missingMetrics": sorted(_required_metrics(self._phase) - set(preflight_values)),
                "resultSha256": _safe_sha_body(_canonical({"schema": preflight.get("schema"), "status": preflight.get("status"),
                    "capturedAtUtc": preflight.get("capturedAtUtc"), "services": preflight.get("services", [])}))})
        # Each D repetition must launch at least one full concurrency wave. The enclosing
        # approval and experiment request bind the absolute request ceiling.
        planned_cells = len(modes) * len(levels) * plan["repetitions"]
        minimum_total = 2 * plan["repetitions"] * sum(levels) * len(modes)
        if minimum_total > min(plan["maxLogicalRequests"], self.request["bounds"]["maxCalls"]):
            raise LiveContractError("approved_request_cap_cannot_cover_minimum_cells")
        remaining_requests = plan["maxLogicalRequests"]
        cells = []
        cell_specs = [(mode, concurrency, repetition) for mode in modes for concurrency in levels
                      for repetition in range(1, plan["repetitions"] + 1)]
        d_query_offsets = ({repetition: plan["seed"] + repetition - 1
                            for repetition in range(1, plan["repetitions"] + 1)} if self._phase == "D" else {})
        baseline_remaining = sum(2 * concurrency for _mode, concurrency, _rep in cell_specs)
        extra_remaining = max(0, remaining_requests - baseline_remaining)
        weight_remaining = sum(2 * concurrency for _mode, concurrency, _rep in cell_specs)
        for spec_index, (mode, concurrency, repetition) in enumerate(cell_specs):
            minimum_per_cell = concurrency
            weight = 2 * concurrency
            extra = extra_remaining if spec_index == len(cell_specs) - 1 else (extra_remaining * weight // max(1, weight_remaining))
            allocation = 2 * minimum_per_cell + extra
            extra_remaining -= extra; weight_remaining -= weight
            warm_budget = max(minimum_per_cell, int(allocation * plan["warmupSeconds"] / (plan["warmupSeconds"] + plan["measurementSeconds"])))
            warm_budget = min(warm_budget, allocation - minimum_per_cell)
            warm_offset = d_query_offsets.get(repetition)
            warm = self._http_cell(mode, concurrency, repetition, True, plan["warmupSeconds"], warm_budget,
                query_offset=warm_offset)
            if warm_offset is not None: d_query_offsets[repetition] += len(warm)
            remaining_requests -= len(warm)
            self._collect(f"{mode}:{concurrency}:{repetition}:pre-measure")
            measured_budget = max(0, min(allocation - len(warm), remaining_requests))
            measure_offset = d_query_offsets.get(repetition)
            measured = self._http_cell(mode, concurrency, repetition, False, plan["measurementSeconds"], measured_budget,
                query_offset=measure_offset)
            if measure_offset is not None: d_query_offsets[repetition] += len(measured)
            remaining_requests -= len(measured)
            telemetry = self._collect(f"{mode}:{concurrency}:{repetition}")
            cell_key = f"{mode}:{concurrency}:{repetition}:measure"
            measurement_timing = self._cell_timings[cell_key]
            warmup_timing = self._cell_timings[f"{mode}:{concurrency}:{repetition}:warmup"]
            latencies = [x["latencySeconds"] for x in measured if x["logicalSuccess"] and x.get("completedWithinWindow") and type(x["latencySeconds"]) in (int, float)]
            late_successes = sum(1 for x in measured if x["logicalSuccess"] and not x.get("completedWithinWindow"))
            metric_values = telemetry["values"]
            not_applicable = {}
            if self._phase == "E" and measured and all(row.get("logicalSuccess") for row in measured):
                stage_sets = [row.get("retrievalStages", {}).get("stages", []) for row in measured]
                if all(type(stages) is list and stages for stages in stage_sets):
                    if mode == "graph-only" and all(any(stage.get("stage") == "SemanticContextAgent" and
                            stage.get("status") == "Skipped" and stage.get("detailCode") == "mode-excluded:graph-only" for stage in stages)
                            for stages in stage_sets):
                        not_applicable["vector_latency_ms"] = "semantic retrieval explicitly excluded by every completed graph-only result"
                    if mode == "s3-vectors-only" and all(
                            {stage.get("stage") for stage in stages if stage.get("stage") in _GRAPH_RETRIEVAL_STAGES} == _GRAPH_RETRIEVAL_STAGES and
                            all(stage.get("status") == "Skipped" and stage.get("detailCode") == "mode-excluded:s3-vectors-only"
                                for stage in stages if stage.get("stage") in _GRAPH_RETRIEVAL_STAGES)
                            for stages in stage_sets):
                        not_applicable["neptune_latency_ms"] = "graph retrieval explicitly excluded by every completed vector-only result"
            service_telemetry = {
                "ecs": {**{key: metric_values.get(metric) for key, metric in (("desiredTasks", "ecs_desired_tasks"), ("runningTasks", "ecs_running_tasks"), ("cpuPercent", "ecs_cpu_percent"), ("memoryPercent", "ecs_memory_percent"))},
                    "cpuAggregation": "max_service_average_percent", "memoryAggregation": "max_service_average_percent"},
                "neptune": {"latencyMs": metric_values.get("neptune_latency_ms"), "status": "NOT_APPLICABLE" if "neptune_latency_ms" in not_applicable else "OBSERVED_OR_UNKNOWN"},
                "dynamodb": {"throttleEvents": metric_values.get("dynamodb_throttles"), "tableScope": self.request.get("deployment", {}).get("resources", {}).get("dynamodbMetricsTable"), "otherTableCoverage": "not_claimed"},
                "vector": {"latencyMs": metric_values.get("vector_latency_ms"), "status": "NOT_APPLICABLE" if "vector_latency_ms" in not_applicable else "OBSERVED_OR_UNKNOWN"},
                "llm": {"latencyMs": metric_values.get("llm_latency_ms")},
            }
            telemetry_summary = _metric_summary(telemetry)
            if not_applicable:
                telemetry_summary["missing"] = [metric for metric in telemetry_summary["missing"] if metric not in not_applicable]
                telemetry_summary["notApplicable"] = not_applicable
                telemetry_summary["missingReason"] = "not_exported_or_not_instrumented" if telemetry_summary["missing"] else None
            cells.append({"mode": mode, "concurrency": concurrency, "repetition": repetition,
                          "warmupRows": len(warm), "measuredRows": len(measured), "logicalSuccesses": len(latencies),
                          "logicalFailures": sum(1 for x in measured if not x["logicalSuccess"]), "lateSuccessesCensored": late_successes,
                          "p50Seconds": _quantile(latencies, .50), "p95Seconds": _quantile(latencies, .95),
                          "p99Seconds": _quantile(latencies, .99),
                          "measurementIntervalSeconds": plan["measurementSeconds"],
                          "measurementTiming": measurement_timing, "warmupTiming": warmup_timing,
                          "throughputDenominatorSeconds": measurement_timing["admissionWindowSeconds"],
                          "throughputSuccessPerSecond": len(latencies) / measurement_timing["admissionWindowSeconds"] if measurement_timing["admissionWindowSeconds"] > 0 else None,
                          "requiredServiceTelemetry": service_telemetry,
                          "nativeIntervalCoverage": getattr(self, "_last_de_interval_coverage", None),
                          "telemetry": telemetry_summary,
                          "telemetryMissingReason": "service-specific live telemetry is null when not exported"})
            if self._stop_admission.is_set(): raise LiveContractError("approved_failure_budget_reached")
        complete_cells = len(cells) == planned_cells and all(c["warmupRows"] > 0 and c["measuredRows"] > 0 and c["logicalFailures"] == 0 and not c["telemetry"]["missing"] and c["warmupTiming"]["coverageComplete"] and c["measurementTiming"]["coverageComplete"] for c in cells)
        status = ("PASS_MEASUREMENTS" if complete_cells else "INCOMPLETE_REQUIRED_HTTP_METRICS_OR_REQUESTS_MISSING")
        if self._phase == "E" and complete_cells:
            status = "INCOMPLETE_HUMAN_RATINGS_MISSING"
        return {"cells": cells, "plannedCellCount": planned_cells, "completedCellCount": len(cells), "status": status,
                "quality": {"relevanceJudgments": None, "generationRatings": None, "missingReason": "human ratings remain human-owned and were not supplied" if self._phase == "E" else "not_in_scope"}}

    def _run_batch(self) -> dict:
        plan = self._experiment["plan"]
        outputs = []
        required = _required_metrics(self._phase)
        rows = plan["jobRuns"]
        recipes = self.request["recipes"]
        describe_indices = [i for i, r in enumerate(recipes) if r.get("action") == "collect_emr" and r.get("service") == "emr" and r.get("operation") == "DescribeStep"]
        counter_heads = [i for i, r in enumerate(recipes) if r.get("action") == "collect_emr" and r.get("service") == "s3" and r.get("operation") == "HeadObject" and r.get("parameters", {}).get("key") == "$counterOutput"]
        counter_gets = [i for i, r in enumerate(recipes) if r.get("action") == "collect_emr" and r.get("service") == "s3" and r.get("operation") == "GetObject" and r.get("parameters", {}).get("key") == "$counterOutput"]
        manifest_heads = [i for i, r in enumerate(recipes) if r.get("service") == "s3" and r.get("operation") == "HeadObject" and r.get("parameters", {}).get("key") == "$sparkNativeManifest"]
        manifest_gets = [i for i, r in enumerate(recipes) if r.get("service") == "s3" and r.get("operation") == "GetObject" and r.get("parameters", {}).get("key") == "$sparkNativeManifest"]
        event_heads = [i for i, r in enumerate(recipes) if r.get("service") == "s3" and r.get("operation") == "HeadObject" and r.get("parameters", {}).get("key") == "$sparkEventLog"]
        event_gets = [i for i, r in enumerate(recipes) if r.get("service") == "s3" and r.get("operation") == "GetObject" and r.get("parameters", {}).get("key") == "$sparkEventLog"]
        resources = self.request.get("deployment", {}).get("resources", {})
        if type(resources) is not dict:
            raise LiveContractError("A_B_deployment_resources_invalid")
        request_map_key, template_map_key = "phase6ExecutionRequestsJson", "phase6TemplateDocumentsJson"
        template_mode = request_map_key in resources or template_map_key in resources
        if template_mode and not (request_map_key in resources and template_map_key in resources):
            raise LiveContractError("A_B_phase6_template_map_pair_required")
        derivation_heads = [i for i, r in enumerate(recipes) if r.get("service") == "s3" and
            r.get("action") == "collect_emr" and r.get("operation") == "HeadObject" and
            r.get("parameters", {}).get("key") == "$sparkDerivationReceipt"]
        derivation_gets = [i for i, r in enumerate(recipes) if r.get("service") == "s3" and
            r.get("action") == "collect_emr" and r.get("operation") == "GetObject" and
            r.get("parameters", {}).get("key") == "$sparkDerivationReceipt"]
        groups = (counter_heads, counter_gets, manifest_heads, manifest_gets, event_heads, event_gets)
        if (any(len(group) != len(rows) for group in groups) or len(describe_indices) != 1 or
                (template_mode and any(len(group) != len(rows) for group in (derivation_heads, derivation_gets))) or
                (not template_mode and (derivation_heads or derivation_gets))):
            raise LiveContractError("A_B_native_reader_recipe_matrix_invalid")
        all_reader_indices = [index for group in (*groups, derivation_heads, derivation_gets) for index in group]
        if (any(type(index) is not int or index < 0 or index >= len(recipes) for index in all_reader_indices) or
                len(set(all_reader_indices)) != len(all_reader_indices)):
            raise LiveContractError("A_B_native_reader_recipe_indices_invalid")
        describe_index = describe_indices[0]

        def poll_step(step_id: str, label: str) -> tuple[dict, str]:
            step = {}
            state = None
            for poll in range(min(self.request["bounds"]["maxPolls"], recipes[describe_index]["maxCalls"])):
                response = self._call_recipe_index(describe_index, overrides={"stepId": step_id})
                step = response.get("Step", {}) if type(response) is dict else {}
                state_row = step.get("Status", {}) if type(step) is dict else {}
                state = state_row.get("State") if type(state_row) is dict else state_row
                self._collect(f"{label}:{poll + 1}")
                if state in ("COMPLETED", "FAILED", "CANCELLED", "INTERRUPTED"):
                    break
                remaining = self._remaining()
                if remaining <= 0:
                    break
                self.sleep(min(self.request["bounds"]["timeoutSeconds"], remaining))
            return step, state

        def duration_of(step: dict) -> float | None:
            timeline = step.get("Status", {}).get("Timeline", {}) if type(step) is dict else {}
            start, end = timeline.get("StartDateTime"), timeline.get("EndDateTime")
            try:
                start_dt = start if hasattr(start, "timestamp") else datetime.fromisoformat(str(start).replace("Z", "+00:00"))
                end_dt = end if hasattr(end, "timestamp") else datetime.fromisoformat(str(end).replace("Z", "+00:00"))
                value = (end_dt - start_dt).total_seconds()
                return value if value >= 0 else None
            except (TypeError, ValueError):
                return None

        for repetition, row in enumerate(rows, 1):
            hadoop_attempt = {"jobRunIndex": repetition - 1, "runId": row["runId"], "stage": "hadoop",
                "submitRecipeIndex": row["hadoopSubmitRecipeIndex"], "submission": "ATTEMPTING_UNKNOWN",
                "stepId": None, "state": None}
            self._batch_attempts.append(hadoop_attempt)
            hadoop_started = self._call_recipe_index(row["hadoopSubmitRecipeIndex"])
            hadoop_ids = hadoop_started.get("StepIds") if type(hadoop_started) is dict else None
            if type(hadoop_ids) is not list or len(hadoop_ids) != 1 or type(hadoop_ids[0]) is not str:
                raise LiveContractError("hadoop_step_identity_missing_or_ambiguous")
            hadoop_step_id = hadoop_ids[0]
            hadoop_attempt.update({"submission": "STEP_ID_OBSERVED", "stepId": hadoop_step_id})
            hadoop_step, hadoop_state = poll_step(hadoop_step_id, f"{self._phase}:{repetition}:hadoop")
            hadoop_attempt["state"] = hadoop_state
            if hadoop_state != "COMPLETED":
                raise LiveContractError("hadoop_job_incomplete_or_failed")
            if not template_mode:
                counter_report = self.session.read_counter_report(step_id=hadoop_step_id,
                    head_recipe_index=counter_heads[repetition - 1], get_recipe_index=counter_gets[repetition - 1],
                    job_run_index=repetition - 1)
                self._http_calls = max(self._http_calls, getattr(self.session, "calls", 0))
                counter_projection = _project_native_counter_report(counter_report, plan["metricProjection"],
                    native_mode=_uses_paired_native_emr_telemetry(self.request, plan, self._experiment.get("actions", {})))

            spark_attempt = {"jobRunIndex": repetition - 1, "runId": row["runId"], "stage": "spark",
                "submitRecipeIndex": row["sparkSubmitRecipeIndex"], "submission": "ATTEMPTING_UNKNOWN",
                "stepId": None, "state": None}
            self._batch_attempts.append(spark_attempt)
            spark_started = self._call_recipe_index(row["sparkSubmitRecipeIndex"])
            spark_ids = spark_started.get("StepIds") if type(spark_started) is dict else None
            if type(spark_ids) is not list or len(spark_ids) != 1 or type(spark_ids[0]) is not str:
                raise LiveContractError("spark_step_identity_missing_or_ambiguous")
            spark_step_id = spark_ids[0]
            spark_attempt.update({"submission": "STEP_ID_OBSERVED", "stepId": spark_step_id})
            spark_step, spark_state = poll_step(spark_step_id, f"{self._phase}:{repetition}:spark")
            spark_attempt["state"] = spark_state
            if spark_state != "COMPLETED":
                raise LiveContractError("spark_job_incomplete_or_failed")
            if template_mode:
                counter_report = self.session.read_counter_report(step_id=hadoop_step_id,
                    head_recipe_index=counter_heads[repetition - 1], get_recipe_index=counter_gets[repetition - 1],
                    job_run_index=repetition - 1)
                self._http_calls = max(self._http_calls, getattr(self.session, "calls", 0))
                counter_projection = _project_native_counter_report(counter_report, plan["metricProjection"],
                    native_mode=_uses_paired_native_emr_telemetry(self.request, plan, self._experiment.get("actions", {})))
            spark_reader_args = dict(step_id=spark_step_id,
                manifest_head_recipe_index=manifest_heads[repetition - 1], manifest_get_recipe_index=manifest_gets[repetition - 1],
                event_head_recipe_index=event_heads[repetition - 1], event_get_recipe_index=event_gets[repetition - 1],
                job_run_index=repetition - 1)
            if template_mode:
                spark_reader_args.update(derivation_head_recipe_index=derivation_heads[repetition - 1],
                    derivation_get_recipe_index=derivation_gets[repetition - 1])
            spark_report = self.session.read_spark_event_log(**spark_reader_args)
            self._http_calls = max(self._http_calls, getattr(self.session, "calls", 0))
            native_batch = {"status": "INCOMPLETE_NATIVE_BATCH_BINDING_MISSING",
                "claimLimit": "Existing counter/event-log metrics do not prove all eleven logical outputs."}
            native_mode = plan.get("nativeBatchMode", "required")
            if native_mode == "legacy-diagnostic":
                native_batch = {"status": "LEGACY_DIAGNOSTIC_NOT_CLOUD_SUCCESS",
                    "claimLimit": "Legacy counters and Spark event metrics do not certify all eleven logical outputs."}
            native_specs = plan.get("nativeBatches")
            if self._phase in ("A", "B") and native_mode == "required" and type(native_specs) is list and len(native_specs) == len(rows):
                spec = native_specs[repetition - 1]
                artifact_dir = Path(self.session.output) / "native-batches" / f"run-{repetition:02d}"
                phase12_path = str(ROOT / "scripts" / "phase12")
                if phase12_path not in sys.path: sys.path.insert(0, phase12_path)
                import native_batch_receipt as native_producer
                try:
                    derived_inputs = spark_report.get("derivedInputs") if type(spark_report) is dict else None
                    expected_authority = None
                    if template_mode:
                        if type(derived_inputs) is not dict:
                            raise LiveContractError("A_B_phase6_validated_derived_inputs_missing")
                        expected_authority = _expected_phase6_receipt_authority(self.request, row)
                        _validated_derived_inputs(derived_inputs, row, plan_path=spec["planPath"],
                            expected_authority=expected_authority)
                    native_batch = collect_completed_batch_run(self.session, spec,
                        job_run_index=repetition - 1, hadoop_step_id=hadoop_step_id, spark_step_id=spark_step_id,
                        run_id=row["runId"], execution_id=row["executionId"], source_commit=row["sourceCommit"],
                        candidate_sha256=row["candidateSha256"], native_root=artifact_dir / "native",
                        archive=artifact_dir / "archive", receipt=artifact_dir / "receipt.json", producer=native_producer,
                        **({"derived_inputs": derived_inputs, "expected_authority": expected_authority}
                           if template_mode else {}))
                except NativeArchiveError as exc:
                    native_batch = {"status": "INCOMPLETE_NATIVE_BATCH_REJECTED", "errorCode": str(exc),
                        "claimLimit": "The Phase 12 producer did not accept a complete eleven-contract local archive."}
                except LiveContractError as exc:
                    native_batch = {"status": "INCOMPLETE_NATIVE_BATCH_REJECTED", "errorCode": str(exc),
                        "claimLimit": "Template-derived native inputs failed closed before Phase 12 production."}
                native_batch["receiptPath"] = str(artifact_dir / "receipt.json") if (artifact_dir / "receipt.json").is_file() else None
            spark_aliases = {"tasks": "spark_tasks", "failedTasks": "failures"}
            spark_values = {}
            for native, metric in spark_aliases.items():
                item = spark_report.get("measurements", {}).get(native) if type(spark_report) is dict else None
                if type(item) is dict and item.get("status") == "OBSERVED" and type(item.get("value")) is int and item["value"] >= 0:
                    spark_values[metric] = item["value"]
            telemetry_values = {}
            for item in self._telemetry:
                if item.get("label", "").startswith((f"{self._phase}:{repetition}:hadoop:", f"{self._phase}:{repetition}:spark:")):
                    telemetry_values.update(item.get("values", {}))
            combined_values = dict(telemetry_values)
            combined_values.update(counter_projection["values"])
            combined_values.update(spark_values)
            missing_metrics = sorted(required - set(combined_values))
            hadoop_duration, spark_duration = duration_of(hadoop_step), duration_of(spark_step)
            outputs.append({"repetition": repetition, "runId": row["runId"],
                "hadoopStepIdSha256": hashlib.sha256(hadoop_step_id.encode()).hexdigest(),
                "sparkStepIdSha256": hashlib.sha256(spark_step_id.encode()).hexdigest(),
                "hadoopState": hadoop_state, "sparkState": spark_state,
                "hadoopDurationSeconds": hadoop_duration, "sparkDurationSeconds": spark_duration,
                "durationSeconds": hadoop_duration + spark_duration if hadoop_duration is not None and spark_duration is not None else None,
                "metrics": combined_values, "missingMetrics": missing_metrics,
                "nativeCounterReport": counter_report,
                "nativeBatchReceipt": {key: native_batch.get(key) for key in
                    ("status", "trust", "pages", "objectCount", "bytes", "selectedRecordCount",
                     "receiptSha256", "logicalJobCount", "receiptPath", "claimLimit", "errorCode", "derivedPlan")},
                "sparkEventLog": {key: spark_report.get(key) for key in ("status", "applicationId", "eventCount", "eventLogBytes", "eventLogSha256", "nativeManifestSha256", "nativeManifestVersionId", "eventLogVersionId", "eventLogReceiptSha256", "measurements") if type(spark_report) is dict}})
        scale = _capacity_summary(self._telemetry)
        native_complete = len(outputs) == len(rows) and all(item["nativeBatchReceipt"].get("status") == "COMPLETE_LOCAL_ARCHIVE" and
            item["nativeBatchReceipt"].get("logicalJobCount") == 11 for item in outputs)
        core_metrics_complete = len(outputs) == len(rows) and all(not item["missingMetrics"] and item["durationSeconds"] is not None and
            item["sparkEventLog"].get("status") == "COMPLETE" for item in outputs)
        metrics_complete = core_metrics_complete and native_complete
        if self._phase == "B" and not (scale["scaleOutObserved"] and scale["scaleInObserved"]):
            return {"runs": outputs, "capacity": scale, "status": "INCOMPLETE_NO_SCALE_OUT_AND_IN_EVIDENCE"}
        if plan.get("nativeBatchMode") == "legacy-diagnostic":
            status = "LEGACY_DIAGNOSTIC_NOT_CLOUD_SUCCESS" if core_metrics_complete else "INCOMPLETE_REQUIRED_JOB_COUNTERS_MISSING"
        else:
            status = "PASS_MEASUREMENTS" if metrics_complete else (
                "INCOMPLETE_NATIVE_BATCH_ARCHIVE_MISSING" if not native_complete else "INCOMPLETE_REQUIRED_JOB_COUNTERS_MISSING")
        return {"runs": outputs, "capacity": scale,
                "status": status,
                "estimatedCost": {"value": None, "missingReason": "price source and observed resource quantities are not bound"}}

    def _run_backlog(self) -> dict:
        # The Session checks the cached live worker configuration, including the
        # default-off semantic bridge and all accepted model/source/run bindings.
        self.session.require_semantic_chunk_ingestion(
            model_sha256=self._experiment["bindings"]["modelSha256"],
            embedding_settings_sha256=self._experiment["bindings"]["embeddingSettingsSha256"])
        plan = self._experiment["plan"]
        source_index, dlq_index = plan["queueRecipeIndex"], plan["dlqRecipeIndex"]
        queue_recipe = self.request["recipes"][source_index]
        dlq_recipe = self.request["recipes"][dlq_index]
        source_state = self._call_recipe_index(source_index)
        dlq_state = self._call_recipe_index(dlq_index)
        queue_binding = _validate_c_queue_attributes(source_state, dlq_state, self.request, source_index, dlq_index)
        # Capture native completion counters before admission. A later counter
        # value is a worker observation, not proof that every submitted chunk
        # produced a distinct vector.
        baseline = self._collect(self._experiment.get("actions", {})["telemetry"])
        baseline_completed = baseline.get("values", {}).get("embedding_completed")
        baseline_skips = baseline.get("values", {}).get("embedding_idempotent_skips")
        if any(type(baseline.get("values", {}).get(metric)) is not int for metric in
                ("embedding_active", "embedding_completed", "embedding_retries", "embedding_idempotent_skips")):
            raise LiveContractError("C_native_worker_counter_baseline_unknown_before_enqueue")
        enqueued = 0
        for recipe_index in self._experiment["plan"]["chunkRecipeIndices"]:
            receipt = self._call_recipe_index(recipe_index)
            if type(receipt) is not dict or not receipt.get("MessageId"):
                raise LiveContractError("C_chunk_send_receipt_missing")
            enqueued += 1
        samples = []
        deadline = min(self._started + 600, self.session.budget.deadline)
        drained = False
        for index in range(min(plan["maxPolls"], self.request["bounds"]["maxPolls"])):
            if self.clock() >= deadline: break
            queue_state = self._call_recipe_index(source_index)
            dlq_state = self._call_recipe_index(dlq_index)
            telemetry = self._collect(self._experiment.get("actions", {})["telemetry"])
            queue_samples = _project_observations(queue_recipe, queue_state, {})
            dlq_samples = _project_observations(dlq_recipe, dlq_state, {})
            for row in queue_samples:
                if row["value"] is not None:
                    telemetry["values"][row["metric"]] = row["value"]
            telemetry["samples"].extend(queue_samples + dlq_samples)
            dlq_attrs = dlq_state.get("Attributes", {}) if type(dlq_state) is dict else {}
            dlq_count = _sqs_attribute_count(dlq_attrs, "ApproximateNumberOfMessages")
            if dlq_count is not None: telemetry["values"]["embedding_dlq"] = dlq_count
            telemetry["missingMetrics"] = sorted(_required_metrics(self._phase) - set(telemetry["values"]))
            sample = _queue_sample({"observations": {"queue": queue_samples}}, telemetry["values"])
            if sample is None:
                samples.append({"atUtc": _utc(), "backlog": None, "active": None, "missingReason": "queue_or_worker_metric_not_exported"})
                drained = False
            else:
                native_counter_coverage = {row.get("metric"): row.get("counterCoverage") for row in telemetry.get("samples", [])
                    if type(row) is dict and row.get("metric") in ("embedding_completed", "embedding_retries", "embedding_idempotent_skips")}
                sample.update({"atUtc": _utc(), "dlq": dlq_count,
                    "idempotentSkips": telemetry["values"].get("embedding_idempotent_skips"),
                    "counterCoverage": native_counter_coverage})
                samples.append(sample)
                drained = len(samples) >= 2 and all(
                    type(s.get("backlog")) is int and type(s.get("inflight")) is int and type(s.get("delayed")) is int
                    and type(s.get("active")) is int
                    and s["backlog"] == s["inflight"] == s["delayed"] == s["active"] == 0
                    for s in samples[-2:])
            # Keep sampling after the queue first drains so scale-out and
            # scale-in are both observed in the actual desired/running series.
            scale_observation = _observed_worker_scale(samples)
            if drained and scale_observation["scaleOutObserved"] and scale_observation["scaleInObserved"]: break
            self.sleep(min(self._experiment["plan"]["pollIntervalSeconds"], max(0, deadline - self.clock())))
        metrics_complete = bool(samples) and type(baseline_completed) is int and type(baseline_skips) is int and all(
            all(type(sample.get(k)) is int for k in ("backlog", "inflight", "delayed", "active", "desired", "running", "completed", "retries", "idempotentSkips", "dlq"))
            for sample in samples)
        completion_delta = retry_delta = skip_delta = physical_ack_evidence = None
        if metrics_complete:
            completion_delta = samples[-1]["completed"] - baseline_completed
            retry_delta = samples[-1]["retries"]
            skip_delta = samples[-1]["idempotentSkips"] - baseline_skips
            physical_ack_evidence = completion_delta + skip_delta
            metrics_complete = completion_delta >= 0 and retry_delta >= 0 and skip_delta >= 0 and physical_ack_evidence >= 100
        scale = _observed_worker_scale(samples)
        fully_observed = drained and metrics_complete and scale["scaleOutObserved"] and scale["scaleInObserved"]
        counter_coverage = samples[-1].get("counterCoverage", {}) if samples else {}
        counter_coverage = {metric: counter_coverage.get(metric) for metric in
            ("embedding_completed", "embedding_retries", "embedding_idempotent_skips")}
        return {"samples": samples, "logicalChunksSubmitted": enqueued, "sendReceiptsObserved": enqueued,
                "queueBinding": queue_binding, "baselineDlqVisibleApproximate": queue_binding["dlqVisibleApproximate"],
                "drained": drained,
                "semanticChunkCapabilityVerified": True,
                "workerScale": scale, "baselineCompletedCounter": baseline_completed,
                "observedCompletedCounterDelta": completion_delta,
                "observedRetryCounterDelta": retry_delta, "baselineIdempotentSkipCounter": baseline_skips,
                "observedIdempotentSkipCounterDelta": skip_delta, "completedPlusIdempotentSkips": physical_ack_evidence,
                "nativeCounterCoverage": counter_coverage,
                "completionCounterMeaning": "native per-task counter deltas; not distinct logical vectors or semantic quality proof",
                "status": "PASS_MEASUREMENTS" if fully_observed else "INCOMPLETE_BACKLOG_SCALE_OR_METRICS_MISSING",
                "missingRequiredMetrics": [] if metrics_complete else ["native_counter_baseline_or_complete_100_ack_evidence", "embedding_retries", "embedding_idempotent_skips", "embedding_dlq"]}

    def _run_failure(self) -> dict:
        p = self._experiment["plan"]
        path = p["sentinelPath"]
        queue_capability = getattr(self.session, "require_isolated_queue_redrive", None)
        if not callable(queue_capability):
            raise LiveContractError("F_isolated_queue_redrive_capability_unavailable")
        queue_binding = queue_capability()
        queue_binding_observed_at = _utc()
        if type(queue_binding) is not dict or queue_binding.get("status") != "VERIFIED":
            raise LiveContractError("F_isolated_queue_redrive_not_verified")
        source_baseline = queue_binding.get("sourceBaseline")
        dlq_baseline = queue_binding.get("dlqBaseline")
        queue_count_names = ("ApproximateNumberOfMessages", "ApproximateNumberOfMessagesNotVisible", "ApproximateNumberOfMessagesDelayed")
        if any(type(counts) is not dict or any(type(counts.get(name)) is not int or counts[name] != 0 for name in queue_count_names)
               for counts in (source_baseline, dlq_baseline)):
            raise LiveContractError("F_isolated_source_and_dlq_must_be_observed_empty_before_injection")
        visibility_seconds = queue_binding.get("workerQueueVisibilitySeconds")
        if type(visibility_seconds) is not int or not 1 <= visibility_seconds <= 43_200:
            raise LiveContractError("F_verified_worker_visibility_timeout_missing_or_out_of_bounds")
        minimum_observation = queue_binding["maxReceiveCount"] * visibility_seconds + p["pollIntervalSeconds"]
        if (p["maxObservationSeconds"] < minimum_observation or
            max(0, p["maxPolls"] - 1) * p["pollIntervalSeconds"] < minimum_observation):
            raise LiveContractError("F_observation_budget_below_verified_redrive_visibility_window")
        # Capture the actual worker poison-counter baseline before injection.
        counter_before = self._collect(self._experiment.get("actions", {})["telemetry"])
        before_sample = next((row for row in counter_before.get("samples", []) if row.get("metric") == "failure_poison_counter_total"), None)
        if (type(before_sample) is not dict or before_sample.get("taskCoverageComplete") is not True or
            type(before_sample.get("counterTasks")) is not list or not before_sample["counterTasks"]):
            raise LiveContractError("F_native_worker_poison_counter_baseline_unknown")
        before_tasks = {row["taskArnSha256"]: row["value"] for row in before_sample["counterTasks"]
            if type(row) is dict and type(row.get("taskArnSha256")) is str and type(row.get("value")) is int and row["value"] >= 0}
        if len(before_tasks) != len(before_sample["counterTasks"]):
            raise LiveContractError("F_native_worker_poison_counter_baseline_invalid")
        # Resolve one baseline logical query before poison injection. Never retry
        # an uncertain POST; each logical operation has its own approved key.
        baseline_sentinel = self._resolve_sentinel(path, p["sentinelPayload"], p["sentinelBusinessKey"], p["maxPollsPerSentinel"])
        receive_index = p["dlqReceiveRecipeIndex"]
        baseline = self._call_recipe_index(receive_index)
        baseline_ids = _message_hashes(baseline)
        if hashlib.sha256(p["poisonBody"].encode()).hexdigest() in baseline_ids:
            raise LiveContractError("F_poison_already_present_before_injection")
        # One append only. The content hash is frozen and the approved recipe owns exact FIFO target.
        appended = self._call_recipe(self._experiment.get("actions", {})["append"])
        if not isinstance(appended, dict): raise LiveContractError("F_poison_append_receipt_invalid")
        samples = []; arrived = False; end = min(self.clock() + p["maxObservationSeconds"], self.session.budget.deadline)
        for poll in range(p["maxPolls"]):
            if self.clock() >= end: break
            result = self._call_recipe_index(receive_index)
            found = _message_hashes(result)
            arrival = sorted(found - baseline_ids)
            samples.append({"poll": poll + 1, "atUtc": _utc(), "poisonObserved": hashlib.sha256(p["poisonBody"].encode()).hexdigest() in arrival,
                            "messageCount": len(found), "poisonBodySha256": hashlib.sha256(p["poisonBody"].encode()).hexdigest()})
            if samples[-1]["poisonObserved"]:
                arrived = True; break
            self.sleep(min(p["pollIntervalSeconds"], max(0, end - self.clock())))
        recovery = None; replay = None; recovery_stable = False
        if arrived:
            # Post a fresh logical operation only after observing this poison in
            # the DLQ. Then replay that operation's key after its terminal result.
            recovery = self._resolve_sentinel(path, p["recoveryPayload"], p["recoveryBusinessKey"], p["maxPollsPerSentinel"])
            replay = self._resolve_sentinel(path, p["recoveryPayload"], p["recoveryBusinessKey"], p["maxPollsPerSentinel"])
            recovery_stable = recovery == replay
        counter_after = self._collect(self._experiment.get("actions", {})["telemetry"])
        after_sample = next((row for row in counter_after.get("samples", []) if row.get("metric") == "failure_poison_counter_total"), None)
        after_tasks = {row["taskArnSha256"]: row["value"] for row in after_sample.get("counterTasks", [])
            if type(row) is dict and type(row.get("taskArnSha256")) is str and type(row.get("value")) is int and row["value"] >= 0} if type(after_sample) is dict else {}
        worker_receive_delta = None
        if (type(after_sample) is dict and after_sample.get("taskCoverageComplete") is True and
            set(after_tasks) == set(before_tasks) and len(after_tasks) == len(after_sample.get("counterTasks", [])) and
            all(after_tasks[task_id] >= before_tasks[task_id] for task_id in before_tasks)):
            worker_receive_delta = sum(after_tasks[task_id] - before_tasks[task_id] for task_id in before_tasks)
        logical_operations = 1 + (1 if recovery is not None else 0)
        visible = source_baseline.get("ApproximateNumberOfMessages")
        inflight = source_baseline.get("ApproximateNumberOfMessagesNotVisible")
        observed_poison_count = 1 if arrived else 0
        metric_values = {"logical_operations": logical_operations, "physical_attempts": self._attempts,
            "dead_letter_count": observed_poison_count, "sqs_visible": visible, "sqs_inflight": inflight,
            "worker_poison_receive_delta": worker_receive_delta}
        metric_sources = {"logical_operations": "observed_unique_business_operations_in_async_flow",
            "physical_attempts": "LiveRunner HTTP request dispatch counter",
            "worker_poison_receive_delta": "paired same-task native scholarchain_mixed_queue_poison_total delta before injection and after poison arrival/recovery",
            "dead_letter_count": "unique target poison-body hash observed via exact DLQ ReceiveMessage recipe; not DLQ queue depth",
            "sqs_visible": "source queue ApproximateNumberOfMessages from verified GetQueueAttributes baseline before injection",
            "sqs_inflight": "source queue ApproximateNumberOfMessagesNotVisible from verified GetQueueAttributes baseline before injection"}
        telemetry_samples = [{"atUtc": queue_binding_observed_at if name in ("sqs_visible", "sqs_inflight") else _utc(),
            "metric": name, "unit": _METRIC_UNITS[name], "value": value,
            "missingReason": None if type(value) is int and value >= 0 else "native_observation_missing_or_invalid",
            "source": metric_sources[name],
            "observationTiming": "BASELINE_CAPTURE_BEFORE_INJECTION" if name in ("sqs_visible", "sqs_inflight") else "OBSERVED_DURING_RUN"}
            for name, value in metric_values.items()]
        required_receive_delta = queue_binding["maxReceiveCount"]
        receive_observed = type(worker_receive_delta) is int and worker_receive_delta == required_receive_delta
        unexpected_receive_count = type(worker_receive_delta) is int and worker_receive_delta > required_receive_delta
        missing_metrics = sorted(name for name in _required_metrics("F") if type(metric_values.get(name)) is not int or metric_values[name] < 0)
        if not receive_observed:
            missing_metrics.append("worker_poison_receive_delta_unexpectedly_above_redrive_maximum" if unexpected_receive_count else
                "worker_poison_receive_delta_below_redrive_threshold_or_coverage_unknown")
        telemetry = {"label": "failure-recovery-observations", "values": metric_values, "samples": telemetry_samples,
            "sourceQueueObservationTiming": "BASELINE_CAPTURE_BEFORE_INJECTION",
            "sourceQueueClientObservedAtUtc": queue_binding_observed_at,
            "sourceQueueNativeTimestamp": "not supplied by GetQueueAttributes response",
            "missingMetrics": missing_metrics, "missingReason": None if not missing_metrics else "native_queue_or_worker_counter_observation_missing"}
        telemetry_complete = not missing_metrics
        return {"sentinel": {"logicalOperations": logical_operations, "postAttempts": 1 if not arrived else 3,
                             "allPhysicalHttpAttempts": self._attempts,
                             "baselineBusinessKeySha256": hashlib.sha256(p["sentinelBusinessKey"].encode()).hexdigest(),
                             "recoveryBusinessKeySha256": hashlib.sha256(p["recoveryBusinessKey"].encode()).hexdigest(),
                             "baseline": baseline_sentinel, "recovery": recovery, "replay": replay,
                             "sameKeyStableIdentity": recovery_stable},
                "poisonAppendCount": 1, "dlqPolls": samples, "actualDlqArrivalObserved": arrived,
                "observedDeadLetterPoisonCount": observed_poison_count,
                "deadLetterCountMeaning": "unique matching poison-body hashes observed in bounded DLQ receive responses, not total approximate DLQ queue depth",
                "observedWorkerPoisonReceiveDelta": worker_receive_delta,
                "workerReceiveDeltaCoverageComplete": receive_observed,
                "workerReceiveDeltaExceedsDeclaredMaximum": unexpected_receive_count,
                "workerReceiveDeltaMissingReason": None if receive_observed else "native per-task poison counter baseline/final series missing, reset, task changed, or below required retry evidence; maxReceiveCount is policy, not evidence of receives",
                "isolatedQueueRedrive": queue_binding,
                "physicalReceiveLimit": p["expectedPhysicalReceivesMaximum"],
                "verifiedWorkerVisibilitySeconds": visibility_seconds,
                "minimumObservationSecondsForConfiguredRedrive": minimum_observation,
                "telemetry": telemetry, "telemetryComplete": telemetry_complete,
                "status": "PASS_MEASUREMENTS" if arrived and recovery_stable and telemetry_complete and receive_observed else
                    ("INCOMPLETE_RECOVERY_OR_TELEMETRY_EVIDENCE" if arrived else "FAILED_OR_BLOCKED_NO_DLQ_ARRIVAL")}

    def _resolve_sentinel(self, path: str, payload: dict, key: str, max_polls: int) -> dict:
        """Resolve a sentinel through the async service contract before replaying its key."""
        ack = self._http("POST", path, payload, key=key)
        if type(ack) is not dict or type(ack.get("status")) is not int or not 200 <= ack["status"] < 300:
            raise LiveHTTPStatusError(ack.get("status") if type(ack) is dict and type(ack.get("status")) is int else 599)
        body = ack.get("body")
        if type(body) is not dict or body.get("mode") != "asynchronous" or body.get("status") not in ("QUEUED", "RUNNING", "SUCCEEDED", "FAILED", "UNCERTAIN"):
            raise LiveContractError("F_sentinel_async_ack_invalid")
        job_id, query_id = body.get("jobId"), body.get("queryId")
        if type(job_id) is not str or not re.fullmatch(r"job-[0-9a-f-]{36}", job_id) or type(query_id) is not str or not re.fullmatch(r"query:[a-z][a-z0-9_-]{0,31}:[0-9a-f]{64}", query_id):
            raise LiveContractError("F_sentinel_async_identity_invalid")
        state = None
        for index in range(max_polls):
            job_response = self._http("GET", f"/v1/jobs/{job_id}")
            if type(job_response) is not dict or type(job_response.get("status")) is not int or not 200 <= job_response["status"] < 300:
                raise LiveHTTPStatusError(job_response.get("status") if type(job_response) is dict and type(job_response.get("status")) is int else 599)
            job = job_response.get("body")
            if type(job) is not dict or job.get("jobId") != job_id or job.get("queryId") != query_id:
                raise LiveContractError("F_sentinel_job_identity_mismatch")
            state = job.get("state", job.get("status"))
            if state in ("SUCCEEDED", "FAILED", "CANCELLED", "TIMED_OUT", "INTERRUPTED"): break
            if state not in ("PENDING", "QUEUED", "RUNNING"): raise LiveContractError("F_sentinel_job_state_unknown")
            if index + 1 < max_polls: self.sleep(min(1, self._remaining()))
        if state != "SUCCEEDED": raise LiveContractError("F_sentinel_not_resolved_before_replay")
        result_response = self._http("GET", f"/v1/query-results/{query_id}")
        evidence_response = self._http("GET", f"/v1/queries/{query_id}/evidence")
        for response in (result_response, evidence_response):
            if type(response) is not dict or type(response.get("status")) is not int or not 200 <= response["status"] < 300:
                raise LiveHTTPStatusError(response.get("status") if type(response) is dict and type(response.get("status")) is int else 599)
        result, evidence = result_response.get("body"), evidence_response.get("body")
        if type(result) is not dict or result.get("queryId") != query_id or type(evidence) is not dict or evidence.get("queryId") != query_id:
            raise LiveContractError("F_sentinel_result_evidence_invalid")
        return {"jobId": job_id, "queryId": query_id,
                "resultSha256": hashlib.sha256(_canonical(result)).hexdigest(),
                "evidenceSha256": hashlib.sha256(_canonical(evidence)).hexdigest()}

    def run(self) -> dict:
        error = None
        primary_error = None
        status = "INCOMPLETE"
        result = None
        try:
            identity = self.session.verify_identity()
            with self._lock:
                self._http_calls = max(self._http_calls, getattr(self.session, "calls", 0))
            if self._phase in ("D", "E"): result = self._run_http()
            elif self._phase in ("A", "B"): result = self._run_batch()
            elif self._phase == "C": result = self._run_backlog()
            else: result = self._run_failure()
            status = result.get("status", "INCOMPLETE")
        except BaseException as exc:
            primary_error = exc
            error = {"type": type(exc).__name__, "reason": str(exc)}
            status = "INTERRUPTED" if isinstance(exc, KeyboardInterrupt) else "FAILED_OR_INCOMPLETE"
        designation = getattr(self.session, "executionDesignation", "OFFLINE_MOCKED_LIVE_PATH")
        raw = {"schema": RAW_SCHEMA, "designation": "LIVE DATA" if designation == "LIVE_OPERATION" else "OFFLINE_MOCKED_LIVE_PATH",
               "executionDesignation": designation, "runId": self.request["runId"],
               "attemptId": str(uuid.uuid4()), "experimentId": self._experiment["experimentId"],
               "requestSha256": hashlib.sha256(_canonical(self.request)).hexdigest(),
               "source": self.request["source"], "dataset": self.request["dataset"],
               "identity": locals().get("identity"), "startedAtUtc": self._started_utc, "endedAtUtc": _utc(),
               "monotonicDurationSeconds": max(0.0, self.clock() - self._started),
               "status": status, "result": result, "error": error, "httpSamples": self._rows,
               "telemetry": self._telemetry,
               "httpLogicalCalls": (result["sentinel"].get("logicalOperations", 0) if self._phase == "F" and type(result) is dict and type(result.get("sentinel")) is dict else len(self._rows)),
               "httpPhysicalAttempts": self._attempts,
               "batchAttemptProgress": self._batch_attempts,
               "approvedTransportCalls": max(self._http_calls, getattr(self.session, "calls", 0)),
               "actualBilling": {"value": None, "missingReason": "billing readback is not in the approved operation recipes"},
               "costEnvelope": self.request["cost"], "liveMetricsNotObservedAsZero": True}
        persistence_error = None
        export_record = None
        if primary_error is None:
            try:
                export_record = self.session.export({"phase15-live-raw.json": _canonical(raw) + b"\n"})
                if type(export_record) is not dict or export_record.get("verified") is not True:
                    raise LiveContractError("evidence_export_not_verified")
                included = {item.get("name") for item in export_record.get("artifacts", []) if type(item) is dict}
                if not set(self.request["evidence"]["requiredArtifacts"]).issubset(included):
                    raise LiveContractError("evidence_export_missing_required_phase15_artifact")
            except BaseException as exc:
                persistence_error = exc
                raw["status"] = "FAILED_FINALIZATION"
                raw["finalizationError"] = {"type": type(exc).__name__, "reason": str(exc)}
        raw_path = None
        try:
            raw_path = _write_raw(self.session.output, raw, self.request["bounds"]["maxBytes"])
        except BaseException as exc:
            if persistence_error is None: persistence_error = exc
        if primary_error is not None or persistence_error is not None:
            try:
                close_result = self.session.close(primary_error=primary_error or persistence_error)
                if type(close_result) is dict and close_result.get("persistence") != "VERIFIED" and persistence_error is None:
                    persistence_error = LiveContractError("interruption_evidence_persistence_failed")
                    if primary_error is not None and callable(getattr(primary_error, "add_note", None)):
                        primary_error.add_note("secondary finalization failure: interruption_evidence_persistence_failed")
            except BaseException as exc:
                close_note = "secondary finalization close failure: " + type(exc).__name__
                if primary_error is not None:
                    if callable(getattr(primary_error, "add_note", None)):
                        primary_error.add_note(close_note)
                    if persistence_error is None: persistence_error = exc
                elif persistence_error is not None:
                    if callable(getattr(persistence_error, "add_note", None)):
                        persistence_error.add_note(close_note)
                else:
                    persistence_error = exc
        if primary_error is not None:
            raise primary_error
        if persistence_error is not None:
            raise persistence_error
        return raw


def _quantile(values: list[float], p: float):
    if not values: return None
    xs = sorted(values); h = (len(xs) - 1) * p; lo = math.floor(h); hi = math.ceil(h)
    return xs[lo] + (xs[hi] - xs[lo]) * (h - lo)


def _capacity_summary(telemetry: list[dict]) -> dict:
    grouped = {}
    for collection in telemetry:
        for sample in collection.get("samples", []) if type(collection) is dict else []:
            if type(sample) is not dict or sample.get("value") is None: continue
            metric = sample.get("metric")
            if metric not in {"requested_capacity", "desired_capacity", "provisioned_capacity", "running_capacity", "released_capacity"}: continue
            if (sample.get("unit") != "count" or type(sample.get("atUtc")) is not str or
                    type(sample.get("value")) is not int or sample["value"] < 0):
                continue
            try:
                observed_at = datetime.fromisoformat(sample["atUtc"].replace("Z", "+00:00"))
                if observed_at.tzinfo is None:
                    continue
            except (ValueError, TypeError):
                continue
            timestamp = observed_at.astimezone(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")
            row = grouped.setdefault(timestamp, {"_clusterId": sample.get("clusterId"),
                "_capacityBasis": sample.get("capacityBasis"), "_unit": sample["unit"]})
            if metric in row and row[metric] != sample["value"]:
                row[metric] = None
            else:
                row[metric] = sample["value"]
    reverse = {"requested_capacity": "requested", "desired_capacity": "desired", "provisioned_capacity": "provisioned", "running_capacity": "running", "released_capacity": "released"}
    rows = []
    required = {"requested_capacity", "desired_capacity", "provisioned_capacity", "running_capacity"}
    for timestamp, metrics in sorted(grouped.items()):
        row = {"atUtc": timestamp, **{reverse[key]: value for key, value in metrics.items() if key in reverse},
               "clusterId": metrics.get("_clusterId"), "capacityBasis": metrics.get("_capacityBasis"),
               "unit": metrics.get("_unit")}
        if required.issubset(metrics) and all(type(metrics[key]) is int and metrics[key] >= 0 for key in required): rows.append(row)
    adjacent = list(zip(rows, rows[1:]))
    comparable = [(before, after) for before, after in adjacent
        if (before["clusterId"] and before["clusterId"] == after["clusterId"] and
            before["capacityBasis"] == after["capacityBasis"] == "fleet_units:m5.xlarge=1" and
            before["unit"] == after["unit"] == "count")]
    increase = any(b["provisioned"] > a["provisioned"] for a, b in adjacent)
    decrease = any(b["provisioned"] < a["provisioned"] for a, b in adjacent)
    running_increase = any(b["running"] > a["running"] for a, b in adjacent)
    running_decrease = any(b["running"] < a["running"] for a, b in adjacent)
    # Deltas are observations only. These APIs do not identify autoscaling cause,
    # and a decrease during explicit STOP cleanup is not a scale-in event.
    for before, after in comparable:
        if after["provisioned"] < before["provisioned"]:
            after["released"] = before["provisioned"] - after["provisioned"]
            after["releasedEvidence"] = "comparable_snapshot_delta_cause_unknown"
            after.setdefault("derivedSamples", []).append({"atUtc": after["atUtc"], "metric": "released_capacity",
                "unit": "count", "value": after["released"], "missingReason": None,
                "source": "comparable_provisioned_capacity_delta", "clusterId": after["clusterId"],
                "capacityBasis": after["capacityBasis"], "coverage": "complete", "cause": "unknown"})
    return {"samples": rows, "capacityIncreaseObserved": increase,
            "capacityDecreaseObserved": decrease, "runningIncreaseObserved": running_increase,
            "runningDecreaseObserved": running_decrease,
            "scaleOutObserved": None, "scaleInObserved": None,
            "scaleEventCause": "unknown_without_scaling_policy_event_evidence",
            "scaleEventEvidenceStatus": "UNKNOWN_CAUSE_NOT_OBSERVED",
            "comparableSnapshotPairCount": len(comparable),
            "capacityDirectionObservationStatus": ("UNKNOWN_INSUFFICIENT_COMPARABLE_SNAPSHOTS" if not comparable else
                "DELTA_OBSERVED" if increase or decrease else "OBSERVED_NO_DELTA"),
            "missingReason": None if rows else "capacity_time_series_not_exported_or_incomplete"}


_SAFE_METRIC_KEYS = {
    "requested", "desired", "provisioned", "running", "released", "backlog", "active",
    "input_records", "output_records", "task_count", "map_tasks", "reduce_tasks", "spark_tasks",
    "shuffle_bytes", "failures", "cpu_percent", "memory_percent", "neptune_latency_ms",
    "vector_latency_ms", "llm_latency_ms", "dynamodb_throttles", "embedding_active", "embedding_completed",
    "embedding_retries", "embedding_idempotent_skips", "embedding_dlq", "http_requests", "http_errors", "logical_operations",
    "physical_attempts", "drain_time_seconds", "atUtc", "sequence", "metric", "unit", "value",
    "missingReason", "source", "resource", "backlog_depth", "active_workers", "queue_depth",
    "desired_tasks", "running_tasks", "observations", "status",
    "InstanceFleets", "Instances", "Id", "InstanceFleetType", "TargetOnDemandCapacity",
    "TargetSpotCapacity", "ProvisionedOnDemandCapacity", "ProvisionedSpotCapacity",
    "InstanceTypeSpecifications", "InstanceType", "WeightedCapacity", "InstanceFleetId",
    "Status", "State", "Marker",
}


def _sanitize_telemetry(value: Any, depth: int = 0) -> Any:
    """Keep numeric measurements and bounded labels; never copy logs or service bodies."""
    if depth > 8: return None
    if type(value) is dict:
        result = {}
        for key, item in value.items():
            if key not in _SAFE_METRIC_KEYS: continue
            if type(item) is int or (type(item) is float and math.isfinite(item)) or item is None or (type(item) is str and len(item) <= 128):
                result[key] = item
            elif type(item) in (dict, list):
                result[key] = _sanitize_telemetry(item, depth + 1)
        return result
    if type(value) is list:
        return [_sanitize_telemetry(item, depth + 1) for item in value[:1000]]
    return None


_NATIVE_METRICS_TO_RETAIN = {
    "scholarchain_semantic_chunk_active_workers", "scholarchain_semantic_chunk_deliveries_total",
    "scholarchain_semantic_chunk_ingestion_attempts_total", "scholarchain_semantic_chunk_retries_total",
    "scholarchain_semantic_chunk_completed_total", "scholarchain_semantic_chunk_idempotent_skips_total",
    "scholarchain_llm_requests_total", "scholarchain_llm_latency_milliseconds_sum", "scholarchain_llm_retries_total",
    "scholarchain_storage_requests_total", "scholarchain_storage_latency_milliseconds_sum",
    "scholarchain_mixed_queue_poison_total",
}


def _sanitize_native_service_snapshot(value: Any) -> dict:
    """Retain bounded counter series needed to audit deltas without bodies/configs/IPs."""
    if type(value) is not dict: return {"schema": None, "status": "INCOMPLETE", "tasks": [], "services": []}
    services = []
    for row in value.get("services", []) if type(value.get("services")) is list else []:
        if type(row) is not dict: continue
        kept = {key: row.get(key) for key in ("role", "desiredCount", "runningCount", "pendingCount", "taskDefinitionArn", "nativeReceiptSha256")}
        tables = row.get("physicalTables")
        if type(tables) is dict:
            kept["physicalTables"] = {key: item for key, item in tables.items()
                if type(key) is str and len(key) <= 128 and type(item) is str and len(item) <= 256}
        services.append(kept)
    tasks = []
    for row in value.get("tasks", []) if type(value.get("tasks")) is list else []:
        if type(row) is not dict: continue
        metrics = {}
        for name, points in row.get("metrics", {}).items() if type(row.get("metrics")) is dict else []:
            if name not in _NATIVE_METRICS_TO_RETAIN or type(points) is not list: continue
            clean_points = []
            for point in points[:128]:
                if type(point) is not dict or point.get("status") not in ("OBSERVED", "UNKNOWN"): continue
                number = point.get("value")
                if number is not None and (type(number) not in (int, float) or not math.isfinite(number) or number < 0): continue
                labels = point.get("labels")
                if type(labels) is not dict or len(labels) > 8 or any(type(k) is not str or type(v) is not str or len(k) > 64 or len(v) > 256 for k, v in labels.items()): continue
                clean_points.append({"value": number, "status": point["status"], "labels": labels})
            metrics[name] = clean_points
        tasks.append({key: row.get(key) for key in ("role", "taskArnSha256", "taskDefinitionArn", "imageDigest", "configSha256", "privateAddressSha256", "bodySha256")} | {"metrics": metrics})
    return {"schema": value.get("schema"), "status": value.get("status"), "capturedAtUtc": value.get("capturedAtUtc"),
        "services": services[:32], "tasks": tasks[:100], "metricSemantics": value.get("metricSemantics")}


def _metric_summary(telemetry: Any) -> dict:
    values = telemetry.get("values", {}) if type(telemetry) is dict else {}
    missing = telemetry.get("missingMetrics", []) if type(telemetry) is dict else []
    return {"values": values, "missing": missing, "missingReason": "not_exported_or_not_instrumented" if missing else None}


def _project_observations(recipe: dict, result: Any, metric_projection: dict[str, str]) -> list[dict]:
    """Project only exact, request-bound CloudWatch IDs and recognized native fields."""
    samples = []
    if type(result) is not dict:
        return [{"atUtc": _utc(), "metric": name, "unit": _METRIC_UNITS[name], "value": None, "missingReason": "collection_failed", "source": recipe["action"], "sequence": 0, "queryId": query_id}
                for query_id, name in metric_projection.items()]
    if recipe.get("service") == "cloudwatch" and recipe.get("operation") == "GetMetricData":
        queries = recipe.get("parameters", {}).get("metricDataQueries", [])
        declared = {q.get("id", q.get("Id")): q for q in queries if type(q) is dict}
        results = result.get("MetricDataResults", [])
        observed_ids = set()
        if type(results) is list:
            for entry in results:
                if type(entry) is not dict: continue
                query_id = entry.get("Id")
                metric = metric_projection.get(query_id)
                if metric is None or query_id not in declared: continue
                observed_ids.add(query_id)
                if entry.get("StatusCode") != "Complete":
                    samples.append({"atUtc": _utc(), "metric": metric, "unit": _METRIC_UNITS[metric], "value": None,
                                    "missingReason": "collection_failed", "source": "cloudwatch", "sequence": 0, "queryId": query_id})
                    continue
                timestamps, values = entry.get("Timestamps"), entry.get("Values")
                if type(timestamps) is not list or type(values) is not list or len(timestamps) != len(values):
                    samples.append({"atUtc": _utc(), "metric": metric, "unit": _METRIC_UNITS[metric], "value": None,
                                    "missingReason": "not_exported_or_not_instrumented", "source": "cloudwatch", "sequence": 0, "queryId": query_id})
                    continue
                start_count = len(samples)
                for seq, (timestamp, value) in enumerate(zip(timestamps, values)):
                    try:
                        if hasattr(timestamp, "astimezone"):
                            when = timestamp.astimezone(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")
                        else:
                            text = str(timestamp)
                            when = datetime.fromisoformat(text.replace("Z", "+00:00")).astimezone(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")
                    except Exception:
                        when = None
                    valid = type(value) in (int, float) and math.isfinite(value) and value >= 0
                    if _METRIC_UNITS[metric] == "count" and valid and (type(value) is not int and not float(value).is_integer()): valid = False
                    if metric.endswith("percent") and valid and value > 100: valid = False
                    samples.append({"atUtc": when if when and when.endswith("Z") else None, "metric": metric,
                                    "unit": _METRIC_UNITS[metric], "value": value if valid else None,
                                    "missingReason": None if valid else "invalid_nonfinite_or_negative", "source": "cloudwatch", "sequence": seq, "queryId": query_id})
                if len(samples) == start_count:
                    samples.append({"atUtc": _utc(), "metric": metric, "unit": _METRIC_UNITS[metric], "value": None,
                                    "missingReason": "not_exported_or_not_instrumented", "source": "cloudwatch", "sequence": 0, "queryId": query_id})
        for query_id, metric in metric_projection.items():
            if query_id not in observed_ids:
                samples.append({"atUtc": _utc(), "metric": metric, "unit": _METRIC_UNITS[metric], "value": None,
                                "missingReason": "not_exported_or_not_instrumented", "source": "cloudwatch", "sequence": 0, "queryId": query_id})
        return samples
    operation = recipe.get("operation")
    native = {}
    if operation == "GetQueueAttributes":
        attrs = result.get("Attributes", {})
        if type(attrs) is dict:
            for key, metric in (("ApproximateNumberOfMessages", "sqs_visible"),
                                ("ApproximateNumberOfMessagesNotVisible", "sqs_inflight"),
                                ("ApproximateNumberOfMessagesDelayed", "sqs_delayed")):
                raw = attrs.get(key)
                if type(raw) is str and re.fullmatch(r"\d+", raw): native[metric] = int(raw)
    elif operation == "DescribeServices":
        services = result.get("services", result.get("Services", []))
        if type(services) is list and services and type(services[0]) is dict:
            service = services[0]
            for key, metric in (("desiredCount", "ecs_desired_tasks"), ("runningCount", "ecs_running_tasks")):
                if type(service.get(key)) is int and service[key] >= 0: native[metric] = service[key]
    elif operation == "DescribeCluster":
        # DescribeCluster does not contain fleet or instance state. Never infer capacity here.
        return _capacity_unknown_samples("describe_cluster_has_no_capacity_arrays")
    for metric, value in native.items():
        if type(value) is int and value >= 0:
            samples.append({"atUtc": _utc(), "metric": metric, "unit": _METRIC_UNITS[metric], "value": value,
                            "missingReason": None, "source": operation, "sequence": len(samples)})
    return samples


def _capacity_unknown_samples(reason: str) -> list[dict]:
    return [{"atUtc": _utc(), "metric": metric, "unit": "count", "value": None,
             "missingReason": reason, "source": "emr.capacity"}
            for metric in ("requested_capacity", "desired_capacity", "provisioned_capacity", "running_capacity")]


def _project_emr_capacity(fleet_recipe: dict, fleets_result: Any, instances_recipe: dict,
                          instances_result: Any, expected_cluster_id: Any) -> list[dict]:
    """Project complete, single-page EMR fleet/instance snapshots in documented fleet units."""
    reason = None
    for recipe in (fleet_recipe, instances_recipe):
        params = recipe.get("parameters", {})
        if params.get("clusterId") != expected_cluster_id or not expected_cluster_id:
            reason = "capacity_cluster_identity_mismatch"
    if type(fleets_result) is not dict or type(instances_result) is not dict:
        reason = reason or "capacity_observation_malformed"
    if reason is None:
        for result in (fleets_result, instances_result):
            evidence = result.get("_evidence")
            status = evidence.get("paginationStatus") if type(evidence) is dict else None
            if status != "COMPLETE_SINGLE_PAGE":
                reason = ("capacity_observation_truncated" if status == "TRUNCATED" else
                          "capacity_observation_marker_malformed" if status == "MALFORMED_MARKER" else
                          "capacity_pagination_coverage_unknown")
                break
    fleets = fleets_result.get("InstanceFleets") if reason is None else None
    instances = instances_result.get("Instances") if reason is None else None
    if reason is None and (type(fleets) is not list or type(instances) is not list):
        reason = "capacity_observation_incomplete"
    fleet_map = {}
    requested = provisioned = 0
    if reason is None:
        for fleet in fleets:
            if type(fleet) is not dict or type(fleet.get("Id")) is not str or not fleet["Id"]:
                reason = "capacity_fleet_record_malformed"; break
            if fleet.get("InstanceFleetType") not in ("MASTER", "CORE", "TASK"):
                reason = "capacity_fleet_type_unknown"; break
            spec = fleet.get("InstanceTypeSpecifications")
            if type(spec) is not list or not spec:
                reason = "capacity_instance_type_coverage_unknown"; break
            weights = {}
            for row in spec:
                if type(row) is not dict or type(row.get("InstanceType")) is not str:
                    reason = "capacity_instance_type_coverage_unknown"; break
                typ, weight = row["InstanceType"], row.get("WeightedCapacity")
                if typ != "m5.xlarge" or type(weight) is not int or weight != 1:
                    reason = "capacity_instance_weight_unapproved"; break
                weights[typ] = weight
            if reason: break
            keys = ("TargetOnDemandCapacity", "TargetSpotCapacity", "ProvisionedOnDemandCapacity", "ProvisionedSpotCapacity")
            if any(type(fleet.get(key)) is not int or fleet[key] < 0 for key in keys):
                reason = "capacity_fleet_units_missing_or_invalid"; break
            req = fleet["TargetOnDemandCapacity"] + fleet["TargetSpotCapacity"]
            prov = fleet["ProvisionedOnDemandCapacity"] + fleet["ProvisionedSpotCapacity"]
            requested += req; provisioned += prov
            fleet_map[fleet["Id"]] = weights
    running = 0
    if reason is None:
        for instance in instances:
            if type(instance) is not dict or type(instance.get("InstanceFleetId")) is not str:
                reason = "capacity_instance_record_malformed"; break
            status = instance.get("Status")
            state = status.get("State") if type(status) is dict else None
            fleet_weights = fleet_map.get(instance["InstanceFleetId"])
            typ = instance.get("InstanceType")
            if state not in ("RUNNING", "PROVISIONING", "BOOTSTRAPPING", "TERMINATED", "TERMINATING", "AWAITING_FULFILLMENT", "SUSPENDED", "ENDED"):
                reason = "capacity_instance_state_unknown"; break
            if not fleet_weights or typ not in fleet_weights:
                reason = "capacity_instance_identity_or_weight_unknown"; break
            if state != "RUNNING":
                continue
            running += fleet_weights[typ]
    at = _utc()
    if reason:
        return [{"atUtc": at, "metric": metric, "unit": "count", "value": None,
                 "missingReason": reason, "source": "emr.ListInstanceFleets+ListInstances",
                 "clusterId": expected_cluster_id, "coverage": "incomplete"}
                for metric in ("requested_capacity", "desired_capacity", "provisioned_capacity", "running_capacity")]
    values = {"requested_capacity": requested, "desired_capacity": requested,
              "provisioned_capacity": provisioned, "running_capacity": running}
    return [{"atUtc": at, "metric": metric, "unit": "count", "value": value,
             "missingReason": None, "source": "emr.ListInstanceFleets+ListInstances",
             "clusterId": expected_cluster_id, "coverage": "complete",
             "capacityBasis": "fleet_units:m5.xlarge=1", "sequence": i}
            for i, (metric, value) in enumerate(values.items())]


def _project_native_counter_report(report: Any, metric_projection: dict[str, str], *, native_mode: bool = False) -> dict:
    """Map only semantically matching native Hadoop counters; retain other fields verbatim as evidence."""
    aliases = {
        "MAP_INPUT_RECORDS": "input_records", "REDUCE_OUTPUT_RECORDS": "output_records",
        "MAP_TASKS": "map_tasks", "REDUCE_TASKS": "reduce_tasks", "SHUFFLE_BYTES": "shuffle_bytes",
    }
    observed = {}
    if type(report) is dict and type(report.get("measurements")) is dict:
        for native_name, value in report["measurements"].items():
            # Report keys are jobId.metric; preserve per-job provenance and sum only
            # the same native counter across distinct jobs in the single pipeline.
            key = native_name.rsplit(".", 1)[-1]
            metric = aliases.get(key)
            if metric is None or type(value) is not dict or value.get("status") != "OBSERVED": continue
            number = value.get("value")
            if type(number) is int and number >= 0:
                observed[metric] = observed.get(metric, 0) + number
    required = set(aliases.values()) if native_mode else set(metric_projection.values())
    samples = []
    for metric in sorted(required):
        value = observed.get(metric)
        samples.append({"atUtc": _utc(), "metric": metric, "unit": _METRIC_UNITS[metric], "value": value,
                        "missingReason": None if value is not None else "native_counter_not_published",
                        "source": "version_pinned_native_counter_report", "sequence": 0,
                        "nativeReceiptSha256": report.get("nativeReceiptSha256") if type(report) is dict else None,
                        "objectVersionId": report.get("objectVersionId") if type(report) is dict else None})
    return {"values": observed, "samples": samples,
            "missingMetrics": sorted(required - set(observed)),
            "reportSha256": report.get("objectSha256") if type(report) is dict else None,
            "reportStatus": report.get("status") if type(report) is dict else "MISSING"}


def _combine_de_cloudwatch_samples(samples: list[dict], projection: dict, recipe: dict,
                                   request: dict, label: str, cell_timings: dict) -> dict:
    """Combine only the fixed per-role ECS averages and paired table throttle events."""
    timing = cell_timings.get(label + ":measure")
    if type(timing) is not dict or not timing.get("startedAtUtc") or not timing.get("endedAtUtc"):
        return {}
    try:
        start = datetime.fromisoformat(timing["startedAtUtc"].replace("Z", "+00:00"))
        end = datetime.fromisoformat(timing["endedAtUtc"].replace("Z", "+00:00"))
    except (TypeError, ValueError):
        return {}
    roles = json.loads(request["deployment"]["resources"]["serviceMetricsRoles"])
    table = request["deployment"]["resources"]["dynamodbMetricsTable"]
    query_by_id = {row.get("Id"): row for row in recipe.get("parameters", {}).get("metricDataQueries", []) if type(row) is dict}
    by_role = {role: {"ecs_cpu_percent": [], "ecs_memory_percent": []} for role in roles}
    throttle: dict[tuple[str, str], dict[str, int]] = {}
    for row in samples:
        if row.get("source") != "cloudwatch" or row.get("value") is None or row.get("atUtc") is None:
            continue
        try: when = datetime.fromisoformat(row["atUtc"].replace("Z", "+00:00"))
        except (TypeError, ValueError): continue
        if when < start or when > end: continue
        logical = projection.get(row.get("queryId")); query = query_by_id.get(row.get("queryId"))
        metric = query.get("MetricStat", {}).get("Metric", {}) if type(query) is dict else {}
        dims = {d.get("Name"): d.get("Value") for d in metric.get("Dimensions", []) if type(d) is dict}
        if logical in ("ecs_cpu_percent", "ecs_memory_percent"):
            role = next((r for r in roles if request["deployment"]["resources"].get(r + "ServiceName") == dims.get("ServiceName")), None)
            if role in by_role: by_role[role][logical].append(float(row["value"]))
        elif logical in ("dynamodb_read_throttles", "dynamodb_write_throttles") and dims.get("TableName") == table:
            value = row["value"]
            if (type(value) in (int, float) and math.isfinite(value) and value >= 0 and float(value).is_integer()):
                # CloudWatch count Sum values are exposed as doubles by the API.
                # Keep the original float in the sample evidence; canonicalize
                # only this derived count for the paired logical metric.
                throttle.setdefault((row["atUtc"], table), {})[logical] = int(value)
    values = {}
    for metric in ("ecs_cpu_percent", "ecs_memory_percent"):
        observed = [value for per_role in by_role.values() for value in per_role[metric]]
        if all(per_role[metric] for per_role in by_role.values()) and observed:
            values[metric] = max(observed)
    paired = [series for series in throttle.values() if set(series) == {"dynamodb_read_throttles", "dynamodb_write_throttles"}]
    if paired and len(paired) == len(throttle):
        values["dynamodb_throttles"] = sum(row["dynamodb_read_throttles"] + row["dynamodb_write_throttles"] for row in paired)
    return values


def _queue_sample(telemetry: dict, cloudwatch_values: dict | None = None) -> dict | None:
    if type(telemetry) is not dict: return None
    observations = telemetry.get("observations", {})
    if type(observations) is not dict: return None
    attrs = {}
    for values in observations.values():
        if type(values) is not list: continue
        for value in values:
            if type(value) is dict:
                if value.get("metric") is not None and value.get("value") is not None:
                    attrs[value["metric"]] = value["value"]
                else:
                    attrs.update(value)
    values = cloudwatch_values or {}
    backlog = attrs.get("sqs_visible", attrs.get("backlog", attrs.get("backlog_depth", attrs.get("queue_depth"))))
    active = values.get("embedding_active", attrs.get("active", attrs.get("active_workers")))
    running = values.get("embedding_running")
    if type(backlog) is int and type(active) is int:
        return {"backlog": backlog, "active": active,
                "inflight": attrs.get("sqs_inflight", values.get("sqs_inflight")),
                "delayed": attrs.get("sqs_delayed", values.get("sqs_delayed")),
                "desired": values.get("embedding_desired"), "running": running,
                "completed": values.get("embedding_completed"),
                "retries": values.get("embedding_retries"), "idempotentSkips": values.get("embedding_idempotent_skips"),
                "dlq": values.get("embedding_dlq")}
    return None


def _observed_worker_scale(samples: list[dict]) -> dict:
    """Require real desired/running increases and decreases in ordered samples."""
    rows = [sample for sample in samples if type(sample) is dict
            and type(sample.get("desired")) is int and type(sample.get("running")) is int]
    scale_out = any(b["desired"] > a["desired"] and b["running"] > a["running"]
                    for a, b in zip(rows, rows[1:]))
    scale_in = any(b["desired"] < a["desired"] and b["running"] < a["running"]
                   for a, b in zip(rows, rows[1:]))
    return {"samples": [{"desired": row["desired"], "running": row["running"], "atUtc": row.get("atUtc")} for row in rows],
            "scaleOutObserved": scale_out, "scaleInObserved": scale_in,
            "missingReason": None if scale_out and scale_in else "worker_scale_out_and_in_not_observed"}


def _message_hashes(result: Any) -> set[str]:
    messages = result.get("Messages") if type(result) is dict else None
    hashes = result.get("messageBodySha256") if type(result) is dict else None
    if messages in (None, []) and hashes in (None, []):
        return set()
    if type(messages) is not list or type(hashes) is not list or len(messages) != len(hashes):
        raise LiveContractError("sqs_message_body_hashes_missing_or_misaligned")
    if any(type(item) is not dict for item in messages):
        raise LiveContractError("sqs_message_shape_invalid")
    if any(type(digest) is not str or not re.fullmatch(r"[0-9a-f]{64}", digest) for digest in hashes):
        raise LiveContractError("sqs_message_body_hash_invalid")
    return set(hashes)


def _sqs_attribute_count(attributes: Any, name: str) -> int | None:
    raw = attributes.get(name) if type(attributes) is dict else None
    return int(raw) if type(raw) is str and raw.isdigit() else None


def _validate_c_queue_attributes(source_result: Any, dlq_result: Any, request: dict, source_index: int, dlq_index: int) -> dict:
    source_url = request["recipes"][source_index]["parameters"]["queueUrl"]
    dlq_url = request["recipes"][dlq_index]["parameters"]["queueUrl"]
    declared_dlq = request.get("deployment", {}).get("resources", {}).get("semanticDlqQueueUrl")
    identity = request.get("identity", {})
    def identity_for(url: str) -> tuple[str, str, str]:
        match = re.fullmatch(r"https://sqs\.([a-z0-9-]+)\.amazonaws\.com/(\d{12})/([A-Za-z0-9_.-]{1,80})", url)
        if not match or (identity.get("region"), identity.get("account")) != (match.group(1), match.group(2)):
            raise LiveContractError("C_queue_account_or_region_mismatch")
        if not match.group(3).endswith(".fifo"):
            raise LiveContractError("C_queue_target_must_be_fifo")
        return match.group(1), match.group(2), match.group(3)
    source_region, source_account, source_name = identity_for(source_url)
    dlq_region, dlq_account, dlq_name = identity_for(dlq_url)
    if (source_region, source_account) != (dlq_region, dlq_account) or declared_dlq != dlq_url:
        raise LiveContractError("C_dlq_resource_binding_invalid")
    source_arn = f"arn:aws:sqs:{source_region}:{source_account}:{source_name}"
    dlq_arn = f"arn:aws:sqs:{dlq_region}:{dlq_account}:{dlq_name}"
    source = source_result.get("Attributes") if type(source_result) is dict else None
    dlq = dlq_result.get("Attributes") if type(dlq_result) is dict else None
    if type(source) is not dict or type(dlq) is not dict:
        raise LiveContractError("C_queue_attributes_unavailable")
    if source.get("QueueArn") != source_arn or dlq.get("QueueArn") != dlq_arn or source.get("FifoQueue") != "true" or dlq.get("FifoQueue") != "true":
        raise LiveContractError("C_queue_arn_or_fifo_binding_invalid")
    try: redrive = _strict_json_object(source.get("RedrivePolicy"), "C_redrive_policy")
    except LiveContractError: raise
    if redrive.get("deadLetterTargetArn") != dlq_arn or str(redrive.get("maxReceiveCount")) != "3":
        raise LiveContractError("C_queue_redrive_binding_invalid")
    source_counts = {name: _sqs_attribute_count(source, name) for name in (
        "ApproximateNumberOfMessages", "ApproximateNumberOfMessagesNotVisible", "ApproximateNumberOfMessagesDelayed")}
    dlq_visible = _sqs_attribute_count(dlq, "ApproximateNumberOfMessages")
    if any(value is None for value in source_counts.values()) or dlq_visible is None:
        raise LiveContractError("C_queue_baseline_unknown")
    return {"status": "VERIFIED", "sourceQueueArnSha256": hashlib.sha256(source_arn.encode()).hexdigest(),
        "dlqQueueArnSha256": hashlib.sha256(dlq_arn.encode()).hexdigest(), "maxReceiveCount": 3,
        "sourceCountsApproximate": source_counts, "dlqVisibleApproximate": dlq_visible}


def _write_raw(output: Path, raw: dict, max_bytes: int) -> Path:
    encoded = _canonical(raw) + b"\n"
    if len(encoded) > max_bytes: raise LiveContractError("live_raw_output_byte_cap_exceeded")
    target = output / "phase15-live-raw.json"
    flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, "O_NOFOLLOW", 0)
    fd = os.open(target, flags, 0o600)
    with os.fdopen(fd, "wb") as stream:
        stream.write(encoded); stream.flush(); os.fsync(stream.fileno())
    return target


def run_cli(argv=None, *, open_session=None) -> int:
    parser = argparse.ArgumentParser(description="Run one explicitly approved Phase 15 workload.")
    parser.add_argument("--request", required=True)
    parser.add_argument("--approval", required=True)
    parser.add_argument("--approval-sha256", required=True)
    parser.add_argument("--output", required=True)
    args = parser.parse_args(argv)
    try:
        request, _ = _read_json(args.request)
        # Reject synthetic/proposal manifests and invalid workload plans before the gate
        # is allowed to construct its real AWS/HTTPS adapter.
        validate_experiment(request.get("experiment"), request)
        if open_session is None:
            from scripts.phase14.operations import open_session as shared_open_session
        else:
            shared_open_session = open_session
        session = shared_open_session(args.request, args.approval, args.approval_sha256, args.output)
        raw = LiveRunner(session).run()
        print(json.dumps({"status": raw["status"], "runId": raw["runId"], "raw": str(session.output / "phase15-live-raw.json")}, sort_keys=True))
        return 0 if raw["status"] in ("PASS", "PASS_MEASUREMENTS") else 2
    except Exception as exc:
        print(json.dumps({"status": "REFUSED", "errorType": type(exc).__name__, "reason": str(exc)}, sort_keys=True), file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(run_cli())
