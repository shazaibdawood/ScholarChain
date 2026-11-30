#!/usr/bin/env python3
"""Approval-bound Phase 14/15 operations. Live access is available only after local gate validation."""
from __future__ import annotations

import argparse
import base64
import copy
import hashlib
import ipaddress
import math
import importlib.util
import json
import os
import re
import stat
import shlex
import subprocess
import sys
import threading
import tempfile
import ssl
import urllib.error
import urllib.request
from concurrent.futures import ThreadPoolExecutor, as_completed
import time
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import urlsplit
from typing import Callable

MAX_DOC = 1_048_576
ROLES = ("query", "graph", "vector", "ranking", "synthesis", "verification", "worker")
PHYSICAL_TABLE_ALIASES = {"RunLedger", "EntityLinkCache", "QuerySession", "EvidenceBundle", "ArtifactRegistry"}
SERVICE_METRIC_NAMES = {
    "scholarchain_http_requests_total", "scholarchain_http_latency_milliseconds_sum", "scholarchain_http_request_bytes_total",
    "scholarchain_http_response_bytes_total", "scholarchain_http_retries_total", "scholarchain_evidence_bytes_total",
    "scholarchain_llm_requests_total", "scholarchain_llm_latency_milliseconds_sum", "scholarchain_llm_retries_total",
    "scholarchain_storage_requests_total", "scholarchain_storage_latency_milliseconds_sum", "scholarchain_storage_request_bytes_total",
    "scholarchain_storage_response_bytes_total", "scholarchain_semantic_chunk_active_workers", "scholarchain_semantic_chunk_deliveries_total",
    "scholarchain_semantic_chunk_ingestion_attempts_total", "scholarchain_semantic_chunk_retries_total", "scholarchain_semantic_chunk_completed_total",
    "scholarchain_semantic_chunk_idempotent_skips_total", "scholarchain_semantic_chunk_quality_unknown", "scholarchain_sqs_messages_visible",
    "scholarchain_sqs_messages_in_flight", "scholarchain_sqs_messages_delayed", "scholarchain_mixed_queue_poison_total",
}
# Historical local MiniLM profile; retained as a local/evidence profile only.
ACCEPTED_EMBEDDING_MODEL_SHA256 = "6fd5d72fe4589f189f8ebc006442dbb529bb7ce38f8082112682524616046452"
ACCEPTED_EMBEDDING_SETTINGS_SHA256 = "1f6e0b43457af0de62578e61de51d87cb7cee0a98d47ed074e5b7f375691ab7e"
BEDROCK_TITAN_V2_DESCRIPTOR_SHA256 = "32b4614118e3cde71ee68b9bbf4f77e6f6ef9f5ab6a1d9a3df00f8a3ecbc427f"
BEDROCK_TITAN_V2_MODEL_VERSION = "c40e707737663e4456f6ee04473076665dc7a52d9363f3733d5a89cd9bd6f3e6"
SEMANTIC_EMBEDDING_PROFILES = {
    "local-minilm-v1": {
        "provider": "onnxruntime-cpu", "modelId": "sentence-transformers/all-MiniLM-L6-v2",
        "revision": "1110a243fdf4706b3f48f1d95db1a4f5529b4d41", "artifactKind": "weights",
        "modelSha256": ACCEPTED_EMBEDDING_MODEL_SHA256, "licenseId": "Apache-2.0", "dimension": 384,
        "settings": {"normalization": "l2", "pooling": "attention-mask-mean", "inputLimitTokens": "256",
            "chunkerVersion": "unicode-utf8-codepoint-v1", "templateVersion": "phase8-template-v1",
            "settingsHash": ACCEPTED_EMBEDDING_SETTINGS_SHA256},
        "semanticModelId": "f56dae01210b8de3a6b78bd2e0e645635c5c2ab8f2728aceb57dc81ba6da6712",
    },
    "bedrock-titan-v2-512": {
        "provider": "amazon-bedrock", "modelId": "amazon.titan-embed-text-v2:0",
        "revision": "provider-managed", "artifactKind": "descriptor",
        # This SHA fingerprints the exact provider/configuration descriptor, never model weights.
        "modelSha256": BEDROCK_TITAN_V2_DESCRIPTOR_SHA256, "licenseId": "aws-bedrock-provider-managed", "dimension": 512,
        "settings": {"normalization": "l2", "pooling": "provider-titan-v2", "inputLimitTokens": "8192",
            "chunkerVersion": "unicode-utf8-codepoint-v1", "templateVersion": "phase8-template-v1",
            "settingsHash": BEDROCK_TITAN_V2_DESCRIPTOR_SHA256},
        "semanticModelId": BEDROCK_TITAN_V2_MODEL_VERSION,
    },
}
PHASE4_JOB_NAMES = ("normalize-dblp", "normalize-openalex", "normalize-crossref", "normalize-orcid", "exact-identifiers", "blocking", "candidates", "teams", "graph-export")
PHASE4_GRAPH_INVENTORY_KINDS = ("work", "author-mention", "metadata", "profile", "topic", "institution",
    "team", "author-paper", "pair-candidate", "match-candidate", "exact-index", "block-report", "reject")
REQUEST_KEYS = {"schema", "runId", "source", "identity", "deployment", "dataset", "smoke", "cost", "bounds", "actions", "evidence", "rollback", "recipes", "http", "experiment"}
TRANSPORT_COMPONENT_REQUEST_KEY = "transportComponent"
TRANSPORT_COMPONENT_SCHEMA = "scholarchain.phase15-native-static-transport.v1"
TRANSPORT_COMPONENT_KIND = "WINDOWS_STATIC_ENV_REPAIR_V1"
TRANSPORT_COMPONENT_ROOT = Path(r"C:\Users\shaza\.codex\worktrees\phase15-cf-listtasks-successor\s6lc261114")
TRANSPORT_WORKLOAD_ROOT = Path(r"C:\Users\shaza\.codex\worktrees\emr-role-input-repair\s6lc261114")
TRANSPORT_BASELINE_COMMIT = "c46dabb637bedce02d2326aadcfeef23125f32e7"
TRANSPORT_WORKLOAD_TREE = "38aa364dd1051750b73c025f551090c2455eabc7"
TRANSPORT_WORKLOAD_RUNNER_SHA256 = "6a8fe7f2b1bd5fac1f1761df85edac1e9ca1f582309ec44c92ea23dbf01e082a"
TRANSPORT_MODULE_RELATIVE = Path("scripts/phase14/operations.py")
TRANSPORT_ENTRY_RELATIVE = Path("scripts/phase14/native_static_transport.py")
TRANSPORT_BOUNDED_COMMAND_RELATIVE = Path("scripts/phase12/bounded-command.py")
LEGACY_BOUNDED_COMMAND_SHA256 = "8042f00a18be6851c7148a5ecdf7bc78d711e7ec8952e49dc730496b94b5d6bb"
TRANSPORT_BOUNDED_COMMAND_SHA256 = "e17acdab8d4e86d5b1a51f92603b55279e5d7927c0e1f1409df32556f08ef271"
APPROVAL_KEYS = {"schema", "requestSha256", "account", "region", "sourceCommit", "runId", "actions", "notBeforeUtc", "expiresAtUtc", "approver", "approvalId", "decision", "maximumRunCents", "ledgerSha256"}
ACTION_CATALOG = {
    "verify_identity": {"sts:GetCallerIdentity"},
    "collect_deployment": {"ecs:DescribeServices", "ecs:ListTasks", "ecs:DescribeTasks", "ecs:DescribeTaskDefinition"},
    "collect_alarms": {"cloudwatch:DescribeAlarms"},
    "collect_service_events": {"logs:GetLogEvents"},
    "collect_logs": {"logs:GetLogEvents"},
    "collect_service_metrics": {"https:metrics"},
    "collect_emr": {"emr:DescribeCluster", "emr:ListSteps", "emr:DescribeStep", "emr:ListInstanceGroups", "emr:ListInstanceFleets", "emr:ListInstances", "s3:GetBucketLocation", "s3:HeadObject", "s3:GetObject", "s3:ListObjectVersions"},
    "collect_storage": {"s3:HeadBucket", "s3:GetBucketLocation", "s3:HeadObject", "dynamodb:DescribeTable", "neptune:DescribeDBClusters", "s3vectors:GetIndex"},
    "smoke": {"https:query", "https:job-result", "https:evidence"},
    "http_workload": {"https:query", "https:job-result", "https:evidence"},
    "export": {"local:evidence-write"},
    "rollback": {"ecs:UpdateService"},
    "launch_emr": {"emr:AddJobFlowSteps"},
    "start_state_machine": {"states:StartExecution"},
    "enqueue_fifo": {"sqs:SendMessage"},
    "read_dlq": {"sqs:GetQueueAttributes", "sqs:ReceiveMessage"},
    "recover_dlq": {"sqs:SendMessage"},
    "collect_metrics": {"cloudwatch:GetMetricData", "emr:DescribeCluster", "emr:ListSteps", "emr:ListInstanceGroups", "emr:ListInstanceFleets", "emr:ListInstances", "ecs:DescribeServices", "dynamodb:DescribeTable", "neptune:DescribeDBClusters", "s3:HeadBucket", "s3:GetBucketLocation", "s3:HeadObject", "s3vectors:GetIndex"},
    "describe_execution": {"states:DescribeExecution"},
    "launch_private_operator": {"ecs:RunTask", "ecs:DescribeTasks", "ecs:StopTask", "ecs:DescribeTaskDefinition"},
}


class GateError(ValueError):
    pass


class _NativeBatchSessionAdapter:
    """Narrow bridge consumed by experiments.phase15.native_batch_archive."""
    def __init__(self, session, roots, *, job_run_index=None, hadoop_step_id=None, spark_step_id=None, derived_inputs=None):
        self._session = session
        self._roots = roots
        self._job_run_index = job_run_index
        self._hadoop_step_id = hadoop_step_id
        self._spark_step_id = spark_step_id
        self._derived_inputs = derived_inputs

    def _root(self, root):
        if type(root) is not dict:
            raise GateError("native_batch_root_invalid")
        binding = self._roots.get(root.get("rootId"))
        if binding is None or binding["root"] != root:
            raise GateError("native_batch_root_not_registered")
        return root

    def list_object_versions(self, root, key_marker, version_id_marker, max_keys):
        return self._session._native_batch_page(self._root(root), key_marker, version_id_marker, max_keys)

    def get_object(self, root, key, version_id):
        return self._session._native_batch_get(self._root(root), key, version_id)

    def materialize_verified_step_documents(self, native_root):
        """Copy already captured, this-Session completed responses; make no API call."""
        return self._session._materialize_verified_step_documents(native_root,
            job_run_index=self._job_run_index, hadoop_step_id=self._hadoop_step_id,
            spark_step_id=self._spark_step_id)

    def materialize_validated_derived_inputs(self, native_root, *, expected_receipt_object, expected_receipt_sha256):
        return self._session._materialize_validated_derived_inputs(native_root,
            job_run_index=self._job_run_index, spark_step_id=self._spark_step_id,
            derived_inputs=self._derived_inputs, expected_receipt_object=expected_receipt_object,
            expected_receipt_sha256=expected_receipt_sha256)


def _json_file(path: str | Path) -> tuple[dict, bytes]:
    p = Path(path)
    _reject_sensitive_path(p)
    _reject_reparse_ancestors(p, "gate_path")
    info = p.lstat()
    if stat.S_ISLNK(info.st_mode) or not stat.S_ISREG(info.st_mode) or info.st_size > MAX_DOC:
        raise GateError("gate_file_not_bounded_regular")
    raw = p.read_bytes()
    if len(raw) > MAX_DOC:
        raise GateError("gate_file_too_large")
    value = json.loads(raw.decode("utf-8"), object_pairs_hook=_unique_pairs, parse_constant=_bad_constant)
    if type(value) is not dict:
        raise GateError("gate_document_not_object")
    return value, raw


def _unique_pairs(pairs):
    out = {}
    for k, v in pairs:
        if k in out: raise GateError("duplicate_json_key")
        out[k] = v
    return out


def _bad_constant(_):
    raise GateError("nonstandard_json_number")


def _is_reparse(path: Path) -> bool:
    try: return bool(path.lstat().st_file_attributes & getattr(stat, "FILE_ATTRIBUTE_REPARSE_POINT", 0x400))
    except (AttributeError, OSError): return False


def _reject_reparse_ancestors(path: Path, label: str):
    absolute = Path(path).absolute()
    for part in (absolute, *absolute.parents):
        if part.is_symlink() or _is_reparse(part): raise GateError(label + "_reparse_component")


def _reject_sensitive_path(path: Path):
    sensitive = re.compile(r"private.?auth|audit.?chat|conversation|state.?body|credential|secret|history|session", re.I)
    if any(part.lower() == ".codex" or sensitive.search(part) for part in Path(path).parts): raise GateError("protected_or_sensitive_path_forbidden")


def _sha(value, label):
    if type(value) is not str or not re.fullmatch(r"[0-9a-f]{64}", value): raise GateError("invalid_" + label)


def _service_metrics_ca_pem(resources: dict, run_id: str) -> bytes:
    """Validate the certificate-only CA carried by the approved request."""
    expected_path = f"/tmp/scholarchain-private-operator-ca/{hashlib.sha256(run_id.encode()).hexdigest()}/service-ca.pem"
    encoded, digest, path = (resources.get("serviceMetricsCaPemBase64"),
                             resources.get("serviceMetricsCaSha256"), resources.get("serviceMetricsCaFile"))
    if type(encoded) is not str or len(encoded) > 87384 or path != expected_path:
        raise GateError("service_metrics_ca_request_binding_invalid")
    if type(digest) is not str or not re.fullmatch(r"[0-9a-f]{64}", digest):
        raise GateError("service_metrics_ca_digest_invalid")
    try:
        pem = base64.b64decode(encoded, validate=True)
        if (not 1 <= len(pem) <= 65536 or b"PRIVATE KEY" in pem
                or re.fullmatch(rb"-----BEGIN CERTIFICATE-----\r?\n(?:[A-Za-z0-9+/]{1,64}={0,2}\r?\n)+-----END CERTIFICATE-----\r?\n?", pem) is None
                or not ssl.PEM_cert_to_DER_cert(pem.decode("ascii"))):
            raise ValueError("ca shape")
    except Exception:
        raise GateError("service_metrics_ca_not_single_public_certificate") from None
    if hashlib.sha256(pem).hexdigest() != digest:
        raise GateError("service_metrics_ca_hash_mismatch")
    return pem


def _read_materialized_service_metrics_ca(resources: dict, run_id: str) -> bytes:
    expected = _service_metrics_ca_pem(resources, run_id)
    path = Path(resources["serviceMetricsCaFile"])
    _reject_sensitive_path(path)
    _reject_reparse_ancestors(path, "service_metrics_ca")
    try:
        info = path.lstat()
        if not stat.S_ISREG(info.st_mode) or info.st_size != len(expected) or info.st_size > 65536:
            raise ValueError("ca file shape")
        actual = path.read_bytes()
    except Exception:
        raise GateError("service_metrics_ca_file_missing_or_invalid") from None
    if actual != expected or hashlib.sha256(actual).hexdigest() != resources["serviceMetricsCaSha256"]:
        raise GateError("service_metrics_ca_file_binding_mismatch")
    return actual


def _tls_transport_with_ca(integration, pem: bytes):
    """Build a supervised HTTPS transport that uses the approved certificate-only CA."""
    def transport(method, url, headers, body, timeout):
        context = ssl.create_default_context(cadata=pem.decode("ascii"))
        class NoRedirect(urllib.request.HTTPRedirectHandler):
            def redirect_request(self, req, fp, code, msg, response_headers, newurl):
                return None
        opener = urllib.request.build_opener(urllib.request.ProxyHandler({}), NoRedirect,
                                             urllib.request.HTTPSHandler(context=context))
        request = urllib.request.Request(url, data=body, headers=headers, method=method)
        try:
            with opener.open(request, timeout=timeout) as response:
                payload = integration._read_deadline_limited(response, timeout)
                return integration.HttpResult(response.status, dict(response.headers.items()), payload)
        except urllib.error.HTTPError as exc:
            payload = integration._read_deadline_limited(exc, timeout)
            return integration.HttpResult(exc.code, dict(exc.headers.items()), payload)
    return transport


def _utc(value, label):
    if type(value) is not str or not re.fullmatch(r"\d{4}-\d\d-\d\dT\d\d:\d\d:\d\dZ", value): raise GateError("invalid_" + label)
    try: return datetime.strptime(value, "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=timezone.utc).timestamp()
    except ValueError as e: raise GateError("invalid_" + label) from e


def _s3_uri(value, label):
    if type(value) is not str: raise GateError(label + "_s3_uri_invalid")
    parts = urlsplit(value)
    if parts.scheme != "s3" or not parts.netloc or not parts.path.startswith("/") or parts.query or parts.fragment or ".." in parts.path.split("/"):
        raise GateError(label + "_s3_uri_invalid")
    return value


def _s3_local_name(uri, label):
    _s3_uri(uri, label)
    name = Path(urlsplit(uri).path).name
    if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._-]{0,127}", name): raise GateError(label + "_localized_name_invalid")
    return name


# Pins bind B frozen-v3 raw source bytes. This candidate still requires
# combined source review before persistence.
PHASE4_STEP_BOOTSTRAP_SOURCE_SHA256 = "56b2dc9f5ae7ed57dc99fe0b1619d46b9be4aba314a58f6c562593fe773a03b4"
PHASE4_STAGE_SUBMIT_HELPER_SHA256 = "3aab9b066f8e5308c1ecdb5626778af10aeb3eb96746539d13045fa389b26ccb"
PHASE4_STAGE_SUBMIT_STAGER_SHA256 = "016ccb89a0b25d610af96683a8e60adca5c6bfa65aa651690c4383ba880ec64d"
PHASE4_YARN_RUNTIME_SHA256 = "42b6c92f8b181d36b127ccb2112867ff8841a057000e834344636f1035e4ed27"
PHASE4_YARN_RUNTIME_BYTES = 231989229
PHASE4_YARN_RUNTIME_HDFS_URI = "hdfs:///tmp/scholarchain-phase6/runtime/sha256/42b6c92f8b181d36b127ccb2112867ff8841a057000e834344636f1035e4ed27/spark-yarn-jars-3.5.7-scala2.13.zip"
PHASE4_BOOTSTRAP_BINDING_KEYS = {"schema", "account", "region", "clusterId", "runId", "operationId", "sourceCommit", "planSha256", "expiresAtUtc", "helper", "stager", "request", "runtimeArchive", "runtimeStageManifest"}

# Phase 6 node-derived route pins are intentionally unset until the separate
# fixed helper is frozen and reviewed.  The request and receipt validators
# below are usable offline; step construction remains closed while unset.
PHASE6_STEP_BOOTSTRAP_SOURCE_SHA256 = "6688bc8a53769ba893b499ff46cf24cb2dbe9a98a13b7c499de6d0bf1ccfe459"
PHASE6_STEP_BOOTSTRAP_COMPRESSED_BASE64 = "eNrFPGtzm8qS3/UrWLa2AicIS7Ik29qjs+WTKIl3/VrbOXfvdakoBENMjIAA8uNk/d+3u2cGhodsZ29uXVfFhnl09/R09/RjiK7rH8IH5mvnj8VNEmt9T1u7BctCNwr/ZJkWJJmWxExz0zRL7nDcjZuzqXaZutmtlhcstXu9qxumJRuYpSUpy9wiBED5Jk2jkOVaAZ0ZuwvZPcxehbEfxl80N/Y19uB6Rf+OZTmOz1iQ2xpA6tXw+8l9HCWunwMV0SMBC4jeGxYBLgtIcL/g34x927C8sAh0GsYx83s5i5hXwArCuEg0V0uz8A6AazCxn21izQ8z6n/UVgwWyrTI3cTeDRKIiDgKu6frei/IkrXmOMGm2GTMcbRwnSZZAcjipKAF572eaAMG3UThSr5+zZNYPic5B5S6BQ6RUM7hVQ7JmHzKbzZFGJVvmxXsgMfyvGx5LB8Ltk6DMCqnFjcZc5HRZUO4Ljv/VIhb4WaOOVE+sAbHSarkO+/dZBHMs2Hb83IEtOWwyUWvd/nu0+LkUJtreu7dJJGbeTduGNspCUsfxaS/SpIiLzI3te+Geu9i8fHo7BQnbPI+c/OiP9J7h+fnzuXZ54t3C+zYZ77nj6fexPfZeI+NDkaj6WoV7O67Bz47mAwnwSQImDvk894dnr4/en94RVPHB8xb7U2n3njiHwy9wXA0dCcrfzSeHuwf7O3uBUNvf+SNxmzP3w8Ohu54OGKr/WA63hsE++OBj/T99+fF5ZXz0sJA+PqwNeuw6LMHZAqsbgDTP586F0hKxmwvWaewN0amg8z1rwf9A7cfLL/vP1XP46f+uHzZhY79A3e1rLXI5+HoSTd7l58OO+CXg6ZjHPTH4uISmNw18LD/N7f/Jwx/O99x7D6AtYaDEc06Ofwf5/cjYObpR5g2nGq/aNhF7YIr0D4SzWrvp8Xx+eICOye1WZdXhx872xfHi3dXZx09V2dXh8fQrOJ8qyk4+IsALF4EtN77s7+cHp8dvneujk4WZ5+R2uH+oPfu09Gx2rY/HAwIGe+AxnNqn04mu1NB9wLk6uzkBETL+f2vV4tLBAU0Dnq9nhe5ea5dsGCTM9/4w402bJFlSWbOehr8pNALo3wWkGUCQ2MktzMNlCCytDVoMQjODIxXZmr937RTMLF8XhhoYFE0GEuv+JO5IaicxCTmmgJ4fuM6qPkGmpQZWRKCCJA5BD/8AmYRCBdmyYYZwG3DpN77sLgha2SD5Y4NPVvppubmOJ2564oGPAZWUeLdginVQrDPRuSuV747EyNttDcGsc60tJWum9Xcigp7k6JRMQgSJyBjYFBj2X/DHviTIdeXumGWG/RbgMxYvolwQd+fepK0W/ZoaXe4B0gfjVb4J/gPg4i3YSxgWJouziPH34Ad84A2B0bppjIXB15D4xIwEgaVbN5dkgqm0cjce9jmx4LllhaFYBdmePrAs7tiEd9xuQ5OVgR8h0mm9uucT7C0QP9Ow5+cIkkcMDpfmKCpyB7VhREReMDYdEYiHEtLVl/hVHOIC85NktzO6dHiBDoenFWFGxdzvoOaM9MMh7joIGsM07Th+EjuDSlxepzEQRjDrjuISjdNTgt78FhaaAbh/8/Ls9P3zEt8rgWW9jkO8U1pM7eJdLXcMAYWh77Ao9HBg7ohOEyduEngLBjwDw57z0s2cUF8VflNOuCHXlHndfGYMpxoamFO3eQt5KzgjXMQKn2ThTpIhvBLjnx84TqDT7Sz+hM8wQyWsdhjoH8s8nNJvNgpAENWN7gmiMs2HdBMdADpRAYKArWBIIwG431q1P9Dl0KLEKnpX9tN/6Y21YiD9wZlJAY+ECePb8JKXauNd8tQt4LacdcHJsOcvpsVYQBOW97/Lhj/pNfWxUHbMJeBHzHHU3NX5x4Z74lZAbqPPQKV0kdmCEQzK3I0S4a+U+Lb0c3aonIPzFVjWajecxXW9XC2tPkC9R3drBHqRhESW0iuGTpurk2/bJQ8UAfqhz4AXMcODQ3cTfm6VsRnWdvk6ky2g00Uga/r3XTPQMpOyfWGac0R2r8Ab2MAoNcoEyNepE7Ic5007lM0yaoNlTTVkOLB8iJGrjccCugnIRxov2pqp2IB1b2GOKAFXljfoGkYhD03yFJb2i8WkHw/R5IbFoHrLJ4iOkmri4wUQs15+gUYiU9etAH/NeOGADw4/lAGOsJAgIJ47F2yBup1q3b0aQA35acLDL+sDQTowAgi/bI0MWnkxtUbeJXAyfyw+Fx4+M6DEjCdhJaCH/EiIiB8e2rvAnGkbfdEMyik4Ah2UOO1ZMwSe7kfrJyYnUZPMFAeldclRzvMn+iqiSA4qYr4kT/LPd7S0rdVQ2ASG0bE8uCi2lCHdz4npAJKtdnL5wj72q88aPDkLfScLW0LDEVpRNcrCOGCVieCBxUKIR1jVQ3dwIr9V+BSZfnZZSuLrh5tZwbxw8AajvYUJrRhKpSVna+jr6Zcy5cEhgdUA4WWjvkKMTdJXjh8yBZapCxv0WISOSV0VYSyqd3l0DJaBQK+bQAnqJPvKBikJXsFexR78YJB3zZB4Qb2OdwHb6CuuZ5klfC8lUkCG321ME/g4ARcElPNeC0hSADwHjP0v6G9ejsYzAYD3TRbnjqHbhd/hnGQtBRe9G4KLwkCtGHgsEISJnJy8DVj8ILJnA2k7Xx0YLYDoxW3XnQUeABIZLAIMKfr1Kh7t4dFkYUrSG4Jv/YKOC8eq6DP0s7g6A2i5P55T1dSVHJWcXFVBhjEUvwFi6GQ8B7ZQCxgEQCEBvATq3UohpnzXO4aOjJkqoV3TM6OUTtFqrAa3ByjdqZUQTZ1KSeMpcbmprLgmo/OxYDwL0sTLiiRAh3gJlzzkbdL4S3zqI57Zq868cxlK6gSbn1ukjzsqk5F7qzBEDsrBqKeF2HsFVLIUZCAnnyzNiqSpH/yw0Q1lJaA/8rTGpTiULaNizBhclD2mM8a7g6PPmWsCd6z76SUtHU8B0LE3JCg1BCUGzbxqv0vF6G5VnpEEaz/GgzGku8gpDp/34SRryRaIWu0BrXDhGkMCVnAtFmzuOCeAgMFBfja4uTiTU5INA8yfJgxbW6HQp0pmSDyTDU21ANemTAWnr0KxeoGISa2XELxt74lFLv6m3Vacg9ZlhXo4+fzqwydyJwBahfSxPnc0C3c4hmGIyzOMRXs5l4Y0kjTBtGCYJfbH5XQmj9YLhXNEhwQCQTKbiSo5tsFq8VEjuFQasdxTEqvcOHgBkGMq9kE3iZCPBQPAMPzu/ZqOha0YfKXEoFglnODT7G0Awj6fYrUDZ0WJMjBFoBi6LV0sYVA/p09MM+QKUUCixAE4AqvAPtGhzSdIOttnR9vTNN6wxOqDmaKnSpTnD6+sd4gIhgjXUyQdDQYOpf9XdyPPnrGiAaf+4K/fUoiWOpGlGvcFEF/X9oMqfMopHpd2u2vbgZG+i3ZA+wH7HKXJRDsHpJpgE40DkjhM4rfziriscv1WWAXBgAMwTpzKOFIe++Q3awbBUQmbIIXMTi7WXxnlLHONaVFKvUWk77r54dXn/QZ1CNgNXdhBkrwBawlbwZydjZ5tgOMm+Evir0/nZ0sYIK+A/LKHsBosLgZ6OiHf7mEhZ1+OProfDg65sN9drcj41TsB5/kYvHeeQe/FqdXR4fHl11j23CRc4dXV4uT86tLHDyUAC8WVxd/dU7O3hMMzGz5bubL3nM8u7ADQiLOpYCJ0HZGHGqmkHikIF4aOdUqS9tOoVSJnmeyEV0pPJHMrMo7NoieAd7mfU5Hy66bUj4K9qfPM3s6l3LKn+hWPbPSDD07fmAu5jgtnjSFN5E06IfItWai4XUAwecAwpgvqOpD0Y5lunLiw5gyouYPrwMcJ30vCvspnq983VBnTDfEA6HfsFOU/DZfQWtegCmYK7x+v/jj9PPxMULxAXJX12uAsizrhArKNVfU0qI6HOJp1ijAfN0w73b+wQVLXnNAFbBXfPKCO3jP+JiQMitTQbKA6gjUDlQ4WVZAVg8OIHDSQBxbbqhAfXZJ3izWA6Ble/Z2C0JBtsMQiPMdQNjwGCdPW91erg02t1L87CFHfiuKwIXDx+9YEljQsHC+twA+CetJgcWcVz4iMBoFP1bpncwbnrN0qraI7IxJaGKY81KMSU3YL5vzx3UUxreiByHYGHRCZgtXqObAQK6V+rfPs18QWFEA1wgCa7Ufs4QkM3ZNUCKqawCDI8C7WSc+AbG0QTIdDMx2vp182lpxQ5yr3Iy28+2lx1Z6aiJYqFzk7mTht3qSChr42SSyUSZP8KjV2Qqiwwc1IldRIeKO+8/K8f3ErJ7ZrlXJVWPuWfEmqRCF+iDX+x0anspcwRY5KVkIznV0HsZ4sHx/MnkbD2QEZTVcSoyzrKQKN6VmEp+FziOjTuhV0LSsyaxcGoJz4CLHtlVJcRGIxFWPk8TfRAy9MiFEuHGiz6mSygAz74gVeF3p23UT3NKq6C5Tmlat7NxieRuIcBDUGgfUWXZnOzsvFFsk7jcC95vlk1IbIdd5ONnRza696SIjV7JR+r7n4k2Iwd7BgE0mg6m3O5yyyXQcTNlu4AbTvf3d1dgf+ePhcOJOdifM88Zj94Cx1djzBsFI7+ZwM2+VJxGYbyqJiS2TbYdiJd37y8d0Fexkzw9W7fi0rZQ2ZIGP7t7+ybBxC6IpA3zyP2PbJebaTg+nwWToe2wQjOHmzN5qsJoOJoHr7q722P5kOPbHXrDHpnsjbzA42AUZGO7DYTBZTQbD1WDirvRnEMkUyRxvSEyHw93JsJvbqNF1jlNUk3dJxjH1yFjUTXm9Zu0+fI5lpMn83wnzTIOrB/t7g4PhiM69hwsI9TIfO+CeB/40ggoY8gHOThwwHhxM+aQzci4lxOF0b29vNJx2VFM4zW2plO3ABnxFmk2VD7zfgW1Jt2WbsTSp4CCTXyubDcs6Ge/EV0BUXYTAFzjrELkNVfs1+DJmY/VNgtAxTAKIvDeQQG1W2b7JiyxQUIDbcZGPYfDdrModlX4tr73Xa+7gYMSuqAanSR4+0GnIw331qp8jJuRAU7x5KN3HL1mySfOuJDSOqIdO53SLBamzfsjXPz86X1gdjjy1vxgAtLx80nQnZveQks7RHolMkhclcAEj8Hlmyezwtbc69YJhxH6HX1MU3m/Lm15t4FpcRkkS1Eo3y9xHpEp54ZFoInLWMLK8MGgv7iCylzlwJIkALXv8MhFIgQ+UxUYaprAgMFDsQXFfattD94uAXqbhamctNmYJUM1zIrUrWH3KxIhVXBOKJSVZWhD4jSRwNIEYfgNpDaRxdQZtNsAEIRJTKTHIH3HPiiDMOneYi38bZ40uCBYgE+LzG03XM0Q6EEiXnUhpaXT9SfuNcwC0tmu9v7UY002m3ESbKiGvWckL0V218TZ4uLg46DZ7QqddX4hWJTFX9GQUmLUt5iQeFuWl5gbqkc3VDUILkEHfZWuhDmZLsX4IJJBoacMGyGXp73NK+V0voln1sbGBH8dS0GNM5lDRBWAlBeZkDZQ5YdfatocLNhGTJmCxzTIXK2O/cmMw/sO9oZ4Wjl8ReZ37NCaPGEuNgT2YVJuKEWobY2NyUwVFkHcbRlH6hbMvDaEclIdfYjeyL48+Xi0uTtqSQyPvXchtyaTFqD5IVsiEIFnbUxVmm6JOMl8m9b+Ojo/bpG6zobXl4IXMV1Px4uJ/LENT08ZnDDudIpv0NTkaRSZaktZha59ByjNqZdFJQdl7LYjncku1O6TPqKWiml8TMOMdjJcuBaqXGz8aYjgsG1yIO0y8dOIwK4ejtuLnuN2Js1ulsYcbzC14nuOscLJI3qo0FT+s8/JQGCzNZtNQnC9wMxM8RkWM/0FGolvz/rFGoqazdCUPDnpK49QOFuVIaABBXsCUDsjoMZA7ZvwMAS39484arHILzeL1B5aJNy4nvNhUXVMDJ3r20+unrYLo6wuqnH68c/BPKJ4+XzD1YUMgXsAq5VrsSeMIr937tzR+P+LRKAP6+h0V4L+mXr542zqxBQ+gRinLtPLrG3t96+MzSCeD2vk8ENZAieQptwhxfB84AV8fzfWdYp3KewJlKhaBYyp2D1OxLX0FYJDLpVQKErFDDNJrBgvzZ/UhnBIdHsuFi2tjTbi4ijAzgA42V0hogBajYHPxLoDY7K45PImozUuyS2IcygA6/OsZR3w9kz5WK+EZwvpUPufGD3JnBbEqMF2dIQjkuYSSCzuYb2XeBjO1fdFhU/WoUn3USofX1/D6M76i9RDaWi+0i8bOyUZX9rQ7fVRthLi6aAlmmS9AVjKnr4bM57wEWbm78nrQYlJbTEB7q52oXWFQh6qmqawzVBBKlO0jWbE/0PSzbE8Nd5mN7rI9tVoMXBAok/R/15UhMDlb0rbKNenqBlHraKsXfZ65VkQqJr+Q7NJP/GzEKVO7/JvKmrrVhOgH8uZd8ikmtjnbETFJo1+rcPFrk7KrcQ1O3By5w8gVvpu0uT1wVxHjBWSheKJQzatTvEdKt9rVLzPLnZpTK2dgcRxxMcXSZlCjgg9q6FgWeQo48o3yLOu3Dx1ze44FzJTqRnR7fJRBxVH1hBmUrNKIQeX+nDeI3Nkv9VSfVVHcSKWgPdyOSCWrBaj3d7uIz0UkWyvDnYGU6mfRfOFbkqNFX7WVX+iU3ehtlt0veP56LYZXMdRXhKLJ223u59v3GWRw6zS9MCOAWuaN0YFQKavD1yODbiESK2vvqUAEfVtIQ368YlaTPCUIapLZDJIG3QEP/07aztbwJSIj30k65NLXo5uT1deWEMK5ReMiz3P3mJ+9t9z49GnLnWXR+/+9syyjRIFDuarMF4o6RQomwopffjDOkF+zZ18IRcUaPBhkq30orn6eU4+hfE2W2a7vO/JqqNG+hCe45CuJb3GRT8zn3ybSNVZcR9fXjuRN4AhbBgTkADSu4zWFBoMyOsolQ8TfBk/Ul/oFcGFfLK20T+q9b8VWXZaP/BJ4K7MK//0AMEfxWr6jG1BssNakXyw+fL5cvOfugItcI4Gl5OtT07eB0wgDjnmlXq11j0A0QKkdB4sv8B8WYPnFcVBQHEcX0SXZz8tHuPqwXsB9GYPEyDR7/wdect1W"
PHASE6_STAGE_SUBMIT_HELPER_SHA256 = "2270389b5626f75c0fb2de8b30b8330f0b6dce111c22f8fdec49ba036366970c"
PHASE6_PAIR_SELECTION_POLICY_SHA256 = "8b9373347b87842ac2cc665f25eb0f3c3e686652966fd1139b1707e8225024a3"
PHASE6_PAIR_SELECTION_SOURCE_SHA256 = "8cac24e0790e5506c316e564f6e3faf6783b4d2d4115a535ecc44a9eeb4cc0f2"
PHASE6_STAGE_SUBMIT_EXPORTER_SHA256 = "e2f1eb8a3af820c85ddc1bf95da7451cea9e8450cdef79b026aad91a23669ee2"
PHASE6_REQUEST_SCHEMA = "scholarchain.phase6-stage-submit-export.v10"
PHASE6_RESOLVER_JAR_SHA256 = "16f51dce0f45ff7b0b605faa3b7e8514d4cf7e672c0093e56186005b501b05ab"
PHASE6_RESOLVER_JAR_BYTES = 10611351
PHASE6_DERIVATION_SCHEMA = "scholarchain.phase6-derived-inputs.v1"
PHASE6_HOST_REQUEST_MAP_KEY = "phase6ExecutionRequestsJson"
PHASE6_TEMPLATE_DOCUMENT_MAP_KEY = "phase6TemplateDocumentsJson"
PHASE6_DERIVATION_KEY = "input/phase6-derivation.json"
PHASE6_EVIDENCE_MANIFEST_KEY = "phase6-evidence-manifest.json"
PHASE6_EXPORT_PREFIX_SUFFIX = "phase15-native-ab-20261126-01"

PHASE6_REQUEST_KEYS = {
    "schema", "account", "region", "clusterId", "runId", "operationId", "sourceCommit",
    "applicationSourceCommit", "candidateSha256", "planSha256", "expiresAtUtc", "sparkBundle",
    "phase6ConfigTemplate", "executionBindingTemplate", "pairSelection", "inputManifest",
    "resolverArtifact", "resolverLimits",
    "policyFile", "buildFile", "codeRootArchive", "runtimeYarnArchive",
    "runtimeManifest", "sparkResources", "phase4Outputs", "stageManifests", "paths", "export", "toolPins",
    "selectorModule",
}
PHASE6_REF_KEYS = {"uri", "versionId", "sha256", "bytes"}
PHASE6_HDFS_REF_KEYS = PHASE6_REF_KEYS | {"hdfsUri"}
PHASE6_LOCAL_HDFS_REF_KEYS = PHASE6_HDFS_REF_KEYS | {"localAlias"}
PHASE6_TOOL_PIN_KEYS = {"helperSha256", "stagerSha256", "runtimeEnvSha256"}

PHASE4_BOOTSTRAP_COMPRESSED_BASE64 = (
    'eNq9O2tz2ziS3/UreJwPQ2VESn7E8ahGc6WJlYl3/Tpbnr1Zn4tFkZDFmCK5JOVHcv7v190ASIAPW5mtulTFIoFGo9Fo9BM0TfNT'
    '+MQC4+K5WCWxYftG6j1HiRcYyyQzkpgZXppmyQOCrLyc7Ruz00vDT9ZrLw7sbBPHLDPygqVOrzdfMSNgaZQ8r1lcGEnKMq8IAet6'
    'kxcGWy8ASbFiOTPYk+cXxuK5YLkRxkZY5IYfJTn0e9ndQ89P4iIDCMdAlH+7Oj/D9g1hDXPDiwFBmBdhfFdRV842zNi/NgwmXIRx'
    'ACCDXpwUhmfE7NHwNrDKLPzKySqSexYbsEyOxIuMZRgxp2eaZm+ZJWvDdZebYpMx1zXCdZpkgCYGZDQ67/VEG7BlFYUL+folT2L5'
    'nOQcUeoVCCKxXMCrBMmYfMrDu9iLyrfVpgirt80CSPRZnpctz+VjwdYpUl6+rzLm4dLLhnDNOCGBVzB8k5TI9wHBfIX95nCbLAJ6'
    'ndTL8hIW2vI0Cote73T63+7l7L+uZ1dz97c/57MrY2LsHBjvjJ3R7r74IaCr0+nJSQmy2wLxt+llo//duz3qm5/PpyetvUfn/zg7'
    'OZ8eufPj09n59RznPxz1Ps9OLmaXeuOox9FUjbt7+6Pe9OPH8+uzOSwDWjLmgESnwEIrM29G9s+333Z2X8x+7+rztAPCs5e33w72'
    'Eejy+qwFCI6GXQIevlTP+y/2fvmyBx2HP3uLW61FPnMi/phdXh2ft81xM7X/6dlfAfynydB1bBgxQBbhqOnl/PjT9COs8PwEB5op'
    'HV+bPTF/gwJse5m/Ch+Y2ftzennmfj76dOVeXx4j6CpY5uPhcFis02Hur5IIQb0wtgnHwRDWhuIyzFfe7vuD4f7u4sD/eXd5uNg5'
    '3An2DhY7ux98f7G7s7N7ePBhuTw83N/xRu8/jEYjdri3v7e/f7B3sNwZ7b1n+yzY/TDMQc7u7Wcvi+0vIHH2nvPe+WDnvhd5u87O'
    'nvM1TM1er+dHXp4bl2y5AU1hzZ58luJC+uOeAf9S6ASggC0N1ABhxqzkfmwskiQaGGs4Od4dG4OqyvqG/atxBqLOx4VLAxUEwNIr'
    '/su8EMReTiTG9gXyTRyCfnFTL8xyi/4KApLFF2Detxd6Qe15z54HBqiVDUMlR6DVHDAt9GMHjKuam9ObQo+5wQZOnw8H1oWBsMMS'
    'HMbfQMstTE6TUUfGQHER7pInX5hfuKBa88KLC8slWEF6x4xxEi/DOIQZ4w1o78yUPICNd1HjWKjYxqTPiKvAXY5wBcQIvehwKbE4'
    'wY9hsSJ16IDCji0zW5h9w8uNZcUCZN0iSvx7bhpYZkXeehF4Y2PpoGKzDt6/3zvoD4yFafZ1zq2cTYoqzaLxfZUTK2fFnoLwDiyD'
    'JZcBLAgR3M3Y0oL/Y+QXcGlgvBsYnu8nIOckMiBA3pNL9moMVBW02CD0C8E+IW9hHhJ3fYbYBgQBq4sDI2cFNvWNCUiIuclCc2CY'
    'DyzLQX6PA3zhXMInmsZ8gScYwTIG6FzoTZkbxkSx2HvAQgpheUMIb7tIgc4Bl3ukxPxPk+QdeIsIqOkHtUmbF95rs5JJCGBiaQ4Q'
    'P+9iTykwjwXuYuPfswJglqamPoChMBgUTxEuwbzn9jfB5BdTI57P4cBYBqYKWGbmeyaRKnpiVsAGY099TgWIpAx4kBU5Sp1lDsuJ'
    'h2ZfWyYf7CaZm0Jj+FRbMx7UiYr2Zmess9uLIutJMtEycRsd+uOAeKNAP2EH4HE4z0ygQOzHu5L5pC8UquC9Rki7oN0oknSrbHVl'
    'OJzlJorWXuGvGvB99KiQgDNy9mBYHcL4D9iAGBCYGnUCYksKhXir5HHjWidNAmp0aROjXumYtXhOxXz8EHEscGBpwpHxi6F2Gr9M'
    'qnOtH7fwK2tMQWoEYOrKQ2hLS/xqSiROHkFtgT9dGP/LOTyhn5oCgZ3O0XaYJPIeMlqcDM7zO2A0PvkReNIs4xoDrDB/KF1foUng'
    'lPnsI7joIQ1PIy++KrULHBjgVD4trgsf31csguE0rgArl/EJyYMWk6CpnwpfoWq5QuhTLw6XCPnStfnSCa/pQtFM+hAXj2pPGJ1l'
    'yKIg79hgAXQjGXXLtYOiZBzh54DdL0DUvNQWY5yHXVOZhiOoTSOYDltRTiT3oVO9CgBFsCvfUhFuAdY8buVMYpv5kja5zby8sHcV'
    'WUD9xIHePnQl1kpk1LMHbqRy7swvduVKgrc6QBdyYLThqB9L0SUPQZ2wDZAaqOzkQtvJTD5AIZQ71yqxBNHQDtDaQcIrvFEPzivc'
    'UXhTPTruGPzt0QB8XY1XGs46mWXnXyBWO9avUVsGGiONMH18nTLe6/rU/R1UKcrlVd3eOqBOBPa1qfcie678PFJgaI9l7OpgxBrm'
    'CZhZmKuaSdN0t+A6Anog3fwnHqmfRqPxaARGuHL6xSo5fqf4GsbLpHFaRe+m8JPlEjVZ3ykgIxC5OQPXOsgtUmkjqWifXcx9uAvw'
    'pICIfm0RboFaX04ISwHurlNLelMY3xjWtCiycLEp2CzLEvBE52DjxOMf6MKL53Owx2BoHum13xXLSKpK/hoU7uPytK22wHDxyOhR'
    'YwGLABkxHf9Y4MP8Uq1F0a6c93L/yi0RxkaEKpXv3QAo3e9JqV5LSz2pZRZqcwgz1j2HBPg35pAGsnuSEuLNWbRESoe1k2wRnj56'
    'ZI3lyL6aTRFkyF7ponahHnQi1jzmvJTrgBJxflFpfMov6SpfdSFe0/08FVULm3jzd4ROA57BuAbQl8phcUW+o9tUERQsET0xcErG'
    'so1H1yKi5w7+NmT0X2pCU+NDXXYUCt4UmjJt1n99jpuSEzidXE/VqO1Fsxt5rmWHWtgZMBQAbtV0lq6Fd9giDLr3eKuBuzVv+A/O'
    'ZGTsOglYp3PMgzjNM8aFXIIjSGO9pzlq6t+kjHA3Pe/2XSVBdYmU7SSSGtUKe8r2ttBdTiaBbmpLJcbv0IQVCC2ee4dlLg+CWVsI'
    'oY2LtenQmlpSRMdS+rOISPq7OojqiDa801dQC98OhwnHT+8XG0QAZfagFDquZERoP9CmaTIVKwTsqXiTraUASKpqAu5kZTw+MHb6'
    'N6Pm+iimVHZBEyM9wCzxawFmx0jsrGW531r1AjarGRolj3haqnmkXHcrWhgxMKIwFzIdQSIO2/qV1NWggS/iEDTYQyqagwgVnSUR'
    'HdI2HakoC354I3h+YJhAbE+CvcERvtYmR1DZcaJ0DZc83nD6+DmS1SOeexbYy8Q431McspHKUJfWBjMIWE2dqEPU9hJYpjs0SNnY'
    'Los0ri2/oXZo+ERbO7nqlnSckgpY27Atz5S9c7vlNnYFRZR5EZ0i++JHDGIFFj9YZSrlhhK18OeWe78/GNN/XBlXR38ffjw5Nnyo'
    'GoILDCXN6BmrkFTHlEJugBhgPht/H8KAZY468zfzYjr/bEJiJ3dgxjBLYucOxJ43g7AON3k2BPrG+IdSi5/PT2cwwBxCCp1qlQyt'
    'lc4FoM79eH726fh399PxCQcP2MNQptqwH+Koy9mR+xH+zM7mx9OTqzbYJl5ULNP5fHZ6Mb9C4B2J8HI2v/zTPT0/Ihy4+sDLAtl7'
    'Mf19dokdYBQ5n5dMZObGxON6WpxbBfECqVZgi1IOqIoszaxxlbd+K8eqRX9+ClBVNdQBUbLAqD2SRc/3vJR0DpBhc5nCN9suXQMt'
    'f0xdWEsZUOpV42LjH4BKQxsiv5p5V4CQ2WgxoZ08xpRRk17cm1OU3gx/IKRxYvtRaKcyO2fbyaZIN7Q0LDabJPQW537/9vVJ8gIO'
    '0URh4NHsj7PrkxPEEQDeri6WZW1dr84FZ2WinFNeY8Y56uXbgQHej38/+eRBeKlFv8qUcz54xiPLVwJc8InK5DQkBFgWgjLhJX9X'
    'UOBu4NBnBaQLocYFDjeIWCMUFhScX1FE3TkfiJ4L2wMYvQcvjLwFGJeuqNpPHa5SfHDlqjzBawQvAWcZR1NGYiLOmRPB6YX8A4bp'
    'ooU0DaYgKExvTN+a0BBDw5wX9LhHgBBVR/68jsL4XvQhFgf9WsiRkwFQMurkZssFQFFG6HVKp0PyEs2XC6kaSgnVfLaypCjkuERd'
    'VQ5acVO6qIYT9LS/AndZ4BoYo+RgNJJVP8oVoicF24fXTcbkCqH1uC1FlKp8lMEH0R3XzMvA4AfQjUJIlhEo7Mre7oeDQ1J7BRRq'
    '2Q0hEKUF+hFmSVNnKNy6QruguijSNfiuw3pxfDFrO6nU/rreEUcV/iMCKJK5cFcGElo5SuRknm0gJqfrOe4yyOm9/z0nhAcrLk80'
    'uJEHZ29VynXtpMCigB03yC8vy7xn1BrKCzcIiUh1ISSpjIFBP7wXtzgAEmIrDVPoAreBPSkJsccVGnpchV475iVnMEEwiteZ90c/'
    'H+gOr7grQKDjBlP52dZL+QmsbqLJi2GTww1NN0TabWMKGvSrMWrOUA2Csw4+RcAL3TdjHNJEhPPwSjigQ5AWjIKXAi3QipwRJ9MD'
    'YcLY4qa8UeTM6UkcrAnxeYCXs/KJhRLncMGEEwcbF3hsLQSo3xDB70IJMo2upI7ytrxowSnFzIygWZFFauBlYKslm6y9kINBqpkO'
    'pvPogaMijZb4VXO425qo1onEHsHh8CDDayWYPLgPoyi9q99qKPcqdzgA50tKhRK6NOZcHf8+n12e9hvj0BK0YyMcoE/X6PwzSx/a'
    'dbRfXc2bWLfBXF7leXO65ha9b13Elhv06rK+b6Pe3qy/H5+c9FvHdm9YuWbE+xc527nAt5BvO0Hr9r0tMa9t41/byjcNEXmmm3Qb'
    'V3ArfN/hWsKlKrgw8qxfeUK7Q8llTY8qGrAmbCCSOKTlXKABI3ut7OMbalJRlV8SMJ21rZBOGt2kjZ8taTUw1NW5ICwd7heDVBVZ'
    'vFaWqAE26lzhJJFdHN321dedW8V1q65Z8KQs+FvgaY2F6fcC8FRRf1ONCkxFUiRx6IPr+pOh3QMViaIE3Q2MVy15idZZ3wf4bPGb'
    'QJOlTLZ+k6nQHynP+ePti21iUiybmHhRUpYSS98TkaPn+QE9z8YJAGRQOskoTwVEDKl0ZmrFSEyM6CCcEhMeW+vpCl5cRZhZmDKe'
    'KCTUUAsoCIohPZELT69tDN9cnscnmkpiXEo4uxAYuHA4YbOd9LlaBi8h6eP4AMwWwbWrOACOqyPk5e2JxoIhhkny3qrocCj2rQSc'
    'aWXmqpDYvMkxaGa1B2KJ/S58VdFwS3x8QCc+pT64JUIxot/tumTeY8U3cmF5xaimzoPE51fpJ3RX3cHb/rkFgxuujSVU/YAD4kX8'
    'I4aHtV5kblGOWqwm97Kr7KzqGMpGAzG16kNZx5QJTko+y6BRMqdrkBJESlrgtlB8B7R5S7y/Uou7TV1zlnW//5dbWXXGCsbIfaPc'
    'I1CkLRZLlAO4bylXhwXMlzKhWouPO7GKYyPo0rlZFYrLnDVugT6eS33r+Kqc3LIZwnqkoCa2prVW66ztfVvRuZ7/bsWnlyZbsdaq'
    'l83wulyXzHR/90aAMGyigtLsRII0Q8OmGRpyWEfkAqu5qdnFXCrYXXgABsMYZWoMsjC8g29JHK5fMX3F04lCHw54VlLeB8QeedbU'
    'Lrus3Lxx+mzxAYK6JRlUPuGaOXzNM0FbbpVm3G6Y8SbbqsG/UjpNmCV+KUdicqFskeZlHk3GeTKPIvMmvESuJofA14dIxtI/LBlU'
    'FPcH9SxnX73hT8EkXNaohfI/GJ+S7BHy7lU1grP7x9wQkwNJIF8Fak9Mg21y+DoJ9a/T6whLcA9lpAyV1uUSr+s3ncMKzOFAzmMG'
    'd+wt3nYzxpxHLZHQHpEoiFowOAHZCbgoUSztQy6VdP1KvXFV8wCVrUXBbboAqpy3yAF1NvOYVYeexxTtPIlaJjRFUVa5+lPJlDhQ'
    'cIZzPMuQ0EwobftVE6ymWebDAsr0qRaXE6Da6YYFbrO74y1iEjHnNva2Iq9U4cUm51rHvLr+7fQY6khHpsKzCla1cbqm1K5Bto7l'
    'hrKhX0UtRV/HFuoT3QbiVrBZp7myKjhJDDxcr0gyyCiZAxTGMYghlPJIRPEOm8jeNuZti2aUucUZAChxBroIgM/n6H6IcLHbCYIQ'
    'xfyfWFsanY1Re8zYkDP+xaCTrYuMMQo/GuLUGrrzjKNSPcBQERvUI9OS7awJXhY+4E2megGjEWZrwsjDOlSm9VR8y335Ms6TH4Oi'
    '8cI9wKFYLsSl4DMWOarrivRJqZIRLUf3UTXvqMl4tD7KHn6ThwEqopezT9dXcA5IlXmogqAR5xAfrgoRrT5UFYIZmC9gJFAnTSqV'
    '2djj3WaE+AOWrNHqCc2PthcnwOwKfiibk93I4TIDqLnYTuhbOOU7XkmIGhrSIeJhQskFiLblURDaWjNhlEOuRmImmb6/2uqTta6D'
    'I5ml6UNlloH4hoJ/ZeeukuR+on53Jwq55ddsk9rXbU31oOxq+UnCVscSDXyO3wB7uR+GPPNc55eiwzj1yhd0QJTcRpcsV0Vb1xck'
    'DelQ0h763WDB8I74DGUEIP8NAUd3DzBQjVG5EgRNA7nZothYrhixl3bnpc7krY4CfFm9hG+vY2+NX16jGXJdVBGua6qfK149Q9S1'
    'nj2FeCMPFEi/3/s/uzLUiw=='
)


def _phase4_bootstrap_source() -> bytes:
    path = Path(__file__).resolve().parents[2] / "scripts" / "phase6" / "emr" / "phase4_step_bootstrap.py"
    try:
        raw = path.read_bytes()
    except OSError:
        raise GateError("phase4_step_bootstrap_source_unavailable") from None
    if hashlib.sha256(raw).hexdigest() != PHASE4_STEP_BOOTSTRAP_SOURCE_SHA256:
        raise GateError("phase4_step_bootstrap_source_pin_mismatch")
    return raw


def _phase4_stage_ref(ref, *, account, role):
    if type(ref) is not dict or set(ref) != {"uri", "versionId", "sha256", "bytes"}:
        raise GateError("phase4_stage_reference_shape_invalid")
    uri = ref["uri"]
    expected_bucket = "scholarchain-course-artifacts-" + account
    parsed = urlsplit(uri) if type(uri) is str else None
    if (parsed is None or parsed.scheme != "s3" or parsed.netloc != expected_bucket or
            not parsed.path.startswith("/artifacts/") or parsed.query or parsed.fragment or
            any(part in ("", ".", "..") for part in parsed.path[1:].split("/")) or "*" in parsed.path):
        raise GateError("phase4_stage_reference_uri_invalid")
    if (type(ref["versionId"]) is not str or not re.fullmatch(r"[A-Za-z0-9+=/_.-]{1,1024}", ref["versionId"]) or
            ref["versionId"] == "null" or not re.fullmatch(r"[0-9a-f]{64}", str(ref["sha256"]))):
        raise GateError("phase4_stage_reference_version_or_hash_invalid")
    limit = 16 * 1024 * 1024 if role == "request" else 2 * 1024 * 1024
    if type(ref["bytes"]) is not int or not 0 < ref["bytes"] <= limit:
        raise GateError("phase4_stage_reference_bytes_invalid")
    return ref


def _phase4_packed_bootstrap_literal(source: bytes) -> str:
    if hashlib.sha256(source).hexdigest() != PHASE4_STEP_BOOTSTRAP_SOURCE_SHA256:
        raise GateError("phase4_step_bootstrap_source_pin_mismatch")
    return ("import base64,hashlib,zlib\n" +
            "_p=" + repr(PHASE4_BOOTSTRAP_COMPRESSED_BASE64) + "\n" +
            "_s=zlib.decompress(base64.b64decode(_p,validate=True))\n" +
            "if hashlib.sha256(_s).hexdigest()!=" + repr(PHASE4_STEP_BOOTSTRAP_SOURCE_SHA256) + ": raise SystemExit('phase4_bootstrap_source_hash_mismatch')\n" +
            "exec(compile(_s,'<phase4-step-bootstrap>','exec'),{'__name__':'__main__'})\n")


def _validate_phase4_stage_submit_step(jar, row, resources, authority=None, execution_request_map=None):
    if type(jar) is not dict or set(jar) != {"Jar", "Args"} or jar.get("Jar") != "command-runner.jar":
        raise GateError("phase4_stage_submit_step_shape_invalid")
    argv = jar.get("Args")
    if (type(argv) is not list or len(argv) != 4 or any(type(value) is not str for value in argv) or
            argv[0:2] != ["python3", "-c"]):
        raise GateError("phase4_stage_submit_argv_invalid")
    if sum(len(value) for value in [jar["Jar"], *argv]) > 10240:
        raise GateError("phase4_step_string_limit_exceeded")
    source = _phase4_bootstrap_source()
    try:
        if argv[2] != _phase4_packed_bootstrap_literal(source):
            raise GateError("phase4_step_bootstrap_literal_mismatch")
        binding = json.loads(argv[3], object_pairs_hook=_unique_pairs, parse_constant=_bad_constant)
    except GateError:
        raise
    except Exception:
        raise GateError("phase4_bootstrap_binding_json_invalid") from None
    if (type(binding) is not dict or set(binding) != PHASE4_BOOTSTRAP_BINDING_KEYS or
            json.dumps(binding, sort_keys=True, separators=(",", ":")) != argv[3]):
        raise GateError("phase4_bootstrap_binding_not_canonical")
    account, region = binding["account"], binding["region"]
    if type(account) is not str or not re.fullmatch(r"\d{12}", account) or region != "us-east-2":
        raise GateError("phase4_bootstrap_account_or_region_invalid")
    if binding["schema"] != "scholarchain.phase4-bootstrap-binding.v2":
        raise GateError("phase4_bootstrap_binding_schema_invalid")
    if (type(binding["clusterId"]) is not str or not re.fullmatch(r"j-[A-Za-z0-9]{8,24}", binding["clusterId"]) or
            binding["clusterId"] != resources.get("emrClusterId")):
        raise GateError("phase4_bootstrap_cluster_mismatch")
    if binding["runId"] != row.get("runId") or not re.fullmatch(r"run-[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}", str(binding["runId"])):
        raise GateError("phase4_bootstrap_run_mismatch")
    if binding["sourceCommit"] != row.get("sourceCommit") or not re.fullmatch(r"[0-9a-f]{40}", str(binding["sourceCommit"])):
        raise GateError("phase4_bootstrap_source_commit_mismatch")
    if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._:-]{0,127}", str(binding["operationId"])):
        raise GateError("phase4_bootstrap_operation_id_invalid")
    if not re.fullmatch(r"[0-9a-f]{64}", str(binding["planSha256"])):
        raise GateError("phase4_bootstrap_plan_hash_invalid")
    try:
        _utc(binding["expiresAtUtc"], "phase4_bootstrap_expiry")
    except Exception:
        raise GateError("phase4_bootstrap_expiry_invalid") from None
    helper = _phase4_stage_ref(binding["helper"], account=account, role="helper")
    stager = _phase4_stage_ref(binding["stager"], account=account, role="stager")
    request_ref = _phase4_stage_ref(binding["request"], account=account, role="request")
    if helper["sha256"] != PHASE4_STAGE_SUBMIT_HELPER_SHA256 or stager["sha256"] != PHASE4_STAGE_SUBMIT_STAGER_SHA256:
        raise GateError("phase4_stage_tool_source_pin_mismatch")
    if len({helper["uri"], stager["uri"], request_ref["uri"]}) != 3:
        raise GateError("phase4_stage_references_not_distinct")
    runtime_uri = resources.get("sparkYarnArchiveUri")
    runtime_version = resources.get("sparkYarnArchiveVersionId")
    runtime_sha = resources.get("sparkYarnArchiveSha256")
    runtime_hdfs = resources.get("sparkYarnArchiveHdfsUri")
    runtime_bytes_text = resources.get("sparkYarnArchiveBytes")
    _s3_uri(runtime_uri, "approved_phase4_yarn_archive")
    runtime_parts = urlsplit(runtime_uri)
    if (type(runtime_uri) is not str or type(runtime_version) is not str or not runtime_version or runtime_version == "null" or
            type(runtime_sha) is not str or runtime_sha != PHASE4_YARN_RUNTIME_SHA256 or
            runtime_parts.netloc != "scholarchain-course-artifacts-" + account or
            not runtime_uri.startswith(f"s3://{runtime_parts.netloc}/artifacts/") or
            any(part in ("", ".", "..") for part in runtime_parts.path[1:].split("/")) or "*" in runtime_uri or
            type(runtime_hdfs) is not str or runtime_hdfs != PHASE4_YARN_RUNTIME_HDFS_URI or
            type(runtime_bytes_text) is not str or runtime_bytes_text != str(PHASE4_YARN_RUNTIME_BYTES)):
        raise GateError("phase4_approved_yarn_runtime_binding_missing")
    runtime_bytes = int(runtime_bytes_text)
    if runtime_bytes > 2 * 1024 * 1024 * 1024:
        raise GateError("phase4_approved_yarn_runtime_size_invalid")
    runtime_bucket = urlsplit(runtime_uri).netloc
    expected_runtime = {"uri": runtime_uri, "versionId": runtime_version, "sha256": runtime_sha,
        "bytes": runtime_bytes, "hdfsUri": runtime_hdfs}
    expected_runtime_manifest = {"schemaVersion": 1, "mode": "phase4-exact-version-hdfs-stage",
        "account": account, "region": region, "bucket": runtime_bucket, "runId": row["runId"],
        "hdfsRoot": runtime_hdfs.rsplit("/", 1)[0], "maxTotalBytes": runtime_bytes,
        "objects": [{"role": "approved-yarn-runtime-archive", "uri": runtime_uri,
            "versionId": runtime_version, "destination": runtime_hdfs,
            "relativePath": runtime_hdfs.rsplit("/", 1)[-1], "sha256": runtime_sha, "bytes": runtime_bytes}]}
    runtime_value, manifest_value = binding["runtimeArchive"], binding["runtimeStageManifest"]
    manifest_object = (manifest_value.get("objects")[0] if type(manifest_value) is dict and
        type(manifest_value.get("objects")) is list and len(manifest_value["objects"]) == 1 and
        type(manifest_value["objects"][0]) is dict else None)
    if (type(runtime_value) is not dict or set(runtime_value) != set(expected_runtime) or
            type(runtime_value.get("bytes")) is not int or type(manifest_value) is not dict or
            type(manifest_value.get("schemaVersion")) is not int or type(manifest_value.get("maxTotalBytes")) is not int or
            manifest_object is None or type(manifest_object.get("bytes")) is not int or
            runtime_value != expected_runtime or manifest_value != expected_runtime_manifest):
        raise GateError("phase4_yarn_runtime_request_binding_mismatch")
    if authority is not None:
        for key in ("account", "region", "clusterId", "operationId", "planSha256", "expiresAtUtc"):
            if binding[key] != authority[key]:
                raise GateError("phase4_bootstrap_" + key + "_authority_mismatch")
        _validate_phase4_execution_request(binding, row, resources, authority, execution_request_map)
    return binding


def _validate_phase4_execution_request(binding, row, resources, authority, request_map):
    if request_map is None:
        raw_map = resources.get("phase4ExecutionRequestsJson")
        try:
            request_map = json.loads(raw_map, object_pairs_hook=_unique_pairs, parse_constant=_bad_constant)
        except Exception:
            raise GateError("phase4_execution_request_map_invalid") from None
        if (type(request_map) is not dict or
                json.dumps(request_map, sort_keys=True, separators=(",", ":"), ensure_ascii=True) != raw_map):
            raise GateError("phase4_execution_request_map_invalid")
    if type(request_map) is not dict or type(request_map.get(row["runId"])) is not str:
        raise GateError("phase4_execution_request_map_mismatch")
    raw = request_map[row["runId"]]
    try:
        raw_bytes = raw.encode("utf-8")
    except UnicodeEncodeError:
        raise GateError("phase4_execution_request_utf8_invalid") from None
    if (len(raw_bytes) != binding["request"]["bytes"] or len(raw_bytes) > 16 * 1024 * 1024 or
            hashlib.sha256(raw_bytes).hexdigest() != binding["request"]["sha256"]):
        raise GateError("phase4_execution_request_raw_binding_mismatch")
    try:
        request_doc = json.loads(raw, object_pairs_hook=_unique_pairs, parse_constant=_bad_constant)
    except Exception:
        raise GateError("phase4_execution_request_json_invalid") from None
    root = Path(__file__).resolve().parents[2]
    helper_path = root / "scripts" / "phase6" / "emr" / "phase4_stage_and_submit.py"
    stager_path = root / "scripts" / "phase6" / "emr" / "ohio-candidate-20261112" / "stage_hdfs_bundle.py"
    try:
        if (hashlib.sha256(helper_path.read_bytes()).hexdigest() != PHASE4_STAGE_SUBMIT_HELPER_SHA256 or
                hashlib.sha256(stager_path.read_bytes()).hexdigest() != PHASE4_STAGE_SUBMIT_STAGER_SHA256):
            raise GateError("phase4_request_validator_source_pin_mismatch")
        spec = importlib.util.spec_from_file_location("phase4_pinned_request_validator", helper_path)
        if spec is None or spec.loader is None:
            raise GateError("phase4_request_validator_unavailable")
        module = importlib.util.module_from_spec(spec)
        sys.modules[spec.name] = module
        spec.loader.exec_module(module)
        module.validate_request(request_doc, helper_path=helper_path, stager_path=stager_path, now=authority.get("now"))
    except GateError:
        raise
    except Exception:
        raise GateError("phase4_execution_request_contract_invalid") from None
    expected_authority = {"account": binding["account"], "region": binding["region"],
        "clusterId": binding["clusterId"], "runId": binding["runId"],
        "operationId": binding["operationId"], "sourceCommit": binding["sourceCommit"],
        "planSha256": binding["planSha256"], "expiresAtUtc": binding["expiresAtUtc"]}
    for key, value in expected_authority.items():
        if request_doc.get(key) != value:
            raise GateError("phase4_execution_request_" + key + "_mismatch")
    config = request_doc.get("config")
    if (type(config) is not dict or config.get("uri") != row["hadoopConfigUri"] or
            config.get("sha256") != row["hadoopConfigSha256"] or config.get("bytes") != row["hadoopConfigBytes"]):
        raise GateError("phase4_execution_request_config_mismatch")
    if "hadoopConfigVersionId" in resources and config.get("versionId") != resources["hadoopConfigVersionId"]:
        raise GateError("phase4_execution_request_config_versionId_mismatch")
    jar = request_doc.get("phase4Jar")
    if (type(jar) is not dict or jar.get("uri") != resources.get("hadoopBundleUri") or
            jar.get("sha256") != resources.get("hadoopBundleSha256")):
        raise GateError("phase4_execution_request_jar_mismatch")
    if "hadoopBundleVersionId" in resources and jar.get("versionId") != resources["hadoopBundleVersionId"]:
        raise GateError("phase4_execution_request_jar_versionId_mismatch")
    if "hadoopBundleBytes" in resources:
        expected_jar_bytes = resources["hadoopBundleBytes"]
        if type(expected_jar_bytes) is str and re.fullmatch(r"[1-9][0-9]{0,9}", expected_jar_bytes):
            expected_jar_bytes = int(expected_jar_bytes)
        if type(expected_jar_bytes) is not int or jar.get("bytes") != expected_jar_bytes:
            raise GateError("phase4_execution_request_jar_bytes_mismatch")
    if (request_doc.get("helperSha256") != binding["helper"]["sha256"] or
            request_doc.get("stagerSha256") != binding["stager"]["sha256"] or
            request_doc.get("runtimeArchive") != binding["runtimeArchive"] or
            request_doc.get("runtimeStageManifest") != binding["runtimeStageManifest"]):
        raise GateError("phase4_execution_request_tool_or_runtime_mismatch")
    native = request_doc.get("executionBinding")
    expected_ref_keys = {"uri", "versionId", "sha256", "bytes", "hdfsUri", "rawUtf8"}
    if type(native) is not dict or set(native) != expected_ref_keys:
        raise GateError("phase4_native_execution_binding_reference_invalid")
    expected_bucket = f"scholarchain-course-artifacts-{authority['account']}"
    expected_hdfs = f"hdfs:///scholarchain/phase4/{row['runId']}/input/provenance/execution-binding.json"
    uri = native.get("uri")
    uri_parts = urlsplit(uri) if type(uri) is str else None
    if (type(uri) is not str or uri_parts.scheme != "s3" or uri_parts.netloc != expected_bucket or
            not uri_parts.path.startswith("/artifacts/") or
            uri_parts.query or uri_parts.fragment or "%" in uri or "*" in uri or
            any(part in ("", ".", "..") for part in uri_parts.path[1:].split("/")) or
            uri != f"s3://{expected_bucket}/{uri_parts.path.lstrip('/')}" or
            native.get("hdfsUri") != expected_hdfs or
            type(native.get("versionId")) is not str or not native["versionId"] or native["versionId"] == "null" or
            type(native.get("sha256")) is not str or not re.fullmatch(r"[0-9a-f]{64}", native["sha256"]) or
            type(native.get("bytes")) is not int or not 0 < native["bytes"] <= 2 * 1024 * 1024 or
            type(native.get("rawUtf8")) is not str):
        raise GateError("phase4_native_execution_binding_reference_invalid")
    other_uris = {config.get("uri"), jar.get("uri"), binding.get("request", {}).get("uri")}
    other_uris.update(obj.get("uri") for section in (request_doc.get("rawManifest"), request_doc.get("artifactManifest"))
        if type(section) is dict and type(section.get("objects")) is list for obj in section["objects"] if type(obj) is dict)
    if uri in other_uris:
        raise GateError("phase4_native_execution_binding_reference_collision")
    native_raw = native["rawUtf8"].encode("utf-8", "strict")
    if len(native_raw) != native["bytes"] or hashlib.sha256(native_raw).hexdigest() != native["sha256"]:
        raise GateError("phase4_native_execution_binding_raw_mismatch")
    try:
        native_doc = json.loads(native["rawUtf8"], object_pairs_hook=_unique_pairs, parse_constant=_bad_constant)
    except Exception:
        raise GateError("phase4_native_execution_binding_json_invalid") from None
    expected_fields = {"schema", "sourceCommit", "candidateSha256", "inputManifestSha256", "configSha256", "executionId", "runId", "inputManifestPath"}
    input_manifest = next((obj for obj in request_doc["artifactManifest"]["objects"] if obj.get("role") == "input-manifest"), None)
    if type(native_doc) is not dict or set(native_doc) != expected_fields:
        raise GateError("phase4_native_execution_binding_document_invalid")
    if (native_doc.get("schema") != "scholarchain.native-execution-binding.v1" or
            native_doc.get("sourceCommit") != "8edcd46c5dde47e29226bbf38a9de9515f5ffea1" or
            native_doc.get("candidateSha256") != "49ecb766c45d91c0121a5bd246989737f1c82c24e7d8f91a412eb8f6470f840d" or
            input_manifest is None or native_doc.get("inputManifestSha256") != input_manifest["sha256"] or
            native_doc.get("inputManifestPath") != input_manifest["destination"] or
            native_doc.get("configSha256") != config.get("sha256") or
            native_doc.get("executionId") != row.get("executionId") or native_doc.get("runId") != row["runId"]):
        raise GateError("phase4_native_execution_binding_authority_mismatch")


def _validate_phase4_step(recipe, row, resources, *, require_stage_submit=False, forbid_stage_submit=False, authority=None, execution_request_map=None):
    steps = recipe["parameters"].get("steps")
    if type(steps) is not list or len(steps) != 1: raise GateError("phase4_step_count_invalid")
    step = steps[0]
    if type(step) is not dict or set(step) != {"Name", "ActionOnFailure", "HadoopJarStep"} or step["ActionOnFailure"] != "CANCEL_AND_WAIT": raise GateError("phase4_step_shape_invalid")
    jar = step["HadoopJarStep"]
    if type(jar) is dict and jar.get("Jar") == "command-runner.jar":
        if forbid_stage_submit: raise GateError("phase4_stage_submit_only_for_host_ab")
        return _validate_phase4_stage_submit_step(jar, row, resources, authority, execution_request_map)
    if require_stage_submit: raise GateError("phase4_ab_requires_stage_submit")
    expected_main = "edu.uic.scholarchain.hadoop.Phase4Main"
    expected_args = [row["hadoopConfigUri"], row["hadoopConfigSha256"], str(row["hadoopConfigBytes"])]
    if type(jar) is not dict or set(jar) != {"Jar", "MainClass", "Args"} or jar["Jar"] != resources["hadoopBundleUri"] or jar["MainClass"] != expected_main or jar["Args"] != expected_args:
        raise GateError("phase4_native_cli_contract_mismatch")
    return None


def _validate_runtime_preflight(resources):
    required = {
        "sparkRuntimeManifestUri": ("uri", "manifest"), "sparkRuntimeManifestVersionId": ("version", "manifest"),
        "sparkRuntimeManifestSha256": ("sha", "manifest"), "sparkRuntimeEnvSha256": ("sha", "runtime_env"),
        "sparkRuntimeArchiveUri": ("uri", "spark_archive"), "sparkRuntimeArchiveVersionId": ("version", "spark_archive"),
        "sparkRuntimeArchiveSha256": ("sha", "spark_archive"), "sparkJdkArchiveUri": ("uri", "jdk_archive"),
        "sparkJdkArchiveVersionId": ("version", "jdk_archive"), "sparkJdkArchiveSha256": ("sha", "jdk_archive"),
        "sparkYarnArchiveUri": ("uri", "yarn_archive"), "sparkYarnArchiveVersionId": ("version", "yarn_archive"),
        "sparkYarnArchiveSha256": ("sha", "yarn_archive"), "sparkYarnArchiveHdfsUri": ("hdfs", "yarn_hdfs"),
        "sparkApplicationArtifactSha256": ("sha", "application"), "sparkRuntimePreflightSha256": ("sha", "preflight"),
    }
    values = {}
    for key, (kind, label) in required.items():
        value = resources.get(key)
        if kind == "sha": _sha(value, "approved_" + label + "_sha256")
        elif kind == "version" and (type(value) is not str or not value or value == "null"): raise GateError("runtime_" + label + "_version_binding_missing")
        elif kind == "uri": _s3_uri(value, "approved_runtime_" + label)
        elif kind == "hdfs" and (type(value) is not str or not re.fullmatch(r"(?:hdfs|viewfs)://[^\s?#]+", value)): raise GateError("runtime_yarn_hdfs_uri_invalid")
        values[key] = value
    if resources.get("sparkRuntimeManifestVersionId") == "null": raise GateError("runtime_manifest_version_binding_missing")
    for key, expected in (("sparkJavaRelease", "17.0.20.1+1"), ("sparkVersion", "3.5.7"), ("sparkScalaBinaryVersion", "2.13")):
        if resources.get(key) != expected: raise GateError("runtime_" + key + "_mismatch")
    for key in ("sparkJavaRelease", "sparkVersion", "sparkScalaBinaryVersion"): values[key] = resources[key]
    if resources.get("sparkApplicationArtifactSha256") != resources.get("sparkBundleSha256"): raise GateError("runtime_application_bundle_hash_mismatch")
    raw = resources.get("sparkRuntimePreflightJson")
    if type(raw) is not str or len(raw.encode("utf-8")) > 131072: raise GateError("runtime_preflight_receipt_missing_or_oversized")
    if hashlib.sha256(raw.encode("utf-8")).hexdigest() != values["sparkRuntimePreflightSha256"]: raise GateError("runtime_preflight_receipt_hash_mismatch")
    try: receipt = json.loads(raw, object_pairs_hook=_unique_pairs, parse_constant=_bad_constant)
    except Exception: raise GateError("runtime_preflight_receipt_invalid") from None
    expected_receipt = {
        "schema": "scholarchain.phase14-runtime-preflight.v1", "status": "LOCAL_DRIVER_PREFLIGHT", "verified": False,
        "observationScope": "operator-driver-only", "clusterIdentityObservation": "NOT_OBSERVED",
        "requestedClusterId": resources.get("emrClusterId"), "applicationObserved": False,
        "amObserved": False, "executorObserved": False, "jobSubmitted": False,
        "runtimeManifestUri": values["sparkRuntimeManifestUri"],
        "runtimeManifestVersionId": values["sparkRuntimeManifestVersionId"], "runtimeManifestSha256": values["sparkRuntimeManifestSha256"],
        "runtimeEnvSha256": values["sparkRuntimeEnvSha256"], "sparkArchiveUri": values["sparkRuntimeArchiveUri"],
        "sparkArchiveVersionId": values["sparkRuntimeArchiveVersionId"], "sparkArchiveSha256": values["sparkRuntimeArchiveSha256"],
        "jdkArchiveUri": values["sparkJdkArchiveUri"], "jdkArchiveVersionId": values["sparkJdkArchiveVersionId"], "jdkArchiveSha256": values["sparkJdkArchiveSha256"],
        "yarnArchiveUri": values["sparkYarnArchiveUri"], "yarnArchiveVersionId": values["sparkYarnArchiveVersionId"],
        "yarnArchiveSha256": values["sparkYarnArchiveSha256"], "yarnArchiveHdfsUri": values["sparkYarnArchiveHdfsUri"],
        "javaRelease": values["sparkJavaRelease"], "sparkVersion": values["sparkVersion"],
        "scalaBinaryVersion": values["sparkScalaBinaryVersion"], "applicationJarSha256": values["sparkApplicationArtifactSha256"]}
    if type(receipt) is not dict or any(receipt.get(k) != v for k, v in expected_receipt.items()): raise GateError("runtime_preflight_receipt_binding_mismatch")
    if type(receipt.get("driverClasspathInventorySha256")) is not str or not re.fullmatch(r"[0-9a-f]{64}", receipt["driverClasspathInventorySha256"]): raise GateError("runtime_preflight_classpath_binding_missing")
    if type(receipt.get("sparkJarCount")) is not int or receipt["sparkJarCount"] < 1: raise GateError("runtime_preflight_classpath_binding_missing")


def _phase6_parse_canonical_map(raw, label, expected_keys, *, max_bytes=8 * 1024 * 1024):
    if type(raw) is not str or len(raw.encode("utf-8")) > max_bytes:
        raise GateError(label + "_missing_or_oversized")
    try:
        value = json.loads(raw, object_pairs_hook=_unique_pairs, parse_constant=_bad_constant)
    except Exception:
        raise GateError(label + "_invalid") from None
    if (type(value) is not dict or set(value) != set(expected_keys) or
            json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=True) != raw):
        raise GateError(label + "_not_canonical_or_scope_mismatch")
    return value


def _phase6_hdfs_uri(value, label):
    if (type(value) is not str or len(value) > 2048 or not value.startswith("hdfs:///") or
            any(part in ("", ".", "..") for part in urlsplit(value).path.split("/")[1:]) or
            urlsplit(value).query or urlsplit(value).fragment):
        raise GateError(label + "_hdfs_uri_invalid")
    return value


def _phase6_validate_ref(value, label, *, hdfs=False, local=False):
    expected = PHASE6_LOCAL_HDFS_REF_KEYS if local else PHASE6_HDFS_REF_KEYS if hdfs else PHASE6_REF_KEYS
    if type(value) is not dict or set(value) != expected:
        raise GateError(label + "_reference_shape_invalid")
    _s3_uri(value["uri"], label + "_uri")
    if (type(value["versionId"]) is not str or not value["versionId"] or value["versionId"] == "null" or
            len(value["versionId"]) > 1024):
        raise GateError(label + "_version_invalid")
    _sha(value["sha256"], label + "_sha256")
    if type(value["bytes"]) is not int or not 1 <= value["bytes"] <= 2 * 1024 * 1024 * 1024:
        raise GateError(label + "_bytes_invalid")
    if hdfs or local:
        _phase6_hdfs_uri(value["hdfsUri"], label)
    expected_alias = "phase5-policy.conf" if "policy" in label.lower() else "build.sbt"
    if local and value["localAlias"] != expected_alias:
        raise GateError(label + "_local_alias_invalid")
    return value


def _phase6_json_diff_paths(before, after, prefix=""):
    if type(before) is dict and type(after) is dict:
        paths = []
        for key in sorted(set(before) | set(after)):
            child = prefix + "/" + str(key).replace("~", "~0").replace("/", "~1")
            if key not in before or key not in after:
                paths.append(child)
            else:
                paths.extend(_phase6_json_diff_paths(before[key], after[key], child))
        return paths
    if type(before) is list and type(after) is list:
        if before == after: return []
        # Arrays are atomic for this closed contract: only selectedQueries may differ.
        return [prefix]
    return [] if type(before) is type(after) and before == after else [prefix]


def _phase6_validate_request_document(raw, row, resources, request, approval, now):
    if type(raw) is not str or len(raw.encode("utf-8")) > 256 * 1024:
        raise GateError("phase6_request_document_missing_or_oversized")
    try:
        doc = json.loads(raw, object_pairs_hook=_unique_pairs, parse_constant=_bad_constant)
    except Exception:
        raise GateError("phase6_request_document_invalid") from None
    if (type(doc) is not dict or set(doc) != PHASE6_REQUEST_KEYS or doc.get("schema") != PHASE6_REQUEST_SCHEMA or
            json.dumps(doc, sort_keys=True, separators=(",", ":"), ensure_ascii=True) != raw):
        raise GateError("phase6_request_document_schema_invalid")
    expected = {
        "account": request["identity"]["account"], "region": request["identity"]["region"],
        "clusterId": resources.get("emrClusterId"), "runId": row["runId"],
        "operationId": request["runId"], "sourceCommit": request["source"]["commit"],
        "applicationSourceCommit": resources.get("applicationSourceRevision"),
        "candidateSha256": resources.get("applicationCandidateContentSha256"),
        "planSha256": request["deployment"]["planSha256"], "expiresAtUtc": approval["expiresAtUtc"],
    }
    if any(doc.get(key) != value for key, value in expected.items()):
        raise GateError("phase6_request_document_authority_mismatch")
    try: _utc(doc["expiresAtUtc"], "phase6_request_expiry")
    except Exception: raise GateError("phase6_request_expiry_invalid") from None
    if now >= _utc(doc["expiresAtUtc"], "phase6_request_expiry"):
        raise GateError("phase6_request_expired")
    experiment = request.get("experiment")
    experiment_id = experiment.get("experimentId") if type(experiment) is dict else None
    if experiment_id not in ("phase15-A", "phase15-B"):
        raise GateError("phase6_spark_profile_not_bound_to_ab_experiment")
    _phase6_validate_spark_resources(doc.get("sparkResources"), experiment_id[-1])
    refs = {
        "sparkBundle": (False, False), "phase6ConfigTemplate": (False, False),
        "executionBindingTemplate": (False, False), "inputManifest": (True, False),
        "policyFile": (True, True), "buildFile": (True, True),
        "runtimeYarnArchive": (True, False), "runtimeManifest": (False, False),
    }
    for name, (with_hdfs, local) in refs.items(): _phase6_validate_ref(doc[name], "phase6_" + name, hdfs=with_hdfs, local=local)
    resolver = doc["resolverArtifact"]
    _phase6_validate_ref(resolver, "phase6_resolver_artifact")
    resolver_uri = urlsplit(resolver["uri"])
    expected_resolver_bucket = f"scholarchain-course-artifacts-{request['identity']['account']}"
    if (resolver_uri.netloc != expected_resolver_bucket or
            not resolver_uri.path.startswith("/artifacts/phase15/") or
            resolver["sha256"] != PHASE6_RESOLVER_JAR_SHA256 or resolver["bytes"] != PHASE6_RESOLVER_JAR_BYTES):
        raise GateError("phase6_resolver_artifact_pin_mismatch")
    resolver_limits = doc["resolverLimits"]
    resolver_caps = {"maxUncompressedBytes": 512 * 1024 * 1024, "maxRecords": 1_000_000,
        "maxFiles": 4096, "maxOutputBytes": 16 * 1024 * 1024}
    if (type(resolver_limits) is not dict or set(resolver_limits) != set(resolver_caps) or
            any(type(resolver_limits[key]) is not int or not 1 <= resolver_limits[key] <= cap
                for key, cap in resolver_caps.items())):
        raise GateError("phase6_resolver_limits_invalid")
    archive = doc["codeRootArchive"]
    if (type(archive) is not dict or set(archive) != PHASE6_REF_KEYS | {"subtreePath", "treeSha256"} or
            type(archive["subtreePath"]) is not str or not archive["subtreePath"] or
            Path(archive["subtreePath"]).is_absolute() or ".." in Path(archive["subtreePath"]).parts):
        raise GateError("phase6_code_root_archive_shape_invalid")
    _phase6_validate_ref({key: archive[key] for key in PHASE6_REF_KEYS}, "phase6_code_root_archive")
    _sha(archive["treeSha256"], "phase6_code_root_tree_sha256")
    if type(doc["stageManifests"]) is not list or not 1 <= len(doc["stageManifests"]) <= 2:
        raise GateError("phase6_stage_manifest_count_or_bucket_invalid")
    for stage in doc["stageManifests"]:
        if type(stage) is not dict or set(stage) != {"bucket", "manifest"}:
            raise GateError("phase6_stage_manifest_shape_invalid")
        _phase6_validate_ref(stage["manifest"], "phase6_stage_manifest")
        if (type(stage["bucket"]) is not str or not re.fullmatch(r"[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]$", stage["bucket"]) or
                urlsplit(stage["manifest"]["uri"]).netloc != stage["bucket"]):
            raise GateError("phase6_stage_manifest_bucket_mismatch")
    if len({x["bucket"] for x in doc["stageManifests"]}) != len(doc["stageManifests"]):
        raise GateError("phase6_stage_manifest_count_or_bucket_invalid")
    pair = doc["pairSelection"]
    if (type(pair) is not dict or set(pair) != {"procedureSha256", "windowLabel", "minimumSelectedPairs", "maximumSelectedPairs"} or
            type(pair["windowLabel"]) is not str or not pair["windowLabel"] or
            type(pair["minimumSelectedPairs"]) is not int or pair["minimumSelectedPairs"] != 1 or
            type(pair["maximumSelectedPairs"]) is not int or pair["maximumSelectedPairs"] != 1):
        raise GateError("phase6_pair_selection_shape_invalid")
    _sha(pair["procedureSha256"], "phase6_pair_selection_procedure_sha256")
    if (PHASE6_PAIR_SELECTION_POLICY_SHA256 is None or PHASE6_PAIR_SELECTION_SOURCE_SHA256 is None or
            pair["procedureSha256"] != PHASE6_PAIR_SELECTION_SOURCE_SHA256):
        raise GateError("phase6_pair_selection_procedure_unqualified")
    _phase6_validate_ref(doc["selectorModule"], "phase6_selector_module")
    if doc["selectorModule"]["sha256"] != PHASE6_PAIR_SELECTION_SOURCE_SHA256:
        raise GateError("phase6_selector_module_unqualified")
    phase4 = doc["phase4Outputs"]
    phase4_keys = {"producerRunId", "snapshot", "hadoopOutputRoot", "hadoopConfigSha256",
        "inputManifestSha256", "executionId", "nativeGraphRoot", "resolutionPath"}
    if type(phase4) is not dict or set(phase4) != phase4_keys or not re.fullmatch(r"run-[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}", str(phase4["producerRunId"])):
        raise GateError("phase6_phase4_output_binding_invalid")
    if (phase4["producerRunId"] != row["runId"] or phase4["snapshot"] != row.get("snapshotId") or
            phase4["hadoopConfigSha256"] != row.get("hadoopConfigSha256") or
            phase4["inputManifestSha256"] != row.get("inputManifestSha256") or
            phase4["executionId"] != row.get("executionId")):
        raise GateError("phase6_phase4_output_row_binding_mismatch")
    if (type(phase4["snapshot"]) is not str or not phase4["snapshot"].strip() or
            type(phase4["executionId"]) is not str or not phase4["executionId"].strip()):
        raise GateError("phase6_phase4_output_binding_invalid")
    _sha(phase4["hadoopConfigSha256"], "phase6_phase4_hadoop_config_sha256")
    _sha(phase4["inputManifestSha256"], "phase6_phase4_input_manifest_sha256")
    if phase4["inputManifestSha256"] != doc["inputManifest"]["sha256"]:
        raise GateError("phase6_phase4_input_manifest_binding_mismatch")
    _phase6_hdfs_uri(phase4["hadoopOutputRoot"], "phase6_phase4_hadoop_output_root")
    expected_phase4_suffix = f"/run={phase4['producerRunId']}/snapshot={phase4['snapshot']}"
    if not phase4["hadoopOutputRoot"].endswith(expected_phase4_suffix):
        raise GateError("phase6_phase4_hadoop_output_root_mismatch")
    _phase6_hdfs_uri(phase4["nativeGraphRoot"], "phase6_phase4_graph")
    if phase4["nativeGraphRoot"] != phase4["hadoopOutputRoot"].rstrip("/") + "/graph-export/schema_version=1":
        raise GateError("phase6_phase4_graph_root_mismatch")
    _phase6_hdfs_uri(phase4["resolutionPath"], "phase6_phase4_resolution")
    paths = doc["paths"]
    path_keys = {"nativeGraphRoot", "resolutionPath", "outputRoot", "checkpointDir", "eventLogDir", "inputManifestPath", "derivationReceiptPath", "phase4GraphInventoryPath"}
    if type(paths) is not dict or set(paths) != path_keys:
        raise GateError("phase6_paths_shape_invalid")
    for key, value in paths.items(): _phase6_hdfs_uri(value, "phase6_" + key)
    if paths["nativeGraphRoot"] != phase4["nativeGraphRoot"] or paths["resolutionPath"] != phase4["resolutionPath"] or paths["inputManifestPath"] != doc["inputManifest"]["hdfsUri"]:
        raise GateError("phase6_paths_source_mismatch")
    export = doc["export"]
    if type(export) is not dict or set(export) != {"bucket", "hdfsRoot", "destinationPrefix"}:
        raise GateError("phase6_export_shape_invalid")
    _phase6_hdfs_uri(export["hdfsRoot"], "phase6_export_root")
    expected_export_prefix = f"emr/{row['runId']}/{PHASE6_EXPORT_PREFIX_SUFFIX}"
    expected_phase4_summary_prefix = (expected_export_prefix + "/phase4-summary/run=" +
        phase4["producerRunId"] + "/snapshot=" + phase4["snapshot"])
    if (export["destinationPrefix"] != expected_export_prefix or
            row.get("sparkOutputPrefix") != expected_export_prefix + "/output" or
            row.get("eventLogPrefix") != expected_export_prefix + "/events" or
            row.get("hadoopOutputPrefix") != expected_phase4_summary_prefix or
            row.get("eventLogBucket") != export.get("bucket") or
            paths["outputRoot"] != export["hdfsRoot"].rstrip("/") + "/output" or
            paths["checkpointDir"] != export["hdfsRoot"].rstrip("/") + "/checkpoints" or
            paths["eventLogDir"] != export["hdfsRoot"].rstrip("/") + "/events" or
            paths["derivationReceiptPath"] != export["hdfsRoot"].rstrip("/") + "/input/phase6-derivation.json" or
            paths["phase4GraphInventoryPath"] != export["hdfsRoot"].rstrip("/") + "/input/phase4-graph-inventory.json"):
        raise GateError("phase6_export_paths_not_exact")
    pins = doc["toolPins"]
    if type(pins) is not dict or set(pins) != PHASE6_TOOL_PIN_KEYS:
        raise GateError("phase6_tool_pins_shape_invalid")
    for key, value in pins.items(): _sha(value, "phase6_tool_pin_" + key)
    if (doc["sparkBundle"]["uri"] != resources.get("sparkBundleUri") or
            doc["sparkBundle"]["sha256"] != resources.get("sparkBundleSha256") or
            doc["phase6ConfigTemplate"]["uri"] != row["sparkConfigUri"] or
            doc["phase6ConfigTemplate"]["sha256"] != row["sparkConfigSha256"] or
            doc["executionBindingTemplate"]["uri"] != row["sparkBindingUri"] or
            doc["executionBindingTemplate"]["sha256"] != row["sparkBindingSha256"] or
            doc["inputManifest"]["sha256"] != row["inputManifestSha256"] or
            doc["inputManifest"]["hdfsUri"] != paths["inputManifestPath"] or
            doc["export"]["bucket"] != row.get("outputBucket") or
            doc["runtimeYarnArchive"]["sha256"] != resources.get("sparkYarnArchiveSha256") or
            doc["runtimeYarnArchive"]["versionId"] != resources.get("sparkYarnArchiveVersionId") or
            doc["runtimeYarnArchive"]["hdfsUri"] != resources.get("sparkYarnArchiveHdfsUri") or
            pins["helperSha256"] != PHASE6_STAGE_SUBMIT_HELPER_SHA256 or
            pins["stagerSha256"] != PHASE4_STAGE_SUBMIT_STAGER_SHA256 or
            pins["runtimeEnvSha256"] != resources.get("sparkRuntimeEnvSha256")):
        raise GateError("phase6_request_document_existing_binding_mismatch")
    return doc


def _phase6_validate_spark_resources(value, expected_profile):
    keys = {"profile", "executorCores", "executorMemoryMiB", "executorMemoryOverheadMiB", "driverCores",
        "driverMemoryMiB", "driverMemoryOverheadMiB", "dynamicAllocation", "executorInstances",
        "defaultParallelism", "sqlShufflePartitions"}
    if (type(value) is not dict or set(value) != keys or expected_profile not in ("A", "B") or
            value.get("profile") != expected_profile):
        raise GateError("phase6_spark_resources_shape_invalid")
    expected = {"profile": value["profile"], "executorCores": 1, "executorMemoryMiB": 2048,
        "executorMemoryOverheadMiB": 512, "driverCores": 1, "driverMemoryMiB": 2048,
        "driverMemoryOverheadMiB": 512, "dynamicAllocation": False, "executorInstances": 2,
        "defaultParallelism": 8, "sqlShufflePartitions": 8}
    if expected_profile == "B":
        expected.update({"dynamicAllocation": True, "defaultParallelism": 20, "sqlShufflePartitions": 20})
    if value != expected or any(type(value[k]) is not type(expected[k]) for k in keys):
        raise GateError("phase6_spark_resources_profile_invalid")
    return value


def _phase6_validate_template_documents(raw_map, request_map, rows):
    run_ids = [row["runId"] for row in rows]
    docs = _phase6_parse_canonical_map(raw_map, "phase6_template_documents", run_ids)
    requests = _phase6_parse_canonical_map(request_map, "phase6_execution_requests", run_ids)
    out = {}
    for row in rows:
        run_id = row["runId"]
        doc = docs[run_id]
        if type(doc) is not dict or set(doc) != {"config", "executionBinding"} or any(type(v) is not str for v in doc.values()):
            raise GateError("phase6_template_document_shape_invalid")
        request_raw = requests[run_id]
        if type(request_raw) is not str:
            raise GateError("phase6_execution_request_value_invalid")
        for name, raw_doc, ref_name in (("config", doc["config"], "phase6ConfigTemplate"),
                                        ("executionBinding", doc["executionBinding"], "executionBindingTemplate")):
            try: parsed = json.loads(request_raw, object_pairs_hook=_unique_pairs, parse_constant=_bad_constant)
            except Exception: raise GateError("phase6_execution_request_invalid") from None
            if type(parsed) is not dict or parsed.get("schema") != PHASE6_REQUEST_SCHEMA or type(parsed.get(ref_name)) is not dict:
                raise GateError("phase6_execution_request_template_reference_invalid")
            ref = parsed[ref_name]
            raw_bytes = raw_doc.encode("utf-8")
            if len(raw_bytes) != ref.get("bytes") or hashlib.sha256(raw_bytes).hexdigest() != ref.get("sha256"):
                raise GateError("phase6_template_document_raw_binding_mismatch")
        out[run_id] = {"config": doc["config"], "executionBinding": doc["executionBinding"], "requestRaw": request_raw}
    return out


def _phase6_validate_template_pair(request_doc, templates, row):
    config_raw, binding_raw = templates["config"], templates["executionBinding"]
    config_ref, binding_ref = request_doc["phase6ConfigTemplate"], request_doc["executionBindingTemplate"]
    for name, value, ref, limit in (("config", config_raw, config_ref, 1024 * 1024),
                                    ("execution_binding", binding_raw, binding_ref, 64 * 1024)):
        raw = value.encode("utf-8")
        if len(raw) != ref["bytes"] or len(raw) > limit or hashlib.sha256(raw).hexdigest() != ref["sha256"]:
            raise GateError("phase6_template_" + name + "_raw_binding_mismatch")
    try:
        config = json.loads(config_raw, object_pairs_hook=_unique_pairs, parse_constant=_bad_constant)
        binding = json.loads(binding_raw, object_pairs_hook=_unique_pairs, parse_constant=_bad_constant)
    except Exception:
        raise GateError("phase6_template_document_json_invalid") from None
    if type(config) is not dict or type(binding) is not dict:
        raise GateError("phase6_template_document_object_required")
    paths, phase4 = request_doc["paths"], request_doc["phase4Outputs"]
    profile = request_doc["sparkResources"]["profile"]
    expected_partitions = 8 if profile == "A" else 20
    if (config.get("nativeGraphRoot") != phase4["nativeGraphRoot"] or
            config.get("resolutionPath") != phase4["resolutionPath"] or
            config.get("outputRoot") != paths["outputRoot"] or
            config.get("checkpointDir") != paths["checkpointDir"] or
            config.get("policyPath") != request_doc["policyFile"]["localAlias"] or
            config.get("buildPath") != request_doc["buildFile"]["localAlias"] or
            config.get("codeRoot") != "code/" + request_doc["codeRootArchive"]["subtreePath"] or
            config.get("sourceHash") != "unavailable" or config.get("resolutionHash") != "unavailable" or
            type(config.get("partitions")) is not int or config["partitions"] != expected_partitions):
        raise GateError("phase6_template_config_path_or_hash_semantics_invalid")
    if (binding.get("sourceCommit") != request_doc["applicationSourceCommit"] or
            binding.get("candidateSha256") != request_doc["candidateSha256"] or
            binding.get("inputManifestSha256") != request_doc["inputManifest"]["sha256"] or
            binding.get("inputManifestPath") != paths["inputManifestPath"] or
            binding.get("runId") != row["runId"] or binding.get("configSha256") != config_ref["sha256"]):
        raise GateError("phase6_template_execution_binding_invalid")
    return config, binding


def _phase6_validate_host_documents(resources, rows, request, approval, now):
    raw_requests = resources.get(PHASE6_HOST_REQUEST_MAP_KEY)
    raw_templates = resources.get(PHASE6_TEMPLATE_DOCUMENT_MAP_KEY)
    templates = _phase6_validate_template_documents(raw_templates, raw_requests, rows)
    validated = {}
    for row in rows:
        run_id = row["runId"]
        pair = templates[run_id]
        doc = _phase6_validate_request_document(pair["requestRaw"], row, resources, request, approval, now)
        config_doc, binding_doc = _phase6_validate_template_pair(doc, pair, row)
        validated[run_id] = {"request": doc, "configTemplate": config_doc, "bindingTemplate": binding_doc,
            "rawConfigTemplate": pair["config"], "rawBindingTemplate": pair["executionBinding"],
            "requestRaw": pair["requestRaw"]}
    return validated


def _phase6_validate_derivation_receipt(raw, request_doc, templates, verified_phase4=None):
    if type(raw) is not str or len(raw.encode("utf-8")) > 4 * 1024 * 1024:
        raise GateError("phase6_derivation_receipt_missing_or_oversized")
    try: receipt = json.loads(raw, object_pairs_hook=_unique_pairs, parse_constant=_bad_constant)
    except Exception: raise GateError("phase6_derivation_receipt_invalid") from None
    keys = {"schema", "authority", "templateConfig", "templateExecutionBinding", "selectorSourceSha256",
        "selectionPolicySha256", "selectedPair", "phase4Outputs", "actualConfig", "actualExecutionBinding", "jsonPathDiff"}
    if type(receipt) is not dict or set(receipt) != keys or receipt.get("schema") != PHASE6_DERIVATION_SCHEMA:
        raise GateError("phase6_derivation_receipt_schema_invalid")
    config_raw, binding_raw = templates["config"], templates["executionBinding"]
    template_cfg = receipt["templateConfig"]
    template_binding_doc = receipt["templateExecutionBinding"]
    actual_cfg = receipt["actualConfig"]
    actual_binding_doc = receipt["actualExecutionBinding"]
    for name, item, template in (("template_config", template_cfg, True), ("template_binding", template_binding_doc, True),
                                 ("actual_config", actual_cfg, False), ("actual_binding", actual_binding_doc, False)):
        wanted = {"rawUtf8", "sha256", "bytes", "uri", "versionId"} if template else {"rawUtf8", "sha256", "bytes"}
        if type(item) is not dict or set(item) != wanted or type(item["rawUtf8"]) is not str:
            raise GateError("phase6_derivation_" + name + "_raw_missing")
        if template:
            _phase6_validate_ref({"uri": item["uri"], "versionId": item["versionId"],
                "sha256": item["sha256"], "bytes": item["bytes"]}, "phase6_receipt_" + name)
        raw_bytes = item["rawUtf8"].encode("utf-8")
        if type(item["bytes"]) is not int or item["bytes"] != len(raw_bytes) or hashlib.sha256(raw_bytes).hexdigest() != item["sha256"]:
            raise GateError("phase6_derivation_" + name + "_raw_hash_mismatch")
    if (template_cfg["rawUtf8"] != config_raw or template_binding_doc["rawUtf8"] != binding_raw or
            (template_cfg["uri"], template_cfg["versionId"], template_cfg["sha256"], template_cfg["bytes"]) !=
            tuple(request_doc["phase6ConfigTemplate"][key] for key in ("uri", "versionId", "sha256", "bytes")) or
            (template_binding_doc["uri"], template_binding_doc["versionId"], template_binding_doc["sha256"], template_binding_doc["bytes"]) !=
            tuple(request_doc["executionBindingTemplate"][key] for key in ("uri", "versionId", "sha256", "bytes")) or
            template_cfg["sha256"] != request_doc["phase6ConfigTemplate"]["sha256"] or
            template_binding_doc["sha256"] != request_doc["executionBindingTemplate"]["sha256"]):
        raise GateError("phase6_derivation_template_reference_mismatch")
    try:
        template_config = json.loads(config_raw, object_pairs_hook=_unique_pairs, parse_constant=_bad_constant)
        template_binding = json.loads(binding_raw, object_pairs_hook=_unique_pairs, parse_constant=_bad_constant)
        actual_config = json.loads(actual_cfg["rawUtf8"], object_pairs_hook=_unique_pairs, parse_constant=_bad_constant)
        actual_binding = json.loads(actual_binding_doc["rawUtf8"], object_pairs_hook=_unique_pairs, parse_constant=_bad_constant)
    except Exception: raise GateError("phase6_derivation_json_invalid") from None
    if type(template_config) is not dict or type(actual_config) is not dict or type(template_binding) is not dict or type(actual_binding) is not dict:
        raise GateError("phase6_derivation_json_object_required")
    if (json.dumps(actual_config, sort_keys=True, separators=(",", ":"), ensure_ascii=True) != actual_cfg["rawUtf8"] or
            json.dumps(actual_binding, sort_keys=True, separators=(",", ":"), ensure_ascii=True) != actual_binding_doc["rawUtf8"]):
        raise GateError("phase6_derivation_actual_json_not_canonical")
    if (_phase6_json_diff_paths(template_config, actual_config) != ["/selectedQueries"] or
            _phase6_json_diff_paths(template_binding, actual_binding) != ["/configSha256"] or
            receipt["jsonPathDiff"] != {"config": ["/selectedQueries"], "executionBinding": ["/configSha256"]}):
        raise GateError("phase6_derivation_diff_outside_allowlist")
    selected_pair = receipt["selectedPair"]
    pair_keys = {"source", "target", "workId", "year", "windowLabel", "windowStart", "windowEnd",
        "nativeMentionA", "nativeMentionB", "nativeWorkId", "pairCandidateSourceRecordId", "authorPaperSourceRecordIds"}
    windows = template_config.get("windows")
    if (type(selected_pair) is not dict or set(selected_pair) != pair_keys or
            type(selected_pair.get("year")) is not int or type(selected_pair.get("windowStart")) is not int or
            type(selected_pair.get("windowEnd")) is not int or
            type(selected_pair.get("source")) is not str or type(selected_pair.get("target")) is not str or
            not re.fullmatch(r"researcher:scholarchain:phase6:[0-9a-f]{64}", selected_pair["source"]) or
            not re.fullmatch(r"researcher:scholarchain:phase6:[0-9a-f]{64}", selected_pair["target"]) or
            selected_pair["source"] >= selected_pair["target"] or
            type(selected_pair.get("workId")) is not str or
            not re.fullmatch(r"work:scholarchain:phase6:[0-9a-f]{64}", selected_pair["workId"]) or
            any(type(selected_pair.get(key)) is not str or not selected_pair[key].strip() or
                any(ord(char) < 32 for char in selected_pair[key]) for key in
                ("nativeMentionA", "nativeMentionB", "nativeWorkId", "pairCandidateSourceRecordId")) or
            selected_pair["nativeMentionA"] == selected_pair["nativeMentionB"] or
            type(selected_pair.get("authorPaperSourceRecordIds")) is not list or
            not selected_pair["authorPaperSourceRecordIds"] or
            any(type(v) is not str or not v for v in selected_pair["authorPaperSourceRecordIds"]) or
            selected_pair["authorPaperSourceRecordIds"] != sorted(set(selected_pair["authorPaperSourceRecordIds"])) or
            type(windows) is not list or
            selected_pair.get("windowLabel") != request_doc["pairSelection"]["windowLabel"] or
            len([w for w in windows if type(w) is dict and w.get("label") == selected_pair.get("windowLabel")]) != 1):
        raise GateError("phase6_derivation_selected_pair_invalid")
    selected_window = next(w for w in windows if type(w) is dict and w.get("label") == selected_pair["windowLabel"])
    if (selected_pair["windowStart"] != selected_window.get("startYear") or
            selected_pair["windowEnd"] != selected_window.get("endYear") or
            not selected_pair["windowStart"] <= selected_pair["year"] <= selected_pair["windowEnd"] or
            actual_config.get("selectedQueries") != [{"source": selected_pair.get("source"), "target": selected_pair.get("target")} ]):
        raise GateError("phase6_derivation_selected_pair_window_or_query_mismatch")
    phase4_expected = receipt.get("phase4Outputs")
    phase4_keys = {"phase4RunId", "phase4OutputManifestSha256", "graphRelationInventorySha256", "resolutionSha256"}
    if (actual_binding.get("configSha256") != actual_cfg["sha256"] or
            type(phase4_expected) is not dict or set(phase4_expected) != phase4_keys or
            phase4_expected.get("phase4RunId") != request_doc["phase4Outputs"].get("producerRunId") or
            any(type(phase4_expected.get(k)) is not str or not re.fullmatch(r"[0-9a-f]{64}", phase4_expected[k])
                for k in ("phase4OutputManifestSha256", "graphRelationInventorySha256", "resolutionSha256"))):
        raise GateError("phase6_derivation_receipt_content_mismatch")
    if verified_phase4 is not None and any(phase4_expected.get(receipt_key) != verified_phase4.get(kind)
            for receipt_key, kind in (("phase4OutputManifestSha256", "summary"),
                                      ("graphRelationInventorySha256", "graph_inventory"),
                                      ("resolutionSha256", "resolution"))):
        raise GateError("phase6_derivation_phase4_evidence_digest_mismatch")
    authority_keys = {"host", "app", "runId", "clusterId", "planSha256", "operation"}
    authority = receipt["authority"]
    expected_authority = {"host": request_doc["sourceCommit"], "app": request_doc["applicationSourceCommit"],
        "runId": request_doc["runId"], "clusterId": request_doc["clusterId"],
        "planSha256": request_doc["planSha256"], "operation": request_doc["operationId"]}
    if type(authority) is not dict or set(authority) != authority_keys or authority != expected_authority:
        raise GateError("phase6_derivation_receipt_authority_mismatch")
    if (receipt["selectorSourceSha256"] != request_doc["pairSelection"]["procedureSha256"] or
            PHASE6_PAIR_SELECTION_SOURCE_SHA256 is None or
            receipt["selectorSourceSha256"] != PHASE6_PAIR_SELECTION_SOURCE_SHA256 or
            PHASE6_PAIR_SELECTION_POLICY_SHA256 is None or
            receipt["selectionPolicySha256"] != PHASE6_PAIR_SELECTION_POLICY_SHA256):
        raise GateError("phase6_derivation_selector_source_unqualified")
    return receipt


def _phase6_pack_validated_derived_inputs(context: dict, bucket: str, key: str) -> dict:
    """Expose only the exact receipt bytes and S3 object identity already validated in this session."""
    raw = context.get("receiptRawUtf8")
    reference = {"bucket": bucket, "key": key, "versionId": context.get("receiptVersionId"),
        "sha256": context.get("receiptSha256"), "bytes": context.get("receiptBytes")}
    if (type(raw) is not str or hashlib.sha256(raw.encode("utf-8")).hexdigest() != reference["sha256"] or
            len(raw.encode("utf-8")) != reference["bytes"] or
            type(reference["versionId"]) is not str or not reference["versionId"]):
        raise GateError("phase6_validated_derivation_receipt_return_binding_invalid")
    return {"schema": "scholarchain.phase6-validated-derived-inputs.v1",
        "receiptObject": reference, "receiptRawUtf8": raw}


def _phase6_validate_evidence_manifest(raw, request_doc, row):
    """Validate the helper's bounded export index before following any object reference."""
    if type(raw) is not bytes or len(raw) > 8 * 1024 * 1024:
        raise GateError("phase6_evidence_manifest_bytes_invalid")
    try:
        text = raw.decode("utf-8")
        manifest = json.loads(text, object_pairs_hook=_unique_pairs, parse_constant=_bad_constant)
    except Exception:
        raise GateError("phase6_evidence_manifest_json_invalid") from None
    request_doc = request_doc
    export = request_doc["export"]
    prefix = export["destinationPrefix"]
    if (type(manifest) is not dict or manifest.get("schema") != "scholarchain.phase6-evidence-export.v1" or
            manifest.get("account") != request_doc["account"] or manifest.get("region") != request_doc["region"] or
            manifest.get("runId") != row["runId"] or manifest.get("applicationSourceCommit") != request_doc["applicationSourceCommit"] or
            manifest.get("clusterId") != request_doc["clusterId"] or manifest.get("bucket") != export["bucket"] or
            manifest.get("destinationPrefix") != prefix or manifest.get("completeEvidenceClosure") is not False or
            type(manifest.get("files")) is not list or type(manifest.get("totalBytes")) is not int or
            not 0 <= manifest["totalBytes"] <= 2 * 1024 * 1024 * 1024 or
            type(manifest.get("limits")) is not dict or
            manifest["limits"] != {"maxFilesIncludingManifest": 10000, "maxBytes": 2 * 1024 * 1024 * 1024} or
            manifest.get("sparkCommandExit") != 0 or
            type(manifest.get("sparkCommandOutputSha256")) is not str or
            not re.fullmatch(r"[0-9a-f]{64}", manifest["sparkCommandOutputSha256"]) or
            manifest.get("terminalClusterState") != "not observed; independent coordinator closure required"):
        raise GateError("phase6_evidence_manifest_context_invalid")
    files = {}
    total = 0
    p4 = request_doc["phase4Outputs"]
    paths = request_doc["paths"]
    input_root = paths["derivationReceiptPath"].rsplit("/", 1)[0]
    expected_roots = [
        ("phase4-summary/run=" + p4["producerRunId"] + "/snapshot=" + p4["snapshot"], p4["hadoopOutputRoot"]),
        ("phase4-graph", p4["nativeGraphRoot"]),
        ("phase4-resolution", p4["resolutionPath"].rsplit("/", 1)[0]),
        ("input", input_root), ("input-manifest", paths["inputManifestPath"].rsplit("/", 1)[0]),
        ("output", paths["outputRoot"]), ("checkpoints", paths["checkpointDir"]),
        ("events", paths["eventLogDir"]),
    ]
    for item in manifest["files"]:
        keys = {"key", "uri", "versionId", "sourceHdfsPath", "relativePath", "bytes", "sha256", "readback"}
        if (type(item) is not dict or set(item) != keys or type(item["key"]) is not str or
                item["key"] in files or type(item["bytes"]) is not int or not 0 <= item["bytes"] <= 2 * 1024 * 1024 * 1024 or
                type(item["versionId"]) is not str or not item["versionId"] or item["versionId"] == "null" or len(item["versionId"]) > 1024 or
                type(item["sha256"]) is not str or not re.fullmatch(r"[0-9a-f]{64}", item["sha256"]) or
                item["readback"] != "PASS" or item["uri"] != f"s3://{export['bucket']}/{item['key']}" or
                not item["key"].startswith(prefix + "/") or not item["relativePath"] or
                item["relativePath"].startswith("/") or any(part in ("", ".", "..") for part in item["relativePath"].split("/")) or
                any(part in ("", ".", "..") for part in item["key"][len(prefix) + 1:].split("/")) or
                "\\" in item["key"] or any(char.isspace() for char in item["key"]) or
                type(item["sourceHdfsPath"]) is not str):
            raise GateError("phase6_evidence_manifest_file_invalid")
        _phase6_hdfs_uri(item["sourceHdfsPath"], "phase6_evidence_manifest_source")
        source = item["sourceHdfsPath"]
        source_binding = None
        for label, root in sorted(expected_roots, key=lambda pair: len(pair[1]), reverse=True):
            root = root.rstrip("/")
            if source.startswith(root + "/"):
                source_binding = (label, source[len(root) + 1:])
                break
        if source_binding is None:
            raise GateError("phase6_evidence_manifest_source_outside_approved_roots")
        expected_relative = source_binding[0] + "/" + source_binding[1]
        if item["relativePath"] != expected_relative:
            raise GateError("phase6_evidence_manifest_relative_path_mismatch")
        total += item["bytes"]
        if total > 2 * 1024 * 1024 * 1024:
            raise GateError("phase6_evidence_manifest_total_bytes_invalid")
        files[item["key"]] = item
    if total != manifest["totalBytes"] or len(files) + 1 > manifest["limits"]["maxFilesIncludingManifest"]:
        raise GateError("phase6_evidence_manifest_totals_invalid")
    expected = {
        prefix + f"/phase4-summary/run={p4['producerRunId']}/snapshot={p4['snapshot']}/summary.json":
            ("phase4-summary/run=" + p4["producerRunId"] + "/snapshot=" + p4["snapshot"] + "/summary.json",
             p4["hadoopOutputRoot"].rstrip("/") + "/summary.json"),
        prefix + "/input/phase4-graph-inventory.json":
            ("input/phase4-graph-inventory.json", request_doc["paths"]["phase4GraphInventoryPath"]),
        prefix + "/phase4-resolution/" + p4["resolutionPath"].rsplit("/", 1)[-1]:
            ("phase4-resolution/" + p4["resolutionPath"].rsplit("/", 1)[-1], p4["resolutionPath"]),
    }
    observed = {}
    for key, (relative, source) in expected.items():
        item = files.get(key)
        if item is None or item["relativePath"] != relative or item["sourceHdfsPath"] != source:
            raise GateError("phase6_evidence_manifest_phase4_source_mismatch")
        observed[key] = item
    return {"manifest": manifest, "files": observed}


def _phase6_validate_summary_manifest_binding(checked, request_doc, row, bucket, observed_summary):
    summary_key = request_doc["export"]["destinationPrefix"] + "/phase4-summary/run=" + row["runId"] + "/snapshot=" + row["snapshotId"] + "/summary.json"
    manifest_summary = checked.get("files", {}).get(summary_key) if type(checked) is dict else None
    if (type(observed_summary) is not dict or type(manifest_summary) is not dict or
            observed_summary.get("key") != summary_key or observed_summary.get("bucket") != bucket or
            any(observed_summary.get(field) != manifest_summary.get(field) for field in ("versionId", "bytes", "sha256"))):
        raise GateError("phase6_evidence_manifest_summary_readback_mismatch")
    return manifest_summary


def _phase6_validate_exported_phase4_body(kind, raw, item, request_doc):
    if (type(raw) is not bytes or len(raw) != item["bytes"] or
            hashlib.sha256(raw).hexdigest() != item["sha256"]):
        raise GateError("phase6_exported_phase4_object_integrity_mismatch")
    if kind == "summary":
        try: doc = json.loads(raw.decode("utf-8"), object_pairs_hook=_unique_pairs, parse_constant=_bad_constant)
        except Exception: raise GateError("phase6_phase4_summary_invalid") from None
        phase4 = request_doc["phase4Outputs"]
        binding = doc.get("nativeBinding") if type(doc) is dict else None
        jobs = doc.get("jobs") if type(doc) is dict else None
        required_binding = {"schemaVersion", "sourceCommit", "candidateSha256", "inputManifestSha256", "configSha256",
            "executionId", "runId", "inputs", "jobs", "counters", "status"}
        job_names = {item.get("name") for item in jobs if type(item) is dict} if type(jobs) is list else set()
        inputs = binding.get("inputs") if type(binding) is dict else None
        if (type(doc) is not dict or set(doc) != {"schemaVersion", "runId", "snapshot", "status", "output", "jobs", "counters", "nativeBinding"} or
                doc.get("schemaVersion") != 1 or doc.get("runId") != phase4["producerRunId"] or
                doc.get("snapshot") != phase4["snapshot"] or doc.get("status") != "SUCCEEDED" or
                doc.get("output") != phase4["hadoopOutputRoot"] or type(jobs) is not list or
                len(jobs) != len(PHASE4_JOB_NAMES) or job_names != set(PHASE4_JOB_NAMES) or
                any(type(job.get("jobId")) is not str or not job["jobId"] or job.get("status") != "SUCCEEDED" or
                    type(job.get("counters")) is not dict for job in jobs if type(job) is dict) or
                type(doc.get("counters")) is not dict or type(binding) is not dict or set(binding) != required_binding or
                type(inputs) is not dict or set(inputs) != {"dblp", "openalex", "crossref", "orcid"} or
                any(type(item) is not dict or set(item) != {"path", "sha256", "sidecarPath", "sidecarSha256"} or
                    any(type(item.get(field)) is not str or not item[field] for field in ("path", "sidecarPath")) or
                    any(type(item.get(field)) is not str or not re.fullmatch(r"[0-9a-f]{64}", item[field]) for field in ("sha256", "sidecarSha256"))
                    for item in inputs.values()) or
                binding.get("sourceCommit") != request_doc["applicationSourceCommit"] or
                binding.get("candidateSha256") != request_doc["candidateSha256"] or
                binding.get("inputManifestSha256") != phase4["inputManifestSha256"] or
                binding.get("configSha256") != phase4["hadoopConfigSha256"] or
                binding.get("executionId") != phase4["executionId"] or
                binding.get("runId") != phase4["producerRunId"] or binding.get("status") != "SUCCEEDED" or
                binding.get("jobs") != jobs or binding.get("counters") != doc["counters"]):
            raise GateError("phase6_phase4_summary_binding_invalid")
    elif kind == "graph_inventory":
        try: doc = json.loads(raw.decode("utf-8"), object_pairs_hook=_unique_pairs, parse_constant=_bad_constant)
        except Exception: raise GateError("phase6_phase4_graph_inventory_invalid") from None
        graph_root = request_doc["phase4Outputs"]["nativeGraphRoot"].rstrip("/")
        files = doc.get("files") if type(doc) is dict else None
        seen_paths, seen_kinds = set(), set()
        kind_rows = doc.get("kinds") if type(doc) is dict else None
        expected_kind_rows = [{"kind": kind, "files": 0, "bytes": 0, "rows": 0} for kind in PHASE4_GRAPH_INVENTORY_KINDS]
        valid = (type(doc) is dict and set(doc) == {"schema", "kinds", "files"} and
                 doc.get("schema") == "scholarchain.phase4-graph-inventory.v1" and
                 type(files) is list and 1 <= len(files) <= 10000 and type(kind_rows) is list and
                 len(kind_rows) == len(expected_kind_rows) and
                 all(type(actual) is dict and set(actual) == {"kind", "files", "bytes", "rows"} and
                     actual.get("kind") == expected["kind"] and
                     all(type(actual.get(field)) is int and actual[field] >= 0 for field in ("files", "bytes", "rows"))
                     for actual, expected in zip(kind_rows, expected_kind_rows)))
        kind_totals = {kind: {"files": 0, "bytes": 0, "rows": 0} for kind in PHASE4_GRAPH_INVENTORY_KINDS}
        if valid:
            for record in files:
                if (type(record) is not dict or set(record) != {"kind", "path", "bytes", "sha256", "rows"} or
                        type(record.get("kind")) is not str or record.get("kind") not in PHASE4_GRAPH_INVENTORY_KINDS or
                        type(record.get("path")) is not str or not record["path"].startswith(graph_root + "/kind=" + str(record.get("kind")) + "/") or
                        type(record.get("bytes")) is not int or record["bytes"] <= 0 or
                        type(record.get("rows")) is not int or record["rows"] < 0 or
                        type(record.get("sha256")) is not str or not re.fullmatch(r"[0-9a-f]{64}", record["sha256"]) or
                        any(part in ("", ".", "..") for part in urlsplit(record["path"]).path.split("/")[1:]) or
                        record["path"] in seen_paths):
                    valid = False
                    break
                seen_paths.add(record["path"]); seen_kinds.add(record["kind"])
                totals = kind_totals[record["kind"]]
                totals["files"] += 1; totals["bytes"] += record["bytes"]; totals["rows"] += record["rows"]
        if valid:
            for actual, kind in zip(kind_rows, PHASE4_GRAPH_INVENTORY_KINDS):
                if any(actual[field] != kind_totals[kind][field] for field in ("files", "bytes", "rows")):
                    valid = False
                    break
        if not valid or not {"author-paper", "work", "pair-candidate"}.issubset(seen_kinds):
            raise GateError("phase6_phase4_graph_inventory_invalid")
    elif kind == "resolution":
        try: json.loads(raw.decode("utf-8"), object_pairs_hook=_unique_pairs, parse_constant=_bad_constant)
        except Exception: raise GateError("phase6_phase5_resolution_invalid") from None
    else:
        raise GateError("phase6_exported_phase4_kind_invalid")
    return hashlib.sha256(raw).hexdigest()


PHASE6_BOOTSTRAP_BINDING_SCHEMA = "scholarchain.phase6-step-bootstrap.v1"
PHASE6_BOOTSTRAP_BINDING_KEYS = {"schema", "account", "region", "clusterId", "runId", "operationId",
    "sourceCommit", "applicationSourceCommit", "candidateSha256", "planSha256", "expiresAtUtc",
    "helperRef", "stagerRef", "requestRef"}


def _phase6_step_bootstrap_source() -> bytes:
    if PHASE6_STEP_BOOTSTRAP_SOURCE_SHA256 is None:
        raise GateError("phase6_step_bootstrap_source_unqualified")
    root = Path(__file__).resolve().parents[2]
    path = root / "scripts" / "phase6" / "emr" / "phase6_step_bootstrap.py"
    try: raw = path.read_bytes()
    except OSError: raise GateError("phase6_step_bootstrap_source_unavailable") from None
    if hashlib.sha256(raw).hexdigest() != PHASE6_STEP_BOOTSTRAP_SOURCE_SHA256:
        raise GateError("phase6_step_bootstrap_source_pin_mismatch")
    return raw


def _phase6_packed_bootstrap_literal(source: bytes) -> str:
    if hashlib.sha256(source).hexdigest() != PHASE6_STEP_BOOTSTRAP_SOURCE_SHA256:
        raise GateError("phase6_step_bootstrap_source_pin_mismatch")
    packed = PHASE6_STEP_BOOTSTRAP_COMPRESSED_BASE64
    if type(packed) is not str or not packed:
        raise GateError("phase6_step_bootstrap_literal_unqualified")
    return ("import base64,hashlib,zlib\n" + "_p=" + repr(packed) + "\n" +
        "_s=zlib.decompress(base64.b64decode(_p,validate=True))\n" +
        "if hashlib.sha256(_s).hexdigest()!=" + repr(PHASE6_STEP_BOOTSTRAP_SOURCE_SHA256) + ": raise SystemExit('phase6_step_bootstrap_source_hash_mismatch')\n" +
        "exec(compile(_s,'<phase6-step-bootstrap>','exec'),{'__name__':'__main__'})\n")


def _phase6_validate_bootstrap_binding(raw_binding, resources, row, request, approval, now):
    binding = _phase6_parse_canonical_map(raw_binding, "phase6_bootstrap_binding", PHASE6_BOOTSTRAP_BINDING_KEYS)
    if binding.get("schema") != PHASE6_BOOTSTRAP_BINDING_SCHEMA:
        raise GateError("phase6_bootstrap_binding_schema_invalid")
    expected = {"account": request["identity"]["account"], "region": request["identity"]["region"],
        "clusterId": resources.get("emrClusterId"), "runId": row["runId"], "operationId": request["runId"],
        "sourceCommit": request["source"]["commit"], "planSha256": request["deployment"]["planSha256"],
        "expiresAtUtc": approval["expiresAtUtc"]}
    if any(binding.get(key) != value for key, value in expected.items()):
        raise GateError("phase6_bootstrap_authority_binding_mismatch")
    try: _utc(binding["expiresAtUtc"], "phase6_bootstrap_expiry")
    except Exception: raise GateError("phase6_bootstrap_expiry_invalid") from None
    for key, role in (("helperRef", "phase6_helper"), ("stagerRef", "phase6_stager"), ("requestRef", "phase6_request")):
        _phase6_validate_ref(binding[key], role)
        expected_bucket = "scholarchain-course-artifacts-" + request["identity"]["account"]
        ref_uri = urlsplit(binding[key]["uri"])
        if (ref_uri.netloc != expected_bucket or not ref_uri.path.startswith("/artifacts/") or
                binding[key]["bytes"] > (256 * 1024 if key != "requestRef" else 2 * 1024 * 1024)):
            raise GateError("phase6_bootstrap_reference_scope_or_size_invalid")
    if len({binding[key]["uri"] for key in ("helperRef", "stagerRef", "requestRef")}) != 3:
        raise GateError("phase6_bootstrap_references_not_distinct")
    if (binding["helperRef"]["sha256"] != PHASE6_STAGE_SUBMIT_HELPER_SHA256 or
            binding["stagerRef"]["sha256"] != PHASE4_STAGE_SUBMIT_STAGER_SHA256):
        raise GateError("phase6_bootstrap_tool_source_unqualified")
    raw_requests = resources.get(PHASE6_HOST_REQUEST_MAP_KEY)
    raw_templates = resources.get(PHASE6_TEMPLATE_DOCUMENT_MAP_KEY)
    validated = _phase6_validate_host_documents(resources, request["experiment"]["plan"]["jobRuns"], request, approval, now)
    request_raw = validated[row["runId"]]["requestRaw"]
    request_bytes = request_raw.encode("utf-8")
    if (len(request_bytes) != binding["requestRef"]["bytes"] or
            hashlib.sha256(request_bytes).hexdigest() != binding["requestRef"]["sha256"]):
        raise GateError("phase6_bootstrap_request_reference_mismatch")
    request_doc = validated[row["runId"]]["request"]
    if (request_doc["applicationSourceCommit"] != binding["applicationSourceCommit"] or
            request_doc["candidateSha256"] != binding["candidateSha256"] or
            request_doc["toolPins"]["helperSha256"] != binding["helperRef"]["sha256"] or
            request_doc["toolPins"]["stagerSha256"] != binding["stagerRef"]["sha256"]):
        raise GateError("phase6_bootstrap_request_tool_or_application_mismatch")
    return binding


def _phase6_runner_authority_context(resources, row):
    """Give the runner's three-argument preflight a document-derived context.

    The actual operations gate calls this validator again with the enclosing
    request and approval, so this convenience context is never the final gate.
    """
    raw_requests = resources.get(PHASE6_HOST_REQUEST_MAP_KEY)
    raw_templates = resources.get(PHASE6_TEMPLATE_DOCUMENT_MAP_KEY)
    try:
        request_map = json.loads(raw_requests, object_pairs_hook=_unique_pairs, parse_constant=_bad_constant)
        template_map = json.loads(raw_templates, object_pairs_hook=_unique_pairs, parse_constant=_bad_constant)
    except Exception:
        raise GateError("phase6_runner_request_context_invalid") from None
    if (type(request_map) is not dict or type(template_map) is not dict or
            json.dumps(request_map, sort_keys=True, separators=(",", ":"), ensure_ascii=True) != raw_requests or
            json.dumps(template_map, sort_keys=True, separators=(",", ":"), ensure_ascii=True) != raw_templates or
            type(request_map.get(row.get("runId"))) is not str or type(template_map.get(row.get("runId"))) is not dict):
        raise GateError("phase6_runner_request_context_invalid")
    request_doc = _phase6_parse_canonical_map(request_map[row["runId"]], "phase6_runner_request_document", PHASE6_REQUEST_KEYS)
    profile = request_doc.get("sparkResources", {}).get("profile")
    if profile not in ("A", "B"):
        raise GateError("phase6_runner_request_profile_invalid")
    context = {"runId": request_doc["operationId"],
        "identity": {"account": request_doc["account"], "region": request_doc["region"]},
        "source": {"commit": request_doc["sourceCommit"]},
        "deployment": {"planSha256": request_doc["planSha256"]},
        "dataset": {"manifestSha256": request_doc["inputManifest"]["sha256"],
            "snapshotIds": [request_doc["phase4Outputs"]["snapshot"]]},
        "experiment": {"experimentId": "phase15-" + profile, "plan": {"jobRuns": [row]}}}
    scoped = dict(resources)
    run_id = row["runId"]
    scoped[PHASE6_HOST_REQUEST_MAP_KEY] = json.dumps({run_id: request_map[run_id]}, sort_keys=True, separators=(",", ":"), ensure_ascii=True)
    scoped[PHASE6_TEMPLATE_DOCUMENT_MAP_KEY] = json.dumps({run_id: template_map[run_id]}, sort_keys=True, separators=(",", ":"), ensure_ascii=True)
    return scoped, context, {"expiresAtUtc": request_doc["expiresAtUtc"]}


def _validate_phase6_step(recipe, row, resources, request=None, approval=None, now=None):
    steps = recipe.get("parameters", {}).get("steps") if type(recipe) is dict else None
    if type(steps) is not list or len(steps) != 1:
        raise GateError("phase6_step_count_invalid")
    step = steps[0]
    if type(step) is not dict or set(step) != {"Name", "ActionOnFailure", "HadoopJarStep"} or step["ActionOnFailure"] != "CANCEL_AND_WAIT":
        raise GateError("phase6_step_shape_invalid")
    jar = step["HadoopJarStep"]
    if type(jar) is not dict or set(jar) != {"Jar", "Args"} or jar.get("Jar") != "command-runner.jar":
        raise GateError("phase6_node_step_shape_invalid")
    args = jar["Args"]
    if type(args) is not list or len(args) != 5 or any(type(value) is not str for value in args) or args[:2] != ["python3", "-c"] or args[3] != "--binding-json":
        raise GateError("phase6_node_step_argv_invalid")
    if sum(len(value) for value in [jar["Jar"], *args]) > 10240:
        raise GateError("phase6_step_string_limit_exceeded")
    if request is None or approval is None:
        resources, request, approval = _phase6_runner_authority_context(resources, row)
    if now is None:
        now = time.time()
    source = _phase6_step_bootstrap_source()
    if args[2] != _phase6_packed_bootstrap_literal(source):
        raise GateError("phase6_step_bootstrap_literal_mismatch")
    _phase6_validate_bootstrap_binding(args[4], resources, row, request, approval, now)
    return {"Jar": "command-runner.jar", "Args": args}


def _verify_private_operator_source_inventory(root: Path, manifest: dict, expected_sha256: str | None,
                                               expected_application_source_revision: str | None) -> tuple[str, dict]:
    """Verify only the acyclic finite inventory and its qualified application base."""
    required = {"schema", "applicationBase", "sourceBindingKinds", "files"}
    if type(manifest) is not dict or set(manifest) != required or manifest.get("schema") != "scholarchain.private-operator-source-inventory.v3":
        raise GateError("private_operator_runtime_manifest_shape_invalid")
    app = manifest.get("applicationBase")
    source_kinds = manifest.get("sourceBindingKinds")
    app_fields = {"kind", "sourceRevision", "qualificationStatus", "imageIndexDigest", "imagePlatformDigest", "jarSha256", "baseRunnerSha256"}
    if (type(app) is not dict or set(app) != app_fields or app.get("kind") != "qualified-application-base" or
            type(app.get("sourceRevision")) is not str or not re.fullmatch(r"[0-9a-f]{40}", app["sourceRevision"]) or
            type(app.get("baseRunnerSha256")) is not str or not re.fullmatch(r"[0-9a-f]{64}", app["baseRunnerSha256"])):
        raise GateError("private_operator_application_base_binding_invalid")
    if expected_application_source_revision is not None and app["sourceRevision"] != expected_application_source_revision:
        raise GateError("private_operator_application_source_revision_mismatch")
    expected_kinds = {
        "phase14Operator": "request.privateOperatorSourceCommit",
        "phase15Runtime": "request.source.commit",
    }
    if type(source_kinds) is not dict or source_kinds != expected_kinds:
        raise GateError("private_operator_external_source_binding_kinds_invalid")
    expected_files = {
        "scripts/phase14/operations.py": "phase14Operator",
        "scripts/phase14/private_linux.py": "phase14Operator",
        "scripts/phase14/private_operator_launch.py": "phase14Operator",
        "scripts/phase14/private_operator_worker.py": "phase14Operator",
        "scripts/phase14/exact_artifact_request.py": "phase14Operator",
        "experiments/phase15/__init__.py": "phase15Runtime",
        "experiments/phase15/live_runner.py": "phase15Runtime",
        "experiments/phase15/native_batch_archive.py": "phase15Runtime",
        "scripts/phase12/native_batch_receipt.py": "phase15Runtime",
        "scripts/phase12/batch_execution.py": "phase15Runtime",
    }
    files = manifest.get("files")
    if type(files) is not list or len(files) != len(expected_files):
        raise GateError("private_operator_runtime_file_set_invalid")
    seen = set()
    root = Path(root).resolve(strict=True)
    for row in files:
        if type(row) is not dict or set(row) != {"path", "sourceBinding", "sha256"}:
            raise GateError("private_operator_runtime_file_row_invalid")
        rel = row["path"]
        if type(rel) is not str or rel not in expected_files or rel in seen or row["sourceBinding"] != expected_files[rel]:
            raise GateError("private_operator_runtime_file_path_or_role_invalid")
        if type(row["sha256"]) is not str or not re.fullmatch(r"[0-9a-f]{64}", row["sha256"]):
            raise GateError("private_operator_runtime_file_hash_invalid")
        seen.add(rel)
        path = root.joinpath(*rel.split("/"))
        _reject_reparse_ancestors(path, "private_operator_runtime_source")
        try:
            info = path.lstat()
            if not stat.S_ISREG(info.st_mode) or info.st_size > 2_097_152:
                raise GateError("private_operator_runtime_file_type_or_size_invalid")
            digest = hashlib.sha256(path.read_bytes()).hexdigest()
        except GateError:
            raise
        except Exception:
            raise GateError("private_operator_runtime_file_missing") from None
        if digest != row["sha256"]:
            raise GateError("private_operator_runtime_file_hash_mismatch")
    if seen != set(expected_files):
        raise GateError("private_operator_runtime_file_set_invalid")
    if (app["qualificationStatus"] != "QUALIFIED" or type(app["imageIndexDigest"]) is not str or
            not re.fullmatch(r"[0-9a-f]{64}", app["imageIndexDigest"]) or type(app["imagePlatformDigest"]) is not str or
            not re.fullmatch(r"[0-9a-f]{64}", app["imagePlatformDigest"]) or type(app["jarSha256"]) is not str or
            not re.fullmatch(r"[0-9a-f]{64}", app["jarSha256"])):
        raise GateError("private_operator_application_base_not_qualified")
    canonical = json.dumps(manifest, sort_keys=True, separators=(",", ":")).encode("utf-8")
    observed = hashlib.sha256(canonical).hexdigest()
    if expected_sha256 is not None and (not re.fullmatch(r"[0-9a-f]{64}", expected_sha256) or observed != expected_sha256):
        raise GateError("private_operator_source_content_hash_mismatch")
    return observed, app


def _verify_private_operator_runtime_manifest(root: Path, manifest: dict, expected_sha256: str | None,
                                             expected_application_source_revision: str | None,
                                             external_bindings: dict | None) -> str:
    """Require external committed-source and qualified-image bindings for activation."""
    observed, _app = _verify_private_operator_source_inventory(
        root, manifest, expected_sha256, expected_application_source_revision)
    external_keys = {"phase14OperatorSourceRevision", "phase15RuntimeSourceRevision",
                     "operatorImageIndexDigest", "operatorImagePlatformDigest",
                     "operatorImageQualificationStatus", "operatorImageQualificationReceiptSha256"}
    if type(external_bindings) is not dict or set(external_bindings) != external_keys:
        raise GateError("private_operator_external_source_bindings_required")
    for field in ("phase14OperatorSourceRevision", "phase15RuntimeSourceRevision"):
        if type(external_bindings[field]) is not str or not re.fullmatch(r"[0-9a-f]{40}", external_bindings[field]):
            raise GateError("private_operator_external_source_revision_invalid")
    for field in ("operatorImageIndexDigest", "operatorImagePlatformDigest",
                  "operatorImageQualificationReceiptSha256"):
        if type(external_bindings[field]) is not str or not re.fullmatch(r"[0-9a-f]{64}", external_bindings[field]):
            raise GateError("private_operator_external_image_binding_invalid")
    if external_bindings["operatorImageQualificationStatus"] != "QUALIFIED":
        raise GateError("private_operator_image_not_qualified")
    return observed


def verify_private_operator_source_manifest(root: Path, expected_sha256: str | None = None,
                                            *, expected_application_source_revision: str | None = None,
                                            external_bindings: dict | None = None) -> str:
    """Verify exact private-operator source files from a canonical local manifest."""
    root = Path(root).resolve(strict=True)
    manifest_path = root / "scripts" / "phase14" / "private_operator_source_manifest.json"
    try:
        for directory in (root / "scripts", root / "scripts" / "phase14"):
            directory_info = directory.lstat()
            if not stat.S_ISDIR(directory_info.st_mode):
                raise GateError("private_operator_source_directory_type_invalid")
        info = manifest_path.lstat()
        if not stat.S_ISREG(info.st_mode) or info.st_size > 65536:
            raise GateError("private_operator_source_manifest_type_or_size_invalid")
        manifest = json.loads(manifest_path.read_text("utf-8"), object_pairs_hook=_unique_pairs, parse_constant=_bad_constant)
    except GateError:
        raise
    except Exception:
        raise GateError("private_operator_source_manifest_invalid") from None
    if type(manifest) is dict and manifest.get("schema") == "scholarchain.private-operator-source-inventory.v3":
        return _verify_private_operator_runtime_manifest(root, manifest, expected_sha256,
                                                         expected_application_source_revision,
                                                         external_bindings)
    if external_bindings is not None:
        raise GateError("private_operator_source_inventory_v3_required")
    if type(manifest) is not dict or set(manifest) != {"schema", "files"} or manifest.get("schema") != "scholarchain.private-operator-source-manifest.v1" or type(manifest.get("files")) is not list:
        raise GateError("private_operator_source_manifest_shape_invalid")
    expected_paths = {"scripts/phase14/operations.py", "scripts/phase14/private_linux.py", "scripts/phase14/private_operator_worker.py", "scripts/phase14/private_operator_launch.py"}
    if {row.get("path") for row in manifest["files"] if type(row) is dict} != expected_paths or len(manifest["files"]) != len(expected_paths):
        raise GateError("private_operator_source_manifest_file_set_invalid")
    for row in manifest["files"]:
        if type(row) is not dict or set(row) != {"path", "sha256"} or row["path"] not in expected_paths:
            raise GateError("private_operator_source_manifest_row_invalid")
        if not re.fullmatch(r"[0-9a-f]{64}", str(row["sha256"])):
            raise GateError("private_operator_source_manifest_hash_invalid")
        path = root.joinpath(*row["path"].split("/"))
        try:
            file_info = path.lstat()
            if not stat.S_ISREG(file_info.st_mode) or path.resolve(strict=True).parent != (root / "scripts" / "phase14").resolve(strict=True):
                raise GateError("private_operator_source_file_type_or_path_invalid")
            digest = hashlib.sha256(path.read_bytes()).hexdigest()
        except GateError:
            raise
        except Exception:
            raise GateError("private_operator_source_file_missing") from None
        if digest != row["sha256"]:
            raise GateError("private_operator_source_file_hash_mismatch")
    canonical = json.dumps(manifest, sort_keys=True, separators=(",", ":")).encode("utf-8")
    observed = hashlib.sha256(canonical).hexdigest()
    if expected_sha256 is not None and (not re.fullmatch(r"[0-9a-f]{64}", expected_sha256) or observed != expected_sha256):
        raise GateError("private_operator_source_content_hash_mismatch")
    return observed


def verify_private_operator_build_inventory(root: Path, expected_sha256: str,
                                            *, expected_application_source_revision: str | None = None) -> dict:
    """Verify build inputs only; this result is explicitly not runtime qualification."""
    if type(expected_sha256) is not str or not re.fullmatch(r"[0-9a-f]{64}", expected_sha256):
        raise GateError("private_operator_build_inventory_hash_required")
    root = Path(root).resolve(strict=True)
    manifest_path = root / "scripts" / "phase14" / "private_operator_source_manifest.json"
    try:
        for directory in (root / "scripts", root / "scripts" / "phase14"):
            directory_info = directory.lstat()
            if not stat.S_ISDIR(directory_info.st_mode):
                raise GateError("private_operator_source_directory_type_invalid")
        info = manifest_path.lstat()
        if not stat.S_ISREG(info.st_mode) or info.st_size > 65536:
            raise GateError("private_operator_source_manifest_type_or_size_invalid")
        manifest = json.loads(manifest_path.read_text("utf-8"), object_pairs_hook=_unique_pairs, parse_constant=_bad_constant)
    except GateError:
        raise
    except Exception:
        raise GateError("private_operator_source_manifest_invalid") from None
    if type(manifest) is not dict or manifest.get("schema") != "scholarchain.private-operator-source-inventory.v3":
        raise GateError("private_operator_source_inventory_v3_required")
    observed, app = _verify_private_operator_source_inventory(
        root, manifest, expected_sha256, expected_application_source_revision)
    return {"status": "SOURCE_INVENTORY_VERIFIED_NOT_RUNTIME_QUALIFIED",
            "inventorySha256": observed,
            "applicationBaseSourceRevision": app["sourceRevision"],
            "fileCount": 10}


def _default_source_reader(root: Path) -> dict:
    root = Path(root).resolve(strict=True)
    env = {name: os.environ[name] for name in ("PATH", "SYSTEMROOT", "WINDIR", "TEMP", "TMP", "LANG") if name in os.environ}
    # Git receives only the executable lookup and OS temp/runtime settings; do
    # not inherit ECS secrets, AWS metadata bindings, endpoint overrides, or GIT_* state.
    env["GIT_CONFIG_NOSYSTEM"] = "1"
    env["GIT_CONFIG_GLOBAL"] = os.devnull
    def git(*args):
        return subprocess.run(["git", "-C", str(root), *args], check=True, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE,
                              stderr=subprocess.PIPE, timeout=10, text=True, cwd=str(root), env=env).stdout.strip()
    reported_root = git("rev-parse", "--show-toplevel")
    try: observed_root = Path(reported_root).resolve(strict=False)
    except (OSError, RuntimeError): raise GateError("git_source_root_unavailable") from None
    if observed_root != root: raise GateError("git_source_root_mismatch")
    commit = git("rev-parse", "--verify", "HEAD")
    tree = git("rev-parse", "HEAD^{tree}")
    clean = not git("status", "--porcelain", "--untracked-files=normal")
    return {"commit": commit, "tree": tree, "clean": clean}


def _private_operator_secret_value_from(resources: dict) -> str:
    arn = resources.get("privateOperatorAuthSecretArn")
    version_id = resources.get("privateOperatorAuthSecretVersionId")
    if (type(arn) is not str or type(version_id) is not str
            or not re.fullmatch(r"[A-Za-z0-9-]{8,128}", version_id)
            or version_id in {"AWSCURRENT", "AWSPREVIOUS", "AWSPENDING"}):
        raise GateError("private_operator_exact_secret_version_required")
    return arn + ":::" + version_id


def _private_operator_run_task_parameters(request: dict) -> dict:
    """Return the one task launch shape bound by the submitted plan and approval."""
    resources = request["deployment"]["resources"]
    subnets = json.loads(resources["privateOperatorSubnetIdsJson"], object_pairs_hook=_unique_pairs)
    if type(subnets) is not list or not 1 <= len(subnets) <= 3 or any(type(s) is not str or not re.fullmatch(r"subnet-[0-9a-f]{8,17}", s) for s in subnets):
        raise GateError("private_operator_subnets_invalid")
    bundle_bucket = resources["privateOperatorInputBucket"]
    bundle_key = resources["privateOperatorInputKey"]
    bundle_version = resources["privateOperatorInputVersionId"]
    bundle_sha = resources["privateOperatorInputSha256"]
    max_bytes = int(resources["privateOperatorInputMaxBytes"])
    env = [
        {"name": "SC_OPERATOR_ACCOUNT", "value": request["identity"]["account"]},
        {"name": "SC_OPERATOR_REGION", "value": request["identity"]["region"]},
        {"name": "SC_OPERATOR_RUN_ID", "value": request["runId"]},
        {"name": "SC_OPERATOR_TASK_CLUSTER_ARN", "value": resources["privateOperatorClusterArn"]},
        {"name": "SC_OPERATOR_TASK_DEFINITION_ARN", "value": resources["privateOperatorTaskDefinitionArn"]},
        {"name": "SC_OPERATOR_TASK_ROLE_ARN", "value": resources["privateOperatorTaskRoleArn"]},
        {"name": "SC_OPERATOR_TASK_IMAGE_PLATFORM_DIGEST", "value": "sha256:" + resources["privateOperatorImagePlatformDigest"]},
        {"name": "SC_OPERATOR_CONTAINER_NAME", "value": "private-operator"},
        {"name": "SC_OPERATOR_AWS_CLI_PATH", "value": resources["privateOperatorAwsCliPath"]},
        {"name": "SC_OPERATOR_AWS_CLI_SHA256", "value": resources["privateOperatorAwsCliSha256"]},
        {"name": "SC_OPERATOR_SOURCE_COMMIT", "value": resources["privateOperatorSourceCommit"]},
        {"name": "SC_OPERATOR_SOURCE_TREE", "value": resources["privateOperatorSourceTree"]},
        {"name": "SC_OPERATOR_SOURCE_CONTENT_SHA256", "value": resources["privateOperatorSourceContentSha256"]},
        {"name": "SC_OPERATOR_INPUT_TOTAL_BYTES", "value": resources["privateOperatorInputMaxBytes"]},
        {"name": "SC_OPERATOR_BUNDLE_BUCKET", "value": bundle_bucket},
        {"name": "SC_OPERATOR_BUNDLE_KEY", "value": bundle_key},
        {"name": "SC_OPERATOR_BUNDLE_VERSION_ID", "value": bundle_version},
        {"name": "SC_OPERATOR_BUNDLE_SHA256", "value": bundle_sha},
        {"name": "SC_OPERATOR_MAX_BUNDLE_BYTES", "value": str(max_bytes)},
        {"name": "SC_OPERATOR_REQUEST_SHA256", "value": resources["privateOperatorRequestSha256"]},
        {"name": "SC_OPERATOR_APPROVAL_SHA256", "value": resources["privateOperatorApprovalSha256"]},
        {"name": "SC_OPERATOR_EVIDENCE_BUCKET", "value": resources["privateOperatorEvidenceBucket"]},
        {"name": "SC_OPERATOR_EVIDENCE_PREFIX", "value": resources["privateOperatorEvidencePrefix"]},
        {"name": "SC_OPERATOR_EVIDENCE_KMS_KEY_ARN", "value": resources["privateOperatorEvidenceKmsKeyArn"]},
        {"name": "SC_OPERATOR_AUTH_SECRET_ARN", "value": resources["privateOperatorAuthSecretArn"]},
        {"name": "SC_OPERATOR_AUTH_SECRET_VERSION_ID", "value": resources["privateOperatorAuthSecretVersionId"]},
    ]
    request_sha = hashlib.sha256(json.dumps(request, sort_keys=True, separators=(",", ":")).encode()).hexdigest()
    network = {"awsvpcConfiguration": {"subnets": subnets,
        "securityGroups": [resources["privateOperatorSecurityGroupId"]], "assignPublicIp": "DISABLED"}}
    return {
        "cluster": resources["privateOperatorClusterArn"],
        "taskDefinition": resources["privateOperatorTaskDefinitionArn"],
        "count": 1,
        "launchType": "FARGATE",
        "platformVersion": "LATEST",
        "clientToken": hashlib.sha256((request_sha + ":private-operator").encode()).hexdigest(),
        "startedBy": "sc-" + hashlib.sha256(request["runId"].encode()).hexdigest()[:32],
        "networkConfiguration": network,
        "overrides": {"containerOverrides": [{"name": "private-operator", "environment": env}]},
        "enableECSManagedTags": True,
        "tags": [{"key": "scholarchain:run-id", "value": request["runId"]},
                 {"key": "scholarchain:plan-sha256", "value": request["deployment"]["planSha256"]}],
    }


def _approved_aws_environment(request: dict, inherited: dict | None = None) -> dict:
    """Use named static-session credentials; do not load a profile or refresh chain."""
    inherited = os.environ if inherited is None else inherited
    names = ("PATH", "SYSTEMROOT", "WINDIR", "TEMP", "TMP")
    env = {key: inherited[key] for key in names if key in inherited}
    credential_names = request["identity"].get("awsCredentialEnvironmentNames")
    if type(credential_names) is not dict or set(credential_names) != {"accessKeyId", "secretAccessKey", "sessionToken"}:
        raise GateError("explicit_session_environment_names_required")
    for field, target in (("accessKeyId", "AWS_ACCESS_KEY_ID"), ("secretAccessKey", "AWS_SECRET_ACCESS_KEY"), ("sessionToken", "AWS_SESSION_TOKEN")):
        source = credential_names[field]
        value = inherited.get(source)
        if type(value) is not str or not value or "\r" in value or "\n" in value:
            raise GateError("explicit_session_credential_missing")
        if len(value) > (4096 if field == "sessionToken" else 512): raise GateError("explicit_session_credential_length_invalid")
        env[target] = value
    env["AWS_REGION"] = request["identity"]["region"]
    env["AWS_DEFAULT_REGION"] = request["identity"]["region"]
    env["AWS_MAX_ATTEMPTS"] = "1"
    env["AWS_EC2_METADATA_DISABLED"] = "true"
    env["AWS_IGNORE_CONFIGURED_ENDPOINT_URLS"] = "true"
    env["AWS_CLI_AUTO_PROMPT"] = "off"
    env["AWS_CONFIG_FILE"] = os.devnull
    env["AWS_SHARED_CREDENTIALS_FILE"] = os.devnull
    return env


_SENSITIVE_KEY = re.compile(r"token|authorization|password|secret|credential|private.?key|cookie|access.?key|session.?key|receipt.?handle", re.I)
_SENSITIVE_TEXT = re.compile(r"(?i)(bearer\s+)[A-Za-z0-9._~+/-]+=*|\b(?:AKIA|ASIA)[A-Z0-9]{16}\b|\b(?:ghp|github_pat|sk-proj|sk-live)-[A-Za-z0-9_-]{12,}\b")


def _redact(value):
    """Keep useful native structure while never publishing credentials or event bodies."""
    if isinstance(value, dict):
        out = {}
        native_name = value.get("name") if type(value.get("name")) is str else None
        sensitive_native_value = native_name is not None and bool(_SENSITIVE_KEY.search(native_name))
        for key, child in value.items():
            if _SENSITIVE_KEY.search(str(key)):
                out[str(key)] = "[REDACTED]"
            elif str(key) == "value" and sensitive_native_value:
                out[str(key)] = "[REDACTED]"
            elif re.fullmatch(r"(?i)(message|messagebody|body|eventmessage)", str(key)) and isinstance(child, (str, bytes)):
                raw = child if type(child) is bytes else child.encode("utf-8", errors="replace")
                out[str(key)] = {"redacted": True, "bytes": len(raw), "sha256": hashlib.sha256(raw).hexdigest()}
            else:
                out[str(key)] = _redact(child)
        return out
    if type(value) is list: return [_redact(x) for x in value]
    if type(value) is str: return _SENSITIVE_TEXT.sub(r"\1[REDACTED]", value)
    if type(value) is bytes: return "[BINARY_REDACTED]"
    return value


def parse_service_metrics(text: str, *, max_lines: int, max_samples: int) -> dict:
    """Parse a finite allowlist of this service's Prometheus exposition, retaining labels."""
    if type(text) is not str or not text or len(text.encode("utf-8")) > MAX_DOC:
        raise GateError("service_metrics_body_bound")
    lines = text.splitlines()
    if len(lines) > min(max_lines, 10000): raise GateError("service_metrics_line_bound")
    output = {}; seen = set(); truncated = False
    for line in lines:
        if not line: continue
        if line.startswith("#"):
            if line.strip() == "# metrics_output_truncated 1": truncated = True
            continue
        match = re.fullmatch(r"([A-Za-z_:][A-Za-z0-9_:]*)(?:\{(.*)\})?\s+([^\s]+)(?:\s+[0-9]+)?", line)
        if not match: raise GateError("service_metrics_sample_invalid")
        name, raw_labels, raw_value = match.groups()
        if name not in SERVICE_METRIC_NAMES: continue
        try: value = float(raw_value)
        except ValueError: raise GateError("service_metrics_value_invalid") from None
        if not math.isfinite(value) or value < 0: raise GateError("service_metrics_value_invalid")
        if value.is_integer(): value = int(value)
        labels = {}
        if raw_labels:
            offset = 0
            while offset < len(raw_labels):
                lab = re.match(r'\s*([A-Za-z_][A-Za-z0-9_]*)="((?:\\.|[^"\\])*)"\s*(?:,|$)', raw_labels[offset:])
                if not lab: raise GateError("service_metrics_label_invalid")
                key, encoded = lab.group(1), lab.group(2)
                if key in labels or len(key) > 64: raise GateError("service_metrics_label_duplicate_or_long")
                try: decoded = json.loads('"' + encoded + '"')
                except Exception: raise GateError("service_metrics_label_escape_invalid") from None
                if type(decoded) is not str or len(decoded.encode("utf-8")) > 256: raise GateError("service_metrics_label_value_invalid")
                labels[key] = decoded; offset += lab.end()
            if len(labels) > 8: raise GateError("service_metrics_label_count_bound")
        if name.startswith("scholarchain_semantic_chunk_") or name.startswith("scholarchain_sqs_messages_") or name == "scholarchain_mixed_queue_poison_total":
            if labels: raise GateError("service_metrics_unexpected_labels")
        elif name.startswith("scholarchain_http_") or name == "scholarchain_evidence_bytes_total":
            if set(labels) != {"role", "operation", "status"}: raise GateError("service_metrics_http_label_shape")
        elif name.startswith("scholarchain_llm_"):
            if set(labels) not in ({"stage", "model_id", "outcome"}, {"stage", "model_id", "outcome", "known"}): raise GateError("service_metrics_llm_label_shape")
        elif name.startswith("scholarchain_storage_"):
            if set(labels) != {"operation", "outcome"}: raise GateError("service_metrics_storage_label_shape")
        label_key = json.dumps(labels, sort_keys=True, separators=(",", ":"))
        identity = (name, label_key)
        if identity in seen: raise GateError("service_metrics_duplicate_series")
        seen.add(identity)
        output.setdefault(name, []).append({"value": value, "status": "OBSERVED", "labels": labels})
        if len(seen) > min(max_samples, 10000): raise GateError("service_metrics_sample_bound")
    return {"measurements": output, "status": "INCOMPLETE" if truncated else "COMPLETE", "truncated": truncated,
        "samples": len(seen), "unknownMetrics": sorted(SERVICE_METRIC_NAMES - set(output))}


def normalize_hadoop_counters(report: dict, *, run_id: str, job_id: str, step_id: str,
                              source_revision: str, expected_native_binding: dict | None = None) -> dict:
    """Project a native YARN/JobHistory counters object without inventing absent values.

    The caller must first verify the report's run/job/step/source bindings against
    the approved submission and exact S3 object version. Only native Hadoop
    counterGroup/counter values are accepted; absent counters stay UNKNOWN.
    """
    if type(report) is not dict: raise GateError("hadoop_counter_report_schema_invalid")
    if report.get("schemaVersion") == 1 and type(report.get("nativeBinding")) is dict:
        binding = report["nativeBinding"]
        if report.get("runId") != run_id or binding.get("runId") != run_id or binding.get("sourceCommit") != source_revision:
            raise GateError("hadoop_native_summary_binding_mismatch")
        if report.get("status") != "SUCCEEDED": raise GateError("hadoop_native_summary_not_succeeded")
        if expected_native_binding is not None:
            if type(expected_native_binding) is not dict or any(binding.get(k) != v for k, v in expected_native_binding.items()):
                raise GateError("hadoop_native_summary_approved_binding_mismatch")
        jobs = report.get("jobs")
        if type(jobs) is not list or len(jobs) != len(PHASE4_JOB_NAMES) or {item.get("name") for item in jobs if type(item) is dict} != set(PHASE4_JOB_NAMES):
            raise GateError("hadoop_native_summary_job_matrix_incomplete")
        if any(type(item) is not dict or item.get("status") != "SUCCEEDED" or not isinstance(item.get("jobId"), str) or not item.get("jobId") for item in jobs):
            raise GateError("hadoop_native_summary_job_matrix_not_succeeded")
        job = next((item for item in jobs if type(item) is dict and item.get("jobId") == job_id), None) if type(jobs) is list else None
        if type(job) is not dict or job.get("status") != "SUCCEEDED": raise GateError("hadoop_native_summary_job_missing_or_failed")
        if job.get("stepId") not in (None, step_id): raise GateError("hadoop_native_summary_step_mismatch")
        native_groups = job.get("counters")
        if type(native_groups) is not dict: raise GateError("hadoop_native_summary_counters_missing")
        mappings = {
            "INPUT_RECORDS": ("phase4", "INPUT_RECORDS"),
            "ACCEPTED_RECORDS": ("phase4", "ACCEPTED_RECORDS"),
            "REJECTED_RECORDS": ("phase4", "REJECTED_RECORDS"),
            "DUPLICATE_RECORDS": ("phase4", "DUPLICATE_RECORDS"),
            "CONFLICT_RECORDS": ("phase4", "CONFLICT_RECORDS"),
            "SCHEMA_FAILURE": ("phase4", "SCHEMA_FAILURE"),
            "MISSING_KEY": ("phase4", "MISSING_KEY"),
            "PAIR_EMITTED": ("phase4", "PAIR_EMITTED"),
        }
        values = {}
        for name, (group_name, counter_name) in mappings.items():
            group = native_groups.get(group_name)
            raw = group.get(counter_name) if type(group) is dict else None
            value = int(raw) if type(raw) is str and raw.isdigit() else raw
            values[name] = {"value": value, "status": "OBSERVED"} if type(value) is int and value >= 0 else {"value": None, "status": "UNKNOWN", "reason": "counter_not_published"}
        return {"schema": "scholarchain.hadoop-counter-projection.v1", "runId": run_id,
                "jobId": job_id, "stepId": step_id, "sourceRevision": source_revision,
                "executionId": binding.get("executionId"), "measurements": values}
    if report.get("schema") != "scholarchain.hadoop-counters.v1": raise GateError("hadoop_counter_report_schema_invalid")
    for name, expected in (("runId", run_id), ("jobId", job_id),
                           ("stepId", step_id), ("sourceRevision", source_revision)):
        if report.get(name) != expected:
            raise GateError("hadoop_counter_report_binding_mismatch_" + name)
    job_counters = report.get("jobCounters")
    groups = job_counters.get("counterGroup") if type(job_counters) is dict else None
    if type(groups) is not list:
        raise GateError("hadoop_counter_groups_missing")
    wanted = {
        "MAP_INPUT_RECORDS": ("org.apache.hadoop.mapreduce.TaskCounter", "MAP_INPUT_RECORDS"),
        "REDUCE_OUTPUT_RECORDS": ("org.apache.hadoop.mapreduce.TaskCounter", "REDUCE_OUTPUT_RECORDS"),
        "SHUFFLE_BYTES": ("org.apache.hadoop.mapreduce.TaskCounter", "REDUCE_SHUFFLE_BYTES"),
        "MAP_TASKS": ("org.apache.hadoop.mapreduce.JobCounter", "TOTAL_LAUNCHED_MAPS"),
        "REDUCE_TASKS": ("org.apache.hadoop.mapreduce.JobCounter", "TOTAL_LAUNCHED_REDUCES"),
        "CPU_MILLISECONDS": ("org.apache.hadoop.mapreduce.TaskCounter", "CPU_MILLISECONDS"),
        "GC_TIME_MILLIS": ("org.apache.hadoop.mapreduce.TaskCounter", "GC_TIME_MILLIS"),
    }
    found = {}
    for group in groups:
        if type(group) is not dict or type(group.get("name")) is not str or type(group.get("counter")) is not list:
            continue
        for counter in group["counter"]:
            if type(counter) is not dict or type(counter.get("name")) is not str:
                continue
            for canonical, (native_group, native_name) in wanted.items():
                if group["name"] == native_group and counter["name"] == native_name:
                    value = counter.get("value")
                    if type(value) is int and value >= 0:
                        found[canonical] = value
    measurements = {name: {"value": found[name], "status": "OBSERVED"} if name in found
                    else {"value": None, "status": "UNKNOWN", "reason": "counter_not_published"}
                    for name in wanted}
    return {"schema": "scholarchain.hadoop-counter-projection.v1", "runId": run_id,
            "jobId": job_id, "stepId": step_id, "sourceRevision": source_revision,
            "measurements": measurements}


def normalize_spark_event_log(data: bytes, *, expected_application_id: str, max_bytes: int) -> dict:
    """Summarize one uncompressed, nonrolling native Spark event log, fail-closed."""
    if type(data) is not bytes or not data or len(data) > max_bytes or not isinstance(expected_application_id, str) or not expected_application_id:
        raise GateError("spark_event_log_input_bound_or_identity_invalid")
    events = []; offset = 0
    for line in data.splitlines():
        offset += len(line) + 1
        if offset > max_bytes: raise GateError("spark_event_log_byte_bound")
        if not line: continue
        try: event = json.loads(line.decode("utf-8"), object_pairs_hook=_unique_pairs, parse_constant=_bad_constant)
        except Exception: raise GateError("spark_event_log_line_invalid") from None
        if type(event) is not dict or type(event.get("Event")) is not str: raise GateError("spark_event_log_event_invalid")
        events.append(event)
    starts = [x for x in events if x["Event"] == "SparkListenerApplicationStart"]
    ends = [x for x in events if x["Event"] == "SparkListenerApplicationEnd"]
    if len(starts) != 1 or starts[0].get("App ID") != expected_application_id: raise GateError("spark_event_log_application_binding_mismatch")
    if len(ends) > 1: raise GateError("spark_event_log_duplicate_application_end")
    totals = {"tasks": 0, "successfulTasks": 0, "failedTasks": 0, "shuffleReadBytes": 0,
              "shuffleReadRecords": 0, "shuffleWriteBytes": 0, "shuffleWriteRecords": 0}
    seen = set()
    for event in events:
        if event["Event"] != "SparkListenerTaskEnd": continue
        metrics = event.get("Task Metrics"); info = event.get("Task Info")
        if type(metrics) is not dict or type(info) is not dict: continue
        reason = event.get("Task End Reason")
        if type(reason) is not dict: continue
        totals["tasks"] += 1
        success = reason.get("Reason") == "Success" and info.get("Failed") is False
        totals["successfulTasks" if success else "failedTasks"] += 1
        read, write = metrics.get("Shuffle Read Metrics"), metrics.get("Shuffle Write Metrics")
        if type(read) is dict:
            fields = (("Remote Bytes Read", "Local Bytes Read", "shuffleReadBytes"), ("Records Read", None, "shuffleReadRecords"))
            for one, two, name in fields:
                a, b = read.get(one), read.get(two) if two else 0
                if type(a) is int and type(b) is int and a >= 0 and b >= 0:
                    totals[name] += a + b; seen.add(name)
        if type(write) is dict:
            for field, name in (("Shuffle Bytes Written", "shuffleWriteBytes"), ("Shuffle Records Written", "shuffleWriteRecords")):
                value = write.get(field)
                if type(value) is int and value >= 0: totals[name] += value; seen.add(name)
    complete = len(ends) == 1
    measurements = {}
    for name, value in totals.items():
        if complete and (name in seen or name in ("tasks", "successfulTasks", "failedTasks") and totals["tasks"] > 0):
            measurements[name] = {"value": value, "status": "OBSERVED"}
        else:
            measurements[name] = {"value": None, "status": "UNKNOWN", "reason": "counter_not_published_or_event_log_incomplete"}
    return {"schema": "scholarchain.spark-event-projection.v1", "applicationId": expected_application_id,
            "status": "COMPLETE" if complete else "INCOMPLETE", "eventCount": len(events),
            "eventLogBytes": len(data), "eventLogSha256": hashlib.sha256(data).hexdigest(), "measurements": measurements}


def _validate_emr_capacity_page(operation: str, response: dict, max_rows: int) -> None:
    """Check bounded AWS pages without inventing capacity or pagination coverage.

    Optional fields stay absent/None. In particular provisioned units are not
    running instances, and this transport does not infer released capacity.
    The runner must join complete, timestamped fleet/instance observations.
    """
    array = {"ListInstanceFleets": "InstanceFleets", "ListInstances": "Instances"}.get(operation)
    if array is None or type(response) is not dict or type(response.get(array)) is not list:
        raise GateError("emr_capacity_response_shape_invalid")
    rows = response[array]
    if type(max_rows) is not int or not 1 <= max_rows <= 10000 or len(rows) > max_rows:
        raise GateError("emr_capacity_response_row_bound")
    marker = response.get("Marker")
    if marker is not None and (type(marker) is not str or not marker or len(marker) > 2048):
        raise GateError("emr_capacity_marker_invalid")
    seen = set()
    for row in rows:
        if type(row) is not dict:
            raise GateError("emr_capacity_row_invalid")
        identity = row.get("Id")
        if identity is not None:
            if type(identity) is not str or not identity or len(identity) > 128 or identity in seen:
                raise GateError("emr_capacity_duplicate_or_invalid_identity")
            seen.add(identity)
        if operation == "ListInstanceFleets":
            for key in ("TargetOnDemandCapacity", "TargetSpotCapacity", "ProvisionedOnDemandCapacity", "ProvisionedSpotCapacity"):
                value = row.get(key)
                if value is not None and (type(value) is not int or value < 0):
                    raise GateError("emr_fleet_capacity_invalid")
            role = row.get("InstanceFleetType")
            if role is not None and role not in {"MASTER", "CORE", "TASK"}:
                raise GateError("emr_fleet_role_invalid")
            specs = row.get("InstanceTypeSpecifications")
            if specs is not None:
                if type(specs) is not list or len(specs) > max_rows:
                    raise GateError("emr_fleet_specification_row_bound")
                types = set()
                for spec in specs:
                    if type(spec) is not dict:
                        raise GateError("emr_fleet_specification_invalid")
                    kind = spec.get("InstanceType")
                    if kind is not None:
                        if type(kind) is not str or not kind or len(kind) > 128 or kind in types:
                            raise GateError("emr_fleet_duplicate_or_invalid_instance_type")
                        types.add(kind)
                    weight = spec.get("WeightedCapacity")
                    if weight is not None and (type(weight) is not int or weight <= 0):
                        raise GateError("emr_fleet_weight_invalid")
        else:
            for key in ("InstanceFleetId", "InstanceType", "Ec2InstanceId"):
                value = row.get(key)
                if value is not None and (type(value) is not str or not value or len(value) > 128):
                    raise GateError("emr_instance_identity_invalid")
            status = row.get("Status")
            if status is not None and (type(status) is not dict or
                    status.get("State") is not None and type(status["State"]) is not str):
                raise GateError("emr_instance_state_invalid")


def _native_measurements(recipe: dict, result: dict, experiment: dict | None, at_utc: str) -> list[dict]:
    """Retain only exact native telemetry fields; missing observations are UNKNOWN."""
    op = recipe["operation"]
    rows = []
    at = at_utc
    projection = experiment.get("metricProjection", {}) if type(experiment) is dict else {}
    evidence = result.get("_evidence") if type(result.get("_evidence")) is dict else {}
    receipt_hash = evidence.get("sha256") if re.fullmatch(r"[0-9a-f]{64}", str(evidence.get("sha256", ""))) else None
    if op == "GetMetricData":
        observed = set()
        for entry in result.get("MetricDataResults", []) if type(result.get("MetricDataResults")) is list else []:
            if type(entry) is not dict: continue
            mid = entry.get("Id"); metric = projection.get(mid)
            if metric is None: continue
            observed.add(mid)
            timestamps, values = entry.get("Timestamps"), entry.get("Values")
            if entry.get("StatusCode") != "Complete" or type(timestamps) is not list or type(values) is not list or len(timestamps) != len(values) or not values:
                rows.append({"metric": metric, "value": None, "status": "UNKNOWN", "reason": entry.get("StatusCode", "metric_missing"), "source": "cloudwatch:GetMetricData", "resource": mid, "nativeReceiptSha256": receipt_hash, "atUtc": at})
                continue
            for timestamp, value in zip(timestamps, values):
                valid = type(value) in (int, float) and value >= 0
                rows.append({"metric": metric, "value": value if valid else None, "status": "OBSERVED" if valid else "UNKNOWN", "reason": None if valid else "invalid_metric_value", "source": "cloudwatch:GetMetricData", "resource": mid, "nativeReceiptSha256": receipt_hash, "atUtc": str(timestamp)})
        for metric_id, name in projection.items():
            if metric_id not in observed:
                rows.append({"metric": name, "value": None, "status": "UNKNOWN", "reason": "metric_not_returned", "source": "cloudwatch:GetMetricData", "resource": metric_id, "nativeReceiptSha256": receipt_hash, "atUtc": at})
        return rows
    native = {}
    if op == "GetQueueAttributes":
        attrs = result.get("Attributes", {})
        if type(attrs) is dict:
            for key, label in (("ApproximateNumberOfMessages", "sqs_visible"), ("ApproximateNumberOfMessagesNotVisible", "sqs_inflight"), ("ApproximateNumberOfMessagesDelayed", "sqs_delayed")):
                raw = attrs.get(key)
                if type(raw) is str and raw.isdigit(): native[label] = int(raw)
    elif op == "DescribeServices":
        services = result.get("services", result.get("Services", []))
        if type(services) is list and services and type(services[0]) is dict:
            for field, label in (("desiredCount", "ecs_desired_tasks"), ("runningCount", "ecs_running_tasks"), ("pendingCount", "ecs_pending_tasks")):
                value = services[0].get(field)
                if type(value) is int and value >= 0: native[label] = value
    # DescribeCluster has no InstanceGroups/InstanceFleets arrays in the AWS API.
    # Preserve those capacity measurements as unknown; the paired runner joins
    # actual ListInstanceFleets and ListInstances pages with explicit coverage.
    for metric, value in native.items():
        rows.append({"metric": metric, "value": value, "status": "OBSERVED", "source": recipe["service"] + ":" + op, "resource": json.dumps(recipe["parameters"], sort_keys=True, separators=(",", ":")), "nativeReceiptSha256": receipt_hash, "atUtc": at})
    return rows


PHASE15_AB_HOST_ACTIONS = frozenset({"verify_identity", "launch_emr", "collect_emr", "collect_metrics", "export"})

def _is_phase15_ab_host_request(request: dict) -> bool:
    experiment = request.get("experiment") if type(request) is dict else None
    actions = request.get("actions") if type(request) is dict else None
    return (type(experiment) is dict and experiment.get("experimentId") in {"phase15-A", "phase15-B"}
            and type(actions) is list and set(actions) == PHASE15_AB_HOST_ACTIONS)

def _validate_phase15_ab_host_request(request: dict) -> None:
    if not _is_phase15_ab_host_request(request):
        raise GateError("phase15_ab_host_action_scope_invalid")
    try:
        # Reuse the canonical Phase 15 closed schema and full A/B recipe/input matrix.
        from experiments.phase15.live_runner import validate_experiment
        validate_experiment(request.get("experiment"), request)
    except Exception:
        raise GateError("phase15_ab_host_experiment_invalid") from None


def _validate_transport_component_shape(request: dict) -> dict | None:
    """Validate the closed optional transport attestation without altering legacy request shape."""
    if type(request) is not dict or TRANSPORT_COMPONENT_REQUEST_KEY not in request:
        return None
    component = request[TRANSPORT_COMPONENT_REQUEST_KEY]
    if not _is_phase15_ab_host_request(request):
        raise GateError("transport_component_host_scope_invalid")
    expected = {"schema", "kind", "componentRoot", "componentSource", "componentModuleSha256",
                "boundedCommandSha256", "baselineCommit", "reviewedDiffSha256"}
    if type(component) is not dict or set(component) != expected:
        raise GateError("transport_component_shape_invalid")
    if component.get("schema") != TRANSPORT_COMPONENT_SCHEMA or component.get("kind") != TRANSPORT_COMPONENT_KIND:
        raise GateError("transport_component_schema_invalid")
    if type(component.get("componentRoot")) is not str:
        raise GateError("transport_component_root_invalid")
    try:
        declared_root = Path(component["componentRoot"]).resolve(strict=True)
        expected_root = TRANSPORT_COMPONENT_ROOT.resolve(strict=True)
    except (OSError, RuntimeError):
        raise GateError("transport_component_root_unavailable") from None
    if declared_root != expected_root:
        raise GateError("transport_component_root_mismatch")
    source = component.get("componentSource")
    if (type(source) is not dict or set(source) != {"commit", "tree", "clean"} or source.get("clean") is not True
            or type(source.get("commit")) is not str or not re.fullmatch(r"[0-9a-f]{40}", source["commit"])
            or type(source.get("tree")) is not str or not re.fullmatch(r"[0-9a-f]{40}", source["tree"])):
        raise GateError("transport_component_source_invalid")
    if component.get("baselineCommit") != TRANSPORT_BASELINE_COMMIT:
        raise GateError("transport_component_baseline_mismatch")
    workload = request.get("source")
    if (type(workload) is not dict or workload != {"commit": TRANSPORT_BASELINE_COMMIT,
            "tree": TRANSPORT_WORKLOAD_TREE, "clean": True}):
        raise GateError("transport_workload_source_not_fixed")
    for name in ("componentModuleSha256", "boundedCommandSha256", "reviewedDiffSha256"):
        if type(component.get(name)) is not str or not re.fullmatch(r"[0-9a-f]{64}", component[name]):
            raise GateError("transport_component_digest_invalid")
    if component["boundedCommandSha256"] != TRANSPORT_BOUNDED_COMMAND_SHA256:
        raise GateError("transport_component_bounded_helper_not_reviewed")
    return component


def _attest_transport_component(request: dict) -> dict | None:
    component = _validate_transport_component_shape(request)
    if component is None:
        return None
    try:
        _reject_reparse_ancestors(TRANSPORT_COMPONENT_ROOT, "transport_component_root")
        _reject_reparse_ancestors(TRANSPORT_WORKLOAD_ROOT, "transport_workload_root")
        component_root = TRANSPORT_COMPONENT_ROOT.resolve(strict=True)
        workload_root = TRANSPORT_WORKLOAD_ROOT.resolve(strict=True)
        actual_module = Path(__file__).resolve(strict=True)
        if actual_module != component_root / TRANSPORT_MODULE_RELATIVE or actual_module.parents[2] != component_root:
            raise GateError("transport_component_actual_module_path_mismatch")
        _reject_reparse_ancestors(component_root, "transport_component_root")
        _reject_reparse_ancestors(workload_root, "transport_workload_root")
        component_source = _default_source_reader(component_root)
        workload_source = _default_source_reader(workload_root)
        module_path = component_root / TRANSPORT_MODULE_RELATIVE
        entry_path = component_root / TRANSPORT_ENTRY_RELATIVE
        helper_path = component_root / TRANSPORT_BOUNDED_COMMAND_RELATIVE
        runner_path = workload_root / "experiments" / "phase15" / "live_runner.py"
        for path, label in ((module_path, "module"), (entry_path, "entrypoint"), (helper_path, "bounded_command"), (runner_path, "workload_runner")):
            _reject_reparse_ancestors(path, "transport_component_" + label)
            info = path.lstat()
            if not stat.S_ISREG(info.st_mode) or _is_reparse(path) or info.st_size > MAX_DOC:
                raise GateError("transport_component_" + label + "_file_invalid")
        module_sha = hashlib.sha256(module_path.read_bytes()).hexdigest()
        entry_sha = hashlib.sha256(entry_path.read_bytes()).hexdigest()
        helper_sha = hashlib.sha256(helper_path.read_bytes()).hexdigest()
        runner_sha = hashlib.sha256(runner_path.read_bytes()).hexdigest()
        if module_sha != component["componentModuleSha256"] or helper_sha != component["boundedCommandSha256"]:
            raise GateError("transport_component_module_pin_mismatch")
        if runner_sha != TRANSPORT_WORKLOAD_RUNNER_SHA256:
            raise GateError("transport_workload_runner_pin_mismatch")
        result = subprocess.run(["git", "-C", str(component_root), "diff", "--binary",
                                 component["baselineCommit"], component_source["commit"], "--"],
                                stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                                timeout=20, check=False, cwd=str(component_root),
                                env={**{name: os.environ[name] for name in ("PATH", "SYSTEMROOT", "WINDIR", "TEMP", "TMP") if name in os.environ},
                                     "GIT_CONFIG_NOSYSTEM": "1", "GIT_CONFIG_GLOBAL": os.devnull})
        if result.returncode != 0:
            raise GateError("transport_component_diff_unavailable")
        diff_sha = hashlib.sha256(result.stdout).hexdigest()
        if diff_sha != component["reviewedDiffSha256"]:
            raise GateError("transport_component_diff_mismatch")
        declared = component["componentSource"]
        if component_source != declared:
            raise GateError("transport_component_source_attestation_mismatch")
        if workload_source != request.get("source"):
            raise GateError("transport_workload_source_attestation_mismatch")
        return {"componentSource": component_source, "workloadSource": workload_source,
                "componentModuleSha256": module_sha, "boundedCommandSha256": helper_sha,
                "componentEntrypointSha256": entry_sha, "workloadRunnerSha256": runner_sha,
                "reviewedDiffSha256": diff_sha, "componentRoot": str(component_root),
                "workloadRoot": str(workload_root)}
    except GateError:
        raise
    except Exception:
        raise GateError("transport_component_attestation_failed") from None


def _validate(request: dict, approval: dict, approval_digest: str, expected_digest: str, source: dict, now: float) -> tuple[float, set[str]]:
    request_keys = set(request) if type(request) is dict else set()
    if request_keys not in (REQUEST_KEYS, REQUEST_KEYS | {TRANSPORT_COMPONENT_REQUEST_KEY}) or request.get("schema") != "scholarchain.phase14-15-operation-request.v1": raise GateError("request_schema_or_keys")
    _validate_transport_component_shape(request)
    if set(approval) != APPROVAL_KEYS or approval.get("schema") != "scholarchain.phase14-15-operation-approval.v1": raise GateError("approval_schema_or_keys")
    request_raw = json.dumps(request, sort_keys=True, separators=(",", ":")).encode()
    request_sha = hashlib.sha256(request_raw).hexdigest()
    _sha(expected_digest, "expected_approval_sha256")
    if not re.fullmatch(r"[0-9a-f]{64}", approval_digest) or approval_digest != expected_digest: raise GateError("approval_digest_not_exact")
    if approval["requestSha256"] != request_sha: raise GateError("approval_request_hash_mismatch")
    source_req = request["source"]
    if type(source_req) is not dict or set(source_req) != {"commit", "tree", "clean"}: raise GateError("source_binding_shape")
    if source != source_req or source.get("clean") is not True: raise GateError("source_tree_not_exact_clean")
    if not re.fullmatch(r"[0-9a-f]{40}", str(source_req["commit"])) or not re.fullmatch(r"[0-9a-f]{40}", str(source_req["tree"])): raise GateError("source_sha_shape")
    identity = request["identity"]
    identity_keys = {"account", "region", "profile", "roleArn"}
    if type(identity) is not dict or set(identity) not in (identity_keys, identity_keys | {"awsCredentialEnvironmentNames"}): raise GateError("identity_shape")
    account, region = identity["account"], identity["region"]
    if not re.fullmatch(r"\d{12}", str(account)) or not re.fullmatch(r"[a-z]{2}(?:-gov)?-[a-z]+-\d", str(region)) or type(identity["profile"]) is not str or not re.fullmatch(r"[A-Za-z0-9_-]{1,64}", identity["profile"]): raise GateError("identity_value_shape")
    if type(identity["roleArn"]) is not str or not re.fullmatch(r"arn:aws(?:-[a-z]+)?:iam::" + account + r":role/[A-Za-z0-9+=,.@_/-]{1,128}", identity["roleArn"]): raise GateError("identity_role_arn_invalid")
    if "awsCredentialEnvironmentNames" in identity:
        names = identity["awsCredentialEnvironmentNames"]
        if type(names) is not dict or set(names) != {"accessKeyId", "secretAccessKey", "sessionToken"} or any(type(value) is not str or not re.fullmatch(r"SCHOLARCHAIN_[A-Z0-9_]{1,64}", value) for value in names.values()) or len(set(names.values())) != 3:
            raise GateError("explicit_session_environment_names_invalid")
    deployment, dataset, smoke, cost, bounds, evidence, rollback = (request[k] for k in ("deployment", "dataset", "smoke", "cost", "bounds", "evidence", "rollback"))
    experiment_for_matrix = request.get("experiment")
    job_runs = experiment_for_matrix.get("plan", {}).get("jobRuns") if type(experiment_for_matrix) is dict and type(experiment_for_matrix.get("plan")) is dict else None
    if type(deployment) is not dict or set(deployment) != {"environment", "planSha256", "resources", "images", "configSha256"}: raise GateError("deployment_shape")
    for field in ("planSha256", "configSha256"): _sha(deployment[field], field)
    if type(deployment["resources"]) is not dict or not deployment["resources"] or type(deployment["images"]) is not dict or not deployment["images"]: raise GateError("deployment_resources_or_images_missing")
    resource_bindings = deployment["resources"]
    if any(type(v) is not str or not v for v in deployment["resources"].values()): raise GateError("resource_binding_invalid")
    for resource in deployment["resources"].values():
        arn = re.fullmatch(r"arn:aws(?:-[a-z]+)?:[^:]+:([^:]*):([^:]*):.+", resource)
        if arn and ((arn.group(1) and arn.group(1) != region) or (arn.group(2) and arn.group(2) != account)): raise GateError("resource_account_region_mismatch")
        queue = re.fullmatch(r"https://sqs\.([a-z0-9-]+)\.amazonaws\.com/(\d{12})/.+", resource)
        if queue and (queue.group(1), queue.group(2)) != (region, account): raise GateError("queue_account_region_mismatch")
    if any(type(v) is not str or not re.fullmatch(r".+@sha256:[0-9a-f]{64}", v) for v in deployment["images"].values()): raise GateError("image_digest_invalid")
    if type(dataset) is not dict or set(dataset) != {"manifestSha256", "snapshotIds"}: raise GateError("dataset_shape")
    _sha(dataset["manifestSha256"], "dataset_manifest_sha256")
    if type(dataset["snapshotIds"]) is not list or not dataset["snapshotIds"] or any(type(x) is not str or not x for x in dataset["snapshotIds"]): raise GateError("dataset_snapshot_binding")
    if type(smoke) is not dict or set(smoke) != {"queryId", "query", "evidenceIds", "tokenEnv", "expectedProvenance"}: raise GateError("smoke_shape")
    if not all(type(smoke[x]) is str and smoke[x] for x in ("queryId", "query", "tokenEnv")) or not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]{0,127}", smoke["tokenEnv"]): raise GateError("smoke_binding_invalid")
    if type(smoke["evidenceIds"]) is not list or not smoke["evidenceIds"] or len(set(smoke["evidenceIds"])) != len(smoke["evidenceIds"]): raise GateError("evidence_ids_invalid")
    if type(smoke["expectedProvenance"]) is not dict: raise GateError("expected_provenance_invalid")
    if type(cost) is not dict or set(cost) != {"grossCeilingCents", "reconciledGrossCents", "residualReserveCents", "maximumRunCents", "ledgerSha256", "cutoffUtc"}: raise GateError("cost_shape")
    if type(cost["grossCeilingCents"]) is not int or cost["grossCeilingCents"] != 2500 or type(cost["maximumRunCents"]) is not int or cost["maximumRunCents"] <= 0: raise GateError("cost_value_invalid")
    if cost["reconciledGrossCents"] is None or cost["residualReserveCents"] is None or cost["ledgerSha256"] is None or cost["cutoffUtc"] is None: raise GateError("unknown_gross_cost_ledger")
    for field in ("reconciledGrossCents", "residualReserveCents"):
        if type(cost[field]) is not int or cost[field] < 0: raise GateError("cost_value_invalid")
    _sha(cost["ledgerSha256"], "ledger_sha256")
    cutoff = _utc(cost["cutoffUtc"], "cost_cutoff")
    if cutoff > now or cost["reconciledGrossCents"] + cost["residualReserveCents"] + cost["maximumRunCents"] > cost["grossCeilingCents"]: raise GateError("gross_cost_headroom_unavailable")
    if type(bounds) is not dict or set(bounds) != {"deadlineUtc", "maxDurationSeconds", "maxCalls", "maxPages", "maxBytes", "maxRetries", "timeoutSeconds", "maxConcurrency", "maxPolls", "maxRows"}: raise GateError("bounds_shape")
    deadline = _utc(bounds["deadlineUtc"], "deadline")
    if now >= deadline or type(bounds["maxDurationSeconds"]) is not int or not 1 <= bounds["maxDurationSeconds"] <= 7200 or type(bounds["maxCalls"]) is not int or not 1 <= bounds["maxCalls"] <= 10000 or type(bounds["maxPages"]) is not int or not 1 <= bounds["maxPages"] <= 64 or type(bounds["maxBytes"]) is not int or not 1024 <= bounds["maxBytes"] <= 50_000_000 or type(bounds["maxRetries"]) is not int or not 0 <= bounds["maxRetries"] <= 2 or type(bounds["timeoutSeconds"]) not in (int, float) or not 1 <= bounds["timeoutSeconds"] <= 1200 or type(bounds["maxConcurrency"]) is not int or not 1 <= bounds["maxConcurrency"] <= 100 or type(bounds["maxPolls"]) is not int or not 1 <= bounds["maxPolls"] <= 128 or type(bounds["maxRows"]) is not int or not 1 <= bounds["maxRows"] <= 10000: raise GateError("bounds_invalid")
    if type(request["actions"]) is not list or not request["actions"] or len(set(request["actions"])) != len(request["actions"]): raise GateError("actions_invalid")
    actions = set(request["actions"])
    if actions - set(ACTION_CATALOG): raise GateError("unknown_action")
    if "verify_identity" not in actions: raise GateError("identity_verification_required")
    if actions & {"smoke", "http_workload", "collect_deployment"} and "collect_deployment" not in actions: raise GateError("full_release_requires_collect_deployment")
    phase15_ab_host_admitted = False
    if "launch_emr" in actions and "collect_deployment" not in actions:
        _validate_phase15_ab_host_request(request)
        phase15_ab_host_admitted = True
    if (actions & {"start_state_machine", "enqueue_fifo", "recover_dlq", "http_workload", "collect_service_metrics"}) and "collect_deployment" not in actions or "rollback" in actions and rollback.get("previousRevision") is not None and "collect_deployment" not in actions:
        raise GateError("external_workload_requires_full_release_bindings")
    if "launch_private_operator" in actions:
        if not {"verify_identity", "collect_deployment", "http_workload", "collect_service_metrics"}.issubset(actions): raise GateError("private_operator_requires_approved_d_e_runtime_and_metrics")
        if "export" not in actions or "private-operator-launch.json" not in evidence["requiredArtifacts"]:
            raise GateError("private_operator_outer_export_artifact_required")
        if type(experiment_for_matrix) is not dict or experiment_for_matrix.get("experimentId") not in ("phase15-D", "phase15-E"):
            raise GateError("private_operator_limited_to_phase15_d_e")
        required = {"privateOperatorClusterArn", "privateOperatorTaskDefinitionArn", "privateOperatorTaskRoleArn",
            "privateOperatorImageIndexDigest", "privateOperatorImagePlatformDigest", "privateOperatorSubnetIdsJson",
            "privateOperatorSecurityGroupId", "privateOperatorInputBucket", "privateOperatorInputKey",
            "privateOperatorInputVersionId", "privateOperatorInputSha256", "privateOperatorRequestSha256",
            "privateOperatorApprovalSha256", "privateOperatorInputMaxBytes", "privateOperatorAwsCliPath",
            "privateOperatorAwsCliSha256", "privateOperatorSourceCommit", "privateOperatorSourceTree",
            "privateOperatorSourceContentSha256", "privateOperatorImageQualificationStatus",
            "privateOperatorImageQualificationReceiptSha256",
            "privateOperatorEvidenceBucket", "privateOperatorEvidencePrefix", "privateOperatorEvidenceKmsKeyArn",
            "privateOperatorAuthSecretArn", "privateOperatorAuthSecretVersionId", "serviceMetricsCaPemBase64", "serviceMetricsCaSha256", "serviceMetricsCaFile"}
        if not required.issubset(set(deployment["resources"])): raise GateError("private_operator_resource_bindings_missing")
        r = deployment["resources"]; acct, reg = account, region
        if r["privateOperatorClusterArn"] != r["ecsClusterArn"]: raise GateError("private_operator_cluster_not_approved_cluster")
        if not re.fullmatch(r"arn:aws(?:-[a-z]+)?:ecs:" + re.escape(reg) + ":" + re.escape(acct) + r":task-definition/.+:[0-9]+", r["privateOperatorTaskDefinitionArn"]): raise GateError("private_operator_task_definition_arn_invalid")
        if not re.fullmatch(r"arn:aws(?:-[a-z]+)?:iam::" + re.escape(acct) + r":role/[A-Za-z0-9+=,.@_/-]{1,128}", r["privateOperatorTaskRoleArn"]): raise GateError("private_operator_task_role_arn_invalid")
        if type(r["privateOperatorImageIndexDigest"]) is not str or type(r["privateOperatorImagePlatformDigest"]) is not str: raise GateError("private_operator_image_binding_missing")
        for field in ("privateOperatorImageIndexDigest", "privateOperatorImagePlatformDigest"):
            if not re.fullmatch(r"[0-9a-f]{64}", r[field]): raise GateError("private_operator_image_digest_invalid")
        for field in ("privateOperatorSourceCommit", "privateOperatorSourceTree"):
            if not re.fullmatch(r"[0-9a-f]{40}", r[field]): raise GateError("private_operator_source_git_identity_invalid")
        if (r["privateOperatorSourceCommit"] != request["source"].get("commit") or
                r["privateOperatorSourceTree"] != request["source"].get("tree")):
            raise GateError("private_operator_source_request_binding_mismatch")
        _sha(r["privateOperatorSourceContentSha256"], "private_operator_source_content_sha256")
        if r["privateOperatorImageQualificationStatus"] != "QUALIFIED": raise GateError("private_operator_image_not_qualified")
        _sha(r["privateOperatorImageQualificationReceiptSha256"], "private_operator_image_qualification_receipt_sha256")
        if type(r["privateOperatorAwsCliPath"]) is not str or not re.fullmatch(r"/[A-Za-z0-9._/-]{1,255}", r["privateOperatorAwsCliPath"]) or ".." in r["privateOperatorAwsCliPath"].split("/"): raise GateError("private_operator_aws_cli_path_invalid")
        _sha(r["privateOperatorAwsCliSha256"], "private_operator_aws_cli_sha256")
        try: subnets = json.loads(r["privateOperatorSubnetIdsJson"], object_pairs_hook=_unique_pairs, parse_constant=_bad_constant)
        except Exception: raise GateError("private_operator_subnets_json_invalid") from None
        if type(subnets) is not list or not 1 <= len(subnets) <= 3 or json.dumps(subnets, separators=(",", ":")) != r["privateOperatorSubnetIdsJson"] or any(type(x) is not str or not re.fullmatch(r"subnet-[0-9a-f]{8,17}", x) for x in subnets): raise GateError("private_operator_subnets_invalid")
        if not re.fullmatch(r"sg-[0-9a-f]{8,17}", r["privateOperatorSecurityGroupId"]): raise GateError("private_operator_security_group_invalid")
        _sha(r["privateOperatorInputSha256"], "private_operator_input_sha256")
        if not re.fullmatch(r"[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]", r["privateOperatorInputBucket"]): raise GateError("private_operator_input_bucket_invalid")
        if r["privateOperatorInputKey"] != f"phase15/operator-input/{request['runId']}/manifest.json": raise GateError("private_operator_input_key_not_run_bound")
        if r["privateOperatorInputVersionId"] == "null" or not re.fullmatch(r"[A-Za-z0-9+=/_.:-]{1,256}", r["privateOperatorInputVersionId"]): raise GateError("private_operator_input_version_invalid")
        _sha(r["privateOperatorRequestSha256"], "private_operator_request_sha256"); _sha(r["privateOperatorApprovalSha256"], "private_operator_approval_sha256")
        if not r["privateOperatorInputMaxBytes"].isdigit() or not 1 <= int(r["privateOperatorInputMaxBytes"]) <= 3_145_728: raise GateError("private_operator_input_size_invalid")
        if r["privateOperatorEvidencePrefix"] != f"phase15/operator-evidence/{request['runId']}": raise GateError("private_operator_evidence_prefix_not_run_bound")
        if not re.fullmatch(r"[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]", r["privateOperatorEvidenceBucket"]): raise GateError("private_operator_evidence_bucket_invalid")
        if not re.fullmatch(r"arn:aws:kms:" + re.escape(reg) + ":" + re.escape(acct) + r":key/[0-9a-f-]{36}", r["privateOperatorEvidenceKmsKeyArn"]): raise GateError("private_operator_kms_key_invalid")
        if not re.fullmatch(r"arn:aws:secretsmanager:" + re.escape(reg) + ":" + re.escape(acct) + r":secret:[A-Za-z0-9/_+=.@-]{1,256}", r["privateOperatorAuthSecretArn"]): raise GateError("private_operator_auth_secret_arn_invalid")
        if (not re.fullmatch(r"[A-Za-z0-9-]{8,128}", r["privateOperatorAuthSecretVersionId"])
                or r["privateOperatorAuthSecretVersionId"] in {"AWSCURRENT", "AWSPREVIOUS", "AWSPENDING"}): raise GateError("private_operator_auth_secret_version_invalid")
        _service_metrics_ca_pem(r, request["runId"])
        if not 1 <= bounds["maxDurationSeconds"] <= 900: raise GateError("private_operator_duration_exceeds_15_minutes")
    if actions & {"smoke", "http_workload", "collect_deployment", "collect_service_metrics"}:
        if set(deployment["images"]) != set(ROLES): raise GateError("seven_role_image_binding_required")
        resource_bindings = deployment["resources"]
        needed = {"ecsClusterArn", "applicationSourceRevision", "applicationSourceKind", "applicationRunId", "applicationArtifactSha256", "applicationCandidateContentSha256"}
        for role in ROLES: needed |= {role + "ServiceName", role + "TaskDefinitionArn", role + "TaskRoleArn"}
        if not needed.issubset(set(resource_bindings)): raise GateError("seven_role_resource_bindings_missing")
        if not re.fullmatch(r"arn:aws(?:-[a-z]+)?:ecs:" + region + ":" + account + r":cluster/.+", resource_bindings["ecsClusterArn"]): raise GateError("ecs_cluster_identity_invalid")
        if not re.fullmatch(r"[0-9a-f]{40}", resource_bindings["applicationSourceRevision"]) or not re.fullmatch(r"[A-Za-z0-9._:-]{1,128}", resource_bindings["applicationRunId"]): raise GateError("application_source_or_run_binding_invalid")
        _sha(resource_bindings["applicationArtifactSha256"], "application_artifact_sha256")
        _sha(resource_bindings["applicationCandidateContentSha256"], "application_candidate_sha256")
        if resource_bindings["applicationSourceKind"] not in ("COMMITTED", "UNCOMMITTED_CANDIDATE"): raise GateError("application_source_kind_invalid")
        for role in ROLES:
            if not re.fullmatch(r"arn:aws(?:-[a-z]+)?:ecs:" + region + ":" + account + r":task-definition/.+:[0-9]+", resource_bindings[role + "TaskDefinitionArn"]): raise GateError("task_definition_identity_invalid")
            if not re.fullmatch(r"arn:aws(?:-[a-z]+)?:iam::" + account + r":role/[A-Za-z0-9+=,.@_/-]{1,512}", resource_bindings[role + "TaskRoleArn"]): raise GateError("task_role_identity_invalid")
            if type(resource_bindings[role + "ServiceName"]) is not str or not re.fullmatch(r"[A-Za-z0-9_-]{1,255}", resource_bindings[role + "ServiceName"]): raise GateError("service_name_invalid")
        if "collect_service_metrics" in actions:
            role_raw = resource_bindings.get("serviceMetricsRoles")
            try: metric_roles = json.loads(role_raw, object_pairs_hook=_unique_pairs, parse_constant=_bad_constant)
            except Exception: raise GateError("service_metric_roles_invalid") from None
            expected_role_order = [role for role in ROLES if type(metric_roles) is list and role in metric_roles]
            if type(metric_roles) is not list or not metric_roles or metric_roles != expected_role_order or json.dumps(metric_roles, separators=(",", ":")) != role_raw:
                raise GateError("service_metric_roles_not_canonical")
            for role in metric_roles:
                arn = resource_bindings.get(role + "ServiceDiscoveryArn")
                if type(arn) is not str or not re.fullmatch(r"arn:aws:servicediscovery:" + re.escape(region) + ":" + re.escape(account) + r":service/srv-[A-Za-z0-9]+", arn):
                    raise GateError("service_metric_registry_binding_invalid")
    allowed = set()
    for action in actions: allowed |= ACTION_CATALOG[action]
    approved_actions = approval["actions"]
    if type(approved_actions) is not list or set(approved_actions) != actions: raise GateError("approval_action_mismatch")
    bindings = {"account": account, "region": region, "sourceCommit": source_req["commit"], "runId": request["runId"]}
    if any(approval[k] != v for k, v in bindings.items()): raise GateError("approval_identity_mismatch")
    not_before, expires = _utc(approval["notBeforeUtc"], "not_before"), _utc(approval["expiresAtUtc"], "expires_at")
    if not_before > now or expires <= now or expires > deadline or expires <= not_before: raise GateError("approval_outside_window")
    if not all(type(approval[k]) is str and approval[k] for k in ("approver", "approvalId")) or approval["decision"] != "APPROVE": raise GateError("approval_attribution_or_decision_missing")
    if approval["maximumRunCents"] != cost["maximumRunCents"] or approval["ledgerSha256"] != cost["ledgerSha256"]: raise GateError("approval_cost_binding_mismatch")
    if type(evidence) is not dict or set(evidence) != {"directory", "requiredArtifacts"} or type(evidence["directory"]) is not str or not evidence["directory"] or type(evidence["requiredArtifacts"]) is not list or not evidence["requiredArtifacts"]: raise GateError("evidence_destination_missing")
    if not {"cost-inputs.json", "interruption.json"}.issubset(set(evidence["requiredArtifacts"])) or len(set(evidence["requiredArtifacts"])) != len(evidence["requiredArtifacts"]): raise GateError("cost_and_interruption_evidence_required")
    if type(rollback) is not dict or set(rollback) != {"previousRevision", "compatibilitySha256", "allowedResources"}: raise GateError("rollback_shape")
    if rollback["previousRevision"] is not None and (type(rollback["previousRevision"]) is not str or not rollback["previousRevision"]): raise GateError("previous_revision_invalid")
    if rollback["compatibilitySha256"] is not None: _sha(rollback["compatibilitySha256"], "rollback_compatibility")
    if type(rollback["allowedResources"]) is not list or set(rollback["allowedResources"]) - set(deployment["resources"].values()): raise GateError("rollback_resource_scope")
    if type(request["runId"]) is not str or not re.fullmatch(r"[A-Za-z0-9._:-]{1,128}", request["runId"]): raise GateError("run_id_invalid")
    if type(request["recipes"]) is not list or not request["recipes"]: raise GateError("recipes_missing")
    for recipe in request["recipes"]:
        if type(recipe) is not dict or set(recipe) != {"action", "service", "operation", "parameters", "maxCalls", "maxPages", "allowPageToken"} or recipe["action"] not in actions or type(recipe["parameters"]) is not dict or type(recipe["maxCalls"]) is not int or not 1 <= recipe["maxCalls"] <= bounds["maxCalls"] or type(recipe["maxPages"]) is not int or not 1 <= recipe["maxPages"] <= bounds["maxPages"] or type(recipe["allowPageToken"]) is not bool: raise GateError("recipe_shape")
        if f"{recipe['service']}:{recipe['operation']}" not in allowed: raise GateError("recipe_operation_not_approved")
        if recipe["action"] == "verify_identity" and (recipe["service"], recipe["operation"], recipe["parameters"], recipe["maxCalls"]) != ("sts", "GetCallerIdentity", {}, 1): raise GateError("identity_recipe_must_be_single_exact_read")
        params = recipe["parameters"]
        target_fields = {"names", "cluster", "clusterId", "stateMachineArn", "queueUrl", "bucket", "tableName", "dbClusterIdentifier", "logGroupName", "logStreamName", "taskDefinition", "services", "serviceName", "alarms", "vectorBucketName", "indexName"}
        bound_targets = set(deployment["resources"].values())
        def find_targets(value):
            if type(value) is dict:
                for k, v in value.items():
                    if k in target_fields:
                        values = v if type(v) is list else [v]
                        if not values or any(x not in bound_targets for x in values): raise GateError("recipe_target_not_request_bound")
                    find_targets(v)
            elif type(value) is list:
                for child in value: find_targets(child)
        find_targets(params)
        if recipe["service"] == "emr" and recipe["operation"] in {"ListInstanceFleets", "ListInstances"}:
            if (set(params) != {"clusterId"} or
                    params["clusterId"] != deployment["resources"].get("emrClusterId")):
                raise GateError("emr_capacity_recipe_cluster_not_exact")
        if recipe["service"] == "s3" and recipe["operation"] in ("HeadObject", "GetObject"):
            resources = deployment["resources"]
            if recipe["action"] != "collect_emr": raise GateError("native_artifact_action_invalid")
            placeholder = params.get("key")
            if (recipe["operation"] == "GetObject" and type(placeholder) is str and
                    re.fullmatch(r"\$nativeBatch:[a-z][a-z0-9-]{0,31}", placeholder)):
                if set(params) != {"bucket", "key"}:
                    raise GateError("native_batch_get_recipe_shape_invalid")
                continue
            if placeholder == "$counterOutput":
                if job_runs:
                    rows_for_op = [row for row in job_runs if row["outputBucket"] == params.get("bucket")]
                    if len(rows_for_op) not in (1, 3): raise GateError("hadoop_counter_output_scope_missing")
                    for row in rows_for_op:
                        if row["snapshotId"] not in dataset["snapshotIds"]: raise GateError("hadoop_counter_snapshot_not_dataset_bound")
                    expected_bucket = params["bucket"]; prefix = rows_for_op[0]["hadoopOutputPrefix"]
                else:
                    names = {"counterBucket", "counterOutputPrefix", "counterSnapshotId", "hadoopConfigSha256", "hadoopExecutionId", "applicationRunId", "applicationSourceRevision", "applicationCandidateContentSha256"}
                    if not names.issubset(resources): raise GateError("hadoop_counter_output_scope_missing")
                    _sha(resources["hadoopConfigSha256"], "hadoop_config_sha256")
                    if resources["counterSnapshotId"] not in dataset["snapshotIds"]: raise GateError("hadoop_counter_snapshot_not_dataset_bound")
                    expected_bucket, prefix = resources["counterBucket"], resources["counterOutputPrefix"]
            elif placeholder in ("$sparkNativeManifest", "$sparkEventLog", "$sparkDerivationReceipt",
                                  "$phase6EvidenceManifest",
                                  "$phase4GraphInventoryEvidence", "$phase5ResolutionEvidence"):
                if job_runs:
                    bucket_field = "eventLogBucket" if placeholder == "$sparkEventLog" else "outputBucket"
                    rows_for_op = [row for row in job_runs if row[bucket_field] == params.get("bucket")]
                    if len(rows_for_op) not in (1, 3): raise GateError("spark_artifact_output_scope_missing")
                    expected_bucket = params["bucket"]
                    row_for_prefix = rows_for_op[0]
                    export_prefix = row_for_prefix["sparkOutputPrefix"].rsplit("/output", 1)[0]
                    if placeholder == "$sparkNativeManifest": prefix = row_for_prefix["sparkOutputPrefix"]
                    elif placeholder == "$sparkEventLog": prefix = row_for_prefix["eventLogPrefix"]
                    elif placeholder == "$sparkDerivationReceipt": prefix = export_prefix + "/input/phase6-derivation.json"
                    elif placeholder == "$phase6EvidenceManifest": prefix = export_prefix + "/phase6-evidence-manifest.json"
                    elif placeholder == "$phase4GraphInventoryEvidence": prefix = export_prefix + "/input/phase4-graph-inventory.json"
                    else: prefix = export_prefix + "/phase4-resolution"
                else:
                    names = {"sparkOutputBucket", "sparkOutputPrefix", "sparkEventLogBucket", "sparkEventLogPrefix", "sparkConfigSha256", "sparkExecutionId", "sparkConfigUri", "applicationRunId", "applicationSourceRevision", "applicationCandidateContentSha256"}
                    if not names.issubset(resources): raise GateError("spark_artifact_output_scope_missing")
                    _sha(resources["sparkConfigSha256"], "spark_config_sha256")
                    expected_bucket = resources["sparkOutputBucket"] if placeholder == "$sparkNativeManifest" else resources["sparkEventLogBucket"]
                    prefix = resources["sparkOutputPrefix"] if placeholder == "$sparkNativeManifest" else resources["sparkEventLogPrefix"]
            else: raise GateError("native_artifact_placeholder_unknown")
            required_params = {"bucket", "key"} if recipe["operation"] == "HeadObject" else {"bucket", "key", "versionId", "range"}
            expected_params = {"bucket": expected_bucket, "key": placeholder}
            if recipe["operation"] == "GetObject":
                suffix = ("counterOutput" if placeholder == "$counterOutput" else
                    "sparkNativeManifest" if placeholder == "$sparkNativeManifest" else
                    "sparkDerivationReceipt" if placeholder == "$sparkDerivationReceipt" else
                    "sparkEventLog" if placeholder == "$sparkEventLog" else
                    "phase6EvidenceManifest" if placeholder == "$phase6EvidenceManifest" else
                    "phase4GraphInventoryEvidence" if placeholder == "$phase4GraphInventoryEvidence" else "phase5ResolutionEvidence")
                expected_params.update({"versionId": "$" + suffix + "Version", "range": "$" + suffix + "Range"})
            if set(params) != required_params or params != expected_params: raise GateError("native_artifact_recipe_scope_invalid")
            if not re.fullmatch(r"[A-Za-z0-9._/=-]{1,512}/?", prefix) or ".." in prefix.split("/") or prefix.startswith("/"): raise GateError("native_artifact_prefix_invalid")
        if recipe["service"] == "s3" and recipe["operation"] == "ListObjectVersions":
            if recipe["action"] != "collect_emr" or set(params) != {"bucket", "prefix", "maxKeys"}:
                raise GateError("native_batch_list_recipe_shape_invalid")
        if recipe["operation"] == "ReceiveMessage" and (params.get("visibilityTimeout") != 0 or params.get("waitTimeSeconds") != 0): raise GateError("dlq_read_must_not_hide_messages")
        if recipe["operation"] == "SendMessage":
            if not str(params.get("queueUrl", "")).endswith(".fifo") or params.get("messageGroupId") != request["runId"] or not str(params.get("messageDeduplicationId", "")).startswith(request["runId"] + ":"): raise GateError("fifo_write_scope_invalid")
            try: message = json.loads(params["messageBody"])
            except Exception as e: raise GateError("fifo_message_not_json") from e
            if type(message) is not dict or message.get("runId") != request["runId"]: raise GateError("fifo_message_run_binding")
        if recipe["operation"] == "GetMetricData":
            if type(params.get("metricDataQueries")) is not list or len(params["metricDataQueries"]) > bounds["maxRows"]: raise GateError("metric_query_count_bound")
        if recipe["service"] == "logs" and recipe["operation"] == "GetLogEvents":
            if recipe["action"] not in ("collect_logs", "collect_service_events") or set(params) not in ({"logGroupName", "logStreamName", "startTime", "endTime", "limit", "startFromHead"}, {"logGroupName", "logStreamName", "startTime", "endTime", "limit", "startFromHead", "nextToken"}): raise GateError("log_read_scope_invalid")
            if type(params["startTime"]) is not int or type(params["endTime"]) is not int or not 0 <= params["startTime"] < params["endTime"] or params["endTime"] - params["startTime"] > 86_400_000: raise GateError("log_read_time_window_invalid")
            if type(params["limit"]) is not int or not 1 <= params["limit"] <= min(1000, bounds["maxRows"]) or type(params["startFromHead"]) is not bool: raise GateError("log_read_page_bound_invalid")
            if params.get("nextToken") is not None: raise GateError("log_initial_next_token_forbidden")
        if recipe["operation"] == "GetMetricData":
            allowed_names = {"CPUUtilization", "MemoryUtilization", "RunningTaskCount", "DesiredTaskCount", "PendingTaskCount", "ApproximateNumberOfMessagesVisible", "ApproximateNumberOfMessagesNotVisible", "ApproximateNumberOfMessagesDelayed", "NumberOfMessagesSent", "NumberOfMessagesReceived", "NumberOfMessagesDeleted", "IsIdle", "YARNMemoryAvailablePercentage", "ContainerPendingRatio", "HDFSUtilization", "VolumeReadBytes", "VolumeWriteBytes", "DatabaseConnections", "SuccessfulRequestLatency", "ReadThrottleEvents", "WriteThrottleEvents", "VectorCount"}
            allowed_namespaces = {"AWS/ECS", "AWS/SQS", "AWS/EMR", "AWS/DynamoDB", "AWS/S3", "AWS/Neptune", "AWS/S3Vectors"}
            ids = set()
            for query in params["metricDataQueries"]:
                if type(query) is not dict or set(query) != {"Id", "MetricStat", "ReturnData"} or not re.fullmatch(r"[a-z][A-Za-z0-9_]{0,254}", str(query["Id"])) or query["Id"] in ids or query["ReturnData"] is not True: raise GateError("metric_query_shape")
                ids.add(query["Id"])
                ms = query["MetricStat"]
                if type(ms) is not dict or set(ms) != {"Metric", "Period", "Stat"} or type(ms["Period"]) is not int or not 60 <= ms["Period"] <= 3600 or ms["Period"] % 60 or ms["Stat"] not in ("Average", "Minimum", "Maximum", "Sum", "SampleCount"): raise GateError("metric_stat_shape")
                metric = ms["Metric"]
                if type(metric) is not dict or set(metric) != {"Namespace", "MetricName", "Dimensions"} or metric["Namespace"] not in allowed_namespaces or metric["MetricName"] not in allowed_names or type(metric["Dimensions"]) is not list or not metric["Dimensions"] or len(metric["Dimensions"]) > 10: raise GateError("metric_identity_not_allowlisted")
                for dimension in metric["Dimensions"]:
                    if type(dimension) is not dict or set(dimension) != {"Name", "Value"} or dimension["Value"] not in set(deployment["resources"].values()): raise GateError("metric_dimension_not_resource_bound")
                if metric["Namespace"] == "AWS/DynamoDB" and metric["MetricName"] in ("ReadThrottleEvents", "WriteThrottleEvents"):
                    if "collect_deployment" not in actions or not any(x.get("Name") == "TableName" and x.get("Value") == deployment["resources"].get("dynamodbMetricsTable") for x in metric["Dimensions"]):
                        raise GateError("dynamodb_throttle_table_not_request_bound")
            projection = request["experiment"].get("metricProjection") if type(request["experiment"]) is dict else None
            if projection is not None and (type(projection) is not dict or set(projection) != ids): raise GateError("metric_projection_id_mismatch")
        if recipe["operation"] == "GetMetricData":
            for time_key in ("startTime", "endTime"):
                if type(params.get(time_key)) is not str or not re.fullmatch(r"\d{4}-\d\d-\d\dT\d\d:\d\d:\d\dZ", params[time_key]): raise GateError("metric_time_shape")
            if _utc(params["endTime"], "metric_end") <= _utc(params["startTime"], "metric_start") or _utc(params["endTime"], "metric_end") - _utc(params["startTime"], "metric_start") > 7 * 86400: raise GateError("metric_time_window_bound")
    if "launch_private_operator" in actions:
        r = deployment["resources"]; cluster = r["privateOperatorClusterArn"]
        op_recipe = _private_operator_run_task_parameters(request)
        exact = [x for x in request["recipes"] if x["action"] == "launch_private_operator" and x["service"] == "ecs" and x["operation"] == "RunTask"]
        describe = [x for x in request["recipes"] if x["action"] == "collect_deployment" and x["service"] == "ecs" and x["operation"] == "DescribeTaskDefinition" and x["parameters"] == {"taskDefinition": r["privateOperatorTaskDefinitionArn"]}]
        tasks = [x for x in request["recipes"] if x["action"] == "launch_private_operator" and x["service"] == "ecs" and x["operation"] == "DescribeTasks"]
        stops = [x for x in request["recipes"] if x["action"] == "launch_private_operator" and x["service"] == "ecs" and x["operation"] == "StopTask"]
        if len(exact) != 1 or exact[0]["parameters"] != op_recipe or exact[0]["maxCalls"] != 1 or exact[0]["allowPageToken"]:
            raise GateError("private_operator_exact_run_task_recipe_required")
        if len(describe) != 1 or describe[0]["maxCalls"] != 1 or describe[0]["allowPageToken"]:
            raise GateError("private_operator_exact_task_definition_read_required")
        if len(tasks) != 1 or tasks[0]["parameters"] != {"cluster": cluster} or tasks[0]["maxCalls"] > bounds["maxPolls"] or tasks[0]["allowPageToken"]:
            raise GateError("private_operator_task_poll_recipe_invalid")
        if len(stops) != 1 or stops[0]["parameters"] != {"cluster": cluster, "reason": "approved one-shot deadline exceeded"} or stops[0]["maxCalls"] != 1 or stops[0]["allowPageToken"]:
            raise GateError("private_operator_task_stop_recipe_invalid")
    spark_read = any(r["service"] == "s3" and r["operation"] in ("HeadObject", "GetObject") and r["parameters"].get("key") in ("$sparkNativeManifest", "$sparkEventLog") for r in request["recipes"])
    if spark_read:
        resources = deployment["resources"]
        if job_runs:
            pass  # Exact supported argv is checked by _validate_phase6_step above.
        else:
            launch = [r for r in request["recipes"] if r["action"] == "launch_emr" and r["service"] == "emr" and r["operation"] == "AddJobFlowSteps"]
            _s3_uri(resources.get("sparkBundleUri"), "approved_sparkBundleUri"); _sha(resources.get("sparkBundleSha256"), "approved_sparkBundleSha256")
            single_row = {"sparkConfigUri": resources.get("sparkConfigUri"), "sparkBindingUri": resources.get("sparkBindingUri"),
                "sparkConfigSha256": resources.get("sparkConfigSha256"), "sparkBindingSha256": resources.get("sparkBindingSha256"),
                "eventLogBucket": resources.get("sparkEventLogBucket"), "eventLogPrefix": resources.get("sparkEventLogPrefix")}
            if not launch or len(launch) != 1: raise GateError("spark_event_log_command_binding_missing")
            _validate_phase6_step(launch[0], single_row, resources, request, approval, now)
        for placeholder in ("$sparkNativeManifest", "$sparkEventLog"):
            pair = [r for r in request["recipes"] if r["service"] == "s3" and r["parameters"].get("key") == placeholder]
            expected_pairs = ["GetObject", "HeadObject"] * (len(job_runs) if job_runs else 1)
            if sorted(r["operation"] for r in pair) != sorted(expected_pairs): raise GateError("spark_artifact_recipe_pair_missing")
    if not any(r["action"] == "verify_identity" for r in request["recipes"]): raise GateError("identity_recipe_missing")
    if actions & {"smoke", "http_workload", "collect_deployment"}:
        cluster = deployment["resources"]["ecsClusterArn"]
        for role in ROLES:
            service = deployment["resources"][role + "ServiceName"]
            td = deployment["resources"][role + "TaskDefinitionArn"]
            expected = [
                ("DescribeServices", {"cluster": cluster, "services": [service]}),
                ("ListTasks", {"cluster": cluster, "serviceName": service}),
                ("DescribeTaskDefinition", {"taskDefinition": td}),
                ("DescribeTasks", {"cluster": cluster, "serviceName": service}),
            ]
            present = [(r["operation"], r["parameters"]) for r in request["recipes"] if r["action"] == "collect_deployment" and r["service"] == "ecs"]
            if not all(item in present for item in expected): raise GateError("seven_role_ecs_observation_recipe_missing")
    http = request["http"]
    if type(http) is not dict or set(http) != {"origin", "tokenEnv", "paths", "allowedModes"} or not isinstance(http["origin"], str) or not isinstance(http["tokenEnv"], str) or not isinstance(http["paths"], list) or not http["paths"] or type(http["allowedModes"]) is not list: raise GateError("http_binding_shape")
    if http["tokenEnv"] != smoke["tokenEnv"] or any(type(path) is not str or not path.startswith("/") or ".." in path.split("/") for path in http["paths"]): raise GateError("http_path_or_token_binding")
    if request["experiment"] is not None and type(request["experiment"]) is not dict: raise GateError("experiment_binding_shape")
    experiment = request["experiment"]
    job_runs = experiment.get("plan", {}).get("jobRuns") if type(experiment) is dict and type(experiment.get("plan")) is dict else None
    batch_recipes = [i for i, r in enumerate(request["recipes"]) if r["action"] == "launch_emr" and r["service"] == "emr" and r["operation"] == "AddJobFlowSteps"]
    counter_read = any(r["service"] == "s3" and r["operation"] in ("HeadObject", "GetObject") and r["parameters"].get("key") == "$counterOutput" for r in request["recipes"])
    if counter_read and not job_runs:
        resources = deployment["resources"]
        for field in ("hadoopBundleUri", "hadoopBundleSha256"):
            if field.endswith("Uri"): _s3_uri(resources.get(field), "approved_" + field)
            else: _sha(resources.get(field), "approved_" + field)
        _s3_uri(resources.get("hadoopConfigUri"), "hadoop_config")
        _sha(resources.get("hadoopConfigSha256"), "hadoop_config_sha256")
        size = resources.get("hadoopConfigBytes")
        if type(size) is str and re.fullmatch(r"[1-9][0-9]{0,6}", size): size = int(size)
        if type(size) is not int or not 1 <= size <= 1_048_576: raise GateError("hadoop_config_bytes_invalid")
        launches = [request["recipes"][idx] for idx in batch_recipes]
        if len(launches) != 1: raise GateError("phase4_native_cli_recipe_missing")
        _validate_phase4_step(launches[0], {"hadoopConfigUri": resources["hadoopConfigUri"], "hadoopConfigSha256": resources["hadoopConfigSha256"], "hadoopConfigBytes": size}, resources)
    if job_runs is not None or len(batch_recipes) >= 6:
        fields = {"runId", "hadoopSubmitRecipeIndex", "sparkSubmitRecipeIndex", "outputBucket", "hadoopOutputPrefix", "sparkOutputPrefix", "snapshotId", "hadoopConfigUri", "hadoopConfigSha256", "hadoopConfigBytes", "sparkConfigUri", "sparkConfigSha256", "sparkBindingUri", "sparkBindingSha256", "executionId", "sourceCommit", "candidateSha256", "inputManifestSha256", "eventLogBucket", "eventLogPrefix"}
        if type(job_runs) is not list or len(job_runs) not in (1, 3): raise GateError("approved_job_run_matrix_size_invalid")
        for field in ("hadoopBundleUri", "sparkBundleUri"):
            _s3_uri(resources.get(field), "approved_" + field)
        for field in ("hadoopBundleSha256", "sparkBundleSha256"):
            _sha(resources.get(field), "approved_" + field)
        run_ids = set(); used_recipes = set()
        expected_launch_order = []
        host_execution_request_map = None
        if phase15_ab_host_admitted:
            ids = [row.get("runId") if type(row) is dict else None for row in job_runs]
            raw_map = resources.get("phase4ExecutionRequestsJson")
            try:
                host_execution_request_map = json.loads(raw_map, object_pairs_hook=_unique_pairs, parse_constant=_bad_constant)
            except Exception:
                raise GateError("phase4_execution_request_map_invalid") from None
            if (any(type(value) is not str for value in ids) or len(set(ids)) != len(ids) or
                    type(host_execution_request_map) is not dict or set(host_execution_request_map) != set(ids) or
                    any(type(value) is not str for value in host_execution_request_map.values()) or
                    json.dumps(host_execution_request_map, sort_keys=True, separators=(",", ":"), ensure_ascii=True) != raw_map):
                raise GateError("phase4_execution_request_map_mismatch")
        prefixes = set(); execution_ids = set()
        for row in job_runs:
            if type(row) is not dict or set(row) != fields: raise GateError("job_run_binding_shape")
            for field in ("runId", "outputBucket", "hadoopOutputPrefix", "sparkOutputPrefix", "snapshotId", "hadoopConfigUri", "sparkConfigUri", "sparkBindingUri", "executionId", "eventLogBucket", "eventLogPrefix"):
                if type(row[field]) is not str or not row[field]: raise GateError("job_run_binding_value_invalid")
            for field in ("hadoopConfigSha256", "sparkConfigSha256", "sparkBindingSha256", "candidateSha256", "inputManifestSha256"):
                _sha(row[field], "job_run_" + field)
            _s3_uri(row["hadoopConfigUri"], "hadoop_config"); _s3_uri(row["sparkConfigUri"], "spark_config"); _s3_uri(row["sparkBindingUri"], "spark_binding")
            if type(row["hadoopConfigBytes"]) is not int or not 1 <= row["hadoopConfigBytes"] <= 1_048_576: raise GateError("hadoop_config_bytes_invalid")
            if row["sourceCommit"] != resource_bindings.get("applicationSourceRevision") or row["candidateSha256"] != resource_bindings.get("applicationCandidateContentSha256") or row["inputManifestSha256"] != dataset["manifestSha256"]: raise GateError("job_run_source_or_input_mismatch")
            if row["runId"] in run_ids or row["snapshotId"] not in dataset["snapshotIds"]: raise GateError("job_run_identity_or_snapshot_invalid")
            run_ids.add(row["runId"])
            if row["executionId"] in execution_ids: raise GateError("job_run_execution_id_not_unique")
            execution_ids.add(row["executionId"])
            for field in ("hadoopOutputPrefix", "sparkOutputPrefix", "eventLogPrefix"):
                prefix_key = (row["outputBucket"] if field != "eventLogPrefix" else row["eventLogBucket"], row[field].strip("/"))
                if prefix_key in prefixes: raise GateError("job_run_output_prefix_not_unique")
                prefixes.add(prefix_key)
            for field in ("hadoopSubmitRecipeIndex", "sparkSubmitRecipeIndex"):
                idx = row[field]
                if type(idx) is not int or not 0 <= idx < len(request["recipes"]) or idx in used_recipes: raise GateError("job_run_submit_recipe_index_invalid")
                used_recipes.add(idx)
                recipe = request["recipes"][idx]
                if (recipe["action"], recipe["service"], recipe["operation"], recipe["maxCalls"]) != ("launch_emr", "emr", "AddJobFlowSteps", 1): raise GateError("job_run_submit_recipe_not_exact")
                expected_launch_order.append(idx)
                steps = recipe["parameters"].get("steps", [])
                if len(steps) != 1: raise GateError("job_run_must_submit_one_step")
                if idx == row["hadoopSubmitRecipeIndex"]:
                    phase4_authority = None
                    if phase15_ab_host_admitted:
                        phase4_authority = {"account": account, "region": region, "clusterId": resources.get("emrClusterId"),
                            "operationId": request["runId"], "planSha256": deployment["planSha256"],
                            "expiresAtUtc": approval["expiresAtUtc"], "now": now}
                    _validate_phase4_step(recipe, row, resources, require_stage_submit=phase15_ab_host_admitted,
                        forbid_stage_submit=not phase15_ab_host_admitted, authority=phase4_authority,
                        execution_request_map=host_execution_request_map)
                else:
                    _validate_phase6_step(recipe, row, resources, request, approval, now)
            if row["sparkOutputPrefix"] == row["hadoopOutputPrefix"] or row["eventLogPrefix"] == row["sparkOutputPrefix"]: raise GateError("job_run_output_prefix_collision")
        if used_recipes != set(batch_recipes) or batch_recipes != expected_launch_order: raise GateError("job_run_submit_recipe_matrix_mismatch")
        describe_recipes = [r for r in request["recipes"] if r["action"] == "collect_emr" and r["service"] == "emr" and r["operation"] == "DescribeStep"]
        if len(describe_recipes) != 1 or describe_recipes[0]["maxCalls"] < 6: raise GateError("job_run_requires_bounded_step_observations")
    if "smoke" in actions:
        needed = {"/v1/query", "/v1/jobs/{jobId}", "/v1/query-results/{queryId}", "/v1/queries/{queryId}/evidence"}
        if not needed.issubset(set(http["paths"])): raise GateError("smoke_http_paths_incomplete")
    httpmod = importlib.util.spec_from_file_location("phase12_validate_origin", Path(__file__).resolve().parents[1] / "phase12" / "integration-repair.py")
    mod = importlib.util.module_from_spec(httpmod); sys.modules[httpmod.name] = mod; httpmod.loader.exec_module(mod)
    try: mod.validate_origin(http["origin"])
    except Exception as e: raise GateError("http_origin_invalid") from e
    return deadline, allowed


def _load_integration():
    path = Path(__file__).resolve().parents[1] / "phase12" / "integration-repair.py"
    spec = importlib.util.spec_from_file_location("phase12_integration_repair", path)
    module = importlib.util.module_from_spec(spec); sys.modules[spec.name] = module; spec.loader.exec_module(module)
    return module


class AdapterResponse(dict):
    """Safe response mapping plus private transient control metadata, never serialized."""
    def __init__(self, value=(), *, native_control=None):
        super().__init__(value)
        self.native_control = dict(native_control or {})


class _NativeWindowsAwsRunner:
    """In-process bridge to the pinned Windows bounded runner; env assignments are consumed before child launch."""
    def __init__(self, root: Path, helper, environment: dict, clock: Callable, byte_limit: int):
        self.root, self.helper, self.environment, self.clock = root, helper, dict(environment), clock
        self.byte_limit = byte_limit
        self.root.mkdir(parents=True, exist_ok=False)
        self.calls = 0

    def __call__(self, *, argv, deadline):
        if self.calls >= 100 or type(argv) is not list or not argv or argv[0] != "aws" or self.clock() >= deadline:
            raise GateError("bounded_aws_read_call_or_deadline_bound")
        if type(self.byte_limit) is not int or not 1 <= self.byte_limit <= 50_000_000:
            raise GateError("bounded_aws_read_output_bound_invalid")
        self.calls += 1; n = self.calls; stem = f"call-{n:03d}"
        out, err = self.root / (stem + ".stdout"), self.root / (stem + ".stderr")
        # This list is passed only to the in-process function. It strips assignments before Popen.
        assignments = ["AWS_PROFILE="]
        for key, value in self.environment.items():
            if key in {"PATH", "SYSTEMROOT", "WINDIR", "TEMP", "TMP"}: continue
            if not key.startswith("AWS_") or type(value) is not str or not value or "\r" in value or "\n" in value:
                raise GateError("bounded_aws_read_environment_invalid")
            if key in {"AWS_CONFIG_FILE", "AWS_SHARED_CREDENTIALS_FILE"} and value == os.devnull:
                value = "NUL"
            assignments.append(f"{key}={value}")
        command = ["env", "-i", *assignments, *argv]
        remaining = min(deadline - self.clock(), 30.0)
        if remaining <= 0: raise GateError("bounded_aws_read_deadline_expired")
        rc = self.helper(command, out, err, self.clock() + remaining, self.byte_limit)
        if rc != 0: raise GateError("bounded_aws_read_native_failed")
        raw = out.read_bytes()
        try: value = json.loads(raw.decode("utf-8")) if raw else {}
        except (ValueError, UnicodeDecodeError): raise GateError("bounded_aws_read_json_invalid") from None
        if type(value) is not dict: raise GateError("bounded_aws_read_response_not_object")
        return value | {"_evidence": {"stdout": str(out), "sha256": hashlib.sha256(raw).hexdigest(), "result": None}}


class RealAdapter:
    """Real transport adapter, instantiated only after request and approval gates pass."""
    def __init__(self, request: dict, output: Path, clock: Callable, *, aws_environment=None):
        self.request, self.output, self.clock = request, output, clock
        self.integration = _load_integration()
        self._sequence_lock = threading.Lock(); self._sequence = 0
        self.identity = request["identity"]
        self.aws_env = dict(aws_environment) if aws_environment is not None else _approved_aws_environment(request)
        self._phase15_ab_host = _is_phase15_ab_host_request(request)

    def _native_windows_helper(self):
        component = self.request.get(TRANSPORT_COMPONENT_REQUEST_KEY)
        if component is None:
            root = TRANSPORT_WORKLOAD_ROOT
            expected_helper_sha256 = LEGACY_BOUNDED_COMMAND_SHA256
        else:
            root = TRANSPORT_COMPONENT_ROOT
            expected_helper_sha256 = TRANSPORT_BOUNDED_COMMAND_SHA256
        helper_path = (root / "scripts" / "phase12" / "bounded-command.py").resolve()
        if helper_path.parent != (root / "scripts" / "phase12").resolve() or not helper_path.is_file():
            raise GateError("native_windows_helper_path_invalid")
        if hashlib.sha256(helper_path.read_bytes()).hexdigest() != expected_helper_sha256:
            raise GateError("native_windows_helper_hash_mismatch")
        spec = importlib.util.spec_from_file_location("phase12_bounded_command_for_phase14", helper_path)
        if spec is None or spec.loader is None: raise GateError("native_windows_helper_unavailable")
        module = importlib.util.module_from_spec(spec)
        bytecode_policy = sys.dont_write_bytecode; sys.dont_write_bytecode = True
        try: spec.loader.exec_module(module)
        finally: sys.dont_write_bytecode = bytecode_policy
        runner = getattr(module, "_native_windows_run", None)
        if not callable(runner): raise GateError("native_windows_helper_entrypoint_invalid")
        return runner

    def aws(self, service: str, operation: str, parameters: dict):
        key = f"{service}:{operation}"
        if key not in self._allowed: raise GateError("aws_operation_not_approved")
        with tempfile.TemporaryDirectory(prefix="scholarchain-aws-capture-") as temporary:
            if os.name == "nt" and self._phase15_ab_host:
                runner = _NativeWindowsAwsRunner(Path(temporary) / "capture", self._native_windows_helper(),
                    self.aws_env, self.clock, min(self.request["bounds"]["maxBytes"], 50_000_000))
            else:
                runner = self.integration.BoundedCollectionRunner(Path(temporary) / "capture", region=self.identity["region"], profile=None, clock=self.clock, environment=self.aws_env)
            try:
                result = self._aws_read(key, parameters, runner)
            except BaseException as exc:
                try:
                    self._publish_capture(temporary, key, None, type(exc).__name__)
                except BaseException:
                    pass
                if not isinstance(exc, Exception):
                    raise
                raise GateError("bounded_aws_read_failed_sanitized_evidence_retained") from None
            return self._publish_capture(temporary, key, result, None)

    def _aws_read(self, key, parameters, runner):
        # Reuse the phase-12 closed argv recipes whenever they exist.
        op = key.split(":", 1)[1]
        custom = self._custom_aws_argv(key, parameters)
        if custom is not None:
            argv = custom
        elif key == "sts:GetCallerIdentity":
            argv = ["aws", "sts", "get-caller-identity", "--no-cli-pager", "--output", "json"]
        elif op in self.integration.COLLECTION_OPERATIONS:
            argv = self.integration.aws_read_command(op, parameters)
        else:
            raise GateError("aws_recipe_not_implemented")
        if key == "s3:GetObject":
            object_path = runner.root / "counter-object.bin"
            if object_path.exists(): raise GateError("counter_capture_path_not_fresh")
            response = runner(argv=argv + [str(object_path)], deadline=self._deadline)
            data = object_path.read_bytes()
            native_get = (set(parameters) == {"bucket", "key", "versionId"})
            if (not data and not native_get) or len(data) > self.request["bounds"]["maxBytes"]: raise GateError("counter_object_size_bound")
            common = {"CounterObjectBytes": len(data), "CounterObjectSha256": hashlib.sha256(data).hexdigest()}
            if set(parameters) != {"bucket", "key", "versionId"} and parameters["key"].endswith(("summary.json", "native-execution.json", "phase6-derivation.json")):
                try: report = json.loads(data.decode("utf-8"), object_pairs_hook=_unique_pairs, parse_constant=_bad_constant)
                except Exception: raise GateError("counter_object_json_invalid") from None
                if type(report) is not dict: raise GateError("counter_object_json_not_object")
                return response | common | {"CounterReport": report, "_ephemeralBytes": data}
            return response | common | {"_ephemeralBytes": data}
        return runner(argv=argv, deadline=self._deadline)

    def _publish_capture(self, temporary, operation, result, error_type):
        capture = Path(temporary) / "capture"
        stdout_path = next(capture.rglob("*.stdout"), None) if capture.exists() else None
        stderr_path = next(capture.rglob("*.stderr"), None) if capture.exists() else None
        stdout = stdout_path.read_bytes() if stdout_path and stdout_path.exists() else b""
        stderr = stderr_path.read_bytes() if stderr_path and stderr_path.exists() else b""
        source_hash = hashlib.sha256(stdout).hexdigest()
        control = {}
        # Coverage is public evidence, while opaque pagination cursors stay
        # transient. Single-page capacity readers must not mistake a redacted
        # cursor for a complete fleet/instance inventory.
        capacity_pagination_status = None
        if operation in {"emr:ListInstanceFleets", "emr:ListInstances"} and type(result) is dict:
            cursor_keys = [key for key in ("Marker", "NextToken", "nextToken") if key in result]
            if not cursor_keys:
                capacity_pagination_status = "COMPLETE_SINGLE_PAGE"
            elif any(type(result[key]) is not str or not result[key] or len(result[key]) > 2048 for key in cursor_keys):
                capacity_pagination_status = "MALFORMED_MARKER"
            else:
                capacity_pagination_status = "TRUNCATED"
        message_hashes = []
        if type(result) is dict:
            if operation == "s3:ListObjectVersions" and type(result.get("NextKeyMarker")) is str and type(result.get("NextVersionIdMarker")) is str:
                raw_token = json.dumps({"keyMarker": result["NextKeyMarker"], "versionIdMarker": result["NextVersionIdMarker"]}, sort_keys=True, separators=(",", ":")).encode()
                token = base64.urlsafe_b64encode(raw_token).decode().rstrip("=")
                control = {"pageToken": token, "pageOutputKey": "NextToken", "pageInputKey": "nextToken"}
            for key in (() if control or capacity_pagination_status == "MALFORMED_MARKER" else ("nextForwardToken", "nextBackwardToken", "nextToken", "next_token", "NextToken", "NextMarker", "nextMarker", "marker", "Marker")):
                value = result.get(key)
                if type(value) is str and value:
                    input_key = "Marker" if key in ("NextMarker", "nextMarker", "marker", "Marker") else "nextToken"
                    control = {"pageToken": value, "pageOutputKey": key, "pageInputKey": input_key}
                    break
            messages = result.get("Messages")
            if type(messages) is list:
                for message in messages:
                    body = message.get("Body") if type(message) is dict else None
                    if type(body) is str: message_hashes.append(hashlib.sha256(body.encode("utf-8")).hexdigest())
        redacted_value = _redact(result) if type(result) is dict else None
        if redacted_value is not None: redacted_value.pop("_evidence", None)
        if redacted_value is not None:
            for key in ("nextForwardToken", "nextBackwardToken", "nextToken", "next_token", "NextToken", "NextMarker", "nextMarker", "marker", "Marker", "NextKeyMarker", "NextVersionIdMarker"):
                redacted_value.pop(key, None)
            if message_hashes: redacted_value["messageBodySha256"] = message_hashes
        rendered = json.dumps(redacted_value, sort_keys=True, separators=(",", ":")).encode() + b"\n" if redacted_value is not None else b"{}\n"
        retained_hash = hashlib.sha256(rendered).hexdigest()
        with self._sequence_lock:
            self._sequence += 1; call_no = self._sequence
        target = self.output / "aws-raw" / f"call-{call_no:05d}"
        target.mkdir(parents=True, exist_ok=False)
        out_file, err_file = target / "stdout.redacted.json", target / "stderr.redacted.json"
        for path, raw in ((out_file, rendered), (err_file, json.dumps({"redacted": True, "bytes": len(stderr), "sha256": hashlib.sha256(stderr).hexdigest()}, sort_keys=True, separators=(",", ":")).encode() + b"\n")):
            fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, "O_NOFOLLOW", 0), 0o600)
            with os.fdopen(fd, "wb") as stream: stream.write(raw); stream.flush(); os.fsync(stream.fileno())
            if path.read_bytes() != raw: raise GateError("redacted_aws_evidence_readback_mismatch")
        receipt = {"schema": "scholarchain.aws-capture-receipt.v1", "operation": operation, "status": "PASS" if error_type is None else "FAIL", "errorType": error_type, "originalResponseSha256": source_hash, "originalStderrSha256": hashlib.sha256(stderr).hexdigest(), "redactedResponseSha256": retained_hash, "redactedStderrSha256": hashlib.sha256(err_file.read_bytes()).hexdigest(), "rawResponseRetained": False}
        if capacity_pagination_status is not None:
            receipt["paginationStatus"] = capacity_pagination_status
        receipt_path = target / "receipt.json"
        receipt_raw = json.dumps(receipt, sort_keys=True, separators=(",", ":")).encode() + b"\n"
        fd = os.open(receipt_path, os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, "O_NOFOLLOW", 0), 0o600)
        with os.fdopen(fd, "wb") as stream: stream.write(receipt_raw); stream.flush(); os.fsync(stream.fileno())
        if receipt_path.read_bytes() != receipt_raw: raise GateError("aws_capture_receipt_readback_mismatch")
        if error_type is not None: raise GateError("bounded_aws_read_failed_sanitized_evidence_retained")
        published = (redacted_value or {}) | {"_evidence": {"stdout": str(out_file), "sha256": retained_hash, "originalSha256": source_hash, "stderr": str(err_file), "result": str(receipt_path)}}
        if operation == "emr:DescribeStep":
            # Pin the capture receipt now, not only when a later consumer reads it.
            published["_evidence"]["receiptSha256"] = hashlib.sha256(receipt_raw).hexdigest()
        if capacity_pagination_status is not None:
            published["_evidence"]["paginationStatus"] = capacity_pagination_status
        if type(result) is dict and type(result.get("_ephemeralBytes")) is bytes:
            published["_ephemeralBytes"] = result["_ephemeralBytes"]
        return AdapterResponse(published, native_control=control)

    def _custom_aws_argv(self, key, p):
        # Closed native AWS CLI recipes. No shell strings or caller-selected command.
        specs = {
            "ecs:ListTasks": ({"cluster", "serviceName"}, "ecs", "list-tasks"),
            "ecs:DescribeTaskDefinition": ({"taskDefinition"}, "ecs", "describe-task-definition"),
            "ecs:RunTask": ({"cluster", "taskDefinition", "count", "launchType", "platformVersion", "clientToken", "startedBy", "networkConfiguration", "overrides", "enableECSManagedTags", "tags"}, "ecs", "run-task"),
            "ecs:DescribeTasks": ({"cluster", "tasks"}, "ecs", "describe-tasks"),
            "ecs:StopTask": ({"cluster", "task", "reason"}, "ecs", "stop-task"),
            "emr:DescribeCluster": ({"clusterId"}, "emr", "describe-cluster"),
            "emr:ListSteps": ({"clusterId"}, "emr", "list-steps"),
            "emr:DescribeStep": ({"clusterId", "stepId"}, "emr", "describe-step"),
            "emr:ListInstanceGroups": ({"clusterId"}, "emr", "list-instance-groups"),
            "emr:ListInstanceFleets": ({"clusterId"}, "emr", "list-instance-fleets"),
            "emr:ListInstances": ({"clusterId"}, "emr", "list-instances"),
            "emr:AddJobFlowSteps": ({"clusterId", "steps"}, "emr", "add-steps"),
            "states:StartExecution": ({"stateMachineArn", "name", "input"}, "stepfunctions", "start-execution"),
            "states:DescribeExecution": ({"executionArn"}, "stepfunctions", "describe-execution"),
            "sqs:SendMessage": ({"queueUrl", "messageBody", "messageGroupId", "messageDeduplicationId"}, "sqs", "send-message"),
            "sqs:GetQueueAttributes": ({"queueUrl", "attributeNames"}, "sqs", "get-queue-attributes"),
            "sqs:ReceiveMessage": ({"queueUrl", "maxNumberOfMessages", "visibilityTimeout", "waitTimeSeconds"}, "sqs", "receive-message"),
            "cloudwatch:GetMetricData": ({"startTime", "endTime", "metricDataQueries", "scanBy"}, "cloudwatch", "get-metric-data"),
            "logs:GetLogEvents": ({"logGroupName", "logStreamName", "startTime", "endTime", "limit", "startFromHead"}, "logs", "get-log-events"),
            "s3:HeadBucket": ({"bucket"}, "s3api", "head-bucket"), "s3:HeadObject": ({"bucket", "key"}, "s3api", "head-object"),
            "s3:GetBucketLocation": ({"bucket"}, "s3api", "get-bucket-location"),
            "s3:GetObject": ({"bucket", "key", "versionId", "range"}, "s3api", "get-object"),
            "s3:ListObjectVersions": ({"bucket", "prefix", "maxKeys"}, "s3api", "list-object-versions"),
            "dynamodb:DescribeTable": ({"tableName"}, "dynamodb", "describe-table"),
            "neptune:DescribeDBClusters": ({"dbClusterIdentifier"}, "neptune", "describe-db-clusters"),
            "s3vectors:GetIndex": ({"vectorBucketName", "indexName"}, "s3vectors", "get-index"),
        }
        if key not in specs: return None
        expected, svc, op = specs[key]
        allowed_keys = (expected | {"Marker"}) if key in {"emr:ListSteps", "emr:ListInstanceFleets", "emr:ListInstances"} else (expected | {"NextToken"}) if key == "cloudwatch:GetMetricData" else (expected | {"nextToken"}) if key in ("logs:GetLogEvents", "ecs:ListTasks", "s3:ListObjectVersions") else expected
        if key == "s3:GetObject": allowed_keys = {"bucket", "key", "versionId"}
        if type(p) is not dict or set(p) not in (expected, allowed_keys): raise GateError("aws_recipe_parameters_mismatch")
        # Idempotent start operations use execution/message IDs from the request, never random retries.
        for name, value in p.items():
            if name in ("Marker", "NextToken", "nextToken"):
                if type(value) is not str or not value or len(value) > (4096 if key == "s3:ListObjectVersions" else 2048): raise GateError("aws_marker_invalid")
                continue
            if name in ("maxItems", "pageSize", "maxKeys") and key == "s3:ListObjectVersions":
                if type(value) is not int or not 1 <= value <= 1000: raise GateError("s3_version_listing_page_bound")
                continue
            if name in ("networkConfiguration", "overrides"):
                if type(value) is not dict or len(json.dumps(value, separators=(",", ":")).encode()) > 8192: raise GateError("private_operator_override_bound")
                continue
            if name == "enableECSManagedTags":
                if type(value) is not bool: raise GateError("private_operator_managed_tags_boolean_required")
                continue
            if name == "count":
                if type(value) is not int or value != 1: raise GateError("private_operator_count_must_be_one")
                continue
            if name in ("tasks", "tags"):
                if type(value) is not list or not value or (name == "tasks" and (len(value) != 1 or type(value[0]) is not str)) or (name == "tags" and len(value) > 10): raise GateError("private_operator_list_parameter_invalid")
                continue
            if name in ("steps", "metricDataQueries"):
                if not isinstance(value, list) or not value: raise GateError("aws_recipe_list_invalid")
            elif name in ("attributeNames",):
                if not isinstance(value, list) or not value or any(x not in ("All", "ApproximateNumberOfMessages", "ApproximateNumberOfMessagesNotVisible", "ApproximateNumberOfMessagesDelayed", "QueueArn", "FifoQueue", "RedrivePolicy") for x in value): raise GateError("aws_recipe_attributes_invalid")
            elif name in ("maxNumberOfMessages",):
                if type(value) is not int or not 1 <= value <= 10: raise GateError("aws_recipe_receive_limit")
            elif name == "limit" and key == "logs:GetLogEvents":
                if type(value) is not int or not 1 <= value <= 1000: raise GateError("aws_log_page_limit")
            elif name == "startFromHead" and key == "logs:GetLogEvents":
                if type(value) is not bool: raise GateError("aws_log_direction_invalid")
            elif name in ("visibilityTimeout", "waitTimeSeconds"):
                if type(value) is not int or not 0 <= value <= 20: raise GateError("aws_recipe_wait_invalid")
            elif name in ("startTime", "endTime"):
                if key == "logs:GetLogEvents":
                    if type(value) is not int or value < 0: raise GateError("aws_recipe_time_invalid")
                elif type(value) is not str or not value.endswith("Z"): raise GateError("aws_recipe_time_invalid")
            elif name == "scanBy":
                if value not in ("TimestampAscending", "TimestampDescending"): raise GateError("aws_recipe_scan_invalid")
            elif type(value) is not str or not value or len(value) > 262144: raise GateError("aws_recipe_string_invalid")
        if key == "emr:AddJobFlowSteps":
            # The AWS CLI `emr add-steps` model is not the EMR API model.
            # Translate only the closed HadoopJarStep shape used by the
            # approved recipes; never silently discard an API field.
            cli_steps = []
            for step in p["steps"]:
                if type(step) is not dict or set(step) != {"Name", "ActionOnFailure", "HadoopJarStep"}:
                    raise GateError("emr_add_step_shape_unsupported")
                hadoop = step["HadoopJarStep"]
                if type(hadoop) is not dict or not {"Jar", "Args"}.issubset(hadoop) or set(hadoop) - {"Jar", "Args", "MainClass", "Properties"}:
                    raise GateError("emr_hadoop_jar_step_shape_unsupported")
                if any(type(step[name]) is not str or not step[name] for name in ("Name", "ActionOnFailure")):
                    raise GateError("emr_add_step_string_invalid")
                if type(hadoop["Jar"]) is not str or not hadoop["Jar"]:
                    raise GateError("emr_hadoop_jar_invalid")
                if type(hadoop["Args"]) is not list or any(type(arg) is not str for arg in hadoop["Args"]):
                    raise GateError("emr_hadoop_args_invalid")
                converted = {"Type": "CUSTOM_JAR", "Name": step["Name"],
                    "ActionOnFailure": step["ActionOnFailure"], "Jar": hadoop["Jar"],
                    "Args": list(hadoop["Args"])}
                if "MainClass" in hadoop:
                    if type(hadoop["MainClass"]) is not str or not hadoop["MainClass"]:
                        raise GateError("emr_hadoop_main_class_invalid")
                    converted["MainClass"] = hadoop["MainClass"]
                if "Properties" in hadoop:
                    properties = hadoop["Properties"]
                    if type(properties) is not list:
                        raise GateError("emr_hadoop_properties_shape_unsupported")
                    # AWS API key/value Properties cannot be losslessly mapped
                    # to the CLI's scalar Properties grammar. Fail closed.
                    if properties:
                        raise GateError("emr_hadoop_properties_not_supported_by_cli_translation")
                cli_steps.append(converted)
            argv = ["aws", "emr", "add-steps", "--cluster-id", p["clusterId"],
                "--steps", json.dumps(cli_steps, separators=(",", ":")),
                "--no-cli-pager", "--no-paginate", "--cli-connect-timeout", "5",
                "--cli-read-timeout", "10", "--output", "json"]
            return argv
        if key in {"emr:ListInstanceFleets", "emr:ListInstances"}:
            # CLI paginators hide the service Marker argument. Pass only the
            # closed API input through JSON and disable automatic pagination.
            # The Session admits continuation only for a response-issued token.
            api_input = {"ClusterId": p["clusterId"]}
            if "Marker" in p: api_input["Marker"] = p["Marker"]
            return ["aws", svc, op, "--cli-input-json", json.dumps(api_input, separators=(",", ":")),
                    "--no-cli-pager", "--no-paginate", "--cli-connect-timeout", "5",
                    "--cli-read-timeout", "10", "--output", "json"]
        if key == "ecs:ListTasks":
            # ECS list-tasks has an API maxResults input, but the AWS CLI
            # paginator does not expose it as --max-results. Pass only this
            # closed API input through JSON and disable CLI auto-pagination.
            # Session admits nextToken only when this recipe issued it.
            api_input = {
                "cluster": p["cluster"],
                "serviceName": p["serviceName"],
                "maxResults": min(self.request["bounds"]["maxRows"], 100),
            }
            if "nextToken" in p:
                api_input["nextToken"] = p["nextToken"]
            return ["aws", svc, op, "--cli-input-json", json.dumps(api_input, separators=(",", ":")),
                    "--no-cli-pager", "--no-paginate", "--cli-connect-timeout", "5",
                    "--cli-read-timeout", "10", "--output", "json"]
        argv = ["aws", svc, op]
        names = {"clusterId":"--cluster-id", "cluster":"--cluster", "serviceName":"--service-name", "stepId":"--step-id", "stateMachineArn":"--state-machine-arn", "name":"--name", "input":"--input", "queueUrl":"--queue-url", "messageBody":"--message-body", "messageGroupId":"--message-group-id", "messageDeduplicationId":"--message-deduplication-id", "maxNumberOfMessages":"--max-number-of-messages", "visibilityTimeout":"--visibility-timeout", "waitTimeSeconds":"--wait-time-seconds", "bucket":"--bucket", "prefix":"--prefix", "maxItems":"--max-items", "pageSize":"--page-size", "maxKeys":"--max-keys", "key":"--key", "versionId":"--version-id", "range":"--range", "tableName":"--table-name", "dbClusterIdentifier":"--db-cluster-identifier", "startTime":"--start-time", "endTime":"--end-time", "scanBy":"--scan-by", "Marker":"--marker", "NextToken":"--next-token", "nextToken":"--next-token", "logGroupName":"--log-group-name", "logStreamName":"--log-stream-name", "limit":"--limit", "vectorBucketName":"--vector-bucket-name", "indexName":"--index-name", "taskDefinition":"--task-definition", "count":"--count", "launchType":"--launch-type", "platformVersion":"--platform-version", "clientToken":"--client-token", "startedBy":"--started-by", "enableECSManagedTags":"--enable-ecs-managed-tags", "task":"--task", "reason":"--reason"}
        for name, value in p.items():
            if name in ("steps", "metricDataQueries", "networkConfiguration", "overrides", "tags"):
                arg = {"steps":"--steps", "metricDataQueries":"--metric-data-queries", "networkConfiguration":"--network-configuration", "overrides":"--overrides", "tags":"--tags"}[name]
                argv += [arg, json.dumps(value, separators=(",", ":"))]
            elif name == "tasks": argv += ["--tasks", *value]
            elif name == "enableECSManagedTags": argv += ["--enable-ecs-managed-tags" if value else "--no-enable-ecs-managed-tags"]
            elif name == "attributeNames": argv += ["--attribute-names", *value]
            elif name == "startFromHead": argv += ["--start-from-head" if value else "--no-start-from-head"]
            elif name == "nextToken" and key == "s3:ListObjectVersions":
                try: markers=json.loads(base64.urlsafe_b64decode(value.encode()+b"="*((4-len(value)%4)%4)).decode())
                except Exception: raise GateError("s3_version_listing_cursor_invalid") from None
                if type(markers) is not dict or set(markers)!={"keyMarker","versionIdMarker"} or any(type(v) is not str or not v for v in markers.values()): raise GateError("s3_version_listing_cursor_invalid")
                argv += ["--key-marker", markers["keyMarker"], "--version-id-marker", markers["versionIdMarker"]]
            else: argv += [names[name], str(value)]
        argv += ["--no-cli-pager", "--no-paginate", "--cli-connect-timeout", "5", "--cli-read-timeout", "10", "--output", "json"]
        if key == "ecs:ListTasks": argv += ["--max-results", str(min(self.request["bounds"]["maxRows"], 100))]
        if key == "cloudwatch:GetMetricData": argv += ["--max-datapoints", str(min(self.request["bounds"]["maxRows"], 10000))]
        if key in {"s3:HeadBucket", "s3:GetBucketLocation", "s3:HeadObject", "s3:GetObject", "s3:ListObjectVersions"}:
            argv += ["--expected-bucket-owner", self.identity["account"]]
        if key == "s3:HeadObject": argv += ["--checksum-mode", "ENABLED"]
        return argv

    def bind(self, allowed, deadline):
        self._allowed, self._deadline = allowed, deadline

    def http(self, method, path, payload=None, *, idempotency_key=None):
        request = self.request
        if "https:query" not in self._allowed: raise GateError("http_operation_not_approved")
        base = request["http"]["origin"].rstrip("/")
        self.integration.validate_origin(base)
        allowed_paths = request["http"]["paths"]
        path_allowed = path in allowed_paths
        for pattern in allowed_paths:
            if pattern == "/v1/jobs/{jobId}" and path.startswith("/v1/jobs/") and re.fullmatch(r"job-[0-9a-f-]{36}", path.rsplit("/", 1)[-1]): path_allowed = True
            if pattern == "/v1/query-results/{queryId}" and path.startswith("/v1/query-results/") and re.fullmatch(r"query:[a-z][a-z0-9_-]{0,31}:[0-9a-f]{64}", path.rsplit("/", 1)[-1]): path_allowed = True
            if pattern == "/v1/queries/{queryId}/evidence" and re.fullmatch(r"/v1/queries/query:[a-z][a-z0-9_-]{0,31}:[0-9a-f]{64}/evidence", path): path_allowed = True
        if not path_allowed: raise GateError("http_path_not_approved")
        token = os.environ.get(request["smoke"]["tokenEnv"])
        if not token: raise GateError("smoke_token_environment_missing")
        headers = {"Authorization": "Bearer " + token, "Accept": "application/json", "Content-Type": "application/json"}
        if idempotency_key is not None:
            if type(idempotency_key) is not str or not re.fullmatch(re.escape(request["runId"]) + r":[A-Za-z0-9._:-]{1,100}", idempotency_key): raise GateError("idempotency_key_not_run_bound")
            headers["Idempotency-Key"] = idempotency_key
        parts = urlsplit(base)
        if parts.scheme != "https" or not parts.hostname or parts.username or parts.password or parts.query or parts.fragment:
            raise GateError("https_origin_invalid")
        remaining = min(float(self.request["bounds"]["timeoutSeconds"]), self._deadline - self.clock(), float(getattr(self.integration, "SMOKE_SECONDS", 90)))
        if remaining <= 0: raise GateError("http_deadline_exceeded")
        started = self.clock()
        url = base + path
        body = json.dumps(payload, separators=(",", ":")).encode() if payload is not None else None
        try:
            if "launch_private_operator" in request["actions"]:
                ca_pem = _read_materialized_service_metrics_ca(request["deployment"]["resources"], request["runId"])
                response = self.integration.supervised_transport(
                    method, url, headers, body, remaining, transport=_tls_transport_with_ca(self.integration, ca_pem)
                )
            else:
                response = self.integration.supervised_transport(method, url, headers, body, remaining)
        except BaseException as exc:
            if not isinstance(exc, Exception): raise
            raise GateError("bounded_https_request_failed_sanitized") from None
        if type(response.body) is not bytes or len(response.body) > self.request["bounds"]["maxBytes"]:
            raise GateError("http_response_exceeds_byte_budget")
        if self.clock() >= self._deadline: raise GateError("http_deadline_exceeded")
        return {"status": response.status, "body": response.body, "latencySeconds": self.clock() - started}

    def http_metrics(self, *, host, port, task_ip, expected_ips, token_env, max_bytes, timeout_seconds, deadline, ca_file=None, ca_sha256=None):
        """Run private, task-pinned HTTPS metrics fetch under a killable wall-clock cap."""
        if "https:metrics" not in self._allowed:
            raise GateError("bounded_metrics_transport_unavailable")
        token = os.environ.get(token_env)
        if not token or len(token) > 8192 or "\r" in token or "\n" in token:
            raise GateError("service_metrics_token_unavailable")
        approved_ca = None
        if ca_file is not None or ca_sha256 is not None:
            if type(ca_file) is not str or type(ca_sha256) is not str or not re.fullmatch(r"[0-9a-f]{64}", ca_sha256):
                raise GateError("service_metrics_ca_binding_invalid")
            ca_path = Path(ca_file)
            _reject_sensitive_path(ca_path); _reject_reparse_ancestors(ca_path, "service_metrics_ca")
            info = ca_path.lstat()
            if not stat.S_ISREG(info.st_mode) or info.st_size > 65536: raise GateError("service_metrics_ca_file_invalid")
            ca_bytes = ca_path.read_bytes()
            if hashlib.sha256(ca_bytes).hexdigest() != ca_sha256 or b"PRIVATE KEY" in ca_bytes or b"CERTIFICATE" not in ca_bytes:
                raise GateError("service_metrics_ca_file_not_public_pinned")
            approved_ca = base64.b64encode(ca_bytes).decode("ascii")
        remaining = min(float(timeout_seconds), float(deadline) - self.clock())
        if remaining <= 0: raise GateError("service_metrics_deadline_exceeded")
        worker = Path(__file__).with_name("metrics_http_worker.py")
        _reject_reparse_ancestors(worker, "metrics_worker")
        child_env = {key: value for key, value in os.environ.items() if key in ("PATH", "SYSTEMROOT", "WINDIR", "TEMP", "TMP")}
        child_env["SCHOLARCHAIN_METRICS_BEARER"] = token
        payload = {"host": host, "port": port, "taskIp": task_ip, "expectedIps": expected_ips,
                   "maxBytes": max_bytes, "timeoutSeconds": remaining, "caPemBase64": approved_ca,
                   "caSha256": ca_sha256 if approved_ca is not None else None}
        try:
            result = subprocess.run([sys.executable, str(worker)], input=json.dumps(payload, separators=(",", ":")).encode(),
                stdout=subprocess.PIPE, stderr=subprocess.PIPE, timeout=remaining, env=child_env, check=False, shell=False)
        except subprocess.TimeoutExpired:
            raise GateError("service_metrics_absolute_deadline_exceeded") from None
        if result.returncode != 0 or len(result.stdout) > max_bytes * 2 + 65536:
            raise GateError("service_metrics_transport_failed_sanitized")
        try:
            envelope = json.loads(result.stdout.decode("utf-8"))
            body = base64.b64decode(envelope["bodyBase64"], validate=True)
        except Exception:
            raise GateError("service_metrics_transport_response_invalid") from None
        if len(body) > max_bytes or self.clock() >= deadline:
            raise GateError("service_metrics_response_budget_exceeded")
        if token.encode("utf-8") in body:
            raise GateError("service_metrics_credential_reflected")
        return {"status": envelope["status"], "body": body, "bodySha256": hashlib.sha256(body).hexdigest(),
                "latencySeconds": envelope["latencySeconds"]}


class Session:
    def __init__(self, request, approval, output, adapter, deadline, allowed, clock, wall_clock):
        self.request, self.approval, self.output, self.adapter = request, approval, Path(output), adapter
        self.executionDesignation = "LIVE_OPERATION" if type(adapter) is RealAdapter else "OFFLINE_MOCKED_LIVE_PATH"
        self.budget = type("Budget", (), {})(); self.budget.deadline = deadline
        self.allowed, self.clock, self.wall_clock = allowed, clock, wall_clock
        self.calls = 0; self.pages = 0; self.bytes = 0; self.receipts = []; self.closed = False
        self.recipe_counts = {}; self.recipe_pages = {}; self.issued_tokens = {}; self._response_controls = {}; self.derived_ids = {}; self._completed_steps = set(); self._submitted_steps = {}; self._counter_heads = {}; self._counter_steps = {}; self._spark_artifacts = {}; self._artifact_bindings = {}; self._phase6_summary_evidence = {}; self._verified_bucket_regions = {}; self._queue_attributes = {}; self.export_verified = False; self._close_result = None; self._private_operator_task_arn = None
        self._lock = threading.RLock()
        self._completed_step_captures = {}
        self._phase15_ab_host_admitted = False
        self._identity_result = None; self._observed_emr_cluster_ids = set()
        self._identity_attempted = False; self.external_calls_started = False; self.primary_error_type = None
        self._deployment_result = None; self._verifying_deployment = False; self._semantic_ingestion_capability = None; self._metrics_role_configs = {}
        self._native_batch_roots = {}; self._native_batch_versions = {}; self._native_batch_call = None
        self._write_local("cost-inputs.json", {"schema": "scholarchain.cost-inputs.v1", "runId": self.request["runId"], "ledgerSha256": self.request["cost"]["ledgerSha256"], "cutoffUtc": self.request["cost"]["cutoffUtc"], "grossCeilingCents": self.request["cost"]["grossCeilingCents"], "reconciledGrossCents": self.request["cost"]["reconciledGrossCents"], "residualReserveCents": self.request["cost"]["residualReserveCents"], "maximumRunCents": self.request["cost"]["maximumRunCents"], "verifiedBalanceClaim": False})
        if hasattr(adapter, "bind"): adapter.bind(allowed, deadline)

    def _write_local(self, name, value):
        path = self.output / name
        raw = value if type(value) is bytes else json.dumps(value, sort_keys=True, separators=(",", ":")).encode() + b"\n"
        fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, "O_NOFOLLOW", 0), 0o600)
        with os.fdopen(fd, "wb") as stream: stream.write(raw); stream.flush(); os.fsync(stream.fileno())
        if path.read_bytes() != raw: raise GateError("local_evidence_readback_mismatch")
        return raw

    def _charge(self, byte_count=0):
        with self._lock:
            b = self.request["bounds"]
            if self.closed or self.clock() >= self.budget.deadline or self.calls >= b["maxCalls"] or self.bytes + byte_count > b["maxBytes"]: raise GateError("operation_budget_exceeded")
            self.calls += 1; self.bytes += byte_count

    def _verify_s3_bucket_region(self, bucket: str, action: str):
        if self._verified_bucket_regions.get(bucket) == self.request["identity"]["region"]: return
        indexes = [i for i, recipe in enumerate(self.request["recipes"]) if recipe["action"] == action and recipe["service"] == "s3" and recipe["operation"] == "GetBucketLocation" and recipe["parameters"] == {"bucket": bucket}]
        if not indexes: raise GateError("s3_bucket_region_recipe_missing")
        self.aws("s3", "GetBucketLocation", {"bucket": bucket}, recipe_index=indexes[0])
        if self._verified_bucket_regions.get(bucket) != self.request["identity"]["region"]: raise GateError("s3_bucket_region_not_verified")

    def _validate_counter_head(self, parameters: dict, result: dict):
        if result.get("VersionId") in (None, "null", "") or type(result.get("ContentLength")) is not int or not 1 <= result["ContentLength"] <= self.request["bounds"]["maxBytes"]:
            raise GateError("hadoop_counter_head_version_or_size_missing")
        checksum = result.get("ChecksumSHA256")
        if checksum is not None and (type(checksum) is not str or not re.fullmatch(r"[A-Za-z0-9+/]{43}=", checksum)):
            raise GateError("hadoop_counter_head_checksum_invalid")
        metadata = result.get("Metadata", {})
        if type(metadata) is not dict: raise GateError("hadoop_counter_head_metadata_invalid")
        self._counter_heads[(parameters["bucket"], parameters["key"])] = result

    def _validate_s3_object_integrity(self, parameters: dict, result: dict) -> dict:
        head = self._counter_heads.get((parameters["bucket"], parameters["key"]))
        expected_range = f"bytes 0-{head['ContentLength'] - 1}/{head['ContentLength']}" if head else None
        if not head or result.get("VersionId") != head.get("VersionId") or result.get("CounterObjectBytes") != head.get("ContentLength") or result.get("ContentRange") not in (None, expected_range):
            raise GateError("native_object_version_size_or_range_mismatch")
        digest = result.get("CounterObjectSha256")
        if type(digest) is not str or not re.fullmatch(r"[0-9a-f]{64}", digest): raise GateError("native_object_sha256_missing")
        checksum = head.get("ChecksumSHA256")
        if checksum is not None and base64.b64encode(bytes.fromhex(digest)).decode("ascii") != checksum: raise GateError("native_object_checksum_mismatch")
        return head

    def _validate_spark_manifest(self, context: dict, result: dict):
        head = self._validate_s3_object_integrity({"bucket": context["bucket"], "key": context["key"]}, result)
        report, resources = result.get("CounterReport"), self.request["deployment"]["resources"]
        if type(report) is not dict or report.get("schema") != "scholarchain.spark-native-execution.v1": raise GateError("spark_native_manifest_schema_invalid")
        binding = self._artifact_bindings.get((context["bucket"], context["key"]), {})
        expected = binding.get("expected")
        if expected is None:
            expected = {"sourceCommit": resources["applicationSourceRevision"], "candidateSha256": resources["applicationCandidateContentSha256"],
                "inputManifestSha256": self.request["dataset"]["manifestSha256"], "configSha256": resources["sparkConfigSha256"],
                "executionId": resources["sparkExecutionId"], "runId": resources["applicationRunId"]}
        binding = report.get("binding")
        if type(binding) is not dict or any(binding.get(k) != v for k, v in expected.items()): raise GateError("spark_native_binding_mismatch")
        if report.get("runId") != expected["runId"] or report.get("configSha256") != expected["configSha256"] or report.get("inputManifestSha256") != expected["inputManifestSha256"] or report.get("state") != "SUCCEEDED": raise GateError("spark_native_manifest_run_config_or_state_mismatch")
        expected_root = context.get("expectedOutputUri")
        if expected_root:
            relations = report.get("relations")
            if type(relations) is not list or not relations or any(type(item) is not dict or type(item.get("location")) is not str or not item["location"].startswith(expected_root.rstrip("/") + "/") for item in relations):
                raise GateError("spark_native_output_root_mismatch")
        app_id = report.get("applicationId")
        if type(app_id) is not str or not re.fullmatch(r"application_[0-9]+_[0-9]{4,}", app_id): raise GateError("spark_application_id_invalid")
        context["applicationId"] = app_id
        context["nativeManifestSha256"] = result["CounterObjectSha256"]
        context["nativeManifestVersionId"] = head["VersionId"]

    def _validate_spark_derivation_receipt(self, context: dict, result: dict):
        head = self._validate_s3_object_integrity({"bucket": context["bucket"], "key": context["key"]}, result)
        raw = result.get("_ephemeralBytes")
        if type(raw) is not bytes: raise GateError("phase6_derivation_receipt_bytes_missing")
        try: raw_text = raw.decode("utf-8")
        except UnicodeDecodeError: raise GateError("phase6_derivation_receipt_utf8_invalid") from None
        resources = self.request["deployment"]["resources"]
        rows = self.request.get("experiment", {}).get("plan", {}).get("jobRuns", [])
        validated = _phase6_validate_host_documents(resources, rows, self.request, self.approval, self.clock())
        row = rows[context["jobRunIndex"]]
        per_run = validated[row["runId"]]
        template_pair = {"config": per_run["rawConfigTemplate"], "executionBinding": per_run["rawBindingTemplate"]}
        receipt = _phase6_validate_derivation_receipt(raw_text, per_run["request"], template_pair,
            context.get("verifiedPhase4"))
        if result.get("CounterObjectSha256") != hashlib.sha256(raw).hexdigest() or result.get("CounterObjectBytes") != len(raw):
            raise GateError("phase6_derivation_receipt_integrity_mismatch")
        context["receipt"] = receipt
        context["actualConfigSha256"] = receipt["actualConfig"]["sha256"]
        context["receiptVersionId"] = head["VersionId"]
        context["receiptRawUtf8"] = raw_text
        context["receiptSha256"] = hashlib.sha256(raw).hexdigest()
        context["receiptBytes"] = len(raw)

    def _validate_phase6_evidence_manifest_response(self, context: dict, result: dict):
        head = self._validate_s3_object_integrity({"bucket": context["bucket"], "key": context["key"]}, result)
        raw = result.get("_ephemeralBytes")
        if type(raw) is not bytes or result.get("CounterObjectBytes") != len(raw) or result.get("CounterObjectSha256") != hashlib.sha256(raw).hexdigest():
            raise GateError("phase6_evidence_manifest_integrity_mismatch")
        checked = _phase6_validate_evidence_manifest(raw, context["request"], context["row"])
        summary_key = context["request"]["export"]["destinationPrefix"] + "/phase4-summary/run=" + context["row"]["runId"] + "/snapshot=" + context["row"]["snapshotId"] + "/summary.json"
        observed_summary = self._phase6_summary_evidence.get((context["bucket"], summary_key))
        _phase6_validate_summary_manifest_binding(checked, context["request"], context["row"],
            context["bucket"], observed_summary | {"key": summary_key, "bucket": context["bucket"]} if type(observed_summary) is dict else observed_summary)
        context["manifest"] = checked
        context["versionId"] = head["VersionId"]

    def _validate_phase6_exported_object(self, context: dict, result: dict):
        head = self._validate_s3_object_integrity({"bucket": context["bucket"], "key": context["key"]}, result)
        item = context["item"]
        if head.get("VersionId") != item["versionId"]:
            raise GateError("phase6_exported_object_version_mismatch")
        raw = result.get("_ephemeralBytes")
        digest = _phase6_validate_exported_phase4_body(context["phase4Kind"], raw, item, context["request"])
        context["sha256"] = digest

    def _validate_native_object(self, parameters: dict, result: dict):
        self._validate_s3_object_integrity(parameters, result)
        if type(result.get("_ephemeralBytes")) is not bytes: raise GateError("spark_event_log_bytes_missing")

    def _validate_counter_object(self, parameters: dict, result: dict):
        head = self._counter_heads[(parameters["bucket"], parameters["key"])]
        report = result.get("CounterReport")
        expected_content_range = f"bytes 0-{head['ContentLength'] - 1}/{head['ContentLength']}"
        if type(report) is not dict or result.get("VersionId") != head.get("VersionId") or result.get("CounterObjectBytes") != head.get("ContentLength") or result.get("ContentRange") not in (None, expected_content_range):
            raise GateError("hadoop_counter_object_version_or_size_mismatch")
        expected_output = self._artifact_bindings.get((parameters["bucket"], parameters["key"]), {}).get("expectedOutput")
        if expected_output and report.get("output") != expected_output: raise GateError("hadoop_native_output_root_mismatch")
        digest = result.get("CounterObjectSha256")
        if head.get("ChecksumSHA256") is not None and base64.b64encode(bytes.fromhex(digest)).decode("ascii") != head["ChecksumSHA256"]:
            raise GateError("hadoop_counter_object_checksum_mismatch")
        resources = self.request["deployment"]["resources"]
        binding = self._artifact_bindings.get((parameters["bucket"], parameters["key"]), {})
        expected = binding.get("expected", {"sourceCommit": resources.get("applicationSourceRevision"),
                    "candidateSha256": resources.get("applicationCandidateContentSha256"),
                    "inputManifestSha256": self.request["dataset"]["manifestSha256"],
                    "configSha256": resources.get("hadoopConfigSha256"),
                    "executionId": resources.get("hadoopExecutionId"),
                    "runId": resources.get("applicationRunId")})
        if any(type(v) is not str or not v for v in expected.values()): raise GateError("hadoop_counter_expected_binding_missing")
        report_run = expected["runId"]
        source = expected["sourceCommit"]
        jobs = report.get("jobs") if type(report.get("jobs")) is list else []
        if len(jobs) != len(PHASE4_JOB_NAMES): raise GateError("hadoop_counter_job_matrix_invalid")
        step_id = self._counter_steps.get((parameters["bucket"], parameters["key"], ""), "")
        for job in jobs:
            normalize_hadoop_counters(report, run_id=report_run, job_id=job.get("jobId") if type(job) is dict else None,
                step_id=step_id,
                source_revision=source, expected_native_binding=expected)
        if PHASE6_HOST_REQUEST_MAP_KEY in resources or PHASE6_TEMPLATE_DOCUMENT_MAP_KEY in resources:
            index = binding.get("jobRunIndex")
            row = self._job_run(index)
            if parameters["key"] != row.get("hadoopOutputPrefix", "").rstrip("/") + "/summary.json":
                raise GateError("phase6_phase4_summary_key_mismatch")
            validated = _phase6_validate_host_documents(resources, self.request["experiment"]["plan"]["jobRuns"],
                self.request, self.approval, self.clock())
            request_doc = validated[row["runId"]]["request"]
            raw = result.get("_ephemeralBytes")
            actual_digest = _phase6_validate_exported_phase4_body("summary", raw,
                {"bytes": result["CounterObjectBytes"], "sha256": digest}, request_doc)
            if actual_digest != digest:
                raise GateError("phase6_phase4_summary_digest_mismatch")
            self._phase6_summary_evidence[(parameters["bucket"], parameters["key"])] = {
                "versionId": result["VersionId"], "bytes": result["CounterObjectBytes"], "sha256": digest}

    def _job_run(self, index):
        experiment = self.request.get("experiment")
        plan = experiment.get("plan") if type(experiment) is dict else None
        rows = plan.get("jobRuns") if type(plan) is dict else None
        if type(rows) is not list or len(rows) not in (1, 3) or type(index) is not int or not 0 <= index < len(rows):
            raise GateError("approved_one_or_three_job_run_matrix_required")
        row = rows[index]
        if type(row) is not dict: raise GateError("job_run_binding_invalid")
        return row

    def native_batch_adapter(self, *, job_run_index, hadoop_step_id, spark_step_id,
                             run_id, execution_id, source_commit, candidate_sha256, roots, bounds,
                             derived_inputs=None):
        """Bind native archive reads to this request's completed A/B step pair."""
        row = self._job_run(job_run_index)
        plan = self.request["experiment"]["plan"]
        specs = plan.get("nativeBatches")
        if (type(specs) is not list or len(specs) != len(plan["jobRuns"]) or
                len(specs) not in (1, 3) or type(specs[job_run_index]) is not dict or
                specs[job_run_index].get("roots") != roots):
            raise GateError("native_batch_roots_not_request_bound")
        expected = {"runId": row.get("runId"), "executionId": row.get("executionId"),
                    "sourceCommit": row.get("sourceCommit"), "candidateSha256": row.get("candidateSha256")}
        supplied = {"runId": run_id, "executionId": execution_id, "sourceCommit": source_commit,
                    "candidateSha256": candidate_sha256}
        if supplied != expected or type(bounds) is not dict or bounds != specs[job_run_index].get("bounds"):
            raise GateError("native_batch_identity_not_job_row_bound")
        resources = self.request["deployment"]["resources"]
        template_mode = (PHASE6_HOST_REQUEST_MAP_KEY in resources or PHASE6_TEMPLATE_DOCUMENT_MAP_KEY in resources)
        verified_derived_inputs = None
        if template_mode:
            if type(derived_inputs) is not dict:
                raise GateError("phase6_native_archive_derived_inputs_required")
            export_prefix = row.get("sparkOutputPrefix", "").rsplit("/output", 1)[0]
            derivation_key = export_prefix + "/input/phase6-derivation.json"
            context = self._spark_artifacts.get((row.get("outputBucket"), derivation_key))
            if (type(context) is not dict or context.get("kind") != "spark_derivation_receipt" or
                    context.get("jobRunIndex") != job_run_index or context.get("stepId") != spark_step_id):
                raise GateError("phase6_native_archive_derivation_not_from_selected_spark_step")
            verified_derived_inputs = _phase6_pack_validated_derived_inputs(context, row["outputBucket"], derivation_key)
            if derived_inputs != verified_derived_inputs:
                raise GateError("phase6_native_archive_derived_inputs_not_session_verified")
        elif derived_inputs is not None:
            raise GateError("phase6_native_archive_derived_inputs_unexpected")
        if (type(bounds.get("maxObjects")) is not int or bounds["maxObjects"] > self.request["bounds"]["maxCalls"] or
                bounds.get("maxBytes", self.request["bounds"]["maxBytes"] + 1) > self.request["bounds"]["maxBytes"] or
                bounds.get("maxPages", self.request["bounds"]["maxPages"] + 1) > self.request["bounds"]["maxPages"]):
            raise GateError("native_batch_total_budget_exceeds_session")
        if (set(bounds) != {"maxObjects", "maxBytes", "maxPages", "maxSeconds", "pageSize"} or
                any(type(bounds[k]) is not int or bounds[k] <= 0 for k in bounds) or
                bounds["maxObjects"] > 50_000 or bounds["maxBytes"] > 2_147_483_648 or
                bounds["maxPages"] > 2_000 or bounds["maxSeconds"] > 1_800 or
                bounds["pageSize"] > 1_000 or bounds["pageSize"] * bounds["maxPages"] < bounds["maxObjects"]):
            raise GateError("native_batch_total_bounds_invalid")
        resources = self.request["deployment"]["resources"]
        cluster = resources.get("emrClusterId")
        for field, step_id in (("hadoopSubmitRecipeIndex", hadoop_step_id), ("sparkSubmitRecipeIndex", spark_step_id)):
            binding = self._submitted_steps.get((cluster, step_id))
            if binding is None or binding[1] != job_run_index:
                raise GateError("native_batch_step_not_exact_submitted_row")
            if step_id not in self.derived_ids.get(("emr:AddJobFlowSteps", cluster), set()) or (cluster, step_id) not in self._completed_steps:
                raise GateError("native_batch_step_not_completed_in_session")
            if binding[0] != row.get(field):
                raise GateError("native_batch_step_submit_recipe_mismatch")
        registered = {}; roles = set(); recipe_indexes = set(); sums = {"maxObjects": 0, "maxBytes": 0, "maxPages": 0}
        root_fields = {"rootId", "bucket", "prefix", "pathPrefix", "maxObjects", "maxBytes", "maxPages",
                       "pageSize", "maxSeconds", "listRecipeIndex", "getRecipeIndex"}
        if type(roots) is not list or not 4 <= len(roots) <= 8:
            raise GateError("native_batch_root_set_invalid")
        for root in roots:
            rid = root.get("rootId") if type(root) is dict else None
            list_index = root.get("listRecipeIndex") if type(root) is dict else None
            get_index = root.get("getRecipeIndex") if type(root) is dict else None
            if (type(root) is not dict or set(root) != root_fields or
                    type(rid) is not str or not re.fullmatch(r"[a-z][a-z0-9-]{0,31}", rid) or
                    type(root.get("bucket")) is not str or not re.fullmatch(r"[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]", root["bucket"]) or
                    type(root.get("prefix")) is not str or not root["prefix"].endswith("/") or ".." in root["prefix"].split("/") or "\\" in root["prefix"] or
                    root.get("pathPrefix") not in {"source", "hadoop", "spark", "steps"} or root["pathPrefix"] in roles or
                    any(type(root.get(k)) is not int or root[k] <= 0 for k in ("maxObjects", "maxBytes", "maxPages", "pageSize", "maxSeconds")) or
                    root["maxObjects"] > bounds["maxObjects"] or root["maxBytes"] > bounds["maxBytes"] or
                    root["maxPages"] > bounds["maxPages"] or root["pageSize"] > bounds["pageSize"] or
                    root["maxSeconds"] > bounds["maxSeconds"] or root["pageSize"] * root["maxPages"] < root["maxObjects"] or
                    type(list_index) is not int or type(get_index) is not int or
                    not 0 <= list_index < len(self.request["recipes"]) or
                    not 0 <= get_index < len(self.request["recipes"]) or rid in registered or
                    list_index == get_index or list_index in recipe_indexes or get_index in recipe_indexes):
                raise GateError("native_batch_recipe_binding_invalid")
            roles.add(root["pathPrefix"]); recipe_indexes.update((list_index, get_index))
            for cap in sums: sums[cap] += root[cap]
            list_recipe, get_recipe = self.request["recipes"][list_index], self.request["recipes"][get_index]
            if ((list_recipe["action"], list_recipe["service"], list_recipe["operation"]) != ("collect_emr", "s3", "ListObjectVersions") or
                (get_recipe["action"], get_recipe["service"], get_recipe["operation"]) != ("collect_emr", "s3", "GetObject") or
                list_recipe["parameters"] != {"bucket": root["bucket"], "prefix": root["prefix"], "maxKeys": root["pageSize"]} or
                get_recipe["parameters"] != {"bucket": root["bucket"], "key": "$nativeBatch:" + rid} or
                not list_recipe["allowPageToken"] or list_recipe["maxCalls"] < root["maxPages"] or
                list_recipe["maxPages"] < root["maxPages"] or get_recipe["maxCalls"] < root["maxObjects"]):
                raise GateError("native_batch_recipe_scope_or_budget_mismatch")
            if (root["pageSize"] > self.request["bounds"]["maxRows"] or
                    root["maxPages"] > self.request["bounds"]["maxPages"] or
                    root["maxBytes"] > self.request["bounds"]["maxBytes"]):
                raise GateError("native_batch_root_budget_exceeds_session")
            registered[rid] = {"root": dict(root), "listIndex": list_index, "getIndex": get_index}
        if roles != {"source", "hadoop", "spark", "steps"} or any(sums[k] > bounds[k] for k in sums):
            raise GateError("native_batch_root_role_or_total_budget_invalid")
        self._native_batch_roots = registered
        self._native_batch_versions = {}
        return _NativeBatchSessionAdapter(self, registered, job_run_index=job_run_index,
            hadoop_step_id=hadoop_step_id,
            spark_step_id=spark_step_id, derived_inputs=verified_derived_inputs)

    def _materialize_verified_step_documents(self, native_root, *, job_run_index, hadoop_step_id, spark_step_id):
        row = self._job_run(job_run_index)
        cluster = self.request["deployment"]["resources"].get("emrClusterId")
        if (type(hadoop_step_id) is not str or type(spark_step_id) is not str or
                not hadoop_step_id or not spark_step_id or hadoop_step_id == spark_step_id):
            raise GateError("native_completed_step_pair_invalid")
        root = Path(native_root)
        _reject_sensitive_path(root)
        _reject_reparse_ancestors(root, "native_completed_step_root")
        if not root.is_absolute() or root.is_symlink() or not root.is_dir():
            raise GateError("native_completed_step_root_invalid")
        try:
            root.resolve(strict=True).relative_to(self.output.resolve(strict=True))
        except (ValueError, OSError):
            raise GateError("native_completed_step_root_not_session_owned") from None
        prepared = []
        for stage, field, step_id in (("hadoop", "hadoopSubmitRecipeIndex", hadoop_step_id),
                                      ("spark", "sparkSubmitRecipeIndex", spark_step_id)):
            key = (cluster, step_id)
            with self._lock:
                if (self._submitted_steps.get(key) != (row.get(field), job_run_index) or
                        step_id not in self.derived_ids.get(("emr:AddJobFlowSteps", cluster), set()) or
                        key not in self._completed_steps):
                    raise GateError("native_completed_step_not_this_submitted_row")
                cached = copy.deepcopy(self._completed_step_captures.get(key))
            if type(cached) is not dict or cached.get("parameters") != {"clusterId": cluster, "stepId": step_id}:
                raise GateError("native_completed_step_capture_missing")
            index = cached.get("recipeIndex")
            recipes = self.request["recipes"]
            if type(index) is not int or not 0 <= index < len(recipes):
                raise GateError("native_completed_step_capture_recipe_invalid")
            recipe = recipes[index]
            if (recipe.get("action"), recipe.get("service"), recipe.get("operation")) != ("collect_emr", "emr", "DescribeStep") or recipe.get("parameters", {}).get("clusterId") != cluster:
                raise GateError("native_completed_step_capture_recipe_invalid")
            evidence = cached.get("evidence")
            if type(evidence) is not dict or any(type(evidence.get(k)) is not str or not evidence[k] for k in ("stdout", "sha256", "result", "receiptSha256", "originalSha256")):
                raise GateError("native_completed_step_capture_reference_invalid")
            source_path, receipt_path = Path(evidence["stdout"]), Path(evidence["result"])
            capture_root = self.output.resolve(strict=True) / "aws-raw"
            for path in (source_path, receipt_path):
                _reject_reparse_ancestors(path, "native_completed_step_capture")
                if not path.is_absolute() or path.is_symlink() or not path.is_file():
                    raise GateError("native_completed_step_capture_path_invalid")
                try: path.resolve(strict=True).relative_to(capture_root)
                except (ValueError, OSError): raise GateError("native_completed_step_capture_not_session_owned") from None
            document, raw = _json_file(source_path)
            receipt, receipt_raw = _json_file(receipt_path)
            digest = hashlib.sha256(raw).hexdigest()
            if (digest != evidence["sha256"] or hashlib.sha256(receipt_raw).hexdigest() != evidence["receiptSha256"] or
                    receipt.get("originalResponseSha256") != evidence["originalSha256"] or
                    receipt.get("schema") != "scholarchain.aws-capture-receipt.v1" or
                    receipt.get("operation") != "emr:DescribeStep" or receipt.get("status") != "PASS" or
                    receipt.get("errorType") is not None or receipt.get("redactedResponseSha256") != digest or
                    type(document.get("Step")) is not dict or document["Step"] != cached.get("step") or
                    document["Step"].get("Id") != step_id or document["Step"].get("Status", {}).get("State") != "COMPLETED"):
                raise GateError("native_completed_step_capture_binding_mismatch")
            self._validate_response_identity(document)
            self._validate_response_scope("emr:DescribeStep", cached["parameters"], document)
            destination = root / "steps" / (stage + ".json")
            if destination.exists() or destination.is_symlink():
                raise GateError("native_completed_step_document_collision")
            _reject_reparse_ancestors(destination.parent, "native_completed_step_destination")
            prepared.append((stage, destination, raw, {"stepId": step_id, "path": "steps/" + stage + ".json",
                "bytes": len(raw), "sha256": digest, "captureReceiptPath": str(receipt_path),
                "captureReceiptSha256": hashlib.sha256(receipt_raw).hexdigest(),
                "sourceResponsePath": str(source_path), "sourceResponseSha256": digest}))
        # Validate both immutable records before creating either output file.
        step_dir = root / "steps"
        step_dir.mkdir(mode=0o700, exist_ok=True)
        if step_dir.is_symlink() or not step_dir.is_dir():
            raise GateError("native_completed_step_directory_invalid")
        result = {}
        for stage, destination, raw, item in prepared:
            fd = os.open(destination, os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, "O_NOFOLLOW", 0), 0o600)
            with os.fdopen(fd, "wb") as stream: stream.write(raw); stream.flush(); os.fsync(stream.fileno())
            if destination.read_bytes() != raw:
                raise GateError("native_completed_step_document_readback_mismatch")
            result[stage] = item
        return {"schema": "scholarchain.session-completed-step-documents.v1", "clusterId": cluster,
            "runId": row["runId"], "jobRunIndex": job_run_index, "stepDocuments": result}

    def _materialize_validated_derived_inputs(self, native_root, *, job_run_index, spark_step_id,
            derived_inputs, expected_receipt_object, expected_receipt_sha256):
        row = self._job_run(job_run_index)
        export_prefix = row.get("sparkOutputPrefix", "").rsplit("/output", 1)[0]
        derivation_key = export_prefix + "/input/phase6-derivation.json"
        context = self._spark_artifacts.get((row.get("outputBucket"), derivation_key))
        if (type(context) is not dict or context.get("kind") != "spark_derivation_receipt" or
                context.get("jobRunIndex") != job_run_index or context.get("stepId") != spark_step_id):
            raise GateError("phase6_native_archive_derivation_not_from_selected_spark_step")
        expected_derived = _phase6_pack_validated_derived_inputs(context, row["outputBucket"], derivation_key)
        if derived_inputs != expected_derived:
            raise GateError("phase6_native_archive_derived_inputs_not_session_verified")
        receipt_object = expected_derived["receiptObject"]
        receipt_sha = expected_derived["receiptObject"]["sha256"]
        if expected_receipt_object != receipt_object or expected_receipt_sha256 != receipt_sha:
            raise GateError("phase6_native_archive_receipt_expectation_mismatch")
        receipt = context.get("receipt")
        if type(receipt) is not dict:
            raise GateError("phase6_native_archive_receipt_context_missing")
        rows = self.request["experiment"]["plan"]["jobRuns"]
        validated = _phase6_validate_host_documents(self.request["deployment"]["resources"], rows,
            self.request, self.approval, self.clock())
        templates = validated[row["runId"]]
        actual_config = receipt.get("actualConfig")
        actual_binding = receipt.get("actualExecutionBinding")
        selected_pair = receipt.get("selectedPair")
        if (type(actual_config) is not dict or type(actual_binding) is not dict or type(selected_pair) is not dict or
                type(actual_config.get("rawUtf8")) is not str or type(actual_binding.get("rawUtf8")) is not str):
            raise GateError("phase6_native_archive_receipt_content_invalid")
        lineage_payloads = {
            "phase6-derivation.json": context["receiptRawUtf8"].encode("utf-8"),
            "template-config.json": templates["rawConfigTemplate"].encode("utf-8"),
            "template-execution-binding.json": templates["rawBindingTemplate"].encode("utf-8"),
            "actual-execution-binding.json": actual_binding["rawUtf8"].encode("utf-8"),
            "selected-pair.json": (json.dumps(selected_pair, sort_keys=True, separators=(",", ":"), ensure_ascii=True) + "\n").encode("utf-8"),
        }
        if sum(len(value) for value in lineage_payloads.values()) > 2 * 1024 * 1024 or any(len(value) > 1024 * 1024 for value in lineage_payloads.values()):
            raise GateError("phase6_native_archive_lineage_payload_bound")
        root = Path(native_root)
        _reject_sensitive_path(root)
        _reject_reparse_ancestors(root, "phase6_native_root")
        try:
            root.mkdir(parents=True, exist_ok=True)
            if not stat.S_ISDIR(root.lstat().st_mode):
                raise ValueError("native root is not a directory")
            lineage = root / "lineage"
            lineage.mkdir(mode=0o700, exist_ok=False)
        except Exception:
            raise GateError("phase6_native_archive_lineage_directory_unavailable") from None
        lineage_hashes = {}
        for name, payload in sorted(lineage_payloads.items()):
            target = lineage / name
            try:
                fd = os.open(target, os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, "O_NOFOLLOW", 0), 0o600)
                with os.fdopen(fd, "wb") as stream:
                    stream.write(payload); stream.flush(); os.fsync(stream.fileno())
                if target.is_symlink() or target.read_bytes() != payload:
                    raise ValueError("lineage readback mismatch")
            except Exception:
                raise GateError("phase6_native_archive_lineage_write_failed") from None
            lineage_hashes["lineage/" + name] = {"sha256": hashlib.sha256(payload).hexdigest(), "bytes": len(payload)}
        actual_config_raw = actual_config["rawUtf8"].encode("utf-8")
        actual_binding_raw = actual_binding["rawUtf8"].encode("utf-8")
        return {"receiptObject": receipt_object, "receiptSha256": receipt_sha,
            "actualConfig": {"rawUtf8": actual_config["rawUtf8"], "sha256": hashlib.sha256(actual_config_raw).hexdigest(), "bytes": len(actual_config_raw)},
            "actualExecutionBinding": {"rawUtf8": actual_binding["rawUtf8"], "sha256": hashlib.sha256(actual_binding_raw).hexdigest(), "bytes": len(actual_binding_raw)},
            "lineageFiles": lineage_hashes}

    def _native_batch_page(self, root, key_marker, version_id_marker, max_keys):
        binding = self._native_batch_root(root, "list")
        if max_keys != root["pageSize"]:
            raise GateError("native_batch_page_size_not_root_bound")
        params = dict(self.request["recipes"][binding["listIndex"]]["parameters"])
        if key_marker is not None or version_id_marker is not None:
            if type(key_marker) is not str or not key_marker or type(version_id_marker) is not str or not version_id_marker:
                raise GateError("native_batch_listing_marker_invalid")
            raw = json.dumps({"keyMarker": key_marker, "versionIdMarker": version_id_marker}, sort_keys=True, separators=(",", ":")).encode()
            params["nextToken"] = base64.urlsafe_b64encode(raw).decode().rstrip("=")
        self._native_batch_call = ("list", root["rootId"], binding["listIndex"])
        try:
            self._verify_s3_bucket_region(root["bucket"], "collect_emr")
            response = self.aws("s3", "ListObjectVersions", params, recipe_index=binding["listIndex"])
        finally:
            self._native_batch_call = None
        versions = response.get("Versions", [])
        markers = response.get("DeleteMarkers", [])
        if type(versions) is not list or type(markers) is not list:
            raise GateError("native_batch_listing_rows_invalid")
        for row in versions:
            if (type(row) is not dict or type(row.get("Key")) is not str or not row["Key"].startswith(root["prefix"]) or
                    type(row.get("VersionId")) is not str or row["VersionId"] in ("", "null") or
                    type(row.get("Size")) is not int or type(row.get("IsLatest")) is not bool):
                raise GateError("native_batch_listing_version_invalid")
            if row["IsLatest"]:
                self._native_batch_versions[(root["rootId"], row["Key"], row["VersionId"])] = row["Size"]
        for row in markers:
            if type(row) is not dict or type(row.get("Key")) is not str or not row["Key"].startswith(root["prefix"]):
                raise GateError("native_batch_delete_marker_prefix_escape")
        next_params = self.next_page_parameters(response, binding["listIndex"])
        next_key = next_version = None
        if next_params is not None:
            token = next_params.get("nextToken")
            decoded = json.loads(base64.urlsafe_b64decode(token.encode() + b"=" * ((4 - len(token) % 4) % 4)))
            next_key, next_version = decoded["keyMarker"], decoded["versionIdMarker"]
        return {"Versions": versions, "DeleteMarkers": markers, "IsTruncated": response["IsTruncated"],
                **({"NextKeyMarker": next_key, "NextVersionIdMarker": next_version} if response["IsTruncated"] else {})}

    def _native_batch_get(self, root, key, version_id):
        binding = self._native_batch_root(root, "get")
        size = self._native_batch_versions.get((root["rootId"], key, version_id))
        if (type(size) is not int or not key.startswith(root["prefix"]) or
                type(version_id) is not str or version_id in ("", "null")):
            raise GateError("native_batch_get_not_listed_exact_latest_version")
        params = {"bucket": root["bucket"], "key": key, "versionId": version_id}
        self._native_batch_call = ("get", root["rootId"], binding["getIndex"])
        try:
            result = self.aws("s3", "GetObject", params, recipe_index=binding["getIndex"])
        finally:
            self._native_batch_call = None
        body = result.get("_ephemeralBytes")
        if type(body) is not bytes or len(body) != size:
            raise GateError("native_batch_get_size_mismatch")
        return body

    def _native_batch_root(self, root, kind):
        if type(root) is not dict or type(root.get("rootId")) is not str:
            raise GateError("native_batch_root_invalid")
        binding = self._native_batch_roots.get(root["rootId"])
        if binding is None or binding["root"] != root:
            raise GateError("native_batch_root_not_registered")
        if kind == "list" and self._native_batch_call and self._native_batch_call[0] == "get":
            raise GateError("native_batch_operation_kind_mismatch")
        return binding

    def read_counter_report(self, *, step_id: str, head_recipe_index: int, get_recipe_index: int, job_run_index: int | None = None) -> dict:
        """Read one version-pinned counter report for a completed approved EMR step."""
        resources = self.request["deployment"]["resources"]
        if job_run_index is None:
            row = None
        else:
            row = self._job_run(job_run_index)
            if self._submitted_steps.get((resources.get("emrClusterId"), step_id)) != (row.get("hadoopSubmitRecipeIndex"), job_run_index):
                raise GateError("hadoop_counter_step_not_from_selected_job_run")
        prefix = (row.get("hadoopOutputPrefix") if row else resources.get("counterOutputPrefix", "")).rstrip("/")
        bucket = row.get("outputBucket") if row else resources.get("counterBucket")
        snapshot = row.get("snapshotId") if row else resources.get("counterSnapshotId")
        run_id = row.get("runId") if row else resources.get("applicationRunId")
        config_sha = row.get("hadoopConfigSha256") if row else resources.get("hadoopConfigSha256")
        execution_id = row.get("executionId") if row else resources.get("hadoopExecutionId")
        expected_source = row.get("sourceCommit") if row else resources.get("applicationSourceRevision")
        expected_candidate = row.get("candidateSha256") if row else resources.get("applicationCandidateContentSha256")
        expected_input = row.get("inputManifestSha256") if row else self.request["dataset"]["manifestSha256"]
        if not bucket or not prefix or not snapshot or snapshot not in self.request["dataset"]["snapshotIds"] or (resources.get("emrClusterId"), step_id) not in self._completed_steps:
            raise GateError("hadoop_counter_step_not_completed_in_this_run")
        head_recipe, get_recipe = (self.request["recipes"][idx] for idx in (head_recipe_index, get_recipe_index))
        if (head_recipe["service"], head_recipe["operation"]) != ("s3", "HeadObject") or (get_recipe["service"], get_recipe["operation"]) != ("s3", "GetObject"):
            raise GateError("hadoop_counter_read_recipes_not_approved")
        self._verify_s3_bucket_region(bucket, "collect_emr")
        template_mode = PHASE6_HOST_REQUEST_MAP_KEY in resources or PHASE6_TEMPLATE_DOCUMENT_MAP_KEY in resources
        key = (prefix + "/summary.json" if template_mode else
               f"{prefix}/run={run_id}/snapshot={snapshot}/summary.json")
        self._counter_steps[(bucket, key, "")] = step_id
        expected = {"sourceCommit": expected_source, "candidateSha256": expected_candidate, "inputManifestSha256": expected_input,
                    "configSha256": config_sha, "executionId": execution_id, "runId": run_id}
        expected_output = None if template_mode else f"s3://{bucket}/{prefix}/run={run_id}/snapshot={snapshot}"
        self._artifact_bindings[(bucket, key)] = {"kind": "counter", "stepId": step_id, "expected": expected, "expectedOutput": expected_output, "jobRunIndex": job_run_index}
        head = self.aws("s3", "HeadObject", {"bucket": bucket, "key": key}, recipe_index=head_recipe_index)
        body = self.aws("s3", "GetObject", {"bucket": bucket, "key": key, "versionId": head["VersionId"], "range": f"bytes=0-{head['ContentLength'] - 1}"}, recipe_index=get_recipe_index)
        expected = {"sourceCommit": expected_source, "candidateSha256": expected_candidate,
                    "inputManifestSha256": expected_input, "configSha256": config_sha,
                    "executionId": execution_id, "runId": run_id}
        if type(body.get("CounterReport")) is not dict or type(body["CounterReport"].get("jobs")) is not list: raise GateError("hadoop_native_summary_invalid")
        projected = [normalize_hadoop_counters(body["CounterReport"], run_id=run_id, job_id=job["jobId"], step_id=step_id,
            source_revision=expected_source, expected_native_binding=expected) for job in body["CounterReport"]["jobs"]]
        normalized = {"schema": projected[0]["schema"], "runId": run_id, "stepId": step_id,
            "sourceRevision": expected_source, "jobs": projected,
            "measurements": {f"{job['jobId']}.{name}": value for job in projected for name, value in job["measurements"].items()}}
        return {"status": "OBSERVED", "objectVersionId": head["VersionId"], "objectSha256": body["CounterObjectSha256"],
                "objectBytes": body["CounterObjectBytes"], "nativeReceiptSha256": body.get("_evidence", {}).get("sha256"), **normalized}

    def _infer_template_phase4_evidence_recipe_indices(self, job_run_index: int) -> dict:
        """Infer only the optional phase4 evidence pair indexes from this request's declared recipes."""
        plan = self.request.get("experiment", {}).get("plan", {}) if type(self.request.get("experiment")) is dict else {}
        rows = plan.get("jobRuns") if type(plan) is dict else None
        if (type(rows) is not list or len(rows) != 1 or type(job_run_index) is not int
                or job_run_index != 0 or type(rows[0]) is not dict):
            raise GateError("phase6_phase4_evidence_recipe_job_scope_ambiguous")
        row = rows[0]
        bucket = row.get("outputBucket")
        if type(bucket) is not str or not bucket or type(row.get("runId")) is not str or not row["runId"]:
            raise GateError("phase6_phase4_evidence_recipe_job_scope_invalid")
        evidence = {
            "manifest": "$phase6EvidenceManifest",
            "graph_inventory": "$phase4GraphInventoryEvidence",
            "resolution": "$phase5ResolutionEvidence",
        }
        matches = {name: {} for name in evidence}
        recipes = self.request.get("recipes")
        if type(recipes) is not list:
            raise GateError("phase6_phase4_evidence_recipe_list_invalid")
        key_to_name = {key: name for name, key in evidence.items()}
        for index, recipe in enumerate(recipes):
            if type(recipe) is not dict:
                continue
            parameters = recipe.get("parameters")
            if type(parameters) is not dict or parameters.get("key") not in key_to_name:
                continue
            name = key_to_name[parameters["key"]]
            operation = recipe.get("operation")
            if operation not in ("HeadObject", "GetObject"):
                raise GateError("phase6_phase4_evidence_recipe_operation_invalid")
            expected_parameters = {"bucket": bucket, "key": evidence[name]}
            if operation == "GetObject":
                suffix = {"manifest": "phase6EvidenceManifest",
                          "graph_inventory": "phase4GraphInventoryEvidence",
                          "resolution": "phase5ResolutionEvidence"}[name]
                expected_parameters.update({"versionId": "$" + suffix + "Version",
                                           "range": "$" + suffix + "Range"})
            if (recipe.get("service") != "s3" or recipe.get("action") != "collect_emr"
                    or recipe.get("maxCalls") != 1 or recipe.get("maxPages") != 1
                    or recipe.get("allowPageToken") is not False
                    or parameters != expected_parameters):
                raise GateError("phase6_phase4_evidence_recipe_binding_invalid")
            if operation in matches[name]:
                raise GateError("phase6_phase4_evidence_recipe_duplicate")
            matches[name][operation] = index
        result = {}
        for name in evidence:
            pair = matches[name]
            if set(pair) != {"HeadObject", "GetObject"}:
                raise GateError("phase6_phase4_evidence_recipe_pair_missing")
            result[name] = (pair["HeadObject"], pair["GetObject"])
        return result

    def read_spark_event_log(self, *, step_id: str, manifest_head_recipe_index: int, manifest_get_recipe_index: int,
                             event_head_recipe_index: int, event_get_recipe_index: int, job_run_index: int | None = None,
                             derivation_head_recipe_index: int | None = None,
                             derivation_get_recipe_index: int | None = None,
                             phase4_evidence_recipe_indices: dict | None = None) -> dict:
        """Bind the native Spark manifest and one uncompressed event log to a completed approved step."""
        resources = self.request["deployment"]["resources"]
        row = self._job_run(job_run_index) if job_run_index is not None else None
        if row and self._submitted_steps.get((resources.get("emrClusterId"), step_id)) != (row.get("sparkSubmitRecipeIndex"), job_run_index):
            raise GateError("spark_step_not_from_selected_job_run")
        if (resources.get("emrClusterId"), step_id) not in self._completed_steps: raise GateError("spark_step_not_completed_in_this_run")
        event_bucket = row.get("eventLogBucket") if row else resources["sparkEventLogBucket"]
        event_prefix = row.get("eventLogPrefix") if row else resources["sparkEventLogPrefix"]
        output_bucket = row.get("outputBucket") if row else resources["sparkOutputBucket"]
        output_prefix = row.get("sparkOutputPrefix") if row else resources["sparkOutputPrefix"]
        config_uri = row.get("sparkConfigUri") if row else resources["sparkConfigUri"]
        config_sha = row.get("sparkConfigSha256") if row else resources["sparkConfigSha256"]
        run_id = row.get("runId") if row else resources["applicationRunId"]
        source_commit = row.get("sourceCommit") if row else resources["applicationSourceRevision"]
        candidate_sha = row.get("candidateSha256") if row else resources["applicationCandidateContentSha256"]
        input_sha = row.get("inputManifestSha256") if row else self.request["dataset"]["manifestSha256"]
        execution_id = row.get("executionId") if row else resources["sparkExecutionId"]
        uri = "s3://" + event_bucket + "/" + event_prefix.strip("/")
        submit_index = row.get("sparkSubmitRecipeIndex") if row else None
        launch = self.request["recipes"][submit_index] if type(submit_index) is int else next((r for r in self.request["recipes"] if r["action"] == "launch_emr" and r["service"] == "emr" and r["operation"] == "AddJobFlowSteps"), None)
        if launch is None: raise GateError("spark_submit_recipe_missing")
        if row is None:
            row = {"sparkConfigUri": config_uri, "sparkBindingUri": resources["sparkBindingUri"], "sparkConfigSha256": config_sha,
                "sparkBindingSha256": resources["sparkBindingSha256"], "eventLogBucket": event_bucket, "eventLogPrefix": event_prefix}
        _validate_phase6_step(launch, row, resources, self.request, self.approval, self.clock())
        template_mode = PHASE6_HOST_REQUEST_MAP_KEY in resources or PHASE6_TEMPLATE_DOCUMENT_MAP_KEY in resources
        expected = [("HeadObject", "$sparkNativeManifest"), ("GetObject", "$sparkNativeManifest"),
                    ("HeadObject", "$sparkEventLog"), ("GetObject", "$sparkEventLog")]
        indexes = [manifest_head_recipe_index, manifest_get_recipe_index, event_head_recipe_index, event_get_recipe_index]
        if template_mode:
            if row is None or job_run_index is None:
                raise GateError("phase6_template_mode_requires_selected_job_run")
            if (type(derivation_head_recipe_index) is not int or type(derivation_get_recipe_index) is not int or
                    derivation_head_recipe_index == derivation_get_recipe_index):
                raise GateError("phase6_derivation_receipt_recipes_required")
            indexes.extend([derivation_head_recipe_index, derivation_get_recipe_index])
            expected.extend([("HeadObject", "$sparkDerivationReceipt"), ("GetObject", "$sparkDerivationReceipt")])
            evidence_placeholders = {"graph_inventory": "$phase4GraphInventoryEvidence",
                "resolution": "$phase5ResolutionEvidence", "manifest": "$phase6EvidenceManifest"}
            if phase4_evidence_recipe_indices is None:
                phase4_evidence_recipe_indices = self._infer_template_phase4_evidence_recipe_indices(job_run_index)
            if type(phase4_evidence_recipe_indices) is not dict or set(phase4_evidence_recipe_indices) != set(evidence_placeholders):
                raise GateError("phase6_phase4_evidence_recipes_required")
            for name in ("manifest", "graph_inventory", "resolution"):
                pair = phase4_evidence_recipe_indices[name]
                if type(pair) not in (tuple, list) or len(pair) != 2 or any(type(i) is not int for i in pair) or pair[0] == pair[1]:
                    raise GateError("phase6_phase4_evidence_recipes_required")
                indexes.extend(pair)
                expected.extend([("HeadObject", evidence_placeholders[name]), ("GetObject", evidence_placeholders[name])])
        recipes = [self.request["recipes"][i] for i in indexes]
        if any((r["operation"], r["parameters"].get("key")) != item for r, item in zip(recipes, expected)): raise GateError("spark_artifact_recipes_not_exact")
        if any(r["service"] != "s3" or r["action"] != "collect_emr" for r in recipes):
            raise GateError("spark_artifact_recipes_not_exact")
        if template_mode and any(r["parameters"].get("bucket") != output_bucket for r in recipes[4:]):
            raise GateError("phase6_derivation_receipt_recipe_bucket_mismatch")
        if template_mode:
            export_prefix = row["sparkOutputPrefix"].rsplit("/output", 1)[0]
            derivation_key = export_prefix + "/input/phase6-derivation.json"
            derivation_context = {"kind": "spark_derivation_receipt", "stepId": step_id,
                "bucket": output_bucket, "key": derivation_key, "jobRunIndex": job_run_index}
            if (not derivation_key.startswith("emr/" + run_id + "/phase15-native-ab-20261126-01/input/") or
                    ("/" + PHASE6_DERIVATION_KEY) != "/input/phase6-derivation.json"):
                raise GateError("phase6_derivation_receipt_target_invalid")
            self._verify_s3_bucket_region(output_bucket, "collect_emr")
            run_docs = _phase6_validate_host_documents(resources, self.request["experiment"]["plan"]["jobRuns"], self.request, self.approval, self.clock())
            request_doc = run_docs[row["runId"]]["request"]
            summary_key = row.get("hadoopOutputPrefix", "").rstrip("/") + "/summary.json"
            if (output_bucket, summary_key) not in self._phase6_summary_evidence:
                raise GateError("phase6_phase4_summary_not_previously_verified")
            manifest_key = export_prefix + "/phase6-evidence-manifest.json"
            manifest_context = {"kind": "phase6_evidence_manifest", "stepId": step_id, "bucket": output_bucket,
                "key": manifest_key, "request": request_doc, "row": row}
            self._spark_artifacts[(output_bucket, manifest_key)] = manifest_context
            manifest_head_recipe, manifest_get_recipe = phase4_evidence_recipe_indices["manifest"]
            manifest_head = self.aws("s3", "HeadObject", {"bucket": output_bucket, "key": manifest_key}, recipe_index=manifest_head_recipe)
            manifest_result = self.aws("s3", "GetObject", {"bucket": output_bucket, "key": manifest_key,
                "versionId": manifest_head["VersionId"], "range": f"bytes=0-{manifest_head['ContentLength'] - 1}"}, recipe_index=manifest_get_recipe)
            manifest_binding = self._spark_artifacts[(output_bucket, manifest_key)]
            verified_manifest = manifest_binding.get("manifest")
            if type(verified_manifest) is not dict:
                raise GateError("phase6_evidence_manifest_not_verified")
            export_prefix = request_doc["export"]["destinationPrefix"]
            p4 = request_doc["phase4Outputs"]
            evidence_targets = {
                "graph_inventory": (export_prefix + "/input/phase4-graph-inventory.json", "graph_inventory"),
                "resolution": (export_prefix + "/phase4-resolution/" + p4["resolutionPath"].rsplit("/", 1)[-1], "resolution"),
            }
            verified_phase4 = {}
            for name, (object_key, kind) in evidence_targets.items():
                item = verified_manifest["files"].get(object_key)
                if type(item) is not dict:
                    raise GateError("phase6_evidence_manifest_phase4_source_mismatch")
                context = {"kind": "phase6_export_object", "stepId": step_id, "bucket": output_bucket,
                    "key": object_key, "item": item, "request": request_doc, "phase4Kind": kind}
                self._spark_artifacts[(output_bucket, object_key)] = context
                head_recipe_index, get_recipe_index = phase4_evidence_recipe_indices[name]
                head = self.aws("s3", "HeadObject", {"bucket": output_bucket, "key": object_key}, recipe_index=head_recipe_index)
                if head.get("VersionId") != item["versionId"]:
                    raise GateError("phase6_exported_object_version_mismatch")
                result = self.aws("s3", "GetObject", {"bucket": output_bucket, "key": object_key,
                    "versionId": head["VersionId"], "range": f"bytes=0-{head['ContentLength'] - 1}"}, recipe_index=get_recipe_index)
                verified_phase4[kind] = context.get("sha256")
                if not re.fullmatch(r"[0-9a-f]{64}", str(verified_phase4[kind])):
                    raise GateError("phase6_exported_phase4_object_not_verified")
            observed_summary = self._phase6_summary_evidence.get((output_bucket, summary_key))
            if (type(observed_summary) is not dict or
                    not re.fullmatch(r"[0-9a-f]{64}", str(observed_summary.get("sha256")))):
                raise GateError("phase6_phase4_summary_not_previously_verified")
            verified_phase4["summary"] = observed_summary["sha256"]
            derivation_context["verifiedPhase4"] = verified_phase4
            self._spark_artifacts[(output_bucket, derivation_key)] = derivation_context
            derivation_head = self.aws("s3", "HeadObject", {"bucket": output_bucket, "key": derivation_key}, recipe_index=derivation_head_recipe_index)
            derivation_result = self.aws("s3", "GetObject", {"bucket": output_bucket, "key": derivation_key,
                "versionId": derivation_head["VersionId"], "range": f"bytes=0-{derivation_head['ContentLength'] - 1}"}, recipe_index=derivation_get_recipe_index)
            verified_context = self._spark_artifacts.get((output_bucket, derivation_key), {})
            if type(verified_context.get("actualConfigSha256")) is not str:
                raise GateError("phase6_derivation_receipt_not_verified")
            config_sha = verified_context["actualConfigSha256"]
        native_key = output_prefix.rstrip("/") + "/manifests/native-execution.json"
        manifest_context = {"kind": "spark_manifest", "stepId": step_id, "bucket": output_bucket, "key": native_key}
        manifest_context["jobRunIndex"] = job_run_index
        manifest_context["expected"] = {"sourceCommit": source_commit, "candidateSha256": candidate_sha, "inputManifestSha256": input_sha,
            "configSha256": config_sha, "executionId": execution_id, "runId": run_id}
        if template_mode:
            run_docs = _phase6_validate_host_documents(resources, self.request["experiment"]["plan"]["jobRuns"], self.request, self.approval, self.clock())
            manifest_context["expectedOutputUri"] = run_docs[run_id]["request"]["paths"]["outputRoot"]
        else:
            manifest_context["expectedOutputUri"] = "s3://" + output_bucket + "/" + output_prefix.strip("/")
        self._artifact_bindings[(output_bucket, native_key)] = manifest_context
        self._spark_artifacts[(manifest_context["bucket"], native_key)] = manifest_context
        self._verify_s3_bucket_region(manifest_context["bucket"], "collect_emr")
        native_head = self.aws("s3", "HeadObject", {"bucket": manifest_context["bucket"], "key": native_key}, recipe_index=manifest_head_recipe_index)
        native_doc = self.aws("s3", "GetObject", {"bucket": manifest_context["bucket"], "key": native_key,
            "versionId": native_head["VersionId"], "range": f"bytes=0-{native_head['ContentLength'] - 1}"}, recipe_index=manifest_get_recipe_index)
        application_id = manifest_context.get("applicationId")
        if not application_id: raise GateError("spark_application_id_not_observed")
        event_key = event_prefix.rstrip("/") + "/" + application_id
        event_context = {"kind": "spark_event_log", "stepId": step_id, "bucket": event_bucket, "key": event_key,
                         "applicationId": application_id, "nativeManifestSha256": manifest_context["nativeManifestSha256"],
                         "nativeManifestVersionId": manifest_context["nativeManifestVersionId"]}
        self._spark_artifacts[(event_context["bucket"], event_key)] = event_context
        self._verify_s3_bucket_region(event_context["bucket"], "collect_emr")
        event_head = self.aws("s3", "HeadObject", {"bucket": event_context["bucket"], "key": event_key}, recipe_index=event_head_recipe_index)
        event_obj = self.aws("s3", "GetObject", {"bucket": event_context["bucket"], "key": event_key,
            "versionId": event_head["VersionId"], "range": f"bytes=0-{event_head['ContentLength'] - 1}"}, recipe_index=event_get_recipe_index)
        projection = normalize_spark_event_log(event_obj["_ephemeralBytes"], expected_application_id=application_id,
                                               max_bytes=self.request["bounds"]["maxBytes"])
        result = {**projection, "stepId": step_id, "runId": run_id,
            "sourceRevision": source_commit, "nativeManifestSha256": manifest_context["nativeManifestSha256"],
            "nativeManifestVersionId": manifest_context["nativeManifestVersionId"], "eventLogVersionId": event_head["VersionId"],
            "eventLogReceiptSha256": event_obj.get("_evidence", {}).get("sha256")}
        if template_mode:
            derivation = self._spark_artifacts.get((output_bucket, derivation_key), {})
            result["derivedInputs"] = _phase6_pack_validated_derived_inputs(derivation, output_bucket, derivation_key)
        return result

    def verify_identity(self):
        with self._lock:
            if self._identity_result is not None: return copy.deepcopy(self._identity_result)
            if self._identity_attempted: raise GateError("caller_identity_outcome_uncertain_no_retry")
            self._identity_attempted = True
        if "verify_identity" not in self.request["actions"]: raise GateError("identity_action_not_approved")
        observed = self.aws("sts", "GetCallerIdentity", {})
        expected = self.request["identity"]
        role_name = expected["roleArn"].rsplit("/", 1)[-1]
        arn = observed.get("Arn", "")
        if observed.get("Account") != expected["account"] or not re.fullmatch(r"arn:aws(?:-[a-z]+)?:sts::" + re.escape(expected["account"]) + r":assumed-role/" + re.escape(role_name) + r"/[A-Za-z0-9+=,.@_-]{1,128}", arn): raise GateError("caller_identity_mismatch")
        with self._lock:
            self._identity_result = {"account": observed["Account"], "arn": arn, "region": expected["region"]}
            return copy.deepcopy(self._identity_result)

    def launch_private_operator(self, *, sleep: Callable[[float], None] = time.sleep) -> dict:
        """Launch one request/approval-bound private Fargate D/E operator and wait finitely."""
        if "launch_private_operator" not in self.request["actions"]:
            raise GateError("private_operator_launch_action_not_approved")
        if self._private_operator_task_arn is not None:
            raise GateError("private_operator_launch_already_attempted")
        source_root = Path(__file__).resolve().parents[2]
        resources = self.request["deployment"]["resources"]
        verify_private_operator_source_manifest(source_root,
            resources["privateOperatorSourceContentSha256"],
            expected_application_source_revision=resources.get("applicationSourceRevision"),
            external_bindings={
                "phase14OperatorSourceRevision": resources["privateOperatorSourceCommit"],
                "phase15RuntimeSourceRevision": self.request["source"]["commit"],
                "operatorImageIndexDigest": resources["privateOperatorImageIndexDigest"],
                "operatorImagePlatformDigest": resources["privateOperatorImagePlatformDigest"],
                "operatorImageQualificationStatus": resources["privateOperatorImageQualificationStatus"],
                "operatorImageQualificationReceiptSha256": resources["privateOperatorImageQualificationReceiptSha256"],
            })
        self.verify_identity()
        self.verify_deployment()
        resources = self.request["deployment"]["resources"]
        taskdef_matches = [i for i, recipe in enumerate(self.request["recipes"])
            if recipe["action"] == "collect_deployment" and recipe["service"] == "ecs" and recipe["operation"] == "DescribeTaskDefinition"
            and recipe["parameters"] == {"taskDefinition": resources["privateOperatorTaskDefinitionArn"]}]
        run_matches = [i for i, recipe in enumerate(self.request["recipes"])
            if recipe["action"] == "launch_private_operator" and recipe["service"] == "ecs" and recipe["operation"] == "RunTask"]
        poll_matches = [i for i, recipe in enumerate(self.request["recipes"])
            if recipe["action"] == "launch_private_operator" and recipe["service"] == "ecs" and recipe["operation"] == "DescribeTasks"]
        stop_matches = [i for i, recipe in enumerate(self.request["recipes"])
            if recipe["action"] == "launch_private_operator" and recipe["service"] == "ecs" and recipe["operation"] == "StopTask"]
        if any(len(items) != 1 for items in (taskdef_matches, run_matches, poll_matches, stop_matches)):
            raise GateError("private_operator_recipe_matrix_ambiguous")
        td_idx, run_idx, poll_idx, stop_idx = (items[0] for items in (taskdef_matches, run_matches, poll_matches, stop_matches))
        self.aws("ecs", "DescribeTaskDefinition", {"taskDefinition": resources["privateOperatorTaskDefinitionArn"]}, recipe_index=td_idx)
        run = self.aws("ecs", "RunTask", _private_operator_run_task_parameters(self.request), recipe_index=run_idx)
        task_arn = self._private_operator_task_arn
        if type(task_arn) is not str:
            raise GateError("private_operator_task_arn_not_derived")
        deadline = min(self.deadline, self.clock() + self.request["bounds"]["maxDurationSeconds"])
        polls = min(self.request["bounds"]["maxPolls"], self.request["recipes"][poll_idx]["maxCalls"])
        last = None
        for attempt in range(polls):
            if self.clock() >= deadline:
                break
            last = self.aws("ecs", "DescribeTasks", {"cluster": resources["privateOperatorClusterArn"], "tasks": [task_arn]}, recipe_index=poll_idx)
            task = last["tasks"][0]
            if task.get("lastStatus") == "STOPPED":
                containers = task.get("containers")
                if type(containers) is not list or len(containers) != 1 or containers[0].get("name") != "private-operator":
                    raise GateError("private_operator_stopped_container_shape_invalid")
                expected_leaf = "sha256:" + resources["privateOperatorImagePlatformDigest"]
                if containers[0].get("imageDigest") != expected_leaf:
                    raise GateError("private_operator_platform_image_digest_mismatch")
                exit_code = containers[0].get("exitCode")
                return {"status": "EXPORTED_VERIFIED" if exit_code == 0 else "FAILED_OR_INCOMPLETE",
                    "taskArn": task_arn, "taskDefinitionArn": resources["privateOperatorTaskDefinitionArn"],
                    "imageDigestObserved": containers[0].get("imageDigest"), "exitCode": exit_code,
                    "stoppedReason": str(task.get("stoppedReason", ""))[:512],
                    "evidencePrefix": resources["privateOperatorEvidencePrefix"]}
            remaining = deadline - self.clock()
            if remaining <= 0:
                break
            sleep(min(self.request["bounds"]["timeoutSeconds"], remaining))
        self.aws("ecs", "StopTask", {"cluster": resources["privateOperatorClusterArn"], "task": task_arn,
            "reason": "approved one-shot deadline exceeded"}, recipe_index=stop_idx)
        return {"status": "UNKNOWN", "taskArn": task_arn, "lastStatus": (last or {}).get("tasks", [{}])[0].get("lastStatus"),
                "reason": "deadline_or_poll_bound_exceeded; stop requested; preserve evidence"}

    def _observe_emr_cluster_before_spark_submit(self, cluster_id):
        """Use one exact, declared collector recipe before a command-runner submit."""
        if cluster_id in self._observed_emr_cluster_ids:
            return
        resources = self.request.get("deployment", {}).get("resources", {})
        if type(cluster_id) is not str or cluster_id != resources.get("emrClusterId"):
            raise GateError("spark_target_cluster_not_request_bound")
        matches = [index for index, recipe in enumerate(self.request.get("recipes", []))
            if type(recipe) is dict and recipe.get("action") == "collect_emr"
            and recipe.get("service") == "emr" and recipe.get("operation") == "DescribeCluster"
            and recipe.get("parameters") == {"clusterId": cluster_id}]
        if len(matches) != 1:
            raise GateError("emr_presubmit_cluster_observation_recipe_missing_or_ambiguous")
        recipe = self.request["recipes"][matches[0]]
        if (recipe.get("maxCalls") != 1 or recipe.get("maxPages") != 1
                or recipe.get("allowPageToken") is not False):
            raise GateError("emr_presubmit_cluster_observation_recipe_bounds_invalid")
        # This goes through the same Session.aws path as every other call. The
        # response identity/scope checks set the observed latch only on success.
        self.aws("emr", "DescribeCluster", {"clusterId": cluster_id}, recipe_index=matches[0])
        if cluster_id not in self._observed_emr_cluster_ids:
            raise GateError("emr_presubmit_cluster_observation_not_confirmed")

    def aws(self, service, operation, parameters, *, recipe_index=None):
        requested_recipe_index = recipe_index
        if (service, operation) != ("sts", "GetCallerIdentity") and self._identity_result is None: self.verify_identity()
        key = f"{service}:{operation}"
        if key not in self.allowed: raise GateError("aws_operation_not_approved")
        if key in {"emr:ListInstanceFleets", "emr:ListInstances"}:
            selected = self.request.get("deployment", {}).get("resources", {}).get("emrClusterId")
            if type(parameters) is not dict or not selected or parameters.get("clusterId") != selected:
                raise GateError("emr_capacity_cluster_not_request_bound")
        if key in {"emr:AddJobFlowSteps", "states:StartExecution", "sqs:SendMessage", "ecs:UpdateService", "ecs:RunTask", "ecs:StopTask"} and not self._verifying_deployment and self._deployment_result is None:
            if not (key == "emr:AddJobFlowSteps" and self._phase15_ab_host_admitted):
                self.verify_deployment()
        if key == "cloudwatch:GetMetricData" and any(
            type(q) is dict and type(q.get("MetricStat")) is dict and type(q["MetricStat"].get("Metric")) is dict
            and q["MetricStat"]["Metric"].get("Namespace") == "AWS/DynamoDB"
            and q["MetricStat"]["Metric"].get("MetricName") in ("ReadThrottleEvents", "WriteThrottleEvents")
            for q in (parameters.get("metricDataQueries") if type(parameters.get("metricDataQueries")) is list else [])):
            if "collect_deployment" not in self.request["actions"]: raise GateError("dynamodb_throttle_requires_verified_runtime")
            self.verify_deployment()
            selected_table = self.request["deployment"]["resources"].get("dynamodbMetricsTable")
            actual_tables = {table for cfg in self._metrics_role_configs.values()
                for table in (cfg.get("physicalTables", {}).values() if type(cfg.get("physicalTables")) is dict else [])}
            if type(selected_table) is not str or selected_table not in actual_tables:
                raise GateError("dynamodb_throttle_table_not_observed_in_runtime")
        experiment = self.request.get("experiment")
        if key == "sqs:SendMessage" and type(experiment) is dict and experiment.get("experimentId") == "phase15-C":
            bindings = experiment.get("bindings")
            if type(bindings) is not dict: raise GateError("semantic_ingestion_pins_missing")
            self.require_semantic_chunk_ingestion(
                bindings.get("modelSha256"), bindings.get("embeddingSettingsSha256"),
                bindings.get("embeddingProfile"), bindings.get("modelArtifactKind"))
            worker_queue = (self._semantic_ingestion_capability or {}).get("queue")
            if type(worker_queue) is not dict or parameters.get("queueUrl") != worker_queue.get("queueUrl"):
                raise GateError("semantic_ingestion_target_not_worker_queue")
        if key in {"sqs:SendMessage", "sqs:ReceiveMessage"} and type(experiment) is dict and experiment.get("experimentId") == "phase15-F":
            self.require_isolated_queue_redrive()
            expected_target = self.request["deployment"]["resources"].get("failureDlqQueueUrl") if key == "sqs:ReceiveMessage" else self.request["deployment"]["resources"].get("failureQueueUrl")
            if parameters.get("queueUrl") != expected_target:
                raise GateError("phase15_f_queue_target_mismatch")
        if recipe_index is not None:
            if type(recipe_index) is not int or not 0 <= recipe_index < len(self.request["recipes"]): raise GateError("aws_recipe_index_invalid")
            matches = [self.request["recipes"][recipe_index]]
        else:
            dynamic_fields = {"nextToken", "NextToken", "next_token", "nextForwardToken", "nextBackwardToken", "Marker", "NextMarker", "nextMarker", "marker"}
            if operation == "DescribeTasks": dynamic_fields.add("tasks")
            if operation == "StopTask": dynamic_fields.add("task")
            if operation == "DescribeStep": dynamic_fields.add("stepId")
            if operation == "DescribeExecution": dynamic_fields.add("executionArn")
            if service == "s3" and operation in ("HeadObject", "GetObject"): dynamic_fields.add("key")
            if service == "s3" and operation == "GetObject": dynamic_fields.update({"versionId", "range"})
            matches = [r for r in self.request["recipes"] if r["service"] == service and r["operation"] == operation and all(parameters.get(k) == v for k, v in r["parameters"].items())]
            matches = [r for r in matches if set(parameters) - set(r["parameters"]) <= dynamic_fields]
        if not matches: raise GateError("aws_operation_has_no_bound_recipe")
        recipe = matches[0]
        if recipe["service"] != service or recipe["operation"] != operation: raise GateError("aws_recipe_operation_mismatch")
        recipe_index = requested_recipe_index if requested_recipe_index is not None else self.request["recipes"].index(recipe)
        native_get = False
        if key == "s3:ListObjectVersions":
            native_binding = next(((rid, item) for rid, item in self._native_batch_roots.items()
                                   if item["listIndex"] == recipe_index), None)
            if (native_binding is None or self._native_batch_call != ("list", native_binding[0], recipe_index) or
                    parameters.get("bucket") != native_binding[1]["root"]["bucket"] or
                    parameters.get("prefix") != native_binding[1]["root"]["prefix"] or
                    parameters.get("maxKeys") != native_binding[1]["root"]["pageSize"]):
                raise GateError("native_batch_listing_requires_registered_root")
        if key == "s3:GetObject" and set(parameters) == {"bucket", "key", "versionId"}:
            active = self._native_batch_call
            native = self._native_batch_roots.get(active[1]) if active and active[0] == "get" else None
            object_key = parameters.get("key")
            if (native is None or active[2] != recipe_index or recipe_index != native["getIndex"] or
                    parameters.get("bucket") != native["root"]["bucket"] or
                    type(object_key) is not str or not object_key.startswith(native["root"]["prefix"]) or
                    self._native_batch_versions.get((active[1], object_key, parameters.get("versionId"))) is None):
                raise GateError("native_batch_get_requires_listed_root_version")
            native_get = True
        if key == "emr:AddJobFlowSteps":
            steps = parameters.get("steps") if type(parameters) is dict else None
            is_spark = type(steps) is list and any(type(step) is dict and type(step.get("HadoopJarStep")) is dict and step["HadoopJarStep"].get("Jar") == "command-runner.jar" for step in steps)
            if is_spark and parameters.get("clusterId") not in self._observed_emr_cluster_ids:
                self._observe_emr_cluster_before_spark_submit(parameters.get("clusterId"))
        token_keys = {"nextToken", "NextToken", "next_token", "nextForwardToken", "nextBackwardToken", "Marker", "NextMarker", "nextMarker", "marker"}
        supplied_tokens = [(k, parameters.get(k)) for k in token_keys if k in parameters]
        base = dict(parameters)
        for k, _v in supplied_tokens: base.pop(k, None)
        dynamic = dict(base)
        for derived_field in ("stepId", "executionArn", "tasks", "key", "versionId", "range", "nextToken", "NextToken", "next_token", "nextForwardToken", "nextBackwardToken", "Marker", "NextMarker", "nextMarker", "marker"):
            dynamic.pop(derived_field, None)
        static_parameters = dict(recipe["parameters"])
        for derived_field in ("stepId", "executionArn", "tasks", "key", "versionId", "range", "nextToken", "NextToken", "next_token", "nextForwardToken", "nextBackwardToken", "Marker", "NextMarker", "nextMarker", "marker"):
            static_parameters.pop(derived_field, None)
        if dynamic != static_parameters: raise GateError("aws_parameters_not_exact_recipe")
        if operation == "DescribeStep":
            known = self.derived_ids.get(("emr:AddJobFlowSteps", recipe["parameters"].get("clusterId")), set())
            if parameters.get("stepId") not in known: raise GateError("emr_step_id_not_derived_from_approved_submission")
        if operation == "DescribeExecution" and parameters.get("executionArn") not in self.derived_ids.get(("states:StartExecution", recipe["parameters"].get("stateMachineArn")), set()): raise GateError("execution_arn_not_derived_from_approved_start")
        if operation == "DescribeTasks" and key == "ecs:DescribeTasks":
            if "launch_private_operator" in self.request["actions"] and "tasks" in parameters and "serviceName" not in parameters:
                expected_task = self._private_operator_task_arn
                if type(expected_task) is not str or parameters.get("cluster") != self.request["deployment"]["resources"]["privateOperatorClusterArn"] or parameters.get("tasks") != [expected_task]:
                    raise GateError("private_operator_describe_task_not_derived_from_run_task")
        if operation == "StopTask" and key == "ecs:StopTask":
            if "launch_private_operator" not in self.request["actions"] or parameters.get("task") != self._private_operator_task_arn or parameters.get("cluster") != self.request["deployment"]["resources"]["privateOperatorClusterArn"] or parameters.get("reason") != "approved one-shot deadline exceeded":
                raise GateError("private_operator_stop_task_not_derived_from_run_task")
        if service == "s3" and operation in ("HeadObject", "GetObject") and not native_get:
            resources = self.request["deployment"]["resources"]
            object_key = parameters.get("key", "")
            bucket = parameters.get("bucket")
            counter_context = self._artifact_bindings.get((bucket, object_key))
            context = self._spark_artifacts.get((bucket, object_key))
            if counter_context is not None and counter_context.get("kind") == "counter":
                step_id = counter_context.get("stepId")
            elif context is not None:
                step_id = context.get("stepId")
                if context["kind"] == "spark_manifest":
                    expected_key = context.get("key")
                    if bucket != context.get("bucket") or object_key != expected_key: raise GateError("spark_native_manifest_target_mismatch")
                elif context["kind"] == "spark_event_log":
                    expected_key = context.get("key")
                    if bucket != context.get("bucket") or object_key != expected_key: raise GateError("spark_event_log_target_mismatch")
                elif context["kind"] in {"spark_derivation_receipt", "phase6_evidence_manifest", "phase6_export_object"}:
                    if bucket != context.get("bucket") or object_key != context.get("key"):
                        raise GateError("phase6_spark_evidence_target_mismatch")
                else: raise GateError("spark_artifact_context_invalid")
            else: raise GateError("native_artifact_not_derived_from_approved_output")
            if not step_id: raise GateError("native_artifact_step_not_derived")
            cluster = resources.get("emrClusterId")
            if step_id not in self.derived_ids.get(("emr:AddJobFlowSteps", cluster), set()) or (cluster, step_id) not in self._completed_steps: raise GateError("hadoop_counter_step_not_completed_in_this_run")
            if self._verified_bucket_regions.get(bucket) != self.request["identity"]["region"]: raise GateError("s3_bucket_region_not_verified_before_object_read")
            if operation == "GetObject":
                head = self._counter_heads.get((parameters["bucket"], object_key))
                if not head or parameters.get("versionId") != head.get("VersionId"): raise GateError("hadoop_counter_version_not_head_derived")
                if parameters.get("range") != f"bytes=0-{head['ContentLength'] - 1}": raise GateError("hadoop_counter_range_not_head_derived")
        if operation == "DescribeTasks":
            task_arns = parameters.get("tasks")
            allowed_tasks = self.derived_ids.get(("ecs:ListTasks", recipe["parameters"].get("cluster"), recipe["parameters"].get("serviceName")), set())
            if type(task_arns) is not list or not task_arns or any(task not in allowed_tasks for task in task_arns): raise GateError("ecs_task_arn_not_derived_from_approved_list")
        with self._lock:
            recipe_key = f"{recipe_index}:{key}"
            count = self.recipe_counts.get(recipe_key, 0)
            if count >= recipe["maxCalls"]: raise GateError("aws_recipe_call_cap")
            if supplied_tokens:
                if len(supplied_tokens) != 1 or not recipe["allowPageToken"] or supplied_tokens[0][1] not in self.issued_tokens.get(recipe_key, set()): raise GateError("aws_page_token_not_response_issued")
                self.issued_tokens[recipe_key].discard(supplied_tokens[0][1])
            if recipe["allowPageToken"]:
                current_pages = self.recipe_pages.get(recipe_key, 0)
                if current_pages >= recipe["maxPages"] or self.pages >= self.request["bounds"]["maxPages"]: raise GateError("aws_page_cap")
                self.recipe_pages[recipe_key] = current_pages + 1; self.pages += 1
            self.recipe_counts[recipe_key] = count + 1
        self._charge()
        self.external_calls_started = True
        raw_result = self.adapter.aws(service, operation, parameters)
        native_control = dict(getattr(raw_result, "native_control", {}) or {})
        ephemeral = raw_result.pop("_ephemeralBytes", None) if isinstance(raw_result, dict) else None
        message_hashes = raw_result.get("messageBodySha256") if isinstance(raw_result, dict) else None
        if key == "s3:ListObjectVersions":
            if type(raw_result.get("IsTruncated")) is not bool:
                raise GateError("s3_version_listing_truncation_flag_invalid")
            if raw_result["IsTruncated"] and (type(native_control.get("pageToken")) is not str or not native_control["pageToken"]):
                raise GateError("s3_version_listing_cursor_missing")
        if key == "sqs:ReceiveMessage" and isinstance(raw_result, dict) and type(raw_result.get("Messages")) is list:
            if type(message_hashes) is list:
                if len(message_hashes) != len(raw_result["Messages"]) or any(type(value) is not str or not re.fullmatch(r"[0-9a-f]{64}", value) for value in message_hashes):
                    raise GateError("sqs_message_hash_response_invalid")
                for message in raw_result["Messages"]:
                    if type(message) is not dict or type(message.get("MessageId")) is not str: raise GateError("sqs_message_response_shape_invalid")
            else:
                message_hashes = []
                for message in raw_result["Messages"]:
                    if type(message) is not dict or type(message.get("MessageId")) is not str or type(message.get("Body")) is not str:
                        raise GateError("sqs_message_response_shape_invalid")
                    message_hashes.append(hashlib.sha256(message["Body"].encode("utf-8")).hexdigest())
        result = _redact(raw_result)
        if type(message_hashes) is list and message_hashes: result["messageBodySha256"] = message_hashes
        if type(ephemeral) is bytes: result["_ephemeralBytes"] = ephemeral
        if type(result) is not dict: raise GateError("aws_response_malformed")
        with self._lock:
            if recipe["allowPageToken"]:
                for token_key in token_keys:
                    token = result.get(token_key)
                    if isinstance(token, str) and token: self.issued_tokens.setdefault(recipe_key, set()).add(token)
                native_token = native_control.get("pageToken")
                if isinstance(native_token, str) and native_token: self.issued_tokens.setdefault(recipe_key, set()).add(native_token)
            if key == "emr:AddJobFlowSteps":
                ids = result.get("StepIds")
                if type(ids) is list:
                    if len(ids) != 1 or any(type(x) is not str or not re.fullmatch(r"s-[0-9A-Z]{1,32}", x) for x in ids): raise GateError("emr_step_ids_invalid")
                    self.derived_ids.setdefault((key, parameters.get("clusterId")), set()).update(ids)
                    plan = self.request.get("experiment", {}).get("plan", {}) if type(self.request.get("experiment")) is dict else {}
                    for run_index, row in enumerate(plan.get("jobRuns", []) if type(plan) is dict else []):
                        if row.get("hadoopSubmitRecipeIndex") == recipe_index or row.get("sparkSubmitRecipeIndex") == recipe_index:
                            self._submitted_steps[(parameters.get("clusterId"), ids[0])] = (recipe_index, run_index)
            elif key == "states:StartExecution":
                arn = result.get("executionArn")
                if isinstance(arn, str):
                    expected = self.request["identity"]
                    if not re.fullmatch(r"arn:aws(?:-[a-z]+)?:states:" + re.escape(expected["region"]) + r":" + re.escape(expected["account"]) + r":execution:[A-Za-z0-9_-]{1,80}:[A-Za-z0-9_-]{1,80}", arn): raise GateError("execution_arn_identity_invalid")
                    self.derived_ids.setdefault((key, parameters.get("stateMachineArn")), set()).add(arn)
            elif key == "ecs:RunTask":
                rows = result.get("tasks")
                if result.get("failures") or type(rows) is not list or len(rows) != 1 or type(rows[0]) is not dict:
                    raise GateError("private_operator_run_task_response_ambiguous_no_retry")
                task_arn = rows[0].get("taskArn")
                expected = self.request["deployment"]["resources"]["privateOperatorClusterArn"]
                identity = self.request["identity"]
                if type(task_arn) is not str or not re.fullmatch(r"arn:aws(?:-[a-z]+)?:ecs:" + re.escape(identity["region"]) + ":" + re.escape(identity["account"]) + r":task/.+", task_arn):
                    raise GateError("private_operator_run_task_arn_invalid")
                if rows[0].get("clusterArn") != expected or rows[0].get("taskDefinitionArn") != self.request["deployment"]["resources"]["privateOperatorTaskDefinitionArn"]:
                    raise GateError("private_operator_run_task_identity_mismatch")
                self._private_operator_task_arn = task_arn
                self.derived_ids.setdefault((key, expected), set()).add(task_arn)
            elif key == "ecs:ListTasks":
                tasks = result.get("taskArns")
                if type(tasks) is list:
                    identity = self.request["identity"]
                    pattern = r"arn:aws(?:-[a-z]+)?:ecs:" + re.escape(identity["region"]) + r":" + re.escape(identity["account"]) + r":task/.+"
                    if any(type(x) is not str or not re.fullmatch(pattern, x) for x in tasks): raise GateError("ecs_task_arns_invalid")
                    self.derived_ids.setdefault((key, parameters.get("cluster"), parameters.get("serviceName")), set()).update(tasks)
            elif key == "emr:DescribeStep":
                step = result.get("Step")
                status = step.get("Status") if type(step) is dict else None
                state = status.get("State") if type(status) is dict else status
                if type(step) is dict and step.get("Id") == parameters.get("stepId") and state == "COMPLETED":
                    self._completed_steps.add((parameters.get("clusterId"), parameters.get("stepId")))
            elif key == "s3:HeadObject":
                self._validate_counter_head(parameters, result)
                self._counter_heads[(parameters["bucket"], parameters["key"])] = result
            elif key == "s3:GetBucketLocation":
                location = result.get("LocationConstraint")
                actual_region = "us-east-1" if location in (None, "") else "eu-west-1" if location == "EU" else location
                if actual_region != self.request["identity"]["region"]: raise GateError("s3_bucket_region_mismatch")
                self._verified_bucket_regions[parameters["bucket"]] = actual_region
            elif key == "s3:GetObject" and not native_get:
                context = self._spark_artifacts.get((parameters.get("bucket"), parameters.get("key")))
                if context and context.get("kind") == "spark_manifest": self._validate_spark_manifest(context, result)
                elif context and context.get("kind") == "spark_event_log": self._validate_native_object(parameters, result)
                elif context and context.get("kind") == "spark_derivation_receipt": self._validate_spark_derivation_receipt(context, result)
                elif context and context.get("kind") == "phase6_evidence_manifest": self._validate_phase6_evidence_manifest_response(context, result)
                elif context and context.get("kind") == "phase6_export_object": self._validate_phase6_exported_object(context, result)
                else: self._validate_counter_object(parameters, result)
            self.bytes += len(ephemeral) if type(ephemeral) is bytes else len(json.dumps(result, sort_keys=True, default=str).encode())
            if self.bytes > self.request["bounds"]["maxBytes"]: raise GateError("operation_byte_budget_exceeded")
        self._validate_response_identity(result)
        self._validate_response_scope(key, parameters, result)
        if key == "emr:DescribeStep":
            step = result.get("Step")
            if (type(step) is dict and step.get("Id") == parameters.get("stepId") and
                    type(step.get("Status")) is dict and step["Status"].get("State") == "COMPLETED" and
                    type(result.get("_evidence")) is dict):
                with self._lock:
                    self._completed_step_captures[(parameters["clusterId"], parameters["stepId"])] = {
                        "recipeIndex": recipe_index, "parameters": copy.deepcopy(parameters),
                        "evidence": copy.deepcopy(result["_evidence"]), "step": copy.deepcopy(step)}
        if key in {"emr:ListInstanceFleets", "emr:ListInstances"}:
            _validate_emr_capacity_page(operation, result, self.request["bounds"]["maxRows"])
        if key == "emr:DescribeCluster": self._observed_emr_cluster_ids.add(result["Cluster"]["Id"])
        if key == "sqs:GetQueueAttributes":
            self._queue_attributes[parameters["queueUrl"]] = {"parameters": copy.deepcopy(parameters), "response": copy.deepcopy(result),
                "nativeReceiptSha256": result.get("_evidence", {}).get("sha256") if type(result.get("_evidence")) is dict else hashlib.sha256(json.dumps(result, sort_keys=True, separators=(",", ":")).encode()).hexdigest()}
        for key_name in ("MetricAlarms", "CompositeAlarms", "MetricDataResults", "Services", "Tasks", "Steps", "Clusters", "InstanceFleets", "Instances", "Tables", "DBClusters", "Messages", "QueueAttributes", "Versions", "DeleteMarkers"):
            rows = result.get(key_name)
            if type(rows) is list and len(rows) > self.request["bounds"]["maxRows"]: raise GateError("aws_response_row_limit")
        if recipe["allowPageToken"]:
            native_control = dict(native_control)
            native_control["requestParameters"] = dict(parameters)
            self._response_controls[id(result)] = native_control
        return result

    def _validate_response_identity(self, value):
        account, region = self.request["identity"]["account"], self.request["identity"]["region"]
        if type(value) is dict:
            for key, child in value.items():
                if (str(key).lower().endswith("arn") or str(key).lower().endswith("arns")) and type(child) is str:
                    match = re.fullmatch(r"arn:aws(?:-[a-z]+)?:[^:]+:([^:]*):([^:]*):.+", child)
                    if match and ((match.group(1) and match.group(1) != region) or (match.group(2) and match.group(2) != account)): raise GateError("aws_response_resource_identity_mismatch")
                self._validate_response_identity(child)
        elif type(value) is list:
            for child in value: self._validate_response_identity(child)

    def _validate_response_scope(self, operation, parameters, response):
        if operation == "cloudwatch:DescribeAlarms":
            names = set(parameters.get("names", [])); rows = response.get("MetricAlarms")
            if type(rows) is not list or {row.get("AlarmName") for row in rows if type(row) is dict} != names or len(rows) != len(names): raise GateError("alarm_response_scope_mismatch")
        elif operation == "ecs:DescribeServices":
            rows = response.get("services")
            if type(rows) is not list or {row.get("serviceName") for row in rows if type(row) is dict} != set(parameters.get("services", [])) or any(row.get("clusterArn") != parameters.get("cluster") for row in rows): raise GateError("ecs_service_response_scope_mismatch")
        elif operation == "ecs:DescribeTaskDefinition":
            taskdef = response.get("taskDefinition")
            if type(taskdef) is not dict or taskdef.get("taskDefinitionArn") != parameters.get("taskDefinition"): raise GateError("ecs_task_definition_response_scope_mismatch")
            if parameters.get("taskDefinition") == self.request.get("deployment", {}).get("resources", {}).get("privateOperatorTaskDefinitionArn"):
                resources = self.request["deployment"]["resources"]
                containers = taskdef.get("containerDefinitions")
                expected_image = resources["privateOperatorImageIndexDigest"]
                if (taskdef.get("taskRoleArn") != resources["privateOperatorTaskRoleArn"] or taskdef.get("networkMode") != "awsvpc"
                    or "FARGATE" not in taskdef.get("requiresCompatibilities", []) or type(containers) is not list or len(containers) != 1
                    or containers[0].get("name") != "private-operator"
                    or not re.fullmatch(r"[0-9]{12}\.dkr\.ecr\.[a-z0-9-]+\.amazonaws\.com/[A-Za-z0-9._/-]+@sha256:" + re.escape(expected_image), containers[0].get("image", ""))):
                    raise GateError("private_operator_task_definition_role_image_or_network_mismatch")
                platform = taskdef.get("runtimePlatform", {})
                if platform and (platform.get("operatingSystemFamily") != "LINUX" or platform.get("cpuArchitecture") != "X86_64"):
                    raise GateError("private_operator_runtime_platform_mismatch")
                secrets = containers[0].get("secrets", [])
                expected_secret = _private_operator_secret_value_from(resources)
                if type(secrets) is not list or {x.get("name"): x.get("valueFrom") for x in secrets if type(x) is dict} != {self.request["smoke"]["tokenEnv"]: expected_secret}:
                    raise GateError("private_operator_auth_secret_binding_mismatch")
        elif operation == "ecs:RunTask":
            tasks = response.get("tasks")
            if type(tasks) is not list or len(tasks) != 1 or type(tasks[0]) is not dict or response.get("failures"):
                raise GateError("private_operator_run_task_response_shape_invalid")
        elif operation == "ecs:DescribeTasks" and parameters.get("serviceName") is None:
            tasks = response.get("tasks")
            if type(tasks) is not list or len(tasks) != 1 or type(tasks[0]) is not dict or tasks[0].get("taskArn") != parameters.get("tasks", [None])[0] or tasks[0].get("clusterArn") != parameters.get("cluster"):
                raise GateError("private_operator_describe_task_response_scope_mismatch")
            if tasks[0].get("taskDefinitionArn") != self.request["deployment"]["resources"]["privateOperatorTaskDefinitionArn"]:
                raise GateError("private_operator_task_definition_changed")
        elif operation == "ecs:StopTask":
            task = response.get("task")
            if type(task) is not dict or task.get("taskArn") != parameters.get("task") or task.get("clusterArn") != parameters.get("cluster"):
                raise GateError("private_operator_stop_task_response_scope_mismatch")
        elif operation == "emr:DescribeCluster":
            cluster = response.get("Cluster")
            if type(cluster) is not dict or cluster.get("Id") != parameters.get("clusterId"): raise GateError("emr_cluster_response_scope_mismatch")
        elif operation in {"emr:ListInstanceFleets", "emr:ListInstances"}:
            selected = self.request.get("deployment", {}).get("resources", {}).get("emrClusterId")
            if not selected or parameters.get("clusterId") != selected:
                raise GateError("emr_capacity_cluster_not_request_bound")
        elif operation == "emr:DescribeStep":
            step = response.get("Step")
            if type(step) is not dict or step.get("Id") != parameters.get("stepId"): raise GateError("emr_step_response_scope_mismatch")
        elif operation == "logs:GetLogEvents":
            events = response.get("events")
            if type(events) is not list or len(events) > parameters["limit"]: raise GateError("log_event_response_shape_or_limit")
            for event in events:
                if type(event) is not dict or type(event.get("timestamp")) is not int or not parameters["startTime"] <= event["timestamp"] <= parameters["endTime"]:
                    raise GateError("log_event_time_or_shape_outside_request")
        elif operation == "s3:ListObjectVersions":
            rows = response.get("Versions")
            if (type(rows) is not list or len(rows) > parameters["maxKeys"]
                    or any(type(row) is not dict or type(row.get("Key")) is not str
                           or not row["Key"].startswith(parameters["prefix"])
                           or type(row.get("VersionId")) is not str or not row["VersionId"]
                           for row in rows)):
                raise GateError("s3_version_listing_response_scope_or_bound_mismatch")
            seen = set()
            for row in rows:
                pair = (row["Key"], row["VersionId"])
                if pair in seen: raise GateError("s3_version_listing_duplicate_response_version")
                seen.add(pair)
        elif operation == "dynamodb:DescribeTable":
            table = response.get("Table")
            if type(table) is not dict or table.get("TableName") != parameters.get("tableName"): raise GateError("dynamodb_table_response_scope_mismatch")
        elif operation == "neptune:DescribeDBClusters":
            clusters = response.get("DBClusters")
            if type(clusters) is not list or {row.get("DBClusterIdentifier") for row in clusters if type(row) is dict} != {parameters.get("dbClusterIdentifier")}: raise GateError("neptune_response_scope_mismatch")
        elif operation == "s3vectors:GetIndex":
            if response.get("vectorBucketName") != parameters.get("vectorBucketName") or response.get("indexName") != parameters.get("indexName"): raise GateError("vector_index_response_scope_mismatch")
        elif operation == "sqs:GetQueueAttributes":
            attrs = response.get("Attributes")
            queue = re.fullmatch(r"https://sqs\.([a-z0-9-]+)\.amazonaws\.com/(\d{12})/([^/]+)", parameters.get("queueUrl", ""))
            arn = attrs.get("QueueArn") if type(attrs) is dict else None
            if not queue or arn != f"arn:aws:sqs:{queue.group(1)}:{queue.group(2)}:{queue.group(3)}": raise GateError("sqs_queue_response_scope_mismatch")

    def run_parallel(self, calls):
        """Run already approved recipes with one shared call/deadline/byte budget."""
        if type(calls) is not list or not calls or len(calls) > self.request["bounds"]["maxRows"]: raise GateError("parallel_call_batch_bound")
        cap = min(self.request["bounds"]["maxConcurrency"], len(calls))
        outputs = [None] * len(calls)
        def invoke(index, call):
            if type(call) is not dict or set(call) != {"recipeIndex", "parameters"} or type(call["recipeIndex"]) is not int or not 0 <= call["recipeIndex"] < len(self.request["recipes"]): raise GateError("parallel_recipe_reference_invalid")
            recipe = self.request["recipes"][call["recipeIndex"]]
            return self.aws(recipe["service"], recipe["operation"], call["parameters"], recipe_index=call["recipeIndex"])
        with ThreadPoolExecutor(max_workers=cap) as pool:
            futures = {pool.submit(invoke, i, call): i for i, call in enumerate(calls)}
            for future in as_completed(futures): outputs[futures[future]] = future.result()
        return outputs

    def http(self, method, path, payload=None, *, idempotency_key=None):
        if method not in ("GET", "POST") or not isinstance(path, str) or not path.startswith("/") or ".." in path.split("/"): raise GateError("http_target_invalid")
        operation = "https:query" if method == "POST" and path == "/v1/query" else "https:evidence" if method == "GET" and path.endswith("/evidence") else "https:job-result" if method == "GET" and (path.startswith("/v1/jobs/") or path.startswith("/v1/query-results/")) else None
        if operation is None or operation not in self.allowed or not ({"smoke", "http_workload"} & set(self.request["actions"])): raise GateError("http_operation_not_approved")
        if method == "POST" and idempotency_key is None: raise GateError("post_requires_explicit_idempotency_key")
        if method == "POST" and (type(idempotency_key) is not str or not re.fullmatch(re.escape(self.request["runId"]) + r":[A-Za-z0-9._:-]{1,100}", idempotency_key)): raise GateError("idempotency_key_not_run_bound")
        permitted = self.request["http"]["paths"]
        path_allowed = path in permitted
        for pattern in permitted:
            if pattern == "/v1/jobs/{jobId}" and path.startswith("/v1/jobs/") and re.fullmatch(r"job-[0-9a-f-]{36}", path.rsplit("/", 1)[-1]): path_allowed = True
            if pattern == "/v1/query-results/{queryId}" and path.startswith("/v1/query-results/") and re.fullmatch(r"query:[a-z][a-z0-9_-]{0,31}:[0-9a-f]{64}", path.rsplit("/", 1)[-1]): path_allowed = True
            if pattern == "/v1/queries/{queryId}/evidence" and re.fullmatch(r"/v1/queries/query:[a-z][a-z0-9_-]{0,31}:[0-9a-f]{64}/evidence", path): path_allowed = True
        if not path_allowed: raise GateError("http_path_not_approved")
        if self._deployment_result is None: self.verify_deployment()
        if self._identity_result is None: self.verify_identity()
        self._charge()
        self.external_calls_started = True
        result = self.adapter.http(method, path, payload, idempotency_key=idempotency_key)
        if type(result) is not dict or set(result) != {"status", "body", "latencySeconds"} or type(result["status"]) is not int: raise GateError("http_response_malformed")
        body = result["body"]
        if type(body) is bytes: self.bytes += len(body); body = body.decode("utf-8")
        if self.bytes > self.request["bounds"]["maxBytes"]: raise GateError("operation_byte_budget_exceeded")
        try: parsed = json.loads(body) if isinstance(body, str) else body
        except (ValueError, UnicodeDecodeError):
            raw = body.encode("utf-8", errors="replace") if isinstance(body, str) else bytes(body) if isinstance(body, (bytes, bytearray)) else b""
            parsed = {"nonJsonBodyRedacted": True, "bytes": len(raw), "sha256": hashlib.sha256(raw).hexdigest()}
        return {"status": result["status"], "body": parsed, "latencySeconds": result["latencySeconds"], "bodySha256": hashlib.sha256(body.encode() if isinstance(body, str) else json.dumps(body, sort_keys=True).encode()).hexdigest()}

    def _smoke_http(self, method, path, payload=None, *, idempotency_key=None):
        result = self.http(method, path, payload, idempotency_key=idempotency_key)
        if not 200 <= result["status"] < 300: raise GateError("smoke_http_status_" + str(result["status"]))
        if type(result["body"]) is not dict: raise GateError("smoke_http_json_object_required")
        return result["body"]

    def next_page_parameters(self, response, recipe_index):
        """Return the next bounded request params for a response, or None at terminal page.

        Native cursor values are kept in this Session's transient response-control cache;
        they are never added to the redacted response mapping or evidence artifacts.
        """
        if type(recipe_index) is not int or not 0 <= recipe_index < len(self.request["recipes"]):
            raise GateError("aws_page_recipe_index_invalid")
        recipe = self.request["recipes"][recipe_index]
        if not recipe["allowPageToken"] or type(response) is not dict:
            raise GateError("aws_page_continuation_not_approved")
        control = self._response_controls.pop(id(response), {})
        token_key = next((k for k in ("nextToken", "NextToken", "next_token", "nextForwardToken", "nextBackwardToken", "Marker", "NextMarker", "nextMarker", "marker") if isinstance(response.get(k), str) and response.get(k)), None)
        token = response.get(token_key) if token_key else control.get("pageToken")
        if not token:
            return None
        output_key = token_key or control.get("pageOutputKey")
        input_key = control.get("pageInputKey") or ("Marker" if output_key in ("NextMarker", "nextMarker", "marker", "Marker") else "nextToken")
        request_parameters = control.get("requestParameters", recipe["parameters"])
        sent_token = request_parameters.get(input_key)
        recipe_key = f"{recipe_index}:{recipe['service']}:{recipe['operation']}"
        issued = self.issued_tokens.get(recipe_key, set())
        if token not in issued:
            raise GateError("aws_page_token_not_response_issued")
        if token == sent_token:
            issued.discard(token)
            return None
        page_limit = min(recipe["maxPages"], recipe["maxCalls"])
        if self.recipe_pages.get(recipe_key, 0) >= page_limit or self.pages >= self.request["bounds"]["maxPages"]:
            raise GateError("aws_page_cap")
        parameters = dict(recipe["parameters"])
        parameters[input_key] = token
        return parameters

    def collect(self):
        observations = {}
        measurements = []
        incomplete = False
        deployment = self.verify_deployment() if "collect_deployment" in self.request["actions"] else None
        for recipe_index, recipe in enumerate(self.request["recipes"]):
            action, service, operation, params = (recipe[k] for k in ("action", "service", "operation", "parameters"))
            if action == "verify_identity": continue
            if action not in self.request["actions"] or action not in {"collect_alarms", "collect_service_events", "collect_logs", "collect_service_metrics", "collect_emr", "collect_storage", "collect_metrics", "read_dlq", "describe_execution"}: continue
            if service == "s3" and operation == "ListObjectVersions":
                continue  # Native A/B listings are consumed only by the completed-step adapter.
            if service == "s3" and operation in ("HeadObject", "GetObject"):
                continue  # exact counter object path is derived only by read_counter_report()
            if service == "emr" and operation == "DescribeStep":
                plan = self.request.get("experiment", {}).get("plan", {}) if type(self.request.get("experiment")) is dict else {}
                rows = plan.get("jobRuns", []) if type(plan) is dict else []
                if rows:
                    step_ids = [step for (cluster_id, step), (_launch_index, _idx) in self._submitted_steps.items() if cluster_id == params.get("clusterId")]
                else:
                    step_ids = sorted(self.derived_ids.get(("emr:AddJobFlowSteps", params.get("clusterId")), set()))
                if not step_ids: continue
                for step_id in step_ids:
                    value = self.aws(service, operation, {"clusterId": params["clusterId"], "stepId": step_id}, recipe_index=recipe_index)
                    observations.setdefault(action, []).append(value)
                continue
            value = self.aws(service, operation, params, recipe_index=recipe_index)
            observations.setdefault(action, []).append(value)
            measurements.extend(_native_measurements(recipe, value, self.request.get("experiment"), self._now_utc()))
            if not recipe["allowPageToken"]: continue
            while True:
                try: params = self.next_page_parameters(value, recipe_index)
                except GateError as exc:
                    if str(exc) == "aws_page_cap": incomplete = True; break
                    raise
                if params is None: break
                try: value = self.aws(service, operation, params, recipe_index=recipe_index)
                except GateError as exc:
                    if str(exc) in ("aws_page_cap", "operation_budget_exceeded", "aws_recipe_call_cap"):
                        incomplete = True; break
                    raise
                observations[action].append(value)
                measurements.extend(_native_measurements(recipe, value, self.request.get("experiment"), self._now_utc()))
        head_indices = [i for i, r in enumerate(self.request["recipes"]) if r["service"] == "s3" and r["operation"] == "HeadObject" and r["action"] == "collect_emr" and r["parameters"].get("key") == "$counterOutput"]
        get_indices = [i for i, r in enumerate(self.request["recipes"]) if r["service"] == "s3" and r["operation"] == "GetObject" and r["action"] == "collect_emr" and r["parameters"].get("key") == "$counterOutput"]
        if head_indices or get_indices:
            plan = self.request.get("experiment", {}).get("plan", {}) if type(self.request.get("experiment")) is dict else {}
            rows = plan.get("jobRuns", []) if type(plan) is dict else []
            if rows:
                if len(head_indices) != len(rows) or len(get_indices) != len(rows): raise GateError("hadoop_counter_recipe_pair_invalid")
                selected = [(i, row) for i, row in enumerate(rows)]
            else:
                if len(head_indices) != 1 or len(get_indices) != 1: raise GateError("hadoop_counter_recipe_pair_invalid")
                selected = [(None, {})]
            cluster = self.request["deployment"]["resources"].get("emrClusterId")
            for run_index, row in selected:
                submit_index = row.get("hadoopSubmitRecipeIndex")
                step_ids = [step for (cluster_id, step), (launch_index, _idx) in self._submitted_steps.items() if cluster_id == cluster and (submit_index is None or launch_index == submit_index)]
                for step_id in step_ids:
                    counter = self.read_counter_report(step_id=step_id, head_recipe_index=head_indices[run_index or 0], get_recipe_index=get_indices[run_index or 0], job_run_index=run_index)
                    observations.setdefault("collect_emr_counters", []).append(counter)
                    measurements.extend(counter["measurements"][key] | {"metric": key, "source": "s3:GetObject", "resource": counter["objectVersionId"], "nativeReceiptSha256": counter["nativeReceiptSha256"], "atUtc": self._now_utc()} for key in counter["measurements"])
        spark_manifest_head = [i for i, r in enumerate(self.request["recipes"]) if r["service"] == "s3" and r["operation"] == "HeadObject" and r["parameters"].get("key") == "$sparkNativeManifest"]
        spark_manifest_get = [i for i, r in enumerate(self.request["recipes"]) if r["service"] == "s3" and r["operation"] == "GetObject" and r["parameters"].get("key") == "$sparkNativeManifest"]
        spark_event_head = [i for i, r in enumerate(self.request["recipes"]) if r["service"] == "s3" and r["operation"] == "HeadObject" and r["parameters"].get("key") == "$sparkEventLog"]
        spark_event_get = [i for i, r in enumerate(self.request["recipes"]) if r["service"] == "s3" and r["operation"] == "GetObject" and r["parameters"].get("key") == "$sparkEventLog"]
        spark_derivation_head = [i for i, r in enumerate(self.request["recipes"]) if r["service"] == "s3" and r["operation"] == "HeadObject" and r["parameters"].get("key") == "$sparkDerivationReceipt"]
        spark_derivation_get = [i for i, r in enumerate(self.request["recipes"]) if r["service"] == "s3" and r["operation"] == "GetObject" and r["parameters"].get("key") == "$sparkDerivationReceipt"]
        phase6_evidence_groups = {
            "manifest": ([i for i, r in enumerate(self.request["recipes"]) if r["service"] == "s3" and r["operation"] == "HeadObject" and r["parameters"].get("key") == "$phase6EvidenceManifest"],
                          [i for i, r in enumerate(self.request["recipes"]) if r["service"] == "s3" and r["operation"] == "GetObject" and r["parameters"].get("key") == "$phase6EvidenceManifest"]),
            "graph_inventory": ([i for i, r in enumerate(self.request["recipes"]) if r["service"] == "s3" and r["operation"] == "HeadObject" and r["parameters"].get("key") == "$phase4GraphInventoryEvidence"],
                                [i for i, r in enumerate(self.request["recipes"]) if r["service"] == "s3" and r["operation"] == "GetObject" and r["parameters"].get("key") == "$phase4GraphInventoryEvidence"]),
            "resolution": ([i for i, r in enumerate(self.request["recipes"]) if r["service"] == "s3" and r["operation"] == "HeadObject" and r["parameters"].get("key") == "$phase5ResolutionEvidence"],
                           [i for i, r in enumerate(self.request["recipes"]) if r["service"] == "s3" and r["operation"] == "GetObject" and r["parameters"].get("key") == "$phase5ResolutionEvidence"]),
        }
        if any((spark_manifest_head, spark_manifest_get, spark_event_head, spark_event_get)):
            plan = self.request.get("experiment", {}).get("plan", {}) if type(self.request.get("experiment")) is dict else {}
            rows = plan.get("jobRuns", []) if type(plan) is dict else []
            count = len(rows) if rows else 1
            resources = self.request["deployment"]["resources"]
            template_mode = PHASE6_HOST_REQUEST_MAP_KEY in resources or PHASE6_TEMPLATE_DOCUMENT_MAP_KEY in resources
            required_groups = (spark_manifest_head, spark_manifest_get, spark_event_head, spark_event_get)
            if not all(len(group) == count for group in required_groups): raise GateError("spark_event_log_recipe_pair_invalid")
            if template_mode and not all(len(group) == count for group in (spark_derivation_head, spark_derivation_get)):
                raise GateError("phase6_derivation_receipt_recipes_required")
            if template_mode and any(len(group) != count for pair in phase6_evidence_groups.values() for group in pair):
                raise GateError("phase6_phase4_evidence_recipes_required")
            if not template_mode and (spark_derivation_head or spark_derivation_get):
                raise GateError("phase6_derivation_receipt_unexpected_without_templates")
            cluster = self.request["deployment"]["resources"].get("emrClusterId")
            for run_index in range(count):
                row = rows[run_index] if rows else {}
                submit_index = row.get("sparkSubmitRecipeIndex")
                step_ids = [step for (cluster_id, step), (launch_index, _idx) in self._submitted_steps.items() if cluster_id == cluster and (submit_index is None or launch_index == submit_index)]
                for step_id in step_ids:
                    spark_result = self.read_spark_event_log(step_id=step_id, manifest_head_recipe_index=spark_manifest_head[run_index],
                    manifest_get_recipe_index=spark_manifest_get[run_index], event_head_recipe_index=spark_event_head[run_index], event_get_recipe_index=spark_event_get[run_index], job_run_index=run_index if rows else None,
                    derivation_head_recipe_index=spark_derivation_head[run_index] if template_mode else None,
                    derivation_get_recipe_index=spark_derivation_get[run_index] if template_mode else None,
                    phase4_evidence_recipe_indices={name: (pair[0][run_index], pair[1][run_index])
                        for name, pair in phase6_evidence_groups.items()} if template_mode else None)
                observations.setdefault("collect_spark_event_log", []).append(spark_result)
                if spark_result["status"] != "COMPLETE": incomplete = True
                measurements.extend(value | {"metric": name, "source": "spark:eventlog", "resource": spark_result["applicationId"],
                    "nativeReceiptSha256": spark_result["eventLogReceiptSha256"], "atUtc": self._now_utc()} for name, value in spark_result["measurements"].items())
        if "collect_service_metrics" in self.request["actions"]:
            service_metrics = self.collect_service_metrics()
            observations["collect_service_metrics"] = [service_metrics]
            if service_metrics["status"] != "COMPLETE": incomplete = True
            for row in service_metrics["tasks"]:
                for metric_name, series in row["metrics"].items():
                    measurements.extend({"metric": metric_name, **sample, "source": "https://<verified-role>.scholarchain.internal:8080/metrics", "resource": row["taskArnSha256"], "nativeReceiptSha256": row["bodySha256"], "atUtc": service_metrics["capturedAtUtc"]} for sample in series)
        if not observations: raise GateError("no_bound_collection_recipes")
        if deployment is not None:
            for role, details in deployment["roles"].items():
                for field, metric in (("desiredCount", "ecs_desired_tasks"), ("runningCount", "ecs_running_tasks"), ("pendingCount", "ecs_pending_tasks")):
                    measurements.append({"metric": metric, "value": details[field], "status": "OBSERVED", "source": "ecs:DescribeServices", "resource": details["serviceName"], "atUtc": self._now_utc()})
        status = "INCOMPLETE" if incomplete else "PARTIAL" if deployment is None else "COLLECTED"
        return {"status": status, "deploymentVerification": deployment, "observations": observations, "measurements": measurements, "calls": self.calls}

    def _service_metric_recipe(self, operation, base_parameters):
        matches = [i for i, recipe in enumerate(self.request["recipes"]) if recipe["action"] == "collect_deployment" and recipe["service"] == "ecs" and recipe["operation"] == operation and recipe["parameters"] == base_parameters]
        if len(matches) != 1: raise GateError("service_metrics_ecs_recipe_ambiguous")
        index = matches[0]; recipe = self.request["recipes"][index]
        if self.recipe_counts.get(f"{index}:ecs:{operation}", 0) >= recipe["maxCalls"]: raise GateError("service_metrics_ecs_refresh_call_cap")
        return index

    @staticmethod
    def _task_private_ipv4(task):
        addresses = []
        for attachment in task.get("attachments", []) if type(task) is dict and type(task.get("attachments")) is list else []:
            details = attachment.get("details") if type(attachment) is dict else None
            for item in details if type(details) is list else []:
                if type(item) is dict and item.get("name") in ("privateIPv4Address", "privateIpv4Address") and type(item.get("value")) is str:
                    try: address = ipaddress.ip_address(item["value"])
                    except ValueError: continue
                    if address.version == 4 and address.is_private and not address.is_loopback and not address.is_link_local and not address.is_multicast:
                        addresses.append(str(address))
        return sorted(set(addresses))

    def collect_service_metrics(self, roles=None):
        """Take a native-source-bound, task-pinned metrics snapshot from fixed private service routes."""
        if "collect_service_metrics" not in self.request["actions"]: raise GateError("service_metrics_not_approved")
        resources = self.request["deployment"]["resources"]
        try: declared_roles = json.loads(resources["serviceMetricsRoles"], object_pairs_hook=_unique_pairs, parse_constant=_bad_constant)
        except Exception: raise GateError("service_metrics_roles_invalid") from None
        selected = declared_roles if roles is None else roles
        if type(selected) is not list or not selected or any(type(role) is not str for role in selected) or len(set(selected)) != len(selected) or any(role not in declared_roles for role in selected):
            raise GateError("service_metrics_role_scope_invalid")
        deployment = self.verify_deployment()
        if deployment.get("status") != "VERIFIED": raise GateError("service_metrics_deployment_not_verified")
        tasks_out = []; services_out = []; incomplete = False
        for role in selected:
            service_name = resources[role + "ServiceName"]
            cluster = resources["ecsClusterArn"]
            try:
                service_idx = self._service_metric_recipe("DescribeServices", {"cluster": cluster, "services": [service_name]})
                list_idx = self._service_metric_recipe("ListTasks", {"cluster": cluster, "serviceName": service_name})
                td_idx = self._service_metric_recipe("DescribeTaskDefinition", {"taskDefinition": resources[role + "TaskDefinitionArn"]})
                tasks_idx = self._service_metric_recipe("DescribeTasks", {"cluster": cluster, "serviceName": service_name})
                service_response = self.aws("ecs", "DescribeServices", self.request["recipes"][service_idx]["parameters"], recipe_index=service_idx)
                service = service_response.get("services", [None])[0]
                if type(service) is not dict or service.get("serviceName") != service_name or service.get("clusterArn") != cluster or service.get("taskDefinition") != resources[role + "TaskDefinitionArn"]:
                    raise GateError("service_metrics_service_identity_mismatch")
                registry = service.get("serviceRegistries")
                if type(registry) is not list or len(registry) != 1 or registry[0].get("registryArn") != resources.get(role + "ServiceDiscoveryArn"):
                    raise GateError("service_metrics_registry_not_task_bound")
                desired, running = service.get("desiredCount"), service.get("runningCount")
                if type(desired) is not int or type(running) is not int or desired < 0 or running < 0 or running > desired:
                    raise GateError("service_metrics_ecs_counts_invalid")
                if running != desired or service.get("pendingCount") != 0: incomplete = True
                service_receipt = service_response.get("_evidence", {}).get("sha256") if type(service_response.get("_evidence")) is dict else hashlib.sha256(json.dumps(service_response, sort_keys=True, separators=(",", ":")).encode()).hexdigest()
                services_out.append({"role": role, "desiredCount": desired, "runningCount": running,
                    "pendingCount": service.get("pendingCount"), "taskDefinitionArn": service.get("taskDefinition"),
                    "physicalTables": copy.deepcopy(self._metrics_role_configs.get(role, {}).get("physicalTables", {})),
                    "nativeReceiptSha256": service_receipt})
                list_recipe = self.request["recipes"][list_idx]
                list_params = dict(list_recipe["parameters"])
                task_arns = []; list_response = self.aws("ecs", "ListTasks", list_params, recipe_index=list_idx)
                task_arns.extend(list_response.get("taskArns", []) if type(list_response.get("taskArns")) is list else [])
                while True:
                    if not list_recipe["allowPageToken"]: break
                    next_params = self.next_page_parameters(list_response, list_idx)
                    if next_params is None: break
                    list_response = self.aws("ecs", "ListTasks", next_params, recipe_index=list_idx)
                    task_arns.extend(list_response.get("taskArns", []) if type(list_response.get("taskArns")) is list else [])
                if not task_arns or len(task_arns) > min(self.request["bounds"]["maxRows"], 100):
                    raise GateError("service_metrics_task_list_empty_or_overbound")
                td_response = self.aws("ecs", "DescribeTaskDefinition", self.request["recipes"][td_idx]["parameters"], recipe_index=td_idx)
                td = td_response.get("taskDefinition")
                containers = td.get("containerDefinitions") if type(td) is dict else None
                if type(td) is not dict or td.get("taskDefinitionArn") != resources[role + "TaskDefinitionArn"] or type(containers) is not list or len(containers) != 1:
                    raise GateError("service_metrics_task_definition_invalid")
                container = containers[0]
                if container.get("name") != role or container.get("image") != self.request["deployment"]["images"][role]:
                    raise GateError("service_metrics_container_image_mismatch")
                ports = container.get("portMappings")
                if type(ports) is not list or not any(type(p) is dict and p.get("containerPort") == 8080 and p.get("protocol", "tcp").lower() == "tcp" for p in ports):
                    raise GateError("service_metrics_container_port_unverified")
                env = {item.get("name"): item.get("value") for item in container.get("environment", []) if type(item) is dict}
                config_text = env.get("SCHOLARCHAIN_PRODUCTION_CONFIG_JSON")
                expected_config_sha = deployment["roles"][role]["configSha256"]
                if type(config_text) is not str or hashlib.sha256(config_text.encode()).hexdigest() != expected_config_sha or env.get("SCHOLARCHAIN_SERVICE_ROLE") != role:
                    raise GateError("service_metrics_runtime_config_mismatch")
                runtime_config = json.loads(config_text)["scholarchain"]["production"]
                service_runtime = self._metrics_role_configs.get(role, {})
                if runtime_config.get("port") != 8080 or service_runtime.get("port") != 8080 or service_runtime.get("tlsServerConfigured") is not True or service_runtime.get("bindHost") in ("127.0.0.1", "localhost", "::1"):
                    raise GateError("service_metrics_tls_listener_unverified")
                expected_digest = self.request["deployment"]["images"][role].rsplit("@", 1)[1]
                current_tasks = []
                for offset in range(0, len(task_arns), 10):
                    chunk = task_arns[offset:offset + 10]
                    if self.recipe_counts.get(f"{tasks_idx}:ecs:DescribeTasks", 0) >= self.request["recipes"][tasks_idx]["maxCalls"]:
                        raise GateError("service_metrics_describe_tasks_call_cap")
                    task_params = {"cluster": cluster, "tasks": chunk, "serviceName": service_name}
                    response = self.aws("ecs", "DescribeTasks", task_params, recipe_index=tasks_idx)
                    rows = response.get("tasks")
                    if type(rows) is not list: raise GateError("service_metrics_tasks_response_invalid")
                    current_tasks.extend(rows)
                if len(current_tasks) != len(task_arns): raise GateError("service_metrics_task_snapshot_incomplete")
                if current_tasks and (len(current_tasks) != running): incomplete = True
                ips_by_task = []
                for task in current_tasks:
                    if type(task) is not dict or task.get("taskDefinitionArn") != resources[role + "TaskDefinitionArn"] or task.get("lastStatus") != "RUNNING" or type(task.get("containers")) is not list or len(task["containers"]) != 1 or task["containers"][0].get("name") != role or task["containers"][0].get("imageDigest") != expected_digest or task.get("healthStatus") == "UNHEALTHY":
                        incomplete = True; continue
                    ips = self._task_private_ipv4(task)
                    if len(ips) != 1: incomplete = True; continue
                    ips_by_task.append((task, ips[0]))
                for task, ip in ips_by_task:
                    host = role + ".scholarchain.internal"
                    self._charge()
                    self.external_calls_started = True
                    response = self.adapter.http_metrics(host=host, port=8080, task_ip=ip, expected_ips=[value for _task, value in ips_by_task],
                        token_env=self.request["smoke"]["tokenEnv"], max_bytes=self.request["bounds"]["maxBytes"] - self.bytes, timeout_seconds=self.request["bounds"]["timeoutSeconds"], deadline=self.budget.deadline,
                        ca_file=resources.get("serviceMetricsCaFile"), ca_sha256=resources.get("serviceMetricsCaSha256"))
                    if type(response) is not dict or set(response) != {"status", "body", "bodySha256", "latencySeconds"} or type(response.get("status")) is not int:
                        raise GateError("service_metrics_http_response_invalid")
                    body = response["body"]
                    if type(body) is bytes: text_body = body.decode("utf-8", errors="strict"); body_bytes = body
                    elif type(body) is str: text_body = body; body_bytes = body.encode("utf-8")
                    else: raise GateError("service_metrics_http_body_invalid")
                    self.bytes += len(body_bytes)
                    if self.bytes > self.request["bounds"]["maxBytes"]: raise GateError("operation_byte_budget_exceeded")
                    body_sha = hashlib.sha256(body_bytes).hexdigest()
                    if body_sha != response["bodySha256"]: raise GateError("service_metrics_body_sha_mismatch")
                    parsed = parse_service_metrics(text_body, max_lines=self.request["bounds"]["maxRows"], max_samples=self.request["bounds"]["maxRows"])
                    if response["status"] != 200 or parsed["status"] != "COMPLETE": incomplete = True
                    for metric_series in parsed["measurements"].values():
                        for sample in metric_series:
                            if "role" in sample["labels"] and sample["labels"]["role"] != role: raise GateError("service_metrics_role_label_mismatch")
                    task_hash = hashlib.sha256(task["taskArn"].encode()).hexdigest()
                    tasks_out.append({"role": role, "taskArnSha256": task_hash, "taskDefinitionArn": task["taskDefinitionArn"],
                        "imageDigest": expected_digest, "configSha256": expected_config_sha, "privateAddressSha256": hashlib.sha256(ip.encode()).hexdigest(),
                        "bodySha256": body_sha, "latencySeconds": response["latencySeconds"], "metrics": parsed["measurements"], "unknownMetrics": parsed["unknownMetrics"]})
            except GateError:
                incomplete = True
                continue
        return {"schema": "scholarchain.service-metrics.v1", "status": "INCOMPLETE" if incomplete or not tasks_out else "COMPLETE",
            "capturedAtUtc": self._now_utc(), "services": services_out, "tasks": tasks_out, "calls": self.calls,
            "metricSemantics": "Per-task native cumulative counters/gauges; compare only same task and label series across snapshots. Latency sum/request-count deltas yield means, never p95."}

    def _now_utc(self):
        return datetime.fromtimestamp(self.wall_clock(), timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")

    def verify_deployment(self):
        if self._deployment_result is not None: return copy.deepcopy(self._deployment_result)
        if "collect_deployment" not in self.request["actions"]: raise GateError("full_deployment_verification_not_approved")
        if self._verifying_deployment: raise GateError("recursive_deployment_verification")
        self._verifying_deployment = True
        try:
            resources = self.request["deployment"]["resources"]
            manifest = {"roles": {role: {"cluster_arn": resources["ecsClusterArn"], "service_name": resources[role + "ServiceName"], "task_definition_arn": resources[role + "TaskDefinitionArn"]} for role in ROLES}}
            integration = self.adapter.integration if isinstance(self.adapter, RealAdapter) else _load_integration()
            snapshot = integration.collect_ecs_snapshot(manifest=manifest,
                executor=lambda *, operation, parameters, deadline: self.aws("ecs", operation, parameters),
                deadline=self.budget.deadline, clock=self.clock)
            calls = snapshot.get("calls")
            if type(calls) is not list or len(calls) != 28: raise GateError("seven_role_ecs_snapshot_incomplete")
            roles_out = {}; config_hashes = {}; semantic_capability = None; metrics_role_configs = {}
            for idx, role in enumerate(ROLES):
                start = idx * 3
                service = calls[start]["response"].get("services", [None])[0]
                task_arns = calls[start + 1]["response"].get("taskArns")
                taskdef = calls[start + 2]["response"].get("taskDefinition")
                tasks = calls[21 + idx]["response"].get("tasks")
                expected_td = resources[role + "TaskDefinitionArn"]
                expected_img = self.request["deployment"]["images"][role]
                expected_digest = expected_img.rsplit("@", 1)[1]
                if type(service) is not dict or service.get("serviceName") != resources[role + "ServiceName"] or service.get("clusterArn") != resources["ecsClusterArn"] or service.get("taskDefinition") != expected_td or service.get("status") != "ACTIVE": raise GateError("ecs_service_identity_or_revision_mismatch_" + role)
                desired, running, pending = service.get("desiredCount"), service.get("runningCount"), service.get("pendingCount")
                if type(desired) is not int or desired < 1 or running != desired or pending != 0 or type(task_arns) is not list or len(task_arns) != desired: raise GateError("ecs_service_not_stable_" + role)
                if type(taskdef) is not dict or taskdef.get("taskDefinitionArn") != expected_td: raise GateError("ecs_task_definition_revision_mismatch_" + role)
                containers = taskdef.get("containerDefinitions")
                if type(containers) is not list or len(containers) != 1 or containers[0].get("name") != role or containers[0].get("image") != expected_img: raise GateError("ecs_task_definition_image_mismatch_" + role)
                env_rows = containers[0].get("environment")
                if type(env_rows) is not list: raise GateError("ecs_task_definition_environment_missing_" + role)
                env = {item.get("name"): item.get("value") for item in env_rows if type(item) is dict}
                config_text = env.get("SCHOLARCHAIN_PRODUCTION_CONFIG_JSON")
                if env.get("SCHOLARCHAIN_SERVICE_ROLE") != role or type(config_text) is not str: raise GateError("ecs_task_definition_config_missing_" + role)
                config_hashes[role] = hashlib.sha256(config_text.encode()).hexdigest()
                try: production = json.loads(config_text)["scholarchain"]["production"]
                except Exception: raise GateError("production_config_invalid_" + role) from None
                runtime = production.get("runtime")
                if type(runtime) is not dict or production.get("role") != role or runtime.get("accountId") != self.request["identity"]["account"] or runtime.get("runId") != resources["applicationRunId"] or runtime.get("applicationSourceRevision") != resources["applicationSourceRevision"] or runtime.get("applicationSourceKind") != resources["applicationSourceKind"] or runtime.get("applicationCandidateContentSha256") != resources["applicationCandidateContentSha256"] or runtime.get("applicationArtifactSha256") != resources["applicationArtifactSha256"] or runtime.get("taskRoleArn") != resources[role + "TaskRoleArn"]: raise GateError("production_config_identity_mismatch_" + role)
                if production.get("region") != self.request["identity"]["region"]: raise GateError("production_config_region_mismatch_" + role)
                tls_config = runtime.get("tls")
                physical_tables = production.get("physicalTables")
                physical_tables_safe = {}
                if (type(physical_tables) is dict and set(physical_tables) == PHYSICAL_TABLE_ALIASES
                    and all(type(alias) is str and type(name) is str and re.fullmatch(r"[A-Za-z0-9_.-]{3,255}", name) and ".." not in name for alias, name in physical_tables.items())
                    and len(set(physical_tables.values())) == len(physical_tables)):
                    physical_tables_safe = dict(physical_tables)
                metrics_role_configs[role] = {"port": production.get("port"), "bindHost": production.get("bindHost"),
                    "tlsServerConfigured": type(tls_config) is dict and bool(tls_config.get("serverKeyStore") or tls_config.get("serverKeyStoreBase64EnvironmentName")),
                    "physicalTables": physical_tables_safe}
                if role == "worker":
                    settings = production.get("embeddingSettings")
                    storage_config = runtime.get("storage")
                    semantic_capability = {
                        "enabled": runtime.get("enableSemanticChunkIngestion"),
                        "miniLm": copy.deepcopy(runtime.get("miniLm")) if type(runtime.get("miniLm")) is dict else None,
                        "sourceId": runtime.get("sourceId"),
                        "runId": runtime.get("runId"),
                        "queue": copy.deepcopy(runtime.get("queue")) if type(runtime.get("queue")) is dict else None,
                        "applicationSourceId": resources.get("applicationSourceId"),
                        "embeddingProfile": production.get("embeddingProfile", "local-minilm-v1"),
                        "modelArtifactKind": production.get("embeddingArtifactKind", "weights"),
                        "modelId": production.get("embeddingModelId"),
                        "modelRevision": production.get("embeddingModelRevision"),
                        "modelSha256": production.get("embeddingArtifactSha256"),
                        "licenseId": production.get("embeddingLicenseId"),
                        "dimension": production.get("embeddingDimension"),
                        "settings": copy.deepcopy(settings) if type(settings) is dict else None,
                        "semanticModelId": storage_config.get("semanticModelId") if type(storage_config) is dict else None,
                    }
                if type(tasks) is not list or len(tasks) != desired: raise GateError("ecs_task_description_incomplete_" + role)
                task_hashes = []
                for task in tasks:
                    live_containers = task.get("containers") if type(task) is dict else None
                    if task.get("taskDefinitionArn") != expected_td or task.get("lastStatus") != "RUNNING" or type(live_containers) is not list or len(live_containers) != 1 or live_containers[0].get("name") != role or live_containers[0].get("imageDigest") != expected_digest: raise GateError("ecs_running_task_image_or_revision_mismatch_" + role)
                    if task.get("healthStatus") == "UNHEALTHY": raise GateError("ecs_task_unhealthy_" + role)
                    task_hashes.append(hashlib.sha256(task["taskArn"].encode()).hexdigest())
                roles_out[role] = {"serviceName": service["serviceName"], "taskDefinitionArn": expected_td, "desiredCount": desired, "runningCount": running, "pendingCount": pending, "imageDigest": expected_digest, "configSha256": config_hashes[role], "taskArnHashes": task_hashes, "readiness": "TASKS_RUNNING"}
            config_sha = hashlib.sha256(json.dumps(config_hashes, sort_keys=True, separators=(",", ":")).encode()).hexdigest()
            if config_sha != self.request["deployment"]["configSha256"]: raise GateError("runtime_config_manifest_hash_mismatch")
            self._semantic_ingestion_capability = semantic_capability
            self._metrics_role_configs = metrics_role_configs
            self._deployment_result = {"status": "VERIFIED", "executionDesignation": self.executionDesignation, "toolingSourceCommit": self.request["source"]["commit"], "applicationSourceRevision": resources["applicationSourceRevision"], "applicationRunId": resources["applicationRunId"], "configSha256": config_sha, "roles": roles_out, "calls": len(calls)}
            return copy.deepcopy(self._deployment_result)
        finally:
            self._verifying_deployment = False

    def require_semantic_chunk_ingestion(self, model_sha256, embedding_settings_sha256,
                                         embedding_profile=None, model_artifact_kind=None):
        """Require a verified Worker runtime capability and one exact closed embedding profile.

        Omitting profile/kind preserves historical local MiniLM callers; a native descriptor
        must bind both `bedrock-titan-v2-512` and `descriptor` explicitly.
        """
        if self._deployment_result is None:
            self.verify_deployment()
        capability = self._semantic_ingestion_capability
        if type(model_sha256) is not str or not re.fullmatch(r"[0-9a-f]{64}", model_sha256):
            raise GateError("semantic_ingestion_model_pin_invalid")
        if type(embedding_settings_sha256) is not str or not re.fullmatch(r"[0-9a-f]{64}", embedding_settings_sha256):
            raise GateError("semantic_ingestion_settings_pin_invalid")
        if type(capability) is not dict:
            raise GateError("semantic_ingestion_worker_runtime_unverified")
        if embedding_profile is None:
            embedding_profile = "local-minilm-v1"
        if model_artifact_kind is None:
            model_artifact_kind = "weights"
        if type(embedding_profile) is not str or embedding_profile not in SEMANTIC_EMBEDDING_PROFILES:
            raise GateError("semantic_ingestion_profile_unaccepted")
        expected_profile = SEMANTIC_EMBEDDING_PROFILES[embedding_profile]
        if model_artifact_kind != expected_profile["artifactKind"]:
            raise GateError("semantic_ingestion_artifact_kind_unaccepted")
        if capability.get("embeddingProfile") != embedding_profile or capability.get("modelArtifactKind") != model_artifact_kind:
            raise GateError("semantic_ingestion_profile_or_artifact_kind_mismatch")
        resources = self.request["deployment"]["resources"]
        mini_fields = {"prlimitExecutable", "prlimitSha256", "pythonExecutable", "workerScript", "assetRoot", "workingDirectory", "workerScriptSha256", "processTimeoutMillis", "maxRequestBytes", "maxResponseBytes", "maxStderrBytes", "maximumMemoryBytes", "maximumWorkerCpuSeconds", "maximumWorkerProcesses"}
        mini_lm = capability.get("miniLm")
        if embedding_profile == "bedrock-titan-v2-512" and mini_lm is not None:
            raise GateError("semantic_ingestion_native_profile_miniLm_binding_forbidden")
        mini_lm_valid = type(mini_lm) is dict and set(mini_lm) == mini_fields
        if mini_lm_valid:
            paths = ("prlimitExecutable", "pythonExecutable", "workerScript", "assetRoot", "workingDirectory")
            mini_lm_valid = all(type(mini_lm.get(name)) is str and mini_lm[name].startswith("/") and ".." not in mini_lm[name].split("/") for name in paths)
            mini_lm_valid = mini_lm_valid and all(type(mini_lm.get(name)) is str and re.fullmatch(r"[0-9a-f]{64}", mini_lm[name]) for name in ("prlimitSha256", "workerScriptSha256"))
            mini_lm_valid = mini_lm_valid and type(mini_lm.get("processTimeoutMillis")) is int and 0 < mini_lm["processTimeoutMillis"] <= 300000
            mini_lm_valid = mini_lm_valid and type(mini_lm.get("maxRequestBytes")) is int and 0 < mini_lm["maxRequestBytes"] <= 16384 and type(mini_lm.get("maxResponseBytes")) is int and 0 < mini_lm["maxResponseBytes"] <= 16384
            mini_lm_valid = mini_lm_valid and type(mini_lm.get("maxStderrBytes")) is int and 0 < mini_lm["maxStderrBytes"] <= 256 and type(mini_lm.get("maximumMemoryBytes")) is int and 0 < mini_lm["maximumMemoryBytes"] <= 2147483648
            mini_lm_valid = mini_lm_valid and type(mini_lm.get("maximumWorkerCpuSeconds")) is int and 0 < mini_lm["maximumWorkerCpuSeconds"] <= 300 and type(mini_lm.get("maximumWorkerProcesses")) is int and 8 <= mini_lm["maximumWorkerProcesses"] <= 4096
            mini_lm_valid = mini_lm_valid and mini_lm["processTimeoutMillis"] <= mini_lm["maximumWorkerCpuSeconds"] * 1000
        if capability["enabled"] is not True or (embedding_profile == "local-minilm-v1" and not mini_lm_valid):
            raise GateError("semantic_ingestion_worker_capability_disabled")
        if not resources.get("applicationSourceId") or capability["sourceId"] != resources["applicationSourceId"]:
            raise GateError("semantic_ingestion_source_binding_mismatch")
        if capability["runId"] != self.request["runId"] or capability["runId"] != resources["applicationRunId"]:
            raise GateError("semantic_ingestion_run_binding_mismatch")
        queue = capability.get("queue")
        queue_fields = {"accountId", "queueName", "queueUrl", "maxBatchSize", "waitTimeSeconds", "visibilityTimeoutSeconds", "maxRequestBytes", "maxResponseBytes", "requestTimeoutMillis", "operationTimeoutMillis"}
        queue_url = re.fullmatch(r"https://sqs\." + re.escape(self.request["identity"]["region"]) + r"\.amazonaws\.com/" + re.escape(self.request["identity"]["account"]) + r"/([A-Za-z0-9_-]{1,75}\.fifo)", queue.get("queueUrl", "")) if type(queue) is dict else None
        if type(queue) is not dict or set(queue) != queue_fields or queue.get("accountId") != self.request["identity"]["account"] or not queue_url or queue_url.group(1) != queue.get("queueName"):
            raise GateError("semantic_ingestion_worker_queue_binding_invalid")
        if (capability["modelId"] != expected_profile["modelId"] or
            capability["modelRevision"] != expected_profile["revision"] or
            capability["licenseId"] != expected_profile["licenseId"] or
            capability["dimension"] != expected_profile["dimension"]):
            raise GateError("semantic_ingestion_model_identity_unaccepted")
        settings = capability["settings"]
        if type(settings) is not dict or settings != expected_profile["settings"]:
            raise GateError("semantic_ingestion_settings_identity_unaccepted")
        if (capability["modelSha256"] != expected_profile["modelSha256"] or
            model_sha256 != capability["modelSha256"]):
            raise GateError("semantic_ingestion_model_pin_mismatch")
        if embedding_settings_sha256 != settings["settingsHash"]:
            raise GateError("semantic_ingestion_settings_pin_mismatch")
        semantic_identity = {"provider": expected_profile["provider"], "modelId": capability["modelId"], "revision": capability["modelRevision"],
            "artifactSha256": capability["modelSha256"], "licenseId": capability["licenseId"], "dimension": capability["dimension"],
            "normalization": settings["normalization"], "pooling": settings["pooling"], "inputLimitTokens": int(settings["inputLimitTokens"]),
            "chunkerVersion": settings["chunkerVersion"], "templateVersion": settings["templateVersion"], "settingsHash": settings["settingsHash"]}
        if model_artifact_kind != "weights":
            semantic_identity["artifactKind"] = model_artifact_kind
        expected_semantic_model_id = hashlib.sha256(json.dumps(semantic_identity, sort_keys=True, separators=(",", ":")).encode("utf-8")).hexdigest()
        if expected_semantic_model_id != expected_profile["semanticModelId"] or capability["semanticModelId"] != expected_semantic_model_id:
            raise GateError("semantic_ingestion_storage_model_binding_mismatch")
        return {"status": "CAPABILITY_VERIFIED", "embeddingProfile": embedding_profile,
            "modelArtifactKind": model_artifact_kind, "dimension": expected_profile["dimension"],
            "modelSha256": capability["modelSha256"], "embeddingSettingsSha256": settings["settingsHash"],
            "semanticModelId": expected_semantic_model_id, "sourceId": capability["sourceId"],
            "runId": capability["runId"], "deploymentConfigSha256": self._deployment_result["configSha256"]}

    def require_isolated_queue_redrive(self):
        """Verify the same-session Worker queue and exact native three-receive DLQ binding."""
        if self._deployment_result is None: self.verify_deployment()
        resources = self.request["deployment"]["resources"]
        source_url, dlq_url, isolation_run = (resources.get(k) for k in ("failureQueueUrl", "failureDlqQueueUrl", "failureIsolationRunId"))
        if not source_url or not dlq_url or isolation_run != self.request["runId"]:
            raise GateError("phase15_f_isolation_bindings_missing")
        capability = self._semantic_ingestion_capability
        if type(capability) is not dict or capability.get("sourceId") != resources.get("applicationSourceId") or capability.get("runId") != self.request["runId"] or capability.get("runId") != resources.get("applicationRunId"):
            raise GateError("phase15_f_worker_source_or_run_unverified")
        queue = capability.get("queue")
        if type(queue) is not dict or queue.get("queueUrl") != source_url or queue.get("accountId") != self.request["identity"]["account"]:
            raise GateError("phase15_f_worker_queue_mismatch")
        worker_visibility = queue.get("visibilityTimeoutSeconds")
        if type(worker_visibility) is not int or not 1 <= worker_visibility <= 43200:
            raise GateError("phase15_f_worker_visibility_timeout_unverified")
        expected_attrs = {"QueueArn", "FifoQueue", "RedrivePolicy", "ApproximateNumberOfMessages", "ApproximateNumberOfMessagesNotVisible", "ApproximateNumberOfMessagesDelayed"}
        exact_indices = {}
        for target_url in (source_url, dlq_url):
            matches = [i for i, recipe in enumerate(self.request["recipes"]) if recipe["service"] == "sqs" and recipe["operation"] == "GetQueueAttributes" and recipe["action"] == "read_dlq" and recipe["parameters"].get("queueUrl") == target_url and set(recipe["parameters"].get("attributeNames", [])) == expected_attrs]
            if len(matches) != 1: raise GateError("phase15_f_queue_attribute_recipe_ambiguous")
            recipe_index = matches[0]
            if target_url not in self._queue_attributes:
                recipe = self.request["recipes"][recipe_index]
                self.aws("sqs", "GetQueueAttributes", recipe["parameters"], recipe_index=recipe_index)
            exact_indices[target_url] = recipe_index
        source = self._queue_attributes.get(source_url, {}).get("response", {}).get("Attributes")
        dlq = self._queue_attributes.get(dlq_url, {}).get("response", {}).get("Attributes")
        if type(source) is not dict or type(dlq) is not dict: raise GateError("phase15_f_queue_attributes_missing")
        def queue_arn(url):
            match = re.fullmatch(r"https://sqs\.([a-z0-9-]+)\.amazonaws\.com/(\d{12})/([A-Za-z0-9_.-]{1,80})", url)
            if not match or (match.group(1), match.group(2)) != (self.request["identity"]["region"], self.request["identity"]["account"]):
                raise GateError("phase15_f_queue_target_identity_mismatch")
            if not match.group(3).endswith(".fifo"): raise GateError("phase15_f_queue_target_not_fifo")
            return f"arn:aws:sqs:{match.group(1)}:{match.group(2)}:{match.group(3)}", match.group(3)
        source_arn, source_name = queue_arn(source_url); dlq_arn, _ = queue_arn(dlq_url)
        if source.get("QueueArn") != source_arn or dlq.get("QueueArn") != dlq_arn or source.get("FifoQueue") != "true" or dlq.get("FifoQueue") != "true":
            raise GateError("phase15_f_queue_arn_or_fifo_mismatch")
        try: redrive = json.loads(source["RedrivePolicy"], object_pairs_hook=_unique_pairs, parse_constant=_bad_constant)
        except Exception: raise GateError("phase15_f_redrive_policy_invalid") from None
        if type(redrive) is not dict or redrive.get("deadLetterTargetArn") != dlq_arn or str(redrive.get("maxReceiveCount")) != "3":
            raise GateError("phase15_f_redrive_policy_mismatch")
        try: dlq_redrive = json.loads(dlq.get("RedrivePolicy", "{}"), object_pairs_hook=_unique_pairs, parse_constant=_bad_constant)
        except Exception: raise GateError("phase15_f_dlq_redrive_policy_invalid") from None
        if type(dlq_redrive) is not dict or dlq_redrive:
            raise GateError("phase15_f_dlq_redrive_chain_unapproved")
        counts = {}
        for label, attrs in (("source", source), ("dlq", dlq)):
            values = {}
            for name in ("ApproximateNumberOfMessages", "ApproximateNumberOfMessagesNotVisible", "ApproximateNumberOfMessagesDelayed"):
                raw = attrs.get(name)
                if type(raw) is not str or not raw.isdigit(): raise GateError("phase15_f_queue_baseline_unknown")
                values[name] = int(raw)
            counts[label] = values
        return {"status": "VERIFIED", "sourceQueueArn": source_arn, "dlqQueueArn": dlq_arn, "maxReceiveCount": 3,
            "workerQueueVisibilitySeconds": worker_visibility,
            "isolationRunId": isolation_run, "workerSourceId": capability["sourceId"], "workerRunId": capability["runId"],
            "sourceBaseline": counts["source"], "dlqBaseline": counts["dlq"], "sourceCountsAreApproximate": True,
            "sourceRecipeIndex": exact_indices[source_url], "dlqRecipeIndex": exact_indices[dlq_url],
            "attributeReceiptSha256": {"source": self._queue_attributes[source_url]["nativeReceiptSha256"], "dlq": self._queue_attributes[dlq_url]["nativeReceiptSha256"]}}

    def deployment_result(self):
        collected = self.collect()
        alarm_rows = [row for values in collected["observations"].values() for value in values
                      if type(value) is dict and type(value.get("MetricAlarms")) is list for row in value["MetricAlarms"]]
        if not alarm_rows: state = "UNKNOWN"
        elif any(type(row) is not dict or row.get("StateValue") not in ("OK", "ALARM", "INSUFFICIENT_DATA") for row in alarm_rows): state = "UNKNOWN"
        elif any(row["StateValue"] == "ALARM" for row in alarm_rows): state = "ALARM"
        elif any(row["StateValue"] == "INSUFFICIENT_DATA" for row in alarm_rows): state = "INSUFFICIENT_DATA"
        else: state = "OK"
        status = "FAIL" if state == "ALARM" else "OBSERVED" if state == "OK" else "UNKNOWN"
        return {"status": status, "alarmState": state, "observations": collected["observations"], "calls": self.calls, "executionDesignation": self.executionDesignation}

    def smoke(self):
        if "smoke" not in self.request["actions"]: raise GateError("smoke_not_approved")
        s = self.request["smoke"]
        submitted = self._smoke_http("POST", "/v1/query", {"question": s["query"], "mode": "asynchronous", "output": {"includeEvidence": True}}, idempotency_key=self.request["runId"] + ":smoke-query")
        job_id, query_id = submitted.get("jobId"), submitted.get("queryId")
        if not isinstance(job_id, str) or not re.fullmatch(r"job-[0-9a-f-]{36}", job_id) or not isinstance(query_id, str) or not re.fullmatch(r"query:[a-z][a-z0-9_-]{0,31}:[0-9a-f]{64}", query_id): raise GateError("query_submission_identity_missing")
        job = None
        for _ in range(self.request["bounds"]["maxPolls"]):
            if self.clock() >= self.budget.deadline: break
            value = self._smoke_http("GET", "/v1/jobs/" + job_id)
            if value.get("jobId") != job_id or value.get("queryId") != query_id: raise GateError("job_identity_mismatch")
            if value.get("state") == "SUCCEEDED": job = value; break
            if value.get("state") in ("FAILED", "CANCELLED", "TIMED_OUT"): raise GateError("query_job_failed")
            if value.get("state") not in ("PENDING", "QUEUED", "RUNNING"): raise GateError("query_job_state_unknown")
        if not job: raise GateError("query_job_deadline_or_poll_limit")
        result = self._smoke_http("GET", "/v1/query-results/" + query_id)
        if result.get("queryId") != query_id or result.get("mode") != "synchronous" or type(result.get("links")) is not dict or result["links"].get("evidence") != "/v1/queries/" + query_id + "/evidence": raise GateError("query_result_identity_mismatch")
        evidence = self._smoke_http("GET", "/v1/queries/" + query_id + "/evidence")
        ids = {x.get("evidenceId") for x in evidence.get("evidence", []) if type(x) is dict}
        if evidence.get("queryId") != query_id or ids != set(s["evidenceIds"]): raise GateError("query_evidence_mismatch")
        entries = evidence.get("evidence")
        expected_provenance = s["expectedProvenance"]
        if type(entries) is not list or not entries or any(type(entry) is not dict or type(entry.get("provenance")) is not dict or not entry["provenance"] for entry in entries): raise GateError("query_evidence_provenance_missing")
        if expected_provenance and any(entry["provenance"] != expected_provenance.get(entry.get("evidenceId")) for entry in entries): raise GateError("query_evidence_provenance_mismatch")
        return {"status": "PASS", "queryId": query_id, "jobId": job_id, "resultSha256": hashlib.sha256(json.dumps(result, sort_keys=True).encode()).hexdigest(), "evidenceSha256": hashlib.sha256(json.dumps(evidence, sort_keys=True).encode()).hexdigest(), "calls": self.calls}

    def _native_transport_attestation_export_bytes(self):
        if TRANSPORT_COMPONENT_REQUEST_KEY not in self.request:
            return None
        name = "native-transport-attestation.json"
        path = self.output / name
        try:
            info = path.lstat()
            if (not stat.S_ISREG(info.st_mode) or path.is_symlink() or _is_reparse(path) or
                    info.st_size > MAX_DOC):
                raise GateError("transport_attestation_file_invalid")
            raw = path.read_bytes()
            if len(raw) > MAX_DOC:
                raise GateError("transport_attestation_file_oversized")
            value = json.loads(raw.decode("utf-8"), object_pairs_hook=_unique_pairs, parse_constant=_bad_constant)
        except GateError:
            raise
        except Exception:
            raise GateError("transport_attestation_file_unreadable") from None
        component = self.request[TRANSPORT_COMPONENT_REQUEST_KEY]
        request_sha = hashlib.sha256(json.dumps(self.request, sort_keys=True, separators=(",", ":")).encode()).hexdigest()
        expected_keys = {"schema", "requestSha256", "componentSource", "workloadSource", "componentModuleSha256",
                         "boundedCommandSha256", "componentEntrypointSha256", "workloadRunnerSha256",
                         "reviewedDiffSha256", "componentRoot", "workloadRoot"}
        if (type(value) is not dict or set(value) != expected_keys or
                value.get("schema") != "scholarchain.native-transport-attestation.v1" or
                value.get("requestSha256") != request_sha or
                value.get("componentSource") != component.get("componentSource") or
                value.get("workloadSource") != self.request.get("source") or
                value.get("componentModuleSha256") != component.get("componentModuleSha256") or
                value.get("boundedCommandSha256") != component.get("boundedCommandSha256") or
                value.get("reviewedDiffSha256") != component.get("reviewedDiffSha256") or
                value.get("componentRoot") != str(TRANSPORT_COMPONENT_ROOT.resolve(strict=True)) or
                value.get("workloadRoot") != str(TRANSPORT_WORKLOAD_ROOT.resolve(strict=True)) or
                any(type(value.get(key)) is not str or not re.fullmatch(r"[0-9a-f]{64}", value[key])
                    for key in ("componentEntrypointSha256", "workloadRunnerSha256"))):
            raise GateError("transport_attestation_binding_mismatch")
        canonical = json.dumps(value, sort_keys=True, separators=(",", ":")).encode() + b"\n"
        if raw != canonical:
            raise GateError("transport_attestation_not_canonical")
        return raw

    def export(self, artifacts: dict):
        if "export" not in self.request["actions"]: raise GateError("export_not_approved")
        if self.primary_error_type is not None: raise GateError("failed_session_cannot_claim_complete_export")
        artifacts = dict(artifacts)
        artifacts.setdefault("cost-inputs.json", (self.output / "cost-inputs.json").read_bytes())
        interruption_path = self.output / "interruption.json"
        if not interruption_path.exists():
            close = self.close()
            if close.get("persistence") != "VERIFIED": raise GateError("interruption_evidence_unverified")
        artifacts.setdefault("interruption.json", interruption_path.read_bytes())
        transport_attestation = self._native_transport_attestation_export_bytes()
        if transport_attestation is not None:
            name = "native-transport-attestation.json"
            if name in artifacts and artifacts[name] != transport_attestation:
                raise GateError("transport_attestation_caller_content_mismatch")
            artifacts[name] = transport_attestation
        expected_artifacts = set(self.request["evidence"]["requiredArtifacts"])
        if TRANSPORT_COMPONENT_REQUEST_KEY in self.request:
            expected_artifacts.add("native-transport-attestation.json")
        if type(artifacts) is not dict or set(artifacts) != expected_artifacts: raise GateError("required_export_artifacts_missing")
        root = self.output / "export"
        root.mkdir(parents=True, exist_ok=False)
        manifest = []
        for name, content in artifacts.items():
            if not re.fullmatch(r"[A-Za-z0-9._-]{1,128}", name): raise GateError("export_name_invalid")
            if type(content) is bytes:
                try: safe_content = _redact(json.loads(content.decode("utf-8")))
                except Exception: safe_content = {"redactedBinary": True, "bytes": len(content), "sha256": hashlib.sha256(content).hexdigest()}
            else: safe_content = _redact(content)
            raw = json.dumps(safe_content, sort_keys=True, separators=(",", ":")).encode() + b"\n"
            target = root / name
            fd = os.open(target, os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, "O_NOFOLLOW", 0), 0o600)
            with os.fdopen(fd, "wb") as f: f.write(raw); f.flush(); os.fsync(f.fileno())
            manifest.append({"name": name, "path": "export/" + name, "sha256": hashlib.sha256(raw).hexdigest(), "bytes": len(raw)})
            if target.read_bytes() != raw: raise GateError("export_readback_mismatch")
        # Include raw AWS CLI stdout/stderr/command receipts so no rollback can
        # mistake a summary for a complete export. Preserve every generated byte.
        for path in sorted((self.output / "aws-raw").rglob("*")) if (self.output / "aws-raw").exists() else []:
            if path.is_symlink(): raise GateError("raw_evidence_symlink")
            if not path.is_file(): continue
            raw = path.read_bytes()
            if len(raw) > self.request["bounds"]["maxBytes"]: raise GateError("raw_evidence_oversized")
            manifest.append({"name": path.name, "path": path.relative_to(self.output).as_posix(), "sha256": hashlib.sha256(raw).hexdigest(), "bytes": len(raw)})
        for item in manifest:
            checked = self.output / item["path"]
            if checked.is_symlink() or not checked.is_file() or hashlib.sha256(checked.read_bytes()).hexdigest() != item["sha256"]: raise GateError("export_manifest_readback_mismatch")
        record = {"schema": "scholarchain.phase14-15-export.v1", "status": "EXPORTED_VERIFIED", "verified": True, "executionDesignation": self.executionDesignation, "runId": self.request["runId"], "artifacts": manifest}
        raw = json.dumps(record, sort_keys=True, separators=(",", ":")).encode() + b"\n"
        fd = os.open(root / "manifest.json", os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, "O_NOFOLLOW", 0), 0o600)
        with os.fdopen(fd, "wb") as f: f.write(raw); f.flush(); os.fsync(f.fileno())
        if (root / "manifest.json").read_bytes() != raw: raise GateError("export_manifest_readback_mismatch")
        self.export_verified = True
        return record

    def rollback(self):
        rb = self.request["rollback"]
        if "rollback" not in self.request["actions"]: raise GateError("rollback_not_approved")
        if not rb["previousRevision"] or not rb["compatibilitySha256"]:
            return {"status": "ROLLBACK_UNAVAILABLE", "reason": "previous_revision_or_compatibility_not_bound", "resourcesPreserved": True}
        if not self.export_verified: return {"status": "ROLLBACK_BLOCKED", "reason": "verified_export_required", "resourcesPreserved": True}
        return {"status": "ROLLBACK_BLOCKED", "reason": "approved_target_and_verified_export_proof_required", "resourcesPreserved": True}

    def close(self, primary_error=None):
        with self._lock:
            if self.closed:
                if primary_error is not None and not self.export_verified:
                    record = {"schema": "scholarchain.phase14-15-export-finalization-error.v1", "status": "FAILED", "primaryErrorType": type(primary_error).__name__, "exportVerified": False, "priorInterruptionPersistence": (self._close_result or {}).get("persistence"), "runId": self.request["runId"]}
                    try:
                        path = self.output / "export-finalization-error.json"
                        fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, "O_NOFOLLOW", 0), 0o600)
                        raw = json.dumps(record, sort_keys=True, separators=(",", ":")).encode() + b"\n"
                        with os.fdopen(fd, "wb") as stream: stream.write(raw); stream.flush(); os.fsync(stream.fileno())
                        if path.read_bytes() != raw: raise GateError("export_failure_receipt_readback_mismatch")
                        return {"status": "CLOSED", "persistence": (self._close_result or {}).get("persistence", "FAILED"), "finalization": "FAILED", "primaryErrorType": type(primary_error).__name__, "exportVerified": False}
                    except Exception as receipt_error:
                        return {"status": "CLOSED", "persistence": (self._close_result or {}).get("persistence", "FAILED"), "finalization": "FAILED_RECEIPT_UNVERIFIED", "primaryErrorType": type(primary_error).__name__, "receiptErrorType": type(receipt_error).__name__, "exportVerified": False}
                return dict(self._close_result or {"status": "CLOSED", "primaryErrorType": self.primary_error_type, "calls": self.calls, "bytes": self.bytes})
            self.closed = True
            self._response_controls.clear()
            self.primary_error_type = type(primary_error).__name__ if primary_error else None
            record = {"schema": "scholarchain.interruption.v1", "runId": self.request["runId"], "status": "INTERRUPTED" if primary_error else "COMPLETED_WITHOUT_INTERRUPTION", "primaryErrorType": self.primary_error_type, "uncertainExternalOutcome": bool(primary_error and self.external_calls_started), "callsStarted": self.calls, "bytesObserved": self.bytes}
            try:
                path = self.output / "interruption.json"
                fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, "O_NOFOLLOW", 0), 0o600)
                raw = json.dumps(record, sort_keys=True, separators=(",", ":")).encode() + b"\n"
                with os.fdopen(fd, "wb") as stream: stream.write(raw); stream.flush(); os.fsync(stream.fileno())
                if path.read_bytes() != raw: raise GateError("interruption_readback_mismatch")
                self._close_result = {"status": "CLOSED", "persistence": "VERIFIED", "primaryErrorType": record["primaryErrorType"], "calls": self.calls, "bytes": self.bytes}
                return dict(self._close_result)
            except Exception as exc:
                self._close_result = {"status": "CLOSED", "persistence": "FAILED", "persistenceErrorType": type(exc).__name__, "primaryErrorType": record["primaryErrorType"], "calls": self.calls, "bytes": self.bytes}
                return dict(self._close_result)


def open_session(request_path, approval_path, expected_approval_sha256, output, *, adapter_factory=None,
                 source_reader=None, clock=None, wall_clock=None) -> Session:
    clock = clock or time.monotonic; wall_clock = wall_clock or time.time
    request, _ = _json_file(request_path); approval, raw_approval = _json_file(approval_path)
    approval_digest = hashlib.sha256(raw_approval).hexdigest()
    component_attestation = None
    if TRANSPORT_COMPONENT_REQUEST_KEY in request:
        if source_reader is not None:
            raise GateError("transport_component_source_reader_override_forbidden")
        component_attestation = _attest_transport_component(request)
        source = component_attestation["workloadSource"]
    else:
        root = Path(__file__).resolve().parents[2]
        source = (source_reader or _default_source_reader)(root)
    deadline_utc, allowed = _validate(request, approval, approval_digest, expected_approval_sha256, source, wall_clock())
    phase15_ab_host_admitted = _is_phase15_ab_host_request(request)
    deadline = clock() + min(request["bounds"]["maxDurationSeconds"], deadline_utc - wall_clock(), _utc(approval["expiresAtUtc"], "expires_at") - wall_clock())
    output = Path(output)
    _reject_sensitive_path(output)
    _reject_reparse_ancestors(output, "evidence_output")
    if output.exists() or output.is_symlink(): raise GateError("evidence_output_must_be_new")
    if output.resolve() != Path(request["evidence"]["directory"]).resolve(): raise GateError("evidence_output_not_request_bound")
    aws_environment = _approved_aws_environment(request) if adapter_factory is None else None
    # All authorization, source, time, scope and output checks complete before adapters exist.
    output.mkdir(parents=True, exist_ok=False)
    if component_attestation is not None:
        attestation_path = output / "native-transport-attestation.json"
        attestation = {"schema": "scholarchain.native-transport-attestation.v1",
                       "requestSha256": hashlib.sha256(json.dumps(request, sort_keys=True, separators=(",", ":")).encode()).hexdigest(),
                       **component_attestation}
        raw_attestation = json.dumps(attestation, sort_keys=True, separators=(",", ":")).encode() + b"\n"
        try:
            fd = os.open(attestation_path, os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, "O_NOFOLLOW", 0), 0o600)
            with os.fdopen(fd, "wb") as stream:
                stream.write(raw_attestation); stream.flush(); os.fsync(stream.fileno())
            if attestation_path.read_bytes() != raw_attestation:
                raise GateError("transport_attestation_readback_mismatch")
        except GateError:
            raise
        except Exception:
            raise GateError("transport_attestation_persist_failed") from None
    adapter = RealAdapter(request, output, clock, aws_environment=aws_environment) if adapter_factory is None else adapter_factory(request, output, clock)
    session = Session(request, approval, output, adapter, deadline, allowed, clock, wall_clock)
    # This private capability is set only after `_validate` accepted the exact signed A/B request.
    session._phase15_ab_host_admitted = phase15_ab_host_admitted
    return session


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("operation", choices=("smoke", "collect", "export", "deployment-result", "rollback"))
    parser.add_argument("--mode", choices=("live",), required=True)
    parser.add_argument("--request", required=True); parser.add_argument("--approval", required=True)
    parser.add_argument("--approval-sha256", required=True); parser.add_argument("--output", required=True)
    args = parser.parse_args(argv)
    session = None
    primary_error = None
    try:
        session = open_session(args.request, args.approval, args.approval_sha256, args.output)
        session.verify_identity()
        artifacts = {}
        if args.operation == "smoke":
            result = session.smoke(); artifacts["smoke.json"] = result
        elif args.operation == "collect":
            result = session.collect(); artifacts["collection.json"] = result
        elif args.operation == "rollback": result = session.rollback()
        elif args.operation == "deployment-result":
            result = session.deployment_result(); artifacts["deployment-result.json"] = result
        else:
            if any(a.startswith("collect_") or a == "collect_metrics" for a in session.request["actions"]):
                collected = session.collect(); artifacts["collection.json"] = collected
            if "smoke" in session.request["actions"]:
                smoke_result = session.smoke(); artifacts["smoke.json"] = smoke_result
            if "deployment-result.json" in session.request["evidence"]["requiredArtifacts"]:
                deployment = session.deployment_result(); artifacts["deployment-result.json"] = deployment
            result = session.export(artifacts)
        if args.operation != "export" and "export" in session.request["actions"]:
            result["export"] = session.export(artifacts)
        result["executionDesignation"] = session.executionDesignation
        result["identity"] = session._identity_result
        result["sessionClose"] = session.close()
        print(json.dumps(result, sort_keys=True, separators=(",", ":")))
        success = result.get("status") in ("PASS", "COLLECTED", "EXPORTED_VERIFIED", "ROLLBACK_UNAVAILABLE", "OBSERVED")
        if result["sessionClose"].get("persistence") == "FAILED": success = False
        return 0 if success else 2
    except BaseException as exc:
        primary_error = exc
        close_result = session.close(exc) if session is not None else None
        if isinstance(exc, KeyboardInterrupt):
            report = {"status": "INTERRUPTED", "errorType": "KeyboardInterrupt", "executionDesignation": session.executionDesignation if session is not None else "GATE_REJECTED_BEFORE_ADAPTER"}
            if close_result is not None: report["sessionClose"] = close_result
            print(json.dumps(report, sort_keys=True), file=sys.stderr)
            return 130
        if isinstance(exc, SystemExit): raise
        if not isinstance(exc, Exception): raise
        report = {"status": "FAIL", "errorType": type(exc).__name__, "executionDesignation": session.executionDesignation if session is not None else "GATE_REJECTED_BEFORE_ADAPTER"}
        if isinstance(exc, GateError): report["reason"] = str(exc)
        if close_result is not None: report["sessionClose"] = close_result
        print(json.dumps(report, sort_keys=True), file=sys.stderr)
        return 2
    finally:
        if session is not None and not session.closed: session.close(primary_error)


if __name__ == "__main__": raise SystemExit(main())












