#!/usr/bin/env python3
"""Bounded authenticated API smoke and rollback admission checks.

Importable transport functions are intended for isolated local tests. The CLI is
deliberately refusal-only until a separate reviewed activation change exists.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import ssl
import subprocess
import sys
import time
import stat
import multiprocessing
import signal
import os
import math
import copy
from datetime import datetime, timezone, timedelta
import urllib.error
import urllib.request
from dataclasses import dataclass
from pathlib import Path
from typing import Callable
from urllib.parse import urlsplit

MAX_CALLS = 8
SMOKE_SECONDS = 90
COLLECTION_SECONDS = 120
COLLECTION_MAX_CALLS = 32
ID = re.compile(r"[A-Za-z0-9._:-]{1,128}\Z")


class SmokeFailure(RuntimeError):
    pass


_BINDING_TOKEN = object()
ROLES = ("query", "graph", "vector", "ranking", "synthesis", "verification", "worker")


@dataclass(frozen=True)
class VerifiedSmokeBindings:
    run_id: str
    source_id: str
    source_sha: str
    dataset_source_sha256: str
    origin: str
    principal: str
    expected_evidence: dict
    context_sha256: str
    bindings_sha256: str
    role_results: dict
    context_document: dict
    context_base: str
    _token: object

    def __post_init__(self):
        if self._token is not _BINDING_TOKEN:
            raise SmokeFailure("bindings must be created by local file verifier")


def _bounded_file(base: Path, rel: str, limit: int) -> tuple[Path, bytes]:
    if not isinstance(rel, str) or not rel or Path(rel).is_absolute() or ".." in Path(rel).parts:
        raise SmokeFailure("invalid binding file path")
    path = base / rel
    cursor = base
    for part in Path(rel).parts:
        cursor = cursor / part
        if cursor.is_symlink():
            raise SmokeFailure("symlink in binding file path")
    try:
        mode = path.stat().st_mode
        if not stat.S_ISREG(mode) or path.stat().st_size > limit:
            raise SmokeFailure("binding file is not a bounded regular file")
        data = path.read_bytes()
    except OSError as exc:
        raise SmokeFailure("binding file unavailable") from exc
    if len(data) > limit:
        raise SmokeFailure("binding file exceeds size bound")
    return path, data


def verify_smoke_bindings(context_path: str | Path, *, captured_at: str, expected_context_sha256: str) -> VerifiedSmokeBindings:
    context_path = Path(context_path)
    if context_path.is_symlink() or not context_path.is_file():
        raise SmokeFailure("context must be a regular non-symlink file")
    raw = context_path.read_bytes()
    if len(raw) > 262144:
        raise SmokeFailure("context exceeds size bound")
    if not re.fullmatch(r"[0-9a-f]{64}", expected_context_sha256) or hashlib.sha256(raw).hexdigest() != expected_context_sha256:
        raise SmokeFailure("context differs from externally frozen digest")
    try:
        c = json.loads(raw)
    except (ValueError, UnicodeDecodeError) as exc:
        raise SmokeFailure("invalid context JSON") from exc
    keys = {"schema", "source_sha", "dataset_source_sha256", "run_id", "source_id", "origin", "principal",
            "expected_evidence", "deployment_manifest", "input_manifest", "runtime_configs", "observations",
            "capture_start", "capture_end"}
    if type(c) is not dict or set(c) != keys or c["schema"] != "scholarchain.local-smoke-bindings.v1":
        raise SmokeFailure("context key set/schema mismatch")
    def reject_secret_fields(value):
        if type(value) is dict:
            for key, child in value.items():
                if re.search(r"secret|password|token|credential|private.?key", str(key), re.I): raise SmokeFailure("secret-like context field forbidden")
                reject_secret_fields(child)
        elif type(value) is list:
            for child in value: reject_secret_fields(child)
    reject_secret_fields(c)
    if not re.fullmatch(r"[0-9a-f]{40}", str(c["source_sha"])) or not re.fullmatch(r"[0-9a-f]{64}", str(c["dataset_source_sha256"])):
        raise SmokeFailure("source revision or dataset digest malformed")
    for name in ("run_id", "source_id", "principal"):
        if not isinstance(c[name], str) or not ID.fullmatch(c[name]): raise SmokeFailure("invalid " + name)
    validate_origin(c["origin"])
    def utc(value):
        if not isinstance(value, str) or not re.fullmatch(r"\d{4}-\d\d-\d\dT\d\d:\d\d:\d\dZ", value): raise SmokeFailure("UTC capture window malformed")
        return time.strptime(value, "%Y-%m-%dT%H:%M:%SZ")
    start, end, observed = utc(c["capture_start"]), utc(c["capture_end"]), utc(captured_at)
    if start > end or observed < start or observed > end: raise SmokeFailure("verification outside frozen UTC capture window")
    base = context_path.parent
    def checked(spec, label, limit):
        if type(spec) is not dict or set(spec) != {"path", "sha256"} or not re.fullmatch(r"[0-9a-f]{64}", str(spec["sha256"])): raise SmokeFailure(label + " binding malformed")
        path, data = _bounded_file(base, spec["path"], limit)
        if hashlib.sha256(data).hexdigest() != spec["sha256"]: raise SmokeFailure(label + " hash mismatch")
        return path, data
    manifest_path, manifest_raw = checked(c["deployment_manifest"], "deployment manifest", 1048576)
    input_path, input_raw = checked(c["input_manifest"], "input manifest", 1048576)
    if hashlib.sha256(input_raw).hexdigest() != c["dataset_source_sha256"]: raise SmokeFailure("dataset source digest differs from input manifest bytes")
    try: manifest = json.loads(manifest_raw)
    except ValueError as exc: raise SmokeFailure("deployment manifest JSON invalid") from exc
    import importlib.util
    receipt_path = Path(__file__).with_name("receipts.py")
    spec = importlib.util.spec_from_file_location("phase12_receipts_local_verifier", receipt_path)
    receipts = importlib.util.module_from_spec(spec); spec.loader.exec_module(receipts)
    try: manifest = receipts.verify_manifest(str(manifest_path), c["source_sha"])
    except Exception as exc: raise SmokeFailure("deployment manifest verification failed") from exc
    if type(c["runtime_configs"]) is not dict or set(c["runtime_configs"]) != set(ROLES) or type(c["observations"]) is not dict or set(c["observations"]) != set(ROLES): raise SmokeFailure("role binding key sets must exactly match seven roles")
    results = {}
    for role in ROLES:
        cfg_path, cfg_raw = checked(c["runtime_configs"][role], role + " runtime config", 262144)
        try: cfg = json.loads(cfg_raw)
        except ValueError as exc: raise SmokeFailure(role + " runtime config JSON invalid") from exc
        if (type(cfg) is not dict or type(cfg.get("scholarchain")) is not dict or type(cfg["scholarchain"].get("production")) is not dict): raise SmokeFailure(role + " production config absent")
        prod = cfg["scholarchain"]["production"]
        if prod.get("role") != role or prod.get("runId") != c["run_id"] or prod.get("sourceId") != c["source_id"] or prod.get("applicationSourceRevision") != c["source_sha"]: raise SmokeFailure(role + " runtime identity mismatch")
        obs = c["observations"][role]
        if type(obs) is not dict or set(obs) != {"services", "tasks", "task_definition"}: raise SmokeFailure(role + " observation bindings malformed")
        files = {}
        for field in ("services", "tasks", "task_definition"):
            files[field], _ = checked(obs[field], role + " " + field, 1048576)
        taskdef = json.loads(files["task_definition"].read_bytes()).get("taskDefinition", {})
        containers = taskdef.get("containerDefinitions", [])
        if type(containers) is not list or len(containers) != 1: raise SmokeFailure(role + " task definition container malformed")
        env = containers[0].get("environment", [])
        envmap = {x.get("name"): x.get("value") for x in env if type(x) is dict}
        if envmap.get("SCHOLARCHAIN_SERVICE_ROLE") != role or envmap.get("SCHOLARCHAIN_PRODUCTION_CONFIG_JSON") != cfg_raw.decode("utf-8"): raise SmokeFailure(role + " task definition runtime config binding mismatch")
        args = argparse.Namespace(manifest=str(manifest_path), source_sha=c["source_sha"], role=role,
                                  services=str(files["services"]), tasks=str(files["tasks"]), task_definition=str(files["task_definition"]))
        try:
            from contextlib import redirect_stdout
            from io import StringIO
            with redirect_stdout(StringIO()): receipts.verify_role(args)
        except Exception as exc: raise SmokeFailure(role + " ECS role observation verification failed") from exc
        results[role] = {k: hashlib.sha256(files[k].read_bytes()).hexdigest() for k in files} | {"runtime_config_sha256": hashlib.sha256(cfg_raw).hexdigest()}
    if type(c["expected_evidence"]) is not dict or not c["expected_evidence"] or len(c["expected_evidence"]) > 100: raise SmokeFailure("expected evidence map malformed")
    for evidence_id, provenance in c["expected_evidence"].items():
        if not ID.fullmatch(evidence_id) or type(provenance) is not dict or not provenance: raise SmokeFailure("expected evidence provenance malformed")
    context_digest = hashlib.sha256(raw).hexdigest()
    binding_digest = hashlib.sha256(json.dumps(results, sort_keys=True, separators=(",", ":")).encode()).hexdigest()
    return VerifiedSmokeBindings(c["run_id"], c["source_id"], c["source_sha"], c["dataset_source_sha256"], c["origin"], c["principal"], c["expected_evidence"], context_digest, binding_digest, results, c, str(base), _BINDING_TOKEN)


@dataclass(frozen=True)
class HttpResult:
    status: int
    headers: dict[str, str]
    body: bytes


def validate_origin(origin: str) -> None:
    p = urlsplit(origin)
    if p.scheme != "https" or not p.hostname or p.username or p.password or p.path not in ("", "/") or p.query or p.fragment:
        raise SmokeFailure("origin must be a credential-free HTTPS origin")


def _transport_worker(conn, transport, args):
    try:
        if os.name != "posix":
            raise SmokeFailure("supervised HTTP is unsupported on this platform")
        os.setsid()
        # The forked transport uses only Python's default trust roots. Never
        # inherit caller-selected CA bundles into this authenticated request.
        for name in ("SSL_CERT_FILE", "SSL_CERT_DIR", "CURL_CA_BUNDLE", "REQUESTS_CA_BUNDLE"):
            os.environ.pop(name, None)
        method, url, headers, body, timeout, token = args
        validate_origin(urlsplit(url).scheme + "://" + urlsplit(url).netloc)
        if transport is tls_transport:
            result = _tls_request(method, url, headers, body, timeout)
        else:
            result = transport(method, url, headers, body, timeout)
        if type(result) is not HttpResult or type(result.body) is not bytes or len(result.body) > 1_048_576:
            raise SmokeFailure("invalid or oversized HTTP response")
        if token.encode() in result.body or token in json.dumps(result.headers, sort_keys=True):
            raise SmokeFailure("configured bearer token reflected by response")
        envelope = json.dumps({"status": result.status, "headers": result.headers,
                               "body": result.body.decode("latin1")}, separators=(",", ":")).encode()
        if len(envelope) > 1_100_000:
            raise SmokeFailure("HTTP response envelope exceeds bound")
        conn.send_bytes(envelope)
    except BaseException as exc:
        safe = "HTTP child failed: " + type(exc).__name__
        try: conn.send_bytes(json.dumps({"error": safe}).encode())
        except Exception: pass
    finally:
        conn.close()


def supervised_transport(method: str, url: str, headers: dict[str, str], body: bytes | None,
                         timeout: float, *, transport=None) -> HttpResult:
    if os.name != "posix":
        raise SmokeFailure("supervised HTTP is unsupported on this platform")
    if not 0 < timeout <= SMOKE_SECONDS:
        raise SmokeFailure("invalid HTTP child deadline")
    parent, child = multiprocessing.get_context("fork").Pipe(duplex=False)
    proc = multiprocessing.get_context("fork").Process(target=_transport_worker,
        args=(child, transport or tls_transport, (method, url, headers, body, timeout, headers.get("Authorization", "").removeprefix("Bearer "))))
    try:
        proc.start(); child.close()
        end = time.monotonic() + timeout
        if not parent.poll(max(0, end - time.monotonic())):
            try: os.killpg(proc.pid, signal.SIGKILL)
            except ProcessLookupError: proc.kill()
            proc.join(timeout=2)
            raise SmokeFailure("HTTP child exceeded whole-operation deadline")
        raw = parent.recv_bytes(1_100_000)
        proc.join(timeout=2)
        if proc.is_alive():
            try: os.killpg(proc.pid, signal.SIGKILL)
            except ProcessLookupError: proc.kill()
            proc.join(timeout=2)
            raise SmokeFailure("HTTP child did not exit after response")
        if time.monotonic() > end: raise SmokeFailure("HTTP child exceeded whole-operation deadline")
        value = json.loads(raw)
        if "error" in value: raise SmokeFailure(value["error"])
        return HttpResult(value["status"], value["headers"], value["body"].encode("latin1"))
    except (EOFError, OSError, ValueError) as exc:
        raise SmokeFailure("HTTP child IPC failed") from exc
    finally:
        parent.close()
        if proc.is_alive():
            try: os.killpg(proc.pid, signal.SIGKILL)
            except ProcessLookupError: proc.kill()
            proc.join(timeout=2)


def tls_transport(method: str, url: str, headers: dict[str, str], body: bytes | None, timeout: float) -> HttpResult:
    return supervised_transport(method, url, headers, body, timeout)


def _tls_request(method: str, url: str, headers: dict[str, str], body: bytes | None, timeout: float) -> HttpResult:
    request = urllib.request.Request(url, data=body, headers=headers, method=method)
    class NoRedirect(urllib.request.HTTPRedirectHandler):
        def redirect_request(self, req, fp, code, msg, response_headers, newurl):
            return None
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}), NoRedirect,
                                         urllib.request.HTTPSHandler(context=ssl.create_default_context()))
    try:
        with opener.open(request, timeout=timeout) as response:
            payload = _read_deadline_limited(response, timeout)
            return HttpResult(response.status, dict(response.headers.items()), payload)
    except urllib.error.HTTPError as exc:
        return HttpResult(exc.code, dict(exc.headers.items()), _read_deadline_limited(exc, timeout))


def _read_deadline_limited(response, timeout: float) -> bytes:
    deadline = time.monotonic() + timeout
    chunks = bytearray()
    while True:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise SmokeFailure("HTTP response exceeded shared transport deadline")
        sock = getattr(getattr(response, "fp", None), "raw", None)
        sock = getattr(sock, "_sock", None)
        if sock is not None:
            sock.settimeout(remaining)
        chunk = response.read(min(65536, 1_048_577 - len(chunks)))
        if time.monotonic() > deadline:
            raise SmokeFailure("HTTP response exceeded shared transport deadline")
        if not chunk:
            return bytes(chunks)
        chunks.extend(chunk)
        if len(chunks) > 1_048_576:
            raise SmokeFailure("response exceeds 1 MiB")


def _json_response(result: HttpResult) -> dict:
    if not 200 <= result.status < 300 or len(result.body) > 1_048_576:
        raise SmokeFailure("HTTP request failed or response exceeded bounds")
    content_type = next((v for k, v in result.headers.items() if k.lower() == "content-type"), "")
    if not content_type.lower().startswith("application/json"):
        raise SmokeFailure("expected application/json")
    try:
        value = json.loads(result.body)
    except (ValueError, UnicodeDecodeError) as exc:
        raise SmokeFailure("invalid JSON response") from exc
    if type(value) is not dict:
        raise SmokeFailure("response must be a JSON object")
    return value


def run_query_smoke(*, bindings: VerifiedSmokeBindings, token: str, query: str,
                    trace_id: str, transport: Callable = tls_transport,
                    clock: Callable = time.monotonic) -> dict:
    if type(bindings) is not VerifiedSmokeBindings or bindings._token is not _BINDING_TOKEN:
        raise SmokeFailure("verified deployment/campaign bindings are required")
    origin, run_id, principal = bindings.origin, bindings.run_id, bindings.principal
    source_sha256 = bindings.dataset_source_sha256
    expected_evidence_ids = set(bindings.expected_evidence)
    validate_origin(origin)
    if not token or "\n" in token or "\r" in token:
        raise SmokeFailure("bearer token is required")
    for name, value in (("run id", run_id), ("trace id", trace_id), ("principal", principal)):
        if not isinstance(value, str) or not ID.fullmatch(value):
            raise SmokeFailure(f"invalid {name}")
    if not re.fullmatch(r"[0-9a-f]{64}", source_sha256):
        raise SmokeFailure("invalid source SHA-256")
    if not query or len(query.encode("utf-8")) > 4096 or not expected_evidence_ids or any(not ID.fullmatch(x) for x in expected_evidence_ids):
        raise SmokeFailure("query/evidence binding invalid")
    deadline = clock() + SMOKE_SECONDS
    calls = 0
    receipts: list[dict] = []
    headers = {"Authorization": "Bearer " + token, "Accept": "application/json", "X-Trace-Id": trace_id,
               "X-Request-Id": trace_id, "Content-Type": "application/json", "Idempotency-Key": trace_id}

    def call(method: str, path: str, payload: dict | None = None) -> dict:
        nonlocal calls
        if calls >= MAX_CALLS or clock() >= deadline:
            raise SmokeFailure("smoke call/deadline bound exceeded")
        calls += 1
        request_body = json.dumps(payload, separators=(",", ":")).encode() if payload is not None else None
        remaining = max(0.1, deadline - clock())
        result = supervised_transport(method, origin + path, headers, request_body, min(10.0, remaining), transport=transport)
        if clock() > deadline:
            raise SmokeFailure("smoke transport exceeded shared 90 second deadline")
        response = _json_response(result)
        receipts.append({"method": method, "path": path, "status": result.status,
                         "response_sha256": hashlib.sha256(result.body).hexdigest(),
                         "trace_id": next((v for k, v in result.headers.items() if k.lower() == "x-trace-id"), "")})
        return response

    submitted = call("POST", "/v1/query", {"question": query, "constraints": {},
        "analysis": {"includeTeamSize": False, "includeBridgeMetrics": False,
                     "includeCommunities": False, "includePaths": False},
        "retrieval": {"graphLimit": 10, "vectorLimit": 10, "maxPathDepth": 1},
        "output": {"includeEvidence": True, "includeScores": False, "includeUncertainty": False},
        "mode": "asynchronous"})
    query_id = submitted.get("queryId")
    job_id = submitted.get("jobId")
    status_path = submitted.get("statusUrl")
    if not isinstance(query_id, str) or not re.fullmatch(r"query:[a-z][a-z0-9_-]{0,31}:[0-9a-f]{64}", query_id):
        raise SmokeFailure("query response lacks a valid queryId")
    if not isinstance(job_id, str) or not re.fullmatch(r"job-[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}", job_id) or status_path != "/v1/jobs/" + job_id:
        raise SmokeFailure("asynchronous submission lacks exact job identity/status path")
    job = None
    while calls < MAX_CALLS and clock() < deadline:
        candidate = call("GET", status_path)
        if candidate.get("jobId") != job_id or candidate.get("queryId") != query_id:
            raise SmokeFailure("job completion identity mismatch")
        state = candidate.get("state")
        if state in ("FAILED", "CANCELLED", "TIMED_OUT"):
            raise SmokeFailure("asynchronous query job failed")
        if state == "SUCCEEDED":
            job = candidate
            break
        if state not in ("PENDING", "QUEUED", "RUNNING"):
            raise SmokeFailure("unknown asynchronous job state")
    if job is None or job.get("resultUrl") != "/v1/query-results/" + query_id:
        raise SmokeFailure("job completion/result path identity mismatch")
    result = call("GET", job["resultUrl"])
    if result.get("queryId") != query_id or result.get("mode") != "synchronous" or not isinstance(result.get("links"), dict) or result["links"].get("evidence") != "/v1/queries/" + query_id + "/evidence":
        raise SmokeFailure("result identity/evidence path mismatch")
    evidence = call("GET", result["links"]["evidence"])
    entries = evidence.get("evidence")
    ids = {item.get("evidenceId") for item in entries if type(item) is dict} if type(entries) is list else set()
    if evidence.get("queryId") != query_id or ids != expected_evidence_ids:
        raise SmokeFailure("evidence identity or expected evidence set mismatch")
    # Bind run/source to the immutable deployment manifest and verified task definitions.
    # The live API projection is checked using fields it actually exposes.
    if any(type(item) is not dict or not isinstance(item.get("evidenceType"), str)
           or type(item.get("provenance")) is not dict for item in entries):
        raise SmokeFailure("evidence items lack the service EvidenceProjection provenance contract")
    if not evidence.get("evidence") or any(not item.get("provenance") for item in entries):
        raise SmokeFailure("evidence source/chunk provenance is empty")
    for item in entries:
        expected = bindings.expected_evidence[item["evidenceId"]]
        actual = item["provenance"]
        if any(actual.get(key) != value for key, value in expected.items()):
            raise SmokeFailure("evidence provenance differs from frozen expected projection")
    return {"status": "PASS", "run_id": run_id, "source_sha256": source_sha256, "trace_id": trace_id,
            "source_git_sha": bindings.source_sha, "source_id": bindings.source_id, "principal": principal,
            "context_sha256": bindings.context_sha256, "bindings_sha256": bindings.bindings_sha256,
            "context": bindings.context_document, "role_verifications": bindings.role_results,
            "query_id": query_id, "calls": calls, "receipts": receipts}


def classify_alarms(alarms: list[dict]) -> list[dict]:
    if type(alarms) is not list or not alarms:
        raise SmokeFailure("alarm inventory missing")
    output = []
    for alarm in alarms:
        if type(alarm) is not dict or not isinstance(alarm.get("name"), str) or alarm.get("state") not in ("ALARM", "OK", "INSUFFICIENT_DATA"):
            raise SmokeFailure("malformed alarm inventory")
        output.append({"name": alarm["name"], "state": alarm["state"], "healthy": alarm["state"] == "OK"})
    if any(not row["healthy"] for row in output):
        raise SmokeFailure("one or more selected alarms are not OK")
    return output


def collect_selected_alarms(*, manifest: dict, executor: Callable | None = None, deadline: float,
                            clock: Callable = time.monotonic) -> list[dict]:
    """Collect only alarm names/ARNs selected in a validated release manifest."""
    alarms = manifest.get("alarms") if type(manifest) is dict else None
    if executor is None: raise SmokeFailure("AWS collection executor is disabled")
    if type(alarms) is not list or not alarms or len(alarms) > 32:
        raise SmokeFailure("manifest must name a bounded alarm set")
    names = []
    for item in alarms:
        if type(item) is not dict or set(item) != {"name", "arn", "account", "region"}:
            raise SmokeFailure("malformed manifest alarm binding")
        if not all(isinstance(item[k], str) and item[k] for k in item):
            raise SmokeFailure("incomplete manifest alarm binding")
        match = re.fullmatch(r"arn:aws(?:-[a-z]+)?:cloudwatch:([a-z0-9-]+):(\d{12}):alarm:(.+)", item["arn"])
        if not match or (item["region"], item["account"], item["name"]) != (match.group(1), match.group(2), match.group(3)):
            raise SmokeFailure("manifest alarm ARN/name/account/region mismatch")
        if not re.fullmatch(r"[A-Za-z0-9_./#:-]{1,255}", item["name"]): raise SmokeFailure("invalid alarm name")
        names.append(item["name"])
    if len(set(names)) != len(names) or clock() >= deadline:
        raise SmokeFailure("duplicate alarms or collection deadline exceeded")
    observed = executor(operation="DescribeAlarms", parameters={"names": names}, deadline=deadline)
    if clock() >= deadline:
        raise SmokeFailure("alarm collection deadline exceeded")
    if type(observed) is not dict: raise SmokeFailure("native DescribeAlarms response malformed")
    evidence=observed.pop("_evidence",None)
    if set(observed) != {"MetricAlarms", "CompositeAlarms"} or observed["CompositeAlarms"] != [] or type(observed["MetricAlarms"]) is not list:
        raise SmokeFailure("native DescribeAlarms shape invalid or composite alarms present")
    rows = observed["MetricAlarms"]
    if {x.get("AlarmName") for x in rows if type(x) is dict} != set(names) or len(rows) != len(names):
        raise SmokeFailure("alarm response differs from exact selected set")
    expected = {x["name"]: x for x in alarms}
    normalized = []
    for item in rows:
        name = item.get("AlarmName"); arn = item.get("AlarmArn"); state = item.get("StateValue")
        binding = expected.get(name)
        if binding is None or arn != binding["arn"] or state not in ("OK", "ALARM", "INSUFFICIENT_DATA"):
            raise SmokeFailure("observed alarm ARN/account/region differs from manifest")
        m = re.fullmatch(r"arn:aws(?:-[a-z]+)?:cloudwatch:([a-z0-9-]+):(\d{12}):alarm:(.+)", arn)
        if not m or (m.group(1), m.group(2)) != (binding["region"], binding["account"]): raise SmokeFailure("alarm ARN identity mismatch")
        normalized.append({"name":name,"arn":arn,"account":m.group(2),"region":m.group(1),"state":state,
                           "raw_sha256":hashlib.sha256(json.dumps(item,sort_keys=True,separators=(",", ":")).encode()).hexdigest()})
    projected=classify_alarms(normalized)
    if evidence is not None:
        for row in projected: row["raw_evidence"]=evidence
    return projected


COLLECTION_OPERATIONS = {
    "DescribeAlarms", "DescribeServices", "ListTasks", "DescribeTasks", "DescribeTaskDefinition", "GetLogEvents", "HeadObject"
}


def aws_read_command(operation: str, parameters: dict) -> list[str]:
    """Return exact AWS CLI read argv; execution is unavailable without an injected runner."""
    if operation not in COLLECTION_OPERATIONS or type(parameters) is not dict:
        raise SmokeFailure("unsupported collection operation")
    def checked_string(value, label, pattern=r"[^\s]{1,2048}"):
        if not isinstance(value,str) or not re.fullmatch(pattern,value) or value.startswith("-"): raise SmokeFailure("invalid " + label)
        return value
    def exact(keys):
        if set(parameters) != set(keys): raise SmokeFailure("collection parameter keys mismatch")
    if operation == "DescribeAlarms":
        exact({"names"})
        names = parameters.get("names")
        if type(names) is not list or not 1 <= len(names) <= 32 or len(set(names)) != len(names) or any(not re.fullmatch(r"[A-Za-z0-9_./#:-]{1,255}",x) or x.startswith("-") for x in names):
            raise SmokeFailure("invalid exact alarm name set")
        return ["aws", "cloudwatch", "describe-alarms", "--alarm-names", *names, "--no-cli-pager", "--no-paginate", "--cli-connect-timeout", "5", "--cli-read-timeout", "10", "--output", "json"]
    if operation == "DescribeServices":
        exact({"cluster","services"}); cluster=checked_string(parameters["cluster"],"cluster ARN",r"arn:aws(?:-[a-z]+)?:ecs:[a-z0-9-]+:\d{12}:cluster/.+"); services=parameters["services"]
        if type(services) is not list or not 1<=len(services)<=10: raise SmokeFailure("invalid services")
        services=[checked_string(x,"service name",r"[A-Za-z0-9_-]{1,255}") for x in services]
        return ["aws", "ecs", "describe-services", "--cluster", cluster, "--services", *services, "--no-cli-pager", "--no-paginate", "--cli-connect-timeout", "5", "--cli-read-timeout", "10", "--output", "json"]
    if operation == "ListTasks":
        exact({"cluster","serviceName"}); cluster=checked_string(parameters["cluster"],"cluster ARN",r"arn:aws(?:-[a-z]+)?:ecs:[a-z0-9-]+:\d{12}:cluster/.+"); service=checked_string(parameters["serviceName"],"service name",r"[A-Za-z0-9_-]{1,255}")
        return ["aws", "ecs", "list-tasks", "--cluster", cluster, "--service-name", service, "--max-results", "10", "--no-cli-pager", "--no-paginate", "--cli-connect-timeout", "5", "--cli-read-timeout", "10", "--output", "json"]
    if operation == "DescribeTasks":
        if set(parameters) not in ({"cluster","tasks"},{"cluster","tasks","serviceName"}): raise SmokeFailure("collection parameter keys mismatch")
        cluster=checked_string(parameters["cluster"],"cluster ARN",r"arn:aws(?:-[a-z]+)?:ecs:[a-z0-9-]+:\d{12}:cluster/.+")
        if "serviceName" in parameters: checked_string(parameters["serviceName"],"service name",r"[A-Za-z0-9_-]{1,255}")
        tasks = parameters.get("tasks")
        if type(tasks) is not list or len(tasks) > 10 or any(not isinstance(x,str) or not re.fullmatch(r"arn:aws(?:-[a-z]+)?:ecs:[a-z0-9-]+:\d{12}:task/.+",x) for x in tasks): raise SmokeFailure("invalid bounded task ARN list")
        return ["aws", "ecs", "describe-tasks", "--cluster", cluster, "--tasks", *tasks, "--no-cli-pager", "--no-paginate", "--cli-connect-timeout", "5", "--cli-read-timeout", "10", "--output", "json"]
    if operation == "GetLogEvents":
        if set(parameters) not in ({"logGroupName", "logStreamName", "startTime", "endTime", "limit", "region"},
                                  {"logGroupName", "logStreamName", "startTime", "endTime", "limit", "region", "nextToken"}):
            raise SmokeFailure("collection parameter keys mismatch")
        group=checked_string(parameters["logGroupName"],"log group",r"/[A-Za-z0-9_./#-]{1,511}")
        stream=checked_string(parameters["logStreamName"],"log stream",r"[A-Za-z0-9_./#-]{1,512}")
        start,end,limit=(parameters[k] for k in ("startTime","endTime","limit"))
        region=checked_string(parameters["region"],"region",r"[a-z]{2}(?:-gov)?-[a-z]+-\d")
        if type(start) is not int or type(end) is not int or end<=start or end-start>600_000 or type(limit) is not int or not 1<=limit<=1000:
            raise SmokeFailure("invalid bounded log time window or page limit")
        argv=["aws", "logs", "get-log-events", "--log-group-name", group, "--log-stream-name", stream,
                "--start-time", str(start), "--end-time", str(end), "--limit", str(limit)]
        if "nextToken" in parameters:
            token=checked_string(parameters["nextToken"],"forward token",r"[A-Za-z0-9+/=_-]{1,2048}")
            argv.extend(["--next-token",token])
        return argv+["--no-cli-pager", "--no-paginate",
                "--cli-connect-timeout", "5", "--cli-read-timeout", "10", "--region", region, "--output", "json"]
    if operation == "HeadObject":
        exact({"bucket", "key", "expectedBucketOwner", "region"})
        bucket = checked_string(parameters["bucket"], "S3 bucket", r"[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]")
        key = checked_string(parameters["key"], "S3 object key", r"[A-Za-z0-9!_.*'()/+=,@$%:-]{1,1024}")
        owner = checked_string(parameters["expectedBucketOwner"], "expected bucket owner", r"[0-9]{12}")
        region = checked_string(parameters["region"], "AWS region", r"[a-z]{2}(?:-gov)?-[a-z]+-\d")
        return ["aws", "s3api", "head-object", "--bucket", bucket, "--key", key,
                "--expected-bucket-owner", owner, "--region", region, "--no-cli-pager",
                "--cli-connect-timeout", "5", "--cli-read-timeout", "10", "--output", "json"]
    exact({"taskDefinition"}); td=checked_string(parameters["taskDefinition"],"task definition ARN",r"arn:aws(?:-[a-z]+)?:ecs:[a-z0-9-]+:\d{12}:task-definition/.+:[0-9]+")
    return ["aws", "ecs", "describe-task-definition", "--task-definition", td, "--include", "TAGS", "--no-cli-pager", "--no-paginate", "--cli-connect-timeout", "5", "--cli-read-timeout", "10", "--output", "json"]


class BoundedCollectionRunner:
    """Explicit callable; only executes closed collection recipes through bounded-command.py."""
    def __init__(self, evidence_dir, *, region, profile=None, clock=time.monotonic, popen=None, environment=None):
        self.root=Path(evidence_dir); self.region=region; self.profile=profile; self.clock=clock; self.popen=popen or subprocess.run; self.calls=0; self.environment=dict(environment) if environment is not None else os.environ.copy()
        if not re.fullmatch(r"[a-z]{2}(?:-gov)?-[a-z]+-\d",region): raise SmokeFailure("invalid frozen AWS region")
        if profile is not None and not re.fullmatch(r"[A-Za-z0-9_-]{1,64}",profile): raise SmokeFailure("invalid frozen AWS profile name")
        self.root.mkdir(parents=True,exist_ok=False)
        self.helper=Path(__file__).with_name("bounded-command.py").resolve()
    def __call__(self, *, argv, deadline):
        if os.name != "posix": raise SmokeFailure("bounded collection helper requires POSIX process containment")
        if self.calls>=COLLECTION_MAX_CALLS or not isinstance(argv,list) or not argv or argv[0]!="aws" or self.clock()>=deadline: raise SmokeFailure("bounded collection call/deadline cap exceeded")
        self.calls+=1; n=self.calls; stem=f"call-{n:02d}"
        out=self.root/(stem+".stdout"); err=self.root/(stem+".stderr"); pending=self.root/(stem+".pending.json"); result=self.root/(stem+".result.json")
        remaining=deadline-self.clock()
        if not math.isfinite(remaining) or remaining<=0: raise SmokeFailure("collection deadline expired")
        pending.write_text(json.dumps({"argv":argv,"deadline":deadline,"stdout":str(out),"stderr":str(err)},sort_keys=True),encoding="utf-8")
        helper_argv=[sys.executable,str(self.helper),"--timeout",str(min(remaining,30)),"--deadline",str(deadline),"--stdout",str(out),"--stderr",str(err),"--","aws",*argv[1:]]
        env=self.environment.copy(); env["AWS_MAX_ATTEMPTS"]="1"; env["AWS_REGION"]=self.region; env["AWS_DEFAULT_REGION"]=self.region; env["AWS_EC2_METADATA_DISABLED"]="true"; env["AWS_IGNORE_CONFIGURED_ENDPOINT_URLS"]="true"; env["AWS_CLI_AUTO_PROMPT"]="off"
        if self.profile is not None: env["AWS_PROFILE"]=self.profile
        completed=self.popen(helper_argv,env=env,stdin=subprocess.DEVNULL,stdout=subprocess.PIPE,stderr=subprocess.PIPE,check=False)
        record={"returncode":completed.returncode,"stdout":str(out),"stderr":str(err),"pending":str(pending)}
        result.write_text(json.dumps(record,sort_keys=True),encoding="utf-8")
        if completed.returncode: raise SmokeFailure("bounded AWS read failed; evidence retained")
        raw=out.read_bytes()
        try:
            if not raw and argv[:3]==["aws","s3api","head-bucket"]: value={}
            else: value=json.loads(raw)
        except (ValueError,UnicodeDecodeError) as exc: raise SmokeFailure("AWS response JSON invalid; raw evidence retained") from exc
        if type(value) is not dict: raise SmokeFailure("AWS response must be a JSON object")
        return value | {"_evidence":{"stdout":str(out),"sha256":hashlib.sha256(raw).hexdigest(),"result":str(result)}}


def execute_collection_read(operation: str, parameters: dict, *, deadline: float, runner=None,
                            clock: Callable = time.monotonic):
    if runner is None:
        raise SmokeFailure("AWS collection executor is disabled; offline adapter only")
    argv = aws_read_command(operation, parameters)
    if clock() >= deadline: raise SmokeFailure("collection deadline expired before command")
    result = runner(argv=argv, deadline=deadline)
    if clock() >= deadline: raise SmokeFailure("collection command exceeded deadline")
    if type(result) is not dict: raise SmokeFailure("collection command returned malformed JSON")
    return result


def collect_ecs_snapshot(*, manifest: dict, executor: Callable | None = None, deadline: float,
                         clock: Callable = time.monotonic) -> dict:
    """Issue only closed, manifest-scoped ECS read recipes through an injected adapter."""
    roles = manifest.get("roles") if type(manifest) is dict else None
    if type(roles) is not dict or set(roles) != set(ROLES):
        raise SmokeFailure("ECS collection requires the exact seven manifest roles")
    if executor is None: raise SmokeFailure("AWS collection executor is disabled")
    recipes = []
    for role in ROLES:
        item = roles[role]
        if type(item) is not dict or not all(isinstance(item.get(k), str) and item[k] for k in ("cluster_arn", "service_name", "task_definition_arn")):
            raise SmokeFailure("incomplete ECS role collection binding")
        recipes.extend((("DescribeServices", {"cluster": item["cluster_arn"], "services": [item["service_name"]]}),
                        ("ListTasks", {"cluster": item["cluster_arn"], "serviceName": item["service_name"]}),
                        ("DescribeTaskDefinition", {"taskDefinition": item["task_definition_arn"]})))
    results = []
    started = clock()
    if len(recipes) > 21 or deadline - started > COLLECTION_SECONDS:
        deadline = min(deadline, started + COLLECTION_SECONDS)
    for operation, parameters in recipes:
        if clock() >= deadline or operation not in COLLECTION_OPERATIONS:
            raise SmokeFailure("ECS collection call/deadline bound exceeded")
        value = executor(operation=operation, parameters=parameters, deadline=deadline)
        if clock() >= deadline:
            raise SmokeFailure("ECS collection deadline exceeded")
        if type(value) is not dict:
            raise SmokeFailure("ECS adapter returned malformed response")
        if "_evidence" not in value or not isinstance(value["_evidence"].get("sha256"),str):
            raise SmokeFailure("ECS response lacks immutable raw evidence reference")
        if operation=="ListTasks" and ("taskArns" not in value or "nextToken" in value):
            raise SmokeFailure("ListTasks incomplete or malformed; paging is disabled")
        if operation=="DescribeServices" and (type(value.get("services")) is not list or len(value["services"])!=1 or value.get("failures") not in ([],None)):
            raise SmokeFailure("DescribeServices native response incomplete")
        if operation=="DescribeTaskDefinition" and type(value.get("taskDefinition")) is not dict:
            raise SmokeFailure("DescribeTaskDefinition native response malformed")
        results.append({"operation": operation, "parameters": parameters, "response": value})
    # DescribeTasks is driven only by task ARNs returned by the corresponding bounded ListTasks.
    for i in range(0, len(results), 3):
        listing = results[i + 1]["response"]
        arns = listing.get("taskArns")
        if type(arns) is not list or len(arns) > 10 or any(not isinstance(x, str) or not re.fullmatch(r"arn:aws(?:-[a-z]+)?:ecs:[a-z0-9-]+:\d{12}:task/.+",x) for x in arns):
            raise SmokeFailure("manifest-scoped ListTasks response malformed")
        params = {"cluster": results[i]["parameters"]["cluster"], "tasks": arns,
                  "serviceName": results[i]["parameters"]["services"][0]}
        if clock() >= deadline: raise SmokeFailure("ECS collection deadline exceeded")
        value = executor(operation="DescribeTasks", parameters=params, deadline=deadline)
        if type(value) is not dict or "_evidence" not in value or type(value.get("tasks")) is not list or value.get("failures") not in ([],None) or len(value["tasks"])!=len(arns): raise SmokeFailure("ECS DescribeTasks response malformed or incomplete")
        results.append({"operation":"DescribeTasks", "parameters":params, "response":value})
        if len(results) > 28: raise SmokeFailure("ECS collection call bound exceeded")
    return {"status":"LOCAL_COLLECTION_ONLY", "calls":results}


def collect_service_drain(*, bindings: VerifiedSmokeBindings, start_utc: str, end_utc: str,
                          evidence_dir: str | Path, executor: Callable | None = None,
                          page_limit: int = 1000, deadline: float | None = None,
                          clock: Callable = time.monotonic) -> dict:
    """Collect native service_drain events only from hash-bound current ECS tasks.

    Future live use requires explicit authorization and logs:GetLogEvents scoped to
    these selected log streams. It performs at most two reads per task, no paging
    loop, no discovery, and shares a 120-second/32-call bound. This is LOCAL_BINDINGS,
    not AWS approval; raw logs alone do not establish task or collector identity.
    """
    if type(bindings) is not VerifiedSmokeBindings or bindings._token is not _BINDING_TOKEN:
        raise SmokeFailure("verified smoke bindings required")
    def utc_ms(value):
        if not isinstance(value,str) or not re.fullmatch(r"\d{4}-\d\d-\d\dT\d\d:\d\d:\d\dZ",value):
            raise SmokeFailure("drain window must use whole-second UTC timestamps")
        try: return int(datetime.strptime(value,"%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=timezone.utc).timestamp()*1000)
        except ValueError as exc: raise SmokeFailure("invalid drain UTC timestamp") from exc
    start,end=utc_ms(start_utc),utc_ms(end_utc)
    if end<=start or end-start>600_000 or type(page_limit) is not int or not 1<=page_limit<=1000:
        raise SmokeFailure("drain collection window/page bound invalid")
    if executor is None: raise SmokeFailure("AWS collection executor is disabled")
    started=clock(); deadline=min(deadline if deadline is not None else started+COLLECTION_SECONDS,started+COLLECTION_SECONDS)
    root=Path(evidence_dir); root.mkdir(parents=True,exist_ok=True)
    collected=[]; normalized_roles={}; calls=0; identities=set()
    for role in ROLES:
        ctx=bindings.context_document
        base=Path(bindings.context_base)
        task_path,_=_bounded_file(base,ctx["observations"][role]["tasks"]["path"],1048576)
        td_path,_=_bounded_file(base,ctx["observations"][role]["task_definition"]["path"],1048576)
        tasks_doc=json.loads(task_path.read_bytes()); td_doc=json.loads(td_path.read_bytes())
        task_rows=tasks_doc.get("tasks")
        if type(task_rows) is not list or len(task_rows)!=1: raise SmokeFailure(role+" requires exactly one verified current task")
        task=task_rows[0]; task_arn=task.get("taskArn")
        m=re.fullmatch(r"arn:aws(?:-[a-z]+)?:ecs:([a-z0-9-]+):(\d{12}):task/[^/]+/([A-Za-z0-9_-]+)",str(task_arn))
        if not m: raise SmokeFailure("verified task ARN malformed")
        region,account,task_id=m.groups(); identities.add((region,account))
        td_arn=td_doc.get("taskDefinition",{}).get("taskDefinitionArn")
        td_identity=re.fullmatch(r"arn:aws(?:-[a-z]+)?:ecs:([a-z0-9-]+):(\d{12}):task-definition/.+:[0-9]+",str(td_arn))
        if not td_identity or td_identity.groups()!=(region,account): raise SmokeFailure("task and task-definition AWS identity mismatch")
        td=td_doc.get("taskDefinition",{}); containers=td.get("containerDefinitions")
        if type(containers) is not list or len(containers)!=1 or containers[0].get("name")!=role:
            raise SmokeFailure(role+" task definition container binding invalid")
        image_digest=task.get("containers",[{}])[0].get("imageDigest") if type(task.get("containers")) is list and len(task["containers"])==1 else None
        if not isinstance(image_digest,str) or not re.fullmatch(r"sha256:[0-9a-f]{64}",image_digest):
            raise SmokeFailure(role+" verified current image digest missing")
        options=containers[0].get("logConfiguration",{}).get("options",{})
        if containers[0].get("logConfiguration",{}).get("logDriver")!="awslogs" or type(options) is not dict:
            raise SmokeFailure(role+" task definition has no bound awslogs configuration")
        group,prefix,log_region=(options.get("awslogs-group"),options.get("awslogs-stream-prefix"),options.get("awslogs-region"))
        if not isinstance(group,str) or not re.fullmatch(r"/[A-Za-z0-9_./#-]{1,511}",group) or not isinstance(prefix,str) or not re.fullmatch(r"[A-Za-z0-9_./#-]{1,128}",prefix) or log_region!=region:
            raise SmokeFailure(role+" awslogs group/region/prefix binding invalid")
        stream=f"{prefix}/{role}/{task_id}"
        previous_token=None
        for read_no in range(2):
            if read_no and previous_token is None:
                break
            if calls>=COLLECTION_MAX_CALLS or clock()>=deadline: raise SmokeFailure("drain collection call/deadline bound exceeded")
            calls+=1
            params={"logGroupName":group,"logStreamName":stream,"startTime":start,"endTime":end,"limit":page_limit,"region":region}
            if read_no and previous_token is not None: params["nextToken"]=previous_token
            value=executor(operation="GetLogEvents",parameters=params,deadline=deadline)
            if clock()>=deadline or type(value) is not dict: raise SmokeFailure("drain collection deadline/response invalid")
            evidence=value.get("_evidence")
            if type(evidence) is not dict or not re.fullmatch(r"[0-9a-f]{64}",str(evidence.get("sha256"))) or not isinstance(evidence.get("stdout"),str):
                raise SmokeFailure("native log response lacks raw hash/path provenance")
            if set(value)-{"events","nextForwardToken","_evidence"} or type(value.get("events")) is not list or len(value["events"])>page_limit:
                raise SmokeFailure("native GetLogEvents response malformed or over page limit")
            drains=[]
            for event in value["events"]:
                if type(event) is not dict or set(event)!={"timestamp","message","ingestionTime"} or type(event["timestamp"]) is not int or type(event["ingestionTime"]) is not int or not isinstance(event["message"],str):
                    raise SmokeFailure("native log event shape invalid")
                if not start<=event["timestamp"]<=end: continue
                try: message=json.loads(event["message"])
                except ValueError: continue
                if type(message) is dict and message.get("event")=="service_drain": drains.append((event,message))
            if len(drains)>1:
                canonical={json.dumps(x[1],sort_keys=True,separators=(",",":")) for x in drains}
                if len(canonical)>1: raise SmokeFailure(role+" has conflicting service_drain events")
                drains=drains[:1]
            previous_token=value.get("nextForwardToken")
            if not drains:
                if previous_token is None: raise SmokeFailure(role+" service_drain event missing in bounded reads; status unknown")
                continue
            event,message=drains[0]
            if set(message)!={"event","drained","uncertainWork","interrupted","executorTerminationUncertain"} or type(message.get("drained")) is not bool or type(message.get("uncertainWork")) is not int or message["uncertainWork"]<0 or type(message.get("interrupted")) is not bool or type(message.get("executorTerminationUncertain")) is not bool:
                raise SmokeFailure(role+" service_drain schema invalid")
            if not message["drained"] or message["uncertainWork"]!=0 or message["interrupted"] or message["executorTerminationUncertain"]:
                raise SmokeFailure(role+" service drain is not proven quiescent")
            message_bytes=event["message"].encode("utf-8")
            event_path=root/(role+"-service-drain-event.json")
            event_sha=write_immutable_bytes(event_path,message_bytes)
            message_sha=hashlib.sha256(message_bytes).hexdigest()
            normalized_roles[role]={"task_definition_arn":td_arn,"config_sha256":bindings.role_results[role]["runtime_config_sha256"],
                              "image_digest":image_digest,"admissions_stopped":True,"unfinished":message["uncertainWork"],
                              "uncertain":message["uncertainWork"],"interrupted":message["interrupted"],
                              "service_drain_file":str(event_path),"service_drain_sha256":event_sha}
            collected.append({"role":role,"status":"LOCAL_BINDINGS","drained":True,
                              "task_arn":task_arn,"task_definition_sha256":bindings.role_results[role]["task_definition"],
                              "runtime_config_sha256":bindings.role_results[role]["runtime_config_sha256"],
                              "image_digest":image_digest,"raw_event_path":str(event_path),"raw_event_sha256":event_sha,
                              "raw_response_path":evidence["stdout"],"raw_response_sha256":evidence["sha256"],
                              "message_sha256":message_sha,"window_start_utc":start_utc,
                              "window_end_utc":end_utc,"page_limit":page_limit,"reads_for_task":read_no+1,
                              "page_coverage":"bounded GetLogEvents page(s); exhaustive history not established",
                              "next_forward_token_present":("nextForwardToken" in value)})
            break
        else: raise SmokeFailure(role+" service_drain event missing in bounded reads; status unknown")
    if len(identities)!=1 or calls>COLLECTION_MAX_CALLS or clock()>=deadline:
        raise SmokeFailure("drain task identities or overall bound invalid")
    drain_set={"current_manifest_sha256":ctx["deployment_manifest"]["sha256"],"current_git_sha":ctx["source_sha"],
               "captured_at_start":start_utc,"captured_at_end":end_utc,"roles":normalized_roles}
    return {"status":"LOCAL_BINDINGS","aws_approval":False,"calls":calls,"duration_bound_seconds":COLLECTION_SECONDS,
            "rollback_gate_drain_set":drain_set,
            "observations":collected,"task_identities":[{"region":next(iter(identities))[0],"account":next(iter(identities))[1]}]}


def collect_failure_report(primary_error: str, collector: Callable, *, report_writer: Callable | None = None,
                           clock: Callable = time.monotonic) -> dict:
    started = clock()
    try:
        data = collector(deadline=started + COLLECTION_SECONDS)
        if clock() > started + COLLECTION_SECONDS:
            raise TimeoutError("collection deadline exceeded")
        report = {"primary_failure": primary_error, "collection_status": "PASS", "collection": data,
                  "reporting_status": "PENDING"}
    except Exception as exc:  # collection failure remains distinct from primary failure
        report = {"primary_failure": primary_error, "collection_status": "FAIL",
                  "collection_error_type": type(exc).__name__, "reporting_status": "PENDING"}
    if report_writer is not None:
        try:
            # The archive records the state known before persistence.  The receipt
            # is returned out-of-band so serialized bytes never claim their own write succeeded.
            report_writer(copy.deepcopy(report))
            report = dict(report)
            report["persistence_receipt"] = {"status": "WRITER_RETURNED", "artifact_sha256": None}
        except Exception as exc:
            report = dict(report)
            report["persistence_receipt"] = {"status": "FAILED", "error_type": type(exc).__name__}
    return report


def assemble_local_release_report(*, bindings: VerifiedSmokeBindings, primary_outcome: str,
                                  observations: list[dict], captured_at: str) -> dict:
    """Assemble a redacted, hash-bound local record; this is not AWS attestation."""
    if type(bindings) is not VerifiedSmokeBindings or bindings._token is not _BINDING_TOKEN:
        raise SmokeFailure("release report requires verified local bindings")
    if primary_outcome not in ("PASS", "FAIL", "UNKNOWN", "ALARM", "INSUFFICIENT_DATA"):
        raise SmokeFailure("invalid primary outcome")
    if type(observations) is not list or len(observations) > 64:
        raise SmokeFailure("observation references must be a bounded list")
    try:
        parsed_capture = datetime.fromisoformat(captured_at.replace("Z", "+00:00"))
        if parsed_capture.tzinfo is None or parsed_capture.utcoffset() != timedelta(0):
            raise ValueError("capture timestamp must be UTC-aware")
    except (ValueError, AttributeError, TypeError):
        raise SmokeFailure("invalid report capture timestamp")
    projected = []
    verified_kinds = set()
    seen = set()
    for ref in observations:
        if type(ref) is not dict or set(ref) != {"kind", "path", "sha256", "identity", "outcome"}:
            raise SmokeFailure("malformed observation reference")
        kind, path, digest, identity, outcome = (ref[k] for k in ("kind", "path", "sha256", "identity", "outcome"))
        if kind not in ("smoke", "alarms", "ecs", "drain") or outcome not in ("PASS", "FAIL", "UNKNOWN", "ALARM", "INSUFFICIENT_DATA"):
            raise SmokeFailure("invalid observation kind or outcome")
        if identity != "all" and identity not in ROLES:
            raise SmokeFailure("invalid observation identity")
        if not isinstance(digest, str) or not re.fullmatch(r"[0-9a-f]{64}", digest):
            raise SmokeFailure("invalid observation digest")
        p = Path(path)
        if p.is_symlink() or not p.is_file() or p.stat().st_size > 1_048_576:
            raise SmokeFailure("observation must reference a bounded regular local file")
        raw = p.read_bytes()
        if hashlib.sha256(raw).hexdigest() != digest:
            raise SmokeFailure("observation raw hash mismatch")
        try:
            document = json.loads(raw)
        except (ValueError, UnicodeDecodeError) as exc:
            raise SmokeFailure("observation JSON is invalid") from exc
        native_alarm_output = kind == "alarms" and type(document) is list
        if type(document) is not dict and not native_alarm_output:
            raise SmokeFailure("observation JSON has no supported native shape")
        # Never copy caller content into the report; reject obvious secret-bearing keys.
        def check_keys(value):
            if type(value) is dict:
                for key, child in value.items():
                    if not isinstance(key, str) or re.search(r"token|authorization|password|secret|private.?answer|response.?body|bearer", key, re.I):
                        raise SmokeFailure("observation contains a prohibited field")
                    check_keys(child)
            elif type(value) is list:
                for child in value: check_keys(child)
        check_keys(document)
        if native_alarm_output:
            if not document or any(type(row) is not dict or set(row) != {"name", "state", "healthy", "raw_evidence"} for row in document):
                raise SmokeFailure("native alarm observation shape invalid")
            states = {row["state"] for row in document}
            if any(row["state"] not in ("OK", "ALARM", "INSUFFICIENT_DATA") or type(row["healthy"]) is not bool or
                   row["healthy"] != (row["state"] == "OK") or type(row["raw_evidence"]) is not dict or
                   set(row["raw_evidence"]) != {"stdout", "sha256", "result"} or
                   not re.fullmatch(r"[0-9a-f]{64}", str(row["raw_evidence"].get("sha256")))
                   for row in document):
                raise SmokeFailure("native alarm observation values invalid")
            expected = "ALARM" if "ALARM" in states else "INSUFFICIENT_DATA" if "INSUFFICIENT_DATA" in states else "PASS"
            if outcome != expected or identity not in ("all",) and identity not in {row["name"] for row in document}:
                raise SmokeFailure("native alarm observation identity/outcome mismatch")
            verified_kinds.add(kind)
        marker = (kind, identity)
        if marker in seen: raise SmokeFailure("duplicate observation identity")
        seen.add(marker)
        projected.append({"kind": kind, "raw_path": str(p), "raw_sha256": digest,
                          "identity": identity, "outcome": outcome,
                          "verification": "NATIVE_ADAPTER_OUTPUT" if native_alarm_output else "UNVERIFIED_OUTCOME_CLAIM"})
    missing_kinds = sorted({"smoke", "alarms", "ecs", "drain"} - verified_kinds)
    return {"schema": "scholarchain.local-release-report.v1", "status": "LOCAL_BINDINGS_ONLY",
            "qualification": "LIVE_QUALIFICATION_PENDING", "aws_acceptance": False,
            "captured_at": captured_at, "primary_outcome": primary_outcome,
            "missing_kinds": missing_kinds,
            "outcome_status": "CLAIM_NOT_VERIFIED" if missing_kinds else "LOCAL_OBSERVATIONS_VERIFIED",
            "context_sha256": bindings.context_sha256, "bindings_sha256": bindings.bindings_sha256,
            "source_git_sha": bindings.source_sha,
            "role_observations": {r: {"task_definition_sha256": v["task_definition"],
                "runtime_config_sha256": v["runtime_config_sha256"], "image_digest": None,
                "image_digest_status": "NOT_PRESENT_IN_VERIFIED_SMOKE_BINDINGS"}
                for r, v in bindings.role_results.items()}, "observations": projected}


def write_immutable_bytes(path: str | Path, payload: bytes) -> str:
    """Create an exact byte artifact once with exclusive, no-follow semantics."""
    target=Path(path); flags=os.O_WRONLY|os.O_CREAT|os.O_EXCL
    if hasattr(os,"O_NOFOLLOW"): flags|=os.O_NOFOLLOW
    fd=os.open(target,flags,0o600)
    with os.fdopen(fd,"wb",closefd=True) as stream:
        stream.write(payload); stream.flush(); os.fsync(stream.fileno())
    return hashlib.sha256(payload).hexdigest()


def write_immutable_receipt(path: str | Path, report: dict) -> str:
    """Create a redacted JSON receipt exactly once; never overwrite evidence."""
    target = Path(path)
    payload = json.dumps(report, sort_keys=True, separators=(",", ":")).encode("utf-8") + b"\n"
    flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL
    if hasattr(os, "O_NOFOLLOW"):
        flags |= os.O_NOFOLLOW
    fd = os.open(target, flags, 0o600)
    try:
        with os.fdopen(fd, "wb", closefd=True) as stream:
            stream.write(payload)
            stream.flush()
            os.fsync(stream.fileno())
    except Exception:
        # Preserve a possibly partial receipt as evidence; never unlink/retry.
        raise
    return hashlib.sha256(payload).hexdigest()


def verify_drain_admission(*, current_sha: str, previous_sha: str, current_fingerprint: str,
                           previous_fingerprint: str, admission_stopped: bool,
                           in_flight: int | None, uncertain: int | None,
                           compatibility: str | None) -> dict:
    sha = re.compile(r"[0-9a-f]{40}\Z")
    digest = re.compile(r"[0-9a-f]{64}\Z")
    if not sha.fullmatch(current_sha) or not sha.fullmatch(previous_sha) or current_sha == previous_sha:
        raise SmokeFailure("release revisions must be distinct full Git SHA fingerprints")
    if not digest.fullmatch(current_fingerprint) or not digest.fullmatch(previous_fingerprint):
        raise SmokeFailure("current and previous release fingerprints are required")
    if admission_stopped is not True or type(in_flight) is not int or in_flight != 0 or type(uncertain) is not int or uncertain != 0:
        raise SmokeFailure("drain state is not proven quiescent")
    if compatibility != "COMPATIBLE":
        raise SmokeFailure("state compatibility is unknown or incompatible")
    return {"admitted": True, "current_sha": current_sha, "previous_sha": previous_sha,
            "current_fingerprint": current_fingerprint, "previous_fingerprint": previous_fingerprint}


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("operation", choices=("smoke", "rollback-admission", "release-report"))
    parser.parse_args()
    parser.error("LOCAL_ONLY hard guard: operational transports remain disabled pending separate reviewed activation")
    return 2


if __name__ == "__main__":
    raise SystemExit(main())
