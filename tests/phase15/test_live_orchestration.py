"""Cross-boundary tests for Phase 15 live orchestration with synthetic transports."""
from __future__ import annotations

import hashlib
import base64
import copy
import importlib.util
import importlib
import json
import os
import socket
from pathlib import Path
import tempfile
import threading
import time
import unittest
import sys
from datetime import datetime, timezone
from contextlib import redirect_stderr, redirect_stdout
from io import StringIO
from unittest import mock


ROOT = Path(__file__).resolve().parents[2]
SOURCE = ROOT / "experiments/phase15/live_runner.py"
SPEC = importlib.util.spec_from_file_location("phase15_live_runner_under_test", SOURCE)
LIVE = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(LIVE)

SHA = "a" * 64
_HELPERS_SPEC = importlib.util.spec_from_file_location("phase14_readonly_fixtures_for_phase15", ROOT / "scripts/phase14/test_operations.py")
HELPERS = importlib.util.module_from_spec(_HELPERS_SPEC)
_HELPERS_SPEC.loader.exec_module(HELPERS)


def metric_projection(phase: str) -> dict:
    if phase in ("D", "E"):
        roles = HELPERS.ops.ROLES
        projection = {}
        for role in roles:
            projection[f"cpu_{role}"] = "ecs_cpu_percent"
            projection[f"mem_{role}"] = "ecs_memory_percent"
        projection["dynamodb_read_throttles"] = "dynamodb_read_throttles"
        projection["dynamodb_write_throttles"] = "dynamodb_write_throttles"
        return projection
    names = sorted(LIVE._required_metrics(phase))
    return {f"q{index}": name for index, name in enumerate(names)}


def bind_projection(request: dict, phase: str) -> dict:
    projection = metric_projection(phase)
    request["experiment"]["plan"]["metricProjection"] = projection
    recipe = next(row for row in request["recipes"] if row.get("action") == "collect_metrics")
    recipe["parameters"]["metricDataQueries"] = [{"Id": query_id, "MetricStat": {"Metric": {"Namespace": "AWS/EMR", "MetricName": "IsIdle", "Dimensions": [{"Name": "JobFlowId", "Value": request["deployment"]["resources"]["emrClusterId"]}]}, "Period": 60, "Stat": "Average"}, "ReturnData": True} for query_id in projection]
    return projection


def semantic_chunk_envelope(request: dict, index: int, ops) -> tuple[str, str]:
    """Construct a fully pinned TEST-ONLY envelope from the producer golden schema."""
    run = {"runId": request["runId"], "sourceSnapshot": request["dataset"]["snapshotIds"][0],
        "policyVersion": "TEST-ONLY-policy", "windowLabel": None, "windowStart": None, "windowEnd": None,
        **{name: SHA for name in ("sourceHash", "identityResolutionHash", "policyHash", "codeHash", "buildHash")}}
    text = f"TEST-ONLY semantic fixture document {index}".encode()
    document = {"index": "TEST-ONLY-index", "documentId": f"TEST-ONLY-document-{index}",
        "entityId": f"TEST-ONLY-entity-{index}", "textBase64": base64.b64encode(text).decode("ascii"),
        "textHash": hashlib.sha256(text).hexdigest(), "sourceDataset": "TEST-ONLY-dataset",
        "documentType": "researcher", "windowLabel": None, "windowStartYear": None, "windowEndYear": None,
        "topicId": None, "institutionId": None, "researcherId": f"TEST-ONLY-researcher-{index}",
        "communityId": None, "run": copy.deepcopy(run), "sources": [], "templateVersion": "phase8-template-v1",
        "chunkerVersion": "unicode-utf8-codepoint-v1", "chunkOrdinal": index,
        "sourceArtifacts": [{"path": f"TEST-ONLY/source-{index}.txt", "bytes": len(text), "sha256": hashlib.sha256(text).hexdigest()}],
        "licenseEvidence": ["TEST-ONLY-NOT-A-LICENSE"]}
    manifest = {"schemaVersion": "scholarchain.semantic-manifest.v1", "manifestId": f"TEST-ONLY-manifest-{index}",
        "run": run, "documents": [document],
        "model": {"provider": "onnxruntime-cpu", "modelId": "sentence-transformers/all-MiniLM-L6-v2",
            "revision": "1110a243fdf4706b3f48f1d95db1a4f5529b4d41", "artifactSha256": ops.ACCEPTED_EMBEDDING_MODEL_SHA256,
            "licenseId": "Apache-2.0", "dimension": 384},
        "settings": {"normalization": "l2", "pooling": "attention-mask-mean", "inputLimitTokens": 256,
            "chunkerVersion": "unicode-utf8-codepoint-v1", "templateVersion": "phase8-template-v1",
            "settingsHash": ops.ACCEPTED_EMBEDDING_SETTINGS_SHA256},
        "bounds": {"maxDocuments": 1, "maxTextBytes": 4096, "maxBatchDocuments": 1, "maxBatchBytes": 4096,
            "maxAttempts": 1, "deadlineEpochMillis": 1_795_515_000_000, "maxStageCalls": 16, "perCallTimeoutMillis": 1000}}
    manifest["manifestSha256"] = hashlib.sha256(LIVE._canonical(manifest)).hexdigest()
    manifest_text = LIVE._canonical(manifest).decode("utf-8")
    identity = LIVE._semantic_document_identity(document)
    envelope = {"schema": "scholarchain.semantic-chunk.v1", "sourceId": request["deployment"]["resources"]["applicationSourceId"],
        "runId": request["runId"], "chunkId": "chunk:" + identity,
        "manifestSha256": hashlib.sha256(manifest_text.encode()).hexdigest(), "manifest": manifest_text,
        "infraGate": {"productionReady": True}}
    return envelope["chunkId"], LIVE._canonical(envelope).decode("utf-8")


def phase_a_request(output: Path) -> dict:
    root = output.parent
    request, *_ = HELPERS.fixture(root)
    HELPERS.add_repeated_batch_bindings(request)
    request["runId"] = "synthetic-live-run"
    request["evidence"].update(directory=str(output), requiredArtifacts=["cost-inputs.json", "interruption.json", "phase15-live-raw.json"])
    request["bounds"].update({"maxDurationSeconds": 1200, "maxCalls": 200, "maxPages": 16, "maxBytes": 2_000_000, "maxRetries": 0, "timeoutSeconds": 1, "maxConcurrency": 1, "maxPolls": 2, "maxRows": 2000})
    projection = metric_projection("A")
    cluster = request["deployment"]["resources"]["emrClusterId"]
    queries = [{"Id": qid, "MetricStat": {"Metric": {"Namespace": "AWS/EMR", "MetricName": "IsIdle", "Dimensions": [{"Name": "JobFlowId", "Value": cluster}]}, "Period": 60, "Stat": "Average"}, "ReturnData": True} for qid in projection]
    request["actions"].append("collect_metrics")
    request["recipes"].append({"action": "collect_metrics", "service": "cloudwatch", "operation": "GetMetricData", "parameters": {"metricDataQueries": queries, "startTime": "2026-11-24T00:00:00Z", "endTime": "2026-11-24T00:01:00Z"}, "maxCalls": 24, "maxPages": 1, "allowPageToken": False})
    rows = request["experiment"]["plan"]["jobRuns"]
    for row in rows:
        row["sourceCommit"] = request["deployment"]["resources"]["applicationSourceRevision"]
    submit = [request["recipes"][row[field]]["parameters"] for row in rows for field in ("hadoopSubmitRecipeIndex", "sparkSubmitRecipeIndex")]
    job_config = hashlib.sha256(LIVE._canonical({"jobRuns": rows, "submitRecipes": submit})).hexdigest()
    request["experiment"] = {"schema": LIVE.EXPERIMENT_SCHEMA, "experimentId": "phase15-A",
        "bindings": {"datasetSnapshotSha256": request["dataset"]["manifestSha256"], "jobConfigSha256": job_config},
        "plan": {"repetitions": 3, "warmupSeconds": 0, "measurementSeconds": 60, "concurrency": 1,
            "maxLogicalOperations": 3, "jobConfigSha256": job_config, "minimumCapacity": 1,
            "metricProjection": projection, "jobRuns": rows},
        "actions": {"submit": "launch_emr", "poll": "collect_emr", "telemetry": "collect_metrics"}, "queries": []}
    request["actions"] = ["verify_identity", "collect_deployment", "launch_emr", "collect_emr", "collect_metrics", "export"]
    describe = next(row for row in request["recipes"] if row.get("operation") == "DescribeStep")
    describe["maxCalls"] = 12
    request["recipes"][-1]["maxCalls"] = 12
    request["bounds"]["maxCalls"] = 100
    return request


def phase_f_request(output: Path) -> dict:
    req = phase_a_request(output)
    poison = json.dumps({"businessKey": "synthetic-poison", "runId": req["runId"]}, separators=(",", ":"))
    sentinel_payload = {"question": "approved sentinel", "constraints": {"yearFrom": None, "yearTo": None, "topics": [], "institutions": [], "venues": []},
        "analysis": {"rankingMetric": "PUBLICATION_COUNT", "includeTeamSize": False, "includeBridgeMetrics": False, "includeCommunities": False, "includePaths": False},
        "retrieval": {"graphLimit": 1, "vectorLimit": 1, "maxPathDepth": 1}, "output": {"includeEvidence": True, "includeScores": False, "includeUncertainty": False}, "mode": "asynchronous"}
    queue = "https://sqs.us-east-2.amazonaws.com/001531385091/test.fifo"
    dlq = "https://sqs.us-east-2.amazonaws.com/001531385091/test-dlq.fifo"
    req["actions"] = ["verify_identity", "http_workload", "enqueue_fifo", "read_dlq", "collect_service_metrics", "export"]
    req["bounds"].update({"maxDurationSeconds": 1200, "maxCalls": 512, "maxPolls": 100, "maxRetries": 0, "maxRows": 10000})
    req["evidence"]["requiredArtifacts"] = ["cost-inputs.json", "interruption.json", "phase15-live-raw.json"]
    req["deployment"]["resources"]["queue"] = queue
    req["deployment"]["resources"].update({"failureQueueUrl": queue, "failureDlqQueueUrl": dlq, "failureIsolationRunId": req["runId"],
        "serviceMetricsRoles": json.dumps(["worker"], separators=(",", ":")),
        "workerServiceDiscoveryArn": "arn:aws:servicediscovery:us-east-2:001531385091:service/srv-worker"})
    projection = {}
    source_attrs = ["QueueArn", "FifoQueue", "RedrivePolicy", "ApproximateNumberOfMessages",
        "ApproximateNumberOfMessagesNotVisible", "ApproximateNumberOfMessagesDelayed"]
    req["recipes"] = [req["recipes"][0],
        {"action": "enqueue_fifo", "service": "sqs", "operation": "SendMessage", "parameters": {"queueUrl": queue, "messageBody": poison, "messageGroupId": req["runId"], "messageDeduplicationId": req["runId"] + ":poison-01"}, "maxCalls": 1, "maxPages": 1, "allowPageToken": False},
        {"action": "read_dlq", "service": "sqs", "operation": "GetQueueAttributes", "parameters": {"queueUrl": queue, "attributeNames": source_attrs}, "maxCalls": 1, "maxPages": 1, "allowPageToken": False},
        {"action": "read_dlq", "service": "sqs", "operation": "GetQueueAttributes", "parameters": {"queueUrl": dlq, "attributeNames": source_attrs}, "maxCalls": 1, "maxPages": 1, "allowPageToken": False},
        {"action": "read_dlq", "service": "sqs", "operation": "ReceiveMessage", "parameters": {"queueUrl": dlq, "maxNumberOfMessages": 10, "visibilityTimeout": 0, "waitTimeSeconds": 0}, "maxCalls": 81, "maxPages": 1, "allowPageToken": False}]
    receive_index = next(i for i, recipe in enumerate(req["recipes"]) if recipe.get("operation") == "ReceiveMessage")
    recovery_key = req["runId"] + ":recovery-01"
    req["experiment"] = {"schema": LIVE.EXPERIMENT_SCHEMA, "experimentId": "phase15-F", "bindings": {"datasetSnapshotSha256": req["dataset"]["manifestSha256"], "identityPolicySha256": SHA},
        "plan": {"maxPolls": 80, "maxPollsPerSentinel": 1, "pollIntervalSeconds": 1, "maxObservationSeconds": 80,
                 "sentinelBusinessKey": req["runId"] + ":sentinel-01", "sentinelPath": "/v1/query", "sentinelPayload": sentinel_payload,
                 "sentinelPayloadSha256": hashlib.sha256(LIVE._canonical(sentinel_payload)).hexdigest(),
                 "recoveryBusinessKey": recovery_key, "recoveryPayload": sentinel_payload,
                 "recoveryPayloadSha256": hashlib.sha256(LIVE._canonical(sentinel_payload)).hexdigest(),
                 "poisonBody": poison, "poisonBodySha256": hashlib.sha256(poison.encode()).hexdigest(),
                 "expectedPhysicalReceivesMaximum": 3, "metricProjection": projection, "dlqReceiveRecipeIndex": receive_index},
        "actions": {"append": "enqueue_fifo", "pollDlq": "read_dlq", "telemetry": "collect_service_metrics"}, "queries": []}
    return req


def phase_http_request(output: Path, phase: str) -> dict:
    req = phase_a_request(output)
    req["actions"] = ["verify_identity", "collect_deployment", "collect_service_metrics", "collect_metrics", "http_workload", "export"]
    req["recipes"] = [row for row in req["recipes"] if row.get("action") in {"verify_identity", "collect_deployment", "collect_metrics"}]
    req["evidence"]["requiredArtifacts"] = ["cost-inputs.json", "interruption.json", "phase15-live-raw.json"]
    queries = [{"queryId": "query-01", "request": {"question": "synthetic load question",
        "constraints": {"yearFrom": None, "yearTo": None, "topics": [], "institutions": [], "venues": []},
        "analysis": {"rankingMetric": "PUBLICATION_COUNT", "includeTeamSize": False, "includeBridgeMetrics": False, "includeCommunities": False, "includePaths": False},
        "retrieval": {"graphLimit": 1, "vectorLimit": 1, "maxPathDepth": 1},
        "output": {"includeEvidence": True, "includeScores": False, "includeUncertainty": False}, "mode": "asynchronous"}}]
    projection = metric_projection(phase)
    concurrency = [1, 10, 50, 100] if phase == "D" else [1]
    modes = ["default"] if phase == "D" else ["graph-only", "s3-vectors-only", "fused"]
    max_requests = 1000
    req["bounds"].update({"maxDurationSeconds": 1200 if phase == "D" else 900,
                          "maxCalls": 5000, "maxConcurrency": 100,
                          "maxRows": 10000, "maxBytes": 10_000_000})
    resources = req["deployment"]["resources"]
    roles = HELPERS.ops.ROLES
    resources["serviceMetricsRoles"] = json.dumps(list(roles), separators=(",", ":"))
    resources["dynamodbMetricsTable"] = "test-query-table"
    resources["ecsClusterName"] = "test"
    for recipe in req["recipes"]:
        if recipe.get("action") == "collect_deployment" and recipe.get("service") == "ecs":
            recipe["maxCalls"] = 64
    query_rows = []
    for role in roles:
        resources[role + "ServiceDiscoveryArn"] = f"arn:aws:servicediscovery:us-east-2:001531385091:service/srv-{role.title()}"
        config = json.loads(resources["testConfig:" + role])
        production = config["scholarchain"]["production"]
        production.update({"port": 8080, "bindHost": "0.0.0.0"})
        production["runtime"]["tls"] = {"serverKeyStoreBase64EnvironmentName": "TEST_TLS_KEYSTORE"}
        if role == "query":
            production["physicalTables"] = {
                "RunLedger": "test-run-ledger", "EntityLinkCache": "test-entity-link-cache",
                "QuerySession": resources["dynamodbMetricsTable"], "EvidenceBundle": "test-evidence-bundle",
                "ArtifactRegistry": "test-artifact-registry"}
        resources["testConfig:" + role] = json.dumps(config, sort_keys=True, separators=(",", ":"))
        for logical, metric_name in (("ecs_cpu_percent", "CPUUtilization"), ("ecs_memory_percent", "MemoryUtilization")):
            query_id = ("cpu_" if logical == "ecs_cpu_percent" else "mem_") + role
            query_rows.append({"Id": query_id, "MetricStat": {"Metric": {"Namespace": "AWS/ECS", "MetricName": metric_name,
                "Dimensions": [{"Name": "ClusterName", "Value": "test"}, {"Name": "ServiceName", "Value": resources[role + "ServiceName"]}]},
                "Period": 60, "Stat": "Average"}, "ReturnData": True})
    for logical, metric_name in (("dynamodb_read_throttles", "ReadThrottleEvents"), ("dynamodb_write_throttles", "WriteThrottleEvents")):
        query_rows.append({"Id": logical, "MetricStat": {"Metric": {"Namespace": "AWS/DynamoDB", "MetricName": metric_name,
            "Dimensions": [{"Name": "TableName", "Value": resources["dynamodbMetricsTable"]}]}, "Period": 60, "Stat": "Sum"}, "ReturnData": True})
    config_hashes = {role: hashlib.sha256(resources["testConfig:" + role].encode()).hexdigest() for role in roles}
    req["deployment"]["configSha256"] = hashlib.sha256(json.dumps(config_hashes, sort_keys=True, separators=(",", ":")).encode()).hexdigest()
    metrics_recipe = next(row for row in req["recipes"] if row.get("action") == "collect_metrics")
    metrics_recipe["parameters"] = {"metricDataQueries": query_rows, "startTime": "2026-11-24T00:00:00Z", "endTime": "2026-11-24T00:01:00Z"}
    metrics_recipe["maxCalls"] = 32
    req["experiment"] = {"schema": LIVE.EXPERIMENT_SCHEMA, "experimentId": "phase15-" + phase,
        "bindings": {key: SHA for key in ("datasetSnapshotSha256", "modelSha256", "promptSha256", "retrievalSha256", "identityPolicySha256", "cacheProtocolSha256")},
        "plan": {"seed": 7, "repetitions": 3, "warmupSeconds": 10, "measurementSeconds": 60,
                 "concurrency": concurrency, "modes": modes, "maxLogicalRequests": max_requests,
                 "maxRetries": 0, "maxPollsPerQuery": 1, "pollIntervalSeconds": 0, "maxFailures": 0,
                 "querySetSha256": hashlib.sha256(LIVE._canonical(queries)).hexdigest(),
                 "path": "/v1/query", "cacheProtocolSha256": SHA, "metricProjection": projection},
        "actions": {"telemetry": "collect_metrics"}, "queries": queries}
    req["experiment"]["bindings"]["datasetSnapshotSha256"] = req["dataset"]["manifestSha256"]
    return req


class PhaseDConcurrencyBudgetTests(unittest.TestCase):
    def _validate_d(self, levels, request_cap=None, approved_cap=100):
        with tempfile.TemporaryDirectory() as temp:
            request = phase_http_request(Path(temp) / "out", "D")
        request["experiment"]["plan"]["concurrency"] = levels
        if request_cap is not None:
            request["experiment"]["plan"]["maxLogicalRequests"] = request_cap
        request["bounds"]["maxConcurrency"] = approved_cap
        return LIVE.validate_experiment(request["experiment"], request)

    def test_budget_adjusted_four_levels_and_historical_default_are_accepted(self):
        adjusted = self._validate_d([1, 2, 4, 8], request_cap=90, approved_cap=8)
        self.assertEqual(adjusted["plan"]["concurrency"], [1, 2, 4, 8])
        self.assertEqual(adjusted["plan"]["maxLogicalRequests"], 90)
        historical = self._validate_d([1, 10, 50, 100], request_cap=966, approved_cap=100)
        self.assertEqual(historical["plan"]["concurrency"], [1, 10, 50, 100])

    def test_d_levels_require_four_distinct_ascending_positive_bounded_integers(self):
        invalid = ([1, 2, 3], [1, 2, 3, 4, 5], [1, 2, 2, 8], [1, 4, 2, 8],
                   [True, 2, 4, 8], [0, 2, 4, 8], [1, 2, 4, 101])
        for levels in invalid:
            with self.subTest(levels=levels), self.assertRaises(LIVE.LiveContractError):
                self._validate_d(levels)
        with self.assertRaises(LIVE.LiveContractError):
            self._validate_d([1, 2, 4, 8], approved_cap=7)

    def test_d_request_cap_covers_six_waves_per_level(self):
        with self.assertRaises(LIVE.LiveContractError):
            self._validate_d([1, 2, 4, 8], request_cap=89, approved_cap=8)


class FakeSession:
    def __init__(self, request, output, *, collect_values=None, queue_values=None, interrupt_operation=None):
        self.request = request
        self.output = Path(output)
        self.executionDesignation = "OFFLINE_MOCKED_LIVE_PATH"
        self.budget = type("Budget", (), {"deadline": 1_000_000.0})()
        self.clock = lambda: 10.0
        self.aws_calls = []
        self.closed_with = None
        self.collect_values = list(collect_values or [])
        self.queue_values = list(queue_values or [])
        self.interrupt_operation = interrupt_operation
        self.http_calls = []
        self.http_lock = threading.Lock()
        self.http_active = 0
        self.http_peak = 0
        self.step_counter = 0
        self.poison_seen = False
        self.http_next = 0
        self.http_by_query = {}
        self.http_mode_by_query = {}
        self.http_by_key = {}
        self.metric_calls = 0
        self.metric_samples = []

    def verify_identity(self):
        return {"account": self.request["identity"]["account"], "arn": self.request["identity"]["roleArn"]}

    def aws(self, service, operation, parameters, *, recipe_index=None):
        self.aws_calls.append((service, operation, parameters))
        if operation == self.interrupt_operation:
            raise KeyboardInterrupt("synthetic interruption")
        if operation == "AddJobFlowSteps":
            self.step_counter += 1
            return {"StepIds": [f"step-test-{self.step_counter}"]}
        if operation == "DescribeStep":
            return {"Step": {"Status": {"State": "COMPLETED"}}}
        if operation == "GetQueueAttributes":
            return self.queue_values.pop(0) if self.queue_values else {}
        if operation == "SendMessage":
            if "poison" in parameters.get("messageDeduplicationId", ""):
                self.poison_seen = True
            return {"MessageId": "synthetic-message"}
        if operation == "ReceiveMessage":
            hashes = [hashlib.sha256(self.request["experiment"]["plan"]["poisonBody"].encode()).hexdigest()] if self.poison_seen else []
            return {"Messages": [{"Body": "[REDACTED]"} for _ in hashes], "messageBodySha256": hashes}
        if operation == "GetMetricData":
            ids = [query.get("Id", query.get("id")) for query in parameters.get("metricDataQueries", [])]
            self.metric_calls += 1
            values = self.metric_samples[min(self.metric_calls - 1, len(self.metric_samples) - 1)] if self.metric_samples else {}
            projection = self.request.get("experiment", {}).get("plan", {}).get("metricProjection", {})
            return {"MetricDataResults": [{"Id": qid, "StatusCode": "Complete" if self.metric_samples else "PartialData",
                    "Values": [values.get(projection.get(qid), 0)] if self.metric_samples else [], "Timestamps": [f"2026-11-24T00:{self.metric_calls:02d}:00Z"] if self.metric_samples else []} for qid in ids]}
        raise AssertionError("unexpected fake AWS operation: " + operation)

    def read_counter_report(self, *, step_id, head_recipe_index, get_recipe_index, job_run_index):
        return {"status": "INCOMPLETE", "objectVersionId": None, "nativeReceiptSha256": SHA, "measurements": {}}

    def read_spark_event_log(self, *, step_id, manifest_head_recipe_index, manifest_get_recipe_index,
            event_head_recipe_index, event_get_recipe_index, job_run_index):
        return {"status": "INCOMPLETE", "applicationId": None, "measurements": {}}

    def collect(self):
        return self.collect_values.pop(0) if self.collect_values else {"status": "COLLECTED", "observations": {}, "calls": 0}

    def export(self, artifacts):
        return {"verified": True, "artifacts": [{"name": key} for key in list(artifacts) + ["cost-inputs.json", "interruption.json"]]}

    def next_page_parameters(self, response, recipe_index):
        return None

    def require_semantic_chunk_ingestion(self, *, model_sha256, embedding_settings_sha256):
        return {"verified": True}

    def require_isolated_queue_redrive(self):
        empty = {"ApproximateNumberOfMessages": 0, "ApproximateNumberOfMessagesNotVisible": 0,
            "ApproximateNumberOfMessagesDelayed": 0}
        return {"status": "VERIFIED", "maxReceiveCount": 3, "workerQueueVisibilitySeconds": 1,
            "sourceBaseline": dict(empty), "dlqBaseline": dict(empty), "sourceCountsAreApproximate": True}

    def collect_service_metrics(self, roles=None):
        if self.request.get("experiment", {}).get("experimentId") != "phase15-F":
            return {"schema": "scholarchain.service-metrics.v1", "status": "INCOMPLETE",
                "capturedAtUtc": "2026-11-24T00:00:00Z", "services": [], "tasks": []}
        task_id = hashlib.sha256(b"synthetic-worker-task").hexdigest()
        resources = self.request["deployment"]["resources"]
        value = 3 if self.poison_seen else 0
        return {"schema": "scholarchain.service-metrics.v1", "status": "COMPLETE",
            "capturedAtUtc": "2026-11-24T00:00:00Z",
            "services": [{"role": "worker", "desiredCount": 1, "runningCount": 1, "pendingCount": 0,
                "taskDefinitionArn": resources.get("workerTaskDefinitionArn", "worker:1")}],
            "tasks": [{"role": "worker", "taskArnSha256": task_id,
                "taskDefinitionArn": resources.get("workerTaskDefinitionArn", "worker:1"),
                "imageDigest": "sha256:" + "4" * 64, "configSha256": "e" * 64,
                "privateAddressSha256": hashlib.sha256(b"10.0.0.1").hexdigest(), "bodySha256": "f" * 64,
                "metrics": {"scholarchain_mixed_queue_poison_total": [{"labels": {}, "status": "OBSERVED", "value": value}]}}]}

    def close(self, primary_error=None):
        self.closed_with = primary_error

    def http(self, method, path, payload=None, *, idempotency_key=None):
        with self.http_lock:
            self.http_active += 1
            self.http_peak = max(self.http_peak, self.http_active)
        try:
            time.sleep(0.001)
            self.http_calls.append((method, path, payload, idempotency_key))
        finally:
            with self.http_lock: self.http_active -= 1
        if method == "POST":
            if idempotency_key in self.http_by_key:
                query_id, job_id = self.http_by_key[idempotency_key]
            else:
                self.http_next += 1
                query_id = "query:phase15:" + format(self.http_next, "064x")
                job_id = f"job-00000000-0000-4000-8000-{self.http_next:012d}"
                self.http_by_query[query_id] = job_id
                self.http_mode_by_query[query_id] = ((payload or {}).get("retrieval", {}).get("mode") or "fused")
                self.http_by_key[idempotency_key] = (query_id, job_id)
            return {"status": 202, "body": {"mode": "asynchronous", "status": "QUEUED", "jobId": job_id, "queryId": query_id}, "latencySeconds": 0.01}
        if path.startswith("/v1/jobs/"):
            job_id = path.rsplit("/", 1)[-1]
            query_id = next(qid for qid, jid in self.http_by_query.items() if jid == job_id)
            return {"status": 200, "body": {"jobId": job_id, "queryId": query_id, "state": "SUCCEEDED"}, "latencySeconds": 0.01}
        query_id = path.split("/")[3]
        mode = self.http_mode_by_query.get(query_id, "fused")
        if path.endswith("/evidence"):
            body = {"queryId": query_id, "evidence": []}
        elif mode == "graph-only":
            body = {"queryId": query_id, "retrievalMode": mode, "actualRetrievalStages": [
                {"stage": name, "status": "Succeeded", "detailCode": None} for name in sorted(LIVE._GRAPH_RETRIEVAL_STAGES)] +
                [{"stage": "SemanticContextAgent", "status": "Skipped", "detailCode": "mode-excluded:graph-only"}]}
        elif mode == "s3-vectors-only":
            body = {"queryId": query_id, "retrievalMode": mode, "actualRetrievalStages": [
                {"stage": "SemanticContextAgent", "status": "Succeeded", "detailCode": None}] +
                [{"stage": name, "status": "Skipped", "detailCode": "mode-excluded:s3-vectors-only"} for name in sorted(LIVE._GRAPH_RETRIEVAL_STAGES)]}
        else:
            body = {"queryId": query_id, "retrievalMode": mode, "actualRetrievalStages": [
                {"stage": "SemanticContextAgent", "status": "Succeeded", "detailCode": None},
                {"stage": "CollaborationMetricsAgent", "status": "Succeeded", "detailCode": None}]}
        return {"status": 200, "body": body, "latencySeconds": 0.01}


class Phase15LiveOrchestrationContracts(unittest.TestCase):
    def test_phase_e_cli_crosses_real_approval_gate_and_executes_typed_modes_with_fake_transports(self):
        status, raw, session = self._run_http_cli("E")
        self.assertEqual(status, 2)
        self.assertEqual(raw["executionDesignation"], "OFFLINE_MOCKED_LIVE_PATH")
        self.assertEqual(raw["experimentId"], "phase15-E")
        self.assertEqual(raw["result"]["completedCellCount"], 9)
        self.assertEqual(raw["result"]["status"], "INCOMPLETE_REQUIRED_HTTP_METRICS_OR_REQUESTS_MISSING")
        for mode in ("graph-only", "s3-vectors-only", "fused"):
            cell = next(row for row in raw["result"]["cells"] if row["mode"] == mode and row["repetition"] == 1)
            values = cell["telemetry"]["values"]
            self.assertTrue(cell["warmupTiming"]["coverageComplete"] and cell["measurementTiming"]["coverageComplete"], cell)
            self.assertEqual(values.get("llm_latency_ms"), 5.0, cell)
            if mode == "graph-only":
                self.assertEqual(values.get("neptune_latency_ms"), 8.0, cell)
                self.assertIn("vector_latency_ms", cell["telemetry"].get("notApplicable", {}))
            elif mode == "s3-vectors-only":
                self.assertEqual(values.get("vector_latency_ms"), 4.0, cell)
                self.assertIn("neptune_latency_ms", cell["telemetry"].get("notApplicable", {}))
            else:
                self.assertEqual(values.get("vector_latency_ms"), 4.0, cell)
                self.assertEqual(values.get("neptune_latency_ms"), 8.0, cell)
        posts = [row for row in session.http_calls if row[0] == "POST"]
        self.assertEqual({row[2]["retrieval"]["mode"] for row in posts}, {"graph-only", "s3-vectors-only", "fused"})
        diagnostic = {"rawStatus": raw["status"], "error": raw.get("error"), "resultStatus": raw["result"]["status"],
            "completedCellCount": raw["result"].get("completedCellCount"), "postCount": len(posts),
            "httpPhysicalAttempts": raw.get("httpPhysicalAttempts"), "approvedTransportCalls": raw.get("approvedTransportCalls"),
            "duration": raw.get("monotonicDurationSeconds"),
            "cells": [{"mode": cell["mode"], "repetition": cell["repetition"], "warmupRows": cell["warmupRows"],
                "measuredRows": cell["measuredRows"], "logicalFailures": cell["logicalFailures"],
                "warmupTiming": cell["warmupTiming"], "measurementTiming": cell["measurementTiming"],
                "missing": cell["telemetry"]["missing"]} for cell in raw["result"]["cells"]]}
        self.assertGreater(len(posts), 0, json.dumps(diagnostic))
        self.assertLessEqual(len(posts), 1000)
        self.assertEqual(len(posts), raw["httpLogicalCalls"])
        measured_telemetry = {row["label"]: row for row in raw["telemetry"]}
        for mode in ("graph-only", "s3-vectors-only", "fused"):
            self.assertFalse(measured_telemetry[f"{mode}:1:1"]["missingMetrics"], measured_telemetry[f"{mode}:1:1"])
        self.assertIsNone(raw["result"]["quality"]["relevanceJudgments"])
        self.assertIsNone(raw["result"]["quality"]["generationRatings"])
        self.assertGreater(session.metrics_snapshots, 0)
    def test_phase_a_b_cli_cross_real_gate_and_use_six_native_submission_bindings(self):
        """Exercise A/B through open_session, with all AWS calls confined to a fake adapter."""
        if str(ROOT) not in sys.path: sys.path.insert(0, str(ROOT))
        OPS = importlib.import_module("scripts.phase14.operations")
        helper_spec = importlib.util.spec_from_file_location("phase14_batch_gate_fixtures", ROOT / "scripts/phase14/test_operations.py")
        helpers = importlib.util.module_from_spec(helper_spec); helper_spec.loader.exec_module(helpers)

        for phase in ("A", "B"):
            with self.subTest(phase=phase), tempfile.TemporaryDirectory(prefix=f"scholarchain-phase15-{phase}-gate-") as directory:
                root = Path(directory); output = root / "out"
                req = phase_a_request(output)
                if phase == "B":
                    req["experiment"]["experimentId"] = "phase15-B"
                    req["experiment"]["bindings"].update({"largerInputSha256": SHA, "scalingPolicySha256": SHA})
                    req["experiment"]["plan"].update({"largerInputSha256": SHA, "scalingPolicySha256": SHA})
                    bind_projection(req, "B")
                request_path, approval_path = root / "request.json", root / "approval.json"
                request_path.write_text(json.dumps(req), encoding="utf-8")
                approval_sha = helpers.rewrite_gate(req, request_path, approval_path)
                adapters = []

                class BatchAdapter(helpers.FakeRepeatedBatchAdapter):
                    def __init__(self, request_doc, output_dir, clock_fn):
                        super().__init__(request_doc, output_dir, clock_fn); self.metric_reads = 0; adapters.append(self)
                    def aws(self, service, operation, parameters):
                        if operation == "DescribeStep":
                            return {"Step": {"Id": parameters["stepId"], "Status": {"State": "COMPLETED", "Timeline": {
                                "StartDateTime": "2026-11-24T00:00:00Z", "EndDateTime": "2026-11-24T00:01:00Z"}}}}
                        if operation == "GetMetricData":
                            self.metric_reads += 1
                            capacity = (1, 1, 3, 3, 1, 1)[min(self.metric_reads - 1, 5)] if phase == "B" else 1
                            values = {name: 1 for name in req["experiment"]["plan"]["metricProjection"].values()}
                            values.update({"requested_capacity": capacity, "desired_capacity": capacity,
                                "provisioned_capacity": capacity, "running_capacity": capacity,
                                "released_capacity": 1, "failures": 0})
                            projection = req["experiment"]["plan"]["metricProjection"]
                            return {"MetricDataResults": [{"Id": row.get("Id", row.get("id")),
                                "StatusCode": "Complete",
                                "Values": [values[projection[row.get("Id", row.get("id"))]]],
                                "Timestamps": [f"2026-11-24T00:{self.metric_reads:02d}:00Z"]} for row in parameters["metricDataQueries"]]}
                        return super().aws(service, operation, parameters)

                class Clock:
                    now = 100.0
                    def monotonic(self): return self.now
                    def sleep(self, seconds): self.now += max(0.0, seconds)
                clock = Clock()
                def open_gate(*args):
                    return OPS.open_session(*args, adapter_factory=lambda r, o, c: BatchAdapter(r, o, c),
                        source_reader=lambda _root: dict(req["source"]), clock=clock.monotonic,
                        wall_clock=lambda: 1_795_520_000.0)
                argv = ["--request", str(request_path), "--approval", str(approval_path),
                    "--approval-sha256", approval_sha, "--output", str(output)]
                stdout, stderr = StringIO(), StringIO()
                with mock.patch.object(OPS.subprocess, "run", side_effect=AssertionError("subprocess escaped")), \
                     mock.patch.object(socket, "socket", side_effect=AssertionError("socket escaped")), \
                     redirect_stdout(stdout), redirect_stderr(stderr):
                    status = LIVE.run_cli(argv, open_session=open_gate)
                self.assertTrue((output / "phase15-live-raw.json").is_file(), stderr.getvalue() + stdout.getvalue())
                raw = json.loads((output / "phase15-live-raw.json").read_text(encoding="utf-8"))
                self.assertEqual(raw["executionDesignation"], "OFFLINE_MOCKED_LIVE_PATH", raw)
                self.assertEqual(len(raw["result"]["runs"]), 3, raw)
                self.assertEqual(len(adapters[0].step_ids), 6)
                self.assertEqual(len(set(adapters[0].step_ids)), 6)
                self.assertEqual(status, 0, raw)
                self.assertEqual(raw["result"]["status"], "PASS_MEASUREMENTS")
                self.assertTrue(all(not run["missingMetrics"] for run in raw["result"]["runs"]))
                if phase == "B":
                    self.assertTrue(raw["result"]["capacity"]["scaleOutObserved"], raw)
                    self.assertTrue(raw["result"]["capacity"]["scaleInObserved"], raw)

    def test_cli_runs_mocked_batch_and_keeps_missing_metrics_as_missing(self):
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory) / "out"
            output.mkdir()
            req = phase_a_request(output)
            session = FakeSession(req, output)
            request_path = Path(directory) / "request.json"
            request_path.write_text(json.dumps(req), encoding="utf-8")
            opened = []
            stdout = StringIO()
            argv = ["--request", str(request_path), "--approval", str(Path(directory) / "approval.json"),
                    "--approval-sha256", "f" * 64, "--output", str(output)]
            with redirect_stdout(stdout):
                exit_code = LIVE.run_cli(argv, open_session=lambda *args: (opened.append(args) or session))
            result = json.loads((output / "phase15-live-raw.json").read_text(encoding="utf-8"))
            saved_path = output / "phase15-live-raw.json"
            saved = json.loads(saved_path.read_text(encoding="utf-8"))
            self.assertEqual(exit_code, 2)  # incomplete real-metric evidence is not a passing run
            self.assertEqual(len(opened), 1)
            self.assertIn('"status": "INCOMPLETE_REQUIRED_JOB_COUNTERS_MISSING"', stdout.getvalue())
            self.assertEqual(result["status"], "INCOMPLETE_REQUIRED_JOB_COUNTERS_MISSING", result.get("error"))
            self.assertEqual(result["executionDesignation"], "OFFLINE_MOCKED_LIVE_PATH")
            self.assertEqual(result, saved)
            self.assertEqual(len(result["result"]["runs"]), 3)
            self.assertTrue(all(not row["metrics"] and row["missingMetrics"] for row in result["result"]["runs"]))
            self.assertTrue(all(row["missingMetrics"] for row in result["result"]["runs"]))
            self.assertTrue(result["liveMetricsNotObservedAsZero"])
            self.assertIsNone(result["actualBilling"]["value"])
            self.assertEqual(sum(call[1] == "AddJobFlowSteps" for call in session.aws_calls), 6)
            self.assertEqual(sum(call[1] == "DescribeStep" for call in session.aws_calls), 6)
            self.assertIsNone(session.closed_with)

    def test_phase_b_no_scale_events_remain_incomplete(self):
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory) / "out"; output.mkdir()
            req = phase_a_request(output)
            req["experiment"]["experimentId"] = "phase15-B"
            req["experiment"]["bindings"].update({"largerInputSha256": SHA, "scalingPolicySha256": SHA})
            req["experiment"]["plan"].update({"largerInputSha256": SHA, "scalingPolicySha256": SHA})
            bind_projection(req, "B")
            session = FakeSession(req, output)
            session.metric_samples = [{metric: 1 for metric in req["experiment"]["plan"]["metricProjection"].values()}]
            raw = LIVE.LiveRunner(session, monotonic=lambda: 10.0, sleep=lambda _seconds: None).run()
            self.assertEqual(raw["result"]["status"], "INCOMPLETE_NO_SCALE_OUT_AND_IN_EVIDENCE")
            self.assertFalse(raw["result"]["capacity"]["scaleOutObserved"])
            self.assertFalse(raw["result"]["capacity"]["scaleInObserved"])
            self.assertFalse(raw["result"]["capacity"]["scaleOutObserved"])

    def test_phase_b_requires_both_capacity_directions_in_native_samples(self):
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory) / "out"; output.mkdir()
            req = phase_a_request(output)
            req["experiment"]["experimentId"] = "phase15-B"
            req["experiment"]["bindings"].update({"largerInputSha256": SHA, "scalingPolicySha256": SHA})
            req["experiment"]["plan"].update({"largerInputSha256": SHA, "scalingPolicySha256": SHA})
            bind_projection(req, "B")
            capacities = [{"requested": n, "desired": n, "provisioned": n, "running": n}
                          for n in (1, 3, 1)]
            collections = [{"status": "COLLECTED", "observations": {"collect_metrics": [row]}}
                           for row in capacities]
            session = FakeSession(req, output, collect_values=collections)
            capacity_metric = {"requested_capacity", "desired_capacity", "provisioned_capacity", "running_capacity"}
            session.metric_samples = [{metric: (n if metric in capacity_metric else 1)
                for metric in req["experiment"]["plan"]["metricProjection"].values()} for n in (1, 1, 3, 3, 1, 1)]
            raw = LIVE.LiveRunner(session, monotonic=lambda: 10.0, sleep=lambda _seconds: None).run()
            capacity = raw["result"]["capacity"]
            self.assertTrue(capacity["scaleOutObserved"])
            self.assertTrue(capacity["scaleInObserved"])
            self.assertEqual([row["provisioned"] for row in capacity["samples"]], [1, 1, 3, 3, 1, 1])
            self.assertEqual(raw["status"], "INCOMPLETE_REQUIRED_JOB_COUNTERS_MISSING")

    def test_phase_c_cli_crosses_real_gate_sends_100_jvm_golden_derived_chunks_and_projects_native_queue_metrics(self):
        """The shared Session gates every send; AWS and transports are synthetic."""
        if str(ROOT) not in sys.path: sys.path.insert(0, str(ROOT))
        OPS = importlib.import_module("scripts.phase14.operations")
        helper_spec = importlib.util.spec_from_file_location("phase14_phase_c_cli_helpers", ROOT / "scripts/phase14/test_operations.py")
        helpers = importlib.util.module_from_spec(helper_spec); helper_spec.loader.exec_module(helpers)
        golden_fixture = json.loads((ROOT / "experiments/phase15/tests/fixtures/semantic-chunk-golden.json").read_text(encoding="utf-8"))
        golden_body = base64.b64decode(golden_fixture["base64"], validate=True).decode("utf-8")
        self.assertEqual(hashlib.sha256(golden_body.encode()).hexdigest(), "816c9c584bf98041f11c2ab3adbf3e1c534107a80a09e3711a9f68efaf9f19ee")
        original = json.loads(golden_body)
        projection = metric_projection("C")
        with tempfile.TemporaryDirectory(prefix="scholarchain-phase15-c-cli-") as directory:
            root = Path(directory); output = root / "out"
            req, request_path, approval_path, _old_digest, _out = helpers.fixture(root)
            helpers.add_full_release_bindings(req); helpers.bind_semantic_worker(req)
            req["evidence"].update(directory=str(output), requiredArtifacts=["cost-inputs.json", "interruption.json", "phase15-live-raw.json"])
            req["bounds"].update({"maxDurationSeconds": 1200, "maxCalls": 1024, "maxPolls": 4, "maxPages": 8,
                "maxBytes": 8_000_000, "maxRows": 1000, "maxConcurrency": 1})
            resources = req["deployment"]["resources"]
            dlq_url = "https://sqs.us-east-2.amazonaws.com/001531385091/phase15-chunks-dlq.fifo"
            resources["semanticDlqQueueUrl"] = dlq_url
            resources["serviceMetricsRoles"] = json.dumps(["worker"], separators=(",", ":"))
            resources["workerServiceDiscoveryArn"] = "arn:aws:servicediscovery:us-east-2:001531385091:service/srv-TestWorker"
            worker_config = json.loads(resources["testConfig:worker"])
            worker_prod = worker_config["scholarchain"]["production"]
            worker_prod.update({"port": 8080, "bindHost": "0.0.0.0"})
            worker_prod["runtime"]["tls"] = {"serverKeyStoreBase64EnvironmentName": "TEST_TLS_KEYSTORE"}
            resources["testConfig:worker"] = json.dumps(worker_config, sort_keys=True, separators=(",", ":"))
            config_hashes = {role: hashlib.sha256(resources["testConfig:" + role].encode()).hexdigest() for role in OPS.ROLES}
            req["deployment"]["configSha256"] = hashlib.sha256(json.dumps(config_hashes, sort_keys=True, separators=(",", ":")).encode()).hexdigest()
            req["actions"] = ["verify_identity", "collect_deployment", "collect_service_metrics", "enqueue_fifo", "read_dlq", "export"]
            recipes = [row for row in req["recipes"] if row.get("action") == "verify_identity" or row.get("action") == "collect_deployment"]
            for recipe in recipes:
                if recipe.get("action") == "collect_deployment" and recipe.get("service") == "ecs": recipe["maxCalls"] = 6
            chunk_actions = [f"chunk-{index:03d}" for index in range(100)]
            chunk_indices = []; canonical_chunks = []; action_bindings = {"queue": "read_dlq", "dlq": "read_dlq", "telemetry": "collect_service_metrics"}
            manifest_sha = req["dataset"]["manifestSha256"]
            snapshot_id = req["dataset"]["snapshotIds"][0]
            for index in range(100):
                envelope = copy.deepcopy(original); manifest = json.loads(envelope["manifest"])
                doc = manifest["documents"][0]
                manifest["manifestId"] = f"TEST-ONLY-jvm-golden-derived-{index:03d}"
                manifest["run"]["runId"] = req["runId"]; manifest["run"]["sourceSnapshot"] = snapshot_id
                doc["run"] = copy.deepcopy(manifest["run"])
                doc["documentId"] = f"TEST-ONLY-jvm-document-{index:03d}"
                doc["entityId"] = f"TEST-ONLY-jvm-entity-{index:03d}"
                doc["chunkOrdinal"] = index
                manifest["manifestSha256"] = hashlib.sha256(LIVE._canonical({k: v for k, v in manifest.items() if k != "manifestSha256"})).hexdigest()
                envelope.update({"sourceId": req["deployment"]["resources"]["applicationSourceId"], "runId": req["runId"]})
                envelope["chunkId"] = "chunk:" + LIVE._semantic_document_identity(doc)
                envelope["manifest"] = LIVE._canonical(manifest).decode("utf-8")
                envelope["manifestSha256"] = hashlib.sha256(envelope["manifest"].encode()).hexdigest()
                body = LIVE._canonical(envelope).decode("utf-8")
                with mock.patch.object(LIVE.time, "time", return_value=golden_fixture["fixedClockEpochMillis"] / 1000):
                    LIVE._validate_semantic_chunk(body, req, {"modelSha256": OPS.ACCEPTED_EMBEDDING_MODEL_SHA256,
                        "embeddingSettingsSha256": OPS.ACCEPTED_EMBEDDING_SETTINGS_SHA256})
                params = {"queueUrl": req["deployment"]["resources"]["semanticQueueUrl"], "messageBody": body,
                    "messageGroupId": req["runId"], "messageDeduplicationId": f"{req['runId']}:{envelope['chunkId']}"}
                index_recipe = len(recipes); chunk_indices.append(index_recipe)
                canonical_chunks.append({"chunkId": envelope["chunkId"], "body": body, "recipeIndex": index_recipe, "parameters": params})
                recipes.append({"action": "enqueue_fifo", "service": "sqs", "operation": "SendMessage", "parameters": params,
                    "maxCalls": 1, "maxPages": 1, "allowPageToken": False})
                action_bindings[chunk_actions[index]] = "enqueue_fifo"
            queue_url = resources["semanticQueueUrl"]
            queue_attrs = ["QueueArn", "FifoQueue", "RedrivePolicy", "ApproximateNumberOfMessages",
                "ApproximateNumberOfMessagesNotVisible", "ApproximateNumberOfMessagesDelayed"]
            queue_index = len(recipes)
            recipes.extend([
                {"action": "read_dlq", "service": "sqs", "operation": "GetQueueAttributes", "parameters": {"queueUrl": queue_url,
                    "attributeNames": queue_attrs}, "maxCalls": 5, "maxPages": 1, "allowPageToken": False},
                {"action": "read_dlq", "service": "sqs", "operation": "GetQueueAttributes", "parameters": {"queueUrl": dlq_url,
                    "attributeNames": queue_attrs}, "maxCalls": 5, "maxPages": 1, "allowPageToken": False}])
            dlq_index = queue_index + 1
            chunk_set_sha = hashlib.sha256(LIVE._canonical(canonical_chunks)).hexdigest()
            req["recipes"] = recipes
            req["experiment"] = {"schema": LIVE.EXPERIMENT_SCHEMA, "experimentId": "phase15-C",
                "bindings": {"datasetSnapshotSha256": manifest_sha, "modelSha256": OPS.ACCEPTED_EMBEDDING_MODEL_SHA256,
                    "embeddingSettingsSha256": OPS.ACCEPTED_EMBEDDING_SETTINGS_SHA256, "chunkSetSha256": chunk_set_sha, "workerPolicySha256": SHA},
                "plan": {"chunkCount": 100, "chunkSetSha256": chunk_set_sha, "workerPolicySha256": SHA,
                    "chunkActions": chunk_actions, "chunkRecipeIndices": chunk_indices,
                    "queueRecipeIndex": queue_index, "dlqRecipeIndex": dlq_index, "maxPolls": 4,
                    "pollIntervalSeconds": 1, "metricProjection": {}}, "actions": action_bindings, "queries": []}
            approval_sha = helpers.rewrite_gate(req, request_path, approval_path)
            adapter_box = []

            class CAdapter(helpers.FakeReleaseAdapter):
                def __init__(self, request_doc, output_dir, clock):
                    super().__init__(request_doc, output_dir, clock); self.sent = []; self.metric_reads = {}; self.worker_service_reads = 0
                    self.current_task_arns = []; self.source_queue_reads = 0; self.task_memberships = []; adapter_box.append(self)
                def aws(self, service, operation, parameters):
                    if service == "sqs" and operation == "SendMessage":
                        self.sent.append(parameters["messageBody"]); return {"MessageId": f"synthetic-{len(self.sent)}"}
                    if service == "sqs" and operation == "GetQueueAttributes":
                        name = parameters["queueUrl"].rsplit("/", 1)[-1]
                        attrs = {"QueueArn": f"arn:aws:sqs:us-east-2:001531385091:{name}", "FifoQueue": "true",
                            "ApproximateNumberOfMessages": "0", "ApproximateNumberOfMessagesNotVisible": "0", "ApproximateNumberOfMessagesDelayed": "0"}
                        if name == "phase15-chunks.fifo": attrs["RedrivePolicy"] = json.dumps({"deadLetterTargetArn": f"arn:aws:sqs:us-east-2:001531385091:{dlq_url.rsplit('/', 1)[-1]}", "maxReceiveCount": "3"})
                        if parameters["queueUrl"] == queue_url:
                            self.source_queue_reads += 1
                            if self.source_queue_reads == 2: attrs["ApproximateNumberOfMessages"] = "100"
                        return {"Attributes": attrs}
                    if service == "ecs" and operation == "DescribeServices":
                        result = super().aws(service, operation, parameters)
                        role = parameters["services"][0].removesuffix("-service")
                        if role == "worker":
                            self.worker_service_reads += 1
                            memberships = [(1, ("task-A",)), (1, ("task-A",)), (1, ("task-A",)),
                                (2, ("task-A", "task-B")), (2, ("task-A", "task-B")), (1, ("task-A",))]
                            desired, members = memberships[min(self.worker_service_reads - 1, len(memberships) - 1)]
                            result["services"][0].update({"desiredCount": desired, "runningCount": desired, "pendingCount": 0})
                            self.current_task_arns = [f"arn:aws:ecs:us-east-2:001531385091:task/worker/{name}" for name in members]
                            self.task_memberships.append(tuple(members))
                            result["services"][0]["serviceRegistries"] = [{"registryArn": resources["workerServiceDiscoveryArn"]}]
                        else: result["services"][0]["serviceRegistries"] = []
                        return result
                    if service == "ecs" and operation == "ListTasks":
                        result = super().aws(service, operation, parameters)
                        if parameters.get("serviceName") == resources["workerServiceName"]:
                            result["taskArns"] = list(self.current_task_arns)
                        return result
                    if service == "ecs" and operation == "DescribeTaskDefinition":
                        result = super().aws(service, operation, parameters)
                        result["taskDefinition"]["containerDefinitions"][0]["portMappings"] = [{"containerPort": 8080, "protocol": "tcp"}]
                        return result
                    if service == "ecs" and operation == "DescribeTasks":
                        role = parameters.get("serviceName", "worker-service").removesuffix("-service")
                        if role == "worker":
                            rows = []
                            for task_arn in parameters["tasks"]:
                                name = task_arn.rsplit("/", 1)[-1]
                                ip = "10.20.30.40" if name == "task-A" else "10.20.30.41"
                                rows.append({"taskArn": task_arn, "taskDefinitionArn": resources["workerTaskDefinitionArn"],
                                    "lastStatus": "RUNNING", "healthStatus": "HEALTHY",
                                    "containers": [{"name": "worker", "imageDigest": req["deployment"]["images"]["worker"].rsplit("@", 1)[1]}],
                                    "attachments": [{"details": [{"name": "privateIPv4Address", "value": ip}]}]})
                            return {"tasks": rows, "failures": [], "_evidence": {"stdout": "offline-task-membership.json", "sha256": SHA}}
                        return super().aws(service, operation, parameters)
                    return super().aws(service, operation, parameters)
                def http_metrics(self, *, task_ip, **kwargs):
                    task = "task-A" if task_ip.endswith(".40") else "task-B"
                    self.metric_reads[task] = self.metric_reads.get(task, 0) + 1
                    per_task_values = {"task-A": (0, 0, 50, 50, 50), "task-B": (0, 50)}
                    completed = per_task_values[task][min(self.metric_reads[task] - 1, len(per_task_values[task]) - 1)]
                    body = ("scholarchain_semantic_chunk_active_workers 0\n"
                        f"scholarchain_semantic_chunk_completed_total {completed}\n"
                        "scholarchain_semantic_chunk_retries_total 0\n"
                        "scholarchain_semantic_chunk_idempotent_skips_total 0\n").encode()
                    return {"status": 200, "body": body, "bodySha256": hashlib.sha256(body).hexdigest(), "latencySeconds": 0.01}

            clock = type("Clock", (), {"now": 100.0, "monotonic": lambda self: self.now, "sleep": lambda self, seconds: setattr(self, "now", self.now + seconds)})()
            original_open = OPS.open_session
            session_box = []
            def open_gate(*args):
                session = original_open(*args, adapter_factory=lambda r, o, c: CAdapter(r, o, c),
                    source_reader=lambda _root: dict(req["source"]), clock=clock.monotonic, wall_clock=lambda: 1_795_520_000.0)
                session_box.append(session)
                return session
            argv = ["--request", str(request_path), "--approval", str(approval_path), "--approval-sha256", approval_sha, "--output", str(output)]
            stdout, stderr = StringIO(), StringIO()
            with mock.patch.object(OPS.subprocess, "run", side_effect=AssertionError("subprocess escaped")), \
                 mock.patch.object(socket, "socket", side_effect=AssertionError("socket escaped")), \
                 mock.patch.object(LIVE.time, "time", return_value=golden_fixture["fixedClockEpochMillis"] / 1000), \
                 mock.patch.object(LIVE.time, "sleep", side_effect=clock.sleep), redirect_stdout(stdout), redirect_stderr(stderr):
                status = LIVE.run_cli(argv, open_session=open_gate)
            self.assertTrue((output / "phase15-live-raw.json").is_file(), stderr.getvalue() + stdout.getvalue())
            raw = json.loads((output / "phase15-live-raw.json").read_text(encoding="utf-8"))
            self.assertEqual(status, 0, stderr.getvalue() + stdout.getvalue() + json.dumps({"result": raw.get("result"), "telemetry": raw.get("telemetry"),
                "plannedPolls": req["experiment"]["plan"]["maxPolls"], "approvedPolls": req["bounds"]["maxPolls"],
                "workerServiceReads": adapter_box[0].worker_service_reads, "sourceQueueReads": adapter_box[0].source_queue_reads,
                "monotonic": clock.now, "budgetDeadline": session_box[0].budget.deadline,
                "sessionCalls": session_box[0].calls, "sessionClosed": session_box[0].closed}, sort_keys=True))
            self.assertEqual(raw["executionDesignation"], "OFFLINE_MOCKED_LIVE_PATH")
            self.assertEqual(raw["result"]["logicalChunksSubmitted"], 100)
            self.assertEqual(len(adapter_box[0].sent), 100)
            self.assertEqual(raw["result"]["status"], "PASS_MEASUREMENTS")
            self.assertTrue(raw["result"]["drained"], {"result": raw["result"], "telemetry": raw.get("telemetry")})
            self.assertTrue(raw["result"]["workerScale"]["scaleOutObserved"])
            self.assertTrue(raw["result"]["workerScale"]["scaleInObserved"])
            self.assertEqual(raw["result"]["completedPlusIdempotentSkips"], 100)
            self.assertEqual(raw["result"]["observedCompletedCounterDelta"], 100)
            for metric, expected in (("embedding_completed", 100), ("embedding_retries", 0), ("embedding_idempotent_skips", 0)):
                coverage = raw["result"]["nativeCounterCoverage"][metric]
                self.assertTrue(coverage["coverageComplete"], {"metric": metric, "coverage": coverage})
                self.assertEqual(coverage["lowerBound"], expected)
                self.assertEqual(coverage["retiredTaskCount"], 1)
            scale_samples = raw["result"]["workerScale"]["samples"]
            self.assertEqual([(row["desired"], row["running"]) for row in scale_samples], [(1, 1), (2, 2), (2, 2), (1, 1)])
            self.assertEqual(adapter_box[0].task_memberships[-4:], [("task-A",), ("task-A", "task-B"), ("task-A", "task-B"), ("task-A",)])
            self.assertGreaterEqual(raw["result"]["nativeCounterCoverage"]["embedding_completed"]["retiredTaskCount"], 1)
            published = b"".join(path.read_bytes() for path in output.rglob("*") if path.is_file())
            self.assertNotIn(b"10.20.30.40", published)
            self.assertNotIn(b"10.20.30.41", published)

    def test_keyboard_interrupt_preserves_interruption_and_partial_evidence(self):
        if str(ROOT) not in sys.path: sys.path.insert(0, str(ROOT))
        OPS = importlib.import_module("scripts.phase14.operations")
        with tempfile.TemporaryDirectory(prefix="scholarchain-phase15-interrupt-") as directory:
            root = Path(directory); output = root / "out"
            req = phase_a_request(output)
            request_path, approval_path = root / "request.json", root / "approval.json"
            request_path.write_text(json.dumps(req), encoding="utf-8")
            approval_sha = HELPERS.rewrite_gate(req, request_path, approval_path)
            adapters = []

            class InterruptAdapter(HELPERS.FakeRepeatedBatchAdapter):
                def __init__(self, request_doc, output_dir, clock_fn):
                    super().__init__(request_doc, output_dir, clock_fn); adapters.append(self)
                def aws(self, service, operation, parameters):
                    if operation == "AddJobFlowSteps": raise KeyboardInterrupt("synthetic uncertain submit")
                    return super().aws(service, operation, parameters)

            class Clock:
                now = 100.0
                def monotonic(self): return self.now
            clock = Clock()
            def open_gate(*args):
                return OPS.open_session(*args, adapter_factory=lambda r, o, c: InterruptAdapter(r, o, c),
                    source_reader=lambda _root: dict(req["source"]), clock=clock.monotonic,
                    wall_clock=lambda: 1_795_520_000.0)
            argv = ["--request", str(request_path), "--approval", str(approval_path),
                "--approval-sha256", approval_sha, "--output", str(output)]
            stdout, stderr = StringIO(), StringIO()
            with mock.patch.object(OPS.subprocess, "run", side_effect=AssertionError("subprocess escaped")), \
                 mock.patch.object(socket, "socket", side_effect=AssertionError("socket escaped")), \
                 redirect_stdout(stdout), redirect_stderr(stderr):
                with self.assertRaises(KeyboardInterrupt):
                    LIVE.run_cli(argv, open_session=open_gate)
            self.assertTrue((output / "interruption.json").is_file())
            self.assertTrue((output / "phase15-live-raw.json").is_file())
            interruption = json.loads((output / "interruption.json").read_text(encoding="utf-8"))
            raw = json.loads((output / "phase15-live-raw.json").read_text(encoding="utf-8"))
            self.assertEqual(interruption["status"], "INTERRUPTED")
            self.assertTrue(interruption["uncertainExternalOutcome"])
            self.assertEqual(raw["status"], "INTERRUPTED")
            self.assertEqual(raw["executionDesignation"], "OFFLINE_MOCKED_LIVE_PATH")

    def test_phase_f_cli_crosses_real_gate_verifies_redrive_and_replays_only_after_dlq_arrival(self):
        if str(ROOT) not in sys.path: sys.path.insert(0, str(ROOT))
        OPS = importlib.import_module("scripts.phase14.operations")
        helper_spec = importlib.util.spec_from_file_location("phase14_phase_f_cli_helpers", ROOT / "scripts/phase14/test_operations.py")
        helpers = importlib.util.module_from_spec(helper_spec); helper_spec.loader.exec_module(helpers)
        projection = {}
        with tempfile.TemporaryDirectory(prefix="scholarchain-phase15-f-cli-") as directory:
            root = Path(directory); output = root / "out"
            req, request_path, approval_path, _old_digest, _out = helpers.fixture(root)
            helpers.add_full_release_bindings(req); helpers.bind_semantic_worker(req)
            resources = req["deployment"]["resources"]
            source_url = "https://sqs.us-east-2.amazonaws.com/001531385091/phase15-failure.fifo"
            dlq_url = "https://sqs.us-east-2.amazonaws.com/001531385091/phase15-dlq.fifo"
            resources.update({"failureQueueUrl": source_url, "failureDlqQueueUrl": dlq_url, "failureQueueName": "phase15-failure.fifo",
                "failureIsolationRunId": req["runId"]})
            worker = json.loads(resources["testConfig:worker"])
            queue = worker["scholarchain"]["production"]["runtime"]["queue"]
            queue.update({"queueUrl": source_url, "queueName": source_url.rsplit("/", 1)[-1], "visibilityTimeoutSeconds": 1})
            worker["scholarchain"]["production"].update({"port": 8080, "bindHost": "0.0.0.0"})
            worker["scholarchain"]["production"]["runtime"]["tls"] = {"serverKeyStoreBase64EnvironmentName": "TEST_TLS_KEYSTORE"}
            resources["testConfig:worker"] = json.dumps(worker, sort_keys=True, separators=(",", ":"))
            resources["serviceMetricsRoles"] = json.dumps(["worker"], separators=(",", ":"))
            resources["workerServiceDiscoveryArn"] = "arn:aws:servicediscovery:us-east-2:001531385091:service/srv-worker"
            config_hashes = {role: hashlib.sha256(resources["testConfig:" + role].encode()).hexdigest() for role in OPS.ROLES}
            req["deployment"]["configSha256"] = hashlib.sha256(json.dumps(config_hashes, sort_keys=True, separators=(",", ":")).encode()).hexdigest()
            req["evidence"].update(directory=str(output), requiredArtifacts=["cost-inputs.json", "interruption.json", "phase15-live-raw.json"])
            req["bounds"].update({"maxDurationSeconds": 1200, "maxCalls": 512, "maxPolls": 5, "maxRetries": 0,
                "maxBytes": 4_000_000, "maxRows": 1000, "maxConcurrency": 1})
            req["actions"] = ["verify_identity", "collect_deployment", "collect_service_metrics", "read_dlq", "enqueue_fifo", "http_workload", "export"]
            req["smoke"]["tokenEnv"] = "SYNTHETIC_METRICS_TOKEN"
            req["http"]["tokenEnv"] = "SYNTHETIC_METRICS_TOKEN"
            payload = {"question": "TESTONLY recovery sentinel", "constraints": {"yearFrom": None, "yearTo": None,
                "topics": [], "institutions": [], "venues": []}, "analysis": {"rankingMetric": "PUBLICATION_COUNT",
                "includeTeamSize": False, "includeBridgeMetrics": False, "includeCommunities": False, "includePaths": False},
                "retrieval": {"graphLimit": 1, "vectorLimit": 1, "maxPathDepth": 1},
                "output": {"includeEvidence": True, "includeScores": False, "includeUncertainty": False}, "mode": "asynchronous"}
            poison = json.dumps({"kind": "TESTONLY-poison", "businessKey": req["runId"] + ":poison", "runId": req["runId"]}, separators=(",", ":"))
            attrs = ["QueueArn", "FifoQueue", "RedrivePolicy", "ApproximateNumberOfMessages",
                "ApproximateNumberOfMessagesNotVisible", "ApproximateNumberOfMessagesDelayed"]
            recipes = [row for row in req["recipes"] if row.get("action") in {"verify_identity", "collect_deployment"}]
            recipes.extend([
                {"action": "read_dlq", "service": "sqs", "operation": "GetQueueAttributes", "parameters": {"queueUrl": source_url, "attributeNames": attrs}, "maxCalls": 1, "maxPages": 1, "allowPageToken": False},
                {"action": "read_dlq", "service": "sqs", "operation": "GetQueueAttributes", "parameters": {"queueUrl": dlq_url, "attributeNames": attrs}, "maxCalls": 1, "maxPages": 1, "allowPageToken": False},
                {"action": "read_dlq", "service": "sqs", "operation": "ReceiveMessage", "parameters": {"queueUrl": dlq_url, "maxNumberOfMessages": 10, "visibilityTimeout": 0, "waitTimeSeconds": 0}, "maxCalls": 6, "maxPages": 1, "allowPageToken": False},
                {"action": "enqueue_fifo", "service": "sqs", "operation": "SendMessage", "parameters": {"queueUrl": source_url, "messageBody": poison,
                    "messageGroupId": req["runId"], "messageDeduplicationId": req["runId"] + ":poison-01"}, "maxCalls": 1, "maxPages": 1, "allowPageToken": False}])
            for recipe in recipes:
                if recipe.get("action") == "collect_deployment" and recipe.get("service") == "ecs": recipe["maxCalls"] = 64
            req["recipes"] = recipes
            receive_index = next(i for i, recipe in enumerate(recipes) if recipe.get("operation") == "ReceiveMessage")
            recovery_payload = copy.deepcopy(payload); recovery_payload["question"] = "TESTONLY fresh recovery operation"
            req["experiment"] = {"schema": LIVE.EXPERIMENT_SCHEMA, "experimentId": "phase15-F",
                "bindings": {"datasetSnapshotSha256": req["dataset"]["manifestSha256"], "identityPolicySha256": SHA},
                "plan": {"maxPolls": 5, "maxPollsPerSentinel": 1, "pollIntervalSeconds": 1, "maxObservationSeconds": 5,
                    "sentinelBusinessKey": req["runId"] + ":sentinel-01", "sentinelPath": "/v1/query", "sentinelPayload": payload,
                    "sentinelPayloadSha256": hashlib.sha256(LIVE._canonical(payload)).hexdigest(),
                    "recoveryBusinessKey": req["runId"] + ":recovery-01", "recoveryPayload": recovery_payload,
                    "recoveryPayloadSha256": hashlib.sha256(LIVE._canonical(recovery_payload)).hexdigest(),
                    "poisonBody": poison, "poisonBodySha256": hashlib.sha256(poison.encode()).hexdigest(),
                    "expectedPhysicalReceivesMaximum": 3, "metricProjection": projection, "dlqReceiveRecipeIndex": receive_index},
                "actions": {"append": "enqueue_fifo", "pollDlq": "read_dlq", "telemetry": "collect_service_metrics"}, "queries": []}
            approval_sha = helpers.rewrite_gate(req, request_path, approval_path)
            adapter_box = []

            class FAdapter(helpers.FakeReleaseAdapter):
                def __init__(self, request_doc, output_dir, clock_fn):
                    super().__init__(request_doc, output_dir, clock_fn); self.aws_calls = []; self.http_calls = []; self.poison_sent = False; self.poison_observed = False; self.ids_by_key = {}; adapter_box.append(self)
                def aws(self, service, operation, parameters):
                    self.aws_calls.append((service, operation, dict(parameters)))
                    if service == "ecs":
                        result = super().aws(service, operation, parameters)
                        if operation == "DescribeServices":
                            role = next(item for item in OPS.ROLES if parameters["services"] == [resources[item + "ServiceName"]])
                            if role == "worker": result["services"][0]["serviceRegistries"] = [{"registryArn": resources["workerServiceDiscoveryArn"]}]
                        elif operation == "DescribeTaskDefinition":
                            role = next(item for item in OPS.ROLES if parameters["taskDefinition"] == resources[item + "TaskDefinitionArn"])
                            if role == "worker": result["taskDefinition"]["containerDefinitions"][0]["portMappings"] = [{"containerPort": 8080, "protocol": "tcp"}]
                        elif operation == "DescribeTasks" and parameters.get("serviceName") == resources["workerServiceName"]:
                            result["tasks"][0]["attachments"] = [{"details": [{"name": "privateIPv4Address", "value": "10.20.30.40"}]}]
                        return result
                    if service == "sqs" and operation == "GetQueueAttributes":
                        queue_name = parameters["queueUrl"].rsplit("/", 1)[-1]
                        result = {"QueueArn": f"arn:aws:sqs:us-east-2:001531385091:{queue_name}", "FifoQueue": "true",
                            "ApproximateNumberOfMessages": "0", "ApproximateNumberOfMessagesNotVisible": "0", "ApproximateNumberOfMessagesDelayed": "0"}
                        if parameters["queueUrl"] == source_url:
                            result["RedrivePolicy"] = json.dumps({"deadLetterTargetArn": f"arn:aws:sqs:us-east-2:001531385091:{dlq_url.rsplit('/', 1)[-1]}", "maxReceiveCount": "3"})
                        return {"Attributes": result}
                    if service == "sqs" and operation == "SendMessage":
                        self.poison_sent = True; return {"MessageId": "synthetic-poison-send-accepted"}
                    if service == "sqs" and operation == "ReceiveMessage":
                        if not self.poison_sent: return {"Messages": [], "messageBodySha256": []}
                        self.poison_observed = True
                        return {"Messages": [{"MessageId": "synthetic-poison", "Body": poison}], "messageBodySha256": [hashlib.sha256(poison.encode()).hexdigest()]}
                    return super().aws(service, operation, parameters)
                def http_metrics(self, *, host, **kwargs):
                    role = host.split(".", 1)[0]
                    body = f'scholarchain_http_requests_total{{role="{role}",operation="synthetic",status="200"}} 1\n'
                    if role == "worker": body += f"scholarchain_mixed_queue_poison_total {3 if self.poison_observed else 0}\n"
                    body = body.encode()
                    return {"status": 200, "body": body, "bodySha256": hashlib.sha256(body).hexdigest(), "latencySeconds": .01}
                def http(self, method, path, body=None, *, idempotency_key=None):
                    self.http_calls.append((method, path, body, idempotency_key))
                    if method == "POST":
                        if idempotency_key not in self.ids_by_key:
                            n = len(self.ids_by_key) + 1
                            self.ids_by_key[idempotency_key] = (f"job-00000000-0000-4000-8000-{n:012x}", f"query:phase15:{n:064x}")
                        job_id, query_id = self.ids_by_key[idempotency_key]
                        return {"status": 202, "body": {"mode": "asynchronous", "status": "QUEUED", "jobId": job_id, "queryId": query_id}, "latencySeconds": 0.01}
                    if path.startswith("/v1/jobs/"):
                        job_id = path.rsplit("/", 1)[-1]
                        query_id = next(qid for jid, qid in self.ids_by_key.values() if jid == job_id)
                        return {"status": 200, "body": {"jobId": job_id, "queryId": query_id, "state": "SUCCEEDED"}, "latencySeconds": 0.01}
                    query_id = path.split("/")[3]
                    body_out = {"queryId": query_id, "evidence": [{"evidenceId": "synthetic-evidence"}]} if path.endswith("/evidence") else {"queryId": query_id, "items": [{"synthetic": True}]}
                    return {"status": 200, "body": body_out, "latencySeconds": 0.01}

            class Clock:
                now = 100.0
                def monotonic(self): return self.now
                def sleep(self, seconds): self.now += seconds
            clock = Clock(); original_open = OPS.open_session
            def open_gate(*args):
                return original_open(*args, adapter_factory=lambda r, o, c: FAdapter(r, o, c),
                    source_reader=lambda _root: dict(req["source"]), clock=clock.monotonic, wall_clock=lambda: 1_795_520_000.0)
            argv = ["--request", str(request_path), "--approval", str(approval_path), "--approval-sha256", approval_sha, "--output", str(output)]
            stdout, stderr = StringIO(), StringIO()
            with mock.patch.object(OPS.subprocess, "run", side_effect=AssertionError("subprocess escaped")), \
                 mock.patch.object(socket, "socket", side_effect=AssertionError("socket escaped")), \
                 mock.patch.object(LIVE.time, "sleep", side_effect=clock.sleep), redirect_stdout(stdout), redirect_stderr(stderr):
                status = LIVE.run_cli(argv, open_session=open_gate)
            self.assertTrue((output / "phase15-live-raw.json").is_file(), stderr.getvalue() + stdout.getvalue())
            raw = json.loads((output / "phase15-live-raw.json").read_text(encoding="utf-8"))
            self.assertEqual(status, 0, stderr.getvalue() + stdout.getvalue())
            self.assertEqual(raw["executionDesignation"], "OFFLINE_MOCKED_LIVE_PATH")
            self.assertEqual(raw["status"], "PASS_MEASUREMENTS")
            self.assertEqual(raw["result"]["sentinel"]["logicalOperations"], 2)
            self.assertTrue(raw["result"]["sentinel"]["sameKeyStableIdentity"])
            self.assertEqual(raw["result"]["observedWorkerPoisonReceiveDelta"], 3)
            self.assertTrue(raw["result"]["workerReceiveDeltaCoverageComplete"])
            posts = [row for row in adapter_box[0].http_calls if row[0] == "POST"]
            self.assertEqual([row[3] for row in posts], [req["runId"] + ":sentinel-01", req["runId"] + ":recovery-01", req["runId"] + ":recovery-01"])
            self.assertEqual(sum(row[1] == "SendMessage" for row in adapter_box[0].aws_calls), 1)
            self.assertEqual(sum(row[1] == "ReceiveMessage" for row in adapter_box[0].aws_calls), 2)
            published = b"".join(path.read_bytes() for path in output.rglob("*") if path.is_file())
            self.assertNotIn(poison.encode(), published)

    def test_phase_f_replays_one_sentinel_and_never_retries_a_poison_send(self):
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory) / "out"; output.mkdir()
            req = phase_f_request(output)
            session = FakeSession(req, output)
            raw = LIVE.LiveRunner(session, monotonic=lambda: 10.0, sleep=lambda _seconds: None).run()
            payloads = [call[2] for call in session.http_calls]
            keys = [call[3] for call in session.http_calls]
            posts = [call for call in session.http_calls if call[0] == "POST"]
            self.assertEqual(len(posts), 3)
            self.assertEqual(posts[0][2], req["experiment"]["plan"]["sentinelPayload"])
            self.assertEqual(posts[1][2], req["experiment"]["plan"]["recoveryPayload"])
            self.assertEqual(posts[2][2], posts[1][2])
            self.assertEqual([call[3] for call in posts], [req["experiment"]["plan"]["sentinelBusinessKey"], req["experiment"]["plan"]["recoveryBusinessKey"], req["experiment"]["plan"]["recoveryBusinessKey"]])
            sends = [call for call in session.aws_calls if call[1] == "SendMessage"]
            self.assertEqual(len(sends), 1)
            self.assertEqual(sends[0][2]["queueUrl"], req["deployment"]["resources"]["queue"])
            self.assertEqual(sends[0][2]["messageBody"], req["experiment"]["plan"]["poisonBody"])
            self.assertEqual(raw["result"]["sentinel"]["logicalOperations"], 2)
            self.assertTrue(raw["result"]["sentinel"]["sameKeyStableIdentity"])
            self.assertEqual(raw["result"]["poisonAppendCount"], 1)
            self.assertEqual(raw["result"]["observedWorkerPoisonReceiveDelta"], 3)
            self.assertTrue(raw["result"]["workerReceiveDeltaCoverageComplete"])
            self.assertEqual(raw["status"], "PASS_MEASUREMENTS")

    def _run_http_cli(self, phase: str):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        root = Path(directory.name)
        output = root / "out"
        req = phase_http_request(output, phase)
        roles = HELPERS.ops.ROLES
        request_path = root / "request.json"
        request_path.write_text(json.dumps(req), encoding="utf-8")
        helper_spec = importlib.util.spec_from_file_location("phase14_fixture_helpers_for_http_cross_test", ROOT / "scripts/phase14/test_operations.py")
        helpers = importlib.util.module_from_spec(helper_spec); helper_spec.loader.exec_module(helpers)
        if str(ROOT) not in sys.path: sys.path.insert(0, str(ROOT))
        OPS = importlib.import_module("scripts.phase14.operations")
        approval_path = root / "approval.json"
        approval_sha = helpers.rewrite_gate(req, request_path, approval_path)
        adapter_box = []

        class VirtualClock:
            def __init__(self): self.now = 100.0
            def monotonic(self): return self.now
            def sleep(self, seconds): self.now += max(0.0, seconds)

        clock = VirtualClock()

        class HttpAdapter(helpers.FakeReleaseAdapter):
            def __init__(self, request_doc, output_dir, clock_fn):
                super().__init__(request_doc, output_dir, clock_fn); self.http_calls = []; self.by_query = {}; self.serial = 0
                self.http_peak = 0; self.http_active = 0; self.http_lock = threading.Lock()
                self.metrics_snapshots = 0; self.slow_queries = set()
                adapter_box.append(self)
            def aws(self, service, operation, parameters):
                if operation == "GetMetricData":
                    sample_time = LIVE._utc()
                    return {"MetricDataResults": [{"Id": row.get("Id", row.get("id")), "StatusCode": "Complete",
                        "Values": [1.0], "Timestamps": [sample_time]} for row in parameters["metricDataQueries"]]}
                result = super().aws(service, operation, parameters)
                resources = req["deployment"]["resources"]
                if service == "ecs" and operation == "DescribeServices":
                    role = next(role for role in roles if parameters["services"] == [resources[role + "ServiceName"]])
                    result["services"][0]["serviceRegistries"] = [{"registryArn": resources[role + "ServiceDiscoveryArn"]}]
                elif service == "ecs" and operation == "DescribeTaskDefinition":
                    result["taskDefinition"]["containerDefinitions"][0]["portMappings"] = [{"containerPort": 8080, "protocol": "tcp"}]
                elif service == "ecs" and operation == "DescribeTasks":
                    result["tasks"][0]["attachments"] = [{"details": [{"name": "privateIPv4Address", "value": "10.20.30.40"}]}]
                return result
            def http_metrics(self, *, host, **kwargs):
                self.metrics_snapshots += 1
                role = host.split(".", 1)[0]
                body = (f'scholarchain_http_requests_total{{role="{role}",operation="synthetic",status="200"}} {self.metrics_snapshots}\n').encode()
                if role == "query":
                    i = self.metrics_snapshots
                    body += (f'scholarchain_llm_requests_total{{stage="answer",model_id="synthetic-model",outcome="success"}} {i * 10}\n'
                        f'scholarchain_llm_latency_milliseconds_sum{{stage="answer",model_id="synthetic-model",outcome="success"}} {i * 50}\n'
                        f'scholarchain_storage_requests_total{{operation="VectorsQueryVectors",outcome="ok"}} {i * 10}\n'
                        f'scholarchain_storage_latency_milliseconds_sum{{operation="VectorsQueryVectors",outcome="ok"}} {i * 40}\n'
                        f'scholarchain_storage_requests_total{{operation="NeptuneOpenCypherRead",outcome="ok"}} {i * 10}\n'
                        f'scholarchain_storage_latency_milliseconds_sum{{operation="NeptuneOpenCypherRead",outcome="ok"}} {i * 80}\n').encode()
                return {"status": 200, "body": body, "bodySha256": hashlib.sha256(body).hexdigest(), "latencySeconds": 0.01}
            def http(self, method, path, payload=None, *, idempotency_key=None):
                with self.http_lock:
                    self.http_active += 1; self.http_peak = max(self.http_peak, self.http_active)
                self.http_calls.append((method, path, payload, idempotency_key))
                slow_key = (method == "POST" and type(idempotency_key) is str and any(
                    idempotency_key.endswith(f":{mode}:1:1:{phase}:0")
                    for mode in (req["experiment"]["plan"]["modes"] or ["default"])
                    for phase in ("warmup", "measure")))
                query_id_for_request = None
                if method == "GET":
                    if path.startswith("/v1/jobs/"):
                        job_id = path.rsplit("/", 1)[-1]
                        query_id_for_request = next((qid for qid, (jid, _mode) in self.by_query.items() if jid == job_id), None)
                    elif path.startswith("/v1/query-results/"):
                        query_id_for_request = path.rsplit("/", 1)[-1]
                    elif path.endswith("/evidence"):
                        query_id_for_request = path.split("/")[-2]
                    slow_key = query_id_for_request in self.slow_queries
                delay = 15.0 if slow_key else .0001
                try:
                    time.sleep(delay)
                finally:
                    with self.http_lock: self.http_active -= 1
                if method == "POST":
                    self.serial += 1
                    query_id = "query:phase15:" + format(self.serial, "064x")
                    job_id = f"job-00000000-0000-4000-8000-{self.serial:012d}"
                    mode = (payload or {}).get("retrieval", {}).get("mode", "default")
                    self.by_query[query_id] = (job_id, mode)
                    if slow_key: self.slow_queries.add(query_id)
                    return {"status": 202, "body": {"mode": "asynchronous", "status": "QUEUED", "jobId": job_id, "queryId": query_id}, "latencySeconds": delay}
                if path.startswith("/v1/jobs/"):
                    job_id = path.rsplit("/", 1)[-1]
                    query_id = next(qid for qid, (jid, _mode) in self.by_query.items() if jid == job_id)
                    return {"status": 200, "body": {"jobId": job_id, "queryId": query_id, "state": "SUCCEEDED"}, "latencySeconds": delay}
                query_id = path.split("/")[3]
                mode = self.by_query[query_id][1]
                if path.endswith("/evidence"):
                    body = {"queryId": query_id, "evidence": []}
                elif mode == "graph-only":
                    body = {"queryId": query_id, "retrievalMode": mode, "actualRetrievalStages":
                        [{"stage": "CollaborationMetricsAgent", "status": "Succeeded", "detailCode": None}] +
                        [{"stage": "SemanticContextAgent", "status": "Skipped", "detailCode": "mode-excluded:graph-only"}]}
                elif mode == "s3-vectors-only":
                    body = {"queryId": query_id, "retrievalMode": mode, "actualRetrievalStages":
                        [{"stage": "SemanticContextAgent", "status": "Succeeded", "detailCode": None}] +
                        [{"stage": name, "status": "Skipped", "detailCode": "mode-excluded:s3-vectors-only"} for name in sorted(LIVE._GRAPH_RETRIEVAL_STAGES)]}
                else:
                    body = {"queryId": query_id, "retrievalMode": mode, "actualRetrievalStages": [
                        {"stage": "SemanticContextAgent", "status": "Succeeded", "detailCode": None},
                        {"stage": "CollaborationMetricsAgent", "status": "Succeeded", "detailCode": None}]}
                return {"status": 200, "body": body, "latencySeconds": delay}

        def open_gate(*args):
            return OPS.open_session(*args, adapter_factory=lambda r, o, c: HttpAdapter(r, o, c),
                source_reader=lambda _root: dict(req["source"]), clock=clock.monotonic, wall_clock=lambda: 1_795_520_000.0)
        opened = []
        stdout = StringIO()
        argv = ["--request", str(request_path), "--approval", str(approval_path),
                "--approval-sha256", approval_sha, "--output", str(output)]
        def synthetic_utc():
            epoch = 1_795_520_000.0 + (clock.monotonic() - 100.0)
            return datetime.fromtimestamp(epoch, timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")

        with mock.patch.object(OPS.subprocess, "run", side_effect=AssertionError("subprocess escaped")), \
             mock.patch.object(socket, "socket", side_effect=AssertionError("socket escaped")), \
             mock.patch.object(LIVE.time, "sleep", side_effect=clock.sleep), \
             mock.patch.object(LIVE, "_utc", side_effect=synthetic_utc), \
             redirect_stdout(stdout):
            status = LIVE.run_cli(argv, open_session=lambda *args: (opened.append(args) or open_gate(*args)))
        raw = json.loads((output / "phase15-live-raw.json").read_text(encoding="utf-8"))
        self.assertEqual(len(opened), 1)
        self.assertEqual(raw["executionDesignation"], "OFFLINE_MOCKED_LIVE_PATH")
        session = adapter_box[0]
        self.assertEqual(raw["httpPhysicalAttempts"], len(session.http_calls))
        self.assertEqual(raw["httpLogicalCalls"], sum(call[0] == "POST" for call in session.http_calls))
        posts = [call for call in session.http_calls if call[0] == "POST"]
        self.assertTrue(all(call[3] and call[3].startswith(req["runId"] + ":") for call in posts))
        self.assertEqual(len({call[3] for call in posts}), len(posts))
        self.assertLessEqual(session.http_peak, req["bounds"]["maxConcurrency"])
        return status, raw, session

    def test_phase_d_cli_obeys_approved_concurrency_and_records_logical_attempts(self):
        status, raw, session = self._run_http_cli("D")
        self.assertEqual(status, 2)  # load observations do not fill missing service telemetry or human ratings
        self.assertEqual(raw["experimentId"], "phase15-D")
        self.assertEqual(raw["httpLogicalCalls"], 1000)
        self.assertEqual(raw["httpPhysicalAttempts"], 4000)
        self.assertLessEqual(len(raw["httpSamples"]), 1000)
        self.assertEqual(len(raw["httpSamples"]), raw["httpLogicalCalls"])
        self.assertTrue(all(row["physicalAttempts"] == 4 for row in raw["httpSamples"]))
        self.assertEqual({cell["concurrency"] for cell in raw["result"]["cells"]}, {1, 10, 50, 100})
        self.assertTrue(all(cell["telemetry"]["values"] for cell in raw["result"]["cells"]))
        complete = next(row for row in raw["result"]["cells"] if row["concurrency"] == 1 and row["repetition"] == 1)
        values = complete["telemetry"]["values"]
        diagnostic = json.dumps({"mode": complete["mode"], "concurrency": complete["concurrency"],
            "repetition": complete["repetition"], "telemetry": complete["telemetry"],
            "requiredServiceTelemetry": complete["requiredServiceTelemetry"],
            "warmupTiming": complete["warmupTiming"], "measurementTiming": complete["measurementTiming"]})
        self.assertTrue(complete["warmupTiming"]["coverageComplete"] and complete["measurementTiming"]["coverageComplete"], diagnostic)
        self.assertEqual(values.get("llm_latency_ms"), 5.0, diagnostic)
        self.assertEqual(values.get("vector_latency_ms"), 4.0, diagnostic)
        self.assertEqual(values.get("neptune_latency_ms"), 8.0, diagnostic)
        self.assertEqual(values.get("ecs_desired_tasks"), len(HELPERS.ops.ROLES))
        self.assertEqual(values.get("dynamodb_throttles"), 2.0)
        self.assertTrue(any(not cell["measurementTiming"]["coverageComplete"] for cell in raw["result"]["cells"]))
        self.assertEqual(raw["result"]["status"], "INCOMPLETE_REQUIRED_HTTP_METRICS_OR_REQUESTS_MISSING")
        self.assertEqual(raw["executionDesignation"], "OFFLINE_MOCKED_LIVE_PATH")
        self.assertIsNone(raw["result"]["quality"]["relevanceJudgments"])

    def test_phase_e_cli_keeps_three_modes_separate_and_human_ratings_missing(self):
        status, raw, session = self._run_http_cli("E")
        self.assertEqual(status, 2)
        self.assertEqual(raw["experimentId"], "phase15-E")
        self.assertLessEqual(len(raw["httpSamples"]), 1000)
        self.assertEqual(len(raw["httpSamples"]), raw["httpLogicalCalls"])
        self.assertNotIn(raw["result"]["status"], {"PASS", "PASS_MEASUREMENTS"})
        self.assertEqual({cell["mode"] for cell in raw["result"]["cells"]}, {"graph-only", "s3-vectors-only", "fused"})
        self.assertIsNone(raw["result"]["quality"]["relevanceJudgments"])
        self.assertIsNone(raw["result"]["quality"]["generationRatings"])
        self.assertGreater(session.metrics_snapshots, 0)
        for mode in ("graph-only", "s3-vectors-only", "fused"):
            cell = next(row for row in raw["result"]["cells"] if row["mode"] == mode and row["repetition"] == 1)
            values = cell["telemetry"]["values"]
            self.assertTrue(cell["warmupTiming"]["coverageComplete"] and cell["measurementTiming"]["coverageComplete"], cell)
            self.assertEqual(values.get("llm_latency_ms"), 5.0, cell)
            if mode == "graph-only":
                self.assertEqual(values.get("neptune_latency_ms"), 8.0, cell)
                self.assertIn("vector_latency_ms", cell["telemetry"].get("notApplicable", {}))
            elif mode == "s3-vectors-only":
                self.assertEqual(values.get("vector_latency_ms"), 4.0, cell)
                self.assertIn("neptune_latency_ms", cell["telemetry"].get("notApplicable", {}))
            else:
                self.assertEqual(values.get("vector_latency_ms"), 4.0, cell)
                self.assertEqual(values.get("neptune_latency_ms"), 8.0, cell)
        self.assertTrue(any(not cell["measurementTiming"]["coverageComplete"] for cell in raw["result"]["cells"]))

    def test_cli_rejects_invalid_experiment_before_opening_approval_session(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            req = phase_a_request(root / "out")
            req["experiment"]["plan"]["repetitions"] = 99
            request_path = root / "request.json"
            request_path.write_text(json.dumps(req), encoding="utf-8")
            called = []
            stderr = StringIO()
            argv = ["--request", str(request_path), "--approval", str(root / "unused-approval.json"),
                    "--approval-sha256", "0" * 64, "--output", str(root / "out")]
            with redirect_stderr(stderr):
                self.assertEqual(LIVE.run_cli(argv, open_session=lambda *args: called.append(args)), 2)
            self.assertEqual(called, [])
            self.assertIn("REFUSED", stderr.getvalue())
            self.assertFalse((root / "out").exists())


if __name__ == "__main__":
    unittest.main()
