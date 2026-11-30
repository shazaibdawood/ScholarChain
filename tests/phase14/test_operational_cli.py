"""Cross-module adversarial tests for the mocked Phase 14 live CLI.

All approval documents and service responses are synthetic. The default source
reader, AWS CLI, sockets, and real HTTP adapter are never used.
"""
from __future__ import annotations

import hashlib
import base64
import importlib.util
import json
import os
import socket
from pathlib import Path
import tempfile
import unittest
from contextlib import redirect_stdout, redirect_stderr
from io import StringIO
from unittest import mock


ROOT = Path(__file__).resolve().parents[2]
SOURCE = ROOT / "scripts/phase14/operations.py"
SPEC = importlib.util.spec_from_file_location("phase14_operations_under_test", SOURCE)
OPS = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(OPS)

NOW = 1_795_520_000.0  # fixed test clock: 2026-11-24T00:00:00Z
COMMIT = "a" * 40
TREE = "b" * 40
SHA = "c" * 64


def request(**changes):
    value = {
        "schema": "scholarchain.phase14-15-operation-request.v1",
        "runId": "test-run-01",
        "source": {"commit": COMMIT, "tree": TREE, "clean": True},
        "identity": {"account": "123456789012", "region": "us-east-2", "profile": "synthetic-profile", "roleArn": "arn:aws:iam::123456789012:role/test"},
        "deployment": {"environment": "test", "planSha256": SHA, "resources": {"alarm": "alarm-test"}, "images": {"api": "api@sha256:" + SHA}, "configSha256": SHA},
        "dataset": {"manifestSha256": SHA, "snapshotIds": ["snapshot-test"]},
        "smoke": {"queryId": "query:test:" + "d" * 64, "query": "synthetic query", "evidenceIds": ["evidence-1"], "tokenEnv": "TEST_TOKEN", "expectedProvenance": {}},
        "cost": {"grossCeilingCents": 2500, "reconciledGrossCents": 500, "residualReserveCents": 100, "maximumRunCents": 100, "ledgerSha256": SHA, "cutoffUtc": "2026-11-23T00:00:00Z"},
        "bounds": {"deadlineUtc": "2026-11-25T00:00:00Z", "maxDurationSeconds": 120, "maxCalls": 8, "maxPages": 3, "maxBytes": 4096, "maxRetries": 0, "timeoutSeconds": 5, "maxConcurrency": 1, "maxPolls": 2, "maxRows": 10},
        "actions": ["verify_identity", "collect_alarms"],
        "evidence": {"directory": "", "requiredArtifacts": ["telemetry.json", "cost-inputs.json", "interruption.json"]},
        "rollback": {"previousRevision": None, "compatibilitySha256": None, "allowedResources": []},
        "recipes": [
            {"action": "verify_identity", "service": "sts", "operation": "GetCallerIdentity", "parameters": {}, "maxCalls": 1, "maxPages": 1, "allowPageToken": False},
            {"action": "collect_alarms", "service": "cloudwatch", "operation": "DescribeAlarms", "parameters": {"names": ["alarm-test"]}, "maxCalls": 1, "maxPages": 1, "allowPageToken": False},
        ],
        "http": {"origin": "https://service.example.invalid", "tokenEnv": "TEST_TOKEN", "paths": ["/v1/query", "/v1/jobs/{jobId}", "/v1/query-results/{queryId}", "/v1/queries/{queryId}/evidence"], "allowedModes": ["asynchronous"]},
        "experiment": None,
    }
    value.update(changes)
    return value


def signed_approval(req, **changes):
    canonical = json.dumps(req, sort_keys=True, separators=(",", ":")).encode()
    value = {
        "schema": "scholarchain.phase14-15-operation-approval.v1",
        "requestSha256": hashlib.sha256(canonical).hexdigest(),
        "account": req["identity"]["account"], "region": req["identity"]["region"],
        "sourceCommit": req["source"]["commit"], "runId": req["runId"],
        "actions": req["actions"], "notBeforeUtc": "2026-11-23T00:00:00Z",
        "expiresAtUtc": "2026-11-25T00:00:00Z", "approver": "synthetic-human-fixture",
        "approvalId": "fixture-approval", "decision": "APPROVE",
        "maximumRunCents": req["cost"]["maximumRunCents"], "ledgerSha256": req["cost"]["ledgerSha256"],
    }
    value.update(changes)
    raw = json.dumps(value, sort_keys=True, separators=(",", ":")).encode()
    return value, hashlib.sha256(raw).hexdigest()


class FakeAdapter:
    def __init__(self, request_doc, output, clock):
        self.calls = []
        self.http_calls = []
        self.request = request_doc

    def bind(self, allowed, deadline):
        self.allowed, self.deadline = allowed, deadline

    def aws(self, service, operation, parameters):
        self.calls.append((service, operation, parameters))
        if operation == "GetCallerIdentity":
            return {"Account": "123456789012", "Arn": "arn:aws:sts::123456789012:assumed-role/test/session"}
        if operation == "DescribeAlarms":
            return {"MetricAlarms": [{"AlarmName": "alarm-test", "StateValue": "OK"}]}
        return {"services": [{"serviceArn": "svc-test"}]}

    def http(self, method, path, payload=None, *, idempotency_key=None):
        self.http_calls.append((method, path, idempotency_key))
        self.calls.append((method, path, idempotency_key))
        return {"status": 200, "body": {}, "latencySeconds": 0.01}


class Phase14OperationalCliContracts(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.req = request()
        self.req["evidence"]["directory"] = str(self.root / "out")
        self.approval, self.approval_sha = signed_approval(self.req)
        self.req_path, self.approval_path = self.root / "request.json", self.root / "approval.json"
        self.write_docs()
        self.factory_calls = []

    def write_docs(self):
        self.req_path.write_text(json.dumps(self.req), encoding="utf-8")
        self.approval_path.write_text(json.dumps(self.approval, sort_keys=True, separators=(",", ":")), encoding="utf-8")

    def source_reader(self, _root):
        return dict(self.req["source"])

    def factory(self, req, output, clock):
        self.factory_calls.append((req, output))
        return FakeAdapter(req, output, clock)

    def open(self, output=None, expected=None, source_reader=None):
        return OPS.open_session(self.req_path, self.approval_path, expected or self.approval_sha,
                                output or (self.root / "out"), adapter_factory=self.factory,
                                source_reader=source_reader or self.source_reader,
                                clock=lambda: 10.0, wall_clock=lambda: NOW)

    def test_wrong_approval_digest_refuses_before_output_or_adapter_creation(self):
        with self.assertRaises(OPS.GateError):
            self.open(expected="0" * 64)
        self.assertEqual(self.factory_calls, [])
        self.assertFalse((self.root / "out").exists())

    def test_wrong_source_or_account_binding_refuses_before_adapter_creation(self):
        for reader in (lambda _root: {"commit": "f" * 40, "tree": TREE, "clean": True},
                       lambda _root: {"commit": COMMIT, "tree": TREE, "clean": False}):
            with self.subTest(reader=reader), self.assertRaises(OPS.GateError):
                self.open(source_reader=reader)
        self.assertEqual(self.factory_calls, [])
        self.assertFalse((self.root / "out").exists())

    def test_actual_cli_main_runs_with_injected_fake_adapter_only(self):
        output = self.root / "cli-out"
        self.req["evidence"]["directory"] = str(output)
        self.approval, self.approval_sha = signed_approval(self.req)
        self.write_docs()
        real_open = OPS.open_session

        def injected_open(*args, **kwargs):
            kwargs.update(adapter_factory=self.factory, source_reader=self.source_reader,
                          clock=lambda: 10.0, wall_clock=lambda: NOW)
            return real_open(*args, **kwargs)

        argv = ["collect", "--mode", "live", "--request", str(self.req_path),
                "--approval", str(self.approval_path), "--approval-sha256", self.approval_sha,
                "--output", str(output)]
        stdout = StringIO()
        with mock.patch.object(OPS, "open_session", side_effect=injected_open), \
             mock.patch.object(OPS.subprocess, "run", side_effect=AssertionError("subprocess boundary escaped")), \
             mock.patch.object(socket, "socket", side_effect=AssertionError("socket boundary escaped")), \
             redirect_stdout(stdout):
            # The request has no seven-role deployment snapshot, so collection
            # is deliberately reported as PARTIAL rather than a complete pass.
            self.assertEqual(OPS.main(argv), 2)
        self.assertEqual(len(self.factory_calls), 1)
        self.assertEqual(json.loads(stdout.getvalue())["status"], "PARTIAL")
        self.assertTrue(output.is_dir())

    def test_real_open_session_gate_smoke_cli_uses_all_seven_native_role_observations(self):
        """Approval, release verification, async smoke, provenance, and export are exercised end to end."""
        import importlib
        import sys
        if str(ROOT) not in sys.path: sys.path.insert(0, str(ROOT))
        live_ops = importlib.import_module("scripts.phase14.operations")
        helpers_spec = importlib.util.spec_from_file_location("phase14_readonly_fixture_builders", ROOT / "scripts/phase14/test_operations.py")
        helpers = importlib.util.module_from_spec(helpers_spec); helpers_spec.loader.exec_module(helpers)

        class SmokeAdapter(helpers.FakeReleaseAdapter):
            def __init__(self, request_doc, output, clock):
                super().__init__(request_doc, output, clock)
                self.fake = helpers.FakeReleaseAdapter(request_doc, output, clock)
                self.http_calls = []; self.calls = []; adapter_box.append(self)
            def aws(self, service, operation, parameters):
                self.calls.append((service, operation, parameters))
                return self.fake.aws(service, operation, parameters)
            def http(self, method, path, payload=None, *, idempotency_key=None):
                self.http_calls.append((method, path, idempotency_key))
                query_id = "query:test:" + "a" * 64
                job_id = "job-123e4567-e89b-12d3-a456-426614174000"
                if method == "POST": return {"status": 202, "body": {"jobId": job_id, "queryId": query_id}, "latencySeconds": .01}
                if path.startswith("/v1/jobs/"): return {"status": 200, "body": {"jobId": job_id, "queryId": query_id, "state": "SUCCEEDED"}, "latencySeconds": .01}
                if path.startswith("/v1/query-results/"): return {"status": 200, "body": {"queryId": query_id, "mode": "synchronous", "links": {"evidence": "/v1/queries/" + query_id + "/evidence"}}, "latencySeconds": .01}
                return {"status": 200, "body": {"queryId": query_id, "evidence": [{"evidenceId": "ev-1", "provenance": {"source": "fixture"}}]}, "latencySeconds": .01}

        with tempfile.TemporaryDirectory(prefix="scholarchain-phase14-seven-role-smoke-") as directory:
            root = Path(directory)
            req, req_path, approval_path, _digest, output = helpers.fixture(root)
            helpers.add_full_release_bindings(req)
            req["identity"]["awsCredentialEnvironmentNames"] = {
                "accessKeyId": "SCHOLARCHAIN_TEST_ACCESS",
                "secretAccessKey": "SCHOLARCHAIN_TEST_SECRET",
                "sessionToken": "SCHOLARCHAIN_TEST_SESSION",
            }
            req["actions"] = ["verify_identity", "collect_deployment", "smoke", "export"]
            req["evidence"]["requiredArtifacts"] = ["smoke.json", "cost-inputs.json", "interruption.json"]
            digest = helpers.rewrite_gate(req, req_path, approval_path)
            adapter_box = []
            original_open_session = live_ops.open_session

            def injected_open(*args, **kwargs):
                kwargs.update(adapter_factory=lambda request_doc, output_dir, clock: SmokeAdapter(request_doc, output_dir, clock),
                    source_reader=lambda _root: dict(req["source"]), clock=lambda: 100.0,
                    wall_clock=lambda: 1_795_520_000.0)
                return original_open_session(*args, **kwargs)
            argv = ["smoke", "--mode", "live", "--request", str(req_path), "--approval", str(approval_path),
                    "--approval-sha256", digest, "--output", str(output)]
            stdout, stderr = StringIO(), StringIO()
            with mock.patch.object(live_ops, "open_session", side_effect=injected_open), \
                 mock.patch.object(live_ops.subprocess, "run", side_effect=AssertionError("subprocess escaped")), \
                 mock.patch.object(socket, "socket", side_effect=AssertionError("socket escaped")), \
                 redirect_stdout(stdout), redirect_stderr(stderr):
                result = live_ops.main(argv)
            self.assertEqual(result, 0, stderr.getvalue())
            payload = json.loads(stdout.getvalue())
            self.assertEqual(payload["executionDesignation"], "OFFLINE_MOCKED_LIVE_PATH")
            self.assertEqual(payload["status"], "PASS")
            self.assertEqual(len(adapter_box[0].http_calls), 4)
            self.assertEqual(adapter_box[0].http_calls[0][2], req["runId"] + ":smoke-query")
            deployment_calls = [row for row in adapter_box[0].calls if row[0] == "ecs"]
            self.assertEqual(len(deployment_calls), 28)
            self.assertEqual({row[1] for row in deployment_calls}, {"DescribeServices", "ListTasks", "DescribeTaskDefinition", "DescribeTasks"})
            self.assertTrue((output / "export" / "smoke.json").is_file())
            self.assertTrue((output / "export" / "manifest.json").is_file())

    def test_real_open_session_collects_task_pinned_service_metrics_without_publishing_transport_secrets(self):
        """Exercise the new task-to-metrics path through the shared CLI/session gate."""
        import importlib
        import sys
        if str(ROOT) not in sys.path: sys.path.insert(0, str(ROOT))
        live_ops = importlib.import_module("scripts.phase14.operations")
        helpers_spec = importlib.util.spec_from_file_location("phase14_metrics_cli_fixtures", ROOT / "scripts/phase14/test_operations.py")
        helpers = importlib.util.module_from_spec(helpers_spec); helpers_spec.loader.exec_module(helpers)
        roles = ("query", "graph", "vector", "ranking", "synthesis", "verification", "worker")
        with tempfile.TemporaryDirectory(prefix="scholarchain-phase14-metrics-") as directory:
            root = Path(directory)
            req, request_path, approval_path, _old_digest, output = helpers.fixture(root)
            helpers.add_full_release_bindings(req)
            resources = req["deployment"]["resources"]
            resources["serviceMetricsRoles"] = json.dumps(["worker"], separators=(",", ":"))
            resources["workerServiceDiscoveryArn"] = "arn:aws:servicediscovery:us-east-2:001531385091:service/srv-TestWorker"
            worker = json.loads(resources["testConfig:worker"])
            production = worker["scholarchain"]["production"]
            production.update({"port": 8080, "bindHost": "0.0.0.0"})
            production["runtime"]["tls"] = {"serverKeyStoreBase64EnvironmentName": "TEST_TLS_KEYSTORE"}
            resources["testConfig:worker"] = json.dumps(worker, sort_keys=True, separators=(",", ":"))
            config_hashes = {role: hashlib.sha256(resources["testConfig:" + role].encode()).hexdigest() for role in roles}
            req["deployment"]["configSha256"] = hashlib.sha256(json.dumps(config_hashes, sort_keys=True, separators=(",", ":")).encode()).hexdigest()
            req["actions"] = ["verify_identity", "collect_deployment", "collect_service_metrics", "export"]
            req["smoke"]["tokenEnv"] = "SYNTHETIC_METRICS_TOKEN"
            req["http"]["tokenEnv"] = "SYNTHETIC_METRICS_TOKEN"
            for recipe in req["recipes"]:
                if recipe.get("action") == "collect_deployment" and recipe.get("service") == "ecs":
                    recipe["maxCalls"] = 2
            req["evidence"]["requiredArtifacts"] = ["collection.json", "cost-inputs.json", "interruption.json"]
            approval_sha = helpers.rewrite_gate(req, request_path, approval_path)
            adapter_box = []
            original_open_session = live_ops.open_session

            class MetricsAdapter(helpers.FakeReleaseAdapter):
                def __init__(self, request_doc, output_dir, clock):
                    super().__init__(request_doc, output_dir, clock); self.aws_calls = []; self.metrics_calls = []; adapter_box.append(self)
                def aws(self, service, operation, parameters):
                    self.aws_calls.append((service, operation, dict(parameters)))
                    result = super().aws(service, operation, parameters)
                    if (service, operation) == ("ecs", "DescribeServices"):
                        role = next(item for item in roles if parameters["services"] == [resources[item + "ServiceName"]])
                        result["services"][0]["serviceRegistries"] = [{"registryArn": resources[role + "ServiceDiscoveryArn"]}] if role == "worker" else []
                    if (service, operation) == ("ecs", "DescribeTaskDefinition"):
                        role = next(item for item in roles if parameters["taskDefinition"] == resources[item + "TaskDefinitionArn"])
                        result["taskDefinition"]["containerDefinitions"][0]["portMappings"] = [{"containerPort": 8080, "protocol": "tcp"}]
                    if (service, operation) == ("ecs", "DescribeTasks"):
                        task = result["tasks"][0]
                        task["attachments"] = [{"details": [{"name": "privateIPv4Address", "value": "10.20.30.40"}]}]
                    return result
                def http_metrics(self, **kwargs):
                    self.metrics_calls.append(kwargs)
                    body = b'scholarchain_http_requests_total{role="worker",operation="query",status="200"} 7\n'
                    return {"status": 200, "body": body, "bodySha256": hashlib.sha256(body).hexdigest(), "latencySeconds": 0.01}

            def injected_open(*args, **kwargs):
                kwargs.update(adapter_factory=lambda request_doc, output_dir, clock: MetricsAdapter(request_doc, output_dir, clock),
                    source_reader=lambda _root: dict(req["source"]), clock=lambda: 100.0,
                    wall_clock=lambda: 1_795_520_000.0)
                return original_open_session(*args, **kwargs)

            argv = ["collect", "--mode", "live", "--request", str(request_path), "--approval", str(approval_path),
                    "--approval-sha256", approval_sha, "--output", str(output)]
            stdout, stderr = StringIO(), StringIO()
            with mock.patch.object(live_ops, "open_session", side_effect=injected_open), \
                 mock.patch.object(live_ops.subprocess, "run", side_effect=AssertionError("subprocess escaped")), \
                 mock.patch.object(socket, "socket", side_effect=AssertionError("socket escaped")), \
                 redirect_stdout(stdout), redirect_stderr(stderr):
                cli_status = live_ops.main(argv)
                self.assertEqual(cli_status, 0, stderr.getvalue() + stdout.getvalue())
            report = json.loads(stdout.getvalue())
            self.assertEqual(report["executionDesignation"], "OFFLINE_MOCKED_LIVE_PATH")
            metric_snapshot = report["observations"]["collect_service_metrics"][0]
            self.assertEqual(metric_snapshot["status"], "COMPLETE")
            self.assertEqual(len(metric_snapshot["tasks"]), 1)
            self.assertEqual(metric_snapshot["tasks"][0]["role"], "worker")
            self.assertEqual(metric_snapshot["tasks"][0]["metrics"]["scholarchain_http_requests_total"][0]["value"], 7)
            self.assertEqual(len(adapter_box[0].metrics_calls), 1)
            self.assertEqual(adapter_box[0].metrics_calls[0]["task_ip"], "10.20.30.40")
            published = b"".join(path.read_bytes() for path in output.rglob("*") if path.is_file())
            self.assertNotIn(b"10.20.30.40", published)
            self.assertNotIn(b"SYNTHETIC_METRICS_TOKEN", published)

    def test_real_adapter_metrics_transport_uses_supervised_worker_and_keeps_token_out_of_argv(self):
        import subprocess
        output = self.root / "metrics-worker"
        output.mkdir()
        adapter = OPS.RealAdapter(self.req, output, lambda: 10.0, aws_environment={})
        adapter.bind({"https:metrics"}, 20.0)
        body = b"scholarchain_http_requests_total{role=\"worker\",operation=\"query\",status=\"200\"} 3\n"
        envelope = json.dumps({"status": 200, "bodyBase64": base64.b64encode(body).decode("ascii"), "latencySeconds": 0.02}).encode()
        completed = __import__("subprocess").CompletedProcess([], 0, envelope, b"")
        with mock.patch.dict(os.environ, {"TEST_TOKEN": "SYNTHETIC_BEARER_CANARY"}, clear=True), \
             mock.patch.object(OPS.subprocess, "run", return_value=completed) as run, \
             mock.patch.object(socket, "socket", side_effect=AssertionError("socket escaped")):
            result = adapter.http_metrics(host="worker.scholarchain.internal", port=8080, task_ip="10.20.30.40",
                expected_ips=["10.20.30.40"], token_env="TEST_TOKEN", max_bytes=4096, timeout_seconds=3,
                deadline=20.0)
        argv = run.call_args.args[0]
        self.assertEqual(result["body"], body)
        self.assertEqual(result["status"], 200)
        self.assertNotIn("SYNTHETIC_BEARER_CANARY", " ".join(argv))
        self.assertNotIn("10.20.30.40", " ".join(argv))
        self.assertEqual(run.call_args.kwargs["env"]["SCHOLARCHAIN_METRICS_BEARER"], "SYNTHETIC_BEARER_CANARY")
        self.assertNotIn("HTTPS_PROXY", run.call_args.kwargs["env"])
        self.assertNotIn("SSL_CERT_FILE", run.call_args.kwargs["env"])
        self.assertNotIn("AWS_PROFILE", run.call_args.kwargs["env"])
        self.assertEqual(run.call_args.kwargs["timeout"], 3.0)
        self.assertEqual(json.loads(run.call_args.kwargs["input"])["taskIp"], "10.20.30.40")
        with mock.patch.dict(os.environ, {}, clear=True), mock.patch.object(OPS.subprocess, "run") as no_token_run:
            with self.assertRaisesRegex(OPS.GateError, "service_metrics_token_unavailable"):
                adapter.http_metrics(host="worker.scholarchain.internal", port=8080, task_ip="10.20.30.40",
                    expected_ips=["10.20.30.40"], token_env="TEST_TOKEN", max_bytes=4096,
                    timeout_seconds=3, deadline=20.0)
            no_token_run.assert_not_called()

    def test_real_adapter_metrics_transport_binds_public_ca_bytes_and_rejects_token_reflection(self):
        output = self.root / "metrics-ca"
        output.mkdir()
        adapter = OPS.RealAdapter(self.req, output, lambda: 10.0, aws_environment={})
        adapter.bind({"https:metrics"}, 20.0)
        ca_bytes = b"-----BEGIN CERTIFICATE-----\nTEST-ONLY PUBLIC CA\n-----END CERTIFICATE-----\n"
        ca_file = output / "public-ca.pem"
        ca_file.write_bytes(ca_bytes)
        ca_sha = hashlib.sha256(ca_bytes).hexdigest()
        body = b"scholarchain_http_requests_total{role=\"worker\",operation=\"query\",status=\"200\"} 3\n"
        clean_envelope = json.dumps({"status": 200, "bodyBase64": base64.b64encode(body).decode("ascii"), "latencySeconds": 0.02}).encode()
        with mock.patch.dict(os.environ, {"TEST_TOKEN": "SYNTHETIC_BEARER_CANARY", "HTTPS_PROXY": "https://proxy.invalid",
                                          "SSL_CERT_FILE": "C:/synthetic/ca.pem", "AWS_PROFILE": "synthetic-profile"}, clear=True), \
             mock.patch.object(OPS.subprocess, "run", return_value=__import__("subprocess").CompletedProcess([], 0, clean_envelope, b"")) as run:
            result = adapter.http_metrics(host="worker.scholarchain.internal", port=8080, task_ip="10.20.30.40",
                expected_ips=["10.20.30.40"], token_env="TEST_TOKEN", max_bytes=4096, timeout_seconds=3,
                deadline=20.0, ca_file=str(ca_file), ca_sha256=ca_sha)
        payload = json.loads(run.call_args.kwargs["input"])
        self.assertEqual(result["body"], body)
        self.assertEqual(payload["caPemBase64"], base64.b64encode(ca_bytes).decode("ascii"))
        self.assertEqual(payload["caSha256"], ca_sha)
        self.assertNotIn(str(ca_file).encode(), run.call_args.kwargs["input"])
        self.assertNotIn(b"SYNTHETIC_BEARER_CANARY", run.call_args.kwargs["input"])
        self.assertEqual(set(run.call_args.kwargs["env"]) - {"PATH", "SYSTEMROOT", "WINDIR", "TEMP", "TMP", "SCHOLARCHAIN_METRICS_BEARER"}, set())

        reflected = json.dumps({"status": 200, "bodyBase64": base64.b64encode(b"SYNTHETIC_BEARER_CANARY").decode("ascii"),
            "latencySeconds": 0.02}).encode()
        with mock.patch.dict(os.environ, {"TEST_TOKEN": "SYNTHETIC_BEARER_CANARY"}, clear=True), \
             mock.patch.object(OPS.subprocess, "run", return_value=__import__("subprocess").CompletedProcess([], 0, reflected, b"")):
            with self.assertRaisesRegex(OPS.GateError, "service_metrics_credential_reflected"):
                adapter.http_metrics(host="worker.scholarchain.internal", port=8080, task_ip="10.20.30.40",
                    expected_ips=["10.20.30.40"], token_env="TEST_TOKEN", max_bytes=4096, timeout_seconds=3,
                    deadline=20.0, ca_file=str(ca_file), ca_sha256=ca_sha)

    def test_fake_wrong_account_fails_identity_before_collection(self):
        output = self.root / "wrong-account"
        self.req["evidence"]["directory"] = str(output)
        self.approval, self.approval_sha = signed_approval(self.req)
        self.write_docs()

        class WrongIdentity(FakeAdapter):
            def aws(self, service, operation, parameters):
                self.calls.append((service, operation, parameters))
                return {"Account": "000000000000", "Arn": "arn:aws:sts::000000000000:assumed-role/wrong/session"}

        session = OPS.open_session(self.req_path, self.approval_path, self.approval_sha,
            output, adapter_factory=WrongIdentity, source_reader=self.source_reader,
            clock=lambda: 10.0, wall_clock=lambda: NOW)
        with self.assertRaisesRegex(OPS.GateError, "caller_identity_mismatch|aws_response_resource_identity_mismatch"):
            session.verify_identity()
        self.assertEqual(session.adapter.calls, [("sts", "GetCallerIdentity", {})])

    def test_recipe_call_cap_stops_collection_after_first_effect(self):
        self.req["recipes"] = [self.req["recipes"][0], self.req["recipes"][1], self.req["recipes"][1]]
        self.req["bounds"]["maxCalls"] = 2
        self.approval, self.approval_sha = signed_approval(self.req)
        self.write_docs()
        session = self.open()
        with self.assertRaises(OPS.GateError):
            session.collect()
        self.assertEqual(session.calls, 2)
        self.assertEqual(len(session.adapter.calls), 2)

    def test_smoke_refuses_before_adapter_without_full_release_bindings(self):
        self.req["actions"].append("smoke")
        self.approval, self.approval_sha = signed_approval(self.req)
        self.write_docs()
        with self.assertRaises(OPS.GateError):
            self.open()
        self.assertEqual(self.factory_calls, [])
        self.assertFalse((self.root / "out").exists())

    def test_invalid_approval_decision_and_cost_headroom_fail_closed(self):
        for mutate in (lambda a: a.update(decision="DENY"),
                       lambda a: a.update(maximumRunCents=101)):
            self.approval, _ = signed_approval(self.req)
            mutate(self.approval)
            raw = json.dumps(self.approval, sort_keys=True, separators=(",", ":"))
            self.approval_path.write_text(raw, encoding="utf-8")
            digest = hashlib.sha256(raw.encode()).hexdigest()
            with self.subTest(mutate=mutate), self.assertRaises(OPS.GateError):
                self.open(expected=digest)
        self.assertEqual(self.factory_calls, [])

    def test_recipe_cannot_escape_approved_action_or_resource_binding(self):
        mutations = (
            lambda r: r["recipes"][0].update(operation="DeleteBucket"),
            lambda r: r["recipes"][0]["parameters"].update(services=["unapproved-service"]),
        )
        for mutate in mutations:
            self.req = request()
            self.req["evidence"]["directory"] = str(self.root / "out")
            mutate(self.req)
            self.approval, self.approval_sha = signed_approval(self.req)
            self.write_docs()
            with self.subTest(mutate=mutate), self.assertRaises(OPS.GateError):
                self.open()
            self.assertEqual(self.factory_calls, [])
            self.assertFalse((self.root / "out").exists())

    def _broad_mutation_request(self, *, export=False):
        # Any request approving workload launch actions must carry the same
        # seven-role release bindings required by the production gate.
        helper_spec = importlib.util.spec_from_file_location("phase14_fixture_builders_for_cli", ROOT / "scripts/phase14/test_operations.py")
        helpers = importlib.util.module_from_spec(helper_spec)
        helper_spec.loader.exec_module(helpers)
        helpers.add_full_release_bindings(self.req)
        # Pair the builder's seven-role resources with its synthetic account.
        self.req["identity"]["account"] = "001531385091"
        self.req["identity"]["roleArn"] = "arn:aws:iam::001531385091:role/test"
        self.req["deployment"]["images"] = {role: image.replace("123456789012", "001531385091")
            for role, image in self.req["deployment"]["images"].items()}
        queue = "https://sqs.us-east-2.amazonaws.com/001531385091/test.fifo"
        cluster = "j-ABCDEFGH"
        state_machine = "arn:aws:states:us-east-2:001531385091:stateMachine:approved-test"
        self.req["deployment"]["resources"].update({"queue": queue, "cluster": cluster, "stateMachine": state_machine, "alarm": "alarm-test"})
        self.req["actions"] = ["verify_identity", "collect_deployment", "collect_alarms", "launch_emr", "start_state_machine", "enqueue_fifo"]
        self.req["bounds"]["maxCalls"] = 100
        self.req["bounds"]["maxBytes"] = 20_000_000
        if export:
            self.req["actions"].append("export")
            self.req["evidence"]["requiredArtifacts"] = ["collection.json", "cost-inputs.json", "interruption.json"]
        self.req["recipes"] = [self.req["recipes"][0],
            *[r for r in self.req["recipes"] if r.get("action") == "collect_deployment"],
            {"action": "collect_alarms", "service": "cloudwatch", "operation": "DescribeAlarms", "parameters": {"names": ["alarm-test"]}, "maxCalls": 1, "maxPages": 1, "allowPageToken": False},
            {"action": "launch_emr", "service": "emr", "operation": "AddJobFlowSteps", "parameters": {"clusterId": cluster, "steps": []}, "maxCalls": 1, "maxPages": 1, "allowPageToken": False},
            {"action": "start_state_machine", "service": "states", "operation": "StartExecution", "parameters": {"stateMachineArn": state_machine, "name": "synthetic-run", "input": "{}"}, "maxCalls": 1, "maxPages": 1, "allowPageToken": False},
            {"action": "enqueue_fifo", "service": "sqs", "operation": "SendMessage", "parameters": {"queueUrl": queue, "messageBody": json.dumps({"runId": "test-run-01"}), "messageGroupId": "test-run-01", "messageDeduplicationId": "test-run-01:item-1"}, "maxCalls": 1, "maxPages": 1, "allowPageToken": False}]
        self.approval, self.approval_sha = signed_approval(self.req)
        self.write_docs()

    def test_broad_approval_does_not_turn_collect_into_a_mutation_runner(self):
        self._broad_mutation_request()
        helper_spec = importlib.util.spec_from_file_location("phase14_fixture_builders_for_cli", ROOT / "scripts/phase14/test_operations.py")
        helpers = importlib.util.module_from_spec(helper_spec); helper_spec.loader.exec_module(helpers)

        class TrackedReleaseAdapter(helpers.FakeReleaseAdapter):
            def __init__(self, *args): super().__init__(*args); self.calls = []
            def aws(self, service, operation, parameters):
                self.calls.append((service, operation, parameters))
                return super().aws(service, operation, parameters)

        session = OPS.open_session(self.req_path, self.approval_path, self.approval_sha, self.root / "out",
            adapter_factory=TrackedReleaseAdapter, source_reader=self.source_reader,
            clock=lambda: 10.0, wall_clock=lambda: NOW)
        try:
            session.collect()
        except OPS.GateError:
            pass  # an incomplete read is acceptable here; no approved mutator may run
        operations = [call[1] for call in session.adapter.calls]
        self.assertIn("DescribeAlarms", operations)
        self.assertFalse(set(operations) & {"AddJobFlowSteps", "StartExecution", "SendMessage"})

    def test_export_cli_does_not_run_approved_mutators_while_collecting_artifacts(self):
        self._broad_mutation_request(export=True)
        real_open = OPS.open_session
        calls = []
        helper_spec = importlib.util.spec_from_file_location("phase14_fixture_builders_for_cli", ROOT / "scripts/phase14/test_operations.py")
        helpers = importlib.util.module_from_spec(helper_spec); helper_spec.loader.exec_module(helpers)

        class TrackedReleaseAdapter(helpers.FakeReleaseAdapter):
            def __init__(self, *args): super().__init__(*args); self.calls = []
            def aws(self, service, operation, parameters):
                self.calls.append((service, operation, parameters))
                return super().aws(service, operation, parameters)

        def injected_open(*args, **kwargs):
            kwargs.update(adapter_factory=TrackedReleaseAdapter, source_reader=self.source_reader,
                          clock=lambda: 10.0, wall_clock=lambda: NOW)
            session = real_open(*args, **kwargs)
            calls.append(session.adapter)
            return session

        argv = ["export", "--mode", "live", "--request", str(self.req_path),
                "--approval", str(self.approval_path), "--approval-sha256", self.approval_sha,
                "--output", str(self.root / "out")]
        with mock.patch.object(OPS, "open_session", side_effect=injected_open), redirect_stdout(StringIO()):
            OPS.main(argv)
        self.assertEqual(len(calls), 1)
        operations = [call[1] for call in calls[0].calls]
        self.assertIn("DescribeAlarms", operations)
        self.assertFalse(set(operations) & {"AddJobFlowSteps", "StartExecution", "SendMessage"})

    def test_http_paths_do_not_authorize_query_without_http_workload_action(self):
        self.req["actions"] = ["verify_identity", "collect_alarms"]
        self.approval, self.approval_sha = signed_approval(self.req)
        self.write_docs()
        session = self.open()
        with self.assertRaises(OPS.GateError):
            session.http("POST", "/v1/query", {"question": "synthetic"}, idempotency_key="test-run-01:query-1")
        self.assertEqual(session.adapter.http_calls, [])
        self.assertEqual(session.adapter.calls, [])

    def test_export_readback_mismatch_fails_and_rollback_stays_blocked(self):
        self.req["actions"] = ["verify_identity", "collect_alarms", "export", "rollback"]
        self.req["evidence"]["requiredArtifacts"] = ["telemetry.json", "cost-inputs.json", "interruption.json"]
        self.req["rollback"] = {"previousRevision": None, "compatibilitySha256": None,
                                 "allowedResources": []}
        self.approval, self.approval_sha = signed_approval(self.req)
        self.write_docs()
        session = self.open()
        original_read = Path.read_bytes
        artifact = session.output / "export" / "telemetry.json"

        def altered_read(path):
            if path == artifact:
                return b"tampered-after-write"
            return original_read(path)

        with mock.patch.object(Path, "read_bytes", altered_read):
            with self.assertRaisesRegex(OPS.GateError, "export_readback_mismatch"):
                session.export({"telemetry.json": {"status": "synthetic"}})
        self.assertTrue(session.closed)
        self.assertEqual(session.rollback()["status"], "ROLLBACK_UNAVAILABLE")
        self.assertEqual(session.adapter.calls, [])

    def test_export_missing_required_artifact_blocks_rollback_without_deleting_output(self):
        self.req["actions"] = ["verify_identity", "collect_alarms", "export", "rollback"]
        self.req["evidence"]["requiredArtifacts"] = ["telemetry.json", "cost-inputs.json", "interruption.json"]
        self.req["rollback"] = {"previousRevision": None, "compatibilitySha256": None,
                                 "allowedResources": []}
        self.approval, self.approval_sha = signed_approval(self.req)
        self.write_docs()
        session = self.open()
        with self.assertRaisesRegex(OPS.GateError, "required_export_artifacts_missing"):
            session.export({})
        self.assertTrue(session.closed)
        self.assertTrue((session.output / "interruption.json").is_file())
        self.assertFalse((session.output / "export").exists())
        rollback = session.rollback()
        self.assertEqual(rollback["status"], "ROLLBACK_UNAVAILABLE")
        self.assertEqual(session.adapter.calls, [])


if __name__ == "__main__":
    unittest.main()
