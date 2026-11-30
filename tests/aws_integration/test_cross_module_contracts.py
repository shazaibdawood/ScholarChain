"""Offline adversarial contracts for AWS integration adapters and runtime wiring."""
import hashlib
import importlib.util
import json
import os
from pathlib import Path
import sys
import tempfile
import unittest
from unittest import mock

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "experiments/aws-completion"))
sys.path.insert(0, str(ROOT / "load-tests/aws-completion"))
import collectors
import driver

SPEC = importlib.util.spec_from_file_location("integration_repair", ROOT / "scripts/phase12/integration-repair.py")
repair = importlib.util.module_from_spec(SPEC)
sys.modules[SPEC.name] = repair
SPEC.loader.exec_module(repair)


def valid_plan(root, **changes):
    p = {"run_id":"offline-run", "scenario_id":"scenario1", "mode":"fused",
         "base_url":"https://service.invalid", "api_contract":{"path":"/v1/query", "schema":{}},
         "request_body":{"question":"fixture", "constraints":{},
             "analysis":{"rankingMetric":"MAXIMUM_TEAM_SIZE","includeTeamSize":True,"includeBridgeMetrics":False,"includeCommunities":False,"includePaths":False},
             "retrieval":{"graphLimit":5,"vectorLimit":1,"maxPathDepth":1},
             "output":{"includeEvidence":True,"includeScores":False,"includeUncertainty":True}},
         "requests":2,"concurrency":1,"concurrency_levels":[1,2,4,8],
         "deadline_seconds":2,"response_limit_bytes":256,"evidence_dir":str(root),"trusted_root":str(root),
         "source_sha256":"b"*64,"input_sha256":""}
    p.update(changes)
    p["input_sha256"] = driver.sha(driver._canonical_input(p))
    return p


class AwsIntegrationContracts(unittest.TestCase):
    def test_cloudwatch_duplicate_query_ids_and_bad_timestamps_rejected(self):
        q = {"Id":"m1", "MetricStat":{"Metric":{"Dimensions":[{"Name":"Service","Value":"svc"}]}}}
        binding = {"resource_id":"svc", "queries":[q,q]}
        doc = {"MetricDataResults":[{"Id":"m1","StatusCode":"Complete","Values":[1],"Timestamps":["2026-01-01T00:00:00Z"]}]}
        raw = json.dumps(doc).encode()
        with self.assertRaises(ValueError):
            collectors.normalize_cloudwatch(doc, request_binding=binding, expected_metric_ids=["m1"], resource_id="svc", source_bytes=raw, run_id="r")
        observed = collectors.normalize_cloudwatch(doc, request_binding={"resource_id":"svc","queries":[q]}, expected_metric_ids=["m1"], resource_id="svc", source_bytes=raw, run_id="r")
        self.assertEqual(observed["metrics"]["m1"]["status"], "OBSERVED")
        self.assertEqual(observed["metrics"]["m1"]["timestamps"], ["2026-01-01T00:00:00Z"])
        malformed = {"MetricDataResults":[{"Id":"m1","StatusCode":"Complete","Values":[1],"Timestamps":["not-a-time"]}]}
        with self.assertRaises(ValueError):
            collectors.normalize_cloudwatch(malformed, request_binding={"resource_id":"svc","queries":[q]}, expected_metric_ids=["m1"], resource_id="svc", source_bytes=json.dumps(malformed).encode(), run_id="r")

    def test_missing_cloudwatch_metric_is_explicitly_unobserved(self):
        q = {"Id":"m1", "MetricStat":{"Metric":{"Dimensions":[{"Name":"Service","Value":"svc"}]}}}
        raw = json.dumps({"MetricDataResults":[]}).encode()
        result = collectors.normalize_cloudwatch(json.loads(raw), request_binding={"resource_id":"svc","queries":[q]}, expected_metric_ids=["m1"], resource_id="svc", source_bytes=raw, run_id="r")
        self.assertEqual(result["metrics"]["m1"], {"status":"UNOBSERVED","values":None,"timestamps":None})

    def test_offline_archive_hash_immutability_and_symlink_refusal(self):
        with tempfile.TemporaryDirectory() as td:
            root = Path(td); source = root / "native.json"
            raw = b'{"services":[{"clusterArn":"c","serviceArn":"s","desiredCount":1,"runningCount":1,"pendingCount":0}]}'
            source.write_bytes(raw)
            receipt = collectors.collect_from_files([source], service="ecs", resource_id="s", run_id="r", archive_dir=root / "archive")
            self.assertEqual(receipt["records"][0]["source_sha256"], hashlib.sha256(raw).hexdigest())
            archived = root / "archive" / receipt["sources"][0]["archive_file"]
            self.assertEqual(archived.read_bytes(), raw)
            self.assertEqual(hashlib.sha256(archived.read_bytes()).hexdigest(), receipt["sources"][0]["sha256"])
            receipt_file = root / "archive" / "receipt.json"
            original_receipt = receipt_file.read_bytes()
            with self.assertRaises(FileExistsError): collectors.write_immutable(receipt_file, b"altered")
            self.assertEqual(receipt_file.read_bytes(), original_receipt)
            link = root / "link.json"
            try: link.symlink_to(source)
            except (OSError, NotImplementedError): self.skipTest("symlink creation unavailable on this host")
            with self.assertRaises(ValueError): collectors.collect_from_files([link], service="ecs", resource_id="s", run_id="r", archive_dir=root / "other")

    def test_sqs_fifo_url_and_arn_must_bind_exact_name(self):
        with self.assertRaisesRegex(ValueError, "bind requested queue name"):
            collectors.command_recipe("sqs", region="us-east-2",
                queue_url="https://sqs.us-east-2.amazonaws.com/123456789012/orders.fifo",
                queue_arn="arn:aws:sqs:us-east-2:123456789012:other.fifo")

    def test_ecs_response_must_bind_the_requested_cluster(self):
        cluster = "arn:aws:ecs:us-east-2:123456789012:cluster/right"
        service = "arn:aws:ecs:us-east-2:123456789012:service/right/api"
        recipe = collectors.command_recipe("ecs", region="us-east-2", cluster_arn=cluster, service_arn=service)
        raw = json.dumps({"services":[{"clusterArn":"arn:aws:ecs:us-east-2:123456789012:cluster/wrong",
            "serviceArn":service,"desiredCount":1,"runningCount":1,"pendingCount":0}]}).encode()
        class Executor:
            calls = 0
            def execute(self, *args, **kwargs): self.calls += 1; return raw
        executor = Executor()
        with tempfile.TemporaryDirectory() as td:
            receipt = collectors.collect_native([recipe], executor=executor, run_id="r", archive_dir=td)
            self.assertEqual(receipt["failure"]["classification"], "RESPONSE_VALIDATION_FAILURE")
            self.assertEqual(receipt["call_count"], 1)
            self.assertEqual(executor.calls, 1)

    def test_pagination_marker_is_unobserved_and_stops_later_calls(self):
        recipe = collectors.command_recipe("emr-fleets", region="us-east-2", cluster_id="j-ABCDEFGH", fleet_id="if-123")
        class Executor:
            calls = 0
            def execute(self, *args, **kwargs): self.calls += 1; return b'{"InstanceFleets":[],"Marker":"next"}'
        executor = Executor()
        with tempfile.TemporaryDirectory() as td:
            receipt = collectors.collect_native([recipe, recipe], executor=executor, run_id="r", archive_dir=td)
            self.assertEqual(receipt["failure"]["classification"], "INCOMPLETE_INVENTORY_UNOBSERVED")
            self.assertEqual(receipt["failure"]["external_outcome"], "UNCERTAIN")
            self.assertEqual(receipt["call_count"], 1)
            self.assertEqual(executor.calls, 1)

    def test_native_failure_receipts_are_immutable_accounted_and_stop_calls(self):
        recipe = collectors.command_recipe("emr-fleets", region="us-east-2", cluster_id="j-ABCDEFGH", fleet_id="if-123")
        failures = (
            (collectors.ExecutionFailure("OVERSIZE", b"partial oversized output"), "OVERSIZE", "partial_source"),
            (collectors.ExecutionFailure("DEADLINE", b"partial before timeout"), "DEADLINE", "partial_source"),
            (RuntimeError("synthetic executor failure"), "EXECUTOR_FAILURE", None),
        )
        for error, classification, partial_key in failures:
            with self.subTest(classification=classification), tempfile.TemporaryDirectory() as td:
                class Executor:
                    calls = 0
                    def execute(self, *args, **kwargs): self.calls += 1; raise error
                executor = Executor()
                receipt = collectors.collect_native([recipe, recipe], executor=executor, run_id="r", archive_dir=td)
                self.assertEqual(receipt["failure"]["classification"], classification)
                self.assertEqual(receipt["failure"]["call_count"], 1)
                self.assertEqual(receipt["call_count"], 1)
                self.assertEqual(executor.calls, 1)
                if partial_key:
                    name = receipt["failure"][partial_key]
                    source = Path(td) / name
                    self.assertTrue(source.is_file())
                    self.assertEqual(hashlib.sha256(source.read_bytes()).hexdigest(), receipt["failure"]["partial_sha256"])
                path = Path(td) / "receipt.json"
                saved = path.read_bytes()
                self.assertEqual(json.loads(saved), receipt)
                with self.assertRaises(FileExistsError): collectors.write_immutable(path, b"replacement")
                self.assertEqual(path.read_bytes(), saved)

    def test_driver_accounting_redaction_and_immutable_safe_archive(self):
        if os.name != "posix": self.skipTest("driver requires POSIX fork containment")
        with tempfile.TemporaryDirectory() as td:
            def fake(url, body, token, timeout, headers):
                self.assertEqual(url, "https://service.invalid/v1/query")
                return 200, json.dumps({"queryId":"query:label:"+"a"*64,
                    "jobId":"job-550e8400-e29b-41d4-a716-446655440000",
                    "requestId":token,"private":"never store response text"}).encode()
            p = valid_plan(td, requests=1)
            result = driver.run(p, transport=driver.FakeTransport(fake), token="synthetic-secret")
            self.assertEqual(result["requests_recorded"], 1)
            self.assertEqual([r["index"] for r in result["results"]], [0])
            self.assertNotIn("synthetic-secret", json.dumps(result))
            self.assertNotIn("never store response text", json.dumps(result))
            self.assertEqual(result["results"][0]["response_identity"]["queryId"], "query:label:"+"a"*64)
            self.assertEqual(result["results"][0]["response_identity"]["jobId"], "job-550e8400-e29b-41d4-a716-446655440000")
            self.assertNotIn("requestId", result["results"][0]["response_identity"])
            folder = Path(td) / p["run_id"]
            archived = json.loads((folder / "request-00000.json").read_text(encoding="utf-8"))
            final = folder / "final-result.json"
            self.assertEqual(json.loads(final.read_text(encoding="utf-8")), result)
            self.assertNotIn("synthetic-secret", final.read_text(encoding="utf-8"))
            self.assertNotIn("private", json.dumps(archived))
            with self.assertRaises(FileExistsError): driver.run(p, transport=driver.FakeTransport(fake), token="x")

    def test_driver_validates_frozen_levels_and_exact_query_ids_before_transport(self):
        class Trap:
            def perform(self, *args): raise AssertionError("transport called for invalid input")
        with tempfile.TemporaryDirectory() as td:
            base = valid_plan(td, requests=8, concurrency=4)
            for key, value in (("concurrency_levels",[1,2,2,4]), ("concurrency_levels",[1,2,4]), ("concurrency",3)):
                bad = valid_plan(td, requests=8, concurrency=4); bad[key] = value
                bad["input_sha256"] = driver.sha(driver._canonical_input(bad))
                with self.subTest(key=key,value=value), self.assertRaises(ValueError): driver.run(bad, transport=driver.FakeTransport(Trap()), token="x")
            self.assertEqual(base["concurrency_levels"], [1,2,4,8])
            overcommitted = valid_plan(td, requests=4, concurrency=8)
            with self.assertRaises(ValueError): driver.run(overcommitted, transport=driver.FakeTransport(Trap()), token="x")
            from contained import _safe_projection
            good = "query:label:"+"a"*64
            good_job = "job-550e8400-e29b-41d4-a716-446655440000"
            self.assertEqual(_safe_projection(json.dumps({"queryId":good}).encode(), "secret"), {"queryId":good})
            self.assertEqual(_safe_projection(json.dumps({"jobId":good_job}).encode(), "secret"), {"jobId":good_job})
            for bad_id in ("q1", "query:label:short", "query:label:"+"a"*63,
                           "query:label:"+"A"*64, "query:label:"+"a"*64+"secret"):
                self.assertNotIn("queryId", _safe_projection(json.dumps({"queryId":bad_id}).encode(), "secret"))
            for bad_job in ("550e8400-e29b-41d4-a716-446655440000",
                            "job-550e8400-e29b-11d4-a716-446655440000",
                            "job-550E8400-e29b-41d4-a716-446655440000"):
                self.assertNotIn("jobId", _safe_projection(json.dumps({"jobId":bad_job}).encode(), "secret"))
            self.assertNotIn("jobId", _safe_projection(json.dumps({"jobId":"job-"+"secret"+"0e8400-e29b-41d4-a716-446655440000"}).encode(), "secret"))

    def test_smoke_rejects_caller_constructed_bindings_before_fake_transport(self):
        calls = []
        def fake(*args, **kwargs): calls.append(args); raise AssertionError("unverified smoke transport invoked")
        with self.assertRaises(repair.SmokeFailure):
            repair.run_query_smoke(bindings={"origin":"https://service.invalid"}, token="synthetic-token",
                query="offline query", trace_id="trace-1", transport=fake)
        self.assertEqual(calls, [])

    def test_all_operational_entrypoints_refuse_activation(self):
        for fn, argv in ((collectors.operational_main,["--activate"]), (driver.operational_main,["--activate"])):
            with self.subTest(entrypoint=fn.__module__), self.assertRaises((collectors.Refused,driver.Refused)): fn(argv)
        with mock.patch.object(sys, "argv", ["integration-repair", "smoke"]):
            with self.assertRaises(SystemExit): repair.main()

    def test_rollback_admission_rejects_boolean_counters_and_unknown_work(self):
        args = dict(current_sha="a"*40, previous_sha="b"*40, current_fingerprint="c"*64,
                    previous_fingerprint="d"*64, admission_stopped=True, in_flight=0, uncertain=0, compatibility="COMPATIBLE")
        for key,value in (("in_flight",False),("uncertain",True),("in_flight",1),("uncertain",1),("compatibility",None)):
            bad = dict(args); bad[key] = value
            with self.subTest(key=key,value=value), self.assertRaises(repair.SmokeFailure): repair.verify_drain_admission(**bad)

    def test_task_tmp_mount_and_readonly_root_contract_are_paired(self):
        runtime = (ROOT / "infra/terraform/phase12-local-20261118/runtime.tf").read_text(encoding="utf-8")
        variables = (ROOT / "infra/terraform/phase12-local-20261118/variables.tf").read_text(encoding="utf-8")
        dockerfile = (ROOT / "Dockerfile").read_text(encoding="utf-8")
        import re
        self.assertRegex(runtime, r'containerPath\s*=\s*"/tmp"')
        self.assertRegex(runtime, r'readonlyRootFilesystem\s*=\s*true')
        self.assertRegex(runtime, r'user\s*=\s*"10001"')
        self.assertRegex(dockerfile, r'VOLUME\s*\[\s*"/tmp"\s*\]')
        self.assertRegex(dockerfile, r'chown\s+10001:10001\s+/tmp')
        for name in ("enable_emr", "enable_neptune", "enable_runtime_services"):
            declaration = re.search(rf'variable\s+"{name}"\s*\{{(.*?)\n\}}', variables, re.S)
            self.assertIsNotNone(declaration, name)
            self.assertRegex(declaration.group(1), r'default\s*=\s*false\b', name)


if __name__ == "__main__": unittest.main()
