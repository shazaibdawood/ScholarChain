"""Focused tests for live runner logic; all transport boundaries are in-memory fakes."""
from __future__ import annotations

import importlib.util
import inspect
import base64
import copy
import hashlib
import json
import math
import subprocess
import sys
import shlex
from pathlib import Path
import tempfile
import threading
import unittest
from datetime import datetime, timezone, timedelta
from types import SimpleNamespace
from contextlib import redirect_stdout
from io import StringIO
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[3]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))
from experiments.phase15.phase15 import reduce_raw
from experiments.phase15.plot import render as render_phase15_plot
SOURCE = ROOT / "experiments/phase15/live_runner.py"
SPEC = importlib.util.spec_from_file_location("phase15_live_runner_focus", SOURCE)
LIVE = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(LIVE)
from scripts.phase14 import operations as HOST_OPS


def _synthetic_custom_spark_args(files, event_uri, bundle_uri, config_local, binding_local, runtime_env_sha):
    launcher = ('set -eu; unset SPARK_HOME SPARK_CONF_DIR SPARK_DIST_CLASSPATH SPARK_CLASSPATH HADOOP_CLASSPATH CLASSPATH JAVA_TOOL_OPTIONS JDK_JAVA_OPTIONS; '
        'test "$(sha256sum /opt/scholarchain-phase6/runtime-env.sh | cut -c1-64)" = "$1"; shift; '
        '. /opt/scholarchain-phase6/runtime-env.sh; '
        'test "$PHASE6_YARN_ARCHIVE_URI" = ' + shlex.quote("hdfs:///fixture/spark-yarn.zip") + '; '
        'test "$JAVA_HOME" = /opt/scholarchain-phase6/runtime/jdk; '
        'export SPARK_HOME=/opt/scholarchain-phase6/runtime/spark; '
        'export PATH=/opt/scholarchain-phase6/runtime/jdk/bin:/opt/scholarchain-phase6/runtime/spark/bin:/usr/bin:/bin; '
        'exec "$SPARK_HOME/bin/spark-submit" --master yarn --deploy-mode cluster '
        '--conf "spark.yarn.populateHadoopClasspath=false" '
        '--conf "spark.yarn.archive=$PHASE6_YARN_ARCHIVE_URI" '
        '--conf "spark.yarn.am.extraJavaOptions=$PHASE6_JAVA_MODULE_OPTIONS" '
        '--conf "spark.driver.extraJavaOptions=$PHASE6_JAVA_MODULE_OPTIONS" '
        '--conf "spark.executor.extraJavaOptions=$PHASE6_JAVA_MODULE_OPTIONS" '
        '--conf "spark.yarn.appMasterEnv.JAVA_HOME=$JAVA_HOME" '
        '--conf "spark.executorEnv.JAVA_HOME=$JAVA_HOME" '
        '--conf "spark.yarn.appMasterEnv.PATH=$PATH" '
        '--conf "spark.executorEnv.PATH=$PATH" "$@"')
    return ["env", "-i", "PATH=/usr/bin:/bin", "HOME=/home/hadoop", "LANG=C", "bash", "--noprofile", "--norc", "-c", launcher,
        "scholarchain-phase6-runtime", runtime_env_sha, "--files", files,
        "--conf", "spark.eventLog.enabled=true", "--conf", "spark.eventLog.dir=" + event_uri,
        "--conf", "spark.eventLog.compress=false", "--conf", "spark.eventLog.rolling.enabled=false",
        "--class", "edu.uic.scholarchain.spark.Phase6Main", bundle_uri,
        "--config", config_local, "--execution-binding", binding_local]


def _bind_synthetic_runtime_preflight(resources):
    resources.update({
        "sparkRuntimeManifestUri": "s3://synthetic-runtime/manifest.json", "sparkRuntimeManifestVersionId": "fixture-manifest-v1", "sparkRuntimeManifestSha256": "1" * 64,
        "sparkRuntimeEnvSha256": "9" * 64, "sparkRuntimeArchiveUri": "s3://synthetic-runtime/custom-spark.tgz", "sparkRuntimeArchiveVersionId": "fixture-spark-v1", "sparkRuntimeArchiveSha256": "2" * 64,
        "sparkJdkArchiveUri": "s3://synthetic-runtime/jdk.tgz", "sparkJdkArchiveVersionId": "fixture-jdk-v1", "sparkJdkArchiveSha256": "3" * 64,
        "sparkYarnArchiveUri": "s3://synthetic-runtime/spark-yarn.zip", "sparkYarnArchiveVersionId": "fixture-yarn-v1", "sparkYarnArchiveSha256": "4" * 64,
        "sparkYarnArchiveHdfsUri": "hdfs:///fixture/spark-yarn.zip", "sparkJavaRelease": "17.0.20.1+1", "sparkVersion": "3.5.7", "sparkScalaBinaryVersion": "2.13",
        "sparkApplicationArtifactSha256": resources["sparkBundleSha256"]})
    proof = {"schema":"scholarchain.phase14-runtime-preflight.v1","status":"LOCAL_DRIVER_PREFLIGHT","verified":False,"observationScope":"operator-driver-only","clusterIdentityObservation":"NOT_OBSERVED","requestedClusterId":resources["emrClusterId"],"applicationObserved":False,"amObserved":False,"executorObserved":False,"jobSubmitted":False,
        "runtimeManifestUri":resources["sparkRuntimeManifestUri"],"runtimeManifestVersionId":resources["sparkRuntimeManifestVersionId"],
        "runtimeManifestSha256":resources["sparkRuntimeManifestSha256"],"runtimeEnvSha256":resources["sparkRuntimeEnvSha256"],
        "sparkArchiveUri":resources["sparkRuntimeArchiveUri"],"sparkArchiveVersionId":resources["sparkRuntimeArchiveVersionId"],"sparkArchiveSha256":resources["sparkRuntimeArchiveSha256"],
        "jdkArchiveUri":resources["sparkJdkArchiveUri"],"jdkArchiveVersionId":resources["sparkJdkArchiveVersionId"],"jdkArchiveSha256":resources["sparkJdkArchiveSha256"],
        "yarnArchiveUri":resources["sparkYarnArchiveUri"],"yarnArchiveVersionId":resources["sparkYarnArchiveVersionId"],"yarnArchiveSha256":resources["sparkYarnArchiveSha256"],
        "yarnArchiveHdfsUri":resources["sparkYarnArchiveHdfsUri"],"javaRelease":resources["sparkJavaRelease"],"sparkVersion":resources["sparkVersion"],
        "scalaBinaryVersion":resources["sparkScalaBinaryVersion"],"applicationJarSha256":resources["sparkApplicationArtifactSha256"],"driverClasspathInventorySha256":"6"*64,"sparkJarCount":159}
    raw=json.dumps(proof,sort_keys=True,separators=(",",":")); resources["sparkRuntimePreflightJson"]=raw; resources["sparkRuntimePreflightSha256"]=hashlib.sha256(raw.encode()).hexdigest()


class _Session:
    def __init__(self):
        self.clock = __import__("time").monotonic
        self.budget = type("Budget", (), {"deadline": self.clock() + 120})()
        self.request = {"runId": "run-test", "bounds": {"maxCalls": 20, "maxRows": 20, "maxBytes": 100000,
                         "maxDurationSeconds": 120, "maxPolls": 4}, "http": {"paths": ["/v1/query"]}}
        self.output = Path(".")
        self.calls = 0
        self.responses = [
            {"status": 202, "body": {"mode": "asynchronous", "status": "QUEUED",
              "jobId": "job-123e4567-e89b-12d3-a456-426614174000",
              "queryId": "query:test:" + "a" * 64}},
            {"status": 200, "body": {"jobId": "job-123e4567-e89b-12d3-a456-426614174000",
              "queryId": "query:test:" + "a" * 64, "state": "SUCCEEDED"}},
            {"status": 200, "body": {"queryId": "query:test:" + "a" * 64, "items": [],
              "retrievalMode": "fused", "actualRetrievalStages": [
                {"stage": name, "status": "Succeeded", "detailCode": None} for name in sorted(LIVE._RETRIEVAL_STAGES)]}},
            {"status": 200, "body": {"queryId": "query:test:" + "a" * 64, "evidence": []}},
        ]
        self.http_calls = []

    def http(self, method, path, payload=None, *, idempotency_key=None):
        self.calls += 1
        self.http_calls.append((method, path, payload, idempotency_key))
        return self.responses.pop(0)


class LiveRunnerFocusedTests(unittest.TestCase):
    def _captured_phase6_derivation_fixture(self):
        fixture_dir = ROOT / "validation" / "producer-receipt-v10-node-v09"
        receipt_raw = (fixture_dir / "phase6-derived-inputs.raw.json").read_text(encoding="utf-8")
        receipt = json.loads(receipt_raw)
        upload_index = json.loads((fixture_dir / "uploads-index.json").read_text(encoding="utf-8"))
        suffix = "/input/phase6-derivation.json"
        object_ref = next(item for item in upload_index["entries"] if item["key"].endswith(suffix))
        uploaded_bytes = (fixture_dir / "uploads" / Path(object_ref["file"]).name).read_bytes()
        self.assertEqual(uploaded_bytes, receipt_raw.encode("utf-8"))
        self.assertEqual(hashlib.sha256(uploaded_bytes).hexdigest(), object_ref["sha256"])
        with tempfile.TemporaryDirectory() as temporary:
            operations_path = ROOT / "scripts" / "phase14" / "test_operations.py"
            spec = importlib.util.spec_from_file_location("phase14_v09_fixture_context", operations_path)
            operations_tests = importlib.util.module_from_spec(spec)
            spec.loader.exec_module(operations_tests)
            request, _request_path, _approval_path = operations_tests.Phase4StageSubmitOperationsContractTests._valid_host_ab_request(Path(temporary), 1)
        row = request["experiment"]["plan"]["jobRuns"][0]
        actual_binding = json.loads(receipt["actualExecutionBinding"]["rawUtf8"])
        template_config = json.loads(receipt["templateConfig"]["rawUtf8"])
        row.update({"runId": template_config["runId"], "executionId": actual_binding["executionId"],
            "inputManifestSha256": actual_binding["inputManifestSha256"], "outputBucket": object_ref["bucket"],
            "sparkOutputPrefix": object_ref["key"].removesuffix("/input/phase6-derivation.json") + "/output",
            "sparkConfigUri": receipt["templateConfig"]["uri"], "sparkConfigSha256": receipt["templateConfig"]["sha256"],
            "sparkBindingUri": receipt["templateExecutionBinding"]["uri"],
            "sparkBindingSha256": receipt["templateExecutionBinding"]["sha256"]})
        expected_authority = LIVE._expected_phase6_receipt_authority(request, row)
        derived_inputs = {"schema": "scholarchain.phase6-validated-derived-inputs.v1",
            "receiptObject": {key: object_ref[key] for key in ("bucket", "key", "versionId", "sha256", "bytes")},
            "receiptRawUtf8": receipt_raw}
        row["hadoopConfigSha256"] = request["deployment"]["resources"]["hadoopBundleSha256"]
        return request, row, expected_authority, derived_inputs, receipt

    @staticmethod
    def _rehashed_receipt_input(derived_inputs, receipt):
        raw = json.dumps(receipt, sort_keys=True, separators=(",", ":"), ensure_ascii=True)
        result = copy.deepcopy(derived_inputs)
        result["receiptRawUtf8"] = raw
        result["receiptObject"]["bytes"] = len(raw.encode("utf-8"))
        result["receiptObject"]["sha256"] = hashlib.sha256(raw.encode("utf-8")).hexdigest()
        return result

    def _captured_plan_path(self, row, receipt):
        plan = {"schema": "scholarchain.native-batch-plan.v1", "runId": row["runId"],
            "executionId": row["executionId"], "source": {"commit": row["sourceCommit"],
            "candidateSha256": row["candidateSha256"]}, "inputRawManifestSha256": row["inputManifestSha256"],
            "stageConfigSha256": {"hadoop": row["hadoopConfigSha256"], "spark": receipt["templateConfig"]["sha256"]},
            "selectedRecordCount": 1, "kept": {"source": "captured Phase6 template"}}
        capsule = {"schema": "scholarchain.native-config-capsule.v1", "stageConfigSha256": plan["stageConfigSha256"]}
        plan["configGlobalSha256"] = hashlib.sha256(json.dumps(capsule, sort_keys=True).encode("utf-8")).hexdigest()
        temporary = tempfile.TemporaryDirectory()
        path = Path(temporary.name) / "template-plan.json"
        path.write_bytes(json.dumps(plan, sort_keys=True).encode("utf-8"))
        return temporary, path, plan

    def test_validated_derived_inputs_make_separate_native_plan_without_rewriting_template(self):
        request, row, expected_authority, derived_inputs, receipt = self._captured_phase6_derivation_fixture()
        self.assertEqual(expected_authority, receipt["authority"])
        self.assertEqual(set(expected_authority), LIVE._PHASE6_RECEIPT_AUTHORITY_FIELDS)
        self.assertNotEqual(expected_authority["host"], expected_authority["app"])
        self.assertEqual(expected_authority["operation"], request["runId"])
        actual_binding = json.loads(receipt["actualExecutionBinding"]["rawUtf8"])
        self.assertEqual(actual_binding["candidateSha256"], row["candidateSha256"])
        temp, path, template_plan = self._captured_plan_path(row, receipt)
        try:
            original = path.read_bytes()
            actual_plan, actual_bytes, provenance = LIVE._validated_derived_inputs(derived_inputs, row,
                plan_path=str(path), expected_authority=expected_authority)
            self.assertEqual(path.read_bytes(), original)
            self.assertEqual(actual_plan["stageConfigSha256"]["spark"], receipt["actualConfig"]["sha256"])
            self.assertEqual(actual_plan["kept"], template_plan["kept"])
            capsule = {"schema": "scholarchain.native-config-capsule.v1", "stageConfigSha256": actual_plan["stageConfigSha256"]}
            self.assertEqual(actual_plan["configGlobalSha256"], hashlib.sha256(
                json.dumps(capsule, sort_keys=True).encode("utf-8")).hexdigest())
            self.assertEqual(json.loads(actual_bytes), actual_plan)
            self.assertEqual(provenance["templatePlanSha256"], hashlib.sha256(original).hexdigest())
            self.assertEqual(provenance["receiptObject"], derived_inputs["receiptObject"])
        finally:
            temp.cleanup()

    def test_validated_derived_inputs_reject_each_rehashed_authority_mutation_and_cross_row(self):
        request, row, expected_authority, derived_inputs, receipt = self._captured_phase6_derivation_fixture()
        temp, path, _plan = self._captured_plan_path(row, receipt)
        try:
            for key in sorted(LIVE._PHASE6_RECEIPT_AUTHORITY_FIELDS):
                with self.subTest(authority_key=key):
                    changed = copy.deepcopy(receipt)
                    changed["authority"][key] = "forged-" + key
                    with self.assertRaisesRegex(LIVE.LiveContractError, "A_B_phase6_derived_receipt_authority_outer_binding_mismatch"):
                        LIVE._validated_derived_inputs(self._rehashed_receipt_input(derived_inputs, changed), row,
                            plan_path=str(path), expected_authority=expected_authority)
            other_request = copy.deepcopy(request)
            other_row = copy.deepcopy(row)
            other_row["runId"] = "run-cross-row-0001"
            recipe = other_request["recipes"][other_row["sparkSubmitRecipeIndex"]]
            args = recipe["parameters"]["steps"][0]["HadoopJarStep"]["Args"]
            outer = json.loads(args[4]); outer["runId"] = other_row["runId"]
            args[4] = json.dumps(outer, sort_keys=True, separators=(",", ":"), ensure_ascii=True)
            expected_other = LIVE._expected_phase6_receipt_authority(other_request, other_row)
            with self.assertRaisesRegex(LIVE.LiveContractError, "A_B_phase6_derived_receipt_authority_outer_binding_mismatch"):
                LIVE._validated_derived_inputs(derived_inputs, row, plan_path=str(path), expected_authority=expected_other)
        finally:
            temp.cleanup()

    def test_validated_derived_inputs_reject_native_candidate_or_source_mismatch_after_rehash(self):
        _request, row, expected_authority, derived_inputs, receipt = self._captured_phase6_derivation_fixture()
        temp, path, _plan = self._captured_plan_path(row, receipt)
        try:
            for key in ("sourceCommit", "candidateSha256"):
                with self.subTest(native_binding_key=key):
                    changed = copy.deepcopy(receipt)
                    item = changed["actualExecutionBinding"]
                    actual = json.loads(item["rawUtf8"]); actual[key] = "forged-" + key
                    item["rawUtf8"] = json.dumps(actual, sort_keys=True, separators=(",", ":"), ensure_ascii=True)
                    item["bytes"] = len(item["rawUtf8"].encode("utf-8"))
                    item["sha256"] = hashlib.sha256(item["rawUtf8"].encode("utf-8")).hexdigest()
                    with self.assertRaisesRegex(LIVE.LiveContractError, "A_B_phase6_derived_document_diff_not_allowlisted"):
                        LIVE._validated_derived_inputs(self._rehashed_receipt_input(derived_inputs, changed), row,
                            plan_path=str(path), expected_authority=expected_authority)
        finally:
            temp.cleanup()

    def test_validated_derived_inputs_reject_additional_config_drift(self):
        _request, row, expected_authority, derived_inputs, receipt = self._captured_phase6_derivation_fixture()
        temp, path, _plan = self._captured_plan_path(row, receipt)
        try:
            changed = copy.deepcopy(receipt)
            item = changed["actualConfig"]
            actual = json.loads(item["rawUtf8"]); actual["unexpected"] = True
            item["rawUtf8"] = json.dumps(actual, sort_keys=True, separators=(",", ":"), ensure_ascii=True)
            item["bytes"] = len(item["rawUtf8"].encode("utf-8"))
            item["sha256"] = hashlib.sha256(item["rawUtf8"].encode("utf-8")).hexdigest()
            with self.assertRaisesRegex(LIVE.LiveContractError, "A_B_phase6_derived_document_diff_not_allowlisted"):
                LIVE._validated_derived_inputs(self._rehashed_receipt_input(derived_inputs, changed), row,
                    plan_path=str(path), expected_authority=expected_authority)
        finally:
            temp.cleanup()

    def _direct_runner(self, session, phase, experiment):
        runner = LIVE.LiveRunner.__new__(LIVE.LiveRunner)
        runner.session = session; runner.clock = session.clock
        runner.sleep = session.clock_obj.sleep; runner.request = session.request
        runner._experiment = experiment; runner._phase = phase
        runner._recipes = {row["action"]: row for row in session.request["recipes"]}
        runner._recipe_calls = {}; runner._http_calls = 0; runner._attempts = 0
        runner._rows = []; runner._telemetry = []; runner._failures = 0
        runner._lock = threading.Lock(); runner._http_local = threading.local(); runner._stop_admission = threading.Event()
        runner._started = runner.clock()
        return runner

    def test_native_metric_projection_preserves_real_values_and_missing_values(self):
        metric_names = ["ecs_desired_tasks", "ecs_running_tasks", "ecs_cpu_percent"]
        recipe = {"action": "collect", "service": "cloudwatch", "operation": "GetMetricData",
                  "parameters": {"metricDataQueries": [{"Id": "cpu"}, {"Id": "desired"}, {"Id": "running"}]}}
        result = {"MetricDataResults": [
            {"Id": "cpu", "StatusCode": "Complete", "Values": [float("nan")], "Timestamps": ["2026-11-24T00:00:00Z"]},
            {"Id": "desired", "StatusCode": "Complete", "Values": [8], "Timestamps": ["2026-11-24T00:00:00Z"]},
        ]}
        rows = LIVE._project_observations(recipe, result, {"desired": metric_names[0], "running": metric_names[1], "cpu": metric_names[2]})
        values = {row["metric"]: row["value"] for row in rows}
        self.assertEqual(values["ecs_desired_tasks"], 8)
        self.assertIsNone(values["ecs_running_tasks"])
        self.assertIsNone(values["ecs_cpu_percent"])
        self.assertEqual(LIVE._sanitize_telemetry({"value": float("nan")}), {})

    def test_request_reader_runs_shared_sensitive_and_reparse_guards_before_open(self):
        from scripts.phase14 import operations
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary); request = root / "request.json"
            request.write_text('{"ok":true}', encoding="utf-8")
            with patch.object(operations, "_reject_sensitive_path", side_effect=operations.GateError("protected_or_sensitive_path_forbidden")), \
                 patch.object(Path, "read_bytes", side_effect=AssertionError("must reject before open")):
                with self.assertRaisesRegex(LIVE.LiveContractError, "protected_or_sensitive_path_forbidden"):
                    LIVE._read_json(request)
            with patch.object(operations, "_reject_sensitive_path", return_value=None), \
                 patch.object(operations, "_is_reparse", side_effect=lambda candidate: Path(candidate) == root), \
                 patch.object(Path, "read_bytes", side_effect=AssertionError("must reject before open")):
                with self.assertRaisesRegex(LIVE.LiveContractError, "reparse_component"):
                    LIVE._read_json(request)

    def test_recipe_pagination_uses_session_private_cursor_api(self):
        class Session:
            def __init__(self):
                self.clock_obj = type("Clock", (), {"sleep": lambda _self, _seconds: None})()
                self.clock = lambda: 1.0
                self.budget = type("Budget", (), {"deadline": 100.0})()
                self.request = {"runId": "run-page", "recipes": [{"action": "list", "service": "emr",
                    "operation": "ListSteps", "parameters": {"clusterId": "j-test"},
                    "maxCalls": 3, "maxPages": 3, "allowPageToken": True}],
                    "bounds": {"maxCalls": 10, "maxRows": 10, "maxBytes": 100000, "maxDurationSeconds": 50}}
                self.calls = 0; self.aws_parameters = []; self.next_values = {}
            def aws(self, service, operation, parameters, *, recipe_index=None):
                self.calls += 1; self.aws_parameters.append((recipe_index, dict(parameters)))
                response = {"Steps": [self.calls]}; self.next_values[id(response)] = self.calls
                return response
            def next_page_parameters(self, response, recipe_index):
                self.asserted_index = recipe_index
                if self.next_values[id(response)] == 1:
                    return {"clusterId": "j-test", "Marker": "opaque-private-cursor"}
                return None
        session = Session(); runner = self._direct_runner(session, "A", {"plan": {}})
        result = runner._call_recipe("list")
        self.assertEqual(result["Steps"], [1, 2])
        self.assertEqual(session.asserted_index, 0)
        self.assertEqual([call[1] for call in session.aws_parameters], [
            {"clusterId": "j-test"}, {"clusterId": "j-test", "Marker": "opaque-private-cursor"}])
        self.assertNotIn("Marker", result)
        self.assertEqual(runner._recipe_calls["list"], 2)

    def test_message_hashes_use_redacted_session_side_hashes(self):
        self.assertEqual(LIVE._message_hashes({}), set())
        self.assertEqual(LIVE._message_hashes({"Messages": []}), set())
        digest = hashlib.sha256(b"poison-body").hexdigest()
        result = {"Messages": [{"Body": {"redacted": True, "bytes": 11}, "ReceiptHandle": "[REDACTED]"}],
                  "messageBodySha256": [digest]}
        self.assertEqual(LIVE._message_hashes(result), {digest})
        for malformed in ({"Messages": result["Messages"]},
                          {"Messages": result["Messages"], "messageBodySha256": ["A"*64]},
                          {"Messages": [], "messageBodySha256": [digest]}):
            with self.assertRaises(LIVE.LiveContractError):
                LIVE._message_hashes(malformed)

    def test_absolute_cli_imports_shared_gate_when_cwd_is_outside_checkout(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary); request = root / "request.json"
            request.write_text("{}", encoding="utf-8")
            output = root / "output"; output.mkdir()
            command = [sys.executable, str(SOURCE), "--request", str(request), "--approval", str(root / "approval.json"),
                "--approval-sha256", "f" * 64, "--output", str(output)]
            completed = subprocess.run(command, cwd=str(root), stdin=subprocess.DEVNULL,
                stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, timeout=10, check=False)
            self.assertEqual(completed.returncode, 2)
            self.assertIn('"status": "REFUSED"', completed.stderr)
            self.assertNotIn("ModuleNotFoundError", completed.stderr)
            self.assertFalse((output / "phase15-live-raw.json").exists())

    def test_async_http_success_means_job_result_and_evidence_resolved(self):
        session = _Session()
        runner = LIVE.LiveRunner.__new__(LIVE.LiveRunner)
        runner.session = session
        runner.clock = session.clock
        runner.sleep = lambda _seconds: None
        runner.request = session.request
        runner._experiment = {"plan": {"path": "/v1/query", "maxPollsPerQuery": 3, "pollIntervalSeconds": 0}}
        runner._phase = "E"
        runner._started = runner.clock()
        runner._http_calls = 0
        runner._attempts = 0
        runner._rows = []
        runner._lock = threading.Lock()
        runner._http_local = threading.local()
        runner._failures = 0
        runner._stop_admission = threading.Event()
        query = {"queryId": "q1", "request": {"question": "q", "constraints": {}, "analysis": {},
                  "retrieval": {"graphLimit": 1, "vectorLimit": 1, "maxPathDepth": 1}, "output": {}, "mode": "asynchronous"}}
        row = runner._record_http("cell:0", query, "fused", False)
        self.assertTrue(row["logicalSuccess"])
        self.assertEqual(row["physicalAttempts"], 4)
        self.assertEqual([x[1] for x in session.http_calls], ["/v1/query", "/v1/jobs/job-123e4567-e89b-12d3-a456-426614174000",
                         "/v1/query-results/query:test:" + "a" * 64, "/v1/queries/query:test:" + "a" * 64 + "/evidence"])
        self.assertEqual([x[3] for x in session.http_calls if x[0] == "POST"], ["run-test:cell:0"])
        self.assertEqual(session.http_calls[0][2]["retrieval"]["mode"], "fused")

    def test_retrieval_mode_result_requires_reported_excluded_and_active_stages(self):
        excluded = {"stage": "SemanticContextAgent", "status": "Skipped", "detailCode": "mode-excluded:graph-only"}
        stages = [excluded] + [{"stage": name, "status": "Succeeded", "detailCode": None}
                               for name in sorted(LIVE._GRAPH_RETRIEVAL_STAGES)]
        projected = LIVE._validate_retrieval_result({"retrievalMode": "graph-only", "actualRetrievalStages": stages}, "graph-only")
        self.assertEqual(projected["modeOutcome"], "COMPLETE")
        with self.assertRaises(LIVE.LiveContractError):
            LIVE._validate_retrieval_result({"retrievalMode": "graph-only", "actualRetrievalStages": stages}, "s3-vectors-only")

    def test_retrieval_mode_accepts_only_reported_selected_stages(self):
        graph_only = {"retrievalMode": "graph-only", "actualRetrievalStages": [
            {"stage": "SemanticContextAgent", "status": "Skipped", "detailCode": "mode-excluded:graph-only"},
            {"stage": "CollaborationMetricsAgent", "status": "Succeeded", "detailCode": None}]}
        self.assertEqual(LIVE._validate_retrieval_result(graph_only, "graph-only")["modeOutcome"], "COMPLETE")
        fused = {"retrievalMode": "fused", "actualRetrievalStages": [
            {"stage": "SemanticContextAgent", "status": "Succeeded", "detailCode": None},
            {"stage": "CollaborationMetricsAgent", "status": "Succeeded", "detailCode": None}]}
        self.assertEqual(LIVE._validate_retrieval_result(fused, "fused")["modeOutcome"], "COMPLETE")
        no_graph = {"retrievalMode": "fused", "actualRetrievalStages": [
            {"stage": "SemanticContextAgent", "status": "Succeeded", "detailCode": None}]}
        self.assertEqual(LIVE._validate_retrieval_result(no_graph, "fused")["modeOutcome"], "INCOMPLETE")
        vector_incomplete = {"retrievalMode": "s3-vectors-only", "actualRetrievalStages": [
            {"stage": "SemanticContextAgent", "status": "Succeeded", "detailCode": None}]}
        self.assertEqual(LIVE._validate_retrieval_result(vector_incomplete, "s3-vectors-only")["modeOutcome"], "INCOMPLETE")
        vector_complete = {"retrievalMode": "s3-vectors-only", "actualRetrievalStages": [
            {"stage": "SemanticContextAgent", "status": "Succeeded", "detailCode": None},
            *[{"stage": name, "status": "Skipped", "detailCode": "mode-excluded:s3-vectors-only"}
              for name in sorted(LIVE._GRAPH_RETRIEVAL_STAGES)]]}
        self.assertEqual(LIVE._validate_retrieval_result(vector_complete, "s3-vectors-only")["modeOutcome"], "COMPLETE")

    def test_native_hadoop_counter_report_projection_keeps_unpublished_metrics_unknown(self):
        report = {"status": "OBSERVED", "objectVersionId": "version-1", "nativeReceiptSha256": "a" * 64,
                  "measurements": {"job-1.MAP_INPUT_RECORDS": {"value": 21, "status": "OBSERVED"},
                    "job-1.REDUCE_OUTPUT_RECORDS": {"value": 18, "status": "OBSERVED"},
                    "job-1.MAP_TASKS": {"value": 4, "status": "OBSERVED"}}}
        projected = LIVE._project_native_counter_report(report, {"a": "input_records", "b": "output_records", "c": "map_tasks", "d": "failures"})
        self.assertEqual(projected["values"], {"input_records": 21, "output_records": 18, "map_tasks": 4})
        failures = next(row for row in projected["samples"] if row["metric"] == "failures")
        self.assertIsNone(failures["value"])
        self.assertEqual(failures["missingReason"], "native_counter_not_published")

    def test_phase_e_live_cli_runs_same_payload_through_all_modes_with_mock_boundary(self):
        projection = {"cpu": "ecs_cpu_percent", "memory": "ecs_memory_percent",
            "readThrottle": "dynamodb_read_throttles", "writeThrottle": "dynamodb_write_throttles"}
        query_rows = [{"queryId": "eligible-01", "request": {
            "question": "Find research themes in the shared corpus.",
            "constraints": {"yearFrom": None, "yearTo": None, "topics": [], "institutions": [], "venues": []},
            "analysis": {"rankingMetric": "PUBLICATION_COUNT", "includeTeamSize": False,
                         "includeBridgeMetrics": False, "includeCommunities": False, "includePaths": False},
            "retrieval": {"graphLimit": 1, "vectorLimit": 1, "maxPathDepth": 1},
            "output": {"includeEvidence": True, "includeScores": False, "includeUncertainty": False},
            "mode": "asynchronous"}}]
        sha = "b" * 64
        class Clock:
            now = 0.0
            def monotonic(self): return self.now
            def sleep(self, seconds): self.now += max(0.0, seconds)
        class MockSession:
            executionDesignation = "OFFLINE_MOCKED_LIVE_PATH"
            def __init__(self, req, output):
                self.request, self.output, self.calls = req, output, 0
                self.clock_obj = Clock(); self.clock = self.clock_obj.monotonic
                self.budget = type("Budget", (), {"deadline": 2000.0})()
                self.jobs = {}; self.http_calls = []; self.metric_snapshots = 0
            def verify_identity(self): self.calls += 1; return {"account": self.request["identity"]["account"]}
            def aws(self, service, operation, parameters, *, recipe_index=None):
                self.calls += 1
                now = LIVE._utc()
                values = {"cpu": 44.0, "memory": 65.0, "readThrottle": 0, "writeThrottle": 0}
                return {"MetricDataResults": [{"Id": qid, "StatusCode": "Complete", "Values": [values[qid]],
                         "Timestamps": [now]} for qid in projection]}
            def collect_service_metrics(self):
                self.calls += 1; self.metric_snapshots += 1
                i = self.metric_snapshots
                llm_labels = {"stage": "answer", "model_id": "test-model", "outcome": "success"}
                vector_labels = {"operation": "VectorsQueryVectors", "outcome": "ok"}
                neptune_labels = {"operation": "NeptuneOpenCypherRead", "outcome": "ok"}
                task_metrics = {
                    "scholarchain_llm_requests_total": [{"value": i * 5, "status": "OBSERVED", "labels": llm_labels}],
                    "scholarchain_llm_latency_milliseconds_sum": [{"value": i * 15, "status": "OBSERVED", "labels": llm_labels}],
                    "scholarchain_storage_requests_total": [
                        {"value": i * 4, "status": "OBSERVED", "labels": vector_labels},
                        {"value": i * 4, "status": "OBSERVED", "labels": neptune_labels}],
                    "scholarchain_storage_latency_milliseconds_sum": [
                        {"value": i * 8, "status": "OBSERVED", "labels": vector_labels},
                        {"value": i * 12, "status": "OBSERVED", "labels": neptune_labels}]}
                return {"schema": "scholarchain.service-metrics.v1", "status": "COMPLETE", "capturedAtUtc": LIVE._utc(),
                    "services": [{"role": "query", "desiredCount": 1, "runningCount": 1, "pendingCount": 0,
                        "physicalTables": {"QuerySession": "test-query-table"}}],
                    "tasks": [{"role": "query", "taskArnSha256": "b"*64, "metrics": task_metrics}]}
            def http(self, method, path, payload=None, *, idempotency_key=None):
                self.calls += 1; self.http_calls.append((method, path, payload, idempotency_key))
                self.clock_obj.sleep(0.25)
                if method == "POST":
                    index = len(self.jobs)
                    jid = f"job-123e4567-e89b-12d3-a456-{index:012d}"
                    qid = "query:test:" + f"{index:064x}"
                    self.jobs[jid] = (qid, payload["retrieval"].get("mode", "fused"))
                    return {"status": 202, "body": {"jobId": jid, "queryId": qid, "mode": "asynchronous", "status": "QUEUED"}}
                jid = path.split("/")[3] if path.startswith("/v1/jobs/") else None
                if jid:
                    qid, mode = self.jobs[jid]
                    return {"status": 200, "body": {"jobId": jid, "queryId": qid, "state": "SUCCEEDED"}}
                qid = path.split("/")[3]
                mode = next(value for key, value in self.jobs.values() if key == qid)
                if "/evidence" in path:
                    return {"status": 200, "body": {"queryId": qid, "evidence": []}}
                graph_stages = sorted(LIVE._GRAPH_RETRIEVAL_STAGES)
                stages = ([{"stage": "SemanticContextAgent", "status": "Skipped", "detailCode": "mode-excluded:graph-only"}] +
                          [{"stage": stage, "status": "Succeeded", "detailCode": None} for stage in graph_stages]) if mode == "graph-only" else (
                          [{"stage": stage, "status": "Skipped", "detailCode": "mode-excluded:s3-vectors-only"} for stage in graph_stages] +
                          [{"stage": "SemanticContextAgent", "status": "Succeeded", "detailCode": None}]) if mode == "s3-vectors-only" else [
                          {"stage": stage, "status": "Succeeded", "detailCode": None} for stage in sorted(LIVE._RETRIEVAL_STAGES)]
                return {"status": 200, "body": {"queryId": qid, "items": [], "retrievalMode": mode, "actualRetrievalStages": stages}}
            def close(self, primary_error=None): return {"status": "CLOSED"}
            def export(self, artifacts):
                return {"verified": True, "artifacts": [{"name": name} for name in
                    (list(artifacts) + ["cost-inputs.json", "interruption.json"])]}
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary); output = root / "out"; output.mkdir()
            req = {
                "schema": "scholarchain.phase14-15-operation-request.v1", "runId": "run-e",
                "source": {"commit": "a"*40, "tree": "c"*40, "clean": True},
                "identity": {"account": "123456789012", "region": "us-east-2", "profile": "test", "roleArn": "arn:aws:iam::123456789012:role/test"},
                "deployment": {"environment": "test", "planSha256": sha, "resources": {"test": "resource-test",
                    "ecsClusterArn": "arn:aws:ecs:us-east-2:123456789012:cluster/test-cluster", "queryServiceName": "query-service",
                    "serviceMetricsRoles": '["query"]', "dynamodbMetricsTable": "test-query-table"},
                    "images": {"test": "repo@sha256:"+sha}, "configSha256": sha},
                "dataset": {"manifestSha256": sha, "snapshotIds": ["snapshot-1"]},
                "smoke": {"queryId": "q", "query": "q", "evidenceIds": ["e"], "tokenEnv": "TEST_TOKEN", "expectedProvenance": {}},
                "cost": {"grossCeilingCents": 2500, "reconciledGrossCents": 100, "residualReserveCents": 100, "maximumRunCents": 50, "ledgerSha256": sha, "cutoffUtc": "2026-11-23T00:00:00Z"},
                "bounds": {"deadlineUtc": "2026-11-25T00:00:00Z", "maxDurationSeconds": 900, "maxCalls": 5000, "maxPages": 1, "maxBytes": 2_000_000, "maxRetries": 0, "timeoutSeconds": 1, "maxConcurrency": 1, "maxPolls": 4, "maxRows": 2000},
                "actions": ["verify_identity", "collect_metrics", "collect_service_metrics", "collect_deployment", "export"], "evidence": {"directory": str(output), "requiredArtifacts": ["cost-inputs.json", "interruption.json", "phase15-live-raw.json"]},
                "rollback": {"previousRevision": None, "compatibilitySha256": None, "allowedResources": []},
                "recipes": [{"action": "verify_identity", "service": "sts", "operation": "GetCallerIdentity", "parameters": {}, "maxCalls": 1, "maxPages": 1, "allowPageToken": False},
                            {"action": "collect_metrics", "service": "cloudwatch", "operation": "GetMetricData", "parameters": {"metricDataQueries": [
                                {"Id": "cpu", "ReturnData": True, "MetricStat": {"Period": 60, "Stat": "Average", "Metric": {"Namespace": "AWS/ECS", "MetricName": "CPUUtilization", "Dimensions": [{"Name": "ClusterName", "Value": "test-cluster"}, {"Name": "ServiceName", "Value": "query-service"}]}}},
                                {"Id": "memory", "ReturnData": True, "MetricStat": {"Period": 60, "Stat": "Average", "Metric": {"Namespace": "AWS/ECS", "MetricName": "MemoryUtilization", "Dimensions": [{"Name": "ClusterName", "Value": "test-cluster"}, {"Name": "ServiceName", "Value": "query-service"}]}}},
                                {"Id": "readThrottle", "ReturnData": True, "MetricStat": {"Period": 60, "Stat": "Sum", "Metric": {"Namespace": "AWS/DynamoDB", "MetricName": "ReadThrottleEvents", "Dimensions": [{"Name": "TableName", "Value": "test-query-table"}]}}},
                                {"Id": "writeThrottle", "ReturnData": True, "MetricStat": {"Period": 60, "Stat": "Sum", "Metric": {"Namespace": "AWS/DynamoDB", "MetricName": "WriteThrottleEvents", "Dimensions": [{"Name": "TableName", "Value": "test-query-table"}]}}}]}, "maxCalls": 200, "maxPages": 1, "allowPageToken": False}],
                "http": {"origin": "https://service.example.invalid", "tokenEnv": "TEST_TOKEN", "paths": ["/v1/query", "/v1/jobs/{jobId}", "/v1/query-results/{queryId}", "/v1/queries/{queryId}/evidence"], "allowedModes": ["asynchronous"]},
            }
            experiment = {"schema": LIVE.EXPERIMENT_SCHEMA, "experimentId": "phase15-E",
                "bindings": {key: sha for key in ("datasetSnapshotSha256", "modelSha256", "promptSha256", "retrievalSha256", "identityPolicySha256", "cacheProtocolSha256")},
                "plan": {"seed": 5, "repetitions": 3, "warmupSeconds": 10, "measurementSeconds": 60, "concurrency": [1],
                         "modes": ["graph-only", "s3-vectors-only", "fused"], "maxLogicalRequests": 1000, "maxRetries": 0,
                         "maxPollsPerQuery": 1, "pollIntervalSeconds": 0, "maxFailures": 0,
                         "querySetSha256": hashlib.sha256(LIVE._canonical(query_rows)).hexdigest(), "path": "/v1/query", "cacheProtocolSha256": sha,
                         "metricProjection": projection}, "actions": {"telemetry": "collect_metrics"}, "queries": query_rows}
            # Preserve the historical implicit D/E metadata path and exercise a full
            # native-profile D/E validation through the same fake request and recipes.
            LIVE.validate_experiment(experiment, req)
            req["bounds"]["maxConcurrency"] = 8
            req["bounds"]["maxDurationSeconds"] = 1200
            d_single = copy.deepcopy(experiment)
            d_single["experimentId"] = "phase15-D"
            d_single["plan"].update({"repetitions": 1, "concurrency": [1, 2, 4, 8],
                "modes": ["default"], "maxLogicalRequests": 30})
            LIVE.validate_experiment(d_single, req)
            d_three = copy.deepcopy(d_single)
            d_three["plan"].update({"repetitions": 3, "maxLogicalRequests": 90})
            LIVE.validate_experiment(d_three, req)
            d_under = copy.deepcopy(d_single); d_under["plan"]["maxLogicalRequests"] = 29
            with self.assertRaisesRegex(LIVE.LiveContractError, "D_E_request_count_below_minimum"):
                LIVE.validate_experiment(d_under, req)
            d_two = copy.deepcopy(d_single); d_two["plan"]["repetitions"] = 2
            with self.assertRaisesRegex(LIVE.LiveContractError, "D_E_timing_not_accepted"):
                LIVE.validate_experiment(d_two, req)
            e_one = copy.deepcopy(experiment); e_one["plan"]["repetitions"] = 1
            with self.assertRaisesRegex(LIVE.LiveContractError, "D_E_timing_not_accepted"):
                LIVE.validate_experiment(e_one, req)
            native_experiment = copy.deepcopy(experiment)
            native_sha = "32b4614118e3cde71ee68b9bbf4f77e6f6ef9f5ab6a1d9a3df00f8a3ecbc427f"
            native_experiment["bindings"].update({"modelSha256": native_sha, "embeddingSettingsSha256": native_sha,
                "embeddingProfile": "bedrock-titan-v2-512", "modelArtifactKind": "descriptor"})
            LIVE.validate_experiment(native_experiment, req)
            partial_profile = copy.deepcopy(native_experiment)
            partial_profile["bindings"].pop("modelArtifactKind")
            with self.assertRaisesRegex(LIVE.LiveContractError, "C_embedding_profile_binding_invalid"):
                LIVE.validate_experiment(partial_profile, req)
            mixed_profile = copy.deepcopy(native_experiment)
            mixed_profile["bindings"]["embeddingSettingsSha256"] = sha
            with self.assertRaisesRegex(LIVE.LiveContractError, "CDE_embedding_profile_pins_not_accepted"):
                LIVE.validate_experiment(mixed_profile, req)
            req["experiment"] = native_experiment
            request_path = root / "request.json"; request_path.write_text(json.dumps(req), encoding="utf-8")
            session = MockSession(req, output); stdout = StringIO()
            argv = ["--request", str(request_path), "--approval", str(root / "approval.json"), "--approval-sha256", "f"*64, "--output", str(output)]
            fake_start = datetime(2026, 11, 24, tzinfo=timezone.utc)
            fake_utc = lambda: (fake_start + timedelta(seconds=session.clock_obj.now)).isoformat(timespec="milliseconds").replace("+00:00", "Z")
            with patch.object(LIVE.time, "sleep", side_effect=session.clock_obj.sleep), patch.object(LIVE, "_utc", side_effect=fake_utc):
                with redirect_stdout(stdout):
                    exit_code = LIVE.run_cli(argv, open_session=lambda *args: session)
            raw = json.loads((output / "phase15-live-raw.json").read_text(encoding="utf-8"))
            self.assertEqual(exit_code, 2)  # mode measurements run, but required human quality labels are absent
            self.assertEqual(raw["executionDesignation"], "OFFLINE_MOCKED_LIVE_PATH")
            self.assertEqual(raw["result"]["completedCellCount"], 9)
            self.assertEqual(raw["result"]["status"], "INCOMPLETE_HUMAN_RATINGS_MISSING", raw["result"])
            self.assertEqual({call[2]["retrieval"]["mode"] for call in session.http_calls if call[0] == "POST"}, set(experiment["plan"]["modes"]))
            self.assertGreater(raw["httpLogicalCalls"], 18)
            self.assertTrue(all(cell["warmupTiming"]["coverageComplete"] and cell["measurementTiming"]["coverageComplete"] for cell in raw["result"]["cells"]))
            self.assertTrue(all(cell["measurementTiming"]["observedIntervalSeconds"] == 60 for cell in raw["result"]["cells"]))
            graph_cell = next(cell for cell in raw["result"]["cells"] if cell["mode"] == "graph-only")
            vector_cell = next(cell for cell in raw["result"]["cells"] if cell["mode"] == "s3-vectors-only")
            fused_cell = next(cell for cell in raw["result"]["cells"] if cell["mode"] == "fused")
            self.assertIn("vector_latency_ms", graph_cell["telemetry"]["notApplicable"])
            self.assertIn("neptune_latency_ms", vector_cell["telemetry"]["notApplicable"])
            self.assertNotIn("notApplicable", fused_cell["telemetry"])
            self.assertEqual(fused_cell["requiredServiceTelemetry"]["llm"]["latencyMs"], 3.0)
            self.assertEqual(fused_cell["requiredServiceTelemetry"]["vector"]["latencyMs"], 2.0)
            self.assertEqual(fused_cell["requiredServiceTelemetry"]["neptune"]["latencyMs"], 3.0)

            # Exercise the actual D1 runner raw -> maintained reducer -> plot path using only fake HTTP and metrics.
            d_output = root / "out-d1"; d_output.mkdir()
            d_request = copy.deepcopy(req)
            d_request["runId"] = "run-d1"
            d_request["evidence"]["directory"] = str(d_output)
            d_request["experiment"] = copy.deepcopy(d_single)
            d_request["experiment"]["plan"]["maxFailures"] = 100
            d_request_path = root / "request-d1.json"
            d_request_path.write_text(json.dumps(d_request), encoding="utf-8")
            d_session = MockSession(d_request, d_output)
            d_stdout = StringIO()
            d_argv = ["--request", str(d_request_path), "--approval", str(root / "approval-d1.json"),
                "--approval-sha256", "e"*64, "--output", str(d_output)]
            d_fake_utc = lambda: (fake_start + timedelta(seconds=d_session.clock_obj.now)).isoformat(timespec="milliseconds").replace("+00:00", "Z")
            with patch.object(LIVE.time, "sleep", side_effect=d_session.clock_obj.sleep), patch.object(LIVE, "_utc", side_effect=d_fake_utc):
                with redirect_stdout(d_stdout):
                    d_exit_code = LIVE.run_cli(d_argv, open_session=lambda *args: d_session)
            d_raw_path = d_output / "phase15-live-raw.json"
            d_raw = json.loads(d_raw_path.read_text(encoding="utf-8"))
            self.assertEqual(d_exit_code, 0, d_stdout.getvalue()+json.dumps(d_raw.get("httpSamples",[])[:2],sort_keys=True))
            self.assertEqual(d_raw["result"]["completedCellCount"], 4)
            self.assertEqual(len(d_raw["httpSamples"]), 30)
            d_reduced = reduce_raw(d_raw_path)
            self.assertEqual(d_reduced["experimentId"], "phase15-D")
            self.assertEqual(d_reduced["warmupExcludedCount"], 15)
            self.assertEqual(d_reduced["successCount"], 15)
            self.assertEqual(d_reduced["throughputDenominatorSeconds"], 240.0)
            d_plot_receipt = render_phase15_plot(d_raw_path, d_output / "derived")
            self.assertEqual(d_plot_receipt["rawSha256"], d_reduced["rawSha256"])
            self.assertTrue((d_output / "derived" / "table.json").is_file())
            self.assertTrue((d_output / "derived" / "latency.svg").is_file())

            late_row = next(row for row in d_raw["httpSamples"] if not row["warmup"] and row["logicalSuccess"])
            late_row["completedWithinWindow"] = False
            d_raw_path.write_text(json.dumps(d_raw), encoding="utf-8")
            late_reduced = reduce_raw(d_raw_path)
            late_plot = render_phase15_plot(d_raw_path, d_output / "derived-late")
            late_svg = (d_output / "derived-late" / "latency.svg").read_text(encoding="utf-8")
            self.assertEqual(late_reduced["successCount"], 14)
            self.assertIn("n=14; Type 7 quantiles", late_svg)
            self.assertEqual(late_plot["rawSha256"], late_reduced["rawSha256"])

    def test_de_native_latency_means_use_cell_local_baseline_not_warmup_or_prior_cells(self):
        class Clock:
            def monotonic(self): return 1.0
            def sleep(self, _seconds): pass
        class Session:
            clock_obj = Clock()
            clock = clock_obj.monotonic
            request = {"runId": "run-interval", "recipes": [], "bounds": {"maxCalls": 20},
                "deployment": {"resources": {"serviceMetricsRoles": '["query"]',
                    "queryServiceName": "query-service", "dynamodbMetricsTable": "query-table"}}}
        runner = self._direct_runner(Session(), "E", {"experimentId": "phase15-E", "plan": {}})
        llm_labels = {"stage": "answer", "model_id": "m", "outcome": "success"}
        vector_labels = {"operation": "VectorsQueryVectors", "outcome": "ok"}
        neptune_labels = {"operation": "NeptuneOpenCypherRead", "outcome": "ok"}
        def snap(llm_count, llm_sum, *, task="a"*64):
            metrics = {
                "scholarchain_llm_requests_total": [{"value": llm_count, "status": "OBSERVED", "labels": llm_labels}],
                "scholarchain_llm_latency_milliseconds_sum": [{"value": llm_sum, "status": "OBSERVED", "labels": llm_labels}],
                "scholarchain_storage_requests_total": [
                    {"value": llm_count, "status": "OBSERVED", "labels": vector_labels},
                    {"value": llm_count, "status": "OBSERVED", "labels": neptune_labels}],
                "scholarchain_storage_latency_milliseconds_sum": [
                    {"value": llm_sum, "status": "OBSERVED", "labels": vector_labels},
                    {"value": llm_sum, "status": "OBSERVED", "labels": neptune_labels}]}
            return {"schema": "scholarchain.service-metrics.v1", "status": "COMPLETE", "capturedAtUtc": LIVE._utc(),
                "services": [{"role": "query", "desiredCount": 1, "runningCount": 1,
                    "physicalTables": {"QuerySession": "query-table"}}],
                "tasks": [{"role": "query", "taskArnSha256": task, "metrics": metrics}]}
        # Cell 1 follows warmup work: its 10-request, 100ms interval is 10ms/request.
        runner._project_service_metrics(snap(100, 10000), "fused:1:1:pre-measure")
        first, _ = runner._project_service_metrics(snap(110, 10100), "fused:1:1")
        self.assertEqual(first["llm_latency_ms"], 10.0)
        # Cell 2 has a 1-request, 10ms interval; including prior work would yield a biased 10ms mean here only coincidentally,
        # so use a different accumulated pre-cell total to prove the interval result is local.
        runner._project_service_metrics(snap(111, 10110), "s3-vectors-only:1:1:pre-measure")
        second, _ = runner._project_service_metrics(snap(112, 10130), "s3-vectors-only:1:1")
        self.assertEqual(second["llm_latency_ms"], 20.0)
        self.assertEqual(second["vector_latency_ms"], 20.0)
        self.assertEqual(second["neptune_latency_ms"], 20.0)

    def test_de_interval_means_scope_only_to_observed_participant_roles(self):
        class Clock:
            def monotonic(self): return 1.0
            def sleep(self, _seconds): pass
        roles = ["query", "graph", "vector", "ranking", "synthesis", "verification", "worker"]
        class Session:
            clock_obj = Clock()
            clock = clock_obj.monotonic
            request = {"runId": "run-role-scope", "recipes": [], "bounds": {"maxCalls": 20},
                "deployment": {"resources": {"serviceMetricsRoles": json.dumps(roles),
                    "queryServiceName": "query-service", "dynamodbMetricsTable": "query-table"}}}
        runner = self._direct_runner(Session(), "D", {"experimentId": "phase15-D", "plan": {}})
        labels_llm = {"stage": "answer", "model_id": "m", "outcome": "success"}
        labels_vector = {"operation": "VectorsQueryVectors", "outcome": "ok"}
        def snapshot(*, llm=None, storage=None):
            services = [{"role": role, "desiredCount": 1, "runningCount": 1,
                "physicalTables": {"QuerySession": "query-table"} if role == "query" else {}} for role in roles]
            tasks = []
            for role in roles:
                metrics = {}
                if role == "synthesis" and llm is not None:
                    count, latency_sum = llm
                    metrics["scholarchain_llm_requests_total"] = [{"value": count, "status": "OBSERVED", "labels": labels_llm}]
                    metrics["scholarchain_llm_latency_milliseconds_sum"] = [{"value": latency_sum, "status": "OBSERVED", "labels": labels_llm}]
                if role == "query" and storage is not None:
                    count, latency_sum = storage
                    metrics["scholarchain_storage_requests_total"] = [{"value": count, "status": "OBSERVED", "labels": labels_vector}]
                    metrics["scholarchain_storage_latency_milliseconds_sum"] = [{"value": latency_sum, "status": "OBSERVED", "labels": labels_vector}]
                tasks.append({"role": role, "taskArnSha256": hashlib.sha256(role.encode()).hexdigest(), "metrics": metrics})
            return {"schema": "scholarchain.service-metrics.v1", "status": "COMPLETE", "capturedAtUtc": LIVE._utc(),
                "services": services, "tasks": tasks}
        runner._project_service_metrics(snapshot(llm=(10, 400), storage=(10, 300)), "default:1:1:pre-measure")
        values, _ = runner._project_service_metrics(snapshot(llm=(12, 410), storage=(12, 308)), "default:1:1")
        self.assertEqual(values["llm_latency_ms"], 5.0)
        self.assertEqual(values["vector_latency_ms"], 4.0)
        scope = runner._last_de_interval_coverage["metrics"]
        self.assertEqual(scope["llm_latency_ms"]["participantRoles"], ["synthesis"])
        self.assertEqual(scope["vector_latency_ms"]["participantRoles"], ["query"])
        self.assertTrue(scope["llm_latency_ms"]["complete"])
        self.assertTrue(scope["vector_latency_ms"]["complete"])

        absent = self._direct_runner(Session(), "D", {"experimentId": "phase15-D", "plan": {}})
        absent._project_service_metrics(snapshot(storage=(1, 2)), "default:1:1:pre-measure")
        values, _ = absent._project_service_metrics(snapshot(storage=(2, 4)), "default:1:1")
        self.assertNotIn("llm_latency_ms", values)
        self.assertFalse(absent._last_de_interval_coverage["metrics"]["llm_latency_ms"]["complete"])

    def test_de_native_latency_interval_with_task_turnover_is_unknown_but_next_cell_rebaselines(self):
        class Clock:
            def monotonic(self): return 1.0
            def sleep(self, _seconds): pass
        class Session:
            clock_obj = Clock()
            clock = clock_obj.monotonic
            request = {"runId": "run-turnover", "recipes": [], "bounds": {"maxCalls": 20},
                "deployment": {"resources": {"serviceMetricsRoles": '["query"]',
                    "queryServiceName": "query-service", "dynamodbMetricsTable": "query-table"}}}
        runner = self._direct_runner(Session(), "D", {"experimentId": "phase15-D", "plan": {}})
        def snapshot(task_id, value):
            labels = {"stage": "answer", "model_id": "m", "outcome": "success"}
            metrics = {"scholarchain_llm_requests_total": [{"value": value, "status": "OBSERVED", "labels": labels}],
                "scholarchain_llm_latency_milliseconds_sum": [{"value": value*3, "status": "OBSERVED", "labels": labels}],
                "scholarchain_storage_requests_total": [{"value": value, "status": "OBSERVED", "labels": {"operation": "VectorsQueryVectors", "outcome": "ok"}}],
                "scholarchain_storage_latency_milliseconds_sum": [{"value": value*4, "status": "OBSERVED", "labels": {"operation": "VectorsQueryVectors", "outcome": "ok"}}]}
            return {"schema": "scholarchain.service-metrics.v1", "status": "COMPLETE", "capturedAtUtc": LIVE._utc(),
                "services": [{"role": "query", "desiredCount": 1, "runningCount": 1, "physicalTables": {"t": "query-table"}}],
                "tasks": [{"role": "query", "taskArnSha256": task_id, "metrics": metrics}]}
        runner._project_service_metrics(snapshot("a"*64, 10), "default:1:1:pre-measure")
        missing, _ = runner._project_service_metrics(snapshot("b"*64, 12), "default:1:1")
        self.assertNotIn("llm_latency_ms", missing)
        self.assertFalse(runner._last_de_interval_coverage["metrics"]["llm_latency_ms"]["complete"])
        runner._project_service_metrics(snapshot("b"*64, 12), "default:1:2:pre-measure")
        recovered, _ = runner._project_service_metrics(snapshot("b"*64, 13), "default:1:2")
        self.assertEqual(recovered["llm_latency_ms"], 3.0)
        self.assertTrue(runner._last_de_interval_coverage["metrics"]["llm_latency_ms"]["complete"])

    def test_de_metric_projection_rejects_cloudwatch_latency_substitution_and_incomplete_throttle_pairs(self):
        resources = {"ecsClusterArn": "arn:aws:ecs:us-east-2:123456789012:cluster/test-cluster",
            "serviceMetricsRoles": '["query"]', "queryServiceName": "query-service", "dynamodbMetricsTable": "query-table"}
        rows = [
            {"Id": "cpu", "ReturnData": True, "MetricStat": {"Period": 60, "Stat": "Average", "Metric": {"Namespace": "AWS/ECS", "MetricName": "CPUUtilization", "Dimensions": [{"Name": "ClusterName", "Value": "test-cluster"}, {"Name": "ServiceName", "Value": "query-service"}]}}},
            {"Id": "memory", "ReturnData": True, "MetricStat": {"Period": 60, "Stat": "Average", "Metric": {"Namespace": "AWS/ECS", "MetricName": "MemoryUtilization", "Dimensions": [{"Name": "ClusterName", "Value": "test-cluster"}, {"Name": "ServiceName", "Value": "query-service"}]}}},
            {"Id": "read", "ReturnData": True, "MetricStat": {"Period": 60, "Stat": "Sum", "Metric": {"Namespace": "AWS/DynamoDB", "MetricName": "ReadThrottleEvents", "Dimensions": [{"Name": "TableName", "Value": "query-table"}]}}},
            {"Id": "write", "ReturnData": True, "MetricStat": {"Period": 60, "Stat": "Sum", "Metric": {"Namespace": "AWS/DynamoDB", "MetricName": "WriteThrottleEvents", "Dimensions": [{"Name": "TableName", "Value": "query-table"}]}}}]
        request = {"deployment": {"resources": resources}, "recipes": [{"action": "collect_metrics", "service": "cloudwatch",
            "operation": "GetMetricData", "parameters": {"metricDataQueries": rows}}]}
        projection = {"cpu": "ecs_cpu_percent", "memory": "ecs_memory_percent",
            "read": "dynamodb_read_throttles", "write": "dynamodb_write_throttles"}
        LIVE._validate_de_metric_projection(projection, request, "collect_metrics")
        wrong = dict(projection); wrong["cpu"] = "llm_latency_ms"
        with self.assertRaises(LIVE.LiveContractError): LIVE._validate_de_metric_projection(wrong, request, "collect_metrics")
        with self.assertRaises(LIVE.LiveContractError): LIVE._validate_de_metric_projection(
            {key: value for key, value in projection.items() if key != "write"}, request, "collect_metrics")
        timing = {"cell:measure": {"startedAtUtc": "2026-11-24T00:00:00Z", "endedAtUtc": "2026-11-24T00:01:00Z"}}
        samples = [
            {"source": "cloudwatch", "queryId": "read", "atUtc": "2026-11-24T00:00:30Z", "value": 1.0},
            {"source": "cloudwatch", "queryId": "write", "atUtc": "2026-11-24T00:00:30Z", "value": 2.0},
        ]
        combined = LIVE._combine_de_cloudwatch_samples(samples, projection, request["recipes"][0], request, "cell", timing)
        self.assertEqual(combined["dynamodb_throttles"], 3)
        self.assertIs(type(samples[0]["value"]), float)  # source sample remains unmodified evidence
        fractional = [dict(samples[0], value=1.5), samples[1]]
        rejected = LIVE._combine_de_cloudwatch_samples(fractional, projection, request["recipes"][0], request, "cell", timing)
        self.assertNotIn("dynamodb_throttles", rejected)

    def test_phase_d_weighted_budget_covers_all_cells_without_false_1200_call_rejection(self):
        class Clock:
            now = 0.0
            def monotonic(self): return self.now
            def sleep(self, seconds): self.now += seconds
        class Session:
            def __init__(self):
                self.clock_obj = Clock(); self.clock = self.clock_obj.monotonic
                self.budget = type("Budget", (), {"deadline": 5000.0})()
                self.request = {"runId": "run-d", "recipes": [], "bounds": {"maxCalls": 5000}}
        session = Session()
        experiment = {"plan": {"seed": 43, "modes": ["default"], "concurrency": [1, 10, 50, 100],
            "repetitions": 3, "maxLogicalRequests": 1000, "warmupSeconds": 10,
            "measurementSeconds": 60}}
        runner = self._direct_runner(session, "D", experiment)
        runner._cell_timings = {}
        budgets = []
        def cell(_mode, concurrency, _rep, warmup, duration, request_budget, query_offset=None):
            budgets.append((concurrency, warmup, request_budget))
            runner._cell_timings[f"default:{concurrency}:{_rep}:{'warmup' if warmup else 'measure'}"] = {
                "startedAtUtc": "2026-11-24T00:00:00Z", "requestedSeconds": duration,
                "admissionWindowSeconds": 0.0, "observedIntervalSeconds": 0.0, "completionSpanSeconds": 0.0,
                "deadlineReached": False, "coverageComplete": False}
            return [{"logicalSuccess": False, "latencySeconds": None} for _ in range(request_budget)]
        runner._http_cell = cell
        runner._collect = lambda _label: {"values": {}, "missingMetrics": sorted(LIVE._required_metrics("D")), "samples": []}
        result = runner._run_http()
        self.assertEqual(len(result["cells"]), 12)
        self.assertEqual(result["status"], "INCOMPLETE_REQUIRED_HTTP_METRICS_OR_REQUESTS_MISSING")
        self.assertEqual(sum(budget for _c, _warm, budget in budgets), 1000)
        for concurrency in (1, 10, 50, 100):
            waves = [budget for level, _warm, budget in budgets if level == concurrency]
            self.assertEqual(len(waves), 6)
            self.assertTrue(all(budget >= concurrency for budget in waves))

    def test_one_row_native_archive_binding_schema_is_accepted(self):
        def sha(label): return hashlib.sha256(label.encode("utf-8")).hexdigest()
        row = {"runId": "run-ad499f7c-830d-456d-ac2e-3c3dec19e4fe", "executionId": "offline-exec",
            "sourceCommit": "a"*40, "candidateSha256": sha("candidate"), "inputManifestSha256": sha("input"),
            "outputBucket": "test-output", "hadoopOutputPrefix": "phase15/a/one/hadoop",
            "sparkOutputPrefix": "phase15/a/one/spark", "hadoopConfigSha256": sha("hadoop-config"),
            "sparkConfigSha256": sha("spark-config")}
        recipes = []
        roots = []
        with tempfile.TemporaryDirectory() as temporary:
            plan_path = Path(temporary) / "native-batch-plan.json"
            plan_doc = {"schema": "scholarchain.native-batch-plan.v1", "runId": row["runId"],
                "executionId": row["executionId"], "source": {"commit": row["sourceCommit"],
                    "candidateSha256": row["candidateSha256"]}, "inputRawManifestSha256": row["inputManifestSha256"],
                "selectedRecordCount": 10_000, "stageConfigSha256": {"hadoop": row["hadoopConfigSha256"],
                    "spark": row["sparkConfigSha256"]}}
            plan_bytes = LIVE._canonical(plan_doc)
            plan_path.write_bytes(plan_bytes)
            source_prefix = "phase15/a/one/source/"
            for index, (role, bucket, prefix) in enumerate((
                ("source", "test-source", source_prefix),
                ("hadoop", row["outputBucket"], row["hadoopOutputPrefix"] + "/"),
                ("spark", row["outputBucket"], row["sparkOutputPrefix"] + "/"),
                ("steps", "test-steps", "phase15/a/one/steps/"))):
                root_id = f"root-{role}"
                list_index = len(recipes)
                recipes.append({"action": "collect_emr", "service": "s3", "operation": "ListObjectVersions",
                    "parameters": {"bucket": bucket, "prefix": prefix, "maxKeys": 1}, "maxCalls": 1,
                    "maxPages": 1, "allowPageToken": True})
                get_index = len(recipes)
                recipes.append({"action": "collect_emr", "service": "s3", "operation": "GetObject",
                    "parameters": {"bucket": bucket, "key": "$nativeBatch:" + root_id}, "maxCalls": 1,
                    "maxPages": 1, "allowPageToken": False})
                roots.append({"rootId": root_id, "bucket": bucket, "prefix": prefix, "pathPrefix": role,
                    "maxObjects": 1, "maxBytes": 1024, "maxPages": 1, "pageSize": 1, "maxSeconds": 10,
                    "listRecipeIndex": list_index, "getRecipeIndex": get_index})
            source_root = next(item for item in roots if item["pathPrefix"] == "source")
            direct_files = []
            for path, digest in (("hadoop/input-manifest", row["inputManifestSha256"]),
                ("configs/hadoop.conf", row["hadoopConfigSha256"]), ("configs/spark.json", row["sparkConfigSha256"])):
                direct_files.append({"rootId": source_root["rootId"], "path": path,
                    "key": source_prefix + path, "versionId": "offline-fixture-version", "bytes": 1, "sha256": digest})
            spec = {"schema": "scholarchain.native-roots-collection.v1", "runId": row["runId"],
                "executionId": row["executionId"], "sourceCommit": row["sourceCommit"],
                "candidateSha256": row["candidateSha256"], "inputManifestSha256": row["inputManifestSha256"],
                "selectedRecordCount": 10_000, "roots": roots, "directFiles": direct_files,
                "bounds": {"maxObjects": 10_000, "maxBytes": 1_000_000, "maxPages": 8,
                    "maxSeconds": 60, "pageSize": 1}, "planPath": str(plan_path),
                "planSha256": hashlib.sha256(plan_bytes).hexdigest()}
            request = {"recipes": recipes, "bounds": {"maxRows": 20_000, "maxBytes": 2_000_000,
                "maxPages": 8, "timeoutSeconds": 60}}
            approved = LIVE._validate_native_batch_matrix(request, {"nativeBatches": [spec]}, [row])
            self.assertEqual(approved, [spec])

    def test_phase_a_live_cli_uses_one_hadoop_spark_run_and_native_artifacts(self):
        self._run_phase_a_live_cli_with_rows(1)

    def test_phase_a_live_cli_accepts_one_bounded_hadoop_spark_run(self):
        self._run_phase_a_live_cli_with_rows(1)

    def test_template_mode_collects_derivation_receipt_after_spark_with_per_row_indices(self):
        self._run_phase_a_live_cli_with_rows(1, template_mode=True)

    def test_one_row_template_mode_collects_after_spark(self):
        self._run_phase_a_live_cli_with_rows(1, template_mode=True)

    def test_template_spark_reader_keywords_match_operations_candidate_signature(self):
        candidate = ROOT / "scripts" / "phase14" / "operations.py"
        spec = importlib.util.spec_from_file_location("phase14_operations_wip_interface", candidate)
        self.assertIsNotNone(spec)
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        parameters = inspect.signature(module.Session.read_spark_event_log).parameters
        self.assertIn("derivation_head_recipe_index", parameters)
        self.assertIn("derivation_get_recipe_index", parameters)
        self.assertTrue(parameters["derivation_head_recipe_index"].default is None)
        self.assertTrue(parameters["derivation_get_recipe_index"].default is None)

    def _run_phase_a_live_cli_with_rows(self, run_count, template_mode=False):
        self.assertEqual(run_count, 1)
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            operations_tests_path = ROOT / "scripts" / "phase14" / "test_operations.py"
            operations_spec = importlib.util.spec_from_file_location("phase14_operations_fixture_context", operations_tests_path)
            operations_tests = importlib.util.module_from_spec(operations_spec)
            operations_spec.loader.exec_module(operations_tests)
            request, request_path, approval_path = operations_tests.Phase4StageSubmitOperationsContractTests._valid_host_ab_request(root, 1)
            row = request["experiment"]["plan"]["jobRuns"][0]
            for operation in ("HeadObject", "GetObject"):
                request["recipes"].append({"action": "collect_emr", "service": "s3", "operation": operation,
                    "parameters": {"bucket": row["outputBucket"], "key": "$sparkDerivationReceipt"},
                    "maxCalls": 1, "maxPages": 1, "allowPageToken": False})
            approval_sha = operations_tests.rewrite_gate(request, request_path, approval_path)
            job_runs = request["experiment"]["plan"]["jobRuns"]
            recipes = request["recipes"]
            projection = request["experiment"]["plan"]["metricProjection"]
            output = Path(request["evidence"]["directory"])
            output.mkdir(parents=True, exist_ok=True)
            template_mode = True
            class Clock:
                now = 100.0
                def monotonic(self): return self.now
                def sleep(self, seconds): self.now += seconds
            class MockSession:
                executionDesignation = "OFFLINE_MOCKED_LIVE_PATH"
                def __init__(self, request):
                    self.request, self.output, self.calls = request, output, 0
                    self.clock_obj = Clock(); self.clock = self.clock_obj.monotonic
                    self.budget = type("Budget", (), {"deadline": 2000.0})()
                    self.step_counter = 0; self.metric_reads = 0; self.submit_indices = []
                    self.counter_indices = []; self.spark_indices = []; self.sequence = []
                def verify_identity(self): return {"account": self.request["identity"]["account"]}
                def aws(self, service, operation, parameters, *, recipe_index=None):
                    self.calls += 1
                    if operation == "GetBucketLocation":
                        return {"LocationConstraint": "us-east-2"}
                    if operation == "AddJobFlowSteps":
                        self.sequence.append(("submit", recipe_index))
                        self.submit_indices.append(recipe_index); self.step_counter += 1
                        return {"StepIds": [f"s-{self.step_counter:04d}"]}
                    if operation == "DescribeStep":
                        sid = parameters["stepId"]
                        self.sequence.append(("poll", sid))
                        return {"Step": {"Id": sid, "Status": {"State": "COMPLETED", "Timeline": {
                            "StartDateTime": "2026-11-24T00:00:00Z", "EndDateTime": "2026-11-24T00:01:00Z"}}}}
                    if operation == "GetMetricData":
                        self.metric_reads += 1
                        return {"MetricDataResults": [{"Id": key, "StatusCode": "Complete", "Values": [1],
                            "Timestamps": [f"2026-11-24T00:{self.metric_reads:02d}:00Z"]} for key in projection]}
                    raise AssertionError(operation)
                def read_counter_report(self, *, step_id, head_recipe_index, get_recipe_index, job_run_index):
                    self.sequence.append(("counter", job_run_index))
                    self.counter_indices.append((head_recipe_index, get_recipe_index, job_run_index))
                    names = {"MAP_INPUT_RECORDS": 40, "REDUCE_OUTPUT_RECORDS": 30, "MAP_TASKS": 4,
                             "REDUCE_TASKS": 2, "SHUFFLE_BYTES": 2048}
                    return {"status": "OBSERVED", "objectVersionId": f"version-{job_run_index}",
                        "objectSha256": "f"*64, "nativeReceiptSha256": "c"*64,
                        "measurements": {f"job-{job_run_index}.{name}": {"value": value, "status": "OBSERVED"}
                            for name, value in names.items()}}
                def read_spark_event_log(self, *, step_id, manifest_head_recipe_index, manifest_get_recipe_index,
                    event_head_recipe_index, event_get_recipe_index, job_run_index,
                    derivation_head_recipe_index=None, derivation_get_recipe_index=None):
                    self.sequence.append(("spark", job_run_index, derivation_head_recipe_index, derivation_get_recipe_index))
                    self.spark_indices.append((manifest_head_recipe_index, manifest_get_recipe_index,
                        event_head_recipe_index, event_get_recipe_index, job_run_index,
                        derivation_head_recipe_index, derivation_get_recipe_index))
                    return {"status": "COMPLETE", "applicationId": f"app-{job_run_index}", "eventCount": 8,
                        "eventLogBytes": 200, "eventLogSha256": "1"*64, "nativeManifestSha256": "2"*64,
                        "nativeManifestVersionId": f"manifest-{job_run_index}", "eventLogVersionId": f"event-{job_run_index}",
                        "eventLogReceiptSha256": "3"*64, "measurements": {
                            "tasks": {"value": 5, "status": "OBSERVED"}, "failedTasks": {"value": 0, "status": "OBSERVED"}}}
                def export(self, artifacts): return {"verified": True, "artifacts": [{"name": key} for key in list(artifacts)+["cost-inputs.json", "interruption.json"]]}
                def close(self, primary_error=None): return {"persistence": "VERIFIED"}
            session = MockSession(request); stdout = StringIO()
            argv = ["--request", str(request_path), "--approval", str(approval_path), "--approval-sha256", approval_sha, "--output", str(output)]
            with redirect_stdout(stdout):
                exit_code = LIVE.run_cli(argv, open_session=lambda *args: session)
            raw = json.loads((output / "phase15-live-raw.json").read_text(encoding="utf-8"))
            self.assertEqual(exit_code, 2, raw)
            self.assertEqual(raw["result"]["status"], "LEGACY_DIAGNOSTIC_NOT_CLOUD_SUCCESS")
            self.assertTrue(all(not row["missingMetrics"] and row["sparkEventLog"]["status"] == "COMPLETE" for row in raw["result"]["runs"]))
            self.assertTrue(all(row["nativeBatchReceipt"]["status"] == "LEGACY_DIAGNOSTIC_NOT_CLOUD_SUCCESS" for row in raw["result"]["runs"]))
            self.assertNotEqual(request["source"]["commit"], request["deployment"]["resources"]["applicationSourceRevision"])
            self.assertEqual(len(raw["result"]["runs"]), run_count)
            self.assertEqual(len(set(session.submit_indices)), 2 * run_count)
            self.assertEqual([row["runId"] for row in raw["result"]["runs"]], [row["runId"] for row in job_runs])
            self.assertEqual([row[-1] for row in session.counter_indices], list(range(run_count)))
            self.assertEqual([row[4] for row in session.spark_indices], list(range(run_count)))
            if template_mode:
                expected_derivation_heads = [i for i, recipe in enumerate(recipes) if recipe["parameters"].get("key") == "$sparkDerivationReceipt" and recipe["operation"] == "HeadObject"]
                expected_derivation_gets = [i for i, recipe in enumerate(recipes) if recipe["parameters"].get("key") == "$sparkDerivationReceipt" and recipe["operation"] == "GetObject"]
                self.assertEqual([row[-2:] for row in session.spark_indices], list(zip(expected_derivation_heads, expected_derivation_gets)))
                expected_sequence = []
                for index in range(run_count):
                    expected_sequence.extend([("submit", job_runs[index]["hadoopSubmitRecipeIndex"]),
                        ("poll", f"s-{index * 2 + 1:04d}"),
                        ("submit", job_runs[index]["sparkSubmitRecipeIndex"]),
                        ("poll", f"s-{index * 2 + 2:04d}"), ("counter", index),
                        ("spark", index, expected_derivation_heads[index], expected_derivation_gets[index])])
                actual_sequence = [item for item in session.sequence if item[0] in {"submit", "poll", "counter", "spark"}]
                self.assertEqual(actual_sequence, expected_sequence)
                before_invalid = list(session.sequence)
                original_template_map = request["deployment"]["resources"]["phase6TemplateDocumentsJson"]
                del request["deployment"]["resources"]["phase6TemplateDocumentsJson"]
                with self.assertRaisesRegex(LIVE.LiveContractError, "phase6_runner_request_context_invalid"):
                    LIVE.LiveRunner(session)._run_batch()
                self.assertEqual(session.sequence, before_invalid)
                request["deployment"]["resources"]["phase6TemplateDocumentsJson"] = original_template_map
                derivation_get = recipes[expected_derivation_gets[0]]
                derivation_get["parameters"]["key"] = "$unexpectedArtifact"
                with self.assertRaisesRegex(LIVE.LiveContractError, "native_reader_recipe_matrix_invalid"):
                    LIVE.LiveRunner(session)._run_batch()
                self.assertEqual(session.sequence, before_invalid)
            invalid_cases = [
                ("source", lambda payload: payload["experiment"]["plan"]["jobRuns"][0].__setitem__("sourceCommit", "f"*40)),
                ("output", lambda payload: payload["experiment"]["plan"]["jobRuns"][0].__setitem__("hadoopOutputPrefix", payload["experiment"]["plan"]["jobRuns"][0]["sparkOutputPrefix"])),
                ("unsupported-cli", lambda payload: payload["recipes"][payload["experiment"]["plan"]["jobRuns"][0]["hadoopSubmitRecipeIndex"]]["parameters"]["steps"][0]["HadoopJarStep"]["Args"].append("--output")),
                ("logical-operation-mismatch", lambda payload: payload["experiment"]["plan"].__setitem__("maxLogicalOperations", payload["experiment"]["plan"]["repetitions"] + 1)),
                ("two-row-matrix", lambda payload: payload["experiment"]["plan"].update({"repetitions": 2, "maxLogicalOperations": 2, "jobRuns": payload["experiment"]["plan"]["jobRuns"] * 2})),
                ("four-row-matrix", lambda payload: payload["experiment"]["plan"].update({"repetitions": 4, "maxLogicalOperations": 4, "jobRuns": payload["experiment"]["plan"]["jobRuns"] * 4})),
            ]
            if run_count == 1:
                invalid_cases.append(("one-row-repetitions-mismatch", lambda payload: payload["experiment"]["plan"].update({"repetitions": 3, "maxLogicalOperations": 3})))
            else:
                invalid_cases.append(("three-row-repetitions-mismatch", lambda payload: payload["experiment"]["plan"].update({"repetitions": 1, "maxLogicalOperations": 1})))
            for case, mutate in invalid_cases:
                invalid = json.loads(json.dumps(request)); mutate(invalid)
                invalid_path = root / f"invalid-{case}.json"; invalid_path.write_text(json.dumps(invalid), encoding="utf-8")
                invalid_output = root / f"invalid-{case}-out"; invalid_output.mkdir()
                open_session_calls = []
                invalid_argv = ["--request", str(invalid_path), "--approval", str(root/"approval.json"),
                    "--approval-sha256", "f"*64, "--output", str(invalid_output)]
                self.assertEqual(LIVE.run_cli(invalid_argv, open_session=lambda *args: open_session_calls.append(args)), 2)
                self.assertEqual(open_session_calls, [])
                self.assertFalse((invalid_output / "phase15-live-raw.json").exists())

    def test_phase_c_enqueues_exactly_100_approved_chunks_and_requires_two_zero_samples(self):
        actions = [f"chunk-{i:03d}" for i in range(100)]
        class Clock:
            now = 10.0
            def monotonic(self): return self.now
            def sleep(self, seconds): self.now += max(0.0, seconds)
        class Session:
            def __init__(self):
                self.clock_obj = Clock(); self.clock = self.clock_obj.monotonic
                self.budget = type("Budget", (), {"deadline": 1000.0})()
                source_url = "https://sqs.us-east-2.amazonaws.com/123456789012/test.fifo"
                dlq_url = "https://sqs.us-east-2.amazonaws.com/123456789012/test-dlq.fifo"
                self.request = {"runId": "run-c", "identity": {"account": "123456789012", "region": "us-east-2"},
                    "deployment": {"resources": {"semanticDlqQueueUrl": dlq_url}},
                    "bounds": {"maxCalls": 512, "maxRows": 50, "maxPages": 1, "maxBytes": 2_000_000,
                    "maxDurationSeconds": 600, "maxPolls": 16, "timeoutSeconds": 1}, "recipes": [],
                    "actions": ["collect_deployment", "collect_service_metrics"]}
                self.calls = 0; self.enqueued = []; self.metric_calls = 0
            def aws(self, service, operation, parameters, *, recipe_index=None):
                self.calls += 1
                if operation == "SendMessage": self.enqueued.append(parameters["messageBody"]); return {"MessageId": f"msg-{len(self.enqueued)}"}
                if operation == "GetQueueAttributes":
                    if parameters["queueUrl"].endswith("test-dlq.fifo"):
                        return {"Attributes": {"QueueArn": "arn:aws:sqs:us-east-2:123456789012:test-dlq.fifo", "FifoQueue": "true", "ApproximateNumberOfMessages": "0"}}
                    return {"Attributes": {"QueueArn": "arn:aws:sqs:us-east-2:123456789012:test.fifo", "FifoQueue": "true",
                        "RedrivePolicy": json.dumps({"deadLetterTargetArn": "arn:aws:sqs:us-east-2:123456789012:test-dlq.fifo", "maxReceiveCount": "3"}),
                        "ApproximateNumberOfMessages": "0", "ApproximateNumberOfMessagesNotVisible": "0", "ApproximateNumberOfMessagesDelayed": "0"}}
                raise AssertionError(operation)
            def collect_service_metrics(self, roles=None):
                self.metric_calls += 1
                i = self.metric_calls - 1
                desired = [1, 2, 3, 2, 1, 1][i]
                completed = [0, 20, 50, 80, 100, 100][i]
                active = [0, 1, 1, 0, 0, 0][i]
                tasks = []
                for task_index in range(desired):
                    task_metrics = {
                        "scholarchain_semantic_chunk_active_workers": [{"value": active if task_index == 0 else 0, "status": "OBSERVED", "labels": {}}],
                        "scholarchain_semantic_chunk_completed_total": [{"value": completed if task_index == 0 else 0, "status": "OBSERVED", "labels": {}}],
                        "scholarchain_semantic_chunk_retries_total": [{"value": 0, "status": "OBSERVED", "labels": {}}],
                        "scholarchain_semantic_chunk_idempotent_skips_total": [{"value": 0, "status": "OBSERVED", "labels": {}}]}
                    tasks.append({"role": "worker", "taskArnSha256": chr(ord("a") + task_index)*64, "metrics": task_metrics})
                return {"schema": "scholarchain.service-metrics.v1", "status": "COMPLETE", "capturedAtUtc": f"2026-11-24T00:00:{i:02d}Z",
                    "services": [{"role": "worker", "desiredCount": desired, "runningCount": desired, "pendingCount": 0}], "tasks": tasks}
            def require_semantic_chunk_ingestion(self, *, model_sha256, embedding_settings_sha256):
                self.capability = (model_sha256, embedding_settings_sha256)
                return {"status": "CAPABILITY_VERIFIED"}
        session = Session(); recipes = []; bound_actions = {"queue": "read_dlq", "dlq": "read_dlq", "telemetry": "collect_service_metrics"}
        chunk_set = []
        for index, action in enumerate(actions):
            chunk_id = f"chunk-{index:03d}"
            body = json.dumps({"runId": "run-c", "chunkId": chunk_id}, separators=(",", ":"))
            chunk_set.append({"chunkId": chunk_id, "body": body})
            bound_actions[action] = "enqueue_fifo"
            recipes.append({"action": action, "service": "sqs", "operation": "SendMessage",
                "parameters": {"queueUrl": "https://sqs.us-east-2.amazonaws.com/123456789012/test.fifo", "messageBody": body,
                    "messageGroupId": "run-c", "messageDeduplicationId": f"run-c:{chunk_id}"},
                "maxCalls": 1, "maxPages": 1, "allowPageToken": False})
        recipes += [
            {"action": "read_dlq", "service": "sqs", "operation": "GetQueueAttributes", "parameters": {"queueUrl": "https://sqs.us-east-2.amazonaws.com/123456789012/test.fifo", "attributeNames": ["QueueArn", "FifoQueue", "RedrivePolicy", "ApproximateNumberOfMessages", "ApproximateNumberOfMessagesNotVisible", "ApproximateNumberOfMessagesDelayed"]}, "maxCalls": 6, "maxPages": 1, "allowPageToken": False},
            {"action": "read_dlq", "service": "sqs", "operation": "GetQueueAttributes", "parameters": {"queueUrl": "https://sqs.us-east-2.amazonaws.com/123456789012/test-dlq.fifo", "attributeNames": ["QueueArn", "FifoQueue", "ApproximateNumberOfMessages"]}, "maxCalls": 6, "maxPages": 1, "allowPageToken": False},
        ]
        session.request["recipes"] = recipes
        experiment = {"experimentId": "phase15-C", "bindings": {"modelSha256": "6fd5d72fe4589f189f8ebc006442dbb529bb7ce38f8082112682524616046452",
                "embeddingSettingsSha256": "1f6e0b43457af0de62578e61de51d87cb7cee0a98d47ed074e5b7f375691ab7e"}, "actions": bound_actions,
            "plan": {"chunkActions": actions, "chunkRecipeIndices": list(range(100)), "queueRecipeIndex": 100, "dlqRecipeIndex": 101,
                "maxPolls": 5, "pollIntervalSeconds": 1, "metricProjection": {}}}
        runner = self._direct_runner(session, "C", experiment)
        result = runner._run_backlog()
        self.assertEqual(len(session.enqueued), 100)
        self.assertEqual(result["logicalChunksSubmitted"], 100)
        self.assertEqual(result["status"], "PASS_MEASUREMENTS")
        self.assertGreaterEqual(len(result["samples"]), 4)
        self.assertTrue(result["drained"])
        self.assertTrue(result["workerScale"]["scaleOutObserved"])
        self.assertTrue(result["workerScale"]["scaleInObserved"])
        self.assertEqual(result["observedCompletedCounterDelta"], 100)
        self.assertEqual(result["observedIdempotentSkipCounterDelta"], 0)
        self.assertEqual(result["completedPlusIdempotentSkips"], 100)
        self.assertEqual(result["nativeCounterCoverage"]["embedding_completed"]["lowerBound"], 100)
        self.assertTrue(result["nativeCounterCoverage"]["embedding_completed"]["coverageComplete"])
        self.assertTrue(result["nativeCounterCoverage"]["embedding_completed"]["retiredFinalNotObserved"])
        self.assertEqual(session.capability, (experiment["bindings"]["modelSha256"], experiment["bindings"]["embeddingSettingsSha256"]))
        self.assertLessEqual(LIVE._phase_c_call_bound(5, 50, 1), session.request["bounds"]["maxCalls"])

        delayed = Session(); delayed.request["recipes"] = session.request["recipes"]
        original_aws = delayed.aws; source_reads = [0]
        def delayed_queue_aws(service, operation, parameters, *, recipe_index=None):
            response = original_aws(service, operation, parameters, recipe_index=recipe_index)
            if operation == "GetQueueAttributes" and parameters["queueUrl"].endswith("test.fifo"):
                source_reads[0] += 1
                if source_reads[0] > 1: response["Attributes"]["ApproximateNumberOfMessagesDelayed"] = "1"
            return response
        delayed.aws = delayed_queue_aws
        delayed_result = self._direct_runner(delayed, "C", experiment)._run_backlog()
        self.assertEqual(len(delayed.enqueued), 100)
        self.assertFalse(delayed_result["drained"])
        self.assertNotEqual(delayed_result["status"], "PASS_MEASUREMENTS")

    def test_phase_c_zero_queue_and_capacity_series_do_not_claim_scale_events(self):
        samples = [{"backlog": 0, "inflight": 0, "active": 0, "desired": 0},
                   {"backlog": 0, "inflight": 0, "active": 0, "desired": 0}]
        observed = LIVE._observed_worker_scale(samples)
        self.assertFalse(observed["scaleOutObserved"])
        self.assertFalse(observed["scaleInObserved"])
        self.assertEqual(LIVE._phase_c_call_bound(2), 474)
        self.assertEqual(LIVE._phase_c_call_bound(100), 11_744)

    def test_phase_c_counter_lower_bound_survives_scale_in_only_when_retired_worker_was_idle(self):
        class Session:
            clock = staticmethod(lambda: 1.0)
            clock_obj = type("Clock", (), {"sleep": staticmethod(lambda _seconds: None)})()
            request = {"runId": "run-c", "bounds": {"maxCalls": 512}, "recipes": []}
        runner = self._direct_runner(Session(), "C", {"experimentId": "phase15-C", "plan": {}})
        metrics = ("embedding_active", "embedding_completed", "embedding_retries", "embedding_idempotent_skips")
        names = {"embedding_active": "scholarchain_semantic_chunk_active_workers",
            "embedding_completed": "scholarchain_semantic_chunk_completed_total",
            "embedding_retries": "scholarchain_semantic_chunk_retries_total",
            "embedding_idempotent_skips": "scholarchain_semantic_chunk_idempotent_skips_total"}
        def snapshot(tasks, desired):
            rows = []
            for task_id, completed, active in tasks:
                values = {"embedding_active": active, "embedding_completed": completed,
                    "embedding_retries": 0, "embedding_idempotent_skips": 0}
                rows.append({"role": "worker", "taskArnSha256": task_id*64,
                    "metrics": {names[key]: [{"value": values[key], "status": "OBSERVED", "labels": {}}] for key in metrics}})
            return {"schema": "scholarchain.service-metrics.v1", "status": "COMPLETE", "capturedAtUtc": "2026-11-24T00:00:00Z",
                "services": [{"role": "worker", "desiredCount": desired, "runningCount": desired}], "tasks": rows}
        def project(tasks, desired): return runner._project_service_metrics(snapshot(tasks, desired), "scale")
        project([("a", 0, 0)], 1)
        project([("a", 0, 0), ("b", 0, 0)], 2)
        values, _ = project([("a", 50, 0), ("b", 50, 0)], 2)
        self.assertEqual(values["embedding_completed"], 100)
        values, samples = project([("a", 50, 0)], 1)
        self.assertEqual(values["embedding_completed"], 100)
        completed_sample = next(row for row in samples if row["metric"] == "embedding_completed")
        self.assertEqual(completed_sample["counterCoverage"]["retiredTaskCount"], 1)
        self.assertTrue(completed_sample["counterCoverage"]["retiredFinalNotObserved"])
        self.assertTrue(completed_sample["counterCoverage"]["coverageComplete"])

        active_runner = self._direct_runner(Session(), "C", {"experimentId": "phase15-C", "plan": {}})
        def active_project(tasks, desired): return active_runner._project_service_metrics(snapshot(tasks, desired), "scale")
        active_project([("a", 0, 0)], 1)
        active_project([("a", 0, 1), ("b", 0, 1)], 2)
        values, samples = active_project([("a", 10, 0)], 1)
        self.assertNotIn("embedding_completed", values)
        completed_sample = next(row for row in samples if row["metric"] == "embedding_completed")
        self.assertFalse(completed_sample["counterCoverage"]["coverageComplete"])

    def test_phase_c_actual_jvm_golden_and_one_hundred_test_only_variants_validate(self):
        fixture_path = SOURCE.parent / "tests/fixtures/semantic-chunk-golden.json"
        fixture_bytes = fixture_path.read_bytes()
        self.assertEqual(hashlib.sha256(fixture_bytes).hexdigest(),
            "54f299c2ce417983e6cab636104200e7c09ad66c7dbd3bd3efa6423db8d02e74")
        fixture = json.loads(fixture_bytes)
        self.assertEqual(fixture["producerTestCaseStatus"], "PASS")
        self.assertEqual(fixture["suiteResult"]["failures"], 0)
        self.assertEqual(fixture["suiteResult"]["errors"], 0)
        golden_body = base64.b64decode(fixture["base64"], validate=True).decode("utf-8")
        golden = json.loads(golden_body)
        self.assertEqual(hashlib.sha256(golden_body.encode()).hexdigest(),
            "816c9c584bf98041f11c2ab3adbf3e1c534107a80a09e3711a9f68efaf9f19ee")
        golden_manifest = json.loads(golden["manifest"])
        model_sha = golden_manifest["model"]["artifactSha256"]
        settings_sha = golden_manifest["settings"]["settingsHash"]
        source_id = golden["sourceId"]; snapshot_id = golden_manifest["run"]["sourceSnapshot"]
        golden_run_id = golden["runId"]
        run_id = "TEST-ONLY-phase15-C-run"
        dlq_url = "https://sqs.us-east-2.amazonaws.com/123456789012/test-dlq.fifo"
        resources = {"applicationSourceId": source_id, "applicationRunId": golden_run_id, "semanticDlqQueueUrl": dlq_url}
        request = {"runId": golden_run_id, "identity": {"account": "123456789012", "region": "us-east-2"},
            "deployment": {"resources": resources},
            "dataset": {"manifestSha256": "f"*64, "snapshotIds": [snapshot_id]},
            "bounds": {"maxPolls": 2, "maxCalls": 512, "maxRows": 100, "maxPages": 1, "maxDurationSeconds": 600, "maxRetries": 0},
            "actions": ["verify_identity", "collect_deployment", "collect_service_metrics", "enqueue_fifo", "read_dlq", "export"],
            "evidence": {"requiredArtifacts": ["cost-inputs.json", "interruption.json", "phase15-live-raw.json"]},
            "recipes": []}
        bindings = {"modelSha256": model_sha, "embeddingSettingsSha256": settings_sha}
        with patch.object(LIVE.time, "time", return_value=fixture["fixedClockEpochMillis"] / 1000):
            accepted = LIVE._validate_semantic_chunk(golden_body, request, bindings)
            self.assertEqual(accepted["chunkId"], golden["chunkId"])
            request["runId"] = run_id; resources["applicationRunId"] = run_id
            bodies = []
            chunks = []
            for index in range(100):
                envelope = copy.deepcopy(golden)
                manifest = json.loads(envelope["manifest"])
                document = manifest["documents"][0]
                manifest["manifestId"] = f"TEST-ONLY-phase15-manifest-{index:03d}"
                manifest["run"]["runId"] = run_id
                manifest["run"]["sourceSnapshot"] = snapshot_id
                document["run"] = copy.deepcopy(manifest["run"])
                document["documentId"] = f"TEST-ONLY-phase15-document-{index:03d}"
                document["entityId"] = f"TEST-ONLY-phase15-entity-{index:03d}"
                document["chunkOrdinal"] = index
                manifest["manifestSha256"] = hashlib.sha256(LIVE._canonical(
                    {key: value for key, value in manifest.items() if key != "manifestSha256"})).hexdigest()
                envelope["sourceId"] = source_id; envelope["runId"] = run_id
                envelope["chunkId"] = "chunk:" + LIVE._semantic_document_identity(document)
                envelope["manifest"] = LIVE._canonical(manifest).decode("utf-8")
                envelope["manifestSha256"] = hashlib.sha256(envelope["manifest"].encode("utf-8")).hexdigest()
                body = LIVE._canonical(envelope).decode("utf-8")
                verified = LIVE._validate_semantic_chunk(body, request, bindings)
                self.assertEqual(verified["chunkId"], envelope["chunkId"])
                index_recipe = len(bodies)
                params = {"queueUrl": "https://sqs.us-east-2.amazonaws.com/123456789012/test.fifo",
                    "messageBody": body, "messageGroupId": run_id,
                    "messageDeduplicationId": run_id + ":" + envelope["chunkId"]}
                request["recipes"].append({"action": "enqueue_fifo", "service": "sqs", "operation": "SendMessage",
                    "parameters": params, "maxCalls": 1, "maxPages": 1, "allowPageToken": False})
                bodies.append(body)
                chunks.append({"chunkId": envelope["chunkId"], "body": body,
                    "recipeIndex": index_recipe, "parameters": params})
        projection = {}
        request["recipes"].extend([
            {"action": "read_dlq", "service": "sqs", "operation": "GetQueueAttributes",
             "parameters": {"queueUrl": "https://sqs.us-east-2.amazonaws.com/123456789012/test.fifo",
                "attributeNames": ["QueueArn", "FifoQueue", "RedrivePolicy", "ApproximateNumberOfMessages", "ApproximateNumberOfMessagesNotVisible", "ApproximateNumberOfMessagesDelayed"]},
             "maxCalls": 3, "maxPages": 1, "allowPageToken": False},
            {"action": "read_dlq", "service": "sqs", "operation": "GetQueueAttributes",
             "parameters": {"queueUrl": dlq_url, "attributeNames": ["QueueArn", "FifoQueue", "ApproximateNumberOfMessages"]},
             "maxCalls": 3, "maxPages": 1, "allowPageToken": False}])
        bindings.update({"datasetSnapshotSha256": request["dataset"]["manifestSha256"],
            "chunkSetSha256": hashlib.sha256(LIVE._canonical(chunks)).hexdigest(), "workerPolicySha256": "e"*64})
        experiment = {"schema": LIVE.EXPERIMENT_SCHEMA, "experimentId": "phase15-C", "bindings": bindings,
            "plan": {"chunkCount": 100, "chunkSetSha256": bindings["chunkSetSha256"],
                "workerPolicySha256": bindings["workerPolicySha256"], "chunkActions": [f"logical-{i:03d}" for i in range(100)],
                "chunkRecipeIndices": list(range(100)), "queueRecipeIndex": 100, "dlqRecipeIndex": 101,
                "maxPolls": 2, "pollIntervalSeconds": 1,
                "metricProjection": {}},
            "actions": {**{f"logical-{i:03d}": "enqueue_fifo" for i in range(100)},
                "queue": "read_dlq", "dlq": "read_dlq", "telemetry": "collect_service_metrics"}, "queries": []}
        request["experiment"] = experiment
        with patch.object(LIVE.time, "time", return_value=fixture["fixedClockEpochMillis"] / 1000):
            validated = LIVE.validate_experiment(experiment, request)
        self.assertEqual(validated["experimentId"], "phase15-C")
        self.assertEqual(len(bodies), 100)
        self.assertEqual(len({json.loads(body)["chunkId"] for body in bodies}), 100)

    def test_f_rejects_cloudwatch_relabeling_and_wrong_dlq_queue_before_effects(self):
        source = "https://sqs.us-east-2.amazonaws.com/123456789012/failure.fifo"
        dlq = "https://sqs.us-east-2.amazonaws.com/123456789012/failure-dlq.fifo"
        attrs = ["QueueArn", "FifoQueue", "RedrivePolicy", "ApproximateNumberOfMessages",
            "ApproximateNumberOfMessagesNotVisible", "ApproximateNumberOfMessagesDelayed"]
        request = {"actions": ["collect_service_metrics"], "deployment": {"resources": {"failureQueueUrl": source,
                "failureDlqQueueUrl": dlq, "serviceMetricsRoles": '["worker"]', "workerServiceDiscoveryArn": "arn:test"}},
            "recipes": [
                {"action": "read_dlq", "service": "sqs", "operation": "GetQueueAttributes", "parameters": {"queueUrl": source, "attributeNames": attrs}},
                {"action": "read_dlq", "service": "sqs", "operation": "GetQueueAttributes", "parameters": {"queueUrl": dlq, "attributeNames": attrs}},
                {"action": "read_dlq", "service": "sqs", "operation": "ReceiveMessage", "parameters": {"queueUrl": dlq,
                    "visibilityTimeout": 0, "waitTimeSeconds": 0}}]}
        plan = {"metricProjection": {}, "dlqReceiveRecipeIndex": 2}
        actions = {"pollDlq": "read_dlq", "telemetry": "collect_service_metrics"}
        LIVE._validate_f_native_telemetry(plan, actions, request)
        wrong_metric = dict(plan, metricProjection={"sourceVisible": "dead_letter_count"})
        with self.assertRaisesRegex(LIVE.LiveContractError, "cloudwatch_relabeling"):
            LIVE._validate_f_native_telemetry(wrong_metric, actions, request)
        wrong_queue = copy.deepcopy(request); wrong_queue["recipes"][2]["parameters"]["queueUrl"] = source
        with self.assertRaisesRegex(LIVE.LiveContractError, "dlq_receive_recipe_binding"):
            LIVE._validate_f_native_telemetry(plan, actions, wrong_queue)
        false_cw = copy.deepcopy(request); false_cw["recipes"].append({"service": "cloudwatch", "operation": "GetMetricData"})
        with self.assertRaisesRegex(LIVE.LiveContractError, "cloudwatch_projection_not_accepted"):
            LIVE._validate_f_native_telemetry(plan, actions, false_cw)

    def test_phase_f_full_validator_accepts_native_actions_and_bounds(self):
        payload = {"question": "TESTONLY baseline", "constraints": {"yearFrom": None, "yearTo": None,
            "topics": [], "institutions": [], "venues": []}, "analysis": {"rankingMetric": "CITATIONS",
            "includeTeamSize": False, "includeBridgeMetrics": False, "includeCommunities": False, "includePaths": False},
            "retrieval": {"graphLimit": 1, "vectorLimit": 1, "maxPathDepth": 1},
            "output": {"includeEvidence": True, "includeScores": False, "includeUncertainty": False}, "mode": "asynchronous"}
        recovery = dict(payload); recovery["question"] = "TESTONLY recovery"
        digest = lambda value: hashlib.sha256(LIVE._canonical(value)).hexdigest()
        source = "https://sqs.us-east-2.amazonaws.com/123456789012/failure.fifo"
        dlq = "https://sqs.us-east-2.amazonaws.com/123456789012/failure-dlq.fifo"
        attrs = ["QueueArn", "FifoQueue", "RedrivePolicy", "ApproximateNumberOfMessages",
            "ApproximateNumberOfMessagesNotVisible", "ApproximateNumberOfMessagesDelayed"]
        recipes = [
            {"action": "append", "service": "sqs", "operation": "SendMessage", "parameters": {"queueUrl": source,
                "messageBody": "poison", "messageGroupId": "run-f", "messageDeduplicationId": "run-f:poison"},
                "maxCalls": 1, "maxPages": 1, "allowPageToken": False},
            {"action": "read_dlq", "service": "sqs", "operation": "GetQueueAttributes", "parameters": {"queueUrl": source, "attributeNames": attrs},
                "maxCalls": 1, "maxPages": 1, "allowPageToken": False},
            {"action": "read_dlq", "service": "sqs", "operation": "GetQueueAttributes", "parameters": {"queueUrl": dlq, "attributeNames": attrs},
                "maxCalls": 1, "maxPages": 1, "allowPageToken": False},
            {"action": "read_dlq", "service": "sqs", "operation": "ReceiveMessage", "parameters": {"queueUrl": dlq,
                "maxNumberOfMessages": 1, "visibilityTimeout": 0, "waitTimeSeconds": 0},
                "maxCalls": 83, "maxPages": 1, "allowPageToken": False},
        ]
        max_polls, rows, pages, sentinel_polls = 82, 100, 64, 1
        max_calls = LIVE._phase_f_call_bound(max_polls, rows, pages, sentinel_polls)
        request = {"runId": "run-f", "actions": ["export", "collect_service_metrics"],
            "bounds": {"maxPolls": max_polls, "maxPollsPerQuery": sentinel_polls, "maxCalls": max_calls,
                "maxRows": rows, "maxPages": pages, "maxRetries": 0, "maxDurationSeconds": 1200,
                "maxConcurrency": 1},
            "dataset": {"manifestSha256": "a"*64}, "deployment": {"resources": {
                "failureQueueUrl": source, "failureDlqQueueUrl": dlq, "serviceMetricsRoles": '["worker"]',
                "workerServiceDiscoveryArn": "arn:aws:servicediscovery:us-east-2:123456789012:service/test"}},
            "recipes": recipes, "http": {"paths": ["/v1/query"]},
            "evidence": {"requiredArtifacts": ["cost-inputs.json", "interruption.json", "phase15-live-raw.json"]}}
        plan = {"maxPolls": max_polls, "maxPollsPerSentinel": sentinel_polls, "pollIntervalSeconds": 1,
            "maxObservationSeconds": 600, "sentinelBusinessKey": "run-f:baseline", "sentinelPath": "/v1/query",
            "sentinelPayload": payload, "sentinelPayloadSha256": digest(payload), "recoveryBusinessKey": "run-f:recovery",
            "recoveryPayload": recovery, "recoveryPayloadSha256": digest(recovery), "poisonBody": "poison",
            "poisonBodySha256": hashlib.sha256(b"poison").hexdigest(), "expectedPhysicalReceivesMaximum": 3,
            "metricProjection": {}, "dlqReceiveRecipeIndex": 3}
        experiment = {"schema": LIVE.EXPERIMENT_SCHEMA, "experimentId": "phase15-F",
            "bindings": {"datasetSnapshotSha256": "a"*64, "identityPolicySha256": "b"*64}, "plan": plan,
            "actions": {"append": "append", "pollDlq": "read_dlq", "telemetry": "collect_service_metrics"}, "queries": []}
        LIVE.validate_experiment(experiment, request)
        self.assertGreater(max_calls, 128)
        self.assertLessEqual(max_calls, 512)
        invalid = json.loads(json.dumps(experiment)); invalid["plan"]["metricProjection"] = {"fake": "worker_poison_receive_delta"}
        with self.assertRaisesRegex(LIVE.LiveContractError, "F_cloudwatch_relabeling"):
            LIVE.validate_experiment(invalid, request)
        invalid = json.loads(json.dumps(experiment)); invalid["plan"]["dlqReceiveRecipeIndex"] = 1
        with self.assertRaisesRegex(LIVE.LiveContractError, "F_dlq_receive_recipe_binding"):
            LIVE.validate_experiment(invalid, request)
        too_small = dict(request); too_small["bounds"] = dict(request["bounds"], maxCalls=max_calls-1)
        with self.assertRaisesRegex(LIVE.LiveContractError, "shared_approval_bounds"):
            LIVE.validate_experiment(experiment, too_small)

    def test_phase_f_resolves_sentinel_using_same_key_before_replay(self):
        class Clock:
            now = 10.0
            def monotonic(self): return self.now
            def sleep(self, seconds): self.now += seconds
        projection = {}
        payload = {"question": "TESTONLY baseline", "constraints": {"yearFrom": None, "yearTo": None,
            "topics": [], "institutions": [], "venues": []}, "analysis": {"rankingMetric": "CITATIONS",
            "includeTeamSize": False, "includeBridgeMetrics": False, "includeCommunities": False, "includePaths": False},
            "retrieval": {"graphLimit": 1, "vectorLimit": 1, "maxPathDepth": 1},
            "output": {"includeEvidence": True, "includeScores": False, "includeUncertainty": False}, "mode": "asynchronous"}
        recovery_payload = dict(payload); recovery_payload["question"] = "TESTONLY recovery"
        q1 = "query:f:" + "a" * 64; q2 = "query:f:" + "b" * 64
        j1 = "job-123e4567-e89b-12d3-a456-426614174001"; j2 = "job-123e4567-e89b-12d3-a456-426614174002"
        class Session:
            def __init__(self):
                self.clock_obj = Clock(); self.clock = self.clock_obj.monotonic
                self.budget = type("Budget", (), {"deadline": 1000.0})()
                self.request = {"runId": "run-f", "bounds": {"maxCalls": 128, "maxRows": 256, "maxBytes": 2_000_000,
                    "maxDurationSeconds": 1200, "maxPolls": 6, "timeoutSeconds": 1}, "recipes": [],
                    "http": {"paths": ["/v1/query", "/v1/jobs/{jobId}", "/v1/query-results/{queryId}", "/v1/queries/{queryId}/evidence"]},
                    "actions": ["collect_service_metrics"], "deployment": {"resources": {"serviceMetricsRoles": '["worker"]'}}}
                self.calls = 0; self.http_calls = []; self.dlq_calls = 0; self.no_arrival = False; self.post_counts = {}; self.metric_reads = 0; self.poison_delta = 3; self.counter_task_turnover = False; self.visibility_seconds = 1
            def require_isolated_queue_redrive(self):
                counts = {"ApproximateNumberOfMessages": 0, "ApproximateNumberOfMessagesNotVisible": 0, "ApproximateNumberOfMessagesDelayed": 0}
                return {"status": "VERIFIED", "queueArnSha256": "a"*64, "dlqArnSha256": "b"*64,
                    "maxReceiveCount": 3, "isolatedRunIdSha256": "c"*64,
                    "workerQueueVisibilitySeconds": self.visibility_seconds,
                    "sourceBaseline": dict(counts), "dlqBaseline": dict(counts)}
            def collect_service_metrics(self, roles=None):
                self.calls += 1; self.metric_reads += 1
                value = 0 if self.metric_reads == 1 or self.no_arrival else self.poison_delta
                task_id = "e"*64 if self.counter_task_turnover and self.metric_reads > 1 else "d"*64
                return {"schema": "scholarchain.service-metrics.v1", "status": "COMPLETE", "capturedAtUtc": LIVE._utc(),
                    "services": [{"role": "worker", "desiredCount": 1, "runningCount": 1}],
                    "tasks": [{"role": "worker", "taskArnSha256": task_id,
                        "metrics": {"scholarchain_mixed_queue_poison_total": [{"value": value, "status": "OBSERVED", "labels": {}}]}}]}
            def http(self, method, path, body=None, *, idempotency_key=None):
                self.calls += 1; self.http_calls.append((method, path, idempotency_key))
                if method == "POST":
                    job_id, query_id = (j1, q1) if idempotency_key == "run-f:baseline" else (j2, q2)
                    self.post_counts[idempotency_key] = self.post_counts.get(idempotency_key, 0) + 1
                    ack_status = "SUCCEEDED" if self.post_counts[idempotency_key] > 1 else "QUEUED"
                    return {"status": 202, "body": {"mode": "asynchronous", "status": ack_status, "jobId": job_id, "queryId": query_id}}
                if path.startswith("/v1/jobs/"):
                    job_id, query_id = (j1, q1) if path.endswith(j1) else (j2, q2)
                    return {"status": 200, "body": {"jobId": job_id, "queryId": query_id, "state": "SUCCEEDED"}}
                query_id = q1 if q1 in path else q2
                if path.endswith("evidence"):
                    return {"status": 200, "body": {"queryId": query_id, "evidence": [{"evidenceId": "ev-" + query_id[-1]}]}}
                return {"status": 200, "body": {"queryId": query_id, "items": [{"stable": True}]}}
            def aws(self, service, operation, parameters, *, recipe_index=None):
                self.calls += 1
                if operation == "ReceiveMessage":
                    self.dlq_calls += 1
                    if self.dlq_calls == 1 or self.no_arrival: return {"Messages": [], "messageBodySha256": []}
                    return {"Messages": [{"MessageId": "dlq-1", "Body": {"redacted": True}}],
                        "messageBodySha256": [hashlib.sha256(b"poison-body").hexdigest()]}
                if operation == "SendMessage": return {"MessageId": "append-1"}
                raise AssertionError(operation)
        session = Session()
        session.request["recipes"] = [
            {"action": "append", "service": "sqs", "operation": "SendMessage", "parameters": {"queueUrl": "https://sqs.us-east-2.amazonaws.com/123456789012/test.fifo", "messageBody": "poison-body", "messageGroupId": "run-f", "messageDeduplicationId": "run-f:poison"}, "maxCalls": 1, "maxPages": 1, "allowPageToken": False},
            {"action": "read_dlq", "service": "sqs", "operation": "ReceiveMessage", "parameters": {"queueUrl": "https://sqs.us-east-2.amazonaws.com/123456789012/dlq", "maxNumberOfMessages": 1, "visibilityTimeout": 0, "waitTimeSeconds": 0}, "maxCalls": 7, "maxPages": 1, "allowPageToken": False},
        ]
        experiment = {"experimentId": "phase15-F", "plan": {"sentinelPath": "/v1/query", "sentinelPayload": payload,
            "sentinelBusinessKey": "run-f:baseline", "recoveryPayload": recovery_payload, "recoveryBusinessKey": "run-f:recovery",
            "poisonBody": "poison-body", "expectedPhysicalReceivesMaximum": 3, "maxPolls": 5,
            "pollIntervalSeconds": 1, "maxObservationSeconds": 5, "maxPollsPerSentinel": 1, "dlqReceiveRecipeIndex": 1,
            "metricProjection": projection},
            "actions": {"append": "append", "pollDlq": "read_dlq", "telemetry": "collect_service_metrics"}}
        runner = self._direct_runner(session, "F", experiment)
        result = runner._run_failure()
        self.assertEqual(result["status"], "PASS_MEASUREMENTS")
        self.assertTrue(result["actualDlqArrivalObserved"])
        self.assertTrue(result["sentinel"]["sameKeyStableIdentity"])
        self.assertEqual(result["sentinel"]["logicalOperations"], 2)
        self.assertEqual(result["sentinel"]["postAttempts"], 3)
        self.assertEqual([call[2] for call in session.http_calls if call[0] == "POST"],
            ["run-f:baseline", "run-f:recovery", "run-f:recovery"])
        self.assertEqual(result["telemetry"]["missingMetrics"], [])
        self.assertEqual(result["telemetry"]["sourceQueueObservationTiming"], "BASELINE_CAPTURE_BEFORE_INJECTION")
        self.assertTrue(result["telemetry"]["sourceQueueClientObservedAtUtc"].endswith("Z"))
        self.assertEqual(result["observedWorkerPoisonReceiveDelta"], 3)
        self.assertTrue(result["workerReceiveDeltaCoverageComplete"])
        no_arrival = Session(); no_arrival.no_arrival = True; no_arrival.request["recipes"] = session.request["recipes"]
        blocked = self._direct_runner(no_arrival, "F", experiment)._run_failure()
        self.assertEqual(blocked["status"], "FAILED_OR_BLOCKED_NO_DLQ_ARRIVAL")
        self.assertEqual(blocked["observedWorkerPoisonReceiveDelta"], 0)
        self.assertEqual(blocked["sentinel"]["logicalOperations"], 1)
        self.assertEqual([call[2] for call in no_arrival.http_calls if call[0] == "POST"], ["run-f:baseline"])
        under_threshold = Session(); under_threshold.poison_delta = 2; under_threshold.request["recipes"] = session.request["recipes"]
        under = self._direct_runner(under_threshold, "F", experiment)._run_failure()
        self.assertEqual(under["status"], "INCOMPLETE_RECOVERY_OR_TELEMETRY_EVIDENCE")
        self.assertEqual(under["observedWorkerPoisonReceiveDelta"], 2)
        over_maximum = Session(); over_maximum.poison_delta = 4; over_maximum.request["recipes"] = session.request["recipes"]
        over = self._direct_runner(over_maximum, "F", experiment)._run_failure()
        self.assertEqual(over["status"], "INCOMPLETE_RECOVERY_OR_TELEMETRY_EVIDENCE")
        self.assertEqual(over["observedWorkerPoisonReceiveDelta"], 4)
        self.assertTrue(over["workerReceiveDeltaExceedsDeclaredMaximum"])
        changed_task = Session(); changed_task.counter_task_turnover = True; changed_task.request["recipes"] = session.request["recipes"]
        changed = self._direct_runner(changed_task, "F", experiment)._run_failure()
        self.assertIsNone(changed["observedWorkerPoisonReceiveDelta"])
        self.assertEqual(changed["status"], "INCOMPLETE_RECOVERY_OR_TELEMETRY_EVIDENCE")
        insufficient = Session(); insufficient.visibility_seconds = 180; insufficient.request["recipes"] = session.request["recipes"]
        with self.assertRaisesRegex(LIVE.LiveContractError, "observation_budget_below_verified_redrive_visibility_window"):
            self._direct_runner(insufficient, "F", experiment)._run_failure()
        self.assertEqual(insufficient.http_calls, [])
        self.assertEqual(insufficient.metric_reads, 0)

    def test_primary_keyboard_interrupt_keeps_secondary_close_failure_note(self):
        with tempfile.TemporaryDirectory() as temporary:
            output = Path(temporary); clock = lambda: 12.0
            class Session:
                def __init__(self): self.output = output; self.calls = 0
                def verify_identity(self): raise KeyboardInterrupt("operator interrupted")
                def close(self, primary_error=None):
                    self.primary = primary_error
                    raise OSError("mock close failure detail is omitted")
            session = Session()
            runner = LIVE.LiveRunner.__new__(LIVE.LiveRunner)
            runner.session = session; runner.clock = clock; runner.request = {"runId": "run-interrupt",
                "source": {"commit": "a"*40, "tree": "b"*40, "clean": True}, "dataset": {"manifestSha256": "c"*64},
                "cost": {"maximumRunCents": 0}, "bounds": {"maxBytes": 100_000}}
            runner._experiment = {"experimentId": "phase15-A"}; runner._phase = "A"
            runner._started = 10.0; runner._started_utc = "2026-11-24T00:00:00Z"
            runner._http_calls = 0; runner._attempts = 0; runner._rows = []; runner._telemetry = []
            runner._batch_attempts = []; runner._lock = threading.Lock()
            with self.assertRaises(KeyboardInterrupt) as raised:
                runner.run()
            self.assertIs(session.primary, raised.exception)
            self.assertTrue(any("secondary finalization close failure: OSError" in note
                for note in getattr(raised.exception, "__notes__", [])))
            raw = json.loads((output / "phase15-live-raw.json").read_text(encoding="utf-8"))
            self.assertEqual(raw["status"], "INTERRUPTED")

    def test_injected_adapter_designation_is_never_live_data(self):
        self.assertEqual("OFFLINE_MOCKED_LIVE_PATH", getattr(object(), "executionDesignation", "OFFLINE_MOCKED_LIVE_PATH"))




class HttpCellWindowTests(unittest.TestCase):
    def _runner(self, global_deadline=100.0):
        class Clock:
            now = 0.0
            def monotonic(self): return self.now
            def sleep(self, seconds): self.now += seconds
        clock = Clock()
        runner = LIVE.LiveRunner.__new__(LIVE.LiveRunner)
        runner.clock = clock.monotonic
        runner.sleep = clock.sleep
        runner._started = 0.0
        runner.request = {"bounds": {"maxDurationSeconds": 100, "maxCalls": 10, "maxRows": 10, "maxBytes": 100000}}
        runner.session = SimpleNamespace(budget=SimpleNamespace(deadline=global_deadline))
        runner._experiment = {"plan": {"seed": 41}, "queries": [{"queryId": "synthetic-query", "request": {}}]}
        runner._phase = "D"
        runner._rows = []
        runner._cell_timings = {}
        runner._lock = threading.Lock()
        runner._stop_admission = threading.Event()
        runner._guard = lambda **_kwargs: None
        return runner, clock

    def test_fast_answer_at_cap_still_observes_fixed_window_without_more_admissions(self):
        runner, clock = self._runner()
        admitted = []
        def fast_record(self, logical_id, query, mode, warmup):
            admitted.append(logical_id)
            row = {"queryId": query["queryId"], "completedMonotonic": clock.monotonic(), "logicalSuccess": True}
            with self._lock: self._rows.append(row)
            return row
        with patch.object(LIVE.LiveRunner, "_record_http", fast_record):
            rows = runner._http_cell("default", 1, 1, False, 10, 1, query_offset=0)
        timing = runner._cell_timings["default:1:1:measure"]
        self.assertEqual(len(admitted), 1)
        self.assertEqual(len(rows), 1)
        self.assertEqual(clock.monotonic(), 10.0)
        self.assertEqual(timing["observedIntervalSeconds"], 10.0)
        self.assertEqual(timing["admissionStopReason"], "request_cap_exhausted")
        self.assertTrue(timing["requestCapExhaustedBeforeDeadline"])
        self.assertTrue(timing["coverageComplete"])

    def test_stop_signal_does_not_wait_or_claim_complete_window(self):
        runner, clock = self._runner()
        admitted = []
        def stop_record(self, logical_id, query, mode, warmup):
            admitted.append(logical_id)
            row = {"queryId": query["queryId"], "completedMonotonic": clock.monotonic(), "logicalSuccess": False}
            with self._lock: self._rows.append(row)
            self._stop_admission.set()
            return row
        with patch.object(LIVE.LiveRunner, "_record_http", stop_record):
            runner._http_cell("default", 1, 1, False, 10, 5, query_offset=0)
        timing = runner._cell_timings["default:1:1:measure"]
        self.assertEqual(len(admitted), 1)
        self.assertEqual(clock.monotonic(), 0.0)
        self.assertEqual(timing["admissionStopReason"], "failure_stop")
        self.assertFalse(timing["coverageComplete"])

    def test_global_deadline_bounds_cap_exhaustion_wait(self):
        runner, clock = self._runner(global_deadline=3.0)
        def fast_record(self, logical_id, query, mode, warmup):
            row = {"queryId": query["queryId"], "completedMonotonic": clock.monotonic(), "logicalSuccess": True}
            with self._lock: self._rows.append(row)
            return row
        with patch.object(LIVE.LiveRunner, "_record_http", fast_record):
            runner._http_cell("default", 1, 1, False, 10, 1, query_offset=0)
        timing = runner._cell_timings["default:1:1:measure"]
        self.assertEqual(clock.monotonic(), 3.0)
        self.assertEqual(timing["observedIntervalSeconds"], 3.0)
        self.assertEqual(timing["admissionStopReason"], "global_deadline")
        self.assertFalse(timing["coverageComplete"])


class PhaseDQueryCoverageTests(unittest.TestCase):
    def _query_rows(self):
        rows = []
        for index in range(30):
            rows.append({"queryId": f"query-{index:02d}", "request": {
                "question": f"Synthetic profile question {index:02d}",
                "constraints": {"yearFrom": None, "yearTo": None, "topics": [], "institutions": [], "venues": []},
                "analysis": {"rankingMetric": "PUBLICATION_COUNT", "includeTeamSize": False,
                    "includeBridgeMetrics": False, "includeCommunities": False, "includePaths": False},
                "retrieval": {"graphLimit": 1, "vectorLimit": 1, "maxPathDepth": 1},
                "output": {"includeEvidence": True, "includeScores": False, "includeUncertainty": False},
                "mode": "asynchronous"}})
        digest = hashlib.sha256(LIVE._canonical(rows)).hexdigest()
        return LIVE._query_set(rows, digest)

    def _run(self, levels, request_cap, repetitions=3):
        self.assertEqual(Path(LIVE.__file__).resolve(), SOURCE.resolve(),
            "coverage test must execute the maintained materialized live_runner module")
        queries = self._query_rows()
        requested = {}
        requested_lock = threading.Lock()
        runner = LIVE.LiveRunner.__new__(LIVE.LiveRunner)
        runner.session = SimpleNamespace(budget=SimpleNamespace(deadline=1000.0))
        runner.request = {"actions": [], "bounds": {"maxCalls": 2000, "maxDurationSeconds": 1000}}
        runner._experiment = {"queries": queries, "actions": {"telemetry": "collect_metrics"},
            "plan": {"seed": 43, "concurrency": levels, "modes": ["default"], "repetitions": repetitions,
                "warmupSeconds": 1, "measurementSeconds": 1, "maxLogicalRequests": request_cap,
                "maxFailures": 1000, "maxPollsPerQuery": 1, "pollIntervalSeconds": 0}}
        runner._phase = "D"
        class Clock:
            now = 0.0
            def monotonic(self): return self.now
            def sleep(self, seconds): self.now += seconds
        clock = Clock()
        runner.clock = clock.monotonic
        runner.sleep = clock.sleep
        runner._started = 0.0
        runner.request["bounds"]["maxDurationSeconds"] = 1000
        runner.session.budget = SimpleNamespace(deadline=1000.0)
        runner._guard = lambda **_kwargs: None
        runner._lock = threading.Lock()
        runner._http_local = threading.local()
        runner._stop_admission = threading.Event()
        runner._rows = []
        runner._telemetry = []
        runner._failures = 0
        runner._cell_timings = {}
        metric_values = {name: 0 for name in LIVE._required_metrics("D")}
        runner._collect = lambda _label: {"values": metric_values, "missingMetrics": [], "samples": []}

        def fake_record(self, logical_id, query, mode, warmup):
            parts = logical_id.split(":")
            key = (mode, int(parts[2]))
            with requested_lock:
                requested.setdefault(key, []).append(query["queryId"])
            row = {"queryId": query["queryId"], "logicalId": logical_id, "mode": mode, "warmup": warmup,
                "logicalSuccess": True, "latencySeconds": 0.001, "completedMonotonic": 0.0,
                "retrievalStages": None}
            with self._lock:
                self._rows.append(row)
            return row

        with patch.object(LIVE.LiveRunner, "_record_http", fake_record):
            result = runner._run_http()
        return queries, requested, result

    def _assert_full_coverage(self, levels, request_cap, per_repetition):
        queries, requested, result = self._run(levels, request_cap)
        expected = {row["queryId"] for row in queries}
        self.assertEqual(sum(len(ids) for ids in requested.values()), request_cap)
        self.assertEqual(result["completedCellCount"], 12)
        for key in (("default", 1), ("default", 2), ("default", 3)):
            self.assertEqual(len(requested[key]), per_repetition, key)
            self.assertEqual(set(requested[key]), expected, key)

    def test_single_repetition_minimum_requests_all_30_ids_once(self):
        queries, requested, result = self._run([1, 2, 4, 8], 30, repetitions=1)
        expected = {row["queryId"] for row in queries}
        self.assertEqual(sum(len(ids) for ids in requested.values()), 30)
        self.assertEqual(result["completedCellCount"], 4)
        self.assertEqual(len(requested[("default", 1)]), 30)
        self.assertEqual(set(requested[("default", 1)]), expected)

    def test_adjusted_minimum_requests_all_30_ids_in_each_repetition(self):
        self._assert_full_coverage([1, 2, 4, 8], 90, 30)

    def test_historical_default_requests_all_30_ids_in_each_repetition(self):
        self._assert_full_coverage([1, 10, 50, 100], 966, 322)

if __name__ == "__main__":
    unittest.main()



