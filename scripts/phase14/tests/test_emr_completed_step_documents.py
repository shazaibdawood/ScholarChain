from __future__ import annotations

import hashlib
import importlib.util
import json
import os
from pathlib import Path
import sys
import tempfile
import threading
import time
import unittest
from types import SimpleNamespace

OPS_PATH = Path(r"C:\s6lc261114\target\emr-capacity-collector-owner-20261126-01\capacity-unit-final-v05\payloads\scripts\phase14\operations.py")
OPS_SHA256 = "2dac0346faf4dce6dec2169c4dc42723bd5b471fb290a4fae82fe1d084b5c88a"
if hashlib.sha256(OPS_PATH.read_bytes()).hexdigest() != OPS_SHA256:
    raise RuntimeError("pinned Ops v05 source digest mismatch")
_spec = importlib.util.spec_from_file_location("ops_v05_completed_step_feature_test", OPS_PATH)
ops = importlib.util.module_from_spec(_spec)
sys.modules[_spec.name] = ops
_spec.loader.exec_module(ops)

CLUSTER = "j-SYNTHETIC"
HADOOP = "s-AAAA"
SPARK = "s-BBBB"


class _CaptureRunner:
    def __init__(self, root, **_kwargs):
        self.root = Path(root)


class _FakePublishedRealAdapter(ops.RealAdapter):
    """Fake only the bounded command response; exercise real adapter capture code."""
    def __init__(self, request, output, responses):
        self.request = request
        self.output = Path(output)
        self.responses = list(responses)
        self._allowed = {"emr:DescribeStep"}
        self._phase15_ab_host = False
        self.identity = request["identity"]
        self.aws_env = {}
        self.clock = time.monotonic
        self.integration = SimpleNamespace(BoundedCollectionRunner=_CaptureRunner)
        self._sequence_lock = threading.Lock()
        self._sequence = 0
        self.calls = []

    def _aws_read(self, key, parameters, runner):
        self.calls.append((key, dict(parameters)))
        if not self.responses:
            raise AssertionError("unexpected extra fake bounded read")
        value = self.responses.pop(0)
        runner.root.mkdir(parents=True, exist_ok=True)
        (runner.root / "response.stdout").write_bytes(json.dumps(value, sort_keys=True, separators=(",", ":")).encode("utf-8"))
        (runner.root / "response.stderr").write_bytes(b"")
        return value


def _roots_and_recipes():
    roots = []
    recipes = []
    for i, role in enumerate(("source", "hadoop", "spark", "steps")):
        root = {"rootId": role, "bucket": f"{role}-fixture-bucket", "prefix": f"fixture/{role}/",
                "pathPrefix": role, "maxObjects": 1, "maxBytes": 4096, "maxPages": 1,
                "pageSize": 1, "maxSeconds": 30, "listRecipeIndex": 2 * i, "getRecipeIndex": 2 * i + 1}
        roots.append(root)
        recipes.append({"action": "collect_emr", "service": "s3", "operation": "ListObjectVersions",
                        "parameters": {"bucket": root["bucket"], "prefix": root["prefix"], "maxKeys": 1},
                        "maxCalls": 1, "maxPages": 1, "allowPageToken": True})
        recipes.append({"action": "collect_emr", "service": "s3", "operation": "GetObject",
                        "parameters": {"bucket": root["bucket"], "key": "$nativeBatch:" + role},
                        "maxCalls": 1, "maxPages": 1, "allowPageToken": False})
    recipes.extend([
        {"action": "collect_emr", "service": "emr", "operation": "DescribeStep",
         "parameters": {"clusterId": CLUSTER}, "maxCalls": 1, "maxPages": 1, "allowPageToken": False},
        {"action": "collect_emr", "service": "emr", "operation": "DescribeStep",
         "parameters": {"clusterId": CLUSTER}, "maxCalls": 1, "maxPages": 1, "allowPageToken": False},
    ])
    bounds = {"maxObjects": 4, "maxBytes": 16384, "maxPages": 4, "maxSeconds": 30, "pageSize": 1}
    return roots, recipes, bounds


def _step(step_id, state="COMPLETED"):
    return {"Step": {"Id": step_id, "Name": "SYNTHETIC_NOAUTHORITY_" + step_id,
                      "Status": {"State": state}}}


class CompletedStepDocumentMaterializationTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory(prefix="emr-step-doc-capture-")
        self.base = Path(self.temp.name)
        self.output = self.base / "evidence"
        self.output.mkdir()
        self.native_root = self.output / "native-artifacts"
        self.native_root.mkdir()
        self.roots, self.recipes, self.bounds = _roots_and_recipes()
        self.row = {"runId": "run-synthetic-ab", "executionId": "exec-synthetic-ab",
                    "sourceCommit": "a" * 40, "candidateSha256": "b" * 64,
                    "hadoopSubmitRecipeIndex": 8, "sparkSubmitRecipeIndex": 9}
        native_spec = {"roots": self.roots, "bounds": self.bounds}
        self.request = {
            "runId": self.row["runId"],
            "identity": {"account": "001531385091", "region": "us-east-2"},
            "deployment": {"resources": {"emrClusterId": CLUSTER}},
            "actions": ["collect_emr"], "recipes": self.recipes,
            "bounds": {"maxCalls": 10, "maxBytes": 65536, "maxPages": 10, "maxRows": 10,
                       "maxConcurrency": 1, "maxPolls": 1, "timeoutSeconds": 10, "maxDurationSeconds": 60},
            "cost": {"ledgerSha256": "c" * 64, "cutoffUtc": "2026-11-26T00:00:00Z",
                     "grossCeilingCents": 100, "reconciledGrossCents": 0,
                     "residualReserveCents": 100, "maximumRunCents": 100},
            "experiment": {"plan": {"jobRuns": [self.row, dict(self.row, runId="run-other-row-1", executionId="exec-other-row-1"),
                                           dict(self.row, runId="run-other-row-2", executionId="exec-other-row-2")],
                               "nativeBatches": [native_spec, native_spec, native_spec]}},
            "dataset": {"snapshotIds": []},
        }
        responses = [_step(HADOOP), _step(SPARK)]
        self.real_adapter = _FakePublishedRealAdapter(self.request, self.output, responses)
        self.session = ops.Session(self.request, {}, self.output, self.real_adapter,
                                   time.monotonic() + 60, {"emr:DescribeStep"}, time.monotonic, lambda: 0)
        self.session._identity_result = {"Account": "001531385091", "Arn": "arn:aws:iam::001531385091:role/SYNTHETIC", "UserId": "SYNTHETIC"}
        for step_id, recipe_index in ((HADOOP, 8), (SPARK, 9)):
            self.session._submitted_steps[(CLUSTER, step_id)] = (recipe_index, 0)
            self.session.derived_ids.setdefault(("emr:AddJobFlowSteps", CLUSTER), set()).add(step_id)
        for step_id in (HADOOP, SPARK):
            self.session.aws("emr", "DescribeStep", {"clusterId": CLUSTER, "stepId": step_id},
                             recipe_index=8 if step_id == HADOOP else 9)
        self.adapter = self.session.native_batch_adapter(
            job_run_index=0, hadoop_step_id=HADOOP, spark_step_id=SPARK,
            run_id=self.row["runId"], execution_id=self.row["executionId"],
            source_commit=self.row["sourceCommit"], candidate_sha256=self.row["candidateSha256"],
            roots=self.roots, bounds=self.bounds)
        self.capture_hashes = {
            stage: self.session._completed_step_captures[(CLUSTER, step)]["evidence"]["sha256"]
            for stage, step in (("hadoop", HADOOP), ("spark", SPARK))}

    def tearDown(self):
        self.temp.cleanup()

    def _assert_no_step_outputs(self):
        step_dir = self.native_root / "steps"
        self.assertFalse(step_dir.exists() and any(step_dir.iterdir()))

    def test_positive_real_session_capture_and_zero_call_materialization(self):
        calls_before = len(self.real_adapter.calls)
        result = self.adapter.materialize_verified_step_documents(self.native_root)
        self.assertEqual(len(self.real_adapter.calls), calls_before)
        self.assertEqual(set(result["stepDocuments"]), {"hadoop", "spark"})
        for stage, step_id in (("hadoop", HADOOP), ("spark", SPARK)):
            item = result["stepDocuments"][stage]
            dest = self.native_root / item["path"]
            body = dest.read_bytes()
            self.assertEqual(hashlib.sha256(body).hexdigest(), item["sha256"])
            self.assertEqual(item["sha256"], self.capture_hashes[stage])
            self.assertEqual(json.loads(body)["Step"]["Id"], step_id)
            receipt = json.loads(Path(item["captureReceiptPath"]).read_bytes())
            self.assertEqual(receipt["operation"], "emr:DescribeStep")
            self.assertEqual(receipt["status"], "PASS")
            self.assertEqual(receipt["redactedResponseSha256"], item["sha256"])
            self.assertEqual(item["sourceResponseSha256"], item["sha256"])

    def test_wrong_row_and_unsubmitted_pair_refuse_before_any_write(self):
        with self.assertRaises(ops.GateError):
            self.session.native_batch_adapter(job_run_index=1, hadoop_step_id=HADOOP, spark_step_id=SPARK,
                run_id=self.row["runId"], execution_id=self.row["executionId"], source_commit=self.row["sourceCommit"],
                candidate_sha256=self.row["candidateSha256"], roots=self.roots, bounds=self.bounds)
        self._assert_no_step_outputs()
        self.session._submitted_steps.pop((CLUSTER, HADOOP))
        with self.assertRaises(ops.GateError):
            self.session.native_batch_adapter(job_run_index=0, hadoop_step_id=HADOOP, spark_step_id=SPARK,
                run_id=self.row["runId"], execution_id=self.row["executionId"], source_commit=self.row["sourceCommit"],
                candidate_sha256=self.row["candidateSha256"], roots=self.roots, bounds=self.bounds)
        self._assert_no_step_outputs()

    def test_swapped_steps_and_unfinished_step_refuse_before_any_write(self):
        with self.assertRaises(ops.GateError):
            self.session.native_batch_adapter(job_run_index=0, hadoop_step_id=SPARK, spark_step_id=HADOOP,
                run_id=self.row["runId"], execution_id=self.row["executionId"], source_commit=self.row["sourceCommit"],
                candidate_sha256=self.row["candidateSha256"], roots=self.roots, bounds=self.bounds)
        self._assert_no_step_outputs()
        unfinished = self.base / "unfinished-evidence"; unfinished.mkdir()
        response = _step(SPARK, "RUNNING")
        adapter = _FakePublishedRealAdapter(self.request, unfinished, [_step(HADOOP), response])
        sess = ops.Session(self.request, {}, unfinished, adapter, time.monotonic() + 60,
                           {"emr:DescribeStep"}, time.monotonic, lambda: 0)
        sess._identity_result = self.session._identity_result
        sess._submitted_steps = dict(self.session._submitted_steps)
        sess.derived_ids = {k:set(v) for k,v in self.session.derived_ids.items()}
        sess.aws("emr", "DescribeStep", {"clusterId": CLUSTER, "stepId": HADOOP}, recipe_index=8)
        sess.aws("emr", "DescribeStep", {"clusterId": CLUSTER, "stepId": SPARK}, recipe_index=9)
        with self.assertRaises(ops.GateError):
            sess.native_batch_adapter(job_run_index=0, hadoop_step_id=HADOOP, spark_step_id=SPARK,
                run_id=self.row["runId"], execution_id=self.row["executionId"], source_commit=self.row["sourceCommit"],
                candidate_sha256=self.row["candidateSha256"], roots=self.roots, bounds=self.bounds)
        self.assertFalse((unfinished / "native-artifacts" / "steps").exists())
        self._assert_no_step_outputs()

    def test_missing_capture_foreign_receipt_and_mutated_capture_refuse_atomically(self):
        self.session._completed_step_captures.pop((CLUSTER, SPARK))
        with self.assertRaises(ops.GateError): self.adapter.materialize_verified_step_documents(self.native_root)
        self._assert_no_step_outputs()

    def test_foreign_receipt_path_and_mutated_receipt_refuse_atomically(self):
        cached = self.session._completed_step_captures[(CLUSTER, SPARK)]
        evidence = cached["evidence"]
        original_receipt_path = evidence["result"]
        original = Path(original_receipt_path).read_bytes()
        foreign = self.base / "foreign-receipt.json"; foreign.write_bytes(original)
        evidence["result"] = str(foreign)
        with self.assertRaises(ops.GateError): self.adapter.materialize_verified_step_documents(self.native_root)
        self._assert_no_step_outputs()
        evidence["result"] = original_receipt_path
        receipt_path = Path(original_receipt_path)
        bad = json.loads(receipt_path.read_bytes()); bad["status"] = "FAIL"
        receipt_path.write_text(json.dumps(bad, sort_keys=True, separators=(",", ":")), encoding="utf-8")
        with self.assertRaises(ops.GateError): self.adapter.materialize_verified_step_documents(self.native_root)
        self._assert_no_step_outputs()

    def test_cached_original_response_hash_drift_refuses_with_unchanged_receipt_and_body(self):
        cached = self.session._completed_step_captures[(CLUSTER, SPARK)]
        evidence = cached["evidence"]
        receipt_path = Path(evidence["result"])
        response_path = Path(evidence["stdout"])
        receipt_before = receipt_path.read_bytes()
        response_before = response_path.read_bytes()
        evidence["originalSha256"] = "f" * 64
        self.assertEqual(receipt_path.read_bytes(), receipt_before)
        self.assertEqual(response_path.read_bytes(), response_before)
        with self.assertRaises(ops.GateError):
            self.adapter.materialize_verified_step_documents(self.native_root)
        self._assert_no_step_outputs()

    def test_receipt_file_hash_drift_refuses_with_cached_evidence_and_body_unchanged(self):
        cached = self.session._completed_step_captures[(CLUSTER, SPARK)]
        evidence_before = dict(cached["evidence"])
        receipt_path = Path(evidence_before["result"])
        response_path = Path(evidence_before["stdout"])
        response_before = response_path.read_bytes()
        receipt_doc = json.loads(receipt_path.read_bytes())
        receipt_doc["originalStderrSha256"] = "f" * 64
        receipt_path.write_bytes(json.dumps(receipt_doc, sort_keys=True, separators=(",", ":")).encode("utf-8") + b"\n")
        self.assertEqual(cached["evidence"], evidence_before)
        self.assertEqual(response_path.read_bytes(), response_before)
        with self.assertRaises(ops.GateError):
            self.adapter.materialize_verified_step_documents(self.native_root)
        self._assert_no_step_outputs()

    def test_mutated_body_and_preexisting_collision_refuse_before_any_new_write(self):
        cached = self.session._completed_step_captures[(CLUSTER, SPARK)]
        response_path = Path(cached["evidence"]["stdout"])
        original_body = response_path.read_bytes()
        response_path.write_text('{"Step":{"Id":"s-FOREIGN","Status":{"State":"COMPLETED"}}}', encoding="utf-8")
        with self.assertRaises(ops.GateError): self.adapter.materialize_verified_step_documents(self.native_root)
        self._assert_no_step_outputs()
        response_path.write_bytes(original_body)
        step_dir = self.native_root / "steps"; step_dir.mkdir()
        collision = step_dir / "hadoop.json"; collision.write_bytes(b"preserved-collision")
        with self.assertRaises(ops.GateError): self.adapter.materialize_verified_step_documents(self.native_root)
        self.assertEqual(collision.read_bytes(), b"preserved-collision")
        self.assertFalse((step_dir / "spark.json").exists())

    def test_symlink_capture_refuses_when_platform_allows_symlink_creation(self):
        cached = self.session._completed_step_captures[(CLUSTER, SPARK)]
        evidence = cached["evidence"]
        original = Path(evidence["stdout"])
        target = self.base / "outside-response.json"; target.write_bytes(original.read_bytes())
        link = self.base / "capture-link.json"
        try:
            os.symlink(target, link)
        except (OSError, NotImplementedError):
            self.skipTest("platform does not permit symlink creation for this account")
        evidence["stdout"] = str(link)
        with self.assertRaises(ops.GateError): self.adapter.materialize_verified_step_documents(self.native_root)
        self._assert_no_step_outputs()


if __name__ == "__main__":
    unittest.main()
