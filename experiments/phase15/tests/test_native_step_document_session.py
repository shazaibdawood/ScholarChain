"""Zero-AWS integration of the actual Session step-document capability."""
import importlib.util
import hashlib
import json
import sys
import tempfile
import threading
import time
import unittest
from datetime import datetime, timezone
from pathlib import Path

from test_native_batch_archive import _fixture_case, _multi_root_spec, FakeMultiRootS3, FakeCompletedSession, producer
from experiments.phase15 import native_batch_archive as archive

ROOT = Path(__file__).resolve().parents[3]
OPS_PATH = ROOT / "scripts" / "phase14" / "operations.py"
OPS_SPEC = importlib.util.spec_from_file_location("phase15_v06_operations_snapshot", OPS_PATH)
OPS = importlib.util.module_from_spec(OPS_SPEC)
OPS_SPEC.loader.exec_module(OPS)
sys.modules["scripts.phase14.operations"] = OPS


class CaptureOnlyAdapter:
    """Returns synthetic DescribeStep results through the actual native receipt writer."""
    def __init__(self, output, documents):
        self.output = Path(output)
        self.documents = documents
        self.calls = []
        self.publisher = OPS.RealAdapter.__new__(OPS.RealAdapter)
        self.publisher.output = self.output
        self.publisher._sequence_lock = threading.Lock()
        self.publisher._sequence = 0
    def bind(self, _allowed, _deadline):
        pass
    def aws(self, service, operation, parameters):
        self.calls.append((service, operation, dict(parameters)))
        result = self.documents[parameters["stepId"]]
        temporary = self.output / f"transport-{len(self.calls)}"
        capture = temporary / "capture" / "native"
        capture.mkdir(parents=True)
        (capture / "response.stdout").write_bytes(json.dumps(result, separators=(",", ":")).encode("utf-8"))
        (capture / "response.stderr").write_bytes(b"")
        return self.publisher._publish_capture(temporary, f"{service}:{operation}", result, None)


class S3FixtureOverlay:
    def __init__(self, session_adapter, s3_fixture):
        self.session_adapter = session_adapter
        self.s3_fixture = s3_fixture
    def list_object_versions(self, *args):
        return self.s3_fixture.list_object_versions(*args)
    def get_object(self, *args):
        return self.s3_fixture.get_object(*args)
    def materialize_verified_step_documents(self, native_root):
        return self.session_adapter.materialize_verified_step_documents(native_root)


class CollectorSessionFacade:
    def __init__(self, session, s3_fixture):
        self.session = session
        self.output = session.output
        self.request = session.request
        self.s3_fixture = s3_fixture
    def native_batch_adapter(self, **bindings):
        actual = self.session.native_batch_adapter(**bindings)
        return S3FixtureOverlay(actual, self.s3_fixture)


class NativeStepDocumentSessionTests(unittest.TestCase):
    def test_actual_session_capture_capability_to_collector_to_phase12_producer(self):
        case = _fixture_case("test_all_eleven_logical_relations_join_distinct_native_stage_bindings")
        try:
            spec, s3_fixture = _multi_root_spec(case, case.base)
            # Bind each S3 root to synthetic approved recipe indices after the DescribeStep recipe.
            recipes = [{"action": "collect_emr", "service": "emr", "operation": "DescribeStep",
                "parameters": {"clusterId": "j-CLUSTER1"}, "maxCalls": 2, "allowPageToken": False}]
            for index, root in enumerate(spec["roots"]):
                root["listRecipeIndex"] = 1 + index * 2
                root["getRecipeIndex"] = 2 + index * 2
                recipes.append({"action": "collect_emr", "service": "s3", "operation": "ListObjectVersions",
                    "parameters": {"bucket": root["bucket"], "prefix": root["prefix"], "maxKeys": root["pageSize"]},
                    "allowPageToken": True, "maxPages": root["maxPages"], "maxCalls": root["maxPages"]})
                recipes.append({"action": "collect_emr", "service": "s3", "operation": "GetObject",
                    "parameters": {"bucket": root["bucket"], "key": "$nativeBatch:" + root["rootId"]},
                    "maxCalls": root["maxObjects"], "allowPageToken": False})
            hadoop_id, spark_id = "s-native-h-01", "s-native-s-01"
            row = {"runId": case.run, "executionId": case.execution, "sourceCommit": case.source["commit"],
                "candidateSha256": case.source["candidateSha256"], "hadoopSubmitRecipeIndex": 20,
                "sparkSubmitRecipeIndex": 21, "inputManifestSha256": case.input_hash}
            request = {"runId": "outer-operation", "actions": ["collect_emr"], "recipes": recipes,
                "identity": {"account": "123456789012", "region": "us-east-2"},
                "deployment": {"resources": {"emrClusterId": "j-CLUSTER1"}},
                "experiment": {"experimentId": "phase15-A", "plan": {"jobRuns": [row], "nativeBatches": [spec]}},
                "bounds": {"maxCalls": 1000, "maxBytes": 2_000_000, "maxRows": 300,
                    "maxPages": 300, "maxDurationSeconds": 180, "timeoutSeconds": 1},
                "cost": {"ledgerSha256": "a"*64, "cutoffUtc": "2026-11-26T00:00:00Z",
                    "grossCeilingCents": 1, "reconciledGrossCents": 0, "residualReserveCents": 1,
                    "maximumRunCents": 1}}
            docs = {hadoop_id: {"Step": {"Id": hadoop_id, "Status": {"State": "COMPLETED"}}},
                spark_id: {"Step": {"Id": spark_id, "Status": {"State": "COMPLETED"}}}}
            with tempfile.TemporaryDirectory() as directory:
                output = Path(directory)
                aws = CaptureOnlyAdapter(output, docs)
                session = OPS.Session(request, {}, output, aws, time.monotonic() + 120,
                    {"emr:DescribeStep", "s3:ListObjectVersions", "s3:GetObject"}, time.monotonic,
                    lambda: datetime.now(timezone.utc))
                session._identity_result = {"account": "123456789012", "region": "us-east-2"}
                cluster = "j-CLUSTER1"
                session._submitted_steps[(cluster, hadoop_id)] = (row["hadoopSubmitRecipeIndex"], 0)
                session._submitted_steps[(cluster, spark_id)] = (row["sparkSubmitRecipeIndex"], 0)
                session.derived_ids[("emr:AddJobFlowSteps", cluster)] = {hadoop_id, spark_id}
                for step_id in (hadoop_id, spark_id):
                    response = session.aws("emr", "DescribeStep", {"clusterId": cluster, "stepId": step_id},
                        recipe_index=0)
                    self.assertEqual(response["Step"]["Status"]["State"], "COMPLETED")
                self.assertEqual(session._completed_steps, {(cluster, hadoop_id), (cluster, spark_id)})
                self.assertEqual(set(session._completed_step_captures), {(cluster, hadoop_id), (cluster, spark_id)})
                facade = CollectorSessionFacade(session, s3_fixture)
                native_root = output / "native-batches" / "run-01" / "native"
                result = archive.collect_completed_batch_run(facade, spec, job_run_index=0,
                    hadoop_step_id=hadoop_id, spark_step_id=spark_id, run_id=case.run,
                    execution_id=case.execution, source_commit=case.source["commit"],
                    candidate_sha256=case.source["candidateSha256"], native_root=native_root,
                    archive=output / "native-batches" / "run-01" / "archive",
                    receipt=output / "native-batches" / "run-01" / "receipt.json", producer=producer)
                self.assertEqual(result["status"], "COMPLETE_LOCAL_ARCHIVE")
                self.assertEqual(result["logicalJobCount"], 11)
                step_plan = result["derivedPlan"]["verifiedStepPlan"]
                self.assertEqual(json.loads(Path(step_plan["derivedPlanPath"]).read_bytes())["expectedStepIDs"],
                    {"hadoop": hadoop_id, "spark": spark_id})
                for stage, step_id in (("hadoop", hadoop_id), ("spark", spark_id)):
                    local_doc = json.loads((native_root / "steps" / f"{stage}.json").read_bytes())
                    self.assertEqual(local_doc["Step"]["Id"], step_id)
                    self.assertEqual(local_doc["Step"]["Status"]["State"], "COMPLETED")
                self.assertEqual(aws.calls, [("emr", "DescribeStep", {"clusterId": cluster, "stepId": hadoop_id}),
                    ("emr", "DescribeStep", {"clusterId": cluster, "stepId": spark_id})])
                self.assertFalse(any(key.endswith(("steps/hadoop.json", "steps/spark.json"))
                    for key in s3_fixture.objects["steps"]))
        finally:
            case.tearDown()


class VerifiedStepDocumentRejectionTests(unittest.TestCase):
    def _prepare(self, *, mutation=None):
        temp = tempfile.TemporaryDirectory()
        output = Path(temp.name)
        (output / "aws-raw").mkdir()
        session = FakeCompletedSession(FakeMultiRootS3({}), output, run_id="native-row-1")
        adapter = session.native_batch_adapter(job_run_index=0, hadoop_step_id="step-h-0",
            spark_step_id="step-s-0", run_id="native-row-1")
        root = output / "native"
        root.mkdir()
        if mutation == "missing_capability":
            adapter = FakeMultiRootS3({})
        else:
            inner = adapter
            class MutatingAdapter:
                def list_object_versions(self, *args): return inner.list_object_versions(*args)
                def get_object(self, *args): return inner.get_object(*args)
                def materialize_verified_step_documents(self, native_root):
                    bundle = inner.materialize_verified_step_documents(native_root)
                    record = bundle["stepDocuments"]["hadoop"]
                    if mutation == "unsafe_path":
                        record["sourceResponsePath"] = str(output.parent / "outside-response.json")
                    elif mutation == "receipt_hash":
                        record["captureReceiptSha256"] = "0"*64
                    elif mutation == "body_hash":
                        (Path(native_root) / "steps" / "hadoop.json").write_bytes(b"{}")
                    elif mutation == "state_mismatch":
                        source = Path(record["sourceResponsePath"])
                        doc = json.loads(source.read_bytes())
                        doc["Step"]["Status"]["State"] = "FAILED"
                        raw = json.dumps(doc, sort_keys=True, separators=(",", ":")).encode()
                        source.write_bytes(raw)
                        (Path(native_root) / "steps" / "hadoop.json").write_bytes(raw)
                        digest = hashlib.sha256(raw).hexdigest()
                        record["bytes"] = len(raw); record["sha256"] = digest
                        record["sourceResponseSha256"] = digest
                        receipt_path = Path(record["captureReceiptPath"])
                        receipt = json.loads(receipt_path.read_bytes())
                        receipt["redactedResponseSha256"] = digest
                        receipt_raw = json.dumps(receipt, sort_keys=True, separators=(",", ":")).encode()
                        receipt_path.write_bytes(receipt_raw)
                        record["captureReceiptSha256"] = hashlib.sha256(receipt_raw).hexdigest()
                    return bundle
            adapter = MutatingAdapter()
        return temp, output, root, session, adapter

    def test_missing_capability_and_unsafe_paths_fail_closed(self):
        for mutation, error in (("missing_capability", "capability_unavailable"),
                                ("unsafe_path", "path_outside_trusted_root")):
            with self.subTest(mutation=mutation):
                temp, output, root, _session, adapter = self._prepare(mutation=mutation)
                try:
                    with self.assertRaisesRegex(archive.NativeArchiveError, error):
                        archive._materialize_verified_step_documents(adapter, root, output,
                            "j-CLUSTER1", "native-row-1", 0, {"hadoop": "step-h-0", "spark": "step-s-0"})
                finally:
                    temp.cleanup()

    def test_body_receipt_hash_and_state_mismatches_fail_closed(self):
        for mutation, error in (("body_hash", "hash_mismatch"),
                                ("receipt_hash", "hash_mismatch"),
                                ("state_mismatch", "state_or_id_mismatch")):
            with self.subTest(mutation=mutation):
                temp, output, root, _session, adapter = self._prepare(mutation=mutation)
                try:
                    with self.assertRaisesRegex(archive.NativeArchiveError, error):
                        archive._materialize_verified_step_documents(adapter, root, output,
                            "j-CLUSTER1", "native-row-1", 0, {"hadoop": "step-h-0", "spark": "step-s-0"})
                finally:
                    temp.cleanup()


if __name__ == "__main__":
    unittest.main()
