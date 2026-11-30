"""Small synthetic tests for the Phase 15 -> Phase 12 native archive wire."""
from __future__ import annotations

import base64
import hashlib
import importlib.util
import json
import sys
import threading
import unittest
from pathlib import Path

from experiments.phase15 import native_batch_archive as archive
from experiments.phase15 import live_runner

ROOT = Path(__file__).resolve().parents[3]
PHASE12 = ROOT / "scripts" / "phase12"
if str(PHASE12) not in sys.path:
    sys.path.insert(0, str(PHASE12))
import native_batch_receipt as producer


def _fixture_case(name):
    path = ROOT / "tests" / "aws_qualification_repair" / "test_native_batch_producer_adversarial.py"
    spec = importlib.util.spec_from_file_location("native_producer_fixture", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    case = module.NativeBatchProducerAdversarialTests(name)
    case.setUp()
    return case


class FakeMultiRootS3:
    def __init__(self, objects):
        self.objects = objects
        self.calls = []

    def list_object_versions(self, root, key_marker, version_id_marker, max_keys):
        rows = sorted(self.objects[root["rootId"]].items())
        start = 0 if key_marker is None else next(i for i, (key, _v) in enumerate(rows) if key == key_marker) + 1
        selected = rows[start:start + max_keys]
        truncated = start + len(selected) < len(rows)
        versions = []
        for key, (version, data) in selected:
            versions.append({"Key": key, "VersionId": version, "Size": len(data), "IsLatest": True,
                "ChecksumSHA256": base64.b64encode(hashlib.sha256(data).digest()).decode("ascii")})
        self.calls.append(("list", root["rootId"], key_marker, version_id_marker))
        return {"Versions": versions, "DeleteMarkers": [], "IsTruncated": truncated,
            "NextKeyMarker": selected[-1][0] if truncated else None,
            "NextVersionIdMarker": selected[-1][1][0] if truncated else None}

    def get_object(self, root, key, version_id):
        version, data = self.objects[root["rootId"]][key]
        self.calls.append(("get", root["rootId"], key, version_id))
        if version != version_id:
            raise ValueError("exact version mismatch")
        return data


class FakeNativeStepAdapter:
    def __init__(self, session, s3_adapter, bindings):
        self.session = session
        self.s3_adapter = s3_adapter
        self.bindings = bindings
    def list_object_versions(self, *args):
        return self.s3_adapter.list_object_versions(*args)
    def get_object(self, *args):
        return self.s3_adapter.get_object(*args)
    def materialize_verified_step_documents(self, native_root):
        records = {}
        for stage, step_id in (("hadoop", self.bindings["hadoop_step_id"]),
                               ("spark", self.bindings["spark_step_id"])):
            document = {"Step": {"Id": step_id, "Status": {"State": "COMPLETED"}}}
            raw = json.dumps(document, sort_keys=True, separators=(",", ":")).encode("utf-8")
            capture_dir = Path(self.session.output) / "aws-raw" / f"synthetic-call-{stage}"
            capture_dir.mkdir(parents=True, exist_ok=True)
            source = capture_dir / "stdout.redacted.json"
            receipt_path = capture_dir / "receipt.json"
            source.write_bytes(raw)
            receipt = {"schema": "scholarchain.aws-capture-receipt.v1", "operation": "emr:DescribeStep",
                "status": "PASS", "errorType": None, "redactedResponseSha256": hashlib.sha256(raw).hexdigest(),
                "rawResponseRetained": False}
            receipt_raw = json.dumps(receipt, sort_keys=True, separators=(",", ":")).encode("utf-8")
            receipt_path.write_bytes(receipt_raw)
            destination = Path(native_root) / "steps" / f"{stage}.json"
            destination.parent.mkdir(parents=True, exist_ok=True)
            destination.write_bytes(raw)
            records[stage] = {"stepId": step_id, "path": f"steps/{stage}.json", "bytes": len(raw),
                "sha256": hashlib.sha256(raw).hexdigest(), "captureReceiptPath": str(receipt_path),
                "captureReceiptSha256": hashlib.sha256(receipt_raw).hexdigest(),
                "sourceResponsePath": str(source), "sourceResponseSha256": hashlib.sha256(raw).hexdigest()}
        return {"schema": "scholarchain.session-completed-step-documents.v1",
            "clusterId": self.session.request["deployment"]["resources"]["emrClusterId"],
            "runId": self.bindings["run_id"], "jobRunIndex": self.bindings["job_run_index"],
            "stepDocuments": records}


class FakeCompletedSession:
    def __init__(self, adapter, output, *, run_id="run-fixture", cluster_id="j-CLUSTER1"):
        self.adapter = adapter
        self.bindings = None
        self.calls = 0
        self.output = Path(output)
        self.output.mkdir(parents=True, exist_ok=True)
        (self.output / "aws-raw").mkdir(parents=True, exist_ok=True)
        self.request = {"deployment": {"resources": {"emrClusterId": cluster_id}}}
        self.run_id = run_id
    def native_batch_adapter(self, **bindings):
        self.bindings = bindings
        pair = (bindings.get("hadoop_step_id"), bindings.get("spark_step_id"))
        index = bindings.get("job_run_index")
        if type(index) is not int or not 0 <= index <= 2 or pair != (f"step-h-{index}", f"step-s-{index}"):
            raise archive.NativeArchiveError("synthetic_session_step_pair_unverified")
        return FakeNativeStepAdapter(self, self.adapter, bindings)

    def read_counter_report(self, **_kwargs):
        return {"status": "OBSERVED", "objectSha256": "c" * 64, "measurements": {
            "job.MAP_INPUT_RECORDS": {"status": "OBSERVED", "value": 7},
            "job.REDUCE_OUTPUT_RECORDS": {"status": "OBSERVED", "value": 7},
            "job.MAP_TASKS": {"status": "OBSERVED", "value": 1},
            "job.REDUCE_TASKS": {"status": "OBSERVED", "value": 1},
            "job.SHUFFLE_BYTES": {"status": "OBSERVED", "value": 64}}}

    def read_spark_event_log(self, **_kwargs):
        return {"status": "COMPLETE", "applicationId": "application_1_0001", "eventCount": 1,
            "measurements": {"tasks": {"status": "OBSERVED", "value": 1},
                "failedTasks": {"status": "OBSERVED", "value": 0}}}


def _multi_root_spec(case, base):
    # This approved template is prospective: provider-assigned IDs are absent until
    # the guarded Session confirms the exact submitted Hadoop/Spark pair completed.
    case.plan["expectedStepIDs"] = {"hadoop": None, "spark": None}
    case.write_json(case.plan_path, case.plan)
    roots = [
        {"rootId": "source", "bucket": "source-fixture-bucket", "prefix": "fixture/source/",
         "pathPrefix": "source", "maxObjects": 10, "maxBytes": 250_000, "maxPages": 10,
         "pageSize": 3, "maxSeconds": 180, "listRecipeIndex": 0, "getRecipeIndex": 1},
        {"rootId": "hadoop", "bucket": "output-fixture-bucket", "prefix": "fixture/hadoop/",
         "pathPrefix": "hadoop", "maxObjects": 100, "maxBytes": 500_000, "maxPages": 100,
         "pageSize": 3, "maxSeconds": 180, "listRecipeIndex": 2, "getRecipeIndex": 3},
        {"rootId": "spark", "bucket": "output-fixture-bucket", "prefix": "fixture/spark/",
         "pathPrefix": "spark", "maxObjects": 100, "maxBytes": 500_000, "maxPages": 100,
         "pageSize": 3, "maxSeconds": 180, "listRecipeIndex": 4, "getRecipeIndex": 5},
        {"rootId": "steps", "bucket": "output-fixture-bucket", "prefix": "fixture/steps/",
         "pathPrefix": "steps", "maxObjects": 20, "maxBytes": 500_000, "maxPages": 20,
         "pageSize": 3, "maxSeconds": 180, "listRecipeIndex": 6, "getRecipeIndex": 7},
    ]
    roots_by_role = {item["pathPrefix"]: item for item in roots}
    objects = {item["rootId"]: {} for item in roots}
    direct_files = []
    for path in sorted(p for p in case.native.rglob("*") if p.is_file()):
        rel = path.relative_to(case.native).as_posix()
        if rel in {"steps/hadoop.json", "steps/spark.json"}:
            continue
        data = path.read_bytes()
        if rel in {"hadoop/input-manifest", "configs/hadoop.conf", "configs/spark.json"}:
            root = roots_by_role["source"]
            target_path = rel
        elif rel.startswith("hadoop/"):
            root = roots_by_role["hadoop"]
            target_path = rel[len("hadoop/"):]
        elif rel.startswith("spark/"):
            root = roots_by_role["spark"]
            target_path = rel[len("spark/"):]
        elif rel.startswith("steps/"):
            root = roots_by_role["steps"]
            target_path = rel[len("steps/"):]
        else:
            raise AssertionError("unexpected native fixture path: " + rel)
        key = root["prefix"] + target_path
        version = "v-" + hashlib.sha256((root["rootId"] + key).encode()).hexdigest()[:16]
        objects[root["rootId"]][key] = (version, data)
        if rel in {"hadoop/input-manifest", "configs/hadoop.conf", "configs/spark.json"}:
            direct_files.append({"rootId": root["rootId"], "path": rel, "key": key, "versionId": version,
                "bytes": len(data), "sha256": hashlib.sha256(data).hexdigest()})
    spec = {"schema": "scholarchain.native-roots-collection.v1", "runId": case.run,
        "executionId": case.execution, "sourceCommit": case.source["commit"],
        "candidateSha256": case.source["candidateSha256"], "inputManifestSha256": case.input_hash,
        "selectedRecordCount": 7, "roots": roots, "directFiles": direct_files,
        "bounds": {"maxObjects": 300, "maxBytes": 2_000_000, "maxPages": 300, "maxSeconds": 180,
            "pageSize": 3}, "planPath": str(case.plan_path),
        "planSha256": hashlib.sha256(case.plan_path.read_bytes()).hexdigest()}
    return spec, FakeMultiRootS3(objects)


class NativeBatchArchiveWireTests(unittest.TestCase):
    def test_runner_preflight_binds_each_root_to_its_exact_approved_recipe(self):
        case = _fixture_case("test_all_eleven_logical_relations_join_distinct_native_stage_bindings")
        try:
            spec, _ = _multi_root_spec(case, case.base)
            recipes = []
            for root in spec["roots"]:
                recipes.append({"action": "collect_emr", "service": "s3", "operation": "ListObjectVersions",
                    "parameters": {"bucket": root["bucket"], "prefix": root["prefix"], "maxKeys": root["pageSize"]},
                    "allowPageToken": True, "maxPages": root["maxPages"], "maxCalls": root["maxPages"]})
                recipes.append({"action": "collect_emr", "service": "s3", "operation": "GetObject",
                    "parameters": {"bucket": root["bucket"], "key": "$nativeBatch:" + root["rootId"]},
                    "maxCalls": root["maxObjects"]})
            for index, root in enumerate(spec["roots"]):
                root["listRecipeIndex"] = index * 2
                root["getRecipeIndex"] = index * 2 + 1
            row = {"runId": case.run, "executionId": case.execution, "sourceCommit": case.source["commit"],
                "candidateSha256": case.source["candidateSha256"], "inputManifestSha256": case.input_hash,
                "hadoopConfigSha256": case.hashes["hadoop"], "sparkConfigSha256": case.hashes["spark"],
                "outputBucket": "output-fixture-bucket", "hadoopOutputPrefix": "fixture/hadoop",
                "sparkOutputPrefix": "fixture/spark"}
            request = {"recipes": recipes, "bounds": {"maxRows": 300, "maxBytes": 2_000_000,
                "maxPages": 300, "timeoutSeconds": 180}}
            self.assertEqual(live_runner._validate_native_batch_matrix(request,
                {"nativeBatches": [spec]}, [row]), [spec])
            changed = json.loads(json.dumps(spec)); changed["roots"][1]["prefix"] = "other/run/"
            with self.assertRaisesRegex(live_runner.LiveContractError, "list_prefix_mismatch"):
                live_runner._validate_native_batch_matrix(request, {"nativeBatches": [changed]}, [row])
        finally:
            case.tearDown()

    def test_completed_phase15_pair_materializes_three_roots_and_real_eleven_contract_producer(self):
        case = _fixture_case("test_all_eleven_logical_relations_join_distinct_native_stage_bindings")
        try:
            spec, adapter = _multi_root_spec(case, case.base)
            template_before = case.plan_path.read_bytes()
            template_sha = hashlib.sha256(template_before).hexdigest()
            session = FakeCompletedSession(adapter, case.base / "session-output", run_id=case.run)
            result = archive.collect_completed_batch_run(session, spec, job_run_index=0,
                hadoop_step_id="step-h-0", spark_step_id="step-s-0", run_id=case.run,
                execution_id=case.execution, source_commit=case.source["commit"],
                candidate_sha256=case.source["candidateSha256"], native_root=session.output / "joined-native",
                archive=case.base / "archive", receipt=case.base / "receipt.json", producer=producer)
            self.assertEqual(result["status"], "COMPLETE_LOCAL_ARCHIVE")
            self.assertEqual(result["trust"], "IMPORTED_UNVERIFIED")
            self.assertEqual(result["logicalJobCount"], 11)
            self.assertEqual(case.plan_path.read_bytes(), template_before)
            self.assertEqual(hashlib.sha256(case.plan_path.read_bytes()).hexdigest(), template_sha)
            verified = result["derivedPlan"]["verifiedStepPlan"]
            derived_bytes = Path(verified["derivedPlanPath"]).read_bytes()
            derived_plan = json.loads(derived_bytes)
            self.assertEqual(derived_plan["expectedStepIDs"], {"hadoop": "step-h-0", "spark": "step-s-0"})
            self.assertEqual(verified["templatePlanSha256"], template_sha)
            self.assertEqual(verified["derivedPlanSha256"], hashlib.sha256(derived_bytes).hexdigest())
            self.assertEqual(verified["derivedPlanBytes"], len(derived_bytes))
            provenance = json.loads(Path(verified["provenancePath"]).read_bytes())
            self.assertEqual(provenance["verifiedStepIDs"], {"hadoop": "step-h-0", "spark": "step-s-0"})
            self.assertEqual(provenance["authority"], "guarded Session.native_batch_adapter accepted submitted and completed IDs")
            self.assertEqual({row["rootId"] for row in session.bindings["roots"]}, {"source", "hadoop", "spark", "steps"})
            self.assertEqual(json.loads((case.base / "receipt.json").read_text())["status"], "COMPLETE_LOCAL_ARCHIVE")
            self.assertTrue(any(call[0] == "list" and call[1] == "hadoop" for call in adapter.calls))
            self.assertTrue(any(call[0] == "get" and call[1] == "spark" for call in adapter.calls))
        finally:
            case.tearDown()

    def test_wrong_missing_unverified_and_swapped_ids_are_rejected_by_session_capability(self):
        case = _fixture_case("test_all_eleven_logical_relations_join_distinct_native_stage_bindings")
        try:
            spec, adapter = _multi_root_spec(case, case.base)
            template_before = case.plan_path.read_bytes()
            invalid_pairs = (("step-h-wrong", "step-s-0"), (None, "step-s-0"),
                ("step-h-unsubmitted", "step-s-0"), ("step-s-0", "step-h-0"))
            for index, (hadoop_id, spark_id) in enumerate(invalid_pairs):
                with self.subTest(pair=(hadoop_id, spark_id)):
                    with self.assertRaisesRegex(archive.NativeArchiveError, "synthetic_session_step_pair_unverified"):
                        archive.collect_completed_batch_run(FakeCompletedSession(adapter, case.base / f"reject-session-{index}", run_id=case.run), spec, job_run_index=0,
                            hadoop_step_id=hadoop_id, spark_step_id=spark_id, run_id=case.run,
                            execution_id=case.execution, source_commit=case.source["commit"],
                            candidate_sha256=case.source["candidateSha256"],
                            native_root=case.base / f"reject-native-{index}",
                            archive=case.base / f"reject-archive-{index}",
                            receipt=case.base / f"reject-receipt-{index}.json", producer=producer)
                    self.assertFalse((case.base / f"reject-native-{index}").exists())
                    self.assertFalse((case.base / f"reject-receipt-{index}.json").exists())
            self.assertEqual(case.plan_path.read_bytes(), template_before)
            self.assertEqual(adapter.calls, [])
        finally:
            case.tearDown()

    def test_actual_run_batch_hook_never_passes_without_three_complete_native_receipts(self):
        case = _fixture_case("test_all_eleven_logical_relations_join_distinct_native_stage_bindings")
        try:
            spec, adapter = _multi_root_spec(case, case.base)
            recipes = [{"action": "collect_emr", "service": "emr", "operation": "DescribeStep",
                "parameters": {"clusterId": "synthetic-cluster"}, "maxCalls": 10}]
            for action, operation, key in (
                    ("collect_emr", "HeadObject", "$counterOutput"), ("collect_emr", "GetObject", "$counterOutput"),
                    ("collect_emr", "HeadObject", "$sparkNativeManifest"), ("collect_emr", "GetObject", "$sparkNativeManifest"),
                    ("collect_emr", "HeadObject", "$sparkEventLog"), ("collect_emr", "GetObject", "$sparkEventLog")):
                for run_no in range(3):
                    recipes.append({"action": action, "service": "s3", "operation": operation,
                        "parameters": {"bucket": "output-fixture-bucket", "key": key, "runNo": run_no}, "maxCalls": 10})
            for run_no in range(3):
                for stage in ("hadoop", "spark"):
                    recipes.append({"action": "launch_emr", "service": "emr", "operation": "AddJobFlowSteps",
                        "parameters": {"stage": stage, "runNo": run_no}, "maxCalls": 1})
            row = {"runId": case.run, "executionId": case.execution, "sourceCommit": case.source["commit"],
                "candidateSha256": case.source["candidateSha256"], "inputManifestSha256": case.input_hash,
                "hadoopConfigSha256": case.hashes["hadoop"], "sparkConfigSha256": case.hashes["spark"],
                "hadoopSubmitRecipeIndex": 19, "sparkSubmitRecipeIndex": 20,
                "outputBucket": "output-fixture-bucket", "hadoopOutputPrefix": "fixture/hadoop",
                "sparkOutputPrefix": "fixture/spark"}
            rows = [dict(row, hadoopSubmitRecipeIndex=19 + 2 * i, sparkSubmitRecipeIndex=20 + 2 * i) for i in range(3)]
            runner = live_runner.LiveRunner.__new__(live_runner.LiveRunner)
            runner._phase = "A"; runner._experiment = {"plan": {"jobRuns": rows,
                "metricProjection": {}, "nativeBatches": [spec, spec, spec]}}
            runner.request = {"recipes": recipes, "bounds": {"maxPolls": 2, "timeoutSeconds": 1}}
            runner._batch_attempts = []; runner._telemetry = []; runner._stop_admission = threading.Event()
            runner._http_calls = 0; runner.sleep = lambda _seconds: None; runner._remaining = lambda: 10.0
            runner.session = FakeCompletedSession(adapter, case.base / "runner-output", run_id=case.run)
            telemetry_values = {"input_records": 7, "output_records": 7, "map_tasks": 1, "reduce_tasks": 1,
                "spark_tasks": 1, "shuffle_bytes": 64, "failures": 0, "requested_capacity": 1,
                "desired_capacity": 1, "provisioned_capacity": 1, "running_capacity": 1}
            def collect(label):
                row_result = {"label": label, "values": dict(telemetry_values), "samples": []}
                runner._telemetry.append(row_result)
                return row_result
            runner._collect = collect
            def call_recipe(index, overrides=None):
                recipe = recipes[index]
                if recipe["operation"] == "DescribeStep":
                    step_id = overrides["stepId"]
                    stage = "hadoop" if step_id.startswith("step-h-") else "spark"
                    started = "2026-01-01T00:00:00Z"; ended = "2026-01-01T00:00:01Z"
                    return {"Step": {"Status": {"State": "COMPLETED", "Timeline":
                        {"StartDateTime": started, "EndDateTime": ended}}}}
                stage = recipe["parameters"]["stage"]
                run_no = recipe["parameters"]["runNo"]
                return {"StepIds": [f"step-{stage[0]}-{run_no}"]}
            runner._call_recipe_index = call_recipe
            result = runner._run_batch()
            self.assertEqual(result["status"], "PASS_MEASUREMENTS")
            self.assertEqual([run["nativeBatchReceipt"]["logicalJobCount"] for run in result["runs"]], [11, 11, 11])
            self.assertTrue(all(run["nativeBatchReceipt"]["status"] == "COMPLETE_LOCAL_ARCHIVE" for run in result["runs"]))
            runner._batch_attempts = []; runner._telemetry = []; runner._stop_admission = threading.Event()
            runner.session = FakeCompletedSession(adapter, case.base / "no-adapter-output", run_id=case.run); runner.session.native_batch_adapter = None
            incomplete = runner._run_batch()
            self.assertEqual(incomplete["status"], "INCOMPLETE_NATIVE_BATCH_ARCHIVE_MISSING")
            self.assertTrue(all(run["nativeBatchReceipt"]["status"] == "INCOMPLETE_NATIVE_SESSION_ADAPTER_UNAVAILABLE"
                for run in incomplete["runs"]))
        finally:
            case.tearDown()

    def test_no_guarded_session_adapter_is_incomplete_not_a_pass(self):
        class MissingAdapter:
            pass
        case = _fixture_case("test_all_eleven_logical_relations_join_distinct_native_stage_bindings")
        try:
            spec, _ = _multi_root_spec(case, case.base)
            result = archive.collect_completed_batch_run(MissingAdapter(), spec, job_run_index=0,
                hadoop_step_id="step-h", spark_step_id="step-s", run_id=case.run,
                execution_id=case.execution, source_commit=case.source["commit"],
                candidate_sha256=case.source["candidateSha256"], native_root=case.base / "unused-native",
                archive=case.base / "unused-archive", receipt=case.base / "unused-receipt.json", producer=producer)
            self.assertEqual(result["status"], "INCOMPLETE_NATIVE_SESSION_ADAPTER_UNAVAILABLE")
            self.assertFalse((case.base / "unused-receipt.json").exists())
        finally:
            case.tearDown()

    def test_wrong_run_binding_is_rejected_before_any_archive_is_created(self):
        case = _fixture_case("test_all_eleven_logical_relations_join_distinct_native_stage_bindings")
        try:
            spec, adapter = _multi_root_spec(case, case.base)
            with self.assertRaisesRegex(archive.NativeArchiveError, "native_spec_run_source_binding_mismatch"):
                archive.collect_completed_batch_run(FakeCompletedSession(adapter, case.base / "wrong-session", run_id=case.run), spec, job_run_index=0,
                hadoop_step_id="step-h-0", spark_step_id="step-s-0", run_id="wrong-run",
                    execution_id=case.execution, source_commit=case.source["commit"],
                    candidate_sha256=case.source["candidateSha256"], native_root=case.base / "wrong-native",
                    archive=case.base / "wrong-archive", receipt=case.base / "wrong-receipt.json", producer=producer)
            self.assertFalse((case.base / "wrong-receipt.json").exists())
        finally:
            case.tearDown()

    def test_path_escape_and_root_budget_overrun_fail_before_listing(self):
        case = _fixture_case("test_all_eleven_logical_relations_join_distinct_native_stage_bindings")
        try:
            spec, adapter = _multi_root_spec(case, case.base)
            escaped = json.loads(json.dumps(spec)); escaped["directFiles"][0]["path"] = "../escape"
            with self.assertRaisesRegex(archive.NativeArchiveError, "native_archive_path_invalid"):
                archive.materialize_native_roots(escaped, adapter, case.base / "escape-native",
                    case.base / "escape-archive", case.base / "escape-receipt.json", producer)
            capped = json.loads(json.dumps(spec)); capped["roots"][1]["maxObjects"] = 301
            capped["bounds"]["maxObjects"] = 300
            with self.assertRaisesRegex(archive.NativeArchiveError, "native_collection_root_bounds_exceed_total"):
                archive.materialize_native_roots(capped, adapter, case.base / "cap-native",
                    case.base / "cap-archive", case.base / "cap-receipt.json", producer)
            self.assertEqual(adapter.calls, [])
        finally:
            case.tearDown()

    def test_model_and_window_fields_are_not_part_of_batch_collection_contract(self):
        case = _fixture_case("test_all_eleven_logical_relations_join_distinct_native_stage_bindings")
        try:
            spec, adapter = _multi_root_spec(case, case.base)
            for field, value in (("modelSha256", "0" * 64), ("windowId", "unapproved-window")):
                invalid = dict(spec); invalid[field] = value
                with self.assertRaisesRegex(archive.NativeArchiveError, "native_roots_spec_invalid"):
                    archive.materialize_native_roots(invalid, adapter, case.base / (field + "-native"),
                        case.base / (field + "-archive"), case.base / (field + "-receipt.json"), producer)
            self.assertEqual(adapter.calls, [])
        finally:
            case.tearDown()

    def test_partial_hadoop_inputs_cannot_be_promoted_to_complete_eleven(self):
        case = _fixture_case("test_all_eleven_logical_relations_join_distinct_native_stage_bindings")
        try:
            summary_path = case.native / "hadoop/summary.json"
            summary = json.loads(summary_path.read_text(encoding="utf-8"))
            summary["jobs"] = [row for row in summary["jobs"] if row["name"] != "normalize-orcid"]
            case.write_json(summary_path, summary)
            spec, adapter = _multi_root_spec(case, case.base)
            with self.assertRaisesRegex(archive.NativeArchiveError, "eleven_contracts_not_complete"):
                archive.collect_completed_batch_run(FakeCompletedSession(adapter, case.base / "partial-session", run_id=case.run), spec, job_run_index=0,
                    hadoop_step_id="step-h-0", spark_step_id="step-s-0", run_id=case.run,
                    execution_id=case.execution, source_commit=case.source["commit"],
                    candidate_sha256=case.source["candidateSha256"], native_root=(case.base / "partial-session") / "partial-native",
                    archive=case.base / "partial-archive", receipt=case.base / "partial-receipt.json", producer=producer)
            self.assertEqual(json.loads((case.base / "partial-receipt.json").read_text())["status"], "UNCERTAIN_LOCAL_ARCHIVE")
        finally:
            case.tearDown()


if __name__ == "__main__":
    unittest.main(verbosity=2)
