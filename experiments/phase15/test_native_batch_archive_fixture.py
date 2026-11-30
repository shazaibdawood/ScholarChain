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

ROOT = Path(__file__).resolve().parents[2]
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


class FakeCompletedSession:
    def __init__(self, adapter):
        self.adapter = adapter
        self.bindings = None
        self.calls = 0
        self.output = None

    def native_batch_adapter(self, **bindings):
        self.bindings = bindings
        if not bindings["hadoop_step_id"].startswith("step-h-") or not bindings["spark_step_id"].startswith("step-s-"):
            raise AssertionError("completion IDs were not preserved")
        return self.adapter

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
    def test_template_derived_archive_requires_session_capability_before_native_reads(self):
        case = _fixture_case("test_all_eleven_logical_relations_join_distinct_native_stage_bindings")
        try:
            spec, adapter = _multi_root_spec(case, case.base)
            expected_authority = {"host": "host-source-commit", "app": case.source["commit"],
                "runId": case.run, "clusterId": "j-fixture", "planSha256": "c" * 64,
                "operation": "fixture-operation"}
            derived_inputs = {"schema": "scholarchain.phase6-validated-derived-inputs.v1",
                "receiptObject": {"bucket": "output-fixture-bucket", "key": "emr/run-fixture/input/phase6-derivation.json",
                    "versionId": "fixture-version", "sha256": "a" * 64, "bytes": 10},
                "receiptRawUtf8": "{}"}
            with self.assertRaisesRegex(archive.NativeArchiveError, "phase6_derived_session_capability_unavailable"):
                archive.materialize_native_roots(spec, adapter, case.base / "no-capability-native",
                    case.base / "no-capability-archive", case.base / "no-capability-receipt.json", producer,
                    derived_inputs=derived_inputs, expected_authority=expected_authority)
            self.assertEqual(adapter.calls, [])
            self.assertFalse((case.base / "no-capability-native").exists())
        finally:
            case.tearDown()

    def test_template_derived_collector_requires_outer_authority_before_adapter_creation(self):
        case = _fixture_case("test_all_eleven_logical_relations_join_distinct_native_stage_bindings")
        try:
            spec, adapter = _multi_root_spec(case, case.base)
            class SessionWithoutOuterAuthority(FakeCompletedSession):
                def native_batch_adapter(self, **_bindings):
                    raise AssertionError("adapter must not be constructed without trusted outer authority")
            session = SessionWithoutOuterAuthority(adapter)
            with self.assertRaisesRegex(archive.NativeArchiveError, "phase6_derived_expected_authority_invalid"):
                archive.collect_completed_batch_run(session, spec, job_run_index=0,
                    hadoop_step_id="step-h-0", spark_step_id="step-s-0", run_id=case.run,
                    execution_id=case.execution, source_commit=case.source["commit"],
                    candidate_sha256=case.source["candidateSha256"], native_root=case.base / "no-authority-native",
                    archive=case.base / "no-authority-archive", receipt=case.base / "no-authority-receipt.json",
                    producer=producer, derived_inputs={"schema": "scholarchain.phase6-validated-derived-inputs.v1"})
            self.assertEqual(adapter.calls, [])
            self.assertFalse((case.base / "no-authority-native").exists())
        finally:
            case.tearDown()

    def test_template_derived_archive_uses_actual_config_and_preserves_original_lineage(self):
        case = _fixture_case("test_all_eleven_logical_relations_join_distinct_native_stage_bindings")
        try:
            spec, base_adapter = _multi_root_spec(case, case.base)
            expected_authority = {"host": "host-source-commit", "app": case.source["commit"],
                "runId": case.run, "clusterId": "j-fixture", "planSha256": "c" * 64,
                "operation": "fixture-operation"}
            template_config = (case.native / "configs/spark.json").read_bytes()
            template_config_doc = json.loads(template_config)
            actual_config_doc = {**template_config_doc,
                "selectedQueries": [{"source": "researcher:actual-source", "target": "researcher:actual-target"}]}
            actual_config = json.dumps(actual_config_doc, sort_keys=True, separators=(",", ":"), ensure_ascii=True)
            actual_config_raw = actual_config.encode("utf-8")
            actual_config_sha = hashlib.sha256(actual_config_raw).hexdigest()
            template_spark_ref = next(item for item in spec["directFiles"] if item["path"] == "configs/spark.json")
            template_binding_doc = {"configSha256": template_spark_ref["sha256"],
                "executionId": case.execution, "runId": case.run, "sourceCommit": case.source["commit"],
                "candidateSha256": case.source["candidateSha256"], "inputManifestSha256": case.input_hash}
            template_binding_raw = json.dumps(template_binding_doc, sort_keys=True, separators=(",", ":"), ensure_ascii=True)
            actual_binding_doc = {**template_binding_doc, "configSha256": actual_config_sha}
            actual_binding_raw = json.dumps(actual_binding_doc, sort_keys=True, separators=(",", ":"), ensure_ascii=True)
            def raw_record(raw):
                data = raw.encode("utf-8")
                return {"rawUtf8": raw, "sha256": hashlib.sha256(data).hexdigest(), "bytes": len(data)}
            def template_record(raw, uri):
                item = raw_record(raw)
                return {**item, "uri": uri, "versionId": "fixture-template-v1"}
            native_manifest_key = next(key for key in base_adapter.objects["spark"] if key.endswith("manifests/native-execution.json"))
            native_manifest = json.loads(base_adapter.objects["spark"][native_manifest_key][1])
            native_manifest["binding"]["configSha256"] = actual_config_sha
            native_manifest_raw = json.dumps(native_manifest, sort_keys=True).encode("utf-8")
            version = base_adapter.objects["spark"][native_manifest_key][0]
            base_adapter.objects["spark"][native_manifest_key] = (version, native_manifest_raw)

            receipt = {"schema": "scholarchain.phase6-derived-inputs.v1",
                "authority": {"host": "host-source-commit", "app": case.source["commit"],
                    "runId": case.run, "clusterId": "j-fixture", "planSha256": "c" * 64,
                    "operation": "fixture-operation"},
                "templateConfig": template_record(template_config.decode("utf-8"), "s3://source-fixture-bucket/template/spark.json"),
                "templateExecutionBinding": template_record(template_binding_raw, "s3://source-fixture-bucket/template/binding.json"),
                "selectorSourceSha256": "1" * 64, "selectionPolicySha256": "2" * 64,
                "selectedPair": {"source": "researcher:actual-source", "target": "researcher:actual-target"},
                "phase4Outputs": {}, "actualConfig": raw_record(actual_config),
                "actualExecutionBinding": raw_record(actual_binding_raw),
                "jsonPathDiff": {"config": ["/selectedQueries"], "executionBinding": ["/configSha256"]}}
            receipt_raw = json.dumps(receipt, sort_keys=True, separators=(",", ":"), ensure_ascii=True)
            receipt_bytes = receipt_raw.encode("utf-8")
            receipt_ref = {"bucket": "output-fixture-bucket",
                "key": "fixture/export/input/phase6-derivation.json", "versionId": "actual-receipt-version-1",
                "sha256": hashlib.sha256(receipt_bytes).hexdigest(), "bytes": len(receipt_bytes)}
            derived_inputs = {"schema": "scholarchain.phase6-validated-derived-inputs.v1",
                "receiptObject": receipt_ref, "receiptRawUtf8": receipt_raw}

            class DerivedAdapter:
                def __init__(self):
                    self.derived_inputs = None
                    self.materialize_calls = []
                def list_object_versions(self, *args): return base_adapter.list_object_versions(*args)
                def get_object(self, *args): return base_adapter.get_object(*args)
                def materialize_validated_derived_inputs(self, native_root, *, expected_receipt_object, expected_receipt_sha256):
                    self.materialize_calls.append((expected_receipt_object, expected_receipt_sha256))
                    if self.derived_inputs != derived_inputs or expected_receipt_object != receipt_ref or expected_receipt_sha256 != receipt_ref["sha256"]:
                        raise AssertionError("derived receipt was not forwarded exactly")
                    native_root.mkdir(parents=True, exist_ok=False)
                    lineage = native_root / "lineage"; lineage.mkdir()
                    selected_pair_raw = (json.dumps(receipt["selectedPair"], sort_keys=True, separators=(",", ":"), ensure_ascii=True) + "\n").encode()
                    payloads = {"lineage/phase6-derivation.json": receipt_bytes,
                        "lineage/template-config.json": template_config,
                        "lineage/template-execution-binding.json": template_binding_raw.encode(),
                        "lineage/actual-execution-binding.json": actual_binding_raw.encode(),
                        "lineage/selected-pair.json": selected_pair_raw}
                    file_hashes = {}
                    for relative, data in payloads.items():
                        path = native_root / relative
                        path.write_bytes(data)
                        file_hashes[relative] = {"sha256": hashlib.sha256(data).hexdigest(), "bytes": len(data)}
                    return {"receiptObject": receipt_ref, "receiptSha256": receipt_ref["sha256"],
                        "actualConfig": raw_record(actual_config), "actualExecutionBinding": raw_record(actual_binding_raw),
                        "lineageFiles": file_hashes}

            adapter = DerivedAdapter()
            class DerivedSession(FakeCompletedSession):
                def native_batch_adapter(self, **bindings):
                    self.bindings = bindings
                    adapter.derived_inputs = bindings.get("derived_inputs")
                    return adapter
            session = DerivedSession(adapter)
            original_direct_refs = json.loads(json.dumps(spec["directFiles"]))
            template_plan_bytes = case.plan_path.read_bytes()
            original_template_plan = json.loads(template_plan_bytes)
            result = archive.collect_completed_batch_run(session, spec, job_run_index=0,
                hadoop_step_id="step-h-0", spark_step_id="step-s-0", run_id=case.run,
                execution_id=case.execution, source_commit=case.source["commit"],
                candidate_sha256=case.source["candidateSha256"], native_root=case.base / "derived-native",
                archive=case.base / "derived-archive", receipt=case.base / "derived-receipt.json",
                producer=producer, derived_inputs=derived_inputs, expected_authority=expected_authority)
            self.assertEqual(result["status"], "COMPLETE_LOCAL_ARCHIVE")
            self.assertEqual(session.bindings["derived_inputs"], derived_inputs)
            self.assertNotIn("expected_authority", session.bindings)
            self.assertEqual(spec["directFiles"], original_direct_refs)
            self.assertEqual(len(adapter.materialize_calls), 1)
            self.assertEqual((case.base / "derived-native/configs/spark.json").read_bytes(), actual_config_raw)
            self.assertEqual((case.base / "derived-native/lineage/native-template-spark-config.json").read_bytes(), template_config)
            self.assertEqual((case.base / "derived-native/lineage/template-native-batch-plan.json").read_bytes(), template_plan_bytes)
            self.assertEqual(case.plan_path.read_bytes(), template_plan_bytes)
            derived_plan = json.loads((case.base / "derived-native-batch-plan.json").read_text(encoding="utf-8"))
            self.assertEqual(derived_plan["stageConfigSha256"]["spark"], actual_config_sha)
            for key, value in original_template_plan.items():
                if key not in {"stageConfigSha256", "configGlobalSha256"}:
                    self.assertEqual(derived_plan[key], value)
            self.assertEqual(derived_plan["stageConfigSha256"]["hadoop"], original_template_plan["stageConfigSha256"]["hadoop"])
            capsule = {"schema": "scholarchain.native-config-capsule.v1", "stageConfigSha256": derived_plan["stageConfigSha256"]}
            self.assertEqual(derived_plan["configGlobalSha256"], hashlib.sha256(json.dumps(capsule, sort_keys=True).encode()).hexdigest())
            self.assertEqual(result["identity"]["runId"], case.run)
            self.assertEqual(result["identity"]["executionId"], case.execution)
            self.assertNotIn("versionId", result["derivedPlan"]["actualConfig"])
            raw_index = json.loads((case.base / "derived-archive/raw-native-index.json").read_text())
            self.assertNotIn("lineage/phase6-derivation.json", {entry["path"] for entry in raw_index["files"]})
            self.assertTrue((case.base / "native-batch-derivation-provenance.json").is_file())
        finally:
            case.tearDown()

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
            session = FakeCompletedSession(adapter)
            result = archive.collect_completed_batch_run(session, spec, job_run_index=0,
                hadoop_step_id="step-h-0", spark_step_id="step-s-0", run_id=case.run,
                execution_id=case.execution, source_commit=case.source["commit"],
                candidate_sha256=case.source["candidateSha256"], native_root=case.base / "joined-native",
                archive=case.base / "archive", receipt=case.base / "receipt.json", producer=producer)
            self.assertEqual(result["status"], "COMPLETE_LOCAL_ARCHIVE")
            self.assertEqual(result["trust"], "IMPORTED_UNVERIFIED")
            self.assertEqual(result["logicalJobCount"], 11)
            self.assertEqual({row["rootId"] for row in session.bindings["roots"]}, {"source", "hadoop", "spark", "steps"})
            self.assertEqual(json.loads((case.base / "receipt.json").read_text())["status"], "COMPLETE_LOCAL_ARCHIVE")
            self.assertTrue(any(call[0] == "list" and call[1] == "hadoop" for call in adapter.calls))
            self.assertTrue(any(call[0] == "get" and call[1] == "spark" for call in adapter.calls))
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
            runner.session = FakeCompletedSession(adapter); runner.session.output = case.base / "runner-output"
            runner.session.output.mkdir()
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
            runner.session = FakeCompletedSession(adapter); runner.session.native_batch_adapter = None
            runner.session.output = case.base / "no-adapter-output"; runner.session.output.mkdir()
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
                archive.collect_completed_batch_run(FakeCompletedSession(adapter), spec, job_run_index=0,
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
                archive.collect_completed_batch_run(FakeCompletedSession(adapter), spec, job_run_index=0,
                    hadoop_step_id="step-h-0", spark_step_id="step-s-0", run_id=case.run,
                    execution_id=case.execution, source_commit=case.source["commit"],
                    candidate_sha256=case.source["candidateSha256"], native_root=case.base / "partial-native",
                    archive=case.base / "partial-archive", receipt=case.base / "partial-receipt.json", producer=producer)
            self.assertEqual(json.loads((case.base / "partial-receipt.json").read_text())["status"], "UNCERTAIN_LOCAL_ARCHIVE")
        finally:
            case.tearDown()


if __name__ == "__main__":
    unittest.main(verbosity=2)
