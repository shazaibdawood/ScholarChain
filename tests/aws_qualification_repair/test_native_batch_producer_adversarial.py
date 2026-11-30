"""Adversarial tests for native Hadoop/Spark archive production; offline fixtures only."""
import hashlib
import importlib
import importlib.util
import json
from pathlib import Path
import sys
import tempfile
import unittest
from unittest import mock

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "scripts/phase12"))


def load(name, path):
    spec = importlib.util.spec_from_file_location(name, ROOT / path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


batch = importlib.import_module("batch_execution")
producer = load("native_batch_producer", "scripts/phase12/native_batch_receipt.py")


class NativeBatchProducerAdversarialTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.base = Path(self.tmp.name)
        self.native = self.base / "native"
        for d in ("hadoop", "spark/manifests", "configs", "steps", "spark"):
            (self.native / d).mkdir(parents=True, exist_ok=True)
        self.run, self.execution = "run-fixture", "execution-fixture"
        self.input_bytes = b'{"selected":"dblp"}\n'
        self.input_hash = hashlib.sha256(self.input_bytes).hexdigest()
        (self.native / "hadoop/input-manifest").write_bytes(self.input_bytes)
        hcfg, scfg = b"hadoop.setting=one\n", b'{"sparkSetting":"two"}\n'
        self.assertNotEqual(hashlib.sha256(hcfg).hexdigest(), hashlib.sha256(scfg).hexdigest())
        (self.native / "configs/hadoop.conf").write_bytes(hcfg)
        (self.native / "configs/spark.json").write_bytes(scfg)
        self.hashes = {"hadoop": hashlib.sha256(hcfg).hexdigest(), "spark": hashlib.sha256(scfg).hexdigest()}
        self.source = {"commit": "a" * 40, "candidateSha256": "b" * 64}
        self.plan = {"schema": "scholarchain.native-batch-plan.v1", "runId": self.run,
                     "executionId": self.execution, "source": self.source,
                     "inputRawManifestSha256": self.input_hash, "stageConfigSha256": self.hashes,
                     "selectedRecordCount": 7,
                     "expectedStepIDs": {"hadoop": "step-h", "spark": "step-s"}}
        # The producer's global capsule is deterministic from stage-specific raw hashes.
        capsule = json.dumps({"schema": "scholarchain.native-config-capsule.v1",
                             "stageConfigSha256": self.hashes}, sort_keys=True).encode()
        self.plan["configGlobalSha256"] = hashlib.sha256(capsule).hexdigest()
        self.plan_path = self.base / "plan.json"
        self.write_json(self.plan_path, self.plan)
        jobs = []
        names = ["normalize-dblp", "normalize-openalex", "normalize-crossref", "normalize-orcid",
                 "exact-identifiers", "blocking", "candidates", "teams", "graph-export"]
        for i, name in enumerate(names):
            jobs.append({"name": name, "jobId": f"hjob-{i}", "status": "SUCCEEDED",
                         "counters": {"phase4": {"INPUT_RECORDS": 7 if i == 0 else 3 + i,
                                                     "ACCEPTED_RECORDS": 1}}})
        # Aggregate INPUT_RECORDS deliberately differs from selected DBLP records.
        self.write_json(self.native / "hadoop/summary.json", {
            "schemaVersion": 1, "runId": self.run, "status": "SUCCEEDED",
            "nativeBinding": {"sourceCommit": self.source["commit"],
                              "candidateSha256": self.source["candidateSha256"],
                              "inputManifestSha256": self.input_hash,
                              "configSha256": self.hashes["hadoop"],
                              "executionId": self.execution, "runId": self.run},
            "sourceCommit": self.source["commit"],
            "candidateSha256": self.source["candidateSha256"], "inputManifestSha256": self.input_hash,
            "configSha256": self.hashes["hadoop"], "executionId": self.execution,
            "jobs": jobs, "counters": {"INPUT_RECORDS": 80}})
        binding = {"sourceCommit": self.source["commit"], "candidateSha256": self.source["candidateSha256"],
                   "inputManifestSha256": self.input_hash, "configSha256": self.hashes["spark"],
                   "executionId": self.execution, "runId": self.run}
        run_rows = []
        # Every logical export uses the actual declared output directory; overlapping logical
        # contracts share the same native path and therefore the same bytes.
        all_names = sorted({n for _, outputs in batch.CONTRACTS.values() for n in outputs})
        for name in all_names:
            if name == "manifests/run.json":
                continue  # control file, not a DataFrame relation in Phase6IO.writeManifest
            if name == "load-manifests":
                p = self.native / "spark/load-manifests/manifest.json"
                p.parent.mkdir(parents=True, exist_ok=True)
                self.write_json(p, {"runId": self.run, "items": []})
                continue
            p = self.native / "spark" / name / "part-00000.parquet"
            p.parent.mkdir(parents=True, exist_ok=True)
            p.write_bytes(b"PAR1fixturePAR1")
            run_rows.append({"relation": name, "count": 1, "schema": {"type": "struct", "fields": []},
                             "location": f"file:/native/spark/{name}", "provenance": {"runId": self.run}})
        # The real control manifest exists separately and is not a relation row.
        self.write_json(self.native / "spark/manifests/run.json", {"runId": self.run, "relations": run_rows})
        native_rows = [
            {"relation": row["relation"], "schema": row["schema"],
             "location": row["location"], "groupId": f"phase6-native-{self.execution}-{self.run}-write:{row['relation']}",
             "jobIds": [100 + i], "jobStates": ["SUCCEEDED"], "state": "SUCCEEDED"}
            for i, row in enumerate(run_rows)
        ]
        actions = [{"groupId": f"phase6-native-{self.execution}-{self.run}-write:researchers",
                    "jobIds": [41], "jobStates": ["SUCCEEDED"], "state": "SUCCEEDED"}]
        self.write_json(self.native / "spark/manifests/native-execution.json", {
            "binding": binding, "runId": self.run, "applicationId": "app-fixture", "state": "SUCCEEDED",
            "actions": actions, "relations": native_rows})
        for stage, sid in (("hadoop", "step-h"), ("spark", "step-s")):
            self.write_json(self.native / f"steps/{stage}.json",
                            {"Step": {"Id": sid, "Status": {"State": "COMPLETED"}}})
        self.archive, self.receipt = self.base / "archive", self.base / "receipt.json"

    def tearDown(self):
        self.tmp.cleanup()

    @staticmethod
    def write_json(path, value):
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(value, sort_keys=True), encoding="utf-8")

    def produce(self):
        raw = self.plan_path.read_bytes()
        return producer.produce(self.native, self.plan_path, hashlib.sha256(raw).hexdigest(),
                                self.archive, self.receipt)

    def test_native_complete_fixture_derives_complete_closed_archive(self):
        """Fixture success is LOCAL_PROTOCOL_NOT_EMR evidence."""
        receipt = self.produce()
        self.assertEqual(receipt["status"], "COMPLETE_LOCAL_ARCHIVE")
        self.assertEqual(receipt["trust"], "IMPORTED_UNVERIFIED")
        self.assertEqual(len(receipt["logicalJobs"]), 11)
        self.assertEqual(set(receipt["nativeEvidence"]), {"hadoopNativeSummarySha256", "hadoopNativeSummary"})
        archived = {row["path"] for row in receipt["outputInventory"]}
        self.assertTrue(all(row["path"].startswith("output/") for row in receipt["outputInventory"]))
        self.assertTrue(any("load-manifests" in p for p in archived))
        self.assertTrue(any(p.endswith("manifests/run.json") for p in archived))
        self.assertNotIn("manifests/run.json", {r.get("relation") for r in
                                                   json.loads((self.native / "spark/manifests/run.json").read_text())["relations"]})

    def test_selected_count_uses_dblp_job_counter_not_source_aggregate(self):
        self.plan["selectedRecordCount"] = 80
        self.write_json(self.plan_path, self.plan)
        with self.assertRaises(batch.ProtocolError):
            self.produce()

    def test_stage_configs_are_bound_independently(self):
        self.plan["stageConfigSha256"]["hadoop"] = self.hashes["spark"]
        self.write_json(self.plan_path, self.plan)
        with self.assertRaises(batch.ProtocolError):
            self.produce()

    def test_uncertain_native_action_cannot_be_hidden_by_successful_relations(self):
        p = self.native / "spark/manifests/native-execution.json"
        doc = json.loads(p.read_text())
        doc["actions"][0]["jobStates"] = ["UNCERTAIN"]
        self.write_json(p, doc)
        receipt = self.produce()
        self.assertEqual(receipt["status"], "UNCERTAIN_LOCAL_ARCHIVE")

    def test_missing_native_relation_state_is_uncertain(self):
        p = self.native / "spark/manifests/run.json"
        doc = json.loads(p.read_text())
        relation = next(row for row in doc["relations"] if row["relation"] == "edges")
        self.assertEqual(set(relation), {"relation", "count", "schema", "location", "provenance"})
        p = self.native / "spark/manifests/native-execution.json"
        doc = json.loads(p.read_text())
        relation = next(row for row in doc["relations"] if row["relation"] == "edges")
        relation.pop("state")
        self.write_json(p, doc)
        receipt = self.produce()
        edge_output = next(row for row in receipt["logicalJobs"] if row["id"] == 2)
        self.assertEqual(edge_output["state"], "UNCERTAIN")

    def test_failed_overall_hadoop_summary_cannot_be_certified_complete(self):
        p = self.native / "hadoop/summary.json"
        doc = json.loads(p.read_text()); doc["status"] = "FAILED"
        self.write_json(p, doc)
        receipt = self.produce()
        self.assertNotEqual(receipt["status"], "COMPLETE_LOCAL_ARCHIVE")

    def test_missing_required_export_is_uncertain_without_fabricated_output(self):
        p = self.native / "spark/edges/part-00000.parquet"
        p.unlink()
        receipt = self.produce()
        self.assertIn(receipt["status"], ("UNCERTAIN_LOCAL_ARCHIVE", "PARTIAL_LOCAL_ARCHIVE"))
        self.assertFalse(any("spark/edges" in row["path"] for row in receipt["outputInventory"]))

    def test_failed_native_pipeline_does_not_invent_job_observation(self):
        p = self.native / "spark/manifests/native-execution.json"
        doc = json.loads(p.read_text())
        doc["state"] = "FAILED"
        doc["actions"] = []
        self.write_json(p, doc)
        receipt = self.produce()
        ids = {row["jobId"] for row in receipt["actualExecution"]["jobObservations"]}
        self.assertNotIn("hadoop-summary", ids)
        self.assertNotIn("native-execution-failure", ids)
        self.assertNotEqual(receipt["status"], "COMPLETE_LOCAL_ARCHIVE")

    def test_native_run_manifest_has_emitter_relation_shape_only(self):
        doc = json.loads((self.native / "spark/manifests/run.json").read_text())
        self.assertTrue(doc["relations"])
        for row in doc["relations"]:
            self.assertEqual(set(row), {"relation", "count", "schema", "location", "provenance"})

    def test_all_eleven_logical_relations_join_distinct_native_stage_bindings(self):
        receipt = self.produce()
        run = json.loads((self.native / "spark/manifests/run.json").read_text())
        native = json.loads((self.native / "spark/manifests/native-execution.json").read_text())
        run_names = {row["relation"] for row in run["relations"]}
        native_names = {row["relation"] for row in native["relations"]}
        expected = {name for _, outputs in batch.CONTRACTS.values() for name in outputs
                    if name not in ("manifests/run.json", "load-manifests")}
        self.assertEqual(run_names, expected)
        self.assertEqual(native_names, expected)
        self.assertEqual(len(receipt["logicalJobs"]), 11)
        self.assertTrue(all(row["state"] in ("SUCCEEDED", "COMPLETED")
                            for row in receipt["logicalJobs"]))
        self.assertNotIn("hadoop-summary", {row["jobId"] for row in receipt["actualExecution"]["jobObservations"]})
        self.assertNotIn("native-execution-failure", {row["jobId"] for row in receipt["actualExecution"]["jobObservations"]})
        self.assertEqual(native["binding"]["configSha256"], self.hashes["spark"])
        self.assertEqual(json.loads((self.native / "hadoop/summary.json").read_text())[
            "nativeBinding"]["configSha256"], self.hashes["hadoop"])
        self.assertEqual(native["binding"]["inputManifestSha256"], self.input_hash)

    def test_missing_controls_and_nonterminal_or_failed_emr_steps_are_not_complete(self):
        cases = (("hadoop/summary.json", "absent", None),
                 ("spark/manifests/run.json", "absent", None),
                 ("spark/manifests/native-execution.json", "absent", None),
                 ("steps/hadoop.json", "FAILED", "FAILED"),
                 ("steps/spark.json", "CANCELLED", "CANCELLED"),
                 ("steps/hadoop.json", "UNKNOWN", "UNKNOWN"))
        for index, (rel, mutation, expected_state) in enumerate(cases):
            with self.subTest(rel=rel, mutation=mutation):
                self.archive = self.base / f"archive-{index}"
                self.receipt = self.base / f"receipt-{index}.json"
                saved = (self.native / rel).read_bytes()
                path = self.native / rel
                if mutation == "absent":
                    path.unlink()
                else:
                    doc = json.loads(saved)
                    doc["Step"]["Status"]["State"] = mutation
                    self.write_json(path, doc)
                try:
                    receipt = self.produce()
                    self.assertNotEqual(receipt["status"], "COMPLETE_LOCAL_ARCHIVE")
                    if expected_state:
                        found = [row["state"] for row in receipt["actualExecution"]["jobObservations"]
                                 if row["kind"] == "EMR_STEP" and row["jobId"] == self.plan["expectedStepIDs"][
                                     "hadoop" if rel.endswith("hadoop.json") else "spark"]]
                        self.assertEqual(found, [expected_state])
                finally:
                    path.parent.mkdir(parents=True, exist_ok=True)
                    path.write_bytes(saved)

    def test_unknown_root_canary_is_never_opened_or_archived(self):
        canary = self.native / "must-not-read-canary.txt"
        canary.write_bytes(b"unknown native root content")
        original_open = Path.open
        def guarded_open(path, *args, **kwargs):
            if path == canary:
                raise AssertionError("unknown native root canary was opened")
            return original_open(path, *args, **kwargs)
        with mock.patch.object(Path, "open", guarded_open):
            receipt = self.produce()
        self.assertNotIn("must-not-read-canary.txt", {row["path"] for row in receipt["outputInventory"]})
        canary.unlink()

    def test_identical_produce_replay_returns_existing_receipt_without_rewrite(self):
        first = self.produce()
        receipt_bytes = self.receipt.read_bytes()
        replay = self.produce()
        self.assertEqual(replay, first)
        self.assertEqual(self.receipt.read_bytes(), receipt_bytes)

    def test_replay_with_changed_plan_refuses_without_overwriting_archive(self):
        self.produce()
        receipt_bytes = self.receipt.read_bytes()
        self.plan["selectedRecordCount"] += 1
        self.write_json(self.plan_path, self.plan)
        with self.assertRaises(batch.ProtocolError):
            self.produce()
        self.assertEqual(self.receipt.read_bytes(), receipt_bytes)

    def test_closed_native_inventory_raw_tamper_is_refused(self):
        self.produce()
        archived = self.archive / "native/spark/edges/part-00000.parquet"
        archived.write_bytes(b"tampered")
        with self.assertRaises(batch.ProtocolError):
            batch.archive_receipt(self.archive, self.receipt)

    def test_existing_archive_is_never_overwritten(self):
        self.archive.mkdir()
        marker = self.archive / "keep"
        marker.write_text("preserve")
        with self.assertRaises(batch.ProtocolError):
            self.produce()
        self.assertEqual(marker.read_text(), "preserve")

    def test_submission_api_refuses_unconditionally(self):
        with self.assertRaises(batch.ProtocolError):
            producer.protocol.refuse_submission()

    def test_missing_required_hadoop_stage_is_not_complete(self):
        path = self.native / "hadoop/summary.json"
        doc = json.loads(path.read_text())
        doc["jobs"] = [job for job in doc["jobs"] if job["name"] != "normalize-orcid"]
        self.write_json(path, doc)
        receipt = self.produce()
        self.assertNotEqual(receipt["status"], "COMPLETE_LOCAL_ARCHIVE")
        self.assertEqual(receipt["actualExecution"]["state"], "UNCERTAIN")

    def test_duplicate_or_unexpected_hadoop_stage_is_not_complete(self):
        for index, mutation in enumerate(("duplicate", "unexpected")):
            with self.subTest(mutation=mutation):
                path = self.native / "hadoop/summary.json"
                original = path.read_bytes()
                doc = json.loads(original)
                if mutation == "duplicate":
                    doc["jobs"].append(dict(next(j for j in doc["jobs"] if j["name"] == "normalize-orcid")))
                else:
                    doc["jobs"][0]["name"] = "not-a-required-stage"
                self.write_json(path, doc)
                self.archive = self.base / f"archive-stage-{index}"
                self.receipt = self.base / f"receipt-stage-{index}.json"
                try:
                    receipt = self.produce()
                    self.assertNotEqual(receipt["status"], "COMPLETE_LOCAL_ARCHIVE")
                finally:
                    path.write_bytes(original)

    def test_hadoop_job_without_observed_id_cannot_certify_complete(self):
        path = self.native / "hadoop/summary.json"
        doc = json.loads(path.read_text())
        doc["jobs"][0].pop("jobId")
        self.write_json(path, doc)
        receipt = self.produce()
        self.assertNotEqual(receipt["status"], "COMPLETE_LOCAL_ARCHIVE")
        ids = {row["jobId"] for row in receipt["actualExecution"]["jobObservations"]}
        self.assertNotIn("hadoop-summary", ids)
        self.assertNotIn("normalize-dblp", ids)

    def test_unknown_empty_spark_action_is_uncertain_without_fabricated_ids(self):
        path = self.native / "spark/manifests/native-execution.json"
        doc = json.loads(path.read_text())
        doc["actions"][0].update({"jobIds": [], "jobStates": [], "state": "UNKNOWN"})
        self.write_json(path, doc)
        receipt = self.produce()
        self.assertEqual(receipt["actualExecution"]["state"], "UNCERTAIN")
        self.assertNotEqual(receipt["status"], "COMPLETE_LOCAL_ARCHIVE")
        ids = {row["jobId"] for row in receipt["actualExecution"]["jobObservations"]}
        self.assertNotIn("native-execution-failure", ids)

    def test_failed_and_cancelled_empty_spark_actions_keep_terminal_outcome(self):
        for index, state in enumerate(("FAILED", "CANCELLED")):
            with self.subTest(state=state):
                path = self.native / "spark/manifests/native-execution.json"
                original = path.read_bytes()
                doc = json.loads(original)
                doc["actions"][0].update({"jobIds": [], "jobStates": [], "state": state})
                self.write_json(path, doc)
                self.archive = self.base / f"archive-action-{index}"
                self.receipt = self.base / f"receipt-action-{index}.json"
                try:
                    receipt = self.produce()
                    expected = "FAILED" if state == "FAILED" else "CANCELLED"
                    self.assertEqual(receipt["actualExecution"]["state"], expected)
                    self.assertNotEqual(receipt["status"], "COMPLETE_LOCAL_ARCHIVE")
                    self.assertEqual(receipt["actualExecution"]["jobObservations"], [
                        row for row in receipt["actualExecution"]["jobObservations"]
                        if row["kind"] != "SPARK_JOB" or row["jobId"] != ""
                    ])
                finally:
                    path.write_bytes(original)


if __name__ == "__main__":
    unittest.main(verbosity=2)
