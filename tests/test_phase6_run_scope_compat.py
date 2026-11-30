from __future__ import annotations

import hashlib
import importlib.util
import json
import shutil
import sys
import tempfile
import unittest
from pathlib import Path

CANDIDATE = Path(r"C:/s6lc261114/target/phase6-run-scope-helper-repair-20261127-01/candidate")
HOST_ROOT = Path(r"C:/Users/shaza/.codex/worktrees/emr-role-input-repair/s6lc261114")
INPUT_ROOT = Path(r"C:/s6lc261114/target/phase15-ab-runtime-inputs-2d70-20261127-01")
DEFINITION_ROOT = Path(r"C:/Users/shaza/.codex/worktrees/phase15-ab-manifests/s6lc261114/experiments/phase15/manifests")
FACTORY_PATH = CANDIDATE / "scripts/phase15/ab_request_factory.py"
HELPER_PATH = CANDIDATE / "scripts/phase6/emr/phase6_stage_submit_export.py"
OPS_PATH = CANDIDATE / "scripts/phase14/operations.py"
SYNTHETIC_BINDING_ROOT = Path(r"C:/s6lc261114/target/phase15-ab-current-factory-proof-owner-20261126-01/factory-v07/operation-id-preservation")
HELPER_SHA = "2270389b5626f75c0fb2de8b30b8330f0b6dce111c22f8fdec49ba036366970c"
HELPER_BYTES = 87_990
SELECTOR_SHA = "8cac24e0790e5506c316e564f6e3faf6783b4d2d4115a535ecc44a9eeb4cc0f2"


def sha(raw: bytes) -> str:
    return hashlib.sha256(raw).hexdigest()


def load_module(path: Path, name: str):
    spec = importlib.util.spec_from_file_location(name, path)
    if spec is None or spec.loader is None:
        raise RuntimeError(f"cannot import {path}")
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    spec.loader.exec_module(module)
    return module


class Phase6RunScopeCompatibilityTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.helper_bytes = HELPER_PATH.read_bytes()
        if (sha(cls.helper_bytes), len(cls.helper_bytes)) != (HELPER_SHA, HELPER_BYTES):
            raise RuntimeError("candidate helper differs from frozen source pin")
        cls.selector_bytes = (HOST_ROOT / "scripts/phase6/emr/phase6_pair_selector.py").read_bytes()
        if sha(cls.selector_bytes) != SELECTOR_SHA:
            raise RuntimeError("actual b398 selector differs from its maintained pin")
        cls.factory = load_module(FACTORY_PATH, "phase6_run_scope_factory_candidate")
        cls.packets = {}
        cls.definitions = {}
        for profile in ("A", "B"):
            cls.packets[profile] = json.loads((INPUT_ROOT / profile / "runtime-packet.json").read_text(encoding="utf-8"))
            # Model the coordinator-derived runtime packet after the successor helper
            # is published; static source packet history remains untouched.
            helper_ref = {
                "uri": f"s3://scholarchain-course-artifacts-001531385091/artifacts/phase15/native-ab-20261126-01/operational/sha256/{HELPER_SHA}/phase6_stage_submit_export.py",
                "versionId": f"SYNTHETIC-HELPER-{profile}", "sha256": HELPER_SHA, "bytes": HELPER_BYTES,
            }
            cls.packets[profile]["phase6RequestSkeleton"]["toolPins"]["helperSha256"] = HELPER_SHA
            cls.packets[profile]["phase6Binding"]["helperRef"] = helper_ref
            definition_path = DEFINITION_ROOT / f"phase15-{profile}-actual-definition.json"
            cls.definitions[profile] = json.loads(definition_path.read_text(encoding="utf-8"))
        cls._validation_temp = tempfile.TemporaryDirectory(prefix="phase6-helper-validator-")
        cls.validation_dir = Path(cls._validation_temp.name)
        cls.validation_helper_path = cls.validation_dir / "phase6_stage_submit_export.py"
        cls.validation_selector_path = cls.validation_dir / "phase6_pair_selector_pinned.py"
        cls.validation_helper_path.write_bytes(cls.helper_bytes)
        cls.validation_selector_path.write_bytes(cls.selector_bytes)
        cls.helper = load_module(cls.validation_helper_path, "phase6_run_scope_helper_candidate")
        cls.validated_docs = {}
        for profile in ("A", "B"):
            docs = cls.factory.build_phase_execution_documents(cls.packets[profile], cls.definitions[profile], {
                "future": {
                    "clusterId": "j-TEST0000000000000",
                    "expiresAtUtc": "2099-01-01T00:00:00Z",
                    "operationId": f"SYNTHETIC-NOAUTHORITY-{profile}",
                    "planSha256": "9d60" * 16,
                }
            })
            cls.validated_docs[profile] = docs["phase6Request"]
            cls.helper.validate_request(docs["phase6Request"])
            assert docs["phase6Request"]["toolPins"]["helperSha256"] == HELPER_SHA

    @classmethod
    def tearDownClass(cls):
        cls._validation_temp.cleanup()

    def test_actual_a_and_b_phase6_requests_pass_maintained_validator(self):
        for profile in ("A", "B"):
            with self.subTest(profile=profile):
                self.assertEqual(self.validated_docs[profile]["sourceCommit"], "b39882cdfda33d4b2427118b6f761293305afaa1")
                self.assertEqual(self.validated_docs[profile]["toolPins"]["helperSha256"], HELPER_SHA)

    def test_helper_sha_is_same_ops_enforced_pin(self):
        ops_text = OPS_PATH.read_text(encoding="utf-8")
        self.assertIn(f'PHASE6_STAGE_SUBMIT_HELPER_SHA256 = "{HELPER_SHA}"', ops_text)

    def test_docs_only_does_not_require_node_request_version_ids(self):
        packet = self.packets["A"]
        docs = self.factory.build_phase_execution_documents(packet, self.definitions["A"], {
            "future": {
                "clusterId": "j-TEST0000000000000",
                "expiresAtUtc": "2099-01-01T00:00:00Z",
                "operationId": "SYNTHETIC-DOCS-ONLY",
                "planSha256": "9d60" * 16,
            }
        })
        self.assertEqual(docs["phase6Request"]["toolPins"]["helperSha256"], HELPER_SHA)
        self.assertNotIn("phase6RequestVersionId", docs["phase6Request"])

    def test_final_binding_uses_required_successor_helper_ref(self):
        ops = load_module(OPS_PATH, "phase6_run_scope_ops_candidate")
        profile = "A"
        packet = self.packets[profile]
        run_id = packet["runId"]
        bindings = json.loads((SYNTHETIC_BINDING_ROOT / "bindings.json").read_text(encoding="utf-8"))
        bindings["authority"] = "SYNTHETIC_NONAUTHORITY"
        bindings["outerRequestShell"] = json.loads((SYNTHETIC_BINDING_ROOT / "shell.json").read_text(encoding="utf-8"))
        bindings["future"] = {
            "clusterId": "j-TEST0000000000000", "expiresAtUtc": "2099-01-01T00:00:00Z",
            "operationId": "SYNTHETIC-ONLY-A3", "planSha256": "9d60" * 16,
            "phase4RequestVersionId": "SYNTHETIC-P4-VERSION", "phase6RequestVersionId": "SYNTHETIC-P6-VERSION",
        }
        bindings["phase6HelperRef"] = self.packets[profile]["phase6Binding"]["helperRef"]
        bindings["nativePlanPathByRun"] = {run_id: str(self.validation_dir / "synthetic-native-plan.json")}
        bindings["sparkConfigTemplateRawByRun"] = {
            run_id: (INPUT_ROOT / profile / "phase6-config-template.json").read_bytes().decode("utf-8")}
        bindings["executionBindingTemplateRawByRun"] = {
            run_id: (INPUT_ROOT / profile / "execution-binding-template.json").read_bytes().decode("utf-8")}
        result = self.factory.build_requests(
            packet, self.definitions[profile], bindings, ops, mode="synthetic-noauthority")
        self.assertEqual(result["phase6Request"]["toolPins"]["helperSha256"], HELPER_SHA)
        row = result["request"]["experiment"]["plan"]["jobRuns"][0]
        args = result["request"]["recipes"][row["sparkSubmitRecipeIndex"]]["parameters"]["steps"][0]["HadoopJarStep"]["Args"]
        self.assertEqual(args[-2], "--binding-json")
        binding = json.loads(args[-1])
        self.assertEqual(binding["helperRef"], bindings["phase6HelperRef"])

    def test_derived_runtime_packet_binds_successor_helper_without_factory_changes(self):
        for profile in ("A", "B"):
            packet = self.packets[profile]
            self.assertEqual(packet["phase6RequestSkeleton"]["toolPins"]["helperSha256"], HELPER_SHA)
            self.assertEqual(packet["phase6Binding"]["helperRef"]["sha256"], HELPER_SHA)
            self.assertEqual(packet["phase6Binding"]["helperRef"]["bytes"], HELPER_BYTES)
            self.assertIn("SYNTHETIC-HELPER", packet["phase6Binding"]["helperRef"]["versionId"])

    def test_only_the_encoded_phase4_run_segment_is_special(self):
        req = self.validated_docs["A"]
        producer = req["phase4Outputs"]["producerRunId"]
        snapshot = req["phase4Outputs"]["snapshot"]
        safe_root = f"hdfs:///scholarchain/phase4/outputs/run={producer}/snapshot={snapshot}"
        self.helper._hdfs(safe_root)
        self.assertTrue(safe_root.endswith(f"/run={producer}/snapshot={snapshot}"))
        with self.assertRaises(self.helper.RequestError):
            self.helper._hdfs(f"hdfs:///scholarchain/phase6/run={req['runId']}/output", run_id=req["runId"])

    def test_wrong_phase4_producer_is_rejected(self):
        req = json.loads(json.dumps(self.validated_docs["A"]))
        req["phase4Outputs"]["producerRunId"] = self.validated_docs["B"]["phase4Outputs"]["producerRunId"]
        with self.assertRaises(self.helper.RequestError):
            self.helper.validate_request(req)

    def test_wrong_phase4_snapshot_suffix_is_rejected(self):
        req = json.loads(json.dumps(self.validated_docs["A"]))
        req["phase4Outputs"]["snapshot"] = "wrong-snapshot"
        with self.assertRaises(self.helper.RequestError):
            self.helper.validate_request(req)

    def test_phase4_output_traversal_is_rejected(self):
        req = json.loads(json.dumps(self.validated_docs["A"]))
        req["phase4Outputs"]["hadoopOutputRoot"] = req["phase4Outputs"]["hadoopOutputRoot"].replace("/outputs/", "/outputs/../")
        with self.assertRaises(self.helper.RequestError):
            self.helper.validate_request(req)

    def test_native_graph_hierarchy_must_match_exact_phase4_root(self):
        req = json.loads(json.dumps(self.validated_docs["A"]))
        req["phase4Outputs"]["nativeGraphRoot"] += "/alias"
        req["paths"]["nativeGraphRoot"] += "/alias"
        with self.assertRaises(self.helper.RequestError):
            self.helper.validate_request(req)

    def test_run_scoped_phase6_paths_still_reject_run_equals_alias(self):
        req = json.loads(json.dumps(self.validated_docs["A"]))
        req["paths"]["outputRoot"] = req["paths"]["outputRoot"].replace(req["runId"], f"run={req['runId']}")
        with self.assertRaises(self.helper.RequestError):
            self.helper.validate_request(req)


if __name__ == "__main__":
    unittest.main()
