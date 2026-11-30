"""Offline provenance and stale-runner refusal for private operator source bundles."""
from __future__ import annotations

import hashlib
import json
import shutil
import tempfile
import unittest
from pathlib import Path

from scripts.phase14 import operations as ops

ROOT = Path(__file__).resolve().parents[2]
LEGACY = ROOT / "tests" / "fixtures" / "legacy-private-operator-v1"
BASE_REPO = Path(r"C:\s6lc261114")


def _canonical_sha(value):
    return hashlib.sha256(json.dumps(value, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


def _external_bindings(**overrides):
    value = {"phase14OperatorSourceRevision": "1" * 40,
        "phase15RuntimeSourceRevision": "2" * 40,
        "operatorImageIndexDigest": "a" * 64,
        "operatorImagePlatformDigest": "b" * 64,
        "operatorImageQualificationStatus": "QUALIFIED",
        "operatorImageQualificationReceiptSha256": "c" * 64}
    value.update(overrides)
    return value


def _copy_runtime_tree(destination):
    manifest = json.loads((ROOT / "scripts/phase14/private_operator_source_manifest.json").read_text("utf-8"))
    for row in manifest["files"]:
        source = ROOT.joinpath(*row["path"].split("/"))
        target = destination.joinpath(*row["path"].split("/"))
        target.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(source, target)
    target_manifest = destination / "scripts/phase14/private_operator_source_manifest.json"
    target_manifest.parent.mkdir(parents=True, exist_ok=True)
    target_manifest.write_text(json.dumps(manifest, separators=(",", ":")), encoding="utf-8")
    return manifest, target_manifest


class PrivateOperatorRuntimeManifestTests(unittest.TestCase):
    def test_application_base_pins_qualified_8ed_image_platform_and_spark_artifact(self):
        manifest = json.loads((ROOT / "scripts/phase14/private_operator_source_manifest.json").read_text("utf-8"))
        app = manifest["applicationBase"]
        self.assertEqual(app["sourceRevision"], "8edcd46c5dde47e29226bbf38a9de9515f5ffea1")
        self.assertEqual(app["qualificationStatus"], "QUALIFIED")
        self.assertEqual(app["imageIndexDigest"], "729d7286bba8f3b21d21e619921bf7eae1b312c9a80144648090a1cded397ff8")
        self.assertEqual(app["imagePlatformDigest"], "dd9596a3911a34ab35caec1a71ae7d4e8be11165b5bfa3a2a66f4bc493c73bd0")
        self.assertEqual(app["jarSha256"], "f2864aaeff69f171f4ffdbd46965c9f89485beca96f3cc0ff57ba8949c3a3baf")
        self.assertEqual(app["baseRunnerSha256"], "f244f434778823f6c8785855a53ad4e82ff3cfb1310f3b8264d7ffd3a77e672c")

    def test_candidate_manifest_verifies_every_file_then_refuses_unqualified_binding(self):
        manifest_path = ROOT / "scripts/phase14/private_operator_source_manifest.json"
        manifest = json.loads(manifest_path.read_text("utf-8"))
        with self.assertRaisesRegex(ops.GateError, "external_source_bindings_required"):
            ops.verify_private_operator_source_manifest(ROOT, _canonical_sha(manifest),
                expected_application_source_revision="8edcd46c5dde47e29226bbf38a9de9515f5ffea1")

    def test_build_inventory_is_explicitly_nonqualifying_and_runtime_stays_strict(self):
        manifest = json.loads((ROOT / "scripts/phase14/private_operator_source_manifest.json").read_text("utf-8"))
        digest = _canonical_sha(manifest)
        result = ops.verify_private_operator_build_inventory(ROOT, digest,
            expected_application_source_revision="8edcd46c5dde47e29226bbf38a9de9515f5ffea1")
        self.assertEqual(result, {"status": "SOURCE_INVENTORY_VERIFIED_NOT_RUNTIME_QUALIFIED",
            "inventorySha256": digest, "applicationBaseSourceRevision": "8edcd46c5dde47e29226bbf38a9de9515f5ffea1",
            "fileCount": 10})
        with self.assertRaisesRegex(ops.GateError, "external_source_bindings_required"):
            ops.verify_private_operator_source_manifest(ROOT, digest,
                expected_application_source_revision="8edcd46c5dde47e29226bbf38a9de9515f5ffea1")
        with self.assertRaisesRegex(ops.GateError, "build_inventory_hash_required"):
            ops.verify_private_operator_build_inventory(ROOT, None)

    def test_build_inventory_rejects_tampered_or_missing_d1_runtime_source(self):
        manifest = json.loads((ROOT / "scripts/phase14/private_operator_source_manifest.json").read_text("utf-8"))
        digest = _canonical_sha(manifest)
        for missing in (False, True):
            with tempfile.TemporaryDirectory() as temporary:
                tree = Path(temporary)
                _copy_runtime_tree(tree)
                runner = tree / "experiments/phase15/live_runner.py"
                if missing:
                    runner.unlink()
                else:
                    runner.write_bytes(runner.read_bytes() + b"\n# tampered\n")
                expected = "runtime_file_missing" if missing else "runtime_file_hash_mismatch"
                with self.assertRaisesRegex(ops.GateError, expected):
                    ops.verify_private_operator_build_inventory(tree, digest,
                        expected_application_source_revision="8edcd46c5dde47e29226bbf38a9de9515f5ffea1")
                with self.assertRaisesRegex(ops.GateError, expected):
                    ops.verify_private_operator_source_manifest(tree, digest,
                        expected_application_source_revision="8edcd46c5dde47e29226bbf38a9de9515f5ffea1",
                        external_bindings=_external_bindings())

    def test_static_inventory_requires_independent_commits_and_qualified_image_receipt(self):
        manifest = json.loads((ROOT / "scripts/phase14/private_operator_source_manifest.json").read_text("utf-8"))
        self.assertNotIn("sourceRevision", manifest["sourceBindingKinds"])
        with self.assertRaisesRegex(ops.GateError, "external_source_bindings_required"):
            ops.verify_private_operator_source_manifest(ROOT, _canonical_sha(manifest),
                expected_application_source_revision="8edcd46c5dde47e29226bbf38a9de9515f5ffea1")
        with self.assertRaisesRegex(ops.GateError, "external_source_revision_invalid"):
            ops.verify_private_operator_source_manifest(ROOT, _canonical_sha(manifest),
                expected_application_source_revision="8edcd46c5dde47e29226bbf38a9de9515f5ffea1",
                external_bindings=_external_bindings(phase14OperatorSourceRevision=None))
        with self.assertRaisesRegex(ops.GateError, "image_not_qualified"):
            ops.verify_private_operator_source_manifest(ROOT, _canonical_sha(manifest),
                expected_application_source_revision="8edcd46c5dde47e29226bbf38a9de9515f5ffea1",
                external_bindings=_external_bindings(operatorImageQualificationStatus="CANDIDATE"))
        with self.assertRaisesRegex(ops.GateError, "application_source_revision_mismatch"):
            ops.verify_private_operator_source_manifest(ROOT, _canonical_sha(manifest),
                expected_application_source_revision="f" * 40, external_bindings=_external_bindings())
        with self.assertRaisesRegex(ops.GateError, "external_source_revision_invalid"):
            ops.verify_private_operator_source_manifest(ROOT, _canonical_sha(manifest),
                expected_application_source_revision="8edcd46c5dde47e29226bbf38a9de9515f5ffea1",
                external_bindings=_external_bindings(phase15RuntimeSourceRevision="unknown"))
        with self.assertRaisesRegex(ops.GateError, "external_image_binding_invalid"):
            ops.verify_private_operator_source_manifest(ROOT, _canonical_sha(manifest),
                expected_application_source_revision="8edcd46c5dde47e29226bbf38a9de9515f5ffea1",
                external_bindings=_external_bindings(operatorImagePlatformDigest=None))
        with self.assertRaisesRegex(ops.GateError, "source_content_hash_mismatch"):
            ops.verify_private_operator_source_manifest(ROOT, "f" * 64,
                expected_application_source_revision="8edcd46c5dde47e29226bbf38a9de9515f5ffea1",
                external_bindings=_external_bindings())

    def test_stale_8ed_runner_cannot_replace_the_selected_d1_native_collector_runtime(self):
        manifest = json.loads((ROOT / "scripts/phase14/private_operator_source_manifest.json").read_text("utf-8"))
        committed_runner = BASE_REPO / "experiments/phase15/live_runner.py"
        with tempfile.TemporaryDirectory() as temporary:
            tree = Path(temporary)
            for row in manifest["files"]:
                source = ROOT.joinpath(*row["path"].split("/"))
                target = tree.joinpath(*row["path"].split("/")); target.parent.mkdir(parents=True, exist_ok=True)
                shutil.copyfile(source, target)
            (tree / "scripts/phase14/private_operator_source_manifest.json").write_text(
                json.dumps(manifest, separators=(",", ":")), encoding="utf-8")
            (tree / "experiments/phase15/live_runner.py").write_bytes(committed_runner.read_bytes())
            with self.assertRaisesRegex(ops.GateError, "runtime_file_hash_mismatch"):
                ops.verify_private_operator_source_manifest(tree, _canonical_sha(manifest),
                    expected_application_source_revision=manifest["applicationBase"]["sourceRevision"],
                    external_bindings=_external_bindings())

    def test_committed_synthetic_bindings_accept_only_the_complete_finite_file_set(self):
        manifest = json.loads((ROOT / "scripts/phase14/private_operator_source_manifest.json").read_text("utf-8"))
        runtime_rows = {row["path"]: row["sha256"] for row in manifest["files"]}
        self.assertEqual(manifest["applicationBase"]["sourceRevision"], "8edcd46c5dde47e29226bbf38a9de9515f5ffea1")
        self.assertEqual(runtime_rows["experiments/phase15/live_runner.py"],
            "85d5c4a4a382b58f392405cc99df620cf6942b58a3d3e7afadc3b9dcbddde179")
        self.assertEqual(runtime_rows["experiments/phase15/native_batch_archive.py"],
            "1c9a11bd41038a428baf1f69449a2b8339a90e68c9591e4d99f586a81429f7e6")
        with tempfile.TemporaryDirectory() as temporary:
            tree = Path(temporary)
            for row in manifest["files"]:
                source = ROOT.joinpath(*row["path"].split("/"))
                target = tree.joinpath(*row["path"].split("/")); target.parent.mkdir(parents=True, exist_ok=True)
                shutil.copyfile(source, target)
            (tree / "scripts/phase14/private_operator_source_manifest.json").write_text(
                json.dumps(manifest, separators=(",", ":")), encoding="utf-8")
            digest = _canonical_sha(manifest)
            self.assertEqual(ops.verify_private_operator_source_manifest(tree, digest,
                expected_application_source_revision=manifest["applicationBase"]["sourceRevision"],
                external_bindings=_external_bindings()), digest)
            missing = json.loads(json.dumps(manifest)); missing["files"].pop()
            (tree / "scripts/phase14/private_operator_source_manifest.json").write_text(
                json.dumps(missing, separators=(",", ":")), encoding="utf-8")
            with self.assertRaisesRegex(ops.GateError, "runtime_file_set_invalid"):
                ops.verify_private_operator_source_manifest(tree, _canonical_sha(missing),
                    expected_application_source_revision=missing["applicationBase"]["sourceRevision"],
                    external_bindings=_external_bindings())

    def test_legacy_four_file_manifest_remains_verifiable_without_rewriting_its_packet(self):
        legacy_ops = LEGACY / "scripts/phase14/operations.py"
        spec = __import__("importlib.util", fromlist=["spec_from_file_location"]).spec_from_file_location(
            "legacy_private_operator_ops", legacy_ops)
        module = __import__("importlib.util", fromlist=["module_from_spec"]).module_from_spec(spec)
        spec.loader.exec_module(module)
        self.assertEqual(module.verify_private_operator_source_manifest(LEGACY),
            module.verify_private_operator_source_manifest(LEGACY))
        with self.assertRaisesRegex(ops.GateError, "source_inventory_v3_required"):
            ops.verify_private_operator_source_manifest(LEGACY,
                external_bindings=_external_bindings())


if __name__ == "__main__":
    unittest.main()
