"""Local-only CPU runtime staging and fail-closed production package tests."""
from __future__ import annotations

import json
import hashlib
import os
import runpy
import stat
from pathlib import Path
import tempfile
from types import SimpleNamespace
import unittest
from unittest import mock

from scripts.phase13 import common, production_runtime, runner, runtime

STAGER = runpy.run_path(str(Path(__file__).with_name("stage-local-cpu-runtime.py")))


class CpuRuntimePreflightTests(unittest.TestCase):
    def _docker_copy_stage(self, root: Path) -> set[str]:
        files = {
            "classes/edu/uic/Main.class": b"main-class",
            "lib/runtime.jar": b"runtime-jar",
            "model/weights.onnx": b"model-assets",
            "bin/worker.py": b"worker-script",
        }
        for relative, content in files.items():
            path = root / relative
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_bytes(content)
        return set(files)

    def test_production_docker_copy_directories_must_match_manifest_closure(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            manifest_paths = self._docker_copy_stage(root)
            runtime._verify_docker_copy_closure(root, manifest_paths)

            extra = root / "classes" / "unexpected.class"
            extra.write_bytes(b"unmanifested")
            with self.assertRaises(common.Failure):
                runtime._verify_docker_copy_closure(root, manifest_paths)
            extra.unlink()

            sensitive_name = root / "model" / "credentials.json"
            sensitive_name.write_bytes(b"placeholder secret-shaped file")
            with self.assertRaises(common.Failure):
                runtime._verify_docker_copy_closure(root, manifest_paths)
            sensitive_name.unlink()

            extra_dir = root / "bin" / "unmanifested-empty-directory"
            extra_dir.mkdir()
            with self.assertRaises(common.Failure):
                runtime._verify_docker_copy_closure(root, manifest_paths)
            extra_dir.rmdir()

            with mock.patch.object(runtime, "MAX_PRODUCTION_COPY_BYTES", 4), self.assertRaises(common.Failure):
                runtime._verify_docker_copy_closure(root, manifest_paths)

    def test_production_docker_copy_closure_rejects_symlinks(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            manifest_paths = self._docker_copy_stage(root)
            link = root / "classes" / "linked.class"
            try:
                link.symlink_to(root / "classes" / "edu" / "uic" / "Main.class")
            except (OSError, NotImplementedError) as exc:
                self.skipTest(f"symlink creation is unavailable: {type(exc).__name__}")
            with self.assertRaises(common.Failure):
                runtime._verify_docker_copy_closure(root, manifest_paths)

    def test_production_docker_copy_closure_rejects_symlink_at_safety_boundary(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            manifest_paths = self._docker_copy_stage(root)
            target = root / "classes" / "edu" / "uic" / "Main.class"
            real_lstat = Path.lstat

            def lstat_with_link(path):
                if path == target:
                    return SimpleNamespace(st_mode=stat.S_IFLNK, st_file_attributes=0)
                return real_lstat(path)

            with mock.patch.object(Path, "lstat", autospec=True, side_effect=lstat_with_link):
                with self.assertRaises(common.Failure):
                    runtime._verify_docker_copy_closure(root, manifest_paths)

    def test_cpu_runtime_installed_tree_must_match_install_manifest_closure(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            files = {
                "site-packages/pkg/module.py": b"module",
                "bin/python3.12": b"python",
                "share/zoneinfo/UTC": b"zone",
                "include/python.h": b"header",
            }
            for relative, content in files.items():
                path = root / relative
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_bytes(content)
            installed = set(files)
            limits = {"maximumRuntimeFiles": 20, "maximumExpandedRuntimeBytes": 1024}
            production_runtime._verify_installed_runtime_closure(root, installed, limits)

            extra = root / "site-packages" / "credential.json"
            extra.write_bytes(b"unmanifested")
            with self.assertRaises(ValueError):
                production_runtime._verify_installed_runtime_closure(root, installed, limits)
            extra.unlink()

            extra_dir = root / "share" / "unmanifested-empty-directory"
            extra_dir.mkdir()
            with self.assertRaises(ValueError):
                production_runtime._verify_installed_runtime_closure(root, installed, limits)
            extra_dir.rmdir()

    def test_absent_runtime_is_deferred_with_explicit_missing_inputs(self):
        with tempfile.TemporaryDirectory() as tmp:
            result = production_runtime.inspect_cpu_runtime(Path(tmp) / "python-runtime")
        self.assertEqual(result["status"], "DEFERRED_MISSING_PREREQUISITE")
        self.assertIn("complete pinned Linux/amd64 CPython 3.12 wheel closure", result["missing"])

    def test_authoritative_ledger_is_the_only_runtime_pin_source(self):
        pins, _ = production_runtime.load_ledger_pins()
        self.assertEqual(len(pins["pinnedWheelClosure"]), 29)
        self.assertEqual(pins["closureCounts"], {"total": 29, "direct": 3,
                                                  "additionalMetadataObservations": 26})
        self.assertEqual({row["name"] for row in pins["directPackages"]}, {"numpy", "onnxruntime", "tokenizers"})

    def test_old_crlf_ledger_snapshot_keeps_exact_raw_section_hash(self):
        current_raw = production_runtime.LEDGER_PATH.read_bytes()
        current_pins, current_sha = production_runtime.load_ledger_pins()
        current_worker = current_pins["pythonWorker"]["sha256"].encode("ascii")
        old_worker = b"fbd505d2fe9e131d35034e0bda2c884ac3b3ad31ab9af7bf85144d4a65279c62"
        old_raw = current_raw.replace(b"\r\n", b"\n").replace(b"\n", b"\r\n").replace(current_worker, old_worker)
        with tempfile.TemporaryDirectory() as tmp:
            old_ledger = Path(tmp) / "old-ledger.md"
            old_ledger.write_bytes(old_raw)
            old_pins, old_sha = production_runtime.load_ledger_pins(old_ledger, verify_worker_source=False)
            self.assertNotEqual(old_sha, current_sha)
            begin = b"<!-- BEGIN SCHOLARCHAIN_PHASE13_PRODUCTION_RUNTIME_PINS_V1 -->"
            end = b"<!-- END SCHOLARCHAIN_PHASE13_PRODUCTION_RUNTIME_PINS_V1 -->"
            raw_section = old_raw[old_raw.index(begin) + len(begin):old_raw.index(end)]
            self.assertIn(b"\r\n", raw_section)
            self.assertEqual(old_sha, hashlib.sha256(raw_section).hexdigest())
            self.assertEqual(old_pins["pythonWorker"]["sha256"], old_worker.decode("ascii"))
            old_compare = json.loads(json.dumps(old_pins))
            new_compare = json.loads(json.dumps(current_pins))
            old_compare["pythonWorker"]["sha256"] = new_compare["pythonWorker"]["sha256"] = "worker-sha"
            self.assertEqual(old_compare, new_compare)

    def test_offline_rebind_copies_stage_and_changes_only_source_metadata(self):
        old_sha, new_sha = "1" * 64, "2" * 64
        old_pins = {"schema": "scholarchain.phase13.production-runtime-pins.v1",
                    "pythonWorker": {"path": "scripts/phase13/local_minilm_worker.py", "sha256": "a" * 64},
                    "runtimeLimits": {"maximumRuntimeFiles": 20, "maximumExpandedRuntimeBytes": 4096,
                                      "maximumWheelhouseBytes": 2048, "maximumMetadataBytes": 1024,
                                      "maximumArtifactBytes": 1024, "maximumDownloadSeconds": 300},
                    "pinnedWheelClosure": []}
        new_pins = json.loads(json.dumps(old_pins))
        new_pins["pythonWorker"]["sha256"] = "b" * 64
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            source_root = root / "current-source"
            (source_root / "target" / "phase13-production").mkdir(parents=True)
            (source_root / "docs").mkdir()
            old_stage = root / "old-stage"
            old_stage.mkdir()
            stage_files = {"requirements.lock": b"numpy==2.4.1 --hash=sha256:fixture\n",
                           "offline-install-manifest.json": b'{"files":[]}\n',
                           "acquisition.log": b'{"kind":"wheel"}\n',
                           "wheels/fixture.whl": b"wheel-bytes",
                           "site-packages/pkg.py": b"installed-bytes",
                           "bin/python": b"binary",
                           "share/zoneinfo/UTC": b"zone",
                           "include/python.h": b"header"}
            for relative, payload in stage_files.items():
                path = old_stage / relative
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_bytes(payload)
            manifest = {
                "schema": "scholarchain.phase13.local-cpu-runtime-manifest.v1",
                "platform": "linux/amd64", "python": {}, "directPackages": [],
                "pinsSource": {"path": "docs/dependency-ledger.md", "sectionSchema": old_pins["schema"],
                               "sectionSha256": old_sha},
                "runtimeLimits": {}, "pinSelection": "fixture", "completePinnedTransitiveClosure": True,
                "closureSource": "fixture", "hostMetadataObservations": [],
                "requirementsLock": {}, "offlineInstallation": {}, "acquisitionLog": {},
                "totalWheelBytes": 0, "wheelLimitBytes": 0, "wheels": [],
            }
            manifest_path = old_stage / "manifest.json"
            manifest_path.write_text(json.dumps(manifest, sort_keys=True) + "\n", encoding="utf-8")
            old_ledger = root / "old-ledger.md"
            new_ledger = source_root / "docs" / "dependency-ledger.md"
            old_ledger.write_bytes(b"old ledger bytes")
            new_ledger.write_bytes(b"new ledger bytes")
            output_stage = source_root / "target" / "phase13-production" / "python-runtime"
            receipt_path = root / "evidence" / "rebind-receipt.json"
            receipt_path.parent.mkdir()
            calls = []

            def pins_loader(path=None, *, verify_worker_source=True):
                calls.append((Path(path) if path is not None else None, verify_worker_source))
                return (old_pins, old_sha) if Path(path) == old_ledger else (new_pins, new_sha)

            def inspect(stage, *, ledger_path=None, verify_worker_source=True):
                digest = old_sha if Path(ledger_path) == old_ledger else new_sha
                return {"status": "READY", "pinsSectionSha256": digest,
                        "manifestSha256": hashlib.sha256((Path(stage) / "manifest.json").read_bytes()).hexdigest(),
                        "wheelCount": 1, "wheelBytes": 11, "expandedBytes": 25}

            with mock.patch.object(production_runtime, "ROOT", source_root), \
                    mock.patch.object(production_runtime, "LEDGER_PATH", new_ledger), \
                    mock.patch.object(production_runtime, "load_ledger_pins", side_effect=pins_loader), \
                    mock.patch.object(production_runtime, "inspect_cpu_runtime", side_effect=inspect):
                receipt = production_runtime.rebind_cpu_runtime_stage(
                    old_stage, old_ledger, output_stage, receipt_path, current_ledger=new_ledger)

            self.assertEqual(receipt["status"], "DERIVED_CURRENT_SOURCE_METADATA_ONLY")
            self.assertEqual(receipt["derivationKind"], "WORKER_SOURCE_HASH_ONLY")
            self.assertEqual(receipt["changedStagePath"], "manifest.json")
            self.assertEqual(calls, [(old_ledger, False), (new_ledger, True)])
            self.assertEqual(json.loads(manifest_path.read_text())["pinsSource"]["sectionSha256"], old_sha)
            derived_manifest = json.loads((output_stage / "manifest.json").read_text())
            self.assertEqual(derived_manifest["pinsSource"]["sectionSha256"], new_sha)
            for relative, payload in stage_files.items():
                self.assertEqual((output_stage / relative).read_bytes(), payload)
            self.assertEqual(json.loads(receipt_path.read_text()), receipt)

    def test_offline_rebind_rejects_unrelated_pin_changes_before_copy(self):
        old_pins = {"pythonWorker": {"path": "scripts/phase13/local_minilm_worker.py", "sha256": "a" * 64},
                    "runtimeLimits": {"value": 1}, "pinnedWheelClosure": []}
        new_pins = json.loads(json.dumps(old_pins))
        new_pins["runtimeLimits"]["value"] = 2
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            source_root = root / "current-source"
            (source_root / "target").mkdir(parents=True)
            (source_root / "docs").mkdir()
            old_stage = root / "old-stage"
            old_stage.mkdir()
            old_ledger, new_ledger = root / "old.md", source_root / "docs" / "dependency-ledger.md"
            old_ledger.write_text("old", encoding="utf-8")
            new_ledger.write_text("new", encoding="utf-8")
            output = source_root / "target" / "phase13-production" / "python-runtime"
            receipt = root / "receipt.json"
            with mock.patch.object(production_runtime, "ROOT", source_root), \
                    mock.patch.object(production_runtime, "LEDGER_PATH", new_ledger), \
                    mock.patch.object(production_runtime, "load_ledger_pins",
                                   side_effect=[(old_pins, "1" * 64), (new_pins, "2" * 64)]):
                with self.assertRaisesRegex(ValueError, "differ outside pythonWorker.sha256"):
                    production_runtime.rebind_cpu_runtime_stage(old_stage, old_ledger, output, receipt,
                                                                current_ledger=new_ledger)
            self.assertFalse(output.exists())
            self.assertFalse(receipt.exists())

    def test_stage_helper_rebind_command_bypasses_acquisition(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            source = root / "source"
            (source / "target").mkdir(parents=True)
            (source / "docs").mkdir()
            ledger = root / "old-ledger.md"
            current_ledger = source / "docs" / "dependency-ledger.md"
            receipt, destination = root / "receipt.json", source / "target" / "phase13-production" / "python-runtime"
            source_stage = root / "old-stage"
            source_stage.mkdir()
            ledger.write_text("old ledger", encoding="utf-8")
            current_ledger.write_text("current ledger", encoding="utf-8")
            stage_mock = mock.Mock(side_effect=AssertionError("network acquisition path must not run"))
            expected = {"oldManifestSha256": "a" * 64, "derivedManifestSha256": "b" * 64}
            with mock.patch.dict(STAGER["main"].__globals__, {"ROOT": source, "stage": stage_mock}), \
                    mock.patch.object(production_runtime, "rebind_cpu_runtime_stage", return_value=expected) as rebind:
                result = STAGER["main"](["--rebind-verified-stage", str(source_stage),
                                          "--old-ledger-snapshot", str(ledger),
                                          "--derived-stage", str(destination),
                                          "--derived-receipt", str(receipt)])
            self.assertEqual(result, 0)
            rebind.assert_called_once_with(source_stage, ledger, destination, receipt)
            stage_mock.assert_not_called()

    def test_incomplete_runtime_stage_is_refused_instead_of_accepted_as_production(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp) / "python-runtime"
            root.mkdir()
            (root / "manifest.json").write_text(json.dumps({"schema": "scholarchain.phase13.local-cpu-runtime-manifest.v1"}),
                                                  encoding="utf-8")
            result = production_runtime.inspect_cpu_runtime(root)
            self.assertEqual(result["status"], "REFUSED_INVALID_PREREQUISITE")

    def test_production_flag_is_publicly_routed(self):
        args = runner.parser().parse_args(["package", "--production", "--output", "C:/tmp/package-output"])
        self.assertTrue(args.production)

    def test_production_command_records_deferred_prerequisite_and_fails_nonzero(self):
        source = {"sourceCommit": "1" * 40, "candidateContentSha256": "2" * 64,
                  "sourceKind": "UNCOMMITTED_CANDIDATE"}
        missing = {"status": "DEFERRED_MISSING_PREREQUISITE", "missing": ["manifest.json"]}
        with tempfile.TemporaryDirectory() as tmp:
            output = Path(tmp) / "output"
            output.mkdir()
            with mock.patch.object(production_runtime, "inspect_cpu_runtime", return_value=missing):
                with self.assertRaises(common.Failure) as caught:
                    runtime._package_production(SimpleNamespace(), output, source)
            self.assertEqual(caught.exception.code, 3)
            receipt = json.loads((output / "production-deferred.json").read_text())
            self.assertEqual(receipt["status"], "DEFERRED_MISSING_PREREQUISITE")
            self.assertFalse(receipt["imageBuilt"])
            self.assertFalse(receipt["pushed"])

    def test_application_binding_is_atomic_and_binds_selected_source_and_runtime_manifest(self):
        source = {"sourceCommit": "1" * 40, "candidateContentSha256": "2" * 64,
                  "sourceKind": "UNCOMMITTED_CANDIDATE"}
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            runtime_manifest = root / "production-manifest.txt"
            runtime_bytes = b"verified runtime manifest\n"
            runtime_manifest.write_bytes(runtime_bytes)
            stage = {"root": root, "manifestPath": runtime_manifest,
                     "manifestSha256": hashlib.sha256(runtime_bytes).hexdigest()}
            with mock.patch.object(runtime, "_source", return_value=source):
                row = runtime._write_production_application_binding(SimpleNamespace(), source, stage)
            target = root / "application-binding.json"
            actual = json.loads(target.read_text(encoding="utf-8"))
            self.assertEqual(actual["sourceCommit"], source["sourceCommit"])
            self.assertEqual(actual["candidateContentSha256"], source["candidateContentSha256"])
            self.assertEqual(actual["productionRuntimeManifestSha256"], stage["manifestSha256"])
            self.assertEqual(row["sha256"], hashlib.sha256(target.read_bytes()).hexdigest())

    def test_contract_test_stage_requires_exact_prefixes_framework_closure_and_hashes(self):
        source = {"sourceCommit": "1" * 40, "candidateContentSha256": "2" * 64,
                  "sourceKind": "UNCOMMITTED_CANDIDATE"}
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            stage = root / production_runtime.CONTRACT_TEST_STAGE_RELATIVE
            files = []
            contents = {
                "classes/edu/uic/scholarchain/tests/phase13/ProductionImageTestRunner$.class": b"runner",
                "classes/edu/uic/scholarchain/services/ProductionHttpRagRpcBoundarySuite.class": b"services-suite",
                "classes/edu/uic/scholarchain/storage/ProductionDurableHttpWorkerIntegrationSuite.class": b"storage-suite",
            }
            jar_names = ["munit_3-1.0.0.jar", "test-interface-1.0.0.jar"]
            for relative, payload in contents.items():
                path = stage / relative
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_bytes(payload)
            jar_rows = []
            for index, name in enumerate(jar_names):
                payload = ("jar-" + name).encode()
                digest = hashlib.sha256(payload).hexdigest()
                relative = f"lib/{index:04d}-{digest}.jar"
                path = stage / relative
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_bytes(payload)
                jar_rows.append({"name": name, "path": relative, "bytes": len(payload), "sha256": digest})
                contents[relative] = payload
            for relative, payload in sorted(contents.items()):
                files.append({"path": relative, "bytes": len(payload), "sha256": hashlib.sha256(payload).hexdigest()})
            manifest = {"kind": "phase13-production-contract-test-runtime",
                        "main": production_runtime.CONTRACT_TEST_MAIN,
                        "suites": list(production_runtime.CONTRACT_TEST_SUITES),
                        "classpath": "classes:lib/*", "files": files, "fileCount": len(files),
                        "totalBytes": sum(row["bytes"] for row in files), "frameworkJars": jar_rows}
            (stage / "manifest.json").write_text(json.dumps(manifest), encoding="utf-8")
            with mock.patch.object(production_runtime, "ROOT", root):
                result = production_runtime.inspect_production_contract_test_stage(source, "3" * 64)
                self.assertEqual(result["sourceCommit"], source["sourceCommit"])
                self.assertEqual(result["fileCount"], len(files))
                self.assertEqual(result["stageRelativePath"], production_runtime.CONTRACT_TEST_STAGE_RELATIVE)
                (stage / "classes/extra.class").write_bytes(b"unbound")
                with self.assertRaises(ValueError):
                    production_runtime.inspect_production_contract_test_stage(source, "3" * 64)


if __name__ == "__main__":
    unittest.main(verbosity=2)
