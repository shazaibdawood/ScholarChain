"""Offline regression tests for the committed-only Phase 13 entrypoint."""
from __future__ import annotations

import json
import ast
import os
from pathlib import Path
import tempfile
import unittest
from contextlib import ExitStack
from unittest import mock

from scripts.phase13 import committed_model_free_qualification as qualification
from scripts.phase13 import common, production_smoke as smoke


COMMIT = "a" * 40
SOURCE = {
    "sourceCommit": COMMIT,
    "candidateContentSha256": "b" * 64,
    "sourceKind": "COMMITTED",
}
PACKAGE = dict(SOURCE)
IMAGE = {"tag": "scholarchain:test", "imageId": "sha256:" + "c" * 64,
         "labels": {"org.opencontainers.image.revision": COMMIT}}


class CommittedModelFreeQualificationTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory(prefix="phase13-model-free-test-")
        self.addCleanup(self.temp.cleanup)
        self.base = Path(self.temp.name)
        self.root = self.base / "scratch"
        self.root.mkdir()
        self.output = self.root / "run-01"
        self.manifest = self.base / "package.json"
        self.manifest.write_text("{}\n", encoding="utf-8")
        self.args = ["--expected-commit", COMMIT,
                     "--production-manifest", str(self.manifest),
                     "--output-root", str(self.root), "--output", str(self.output)]

    def _patch_successful_probes(self, *, patch_image=True):
        patches = [
            mock.patch.object(qualification.common, "source_info", return_value=SOURCE),
            mock.patch.object(qualification.smoke, "_load_manifest",
                              return_value=(self.manifest, PACKAGE, IMAGE)),
            mock.patch.object(qualification.common, "local_docker",
                              return_value=("docker", "default", "npipe://localdocker")),
            mock.patch.object(qualification.common, "file_hash", return_value="d" * 64),
        ]
        if patch_image:
            patches.append(mock.patch.object(qualification.smoke, "_inspect_image",
                                             return_value={"imageId": IMAGE["imageId"]}))
        patches.extend([
            mock.patch.object(qualification.smoke, "_run_entrypoint_probe", return_value={"exitCode": 1}),
            mock.patch.object(qualification.smoke, "_run_positive_verification_probe",
                              return_value={"ready": True}),
        ])
        started = [p.start() for p in patches]
        self.addCleanup(lambda: [p.stop() for p in reversed(patches)])
        return started

    def test_clean_committed_source_runs_actual_entrypoint_and_writes_bound_receipt(self):
        patched = self._patch_successful_probes()
        with mock.patch.object(smoke, "_run_scala_provider_probe") as provider_probe, \
             mock.patch.object(smoke, "_run_production_contract_tests") as contract_tests:
            result = qualification.main(self.args)
        self.assertEqual(result, 0)
        source_info, load_manifest, local_docker, _, inspect_image, role_probe, positive = patched
        self.assertEqual(source_info.call_count, 2 + len(smoke.ROLES) + 1 + 1 + 3 + 1)
        source_info.assert_has_calls([mock.call(None)] * source_info.call_count)
        load_manifest.assert_called_once_with(str(self.manifest), SOURCE, None)
        local_docker.assert_called_once()
        inspect_image.assert_called_once()
        self.assertEqual(role_probe.call_count, len(smoke.ROLES) + 1 + 3)
        positive.assert_called_once()
        provider_probe.assert_not_called()
        contract_tests.assert_not_called()
        receipt = json.loads((self.output / qualification.RECEIPT_NAME).read_text(encoding="utf-8"))
        self.assertEqual(receipt["status"], "MODEL_FREE_PROBES_COMPLETED")
        self.assertEqual(receipt["source"], SOURCE)
        self.assertFalse(receipt["cloud"])
        self.assertFalse(receipt["externalNetwork"])
        self.assertEqual(receipt["modelInference"], "NOT_RUN")
        self.assertEqual(receipt["providerInference"], "NOT_RUN")

    def test_wrong_expected_commit_and_dirty_source_refuse_before_package_or_docker(self):
        with mock.patch.object(qualification.common, "source_info", return_value=SOURCE), \
             mock.patch.object(qualification.smoke, "_load_manifest") as load, \
             mock.patch.object(qualification.common, "local_docker") as docker:
            wrong_commit_args = list(self.args)
            wrong_commit_args[1] = "e" * 40
            self.assertEqual(qualification.main(wrong_commit_args), 3)
            load.assert_not_called()
            docker.assert_not_called()

        dirty = dict(SOURCE, sourceKind="UNCOMMITTED_CANDIDATE")
        with mock.patch.object(qualification.common, "source_info", return_value=dirty), \
             mock.patch.object(qualification.smoke, "_load_manifest") as load, \
             mock.patch.object(qualification.common, "local_docker") as docker:
            self.assertEqual(qualification.main(self.args), 3)
            load.assert_not_called()
            docker.assert_not_called()

    def test_candidate_cli_and_inherited_candidate_setting_refuse_before_source_lookup(self):
        with self.assertRaises(SystemExit) as help_exit:
            qualification.main(["--help"])
        self.assertEqual(help_exit.exception.code, 0)
        with self.assertRaises(SystemExit) as missing_expected:
            qualification.main(["--production-manifest", str(self.manifest),
                                "--output-root", str(self.root), "--output", str(self.output)])
        self.assertEqual(missing_expected.exception.code, 2)
        with mock.patch.object(qualification.common, "source_info") as source:
            with self.assertRaises(SystemExit) as raised:
                qualification.main([*self.args, "--candidate-manifest", "candidate.json"])
            self.assertEqual(raised.exception.code, 2)
            source.assert_not_called()

        with mock.patch.dict(os.environ, {"PHASE13_CANDIDATE_MANIFEST": "candidate.json"}), \
             mock.patch.object(qualification.common, "source_info") as source, \
             mock.patch.object(qualification.common, "local_docker") as docker:
            self.assertEqual(qualification.main(self.args), 2)
            source.assert_not_called()
            docker.assert_not_called()

        with mock.patch.dict(os.environ, {"PHASE13_CANDIDATE_MANIFEST": ""}), \
             mock.patch.object(qualification.common, "source_info") as source, \
             mock.patch.object(qualification.common, "local_docker") as docker:
            self.assertEqual(qualification.main(self.args), 2)
            source.assert_not_called()
            docker.assert_not_called()

    def test_actual_source_identity_api_rejects_dirty_status_before_inventory_and_docker(self):
        def git_bytes(*args):
            if args[0] == "status":
                return b" M scripts/phase13/committed_model_free_qualification.py\0"
            return b""
        with mock.patch.object(common, "_git", return_value=COMMIT), \
             mock.patch.object(common, "_git_bytes", side_effect=git_bytes), \
             mock.patch.object(common, "_inventory") as inventory, \
             mock.patch.object(qualification.smoke, "_load_manifest") as load, \
             mock.patch.object(common, "local_docker") as docker:
            self.assertEqual(qualification.main(self.args), 2)
            inventory.assert_not_called()
            load.assert_not_called()
            docker.assert_not_called()

    def test_conflicting_production_manifest_environment_refuses_before_package_or_docker(self):
        with mock.patch.dict(os.environ, {"PHASE13_PRODUCTION_MANIFEST": str(self.base / "other.json")}), \
             mock.patch.object(qualification.common, "source_info", return_value=SOURCE), \
             mock.patch.object(qualification.smoke, "_load_manifest") as load, \
             mock.patch.object(qualification.common, "local_docker") as docker:
            self.assertEqual(qualification.main(self.args), 2)
            load.assert_not_called()
            docker.assert_not_called()

    def test_package_source_mismatch_refuses_before_output_creation_or_docker(self):
        mismatched = {"kind": "phase13-local-production-role-package",
                      "status": "BUILT_LOCAL_PRODUCTION_ROLE_CANDIDATE_ONLY",
                      "roles": list(smoke.ROLES), "smoke": "not_run", "cloud": False,
                      "sourceCommit": "e" * 40, "candidateContentSha256": "b" * 64,
                      "sourceKind": "COMMITTED"}
        self.manifest.write_text(json.dumps(mismatched), encoding="utf-8")
        with mock.patch.object(qualification.common, "source_info", return_value=SOURCE), \
             mock.patch.object(qualification.common, "local_docker") as docker:
            self.assertEqual(qualification.main(self.args), 3)
            docker.assert_not_called()
            self.assertFalse(self.output.exists())

    def test_output_must_be_fresh_and_contained_before_package_or_docker(self):
        self.output.mkdir()
        with mock.patch.object(qualification.common, "source_info", return_value=SOURCE), \
             mock.patch.object(qualification.smoke, "_load_manifest") as load, \
             mock.patch.object(qualification.common, "local_docker") as docker:
            self.assertEqual(qualification.main(self.args), 2)
            load.assert_not_called()
            docker.assert_not_called()

        outside = self.base / "outside"
        args = [*self.args[:-1], str(outside)]
        with mock.patch.object(qualification.common, "source_info", return_value=SOURCE), \
             mock.patch.object(qualification.smoke, "_load_manifest") as load, \
             mock.patch.object(qualification.common, "local_docker") as docker:
            self.assertEqual(qualification.main(args), 2)
            load.assert_not_called()
            docker.assert_not_called()

    def test_symlink_output_is_refused_when_windows_allows_creation(self):
        link = self.root / "symlink-run"
        target = self.base / "symlink-target"
        try:
            os.symlink(target, link, target_is_directory=True)
        except (OSError, NotImplementedError):
            self.skipTest("directory symlink creation is unavailable in this Windows environment")
        symlink_args = [*self.args[:-1], str(link)]
        with mock.patch.object(qualification.common, "source_info", return_value=SOURCE), \
             mock.patch.object(qualification.smoke, "_load_manifest") as load, \
             mock.patch.object(qualification.common, "local_docker") as docker:
            self.assertEqual(qualification.main(symlink_args), 2)
            load.assert_not_called()
            docker.assert_not_called()

    def test_image_identity_refusal_stops_before_role_probes(self):
        self._patch_successful_probes(patch_image=False)
        for bad_id, bad_labels in (("sha256:" + "e" * 64, IMAGE["labels"]),
                                   (IMAGE["imageId"], {"org.opencontainers.image.revision": "e" * 40})):
            with self.subTest(bad_id=bad_id, bad_labels=bad_labels):
                self.output = self.root / ("run-" + bad_id[-4:])
                def fake_run(argv, out_dir, name, timeout=900, **kwargs):
                    (out_dir / f"{name}.stdout.log").write_text(json.dumps({
                        "Id": bad_id,
                        "Config": {"Entrypoint": ["edu.uic.ProductionServiceMain"], "Labels": bad_labels},
                    }), encoding="utf-8")
                with mock.patch.object(qualification.common, "run", side_effect=fake_run), \
                     mock.patch.object(qualification.smoke, "_run_entrypoint_probe") as role_probe, \
                     mock.patch.object(qualification.smoke, "_run_positive_verification_probe") as positive:
                    with self.assertRaisesRegex(common.Failure, "selected image is not the package-bound"):
                        qualification._run(qualification._parser().parse_args(
                            [*self.args[:-1], str(self.output)]), qualification._parser())
                    role_probe.assert_not_called()
                    positive.assert_not_called()

    def test_timeout_budget_caps_common_run_and_restores_runner(self):
        self._patch_successful_probes()
        original_runner = mock.Mock()
        def fake_image_inspect(*_args):
            qualification.common.run(["fake"], self.output, "fake-probe", timeout=900)
            return {"imageId": IMAGE["imageId"]}
        with mock.patch.object(qualification, "MAX_WALL_SECONDS", 200), \
             mock.patch.object(qualification.time, "monotonic", side_effect=[0.0, 0.0, 50.0, 51.0, 51.0, 52.0, 53.0]), \
             mock.patch.object(qualification.common, "run", original_runner), \
             mock.patch.object(qualification.smoke, "_inspect_image", side_effect=fake_image_inspect), \
             mock.patch.object(qualification.smoke, "_run_entrypoint_probe", side_effect=TimeoutError("mock probe deadline")):
            with self.assertRaisesRegex(TimeoutError, "mock probe deadline"):
                qualification._run(qualification._parser().parse_args(self.args), qualification._parser())
            self.assertIs(qualification.common.run, original_runner)
        original_runner.assert_called_once()
        self.assertEqual(original_runner.call_args.kwargs["timeout"], 60)
        receipt = json.loads((self.output / qualification.RECEIPT_NAME).read_text(encoding="utf-8"))
        self.assertEqual(receipt["status"], "PROBE_FAILED")
        self.assertEqual(receipt["failure"]["type"], "TimeoutError")
        self.assertGreaterEqual(receipt["elapsedSeconds"], 0)

    def test_deadline_reserve_stops_before_next_probe_and_records_timeout(self):
        patched = self._patch_successful_probes()
        _, _, _, _, inspect_image, role_probe, positive = patched
        with mock.patch.object(qualification, "MAX_WALL_SECONDS", 200), \
             mock.patch.object(qualification.time, "monotonic", side_effect=[0.0, 0.0, 1.0, 110.0, 111.0]):
            with self.assertRaisesRegex(TimeoutError, "budget reached before next probe"):
                qualification._run(qualification._parser().parse_args(self.args), qualification._parser())
        inspect_image.assert_called_once()
        role_probe.assert_not_called()
        positive.assert_not_called()
        receipt = json.loads((self.output / qualification.RECEIPT_NAME).read_text(encoding="utf-8"))
        self.assertEqual(receipt["status"], "PROBE_FAILED")
        self.assertEqual(receipt["failure"]["type"], "TimeoutError")
        self.assertGreaterEqual(receipt["elapsedSeconds"], 0)

    def test_accumulated_real_cleanup_consumes_deadline_and_active_container_is_cleaned(self):
        clock = {"seconds": 0.0, "created": 0}
        cleanup_calls = []

        def fake_run(argv, out_dir, name, timeout=900, **kwargs):
            # Simulate each bounded Docker command consuming 20 seconds.
            clock["seconds"] += 20.0
            if name.endswith("-container-create"):
                clock["created"] += 1
                (out_dir / f"{name}.stdout.log").write_text(
                    f"{clock['created']:064x}\n", encoding="ascii")
            elif name.endswith("-container-wait"):
                (out_dir / f"{name}.stdout.log").write_text("1\n", encoding="ascii")
            elif name.endswith("-container-logs"):
                (out_dir / f"{name}.stdout.log").write_text(
                    "production configuration is invalid\n", encoding="utf-8")
                (out_dir / f"{name}.stderr.log").write_bytes(b"")

        def fake_cleanup(argv, **kwargs):
            cleanup_calls.append(argv)
            clock["seconds"] += 15.0
            return mock.Mock(returncode=0)

        with mock.patch.dict(os.environ, {}):
            os.environ.pop("PHASE13_CANDIDATE_MANIFEST", None)
            os.environ.pop("PHASE13_PRODUCTION_MANIFEST", None)
            with ExitStack() as stack:
                stack.enter_context(mock.patch.object(qualification.common, "source_info", return_value=SOURCE))
                stack.enter_context(mock.patch.object(qualification.smoke, "_load_manifest",
                                                       return_value=(self.manifest, PACKAGE, IMAGE)))
                stack.enter_context(mock.patch.object(qualification.common, "local_docker",
                                                       return_value=("docker", "default", "npipe://localdocker")))
                stack.enter_context(mock.patch.object(qualification.common, "file_hash", return_value="d" * 64))
                stack.enter_context(mock.patch.object(qualification.smoke, "_inspect_image",
                                                       return_value={"imageId": IMAGE["imageId"]}))
                stack.enter_context(mock.patch.object(qualification.smoke, "_inspect_owned_container",
                                                       return_value={"entrypoint": [smoke.MAIN]}))
                positive = stack.enter_context(mock.patch.object(
                    qualification.smoke, "_run_positive_verification_probe"))
                stack.enter_context(mock.patch.object(qualification, "MAX_WALL_SECONDS", 900))
                stack.enter_context(mock.patch.object(qualification.time, "monotonic",
                                                       side_effect=lambda: clock["seconds"]))
                stack.enter_context(mock.patch.object(qualification.common, "run", side_effect=fake_run))
                cleanup_patch = stack.enter_context(mock.patch.object(
                    smoke.subprocess, "run", side_effect=fake_cleanup))
                with self.assertRaisesRegex(TimeoutError, "leaves teardown reserve only"):
                    qualification._run(qualification._parser().parse_args(self.args), qualification._parser())

        # Each created container used the real entrypoint probe/context manager
        # and exact-ID cleanup helpers. Earlier 15s + 15s cleanup pairs remain
        # in the fake wall clock; the last container also gets its full cleanup.
        self.assertEqual(clock["created"], 8)
        self.assertEqual(len(cleanup_calls), clock["created"] * 2)
        self.assertEqual(sum("stop" in call for call in cleanup_calls), clock["created"])
        self.assertEqual(sum("rm" in call for call in cleanup_calls), clock["created"])
        self.assertEqual(clock["seconds"], 840.0)
        self.assertLessEqual(clock["seconds"], qualification.MAX_WALL_SECONDS)
        positive.assert_not_called()
        self.assertEqual(cleanup_patch.call_count, len(cleanup_calls))
        receipt = json.loads((self.output / qualification.RECEIPT_NAME).read_text(encoding="utf-8"))
        self.assertEqual(receipt["status"], "PROBE_FAILED")
        self.assertEqual(receipt["failure"]["type"], "TimeoutError")
        self.assertGreaterEqual(receipt["elapsedSeconds"], 0)

    def test_probe_failure_remains_primary_when_receipt_finalization_fails(self):
        self._patch_successful_probes()
        with mock.patch.object(qualification.smoke, "_inspect_image",
                               side_effect=ValueError("mock probe failure")), \
             mock.patch.object(qualification, "_write_receipt",
                               side_effect=OSError("receipt volume unavailable")):
            with self.assertRaisesRegex(ValueError, "mock probe failure"):
                qualification._run(qualification._parser().parse_args(self.args), qualification._parser())

    def test_entrypoint_call_surface_excludes_inference_aws_and_full_runtime_probes(self):
        tree = ast.parse(__import__("inspect").getsource(qualification._run))
        smoke_calls = {node.func.attr for node in ast.walk(tree)
                       if isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute)
                       and isinstance(node.func.value, ast.Name) and node.func.value.id == "smoke"}
        self.assertEqual(smoke_calls, {"_load_manifest", "_inspect_image", "_run_entrypoint_probe",
                                       "_run_positive_verification_probe"})


if __name__ == "__main__":
    unittest.main()
