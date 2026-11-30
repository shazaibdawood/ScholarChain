from __future__ import annotations

import contextlib
import hashlib
import importlib.util
import io
import json
from pathlib import Path
import shutil
import sys
import tempfile
import unittest
from unittest import mock
from urllib.parse import urlsplit


_ANCESTORS = Path(__file__).resolve().parents
SOURCE = next(p / "scripts/phase6/emr/phase4_stage_and_submit.py" for p in _ANCESTORS if (p / "scripts/phase6/emr/phase4_stage_and_submit.py").is_file())
STAGER_SOURCE = next(p / "scripts/phase6/emr/ohio-candidate-20261112/stage_hdfs_bundle.py" for p in _ANCESTORS if (p / "scripts/phase6/emr/ohio-candidate-20261112/stage_hdfs_bundle.py").is_file())
spec = importlib.util.spec_from_file_location("phase4_candidate", SOURCE)
phase4 = importlib.util.module_from_spec(spec)
assert spec and spec.loader
spec.loader.exec_module(phase4)


def digest(raw: bytes) -> str:
    return hashlib.sha256(raw).hexdigest()


class FakeRunner:
    instances = []
    runtime_exists = False
    runtime_bytes = b"YARN"
    existence_output = ""
    binding_readback_corrupt = False

    def __init__(self, execute, deadline):
        self.execute, self.deadline, self.effects, self.calls = execute, deadline, [], []
        self.last_output_truncated = False
        self.hdfs = {}
        FakeRunner.instances.append(self)

    def run(self, argv, timeout, effect, allowed_exit_codes=(0,)):
        self.calls.append((list(argv), timeout, effect))
        if not self.execute:
            return 0, "PLAN_ONLY"
        if effect == "download_exact_version":
            out = Path(argv[-1])
            uri = argv[argv.index("--key") + 1]
            out.write_bytes((b"JAR" if uri.endswith("phase4.jar") else
                             self.owner.config if uri.endswith("config.json") else
                             self.owner.binding_raw if uri.endswith("execution-binding.json") else self.runtime_bytes))
        elif effect == "check_phase4_binding_absent":
            self.effects.append(effect)
            return (0, "present") if self.hdfs.get("binding_exists") else (1, "")
        elif effect == "publish_phase4_execution_binding":
            local, target = Path(argv[-2]), argv[-1]
            self.hdfs[target] = local.read_bytes()
        elif effect == "readback_phase4_execution_binding":
            target, local = argv[-2], Path(argv[-1])
            raw = self.hdfs.get(target, b"")
            local.write_bytes(raw + (b"x" if self.binding_readback_corrupt else b""))
        elif effect == "check_yarn_archive_exists":
            code = 0 if self.runtime_exists else 1
            self.effects.append(effect)
            return code, self.existence_output
        elif effect == "check_phase4_destination_absent":
            self.effects.append(effect)
            return 1, ""
        elif effect == "readback_existing_yarn_archive":
            Path(argv[-1]).write_bytes(self.runtime_bytes)
        elif effect.startswith("stage_"):
            manifest = json.loads(Path(argv[argv.index("--manifest") + 1]).read_text())
            receipt_path = Path(argv[argv.index("--receipt") + 1])
            receipt_path.write_text(json.dumps({
                "mode": "hdfs-stage-complete", "account": manifest["account"],
                "region": manifest["region"], "runId": manifest["runId"],
                "totalBytes": sum(x["bytes"] for x in manifest["objects"]),
                "objects": [{**x, "s3ToLocal": "PASS", "hdfsReadback": "PASS"} for x in manifest["objects"]],
            }))
        elif effect == "phase4_main":
            self.main_argv = list(argv)
            self.main_binding_bytes = self.hdfs.get(self.owner.req["executionBinding"]["hdfsUri"])
        self.effects.append(effect)
        return 0, "synthetic-ok"


class Phase4StageAndSubmitTests(unittest.TestCase):
    def setUp(self):
        FakeRunner.instances.clear()
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name)
        self.helper = self.root / "bin/phase4_stage_and_submit.py"
        self.stager = self.root / "bin/stage_hdfs_bundle.py"
        self.helper.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(SOURCE, self.helper)
        shutil.copyfile(STAGER_SOURCE, self.stager)
        self.run_id = "run-fc029aea-097d-49e0-8dc0-abaf12f8b78f"
        self.raw, self.artifact = self._manifest_pair()
        self.jar = b"JAR"
        self.config = b"CONFIG"
        self.runtime = b"YARN"
        self.req = self._request()
        FakeRunner.owner = self
        self.request_path = self.root / "phase4" / self.run_id / "execution-request.json"
        self.request_path.parent.mkdir(parents=True)
        self.req_bytes = json.dumps(self.req, sort_keys=True, separators=(",", ":")).encode()
        self.request_path.write_bytes(self.req_bytes)

    def tearDown(self):
        self.tmp.cleanup()

    def _manifest_pair(self):
        raw_roles = phase4.RAW_ROLES
        art_roles = phase4.ARTIFACT_ROLES
        def rows(roles, bucket, start):
            result = []
            for i, role in enumerate(roles):
                body = (f"synthetic-{role}").encode()
                key = f"phase4/{self.run_id}/{role}.dat"
                root = f"hdfs:///scholarchain/phase4/{self.run_id}"
                group = "input/source" if role in phase4.RAW_ROLES else "input/provenance"
                relative = f"{group}/{role}.{role}.dat"
                result.append({"role": role, "uri": f"s3://{bucket}/{key}", "versionId": f"version-{start+i}",
                               "destination": f"{root}/{relative}",
                               "relativePath": relative, "sha256": digest(body), "bytes": len(body)})
            return result
        raw_rows = rows(raw_roles, "scholarchain-course-raw-001531385091", 1)
        art_rows = rows(art_roles, "scholarchain-course-artifacts-001531385091", 5)
        def manifest(bucket, items):
            return {"schemaVersion": 1, "mode": "phase4-exact-version-hdfs-stage", "account": "001531385091",
                    "region": "us-east-2", "bucket": bucket, "runId": self.run_id,
                    "hdfsRoot": f"hdfs:///scholarchain/phase4/{self.run_id}",
                    "maxTotalBytes": 2 * 1024**3, "objects": items}
        return manifest("scholarchain-course-raw-001531385091", raw_rows), manifest("scholarchain-course-artifacts-001531385091", art_rows)

    def _request(self):
        all_objects = self.raw["objects"] + self.artifact["objects"]
        expected = [{k: x[k] for k in ("role", "uri", "versionId", "destination", "sha256", "bytes")} for x in all_objects]
        manifest = next(x for x in self.artifact["objects"] if x["role"] == "input-manifest")
        binding_hdfs = f"hdfs:///scholarchain/phase4/{self.run_id}/input/provenance/execution-binding.json"
        self.config = json.dumps({"executionBindingFile": binding_hdfs}, sort_keys=True, separators=(",", ":")).encode()
        binding_doc = {"schema": phase4.NATIVE_BINDING_SCHEMA, "sourceCommit": phase4.APPLICATION_SOURCE,
                       "candidateSha256": phase4.APPLICATION_CANDIDATE_SHA256,
                       "inputManifestSha256": manifest["sha256"], "configSha256": digest(self.config),
                       "executionId": "phase4-exec-" + self.run_id, "runId": self.run_id,
                       "inputManifestPath": manifest["destination"]}
        self.binding_raw = json.dumps(binding_doc, sort_keys=True, separators=(",", ":")).encode()
        self.binding_ref = {"uri": "s3://scholarchain-course-artifacts-001531385091/artifacts/phase4/execution-binding.json",
                            "versionId": "binding-version", "sha256": digest(self.binding_raw), "bytes": len(self.binding_raw),
                            "hdfsUri": binding_hdfs, "rawUtf8": self.binding_raw.decode("utf-8")}
        return {"schema": phase4.REQUEST_SCHEMA, "operationId": "phase4-run-01", "account": "001531385091",
                "region": "us-east-2", "clusterId": "j-2ABCD12345678", "runId": self.run_id,
                "expiresAtUtc": "2099-01-01T00:00:00Z", "sourceCommit": "a" * 40, "planSha256": "b" * 64,
                "rawManifest": self.raw, "artifactManifest": self.artifact, "expectedDestinations": expected,
                "phase4Jar": {"uri": "s3://scholarchain-course-artifacts-001531385091/artifacts/phase4/phase4.jar",
                              "versionId": "jar-version", "sha256": digest(self.jar), "bytes": len(self.jar)},
                "config": {"uri": "s3://scholarchain-course-artifacts-001531385091/artifacts/phase4/config.json",
                           "versionId": "config-version", "sha256": digest(self.config), "bytes": len(self.config)},
                "executionBinding": self.binding_ref,
                "runtimeArchive": {"uri": "s3://synthetic-runtime/runtime/yarn.zip", "versionId": "yarn-version", "sha256": digest(self.runtime), "bytes": len(self.runtime), "hdfsUri": phase4.RUNTIME_YARN_HDFS_URI},
                "runtimeStageManifest": self._runtime_manifest(),
                "stagerSha256": digest(STAGER_SOURCE.read_bytes()), "helperSha256": digest(SOURCE.read_bytes()),
                "resultPath": f"phase4/{self.run_id}/result.json", "hadoopExecutable": "hadoop"}

    def _runtime_manifest(self):
        item = {"role": "approved-yarn-runtime-archive",
                "uri": "s3://synthetic-runtime/runtime/yarn.zip", "versionId": "yarn-version",
                "destination": phase4.RUNTIME_YARN_HDFS_URI, "relativePath": phase4.RUNTIME_YARN_HDFS_URI.rsplit("/", 1)[-1], "sha256": digest(self.runtime), "bytes": len(self.runtime)}
        return {"schemaVersion": 1, "mode": "phase4-exact-version-hdfs-stage", "account": "001531385091", "region": "us-east-2",
                "bucket": "synthetic-runtime", "runId": self.run_id,
                "hdfsRoot": phase4.RUNTIME_YARN_HDFS_URI.rsplit("/", 1)[0], "maxTotalBytes": 2 * 1024**3, "objects": [item]}

    def _call(self, execute):
        out, err = io.StringIO(), io.StringIO()
        argv = ["--request", str(self.request_path), "--request-sha256", digest(self.req_bytes)] + (["--execute"] if execute else [])
        with mock.patch.object(phase4, "__file__", str(self.helper)), mock.patch.object(phase4, "Runner", FakeRunner), \
             contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
            code = phase4.main(argv)
        return code, out.getvalue(), err.getvalue()

    def test_child_environment_matches_fixed_bootstrap_runtime(self):
        env = phase4.Runner.child_environment()
        self.assertEqual(env["JAVA_HOME"], "/opt/scholarchain-phase6/runtime/jdk")
        self.assertEqual(env["HADOOP_CONF_DIR"], "/etc/hadoop/conf")
        self.assertEqual(env["PATH"], "/opt/scholarchain-phase6/runtime/jdk/bin:/opt/scholarchain-phase6/runtime/spark/bin:/usr/bin:/bin")
        self.assertNotIn("AWS_PROFILE", env)
        self.assertNotIn("AWS_SESSION_TOKEN", env)

    def test_runner_passes_only_fixed_runtime_environment_to_children(self):
        captured = {}
        class FakeChild:
            stdout = io.BytesIO(b"ok")
            stderr = io.BytesIO(b"")
            returncode = 0
            def wait(self, timeout=None):
                return 0
        def fake_popen(argv, **kwargs):
            captured["argv"] = argv
            captured["env"] = kwargs["env"]
            return FakeChild()
        with mock.patch.object(phase4.subprocess, "Popen", side_effect=fake_popen):
            runner = phase4.Runner(True, phase4.time.monotonic() + 10)
            self.assertEqual(runner.run(["hadoop", "version"], 5, "environment_probe"), (0, "ok"))
        self.assertEqual(captured["env"], phase4.Runner.child_environment())
        self.assertEqual(captured["env"]["JAVA_HOME"], "/opt/scholarchain-phase6/runtime/jdk")
        self.assertEqual(captured["env"]["HADOOP_CONF_DIR"], "/etc/hadoop/conf")

    def test_cli_plan_validates_both_manifests_without_effects(self):
        code, out, _ = self._call(False)
        self.assertEqual(code, 0)
        self.assertEqual(json.loads(out)["status"], "PLAN_ONLY")
        self.assertEqual(FakeRunner.instances[-1].effects, [])

    def test_cli_execute_downloads_binding_stages_reads_it_back_then_exact_main(self):
        code, out, _ = self._call(True)
        self.assertEqual(code, 0)
        result = json.loads((self.root / self.req["resultPath"]).read_text())
        self.assertEqual(result["status"], "SUBMITTED")
        self.assertEqual(result["stagedObjectCount"], 9)
        self.assertEqual(len(result["stagingProofs"]), 2)
        self.assertEqual(sum(len(x["objects"]) for x in result["stagingProofs"]), 9)
        self.assertTrue(all(row["hdfsReadback"] == "PASS" for proof in result["stagingProofs"] for row in proof["objects"]))
        self.assertEqual(result["runtimeArchiveProof"]["mode"], "STAGED_EXACT_VERSION")
        runner = FakeRunner.instances[-1]
        self.assertEqual(runner.effects[:3], ["download_exact_version"] * 3)
        self.assertEqual(runner.effects[3:12], ["check_phase4_destination_absent"] * 9)
        self.assertEqual(runner.effects[12:], ["check_phase4_binding_absent", "check_yarn_archive_exists", "stage_raw", "stage_artifacts", "stage_yarn_runtime", "publish_phase4_execution_binding", "readback_phase4_execution_binding", "phase4_main"])
        self.assertEqual(runner.main_argv[:4], ["hadoop", "jar", runner.main_argv[2], phase4.MAIN_CLASS])
        self.assertTrue(runner.main_argv[4].startswith("file:///"))
        self.assertEqual(runner.main_argv[5:], [digest(self.config), str(len(self.config))])
        self.assertEqual(runner.main_binding_bytes, self.binding_raw)
        self.assertEqual(result["executionBindingHdfsReadback"], "PASS")

    def test_native_binding_mismatch_is_rejected_before_runner(self):
        doc = json.loads(self.req["executionBinding"]["rawUtf8"])
        doc["inputManifestSha256"] = "0" * 64
        raw = json.dumps(doc, sort_keys=True, separators=(",", ":")).encode()
        self.req["executionBinding"].update({"rawUtf8": raw.decode(), "bytes": len(raw), "sha256": digest(raw)})
        self._rewrite_request()
        with self.assertRaises(phase4.RequestError):
            self._call(False)
        self.assertEqual(FakeRunner.instances, [])

    def test_native_binding_source_candidate_config_and_run_are_exact(self):
        original = json.loads(self.req["executionBinding"]["rawUtf8"])
        mutations = {
            "sourceCommit": "f" * 40,
            "candidateSha256": "0" * 64,
            "configSha256": "1" * 64,
            "runId": "run-1fe01083-fb80-4cdd-b2f2-a247ddd2bf3c",
            "executionId": "",
        }
        for field, value in mutations.items():
            with self.subTest(field=field):
                self.req = self._request()
                doc = dict(original)
                doc[field] = value
                raw = json.dumps(doc, sort_keys=True, separators=(",", ":")).encode()
                self.req["executionBinding"].update({"rawUtf8": raw.decode(), "bytes": len(raw), "sha256": digest(raw)})
                self._rewrite_request()
                with self.assertRaises(phase4.RequestError):
                    self._call(False)
                self.assertEqual(FakeRunner.instances, [])

    def test_native_binding_raw_utf8_hash_must_match_exact(self):
        self.req["executionBinding"]["rawUtf8"] += " "
        self._rewrite_request()
        with self.assertRaises(phase4.RequestError):
            self._call(False)
        self.assertEqual(FakeRunner.instances, [])

    def test_native_binding_reference_is_closed_and_exact_versioned(self):
        mutations = (
            lambda ref: ref.update({"versionId": "null"}),
            lambda ref: ref.update({"uri": ref["uri"].replace("course-artifacts", "other-bucket")}),
            lambda ref: ref.update({"hdfsUri": "hdfs:///scholarchain/phase4/other/input/provenance/execution-binding.json"}),
            lambda ref: ref.update({"sha256": "0" * 64}),
            lambda ref: ref.update({"bytes": ref["bytes"] + 1}),
            lambda ref: ref.update({"unexpected": True}),
        )
        original = dict(self.req["executionBinding"])
        for mutate in mutations:
            with self.subTest(mutate=mutate):
                self.req["executionBinding"] = dict(original)
                mutate(self.req["executionBinding"])
                self._rewrite_request()
                with self.assertRaises(phase4.RequestError):
                    self._call(False)
                self.assertEqual(FakeRunner.instances, [])

    def test_config_must_bind_exact_native_execution_binding_path(self):
        config = json.dumps({"executionBindingFile": "hdfs:///wrong/path"}, sort_keys=True, separators=(",", ":")).encode()
        self.config = config
        self.req["config"].update({"sha256": digest(config), "bytes": len(config)})
        doc = json.loads(self.req["executionBinding"]["rawUtf8"])
        doc["configSha256"] = digest(config)
        binding_raw = json.dumps(doc, sort_keys=True, separators=(",", ":")).encode()
        self.binding_raw = binding_raw
        self.req["executionBinding"].update({"rawUtf8": binding_raw.decode(), "sha256": digest(binding_raw), "bytes": len(binding_raw)})
        self._rewrite_request()
        with self.assertRaisesRegex(phase4.RequestError, "executionBindingFile"):
            self._call(True)
        runner = FakeRunner.instances[-1]
        self.assertEqual(runner.effects, ["download_exact_version"] * 3)
        self.assertNotIn("stage_raw", runner.effects)
        self.assertNotIn("phase4_main", runner.effects)

    def test_binding_readback_mismatch_stops_before_main(self):
        class BadBindingReadback(FakeRunner):
            binding_readback_corrupt = True
        with self.assertRaisesRegex(phase4.RequestError, "execution binding HDFS readback mismatch"):
            self._call_with_runner(BadBindingReadback)
        self.assertIn("publish_phase4_execution_binding", BadBindingReadback.instances[-1].effects)
        self.assertNotIn("phase4_main", BadBindingReadback.instances[-1].effects)

    def test_existing_binding_hdfs_destination_refuses_before_staging(self):
        class ExistingBinding(FakeRunner):
            def run(self, argv, timeout, effect, allowed_exit_codes=(0,)):
                if effect == "check_phase4_binding_absent":
                    self.effects.append(effect)
                    return 0, "existing"
                return super().run(argv, timeout, effect, allowed_exit_codes)
        with self.assertRaisesRegex(phase4.RequestError, "binding destination exists"):
            self._call_with_runner(ExistingBinding)
        self.assertNotIn("stage_raw", ExistingBinding.instances[-1].effects)
        self.assertNotIn("publish_phase4_execution_binding", ExistingBinding.instances[-1].effects)
        self.assertNotIn("phase4_main", ExistingBinding.instances[-1].effects)

    def test_cli_rejects_wrong_cli_request_hash_before_runner(self):
        argv = ["--request", str(self.request_path), "--request-sha256", "0" * 64, "--execute"]
        with mock.patch.object(phase4, "__file__", str(self.helper)), mock.patch.object(phase4, "Runner", FakeRunner):
            with self.assertRaises(phase4.RequestError):
                phase4.main(argv)
        self.assertEqual(FakeRunner.instances, [])

    def test_cli_rejects_bare_uuid(self):
        self.req["runId"] = self.run_id.removeprefix("run-")
        self._rewrite_request()
        with self.assertRaises(phase4.RequestError):
            self._call(False)
        self.assertEqual(FakeRunner.instances, [])

    def test_cli_rejects_cross_run_manifest_before_effects(self):
        self.req["artifactManifest"]["runId"] = "run-1fe01083-fb80-4cdd-b2f2-a247ddd2bf3c"
        self._rewrite_request()
        with self.assertRaises(phase4.RequestError):
            self._call(False)
        self.assertEqual(FakeRunner.instances, [])

    def test_cli_rejects_unexpected_role_and_path_traversal(self):
        self.req["rawManifest"]["objects"][0]["role"] = "unexpected"
        self.req["rawManifest"]["objects"][1]["destination"] += "/../escape"
        self._rewrite_request()
        with self.assertRaises(phase4.RequestError):
            self._call(False)

    def test_cli_rejects_wrong_account_and_bucket(self):
        self.req["rawManifest"]["account"] = "999999999999"
        self.req["artifactManifest"]["objects"][0]["uri"] = self.req["artifactManifest"]["objects"][0]["uri"].replace("course-artifacts", "other")
        self._rewrite_request()
        with self.assertRaises(phase4.RequestError):
            self._call(False)

    def test_cli_rejects_incomplete_destination_binding(self):
        self.req["expectedDestinations"].pop()
        self._rewrite_request()
        with self.assertRaises(phase4.RequestError):
            self._call(False)

    def test_stage_failure_prevents_artifact_stage_and_main(self):
        class FailRaw(FakeRunner):
            def run(self, argv, timeout, effect, allowed_exit_codes=(0,)):
                if effect == "stage_raw":
                    self.effects.append(effect)
                    raise phase4.RequestError("stage_raw failed")
                return super().run(argv, timeout, effect, allowed_exit_codes)
        with mock.patch.object(phase4, "__file__", str(self.helper)), mock.patch.object(phase4, "Runner", FailRaw):
            with self.assertRaises(phase4.RequestError):
                phase4.main(["--request", str(self.request_path), "--request-sha256", digest(self.req_bytes), "--execute"])
        self.assertEqual(FailRaw.instances[-1].effects[:3], ["download_exact_version"] * 3)
        self.assertEqual(FailRaw.instances[-1].effects[13:], ["check_yarn_archive_exists", "stage_raw"])

    def test_existing_matching_yarn_archive_is_reused_without_overwrite(self):
        class Existing(FakeRunner):
            runtime_exists = True
        code, _, _ = self._call_with_runner(Existing)
        self.assertEqual(code, 0)
        self.assertNotIn("stage_yarn_runtime", Existing.instances[-1].effects)
        self.assertEqual(Existing.instances[-1].effects[-1], "phase4_main")
        result = json.loads((self.root / self.req["resultPath"]).read_text())
        self.assertEqual(result["runtimeArchiveProof"]["mode"], "EXISTING_EXACT_READBACK_REUSE")

    def test_existing_wrong_yarn_archive_fails_closed_without_overwrite_or_main(self):
        class ExistingWrong(FakeRunner):
            runtime_exists = True
            runtime_bytes = b"mismatch"
        with self.assertRaises(phase4.RequestError):
            self._call_with_runner(ExistingWrong)
        self.assertNotIn("stage_yarn_runtime", ExistingWrong.instances[-1].effects)
        self.assertNotIn("phase4_main", ExistingWrong.instances[-1].effects)

    def test_ambiguous_yarn_hdfs_existence_failure_stops(self):
        class UnknownExistence(FakeRunner):
            existence_output = "Permission denied"
        with self.assertRaises(phase4.RequestError):
            self._call_with_runner(UnknownExistence)
        self.assertNotIn("stage_yarn_runtime", UnknownExistence.instances[-1].effects)
        self.assertNotIn("phase4_main", UnknownExistence.instances[-1].effects)
        self.assertNotIn("stage_raw", UnknownExistence.instances[-1].effects)

    def test_expired_request_refuses_before_runner(self):
        self.req["expiresAtUtc"] = "2000-01-01T00:00:00Z"
        self._rewrite_request()
        with self.assertRaises(phase4.RequestError):
            self._call(True)
        self.assertEqual(FakeRunner.instances, [])

    def test_exact_version_hash_mismatch_stops_before_any_stage(self):
        class BadDownload(FakeRunner):
            def run(self, argv, timeout, effect, allowed_exit_codes=(0,)):
                if effect == "download_exact_version":
                    Path(argv[-1]).write_bytes(b"wrong")
                    self.effects.append(effect)
                    return 0, "synthetic"
                return super().run(argv, timeout, effect, allowed_exit_codes)
        with mock.patch.object(phase4, "__file__", str(self.helper)), mock.patch.object(phase4, "Runner", BadDownload):
            with self.assertRaises(phase4.RequestError):
                phase4.main(["--request", str(self.request_path), "--request-sha256", digest(self.req_bytes), "--execute"])
        self.assertEqual(BadDownload.instances[-1].effects, ["download_exact_version"])

    def test_real_runner_bounds_output_capture(self):
        runner = phase4.Runner(True, phase4.time.monotonic() + 5)
        with self.assertRaises(phase4.RequestError):
            runner.run([sys.executable, "-c", "print('x' * 1000000)"], 3, "synthetic_output")
        self.assertEqual(runner.effects, [])

    def test_real_runner_times_out_and_reaps_synthetic_child(self):
        runner = phase4.Runner(True, phase4.time.monotonic() + 5)
        with self.assertRaises(phase4.RequestError):
            runner.run([sys.executable, "-c", "import time; time.sleep(3)"], 1, "synthetic_timeout")
        self.assertEqual(runner.effects, [])

    def _rewrite_request(self):
        self.req["helperSha256"] = digest(SOURCE.read_bytes())
        self.req_bytes = json.dumps(self.req, sort_keys=True, separators=(",", ":")).encode()
        self.request_path.write_bytes(self.req_bytes)

    def _call_with_runner(self, runner_class):
        out, err = io.StringIO(), io.StringIO()
        argv = ["--request", str(self.request_path), "--request-sha256", digest(self.req_bytes), "--execute"]
        with mock.patch.object(phase4, "__file__", str(self.helper)), mock.patch.object(phase4, "Runner", runner_class), \
             contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
            code = phase4.main(argv)
        return code, out.getvalue(), err.getvalue()


if __name__ == "__main__":
    unittest.main()
