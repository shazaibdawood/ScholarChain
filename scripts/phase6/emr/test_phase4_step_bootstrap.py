from __future__ import annotations

import contextlib
import hashlib
import importlib.util
import io
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest import mock


_ANCESTORS = Path(__file__).resolve().parents
SOURCE = next(p / "scripts/phase6/emr/phase4_step_bootstrap.py" for p in _ANCESTORS if (p / "scripts/phase6/emr/phase4_step_bootstrap.py").is_file())
spec = importlib.util.spec_from_file_location("phase4_step_bootstrap_candidate", SOURCE)
bootstrap = importlib.util.module_from_spec(spec)
assert spec and spec.loader
spec.loader.exec_module(bootstrap)


def sha(raw: bytes) -> str:
    return hashlib.sha256(raw).hexdigest()


class StepBootstrapTests(unittest.TestCase):
    def setUp(self):
        self.contents = {"helper": b"synthetic-helper", "stager": b"synthetic-stager"}
        account = "001531385091"
        self.request_doc = {"account": "001531385091", "region": "us-east-2", "clusterId": "j-2ABCD12345678",
                            "runId": "run-fc029aea-097d-49e0-8dc0-abaf12f8b78f", "operationId": "phase4-a3",
                            "sourceCommit": "a" * 40, "planSha256": "b" * 64,
                            "expiresAtUtc": "2099-01-01T00:00:00Z",
                            "helperSha256": sha(self.contents["helper"]), "stagerSha256": sha(self.contents["stager"]),
                            "runtimeArchive": {"uri": f"s3://scholarchain-course-artifacts-{account}/artifacts/runtime/yarn.zip", "versionId": "runtime-version", "sha256": sha(b"YARN"), "bytes": 4, "hdfsUri": bootstrap.YARN_HDFS_URI},
                            "runtimeStageManifest": {"schemaVersion": 1, "mode": "phase4-exact-version-hdfs-stage", "account": account, "region": "us-east-2", "bucket": f"scholarchain-course-artifacts-{account}", "runId": "run-fc029aea-097d-49e0-8dc0-abaf12f8b78f", "hdfsRoot": bootstrap.YARN_HDFS_URI.rsplit("/", 1)[0], "maxTotalBytes": 4, "objects": [{"role": "approved-yarn-runtime-archive", "uri": f"s3://scholarchain-course-artifacts-{account}/artifacts/runtime/yarn.zip", "versionId": "runtime-version", "destination": bootstrap.YARN_HDFS_URI, "relativePath": bootstrap.YARN_HDFS_URI.rsplit("/", 1)[-1], "sha256": sha(b"YARN"), "bytes": 4}]},
                            "resultPath": "phase4/run-fc029aea-097d-49e0-8dc0-abaf12f8b78f/result.json"}
        self.contents["request"] = json.dumps(self.request_doc, sort_keys=True, separators=(",", ":")).encode()
        bucket = f"scholarchain-course-artifacts-{account}"
        def ref(role, key):
            body = self.contents[role]
            return {"uri": f"s3://{bucket}/artifacts/phase4/{key}", "versionId": f"version-{role}", "sha256": sha(body), "bytes": len(body)}
        self.binding = {"schema": "scholarchain.phase4-bootstrap-binding.v2", "account": account, "region": "us-east-2",
                        "clusterId": "j-2ABCD12345678", "runId": self.request_doc["runId"], "operationId": "phase4-a3",
                        "sourceCommit": "a" * 40, "planSha256": "b" * 64, "expiresAtUtc": "2099-01-01T00:00:00Z",
                        "helper": ref("helper", "helper.py"), "stager": ref("stager", "stager.py"), "request": ref("request", "execution-request.json"),
                        "runtimeArchive": self.request_doc["runtimeArchive"], "runtimeStageManifest": self.request_doc["runtimeStageManifest"]}

    def test_closed_binding_accepts_three_materializer_refs_and_runtime_binding(self):
        checked = bootstrap.validate_binding(json.loads(json.dumps(self.binding)), now=1)
        self.assertEqual(set(checked), set(self.binding))

    def test_old_binding_schema_is_rejected(self):
        candidate = json.loads(json.dumps(self.binding))
        candidate["schema"] = "scholarchain.phase4-bootstrap-binding.v1"
        with self.assertRaises(bootstrap.Refused):
            bootstrap.validate_binding(candidate, now=1)

    def test_runtime_binding_mismatch_is_rejected_before_materialization(self):
        candidate = json.loads(json.dumps(self.binding))
        candidate["runtimeArchive"]["sha256"] = "0" * 64
        with self.assertRaises(bootstrap.Refused):
            bootstrap.validate_binding(candidate, now=1)

    def test_runtime_archive_outside_fixed_namespace_is_rejected(self):
        candidate = json.loads(json.dumps(self.binding))
        candidate["runtimeArchive"]["hdfsUri"] = "hdfs:///tmp/other/yarn.zip"
        with self.assertRaises(bootstrap.Refused):
            bootstrap.validate_binding(candidate, now=1)

    def test_wrong_bucket_wildcard_extra_field_and_expiry_refuse(self):
        for mutate in (
            lambda b: b["helper"].update(uri=b["helper"]["uri"].replace("course-artifacts", "other")),
            lambda b: b["request"].update(uri=b["request"]["uri"] + "*"),
            lambda b: b.update(extra="not permitted"),
            lambda b: b.update(expiresAtUtc="2000-01-01T00:00:00Z"),
        ):
            candidate = json.loads(json.dumps(self.binding)); mutate(candidate)
            with self.assertRaises(bootstrap.Refused):
                bootstrap.validate_binding(candidate, now=2_000_000_000)

    def test_reference_oversize_and_null_version_refuse(self):
        candidate = json.loads(json.dumps(self.binding)); candidate["request"]["bytes"] = bootstrap.MAX_REQUEST_BYTES + 1
        with self.assertRaises(bootstrap.Refused):
            bootstrap.validate_binding(candidate, now=1)
        candidate = json.loads(json.dumps(self.binding)); candidate["stager"]["versionId"] = "null"
        with self.assertRaises(bootstrap.Refused):
            bootstrap.validate_binding(candidate, now=1)

    def test_materializes_all_refs_verifies_before_fixed_helper_argv(self):
        downloads = []
        helper_invocations = []
        def fake_run(argv, **kwargs):
            if argv[0] == "aws":
                downloads.append(list(argv))
                key = argv[argv.index("--key") + 1]
                role = "helper" if key.endswith("helper.py") else "stager" if key.endswith("stager.py") else "request"
                Path(argv[-1]).write_bytes(self.contents[role])
                return subprocess.CompletedProcess(argv, 0)
            self.fail("helper subprocess must use bounded runner")
        def fake_bounded(argv, timeout, *, env, output_limit=32768):
            helper_invocations.append(list(argv))
            request = Path(argv[argv.index("--request") + 1])
            (request.parent / "result.json").write_text(json.dumps({"status": "SUBMITTED", "operationId": "phase4-a3", "runId": self.request_doc["runId"]}))
            return 0, b"{\"status\":\"SUBMITTED\"}\n", b""
        out, err = io.StringIO(), io.StringIO()
        with mock.patch.object(bootstrap.subprocess, "run", side_effect=fake_run), mock.patch.object(bootstrap, "run_bounded", side_effect=fake_bounded), contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
            binding_arg = json.dumps(self.binding, sort_keys=True, separators=(",", ":"), ensure_ascii=True)
            self.assertEqual(bootstrap.main([binding_arg]), 0, err.getvalue())
        self.assertEqual(len(downloads), 3)
        self.assertEqual([x[x.index("--version-id") + 1] for x in downloads], ["version-helper", "version-stager", "version-request"])
        self.assertEqual(len(helper_invocations), 1)
        self.assertEqual(helper_invocations[0][2], "--request")
        self.assertEqual(helper_invocations[0][4], "--request-sha256")
        self.assertEqual(helper_invocations[0][-1], "--execute")
        self.assertEqual(json.loads(out.getvalue())["status"], "SUBMITTED")

    def test_outer_runtime_binding_mismatch_stops_before_helper(self):
        candidate = json.loads(json.dumps(self.binding))
        candidate["runtimeArchive"]["sha256"] = "0" * 64
        candidate["runtimeStageManifest"]["objects"][0]["sha256"] = "0" * 64
        calls = []
        def fake_run(argv, **kwargs):
            calls.append(list(argv))
            key = argv[argv.index("--key") + 1]
            role = "helper" if key.endswith("helper.py") else "stager" if key.endswith("stager.py") else "request"
            Path(argv[-1]).write_bytes(self.contents[role])
            return subprocess.CompletedProcess(argv, 0)
        def forbidden_helper(*args, **kwargs):
            self.fail("helper must not launch after outer/request runtime binding mismatch")
        err = io.StringIO()
        binding_arg = json.dumps(candidate, sort_keys=True, separators=(",", ":"), ensure_ascii=True)
        with mock.patch.object(bootstrap.subprocess, "run", side_effect=fake_run), mock.patch.object(bootstrap, "run_bounded", side_effect=forbidden_helper), contextlib.redirect_stderr(err):
            self.assertEqual(bootstrap.main([binding_arg]), 2)
        self.assertEqual(len(calls), 3)
        self.assertIn("request_runtime_binding_mismatch", err.getvalue())

    def test_bad_materialized_bytes_never_launch_helper(self):
        calls = []
        def fake_run(argv, **kwargs):
            calls.append(list(argv))
            if argv[0] == "aws":
                target = Path(argv[-1])
                target.write_bytes(b"wrong")
                return subprocess.CompletedProcess(argv, 0)
            self.fail("helper must not run after a hash failure")
        with mock.patch.object(bootstrap.subprocess, "run", side_effect=fake_run):
            binding_arg = json.dumps(self.binding, sort_keys=True, separators=(",", ":"), ensure_ascii=True)
            with contextlib.redirect_stderr(io.StringIO()):
                self.assertEqual(bootstrap.main([binding_arg]), 2)
        self.assertEqual(len(calls), 1)

    def test_public_main_rejects_noncanonical_and_duplicate_binding_json_before_fetch(self):
        with mock.patch.object(bootstrap.subprocess, "run") as fetch:
            with contextlib.redirect_stderr(io.StringIO()):
                self.assertEqual(bootstrap.main([json.dumps(self.binding)]), 2)
            duplicate = '{"schema":"wrong","schema":"wrong","account":"001531385091"}'
            with contextlib.redirect_stderr(io.StringIO()):
                self.assertEqual(bootstrap.main([duplicate]), 2)
        fetch.assert_not_called()

    def test_fixed_source_runs_as_python_c_and_refuses_before_effects(self):
        source = SOURCE.read_text(encoding="utf-8")
        completed = subprocess.run([sys.executable, "-c", source, "{}"], capture_output=True, timeout=5, check=False)
        self.assertEqual(completed.returncode, 2)
        self.assertIn(b"binding_fields_invalid", completed.stderr)

    def test_materializer_process_runner_bounds_output_and_reaps_timeout(self):
        _, output, _ = bootstrap.run_bounded([sys.executable, "-c", "print('ok')"], 3, env=bootstrap.clean_env())
        self.assertIn(b"ok", output)
        with self.assertRaises(bootstrap.Refused):
            bootstrap.run_bounded([sys.executable, "-c", "import time; time.sleep(3)"], 1, env=bootstrap.clean_env())

    def test_materializer_process_runner_refuses_output_overflow(self):
        with self.assertRaises(bootstrap.Refused):
            bootstrap.run_bounded([sys.executable, "-c", "print('x' * 100000)"], 3, env=bootstrap.clean_env(), output_limit=64)


if __name__ == "__main__":
    unittest.main()
