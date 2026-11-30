"""Offline adversarial tests for the Phase 13 package and CLI contract.

Fixtures and mocked process responses are synthetic. No Docker, cloud service,
credential source, or application workload is contacted by this suite.
"""
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest import mock

ROOT = Path(__file__).resolve().parents[2]
FIXTURE_ROOT = Path(__file__).resolve().parent
sys.path.insert(0, str(ROOT))
from scripts.phase13 import common, evidence, gates, runner, runtime


def ns(**kwargs):
    return type("Args", (), kwargs)()


class Phase13CliTests(unittest.TestCase):
    def test_unknown_command_and_unknown_option_exit_two(self):
        for args in (["invented-mode"], ["check", "--invented"]):
            with self.subTest(args=args), self.assertRaises(SystemExit) as caught:
                runner.main(args)
            self.assertEqual(caught.exception.code, 2)

    def test_check_runs_hook_syntax_recursively(self):
        """Nested hook scripts are part of the required hook syntax gate."""
        with tempfile.TemporaryDirectory(dir=FIXTURE_ROOT) as tmp:
            base = Path(tmp); root = base / "repo"; hooks = root / ".claude" / "hooks"
            (hooks / "nested").mkdir(parents=True)
            (hooks / "top.sh").write_text("true\n", encoding="utf-8")
            (hooks / "nested" / "child.sh").write_text("true\n", encoding="utf-8")
            out = base / "output"
            commands = []
            def record(argv, *args, **kwargs):
                commands.append(argv)
                return {"exitCode": 0}
            env = {"PHASE13_TERRAFORM": "terraform", "PHASE13_TF_PROVIDER_CACHE": str(base / "cache"),
                   "PHASE13_TF_WORKSPACE": str(base / "workspace"), "PHASE13_BASH": "C:/bash.exe"}
            with mock.patch.object(runtime, "ROOT", root), mock.patch.object(runtime, "_output", return_value=out), \
                 mock.patch.object(runtime, "_source", return_value={"sourceCommit": "a"*40, "candidateContentSha256": "b"*64}), \
                 mock.patch.object(runtime.common, "_safe_path", side_effect=lambda p, **_: Path(p)), \
                 mock.patch.object(runtime.common, "run", side_effect=record), mock.patch.object(runtime, "_sbt", return_value={"exitCode": 0}), \
                 mock.patch.dict(os.environ, env, clear=True):
                runtime.check(ns(output=str(out), candidate_manifest=None))
            checked = {Path(argv[-1]).name for argv in commands if len(argv) >= 3 and argv[1] == "-n"}
            self.assertEqual(checked, {"top.sh", "child.sh"})

    def test_real_cli_preserves_child_status_seven(self):
        with tempfile.TemporaryDirectory(dir=FIXTURE_ROOT) as tmp:
            out = Path(tmp) / "logs"
            code = "from scripts.phase13 import common\ntry: common.run([sys.executable,'-c','raise SystemExit(7)'],sys.argv[1],'child',timeout=5)\nexcept common.Failure as exc: raise SystemExit(exc.code)"
            result = subprocess.run([sys.executable, "-B", "-c", "import sys;" + code, str(out)], cwd=ROOT,
                                    capture_output=True, timeout=10, check=False)
            self.assertEqual(result.returncode, 7, result.stderr.decode(errors="replace"))
            self.assertTrue((out / "child.stdout.log").is_file())
            self.assertTrue((out / "child.stderr.log").is_file())

    def test_child_timeout_and_output_overflow_retain_bounded_logs(self):
        with tempfile.TemporaryDirectory(dir=FIXTURE_ROOT) as tmp:
            out = Path(tmp) / "timeout"
            with self.assertRaises(common.Failure) as caught:
                common.run([sys.executable, "-c", "import time; time.sleep(2)"], out, "sleep", timeout=.2)
            self.assertEqual(caught.exception.code, 4)
            self.assertTrue((out / "sleep.stdout.log").exists())
            out2 = Path(tmp) / "overflow"
            with mock.patch.object(common, "MAX_LOG", 128):
                with self.assertRaises(common.Failure) as caught:
                    common.run([sys.executable, "-c", "import sys; sys.stdout.write('x'*4096)"], out2, "large", timeout=5)
            self.assertEqual(caught.exception.code, 5)
            self.assertLessEqual((out2 / "large.stdout.log").stat().st_size, 128)

    def test_child_rejects_secret_argv_and_cloud_tools_before_spawn(self):
        with tempfile.TemporaryDirectory() as tmp, mock.patch.object(common.subprocess, "Popen") as popen:
            for argv in (["aws", "sts", "get-caller-identity"], ["terraform", "plan"], ["tool", "token=fixture-secret"]):
                with self.subTest(argv=argv), self.assertRaises(common.Failure):
                    common.run(argv, Path(tmp) / str(len(argv)), "blocked")
            popen.assert_not_called()

    def test_cli_plan_default_and_cleanup_delete_are_unconditionally_local_only(self):
        for env in ({}, {"AWS_REGION": "us-east-2", "PHASE13_ENABLE_CLOUD": "1", "LOCAL_ONLY": "0"}):
            with mock.patch.dict(os.environ, env, clear=True):
                self.assertEqual(runner.main(["plan"]), 20)
                self.assertEqual(runner.main(["cleanup"]), 20)


class GateTests(unittest.TestCase):
    def plan_fixture(self, path, changes=None):
        data = {"kind": "SYNTHETIC_PHASE13_PLAN", "sourceCommit": "a" * 40,
                "accountId": "123456789012", "region": "us-east-2",
                "terraformPlan": {"resource_changes": changes or []}}
        path.write_text(json.dumps(data), encoding="utf-8")
        return data

    def test_plan_binds_source_account_region_and_marks_output_synthetic(self):
        with tempfile.TemporaryDirectory(dir=FIXTURE_ROOT) as tmp:
            path = Path(tmp) / "fixture.json"
            self.plan_fixture(path, [{"address": "aws_iam_role.worker", "type": "aws_iam_role", "change": {"actions": ["create"]}},
                                     {"address": "aws_s3_bucket.data", "type": "aws_s3_bucket", "change": {"actions": ["delete", "create"]}}])
            args = ns(synthetic_plan=str(path), source_sha="a"*40, account="123456789012", region="us-east-2", output=None)
            with mock.patch.object(common, "_safe_path", side_effect=lambda p, **_: Path(p)), \
                 mock.patch("sys.stdout", new_callable=__import__("io").StringIO) as stdout:
                gates.plan(args)
            result = json.loads(stdout.getvalue())
            summary = result["terraformPlan"]
            self.assertEqual(summary["replacement"], 1)
            self.assertEqual(len(summary["iamActions"]), 1)
            self.assertEqual(len(summary["statefulActions"]), 1)
            self.assertIn("synthetic fixture only", result["meaning"])
            for field, value in (("source_sha", "b"*40), ("account", "000000000000"), ("region", "us-west-2")):
                bad = dict(vars(args)); bad[field] = value
                with self.subTest(field=field), self.assertRaises(common.Failure):
                    gates.plan(ns(**bad))

    def test_plan_rejects_boolean_actions_unknown_action_duplicate_address_and_non_object(self):
        invalid = [True, ["replace"], ["create", "read"]]
        for actions in invalid:
            with self.subTest(actions=actions), self.assertRaises(common.Failure):
                gates._plan_summary({"resource_changes": [{"address": "x", "type": "aws_x", "change": {"actions": actions}}]})
        row = {"address": "same", "type": "aws_x", "change": {"actions": ["create"]}}
        with self.assertRaises(common.Failure):
            gates._plan_summary({"resource_changes": [row, row]})
        with self.assertRaises(common.Failure):
            gates._plan_summary([])

    def test_deploy_check_source_and_offline_receipt_inputs_fail_closed(self):
        with mock.patch.object(common, "source_info", return_value={"sourceCommit": "a"*40, "candidateContentSha256": "c"*64, "sourceKind": "COMMITTED"}):
            with self.assertRaises(common.Failure):
                gates.deploy(ns(check_source=True, source_sha="b"*40, output=None))
            with self.assertRaises(common.Failure):
                gates.deploy(ns(offline_check=True, source_sha="a"*40, output=None,
                                receipt=None, plan=None, lock=None, tfvars=None, backend_receipt=None, signoff=None))
        with mock.patch.object(common, "source_info", side_effect=common.Failure("dirty source")):
            with self.assertRaises(common.Failure):
                gates.deploy(ns(check_source=True, source_sha=None, output=None))

    def test_cleanup_list_is_finite_and_explicitly_non_destructive(self):
        import io
        with mock.patch("sys.stdout", new_callable=io.StringIO) as output:
            gates.cleanup(ns(list=True))
        data = json.loads(output.getvalue())
        self.assertEqual(len(data["targets"]), 9)
        self.assertIs(data["deletion"], False)
        self.assertEqual(data["resourceIds"], "unresolved; no account inspection performed")


class SourceBindingTests(unittest.TestCase):
    def test_dirty_source_refuses_before_build_and_candidate_manifest_is_external(self):
        with mock.patch.object(runtime, "_source", side_effect=common.Failure("dirty source")), \
             mock.patch.object(runtime, "_sbt") as build:
            with self.assertRaises(common.Failure):
                runtime.package(ns(output="unused", candidate_manifest=None))
            build.assert_not_called()
        with tempfile.TemporaryDirectory(dir=FIXTURE_ROOT) as tmp:
            root = Path(tmp)
            manifest = root / "candidate.json"
            manifest.write_text("{}", encoding="utf-8")
            with mock.patch.object(common, "ROOT", root):
                with self.assertRaises(common.Failure):
                    common.source_info(str(root / "inside.json"))

    def test_candidate_source_manifest_rejects_path_escape_and_changed_bytes(self):
        with tempfile.TemporaryDirectory(dir=FIXTURE_ROOT) as tmp:
            root = Path(tmp) / "checkout"; root.mkdir()
            (root / "scripts").mkdir(); source = root / "scripts" / "x.py"; source.write_text("pass\n")
            manifest_path = Path(tmp) / "candidate.json"
            row = {"path": "../escape", "bytes": 0, "sha256": "0"*64}
            manifest_path.write_text(json.dumps({"kind": "PHASE13_CANDIDATE_MATERIALIZATION", "baseCommit": "a"*40, "files": [row]}))
            git = {("rev-parse", "--verify", "HEAD^{commit}"): b"a"*40,
                   ("ls-files", "-z"): b"scripts/x.py\0", ("ls-files", "--others", "--exclude-standard", "-z"): b"",
                   ("status", "--porcelain=v1", "--untracked-files=all", "-z"): b"",
                   ("diff", "--name-only", "-z", "HEAD", "--"): b""}
            with mock.patch.object(common, "ROOT", root), mock.patch.object(common, "_safe_path", side_effect=lambda p, **_: Path(p)), \
                 mock.patch.object(common, "_git_bytes", side_effect=lambda *a: git[a]):
                with self.assertRaises(common.Failure):
                    common.source_info(manifest_path)
                row.update(path="scripts/x.py", bytes=5, sha256="0"*64)
                manifest_path.write_text(json.dumps({"kind": "PHASE13_CANDIDATE_MATERIALIZATION", "baseCommit": "a"*40, "files": [row]}))
                with self.assertRaises(common.Failure):
                    common.source_info(manifest_path)


class EvidenceTests(unittest.TestCase):
    def test_archive_path_policy_rejects_traversal_absolute_and_state(self):
        for path in ("../secret.txt", "/tmp/x.txt", "state/plan.json", "C:/temp/x.json"):
            with self.subTest(path=path), self.assertRaises(common.Failure):
                evidence._safe_rel(path)

    def test_archive_rejects_credential_content_even_with_benign_filename(self):
        with tempfile.TemporaryDirectory(dir=FIXTURE_ROOT) as tmp:
            base = Path(tmp); source = base / "source"; source.mkdir()
            item = source / "notes.txt"; item.write_text("AWS_SECRET_ACCESS_KEY=synthetic-fixture-value\n")
            self.assertTrue(evidence._secret(item.read_bytes()))
            self.assertEqual(item.name, "notes.txt")

    def test_experiment_manifest_schema_bounds_reject_before_docker_or_output(self):
        args = ns(manifest="bad.json", output="/tmp/never-created")
        with mock.patch.object(evidence, "_identity", return_value=({"sourceCommit": "a"*40, "candidateContentSha256": "b"*64}, "external")), \
             mock.patch.object(evidence.common, "read_json", return_value={"schemaVersion": 1, "designation": "local-test-fixture"}), \
             mock.patch.object(evidence.shutil, "which") as docker, mock.patch.object(evidence.common, "new_output") as new_output:
            with self.assertRaises(common.Failure):
                evidence.experiment(args)
            docker.assert_not_called()
            new_output.assert_not_called()


if __name__ == "__main__":
    unittest.main(verbosity=2)
