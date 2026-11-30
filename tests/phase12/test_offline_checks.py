"""Safety tests for the Phase 12 offline-check runner; all commands are mocked."""

from __future__ import annotations

import contextlib
import importlib.util
import io
import json
import os
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest import mock


REPO = Path(__file__).resolve().parents[2]
RUNNER = REPO / "scripts" / "phase12" / "offline-checks.py"
SPEC = importlib.util.spec_from_file_location("phase12_offline_checks", RUNNER)
offline = importlib.util.module_from_spec(SPEC)
assert SPEC and SPEC.loader
SPEC.loader.exec_module(offline)
from scripts.phase13 import common


class OfflineChecksTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory(prefix="phase12-offline-checks-")
        self.addCleanup(self.temp.cleanup)
        self.base = Path(self.temp.name).resolve()
        self.source = self.base / "source"
        self.tf = self.source / "terraform"
        self.tests = self.source / "tests"
        self.scripts = self.source / "scripts"
        self.docs = self.source / "docs" / "agent-runs" / "phase-12" / "local-20261118"
        for path in (self.tf, self.tf / "environments", self.tf / "tftests", self.tests,
                     self.scripts, self.docs):
            path.mkdir(parents=True, exist_ok=True)
        (self.tf / "versions.tf").write_text(
            'terraform { required_providers { aws = { source = "hashicorp/aws" } } }\n'
            'provider "aws" {}\n', encoding="utf-8")
        (self.tf / ".terraform.lock.hcl").write_text("# reviewed lock fixture\n", encoding="utf-8")
        (self.tf / "tftests" / "complete.tftest.hcl").write_text(
            'mock_provider "aws" {}\nrun "plan" {\n  command = plan\n}\n', encoding="utf-8")
        (self.tests / "test_fixture.py").write_text("# fixture\n", encoding="utf-8")
        (self.tests / "complete.tftest.hcl").write_text(
            'mock_provider "aws" {}\nrun "plan" {\n command = plan\n}\n', encoding="utf-8")
        (self.scripts / "check.sh").write_text("set -Eeuo pipefail\n", encoding="utf-8")
        (self.scripts / "helper.py").write_text("# fixture\n", encoding="utf-8")
        (self.scripts / "README.md").write_text("fixture\n", encoding="utf-8")
        (self.docs / "accepted-local-model-binding.json").write_text("{}\n", encoding="utf-8")
        self.cache = self.base / "cache"
        self.cache.mkdir()
        (self.cache / ".terraform.lock.hcl").write_bytes((self.tf / ".terraform.lock.hcl").read_bytes())
        self.workspace = self.base / "new-workspace"
        self.terraform = self.base / "terraform.exe"
        self.bash = self.base / "bash.exe"
        self.terraform.write_bytes(b"synthetic executable placeholder")
        self.bash.write_bytes(b"synthetic executable placeholder")
        self.args = ["offline-checks", "--terraform", str(self.terraform), "--bash", str(self.bash),
                     "--provider-cache", str(self.cache), "--workspace", str(self.workspace)]
        self.patches = [
            mock.patch.object(offline, "ROOT", self.source),
            mock.patch.object(offline, "TF_SOURCE", self.tf),
            mock.patch.object(offline, "TEST_SOURCE", self.tests),
            mock.patch.object(offline, "SCRIPT_SOURCE", self.scripts),
            mock.patch.object(offline.sys, "executable", str(self.base / "python.exe")),
        ]
        for patcher in self.patches:
            patcher.start()
            self.addCleanup(patcher.stop)

    def invoke(self, argv=None):
        return offline.main() if argv is None else None

    def run_main(self, argv):
        output = io.StringIO()
        with mock.patch.object(offline.sys, "argv", argv), contextlib.redirect_stdout(output), \
                contextlib.redirect_stderr(output):
            try:
                code = offline.main()
            except SystemExit as exc:
                code = exc.code
        return code, output.getvalue()

    def test_cli_rejects_missing_help_and_unknown_arguments_before_commands(self):
        for argv in (("offline-checks",), (*self.args, "--unknown")):
            with self.subTest(argv=argv), mock.patch.object(common, "run") as run:
                code, _ = self.run_main(list(argv))
                self.assertNotEqual(code, 0)
                run.assert_not_called()
        with mock.patch.object(common, "run") as run:
            code, _ = self.run_main(["offline-checks", "--help"])
            self.assertEqual(code, 0)
            run.assert_not_called()
        self.assertFalse(self.workspace.exists())

    def test_preflight_rejects_invalid_executables_cache_and_workspace(self):
        cases = []
        missing_cache = self.base / "missing-cache"
        cases.append(("missing cache", [*self.args[:-3], "--provider-cache", str(missing_cache),
                                        "--workspace", str(self.workspace)]))
        wrong_lock = self.base / "wrong-lock-cache"
        wrong_lock.mkdir()
        (wrong_lock / ".terraform.lock.hcl").write_text("different\n", encoding="utf-8")
        cases.append(("wrong lock", ["offline-checks", "--terraform", str(self.terraform), "--bash",
                                      str(self.bash), "--provider-cache", str(wrong_lock), "--workspace",
                                      str(self.workspace)]))
        state_cache = self.base / "state-cache"
        state_cache.mkdir()
        (state_cache / ".terraform.lock.hcl").write_bytes((self.tf / ".terraform.lock.hcl").read_bytes())
        (state_cache / "terraform.tfstate.backup").write_text("synthetic", encoding="utf-8")
        cases.append(("state material", ["offline-checks", "--terraform", str(self.terraform), "--bash",
                                         str(self.bash), "--provider-cache", str(state_cache), "--workspace",
                                         str(self.workspace)]))
        existing = self.base / "existing"
        existing.mkdir()
        cases.append(("existing workspace", ["offline-checks", "--terraform", str(self.terraform), "--bash",
                                               str(self.bash), "--provider-cache", str(self.cache), "--workspace",
                                               str(existing)]))
        inside = self.source / "workspace"
        cases.append(("inside checkout", ["offline-checks", "--terraform", str(self.terraform), "--bash",
                                            str(self.bash), "--provider-cache", str(self.cache), "--workspace",
                                            str(inside)]))
        cases.append(("missing executable", ["offline-checks", "--terraform", str(self.base / "missing"),
                                               "--bash", str(self.bash), "--provider-cache", str(self.cache),
                                               "--workspace", str(self.workspace)]))
        for label, argv in cases:
            with self.subTest(label=label), mock.patch.object(common, "run") as run:
                code, _ = self.run_main(argv)
                self.assertNotEqual(code, 0)
                run.assert_not_called()
                self.assertFalse(self.workspace.exists())

    def test_static_validator_accepts_reviewed_shape_and_rejects_unsafe_shapes(self):
        root = self.base / "static-root"
        (root / "tftests").mkdir(parents=True)
        (root / "versions.tf").write_text('provider "aws" {}\n', encoding="utf-8")
        (root / "tftests" / "plan.tftest.hcl").write_text(
            'mock_provider "aws" {}\nrun "safe" {\n command = plan\n}\n', encoding="utf-8")
        offline.validate_static(root)
        invalid = (
            ('terraform.tf', 'terraform { backend "s3" {} }\n'),
            ('terraform.tf', 'resource "x" "y" { provisioner "local-exec" {} }\n'),
            ('terraform.tf', 'data "external" "x" {}\n'),
            ('terraform.tf', 'provider "aws" {}\nprovider "aws" { alias = "second" }\n'),
            ('terraform.tf', 'provider "aws" { profile = "default" }\n'),
            ('terraform.tf', 'module "unreviewed" {}\n'),
            ('tftests/plan.tftest.hcl', 'mock_provider "aws" {}\nrun "unsafe" { command = apply }\n'),
            ('tftests/plan.tftest.hcl', 'mock_provider "other" {}\nrun "safe" { command = plan }\n'),
            ('tftests/plan.tftest.hcl', 'run "unmocked" { command = plan }\n'),
        )
        for filename, content in invalid:
            with self.subTest(filename=filename, content=content):
                for path in root.glob("*.tf"):
                    path.unlink()
                test_file = root / "tftests" / "plan.tftest.hcl"
                test_file.write_text('mock_provider "aws" {}\nrun "safe" {\n command = plan\n}\n', encoding="utf-8")
                target = root / filename
                target.parent.mkdir(parents=True, exist_ok=True)
                target.write_text(content, encoding="utf-8")
                with self.assertRaises(SystemExit):
                    offline.validate_static(root)
                target.unlink()

    def test_static_validator_accepts_current_reviewed_root_and_mock_fixture(self):
        reviewed = REPO / "infra" / "terraform" / "phase12-local-20261118"
        copied = self.base / "reviewed-root"
        (copied / "tftests").mkdir(parents=True)
        for path in reviewed.glob("*.tf"):
            (copied / path.name).write_bytes(path.read_bytes())
        for source in offline.local_module_sources(reviewed).values():
            module_dest = copied / source
            module_dest.mkdir(parents=True)
            for path in (reviewed / source).glob("*.tf"):
                (module_dest / path.name).write_bytes(path.read_bytes())
        (copied / "tftests" / "complete.tftest.hcl").write_bytes(
            (REPO / "tests" / "phase12" / "complete.tftest.hcl").read_bytes())
        offline.validate_static(copied)

    def _write_reviewed_module_pair(self, root):
        (root / "main.tf").write_text(
            'module "runtime_secret_metadata" {\n  source = "./modules/secret-metadata"\n}\n'
            'module "runtime_secret_bootstrap_iam" {\n  source = "./modules/secret-bootstrap-iam"\n}\n',
            encoding="utf-8")
        for rel in ("modules/secret-metadata", "modules/secret-bootstrap-iam"):
            target = root / rel
            target.mkdir(parents=True)
            (target / "main.tf").write_text('resource "aws_secretsmanager_secret" "metadata" {}\n', encoding="utf-8")
        (root / "tftests" / "plan.tftest.hcl").write_text(
            'mock_provider "aws" {}\nrun "safe" {\n command = plan\n}\n', encoding="utf-8")

    def test_static_validator_accepts_only_the_two_reviewed_local_modules(self):
        root = self.base / "approved-module-root"
        (root / "tftests").mkdir(parents=True)
        (root / "versions.tf").write_text('provider "aws" {}\n', encoding="utf-8")
        self._write_reviewed_module_pair(root)
        offline.validate_static(root)
        sources = offline.local_module_sources(root)
        self.assertEqual(sources, {
            "runtime_secret_metadata": "./modules/secret-metadata",
            "runtime_secret_bootstrap_iam": "./modules/secret-bootstrap-iam",
        })

    def test_static_validator_rejects_remote_unknown_partial_and_escaping_modules(self):
        cases = (
            ('module "runtime_secret_metadata" {\n source = "registry.example/secret"\n}\n',
             'module "runtime_secret_bootstrap_iam" {\n source = "modules/secret-bootstrap-iam"\n}\n'),
            ('module "unreviewed" {\n source = "modules/unreviewed"\n}\n',
             'module "runtime_secret_bootstrap_iam" {\n source = "modules/secret-bootstrap-iam"\n}\n'),
            ('module "runtime_secret_metadata" {\n source = "../secret-metadata"\n}\n',
             'module "runtime_secret_bootstrap_iam" {\n source = "./modules/secret-bootstrap-iam"\n}\n'),
            ('module "runtime_secret_metadata" {\n source = "./modules/secret-metadata"\n}\n', ''),
        )
        for first, second in cases:
            with self.subTest(first=first, second=second):
                root = self.base / ("bad-module-root-" + str(abs(hash(first + second))))
                (root / "tftests").mkdir(parents=True)
                (root / "versions.tf").write_text('provider "aws" {}\n', encoding="utf-8")
                (root / "main.tf").write_text(first + second, encoding="utf-8")
                (root / "tftests" / "plan.tftest.hcl").write_text(
                    'mock_provider "aws" {}\nrun "safe" {\n command = plan\n}\n', encoding="utf-8")
                with self.assertRaises(SystemExit):
                    offline.local_module_sources(root)

    def test_runner_hashes_and_copies_approved_local_modules(self):
        self._write_reviewed_module_pair(self.tf)
        with mock.patch.object(common, "run", side_effect=self.successful_command), \
                mock.patch.object(offline, "run_local_module_init", side_effect=self.successful_init):
            code, output = self.run_main(self.args)
        self.assertEqual(code, 0, output)
        receipt = json.loads((self.workspace / "receipt.json").read_text(encoding="utf-8"))
        for rel in ("modules/secret-metadata/main.tf", "modules/secret-bootstrap-iam/main.tf"):
            copied = self.workspace / "root" / rel
            self.assertTrue(copied.is_file(), rel)
            self.assertIn("terraform/main.tf", " ".join(receipt["sourceHashes"]))
        self.assertTrue(receipt["commandSequenceComplete"])

    def successful_command(self, command, out_dir, name, **kwargs):
        env = common.child_env(kwargs["env"])
        self.assertEqual(env["TF_INPUT"], "0")
        self.assertEqual(env["AWS_EC2_METADATA_DISABLED"], "true")
        self.assertEqual(env["AWS_EC2_METADATA_SERVICE_ENDPOINT"], "http://127.0.0.1:9")
        null_device = "NUL" if os.name == "nt" else os.devnull
        self.assertEqual(env["AWS_SHARED_CREDENTIALS_FILE"], null_device)
        self.assertEqual(env["AWS_CONFIG_FILE"], null_device)
        for key in ("AWS_PROFILE", "AWS_DEFAULT_PROFILE", "AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY",
                    "AWS_SESSION_TOKEN", "AWS_SECURITY_TOKEN", "AWS_ROLE_ARN", "AWS_WEB_IDENTITY_TOKEN_FILE",
                    "TF_CLI_ARGS", "TF_CLI_ARGS_apply", "TF_WORKSPACE", "TF_TOKEN_example"):
            self.assertNotIn(key, env, f"inherited sensitive setting {key}")
        self.assertEqual(env["TF_CLI_CONFIG_FILE"], str(self.workspace / "home" / "terraform.tfrc"))
        self.assertEqual(env["TF_DATA_DIR"], str(self.workspace / "terraform-data"))
        if name == "init-local-only":
            self.assertEqual(command[1:], ["init", "-backend=false", "-get=true", "-input=false", "-lockfile=readonly", "-no-color"])
            config = Path(env["TF_CLI_CONFIG_FILE"]).read_text(encoding="utf-8")
            self.assertIn(str(self.cache / "providers"), config.replace("\\\\", "\\"))
            self.assertNotIn("direct", config)
        self.assertNotIn(str(self.workspace / "home" / ".aws"), env["AWS_SHARED_CREDENTIALS_FILE"])
        Path(out_dir, f"{name}.stdout.log").write_bytes(b"")
        Path(out_dir, f"{name}.stderr.log").write_bytes(b"")
        return {"exitCode": 0}

    def successful_init(self, command, out_dir, name, **kwargs):
        self.assertEqual(command[1:], ["init", "-backend=false", "-get=true", "-input=false", "-lockfile=readonly", "-no-color"])
        self.assertEqual(kwargs["timeout"], 240)
        self.assertEqual(kwargs["env"]["TF_DATA_DIR"], str(self.workspace / "terraform-data"))
        self.assertIn('filesystem_mirror', (self.workspace / "home" / "terraform.tfrc").read_text(encoding="utf-8"))
        Path(out_dir, f"{name}.stdout.log").write_bytes(b"")
        Path(out_dir, f"{name}.stderr.log").write_bytes(b"")
        return {"exitCode": 0}

    def test_child_environment_is_scrubbed_and_receipt_passes_only_full_sequence(self):
        inherited = {"AWS_PROFILE": "synthetic", "AWS_SHARED_CREDENTIALS_FILE": "synthetic",
                     "AWS_CONFIG_FILE": "synthetic", "AWS_SESSION_TOKEN": "synthetic-token",
                     "AWS_ACCESS_KEY_ID": "synthetic-key", "AWS_SECRET_ACCESS_KEY": "synthetic-secret",
                     "TF_CLI_ARGS_apply": "-auto-approve", "TF_CLI_ARGS": "apply",
                     "TF_WORKSPACE": "synthetic", "TF_TOKEN_example": "synthetic"}
        with mock.patch.dict(os.environ, inherited, clear=False), \
                mock.patch.object(common, "run", side_effect=self.successful_command) as run, \
                mock.patch.object(offline, "run_local_module_init", side_effect=self.successful_init) as init:
            code, output = self.run_main(self.args)
        receipt = json.loads((self.workspace / "receipt.json").read_text(encoding="utf-8"))
        self.assertEqual(code, 0, f"{output}\n{receipt}")
        self.assertEqual(run.call_count, len(receipt["expectedCommands"]) - 1)
        init.assert_called_once()
        self.assertEqual(receipt["status"], "PASS")
        self.assertTrue(receipt["commandSequenceComplete"])
        self.assertTrue(all(row["exitCode"] == 0 for row in receipt["commands"]))
        self.assertEqual(receipt["commands"][0]["name"], "init-local-only")
        self.assertEqual(receipt["commands"][0]["argv"][2], "-backend=false")
        self.assertEqual(receipt["commands"][-1]["argv"][1], "test")

    def test_bounded_launch_timeout_and_nonzero_never_write_pass_receipt(self):
        failures = (("launch", common.Failure("synthetic launch refusal", 3)),
                    ("timeout", common.Failure("synthetic timeout", 4)),
                    ("nonzero", common.Failure("synthetic child exit", 9, raw_exit_status=9)))
        for label, failure in failures:
            with self.subTest(failure=label):
                if self.workspace.exists():
                    import shutil
                    shutil.rmtree(self.workspace)
                self.workspace = self.base / ("workspace-" + type(failure).__name__)
                self.args[-1] = str(self.workspace)
                calls = [0]

                def fail_second(command, out_dir, name, **kwargs):
                    calls[0] += 1
                    if calls[0] == 2:
                        raise failure
                    Path(out_dir, f"{name}.stdout.log").write_bytes(b"")
                    Path(out_dir, f"{name}.stderr.log").write_bytes(b"")
                    return {"exitCode": 0}

                with mock.patch.object(common, "run", side_effect=fail_second), \
                        mock.patch.object(offline, "run_local_module_init", side_effect=self.successful_init):
                    code, _ = self.run_main(self.args)
                self.assertEqual(calls[0], 2)
                self.assertEqual(code, failure.code)
                receipt_path = self.workspace / "receipt.json"
                self.assertTrue(receipt_path.is_file())
                receipt = json.loads(receipt_path.read_text(encoding="utf-8"))
                self.assertEqual(receipt["status"], "FAIL")
                self.assertFalse(receipt["commandSequenceComplete"])
                self.assertEqual(receipt["commands"][-1]["exitCode"], 9 if label == "nonzero" else None)


if __name__ == "__main__":
    unittest.main()
