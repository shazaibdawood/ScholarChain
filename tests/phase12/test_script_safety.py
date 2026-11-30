"""Offline safety contract tests for the Phase 12 operational script interface.

Run from the repository with Python: python -m unittest discover -s tests/phase12.
All script processes receive synthetic credentials/config paths and a PATH whose
cloud-command shims leave a canary if unexpectedly executed.
"""

from __future__ import annotations

import os
from pathlib import Path
import shutil
import subprocess
import tempfile
import unittest
import re


REPO = Path(__file__).resolve().parents[2]
SCRIPTS = REPO / "scripts" / "phase12"
INTERFACES = (
    "plan.sh",
    "deploy.sh",
    "rollback.sh",
    "smoke-test.sh",
    "run-bounded-pipeline.sh",
    "cleanup.sh",
)
INFO_ARGS = (("--help",), ("--list",), ("--offline-check",))
CLOUD_TOOLS = ("aws", "terraform", "docker", "curl", "wget")


class ScriptSafetyTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.temp = tempfile.TemporaryDirectory(prefix="phase12-script-safety-")
        cls.root = Path(cls.temp.name)
        cls.bin = cls.root / "bin"
        cls.bin.mkdir()
        cls.canary = cls.root / "cloud-command-was-run"
        cls.bash = os.environ.get("PHASE12_BASH")
        if not cls.bash:
            candidate = Path(r"C:\Program Files\Git\usr\bin\bash.exe")
            cls.bash = str(candidate) if candidate.is_file() else shutil.which("bash")
        if not cls.bash:
            raise unittest.SkipTest("Bash is required for script safety tests")
        if "windows\\system32\\bash.exe" in cls.bash.lower().replace("/", "\\"):
            raise unittest.SkipTest("WSL bash.exe is not a Git Bash substitute; set PHASE12_BASH")
        (cls.root / "empty-home").mkdir()
        (cls.root / "empty-aws-config").write_text("[profile phase12-synthetic-no-credentials]\ncredential_process = phase12-credential-process\n", encoding="utf-8")
        (cls.root / "empty-aws-credentials").write_text("", encoding="utf-8")
        for name in (*CLOUD_TOOLS, "phase12-credential-process"):
            shim = cls.bin / name
            shim.write_text(
                "#!/bin/sh\nprintf '%s\\n' \"$0 $*\" >> \"$PHASE12_CANARY\"\nexit 97\n",
                encoding="utf-8",
            )
            shim.chmod(0o755)

    def bash_path(self, path: Path) -> str:
        value = str(path.resolve()).replace("\\", "/")
        match = re.match(r"^([A-Za-z]):/(.*)$", value)
        return f"/{match.group(1).lower()}/{match.group(2)}" if match else value

    @classmethod
    def tearDownClass(cls) -> None:
        cls.temp.cleanup()

    def invoke(self, script: str, *args: str, extra_env: dict[str, str] | None = None):
        env = {
            **{key: os.environ[key] for key in ("SystemRoot", "WINDIR", "PATHEXT", "TEMP", "TMP") if key in os.environ},
            "PATH": self.bash_path(self.bin) + ":/usr/bin:/bin:/mingw64/bin",
            "HOME": self.bash_path(self.root / "empty-home"),
            "USERPROFILE": str(self.root / "empty-home"),
            "AWS_CONFIG_FILE": self.bash_path(self.root / "empty-aws-config"),
            "AWS_SHARED_CREDENTIALS_FILE": self.bash_path(self.root / "empty-aws-credentials"),
            "AWS_EC2_METADATA_DISABLED": "true",
            "PHASE12_CANARY": self.bash_path(self.canary),
            "PHASE12_HUMAN_GATE_FILE": self.bash_path(self.root / "fake-gate"),
            "AWS_PROFILE": "phase12-synthetic-no-credentials",
            "AWS_ACCESS_KEY_ID": "synthetic-invalid",
            "AWS_SECRET_ACCESS_KEY": "synthetic-invalid",
            "AWS_SESSION_TOKEN": "synthetic-invalid",
        }
        env.update(extra_env or {})
        for name in (*CLOUD_TOOLS, "phase12-credential-process"):
            qualified = subprocess.run(
                [self.bash, "-c", "command -v -- \"$1\"", "phase12-qualify", name],
                cwd=self.root, env=env, text=True, stdout=subprocess.PIPE,
                stderr=subprocess.PIPE, timeout=5, check=False,
            )
            expected = self.bash_path(self.bin / name)
            self.assertEqual(qualified.returncode, 0, qualified.stderr)
            self.assertEqual(qualified.stdout.strip().replace("\\", "/"), expected, f"unsafe resolution for {name}")
        self.canary.unlink(missing_ok=True)
        result = subprocess.run(
            [self.bash, self.bash_path(SCRIPTS / script), *args],
            cwd=self.root,
            env=env,
            text=True,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            timeout=10,
            check=False,
        )
        self.assertFalse(
            self.canary.exists(),
            f"{script} invoked a cloud command for args={args!r}; stdout={result.stdout!r}; stderr={result.stderr!r}",
        )
        return result

    def test_safe_information_modes_for_every_script(self):
        for script in INTERFACES:
            for args in INFO_ARGS:
                with self.subTest(script=script, args=args):
                    result = self.invoke(script, *args)
                    self.assertEqual((result.returncode, result.stderr), (0, ""), result.stdout)

    def test_default_invocation_fails_closed(self):
        for script in INTERFACES:
            with self.subTest(script=script):
                result = self.invoke(script)
                self.assertNotEqual(result.returncode, 0, result.stdout)
                self.assertIn("ERROR:", result.stderr)
                if script == "plan.sh":
                    self.assertIn(
                        "ERROR: Explicit tfvars, existing-state backend receipt, plan path, and separate plan approval are required.",
                        result.stderr,
                    )
                    self.assertNotIn("STEP ", result.stdout + result.stderr)
                else:
                    self.assertIn("STEP ", result.stdout + result.stderr)

    def test_unknown_options_positionals_and_dry_run_spellings_fail_closed(self):
        for script in INTERFACES:
            for args in (("--unknown",), ("unexpected",), ("--dry-run",), ("--dryrun",)):
                with self.subTest(script=script, args=args):
                    result = self.invoke(script, *args)
                    self.assertNotEqual(result.returncode, 0, result.stdout)

    def test_fake_gate_and_cloud_enabling_environment_do_not_enable_operations(self):
        gate = self.root / "fake-gate"
        gate.write_text("LOCAL-ONLY-EXPLICIT-GATE\n", encoding="utf-8")
        flags = {
            "PHASE12_ENABLE_CLOUD": "1",
            "PHASE12_ALLOW_APPLY": "true",
            "PHASE12_HUMAN_GATE_FILE": str(gate),
            "TF_IN_AUTOMATION": "1",
            "AWS_REGION": "us-east-2",
        }
        for script in INTERFACES:
            with self.subTest(script=script):
                result = self.invoke(script, extra_env=flags)
                self.assertNotEqual(result.returncode, 0, result.stdout)

    def test_cleanup_default_prints_ephemeral_and_retained_scope_before_refusing(self):
        result = self.invoke("cleanup.sh")
        output = result.stdout + result.stderr
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("ephemeral", output.lower())
        self.assertIn("retained", output.lower())
        self.assertLess(output.lower().find("ephemeral"), output.find("ERROR:"))
        self.assertLess(output.lower().find("retained"), output.find("ERROR:"))

    def test_cleanup_argument_validation_fails_closed(self):
        for args in (("--confirm",), ("--all",), ("--retain-data",), ("unexpected",)):
            with self.subTest(args=args):
                result = self.invoke("cleanup.sh", *args)
                self.assertNotEqual(result.returncode, 0, result.stdout + result.stderr)
                self.assertIn("ERROR:", result.stderr)

    def test_deploy_dirty_source_refusal_precedes_cloud_tools(self):
        # Isolated fixture repository; never inspect or mutate the actual repository index.
        fixture = self.root / "fixture-repo"
        shutil.copytree(SCRIPTS, fixture / "scripts" / "phase12")
        (fixture / "infra" / "terraform" / "phase12-local-20261118").mkdir(parents=True)
        git = shutil.which("git")
        git_env = {
            **{key: os.environ[key] for key in ("SystemRoot", "WINDIR", "PATHEXT", "TEMP", "TMP") if key in os.environ},
            "PATH": self.bash_path(self.bin) + ":/usr/bin:/bin:/mingw64/bin",
            "HOME": self.bash_path(self.root / "empty-home"),
            "GIT_CONFIG_GLOBAL": os.devnull,
            "GIT_CONFIG_SYSTEM": os.devnull,
            "GIT_CONFIG_NOSYSTEM": "1",
            "GIT_TERMINAL_PROMPT": "0",
        }
        subprocess.run([git, "init", "-q", str(fixture)], check=True, env=git_env)
        subprocess.run([git, "-C", str(fixture), "-c", "user.name=Fixture", "-c", "user.email=fixture@example.invalid", "commit", "--allow-empty", "-qm", "fixture"], check=True, env=git_env)
        (fixture / "dirty.txt").write_text("uncommitted\n", encoding="utf-8")
        env = {**git_env,
            "USERPROFILE": str(self.root / "empty-home"),
            "AWS_CONFIG_FILE": self.bash_path(self.root / "empty-aws-config"),
            "AWS_SHARED_CREDENTIALS_FILE": self.bash_path(self.root / "empty-aws-credentials"),
            "AWS_EC2_METADATA_DISABLED": "true",
            "AWS_PROFILE": "phase12-synthetic-no-credentials",
            "PHASE12_CANARY": self.bash_path(self.canary),
            "PHASE12_APPLY_TIMEOUT_SECONDS": "5",
            "PHASE12_STABILIZATION_TIMEOUT_SECONDS": "5",
        }
        env["PATH"] = self.bash_path(self.bin) + ":/usr/bin:/bin:/mingw64/bin"
        self.canary.unlink(missing_ok=True)
        result = subprocess.run([self.bash, self.bash_path(fixture / "scripts/phase12/deploy.sh")], cwd=fixture, env=env, text=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE, timeout=10, check=False)
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("dirty", (result.stdout + result.stderr).lower())
        self.assertNotIn("command not found", (result.stdout + result.stderr).lower())
        self.assertNotIn("unbound variable", (result.stdout + result.stderr).lower())
        self.assertFalse(self.canary.exists(), result.stdout + result.stderr)

    def test_deploy_clean_source_check_binds_full_head_without_cloud_calls(self):
        fixture = self.root / "clean-fixture"
        shutil.copytree(SCRIPTS, fixture / "scripts" / "phase12")
        (fixture / "infra" / "terraform" / "phase12-local-20261118").mkdir(parents=True)
        git = shutil.which("git")
        git_env = {
            **{key: os.environ[key] for key in ("SystemRoot", "WINDIR", "PATHEXT", "TEMP", "TMP") if key in os.environ},
            "PATH": self.bash_path(self.bin) + ":/usr/bin:/bin:/mingw64/bin",
            "HOME": self.bash_path(self.root / "empty-home"),
            "USERPROFILE": str(self.root / "empty-home"),
            "GIT_CONFIG_GLOBAL": os.devnull, "GIT_CONFIG_SYSTEM": os.devnull,
            "GIT_CONFIG_NOSYSTEM": "1", "GIT_TERMINAL_PROMPT": "0",
            "PHASE12_CANARY": self.bash_path(self.canary),
        }
        subprocess.run([git, "init", "-q", str(fixture)], check=True, env=git_env)
        subprocess.run([git, "-C", str(fixture), "add", "--all"], check=True, env=git_env)
        subprocess.run([git, "-C", str(fixture), "-c", "user.name=Fixture", "-c", "user.email=fixture@example.invalid", "commit", "--allow-empty", "-qm", "fixture"], check=True, env=git_env)
        head = subprocess.check_output([git, "-C", str(fixture), "rev-parse", "HEAD"], env=git_env, text=True).strip()
        env = {**git_env, "AWS_CONFIG_FILE": self.bash_path(self.root / "empty-aws-config"),
               "AWS_SHARED_CREDENTIALS_FILE": self.bash_path(self.root / "empty-aws-credentials"),
               "AWS_EC2_METADATA_DISABLED": "true", "AWS_PROFILE": "phase12-synthetic-no-credentials"}
        self.canary.unlink(missing_ok=True)
        result = subprocess.run([self.bash, self.bash_path(fixture / "scripts/phase12/deploy.sh"), "--check-source"], cwd=fixture, env=env, text=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE, timeout=10, check=False)
        output = result.stdout + result.stderr
        self.assertEqual(result.returncode, 0, output)
        self.assertIn(head, output)
        self.assertFalse(self.canary.exists(), output)

    def test_scripts_have_strict_mode_step_markers_and_no_embedded_secret_values(self):
        secret_patterns = ("AKIA[0-9A-Z]{16}", "-----BEGIN (?:RSA |EC )?PRIVATE KEY-----")
        import re

        for script in INTERFACES:
            source = (SCRIPTS / script).read_text(encoding="utf-8")
            with self.subTest(script=script):
                self.assertRegex(source, r"set -Eeuo pipefail")
                common = (SCRIPTS / "common.sh").read_text(encoding="utf-8")
                self.assertTrue("step " in source.lower() or "step " in common.lower())
                for pattern in secret_patterns:
                    self.assertIsNone(re.search(pattern, source), f"possible secret in {script}")

    def test_cloud_trap_stubs_are_reachable_and_refuse(self):
        for name in (*CLOUD_TOOLS, "phase12-credential-process"):
            with self.subTest(tool=name):
                self.canary.unlink(missing_ok=True)
                env = {"PATH": self.bash_path(self.bin) + ":/usr/bin:/bin:/mingw64/bin", "PHASE12_CANARY": self.bash_path(self.canary)}
                qualified = subprocess.run([self.bash, "-c", "command -v -- \"$1\"", "phase12-qualify", name], env=env, text=True, capture_output=True, timeout=5)
                expected = self.bash_path(self.bin / name)
                self.assertEqual(qualified.returncode, 0)
                self.assertEqual(qualified.stdout.strip().replace("\\", "/"), expected)
                result = subprocess.run([self.bash, expected], env=env, text=True, capture_output=True, timeout=5)
                self.assertNotEqual(result.returncode, 0)
                self.assertTrue(self.canary.exists(), f"{name} shim not reached")


if __name__ == "__main__":
    unittest.main()
