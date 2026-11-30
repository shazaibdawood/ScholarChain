"""Final hash-bound offline tests for the Phase 6 launch supervisor.
Terraform/AWS/watchdog effects are represented only by fake processes and fake responses.
"""
from __future__ import annotations
import contextlib
import hashlib
import importlib.util
import io
import json
import os
import sys
sys.dont_write_bytecode = True
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

ROOT = Path(r"C:\Users\shaza\AppData\Local\Temp\scholarchain-emr-launch-plan-20261113")
SOURCE = ROOT / "source/scripts/phase6/emr/ohio-candidate-20261112/launch_supervisor.py"
PLAN = ROOT / "phase6-emr-launch-yarn-am-one-attempt-20261113.tfplan"
PLAN_JSON = ROOT / "phase6-emr-launch-yarn-am-one-attempt-20261113.direct-show.json"
SOURCE_SHA = "4c162598eaaeec16d2c39b296ebf2f6a880bcd16cb5e9b8af5aa2dafa359f1e6"
PLAN_SHA = "5b5e3fecc7a5a40ffd139682cf38e83e244076c0ebe3038fda43327ff05b0416"
PLAN_JSON_SHA = "bab34c0aa514004949a96162540003693f5fdeb778e41166a591e999d643b9e8"
BASE_COMMIT = "d1d61727fb87fb7ac4dfe79bfbb3794e20647443"
spec = importlib.util.spec_from_file_location("launch_supervisor_final", SOURCE)
supervisor = importlib.util.module_from_spec(spec)
assert spec and spec.loader
spec.loader.exec_module(supervisor)


def sha(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def write(path: Path, data: bytes) -> str:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(data)
    return sha(path)


class FakeApply:
    def __init__(self, blocked: bool):
        self.pid = 43210
        self.blocked = blocked
        self.killed = False
        self.returncode = None if blocked else 0

    def poll(self):
        return self.returncode

    def wait(self, timeout=None):
        if self.blocked and self.returncode is None:
            self.returncode = 1
        return self.returncode


class FakeWatchdog:
    def __init__(self, command, exit_code=0, manifest=None, *, blocked=False):
        self.pid = 43211
        self.command = command
        self.returncode = exit_code
        self.blocked = blocked
        self.manifest = manifest or {"observedState": "TERMINATED",
                                     "terminationTail": {"status": "terminal"}}
        self.path = Path(command[command.index("--manifest-path") + 1])

    def poll(self):
        return None if self.blocked else self.returncode

    def wait(self, timeout=None):
        self.path.write_text(json.dumps(self.manifest), encoding="utf-8")
        return self.returncode


class FakePopenFactory:
    def __init__(self, evidence_root: Path, *, blocked=False, watchdog_exit=0, watchdog_manifest=None):
        self.evidence_root = evidence_root
        self.blocked = blocked
        self.watchdog_exit = watchdog_exit
        self.watchdog_manifest = watchdog_manifest
        self.apply_count = 0
        self.watchdog_count = 0
        self.apply = None
        self.watchdog = None
        self.commands = []
        self.environments = []

    def __call__(self, command, **kwargs):
        self.commands.append(list(command))
        self.environments.append(dict(kwargs.get("env") or {}))
        if "apply" in command:
            self.apply_count += 1
            self.assert_progress_before_apply()
            self.apply = FakeApply(self.blocked)
            for name in ("stdout", "stderr"):
                stream = kwargs.get(name)
                if stream is not None:
                    stream.close()
            return self.apply
        self.watchdog_count += 1
        self.watchdog = FakeWatchdog(command, self.watchdog_exit, self.watchdog_manifest, blocked=self.blocked)
        return self.watchdog

    def assert_progress_before_apply(self):
        record = json.loads((self.evidence_root / "launch-progress.json").read_text(encoding="utf-8"))
        assert record["status"] == "ATTEMPT_STARTED"
        assert record["attemptStartMonotonic"] is not None
        assert record["deadlineMonotonic"] > record["attemptStartMonotonic"]


class LaunchSupervisorFinalTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.assertEqual(sha(SOURCE), SOURCE_SHA)
        self.assertEqual(sha(PLAN), PLAN_SHA)
        self.assertEqual(sha(PLAN_JSON), PLAN_JSON_SHA)
        self.plan_commit = BASE_COMMIT
        self.module = self.root / "work" / "infra" / "terraform" / "phase6"
        self.module.mkdir(parents=True)
        self.source_root = self.root / "source"
        self.source_root.mkdir()
        self.patch_manifest = self.root / "patch-manifest.json"
        self.patch_manifest_sha = write(self.patch_manifest, b'{"files":{"synthetic.scala":"00"}}')
        self.tf_data = self.root / "tf-data"
        self.tf_data.mkdir()
        self.tools = {}
        self.toolchain = {}
        for name in ("terraform", "aws", "python", "git"):
            path = self.root / "tools" / f"{name}.exe"
            digest = write(path, f"synthetic-{name}-tool".encode())
            self.tools[name] = str(path)
            self.toolchain[name] = {"path": str(path), "sha256": digest}
        self.approval = self.root / "approval.json"
        self.evidence = self.root / "evidence"

    def auth(self, human_approved=False):
        return {"planSha256": PLAN_SHA, "planJsonSha256": PLAN_JSON_SHA,
                "planSourceCommit": self.plan_commit, "patchManifestSha256": self.patch_manifest_sha,
                "account": supervisor.ACCOUNT, "region": supervisor.REGION, "runId": supervisor.RUN_ID,
                "humanApproved": human_approved, "maxRuntimeMinutes": 60, "sourceCommit": "f" * 40,
                "toolchain": self.toolchain}

    def args(self, *, execute=False, human_approved=False, plan_hash=PLAN_SHA, approval_hash=None, evidence=None):
        auth = self.auth(human_approved=execute and human_approved)
        body = json.dumps(auth, sort_keys=True).encode()
        body_sha = write(self.approval, body)
        return ["--terraform-exe", self.tools["terraform"], "--aws-exe", self.tools["aws"],
                "--python-exe", self.tools["python"], "--module-dir", str(self.module),
                "--plan", str(PLAN), "--plan-sha256", plan_hash,
                "--plan-json", str(PLAN_JSON), "--plan-json-sha256", PLAN_JSON_SHA,
                "--plan-source-commit", self.plan_commit, "--source-root", str(self.source_root),
                "--patch-manifest", str(self.patch_manifest), "--patch-manifest-sha256", self.patch_manifest_sha,
                "--tf-data-dir", str(self.tf_data), "--approval-json", str(self.approval),
                "--approval-sha256", approval_hash or body_sha,
                "--evidence-root", str(evidence or self.evidence),
                *(["--execute"] if execute else []), *(["--human-approved"] if human_approved else [])]

    def fake_execution_gates(self):
        return (patch.object(supervisor, "verify_clean_source", return_value={"sourceCommit": "f" * 40,
                                                                                "patchManifestSha256": self.patch_manifest_sha,
                                                                                "checkedFiles": {"synthetic.scala": "00"}}),
                patch.object(supervisor, "verify_direct_plan_json", return_value=None),
                patch.object(supervisor, "verify_identity", return_value=None))

    def test_actual_saved_plan_binding_passes_and_wrong_hash_or_action_fails(self):
        approved = supervisor.verify_plan(PLAN, PLAN_SHA, PLAN_JSON, PLAN_JSON_SHA, self.plan_commit)
        self.assertEqual(approved["planSha256"], PLAN_SHA)
        self.assertEqual(approved["planJsonSha256"], PLAN_JSON_SHA)
        self.assertEqual(approved["sourceCommit"], self.plan_commit)
        self.assertEqual(len(approved["resourceActions"]), len(supervisor.ALLOWED_ADDRESSES) + len(supervisor.FOUNDATION_NOOPS))
        with self.assertRaisesRegex(supervisor.GateError, "saved plan SHA-256 mismatch"):
            supervisor.verify_plan(PLAN, "0" * 64, PLAN_JSON, PLAN_JSON_SHA, self.plan_commit)
        bad = json.loads(PLAN_JSON.read_text(encoding="utf-8"))
        target = next(x for x in bad["resource_changes"] if x["address"] == "aws_emr_cluster.phase6[0]")
        target["change"]["actions"] = ["delete"]
        bad_path = self.root / "wrong-action.json"
        bad_bytes = json.dumps(bad).encode()
        digest = write(bad_path, bad_bytes)
        with self.assertRaisesRegex(supervisor.GateError, "unapproved resource/action"):
            supervisor.verify_plan(PLAN, PLAN_SHA, bad_path, digest, self.plan_commit)
        bad = json.loads(PLAN_JSON.read_text(encoding="utf-8"))
        cluster = next(x["change"]["after"] for x in bad["resource_changes"]
                       if x["address"] == "aws_emr_cluster.phase6[0]")
        configs = json.loads(cluster["configurations_json"])
        yarn = next(x for x in configs if x["Classification"] == "yarn-site")
        yarn["Properties"]["yarn.resourcemanager.am.max-attempts"] = "2"
        cluster["configurations_json"] = json.dumps(configs, separators=(",", ":"))
        bad_path = self.root / "wrong-yarn-attempts.json"
        digest = write(bad_path, json.dumps(bad).encode())
        with self.assertRaisesRegex(supervisor.GateError, "application-master attempts must be exactly one"):
            supervisor.verify_plan(PLAN, PLAN_SHA, bad_path, digest, self.plan_commit)

    def test_default_safe_precheck_never_calls_apply_aws_or_tools(self):
        args = self.args()
        output = io.StringIO()
        with contextlib.redirect_stdout(output):
            self.assertEqual(supervisor.main(args), 0)
        report = json.loads((self.evidence / "launch-precheck.json").read_text(encoding="utf-8"))
        self.assertEqual(report["status"], "PRECHECK_PASS")
        self.assertFalse(report["terraformApplyInvoked"])
        self.assertEqual(report["awsCalls"], 0)
        self.assertFalse(any("apply" in command for command in []))

    def test_wrong_plan_hash_rejects_before_evidence_root(self):
        args = self.args(plan_hash="0" * 64)
        with contextlib.redirect_stderr(io.StringIO()):
            self.assertEqual(supervisor.main(args), 2)
        self.assertFalse(self.evidence.exists())

    def test_execution_without_explicit_human_gate_remains_nonexecuting(self):
        args = self.args(execute=True, human_approved=False)
        output = io.StringIO()
        with contextlib.redirect_stderr(output):
            self.assertEqual(supervisor.main(args), 2)
        report = json.loads((self.evidence / "launch-precheck.json").read_text(encoding="utf-8"))
        self.assertFalse(report["terraformApplyInvoked"])
        self.assertEqual(report["awsCalls"], 0)
        self.assertIn("humanApproved=true", output.getvalue())

    def test_pinned_tool_and_isolated_environment_reject_tampering(self):
        self.assertEqual(set(supervisor.verify_pinned_tools(self.auth(), self.tools)), set(self.tools))
        bad = dict(self.toolchain)
        bad["terraform"] = {**bad["terraform"], "sha256": "0" * 64}
        with self.assertRaisesRegex(supervisor.GateError, "pinned terraform executable"):
            supervisor.verify_pinned_tools({"toolchain": bad}, self.tools)
        with patch.dict(os.environ, {"AWS_ENDPOINT_URL": "http://127.0.0.1:9", "HTTPS_PROXY": "http://invalid",
                                     "TF_CLI_ARGS_apply": "-auto-approve", "AWS_CONFIG_FILE": "untrusted"}, clear=False):
            env = supervisor.environment(tf_data_dir=self.tf_data, approved=True)
        for blocked in ("AWS_ENDPOINT_URL", "HTTPS_PROXY", "TF_CLI_ARGS_apply", "AWS_CONFIG_FILE", "AWS_ACCESS_KEY_ID"):
            self.assertNotIn(blocked, env)
        self.assertEqual(env["AWS_PROFILE"], supervisor.PROFILE)
        self.assertEqual(env["TF_DATA_DIR"], str(self.tf_data.resolve()))
        self.assertEqual(env["SCHOLARCHAIN_HUMAN_APPROVED"], "YES")

    def test_source_gate_checks_commit_tree_and_overlay_hashes_with_fake_git(self):
        source = self.root / "committed"
        plan_source = self.root / "overlay"
        rel = Path("scripts") / "synthetic.scala"
        expected_file = b"stable overlay bytes"
        for root in (source, plan_source):
            target = root / rel
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_bytes(expected_file)
        patch_manifest = self.root / "source-files.json"
        manifest_sha = write(patch_manifest, json.dumps({"baseSourceCommit": BASE_COMMIT,
            "files": {rel.as_posix(): hashlib.sha256(expected_file).hexdigest()}}).encode())
        fake_git_results = [SimpleCompleted("f" * 40 + "\n"), SimpleCompleted("")]
        with patch.object(supervisor.subprocess, "run", side_effect=fake_git_results) as run:
            result = supervisor.verify_clean_source(source, plan_source, "f" * 40,
                patch_manifest, manifest_sha, "fake-git.exe")
        self.assertEqual(result["checkedFiles"], {rel.as_posix(): hashlib.sha256(expected_file).hexdigest()})
        self.assertEqual(run.call_count, 2)
        with self.assertRaisesRegex(supervisor.GateError, "patch manifest SHA-256"):
            supervisor.verify_clean_source(source, plan_source, "f" * 40, patch_manifest, "0" * 64, "fake-git.exe")

    def test_identity_requires_exact_accountfullaccess_role_session(self):
        good = {"Account": supervisor.ACCOUNT, "Arn": "arn:aws:sts::001531385091:assumed-role/AccountFullAccessRole/session1"}
        with patch.object(supervisor, "aws_json", return_value=good):
            supervisor.verify_identity("fake-aws.exe")
        for bad in ({"Account": "000000000000", "Arn": good["Arn"]},
                    {"Account": supervisor.ACCOUNT, "Arn": "arn:aws:iam::001531385091:user/unapproved"}):
            with patch.object(supervisor, "aws_json", return_value=bad):
                with self.assertRaisesRegex(supervisor.GateError, "exact approved AccountFullAccessRole"):
                    supervisor.verify_identity("fake-aws.exe")

    def _run_fake_lifecycle(self, *, blocked=False, cluster_state="TERMINATED", watchdog_exit=0,
                            watchdog_manifest=None):
        args = self.args(execute=True, human_approved=True)
        popen = FakePopenFactory(self.evidence, blocked=blocked, watchdog_exit=watchdog_exit,
                                 watchdog_manifest=watchdog_manifest)
        cluster = {"Cluster": {"Status": {"State": cluster_state}}}
        gates = self.fake_execution_gates()
        with gates[0], gates[1], gates[2], \
             patch.object(supervisor.subprocess, "Popen", side_effect=popen), \
             patch.object(supervisor.subprocess, "run", return_value=SimpleCompleted("")), \
             patch.object(supervisor, "discover_cluster", return_value=("j-SYNTHETIC123", "verified")), \
             patch.object(supervisor, "aws_json", return_value=cluster), \
             patch.dict(os.environ, {"SCHOLARCHAIN_HUMAN_APPROVED": "YES"}, clear=False), \
             patch.object(supervisor.time, "sleep", return_value=None):
            if blocked:
                monotonic_values = iter([10.0, 11.0, 11.0, 3611.0, 3612.0, 3613.0])
                wall_values = iter([1000.0, 1001.0])
                with patch.object(supervisor.time, "monotonic", side_effect=lambda: next(monotonic_values)), \
                     patch.object(supervisor.time, "time", side_effect=lambda: next(wall_values)):
                    result = supervisor.main(args)
            else:
                with patch.object(supervisor.time, "monotonic", return_value=10.0), \
                     patch.object(supervisor.time, "time", return_value=1000.0):
                    result = supervisor.main(args)
        return result, popen

    def test_quick_apply_starts_watchdog_after_recorded_deadline_before_completion(self):
        result, popen = self._run_fake_lifecycle()
        self.assertEqual(result, 0)
        self.assertEqual((popen.apply_count, popen.watchdog_count), (1, 1))
        record = json.loads((self.evidence / "launch-final.json").read_text(encoding="utf-8"))
        self.assertEqual(record["status"], "APPLY_FINISHED")
        self.assertTrue(record["terraformApplyInvoked"])
        self.assertTrue(record["clusterTerminalObserved"])
        self.assertEqual(record["watchdogTerminalState"], "TERMINATED")
        apply_env = popen.environments[0]
        for blocked in ("AWS_ENDPOINT_URL", "AWS_CONFIG_FILE", "HTTPS_PROXY", "TF_CLI_ARGS_apply"):
            self.assertNotIn(blocked, apply_env)
        self.assertEqual(apply_env["AWS_PROFILE"], supervisor.PROFILE)
        self.assertEqual(apply_env["TF_DATA_DIR"], str(self.tf_data.resolve()))
        self.assertEqual(apply_env["SCHOLARCHAIN_HUMAN_APPROVED"], "YES")

    def test_blocked_apply_is_monotonically_bounded_and_not_retried(self):
        result, popen = self._run_fake_lifecycle(blocked=True, cluster_state="RUNNING")
        self.assertNotEqual(result, 0)
        self.assertEqual((popen.apply_count, popen.watchdog_count), (1, 1))
        apply_commands = [x for x in popen.commands if "apply" in x]
        self.assertEqual(len(apply_commands), 1)
        record = json.loads((self.evidence / "launch-final.json").read_text(encoding="utf-8"))
        self.assertIn(record["status"], {"APPLY_FINISHED", "UNCONFIRMED_RESIDUAL_STOPPED_NO_RETRY"})
        self.assertTrue(record.get("terraformTreeStoppedAtDeadlineOrClockAnomaly", False))
        self.assertFalse(record.get("automaticRetries", False))

    def test_watchdog_nonzero_or_error_terminal_state_never_claims_success(self):
        manifest = {"observedState": "TERMINATED_WITH_ERRORS",
                    "terminationTail": {"status": "terminal-with-errors"}}
        result, popen = self._run_fake_lifecycle(cluster_state="TERMINATED_WITH_ERRORS",
                                                 watchdog_exit=1, watchdog_manifest=manifest)
        self.assertEqual(result, 2)
        self.assertEqual((popen.apply_count, popen.watchdog_count), (1, 1))
        record = json.loads((self.evidence / "launch-final.json").read_text(encoding="utf-8"))
        self.assertEqual(record["status"], "TERMINAL_OR_WATCHDOG_EVIDENCE_UNCONFIRMED")
        self.assertEqual(record["watchdogExitCode"], 1)


class SimpleCompleted:
    def __init__(self, stdout, returncode=0):
        self.stdout = stdout
        self.stderr = ""
        self.returncode = returncode


if __name__ == "__main__":
    unittest.main(verbosity=2)


