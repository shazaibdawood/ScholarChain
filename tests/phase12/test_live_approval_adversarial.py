"""Independent adversarial tests for the frozen Phase 12 plan/apply route.

All executable boundaries are temporary stubs. Tests create synthetic state
metadata only and never launch host AWS, Terraform, Git, or network commands.
"""

from __future__ import annotations

import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import unittest
from datetime import datetime, timedelta, timezone


SOURCE_ROOT = Path(__file__).resolve().parents[2]
PHASE12_SOURCE = SOURCE_ROOT / "scripts" / "phase12"
SOURCE_SHA = "a" * 40
TREE_SHA = "b" * 40
ACCOUNT = "123456789012"
REGION = "us-east-2"
PROFILE = "phase12-synthetic-profile"
PRINCIPAL = f"arn:aws:sts::{ACCOUNT}:assumed-role/Phase12TestRole/session-1"
ROLES = ("query", "graph", "vector", "ranking", "synthesis", "verification", "worker")


def digest(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def write_json(path: Path, value: object) -> None:
    path.write_text(json.dumps(value, separators=(",", ":")), encoding="utf-8")


def configuration_digest(root: Path) -> str:
    h = hashlib.sha256()
    files = sorted([*root.glob("*.tf"), *root.glob("*.tf.json")], key=lambda p: p.name)
    for path in files:
        name, data = path.name.encode("utf-8"), path.read_bytes()
        h.update(len(name).to_bytes(4, "big") + name + len(data).to_bytes(8, "big") + data)
    return h.hexdigest()


class RouteFixture(unittest.TestCase):
    """Temporary source tree and only mocked Git, AWS, and Terraform executables."""

    @classmethod
    def setUpClass(cls) -> None:
        cls.bash = os.environ.get("PHASE12_BASH") or shutil.which("bash")
        if os.name != "posix" or not cls.bash:
            raise unittest.SkipTest("Phase 12 route tests require a POSIX bash runtime")

    def setUp(self) -> None:
        self.temp = tempfile.TemporaryDirectory(prefix="phase12-live-route-test-")
        self.base = Path(self.temp.name)
        self.root = self.base / "checkout"
        self.bin = self.base / "bin"
        self.bin.mkdir()
        self.script_root = self.root / "scripts" / "phase12"
        self.script_root.mkdir(parents=True)
        self.tf_root = self.root / "infra" / "terraform" / "phase12-local-20261118"
        self.tf_root.mkdir(parents=True)
        self.tf_data_dir = self.base / "terraform-data"
        self.tf_data_dir.mkdir()
        self.state = self.base / "synthetic-existing.tfstate"
        self.state.write_text('{"version":4,"lineage":"fixture-only","serial":3}\n', encoding="utf-8")
        self.tf_metadata = self.tf_data_dir / "terraform.tfstate"
        write_json(self.tf_metadata, {"backend": {"type": "local", "config": {"path": str(self.state)}}})
        self.tfvars = self.base / "reviewed.tfvars"
        self.tfvars.write_text('region = "us-east-2"\n', encoding="utf-8")
        (self.tf_root / ".terraform.lock.hcl").write_text('provider "hashicorp/aws" { version = "6.73.0" }\n', encoding="utf-8")
        (self.tf_root / "main.tf").write_text('terraform { required_version = "= 1.17.0" }\n', encoding="utf-8")
        self.call_log = self.base / "mock-calls.jsonl"
        self.copy_frozen_scripts()
        self.write_exec("git", self.git_stub())
        self.write_exec("aws", self.aws_stub())
        self.write_exec("terraform", self.terraform_stub())
        self.call_log.unlink(missing_ok=True)
        self.state_receipt = self.base / "backend-receipt.json"
        self.write_backend_receipt()
        self.plan = self.base / "approved-plan.bin"
        self.plan_json = Path(str(self.plan) + ".json")
        self.plan_review = self.base / "approved-plan-review.json"
        self.plan_receipt = Path(str(self.plan) + ".receipt")
        self.plan_approval = self.base / "plan-approval.json"
        self.apply_approval = self.base / "apply-approval.json"
        self.signoff = self.base / "plan-signoff.json"
        self.manifest = self.base / "deployment-manifest.json"
        self.apply_evidence = self.base / "apply-evidence"
        self.write_approval("plan")

    def tearDown(self) -> None:
        self.temp.cleanup()

    def copy_frozen_scripts(self) -> None:
        copied_names = ("common.sh", "plan.sh", "deploy.sh", "bounded-command.py", "approval.py", "receipts.py")
        logical_paths = (
            "scripts/phase12/approval.py", "scripts/phase12/common.sh", "scripts/phase12/plan.sh",
            "scripts/phase12/deploy.sh", "scripts/phase12/bounded-command.py", "scripts/phase12/receipts.py",
            "scripts/phase12/state-metadata.py", "scripts/phase12/README.md",
            "scripts/phase12/test_approval_cli.py", "scripts/phase12/test_bounded_command.py",
            "scripts/phase12/test_state_metadata.py", "tests/phase12/test_live_approval_adversarial.py",
        )
        git = shutil.which("git")
        if not git:
            self.skipTest("Git is required for read-only canonical blob binding")
        self.source_copy_bindings: list[dict[str, str]] = []
        source_bytes: dict[str, bytes] = {}
        for logical_path in logical_paths:
            source = SOURCE_ROOT / logical_path
            raw = source.read_bytes()
            # Git-Bash/PowerShell host files may be CRLF. The POSIX fixture uses
            # Git's filtered LF working bytes and records that normalization.
            canonical = raw.replace(b"\r\n", b"\n")
            bound = subprocess.run(
                [git, "-c", f"safe.directory={SOURCE_ROOT}", "-C", str(SOURCE_ROOT),
                 "hash-object", f"--path={logical_path}", "--stdin"],
                input=canonical, capture_output=True, check=False,
            )
            if bound.returncode != 0:
                self.fail("read-only git hash-object could not bind the fixture's canonical source bytes")
            self.source_copy_bindings.append({
                "path": logical_path,
                "raw_sha256": hashlib.sha256(raw).hexdigest(),
                "tested_lf_sha256": hashlib.sha256(canonical).hexdigest(),
                "git_filtered_blob": bound.stdout.decode("ascii").strip(),
            })
            source_bytes[logical_path] = canonical

        for name in copied_names:
            logical_path = f"scripts/phase12/{name}"
            canonical = source_bytes[logical_path]
            destination = self.script_root / name
            destination.write_bytes(canonical)
            if name.endswith(".sh"):
                destination.chmod(0o700)
        evidence_dir = os.environ.get("PHASE12_TEST_EVIDENCE_DIR")
        if evidence_dir:
            binding_name = os.environ.get("PHASE12_TEST_EVIDENCE_BINDING_NAME", "source-copy-bindings.json")
            if Path(binding_name).name != binding_name:
                self.fail("source binding evidence name must be a filename")
            binding_path = Path(evidence_dir) / binding_name
            encoded = json.dumps(self.source_copy_bindings, indent=2, sort_keys=True) + "\n"
            if binding_path.exists():
                if binding_path.read_text(encoding="utf-8") != encoded:
                    self.fail("existing source-copy binding evidence differs; refusing overwrite")
            else:
                binding_path.write_text(encoded, encoding="utf-8")

    def write_exec(self, name: str, text: str) -> Path:
        path = self.bin / name
        path.write_text(text, encoding="utf-8")
        path.chmod(0o700)
        check = subprocess.run([str(path), "--fixture-probe"], capture_output=True, check=False, timeout=5)
        if name == "git":
            self.assertEqual(check.returncode, 91, "mock Git executable was not run from the temporary fixture")
        elif name in ("aws", "terraform"):
            self.assertEqual(check.returncode, 92 if name == "aws" else 93,
                             f"mock {name} executable was not run from the temporary fixture")
        return path

    def git_stub(self) -> str:
        return """#!/bin/sh
case "$*" in
  *"status --porcelain"*)
    if [ "${MOCK_GIT_STATUS_FAILURE:-}" = "1" ]; then
      printf '%s\n' 'synthetic git status failure' >&2
      exit 2
    fi
    exit 0 ;;
  *"HEAD^{tree}"*) printf '%s\\n' 'bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb' ;;
  *"rev-parse --verify HEAD"*) printf '%s\\n' 'aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa' ;;
  *) printf '%s\\n' 'mock git rejected unsupported invocation' >&2; exit 91 ;;
esac
"""

    def aws_stub(self) -> str:
        payload = json.dumps({"Account": ACCOUNT, "Arn": PRINCIPAL})
        log = str(self.call_log)
        return f"""#!{sys.executable}
import json, os, pathlib, sys
with pathlib.Path({log!r}).open('a', encoding='utf-8') as stream:
    stream.write(json.dumps({{'tool':'aws','args':sys.argv[1:],'env_keys':sorted(os.environ)}})+'\\n')
if sys.argv[1:4] == ['sts','get-caller-identity','--query']:
    print({payload!r})
    raise SystemExit(0)
print('unexpected mocked AWS operation', file=sys.stderr)
raise SystemExit(92)
"""

    def terraform_stub(self) -> str:
        log = str(self.call_log)
        plan_json = json.dumps({"resource_changes": [{"address": "aws_s3_bucket.synthetic", "change": {"actions": ["create"]}}]}, separators=(",", ":"))
        state_marker = str(self.state)
        return f"""#!{sys.executable}
import json, os, pathlib, sys
args=sys.argv[1:]
with pathlib.Path({log!r}).open('a', encoding='utf-8') as stream:
    stream.write(json.dumps({{'tool':'terraform','args':args,'env_keys':sorted(os.environ)}})+'\\n')
if 'plan' in args:
    out=next(item.split('=',1)[1] for item in args if item.startswith('-out='))
    pathlib.Path(out).write_bytes(b'SYNTHETIC-SAVED-PLAN')
    raise SystemExit(2)
if 'show' in args:
    print({plan_json!r})
    raise SystemExit(0)
if 'apply' in args:
    pathlib.Path({state_marker!r}).write_text('{{"synthetic_apply_effect":"uncertain"}}\\n', encoding='utf-8')
    print('synthetic apply failed after possible effect', file=sys.stderr)
    raise SystemExit(47)
print('unexpected mocked Terraform operation', file=sys.stderr)
raise SystemExit(93)
"""

    def write_backend_receipt(self) -> None:
        data = {
            "schema": "scholarchain.phase12.backend-state.v1", "backend_type": "local",
            "backend_key": str(self.state), "state_path": str(self.state),
            "tf_data_dir": str(self.tf_data_dir),
            "backend_metadata_sha256": digest(self.tf_metadata), "workspace": "default",
            "account": ACCOUNT, "region": REGION, "state_lineage": "fixture-only-lineage",
            "serial": 3, "state_sha256": digest(self.state),
            "backend_configuration_sha256": configuration_digest(self.tf_root),
            "observed_at": "2026-11-24T12:00:00Z",
        }
        write_json(self.state_receipt, data)

    def common_approval(self) -> dict[str, object]:
        terraform, aws = self.bin / "terraform", self.bin / "aws"
        return {
            "source_sha": SOURCE_SHA, "source_tree_sha": TREE_SHA,
            "expires_at": (datetime.now(timezone.utc) + timedelta(hours=1)).isoformat(),
            "account": ACCOUNT, "region": REGION, "principal_arn": PRINCIPAL,
            "aws_profile": PROFILE,
            "provider_lock_sha256": digest(self.tf_root / ".terraform.lock.hcl"),
            "tfvars_sha256": digest(self.tfvars), "backend_receipt_sha256": digest(self.state_receipt),
            "configuration_sha256": configuration_digest(self.tf_root),
            "terraform_binary_sha256": digest(terraform), "aws_cli_binary_sha256": digest(aws),
            "tf_data_dir": str(self.tf_data_dir), "backend_metadata_sha256": digest(self.tf_metadata),
            "max_runtime_seconds": 90, "max_gross_cost_usd": 1.0,
        }

    def write_approval(self, mode: str) -> None:
        data = self.common_approval()
        if mode == "plan":
            data.update({"kind": "PHASE12_PLAN", "status": "HUMAN_APPROVED_PLAN_ONLY",
                         "plan_output_path": str(self.plan)})
            write_json(self.plan_approval, data)
            return
        data.update({
            "kind": "PHASE12_APPLY", "status": "HUMAN_APPROVED_EXACT_SAVED_PLAN_APPLY",
            "plan_sha256": digest(self.plan), "plan_receipt_sha256": digest(self.plan_receipt),
            "plan_review_sha256": digest(self.plan_review), "deployment_manifest_sha256": digest(self.manifest),
            "apply_evidence_path": str(self.apply_evidence), "max_stabilization_seconds": 20,
        })
        write_json(self.apply_approval, data)

    def plan_env(self) -> dict[str, str]:
        return {
            "PATH": str(self.bin) + os.pathsep + os.environ.get("PATH", "/usr/bin:/bin"),
            "HOME": str(self.base), "AWS_PROFILE": PROFILE, "AWS_REGION": REGION,
            "PHASE12_TF_DATA_DIR": str(self.tf_data_dir),
            "PHASE12_PLAN_APPROVAL": str(self.plan_approval),
            "PHASE12_PLAN_APPROVAL_SHA256": digest(self.plan_approval),
            "PHASE12_TFVARS_FILE": str(self.tfvars),
            "PHASE12_BACKEND_RECEIPT": str(self.state_receipt),
            "PHASE12_PLAN_FILE": str(self.plan),
        }

    def run_script(self, name: str, env: dict[str, str], timeout: int = 40) -> subprocess.CompletedProcess[str]:
        resolved = subprocess.run(
            [self.bash, "-c", "command -v git; command -v aws; command -v terraform"],
            cwd=self.root, env=env, capture_output=True, text=True, timeout=5, check=False,
        )
        expected = "\n".join(str(self.bin / name) for name in ("git", "aws", "terraform")) + "\n"
        if resolved.returncode != 0 or resolved.stdout != expected:
            self.fail(f"external executable paths were not pinned to fixture stubs: {resolved.stdout!r} {resolved.stderr!r}")
        return subprocess.run([self.bash, str(self.script_root / name)], cwd=self.root, env=env,
                              capture_output=True, text=True, timeout=timeout, check=False)

    def calls(self) -> list[dict[str, object]]:
        if not self.call_log.exists():
            return []
        return [json.loads(row) for row in self.call_log.read_text(encoding="utf-8").splitlines()]

    def prepare_apply_inputs(self) -> None:
        plan_doc = {"resource_changes": [{"address": "aws_s3_bucket.synthetic", "change": {"actions": ["create"]}}]}
        self.assertEqual(json.loads(self.plan_json.read_text(encoding="utf-8")), plan_doc)
        review = {
            "kind": "SCHOLARCHAIN_PHASE12_PLAN_REVIEW_V1", "source_sha": SOURCE_SHA,
            "account": ACCOUNT, "region": REGION, "plan_sha256": digest(self.plan),
            "plan_json_sha256": digest(self.plan_json),
            "reviewed_controls": ["iam", "network", "encryption"],
            "resource_actions": [{"address": "aws_s3_bucket.synthetic", "actions": ["create"]}],
            "stateful_action_addresses": ["aws_s3_bucket.synthetic"], "reviewed_gross_cost_usd": 0.1,
        }
        write_json(self.plan_review, review)
        self.write_manifest_target(ACCOUNT, REGION)
        actual = {
            "source_sha": SOURCE_SHA, "plan_sha256": digest(self.plan),
            "provider_lock_sha256": digest(self.tf_root / ".terraform.lock.hcl"),
            "tfvars_sha256": digest(self.tfvars), "backend_receipt_sha256": digest(self.state_receipt),
        }
        receipt_lines = [f"{key}={value}" for key, value in actual.items()]
        receipt_lines.insert(1, "terraform_detailed_exit=2")
        self.plan_receipt.write_text("\n".join(receipt_lines) + "\n", encoding="ascii")
        write_json(self.signoff, {"status": "HUMAN_APPROVED_EXACT_PLAN", **actual})
        self.write_approval("apply")

    def write_manifest_target(self, account: str, region: str) -> None:
        rows = {}
        for role in ROLES:
            rows[role] = {
                "cluster_arn": f"arn:aws:ecs:{region}:{account}:cluster/synthetic",
                "service_name": role,
                "task_definition_arn": f"arn:aws:ecs:{region}:{account}:task-definition/synthetic-{role}:1",
                "repository_uri": f"{account}.dkr.ecr.{region}.amazonaws.com/synthetic/{role}",
                "image_digest": "sha256:" + ("1" * 64), "expected_running_count": 1,
            }
        write_json(self.manifest, {"source_sha": SOURCE_SHA, "roles": rows})

    def deploy_env(self) -> dict[str, str]:
        return {
            **self.plan_env(),
            "PHASE12_PLAN_RECEIPT": str(self.plan_receipt),
            "PHASE12_PLAN_JSON": str(self.plan_json), "PHASE12_PLAN_REVIEW": str(self.plan_review),
            "PHASE12_DEPLOY_SIGNOFF": str(self.signoff),
            "PHASE12_DEPLOYMENT_MANIFEST": str(self.manifest),
            "PHASE12_DEPLOY_EVIDENCE_DIR": str(self.apply_evidence),
            "PHASE12_APPLY_APPROVAL": str(self.apply_approval),
            "PHASE12_APPLY_APPROVAL_SHA256": digest(self.apply_approval),
        }


class LiveApprovalAdversarialTests(RouteFixture):
    def select_implicit_local_without_metadata(self) -> None:
        self.tf_metadata.unlink()
        backend = json.loads(self.state_receipt.read_text(encoding="utf-8"))
        backend["backend_metadata_sha256"] = "ABSENT_IMPLICIT_LOCAL"
        write_json(self.state_receipt, backend)
        approval = json.loads(self.plan_approval.read_text(encoding="utf-8"))
        approval["backend_receipt_sha256"] = digest(self.state_receipt)
        approval["backend_metadata_sha256"] = "ABSENT_IMPLICIT_LOCAL"
        write_json(self.plan_approval, approval)

    def test_plan_cli_executes_only_mocked_plan_and_binds_artifacts(self) -> None:
        original_state_hash = digest(self.state)
        result = self.run_script("plan.sh", self.plan_env())
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        calls = self.calls()
        self.assertEqual([row["tool"] for row in calls], ["aws", "terraform", "terraform"])
        self.assertEqual(calls[0]["args"][:2], ["sts", "get-caller-identity"])
        terraform_calls = [row["args"] for row in calls if row["tool"] == "terraform"]
        self.assertTrue(any("plan" in args and "-refresh=false" in args for args in terraform_calls))
        self.assertTrue(any("show" in args and "-json" in args for args in terraform_calls))
        self.assertFalse(any("apply" in args for args in terraform_calls))
        self.assertEqual(self.plan.read_bytes(), b"SYNTHETIC-SAVED-PLAN")
        self.assertEqual(digest(self.state), original_state_hash, "plan-only route changed synthetic state")
        self.assertEqual(self.plan_json.read_text(encoding="utf-8").strip().startswith("{"), True)
        self.assertIn("plan_sha256=" + digest(self.plan), self.plan_receipt.read_text(encoding="ascii"))
        for row in calls:
            if row["tool"] in ("aws", "terraform"):
                keys = set(row["env_keys"])
                self.assertFalse(keys.intersection({"AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "AWS_SESSION_TOKEN"}))

    def test_git_status_failure_refuses_before_sts_or_plan(self) -> None:
        env = self.plan_env()
        env["MOCK_GIT_STATUS_FAILURE"] = "1"
        result = self.run_script("plan.sh", env)
        self.assertNotEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertIn("synthetic git status failure", result.stderr)
        self.assertEqual(self.calls(), [], "Git status failure must stop before AWS STS or Terraform")
        self.assertFalse(self.plan.exists())

    def test_bad_or_expired_plan_approval_stops_before_sts_and_terraform(self) -> None:
        for case in ("missing", "wrong-hash", "expired", "wrong-region", "wrong-tree", "wrong-output"):
            with self.subTest(case=case):
                # Recreate the fixture for each mutation, preserving clean output paths.
                if case not in ("missing", "wrong-hash"):
                    self.tearDown()
                    self.setUp()
                env = self.plan_env()
                approval = json.loads(self.plan_approval.read_text(encoding="utf-8"))
                if case == "expired":
                    approval["expires_at"] = "2000-01-01T00:00:00Z"
                elif case == "wrong-region":
                    approval["region"] = "us-west-1"
                    env["AWS_REGION"] = REGION
                elif case == "wrong-tree":
                    approval["source_tree_sha"] = "c" * 40
                elif case == "wrong-output":
                    approval["plan_output_path"] = str(self.base / "other-plan.bin")
                if case not in ("missing", "wrong-hash"):
                    write_json(self.plan_approval, approval)
                    env["PHASE12_PLAN_APPROVAL_SHA256"] = digest(self.plan_approval)
                elif case == "wrong-hash":
                    env["PHASE12_PLAN_APPROVAL_SHA256"] = "0" * 64
                else:
                    env.pop("PHASE12_PLAN_APPROVAL")
                result = self.run_script("plan.sh", env)
                self.assertNotEqual(result.returncode, 0, result.stdout + result.stderr)
                self.assertEqual(self.calls(), [])
                self.assertFalse(self.plan.exists())

    def test_source_target_backend_configuration_and_state_mismatches_stop_before_plan(self) -> None:
        mutations = (
            ("source", lambda approval, env: approval.update(source_sha="c" * 40), None),
            ("account", lambda approval, env: approval.update(account="999999999999"), None),
            ("principal", lambda approval, env: approval.update(principal_arn=f"arn:aws:iam::{ACCOUNT}:role/Other"), None),
            ("profile", lambda approval, env: approval.update(aws_profile="other-profile"), None),
            ("lock", None, lambda: (self.tf_root / ".terraform.lock.hcl").write_text("changed lock\n", encoding="utf-8")),
            ("tfvars", None, lambda: self.tfvars.write_text("region = \\\"us-west-2\\\"\\n", encoding="utf-8")),
            ("configuration", None, lambda: (self.tf_root / "main.tf").write_text("changed config\\n", encoding="utf-8")),
            ("backend receipt", None, lambda: self.state_receipt.write_text("{}\\n", encoding="utf-8")),
            ("state fingerprint", None, lambda: self.state.write_text("changed synthetic state\\n", encoding="utf-8")),
            ("backend metadata", None, lambda: self.tf_metadata.write_text("changed metadata\\n", encoding="utf-8")),
            ("tf data dir binding", lambda approval, env: approval.update(tf_data_dir=str(self.base / "other-tfdata")), None),
        )
        for index, (label, approval_change, file_change) in enumerate(mutations):
            with self.subTest(binding=label):
                if index:
                    self.tearDown()
                    self.setUp()
                env = self.plan_env()
                approval = json.loads(self.plan_approval.read_text(encoding="utf-8"))
                if approval_change:
                    approval_change(approval, env)
                    write_json(self.plan_approval, approval)
                    env["PHASE12_PLAN_APPROVAL_SHA256"] = digest(self.plan_approval)
                if file_change:
                    file_change()
                result = self.run_script("plan.sh", env)
                self.assertNotEqual(result.returncode, 0, result.stdout + result.stderr)
                calls = self.calls()
                if label == "principal":
                    # The exact simulated STS identity is read, then rejected;
                    # Terraform is never reached.
                    self.assertEqual([row["tool"] for row in calls], ["aws"])
                else:
                    self.assertEqual(calls, [])
                self.assertFalse(self.plan.exists())

    def test_implicit_local_backend_requires_exact_metadata_absence(self) -> None:
        self.select_implicit_local_without_metadata()
        absent_result = self.run_script("plan.sh", self.plan_env())
        self.assertEqual(absent_result.returncode, 0, absent_result.stdout + absent_result.stderr)
        self.assertFalse((self.tf_root / ".terraform" / "terraform.tfstate").exists())

        self.tearDown()
        self.setUp()
        self.select_implicit_local_without_metadata()
        self.tf_metadata.write_text('{"appeared":"after approval"}\n', encoding="utf-8")
        appeared_result = self.run_script("plan.sh", self.plan_env())
        self.assertNotEqual(appeared_result.returncode, 0, appeared_result.stdout + appeared_result.stderr)
        self.assertEqual(self.calls(), [])
        self.assertFalse(self.plan.exists())

    def test_apply_requires_distinct_exact_approval_and_plan_signoff(self) -> None:
        plan_result = self.run_script("plan.sh", self.plan_env())
        self.assertEqual(plan_result.returncode, 0, plan_result.stdout + plan_result.stderr)
        self.prepare_apply_inputs()

        missing_apply = self.deploy_env()
        missing_apply.pop("PHASE12_APPLY_APPROVAL")
        result = self.run_script("deploy.sh", missing_apply)
        self.assertNotEqual(result.returncode, 0)
        self.assertFalse(self.apply_evidence.exists())
        self.assertFalse(any("apply" in row.get("args", []) for row in self.calls() if row["tool"] == "terraform"))

        missing_signoff = self.deploy_env()
        missing_signoff.pop("PHASE12_DEPLOY_SIGNOFF")
        result = self.run_script("deploy.sh", missing_signoff)
        self.assertNotEqual(result.returncode, 0)
        self.assertFalse(self.apply_evidence.exists())
        self.assertFalse(any("apply" in row.get("args", []) for row in self.calls() if row["tool"] == "terraform"))

    def test_expired_or_mismatched_apply_bindings_never_reach_apply(self) -> None:
        cases = ("expired", "wrong-kind", "wrong-plan", "wrong-plan-json", "wrong-review", "wrong-manifest")
        for index, case in enumerate(cases):
            with self.subTest(case=case):
                if index:
                    self.tearDown()
                    self.setUp()
                planned = self.run_script("plan.sh", self.plan_env())
                self.assertEqual(planned.returncode, 0, planned.stdout + planned.stderr)
                self.prepare_apply_inputs()
                env = self.deploy_env()
                if case in ("expired", "wrong-kind"):
                    approval = json.loads(self.apply_approval.read_text(encoding="utf-8"))
                    approval["expires_at" if case == "expired" else "kind"] = (
                        "2000-01-01T00:00:00Z" if case == "expired" else "PHASE12_PLAN"
                    )
                    write_json(self.apply_approval, approval)
                    env["PHASE12_APPLY_APPROVAL_SHA256"] = digest(self.apply_approval)
                else:
                    path = {
                        "wrong-plan": self.plan,
                        "wrong-plan-json": self.plan_json,
                        "wrong-review": self.plan_review,
                        "wrong-manifest": self.manifest,
                    }[case]
                    path.write_bytes(path.read_bytes() + b"changed-after-approval")
                self.call_log.unlink(missing_ok=True)
                result = self.run_script("deploy.sh", env)
                self.assertNotEqual(result.returncode, 0, result.stdout + result.stderr)
                self.assertFalse(self.apply_evidence.exists())
                calls = self.calls()
                self.assertFalse(any(row["tool"] == "terraform" and "apply" in row["args"] for row in calls))
                self.assertFalse(any(row["tool"] == "aws" and row["args"][:1] == ["ecs"] for row in calls))

    def test_internally_valid_wrong_target_manifest_is_rejected_before_sts_or_apply(self) -> None:
        for index, (label, account, region) in enumerate((
            ("wrong-account", "999999999999", REGION),
            ("wrong-region", ACCOUNT, "us-west-1"),
        )):
            with self.subTest(target=label):
                if index:
                    self.tearDown()
                    self.setUp()
                planned = self.run_script("plan.sh", self.plan_env())
                self.assertEqual(planned.returncode, 0, planned.stdout + planned.stderr)
                self.prepare_apply_inputs()
                self.write_manifest_target(account, region)
                approval = json.loads(self.apply_approval.read_text(encoding="utf-8"))
                approval["deployment_manifest_sha256"] = digest(self.manifest)
                write_json(self.apply_approval, approval)
                env = self.deploy_env()
                self.call_log.unlink(missing_ok=True)
                result = self.run_script("deploy.sh", env)
                self.assertNotEqual(result.returncode, 0, result.stdout + result.stderr)
                self.assertFalse(self.apply_evidence.exists())
                self.assertEqual(self.calls(), [], "wrong-target manifest must fail before STS, Terraform show, or apply")

    def test_exact_apply_approval_records_uncertain_failure_without_retry(self) -> None:
        plan_result = self.run_script("plan.sh", self.plan_env())
        self.assertEqual(plan_result.returncode, 0, plan_result.stdout + plan_result.stderr)
        self.prepare_apply_inputs()
        result = self.run_script("deploy.sh", self.deploy_env())
        self.assertNotEqual(result.returncode, 0)
        output = result.stdout + result.stderr
        self.assertIn("outcome may be uncertain", output)
        self.assertEqual((self.apply_evidence / "apply-status-00-pending.txt").read_text(encoding="ascii"), "PENDING_OR_UNCERTAIN\n")
        status = (self.apply_evidence / "apply-status-01-result.txt").read_text(encoding="ascii")
        self.assertRegex(status, r"^FAILED_OR_UNCERTAIN exit=\d+\n$")
        calls = self.calls()
        applies = [row for row in calls if row["tool"] == "terraform" and "apply" in row["args"]]
        self.assertEqual(len(applies), 1)
        self.assertFalse(any(row["tool"] == "aws" and row["args"][:1] == ["ecs"] for row in calls))
        self.assertIn("synthetic_apply_effect", self.state.read_text(encoding="utf-8"))


if __name__ == "__main__":
    unittest.main(verbosity=2)
