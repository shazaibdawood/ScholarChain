"""Exercise Phase 12 approval CLI with mocked git/AWS/Terraform executables."""
import hashlib
import importlib.util
import json
import os
import sys
import subprocess
import tempfile
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
SCRIPTS = ROOT / "scripts" / "phase12"
TF_ROOT = ROOT / "infra" / "terraform" / "phase12-local-20261118"
APPROVAL_SPEC = importlib.util.spec_from_file_location("phase12_approval", SCRIPTS / "approval.py")
approval_module = importlib.util.module_from_spec(APPROVAL_SPEC)
APPROVAL_SPEC.loader.exec_module(approval_module)


def digest(path):
    h = hashlib.sha256()
    with Path(path).open("rb") as stream:
        for block in iter(lambda: stream.read(65536), b""):
            h.update(block)
    return h.hexdigest()


@unittest.skipUnless(os.name == "posix", "Phase 12 bounded CLI requires POSIX process groups")
class ApprovalCliTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.temp_path = Path(self.temp.name)
        self.bin = self.temp_path / "bin"
        self.bin.mkdir()
        self.calls = self.temp_path / "calls"
        self.write_exec("git", "#!/bin/sh\ncase \"$*\" in *'status --porcelain'*) exit 0;; *'HEAD^{tree}'*) printf '%s\\n' 'bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb';; *) printf '%s\\n' 'aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa';; esac\n")
        self.write_exec("aws", "#!/usr/bin/python3\nimport json,pathlib,sys\npathlib.Path(%r).open('a').write('aws\\n')\nprint(json.dumps({'Account':'123456789012','Arn':'arn:aws:sts::123456789012:assumed-role/AccountFullAccessRole/session-1'}))\n" % str(self.calls))
        self.write_exec("terraform", "#!/usr/bin/python3\nimport pathlib,sys\npathlib.Path(%r).open('a').write('terraform '+' '.join(sys.argv[1:])+'\\n')\na=sys.argv\nif 'show' in a: print('{\\\"resource_changes\\\":[]}')\nelse:\n out=next(x[5:] for x in a if x.startswith('-out='));pathlib.Path(out).write_bytes(b'mocked-saved-plan');print('mock plan')\n" % str(self.calls))
        self.tfvars = self.temp_path / "reviewed.tfvars"
        self.tfvars.write_text('region = "us-east-2"\n', encoding="utf-8")
        self.backend = self.temp_path / "backend.json"
        self.backend.write_text("{}", encoding="utf-8")
        self.state = self.temp_path / "existing.tfstate"
        self.state.write_text('{"version":4,"lineage":"fixture-lineage","serial":1}', encoding="utf-8")
        self.tf_data_dir = self.temp_path / "tfdata"
        self.tf_data_dir.mkdir()
        (self.tf_data_dir / "terraform.tfstate").write_text(json.dumps({
            "backend": {"type": "local", "config": {"path": str(self.state)}}
        }), encoding="utf-8")
        self.out = self.temp_path / "plan.bin"
        self.approval = self.temp_path / "plan-approval.json"
        self.make_approval()

    def tearDown(self):
        self.temp.cleanup()

    def write_exec(self, name, content):
        path = self.bin / name
        path.write_text(content, encoding="utf-8")
        path.chmod(0o755)
        return path

    def make_approval(self):
        aws, terraform = self.bin / "aws", self.bin / "terraform"
        config = approval_module.config_hash(TF_ROOT)
        backend = {
            "schema": "scholarchain.phase12.backend-state.v1", "backend_type": "local",
            "backend_key": str(self.state), "state_path": str(self.state), "account": "123456789012", "region": "us-east-2",
            "state_lineage": "fixture-lineage", "serial": 1, "state_sha256": digest(self.state),
            "tf_data_dir": str(self.tf_data_dir), "backend_metadata_sha256": digest(self.tf_data_dir / "terraform.tfstate"), "workspace": "default",
            "backend_configuration_sha256": config, "observed_at": "2026-11-24T00:00:00Z",
        }
        self.backend.write_text(json.dumps(backend, separators=(",", ":")), encoding="utf-8")
        data = {
            "kind": "PHASE12_PLAN", "status": "HUMAN_APPROVED_PLAN_ONLY",
            "source_sha": "a" * 40, "source_tree_sha": "b" * 40,
            "expires_at": (datetime.now(timezone.utc) + timedelta(hours=1)).isoformat(),
            "account": "123456789012", "region": "us-east-2",
            "principal_arn": "arn:aws:sts::123456789012:assumed-role/AccountFullAccessRole/session-1", "aws_profile": "test-profile",
            "provider_lock_sha256": digest(TF_ROOT / ".terraform.lock.hcl"),
            "tfvars_sha256": digest(self.tfvars), "backend_receipt_sha256": digest(self.backend),
            "configuration_sha256": config, "terraform_binary_sha256": digest(terraform),
            "aws_cli_binary_sha256": digest(aws), "max_runtime_seconds": 60, "max_gross_cost_usd": 1,
            "plan_output_path": str(self.out),
            "tf_data_dir": str(self.tf_data_dir), "backend_metadata_sha256": digest(self.tf_data_dir / "terraform.tfstate"),
        }
        self.approval.write_text(json.dumps(data, separators=(",", ":")), encoding="utf-8")

    def set_implicit_local_without_metadata(self):
        metadata = self.tf_data_dir / "terraform.tfstate"
        metadata.unlink(missing_ok=True)
        backend = json.loads(self.backend.read_text(encoding="utf-8"))
        backend["backend_metadata_sha256"] = "ABSENT_IMPLICIT_LOCAL"
        self.backend.write_text(json.dumps(backend, separators=(",", ":")), encoding="utf-8")
        approval = json.loads(self.approval.read_text(encoding="utf-8"))
        approval["backend_receipt_sha256"] = digest(self.backend)
        approval["backend_metadata_sha256"] = "ABSENT_IMPLICIT_LOCAL"
        self.approval.write_text(json.dumps(approval, separators=(",", ":")), encoding="utf-8")

    def run_plan(self, approval_hash=None):
        env = os.environ.copy()
        env.update({
            "PATH": str(self.bin) + os.pathsep + env["PATH"],
            "AWS_PROFILE": "test-profile", "AWS_REGION": "us-east-2",
            "PHASE12_TF_DATA_DIR": str(self.tf_data_dir),
            "PHASE12_PLAN_APPROVAL": str(self.approval),
            "PHASE12_PLAN_APPROVAL_SHA256": approval_hash or digest(self.approval),
            "PHASE12_TFVARS_FILE": str(self.tfvars),
            "PHASE12_BACKEND_RECEIPT": str(self.backend), "PHASE12_PLAN_FILE": str(self.out),
        })
        return subprocess.run(["bash", str(SCRIPTS / "plan.sh")], cwd=ROOT, env=env,
                              capture_output=True, text=True, timeout=90, check=False)

    def test_plan_cli_uses_approved_identity_and_mocked_terraform(self):
        result = self.run_plan()
        self.assertEqual(result.returncode, 0, result.stderr)
        calls = self.calls.read_text(encoding="utf-8").splitlines()
        self.assertTrue(calls[0].startswith("aws"))
        self.assertTrue(calls[1].startswith("terraform "))
        self.assertIn("-refresh=false", calls[1])
        self.assertEqual(self.out.read_bytes(), b"mocked-saved-plan")
        receipt = Path(str(self.out) + ".receipt").read_text(encoding="ascii")
        self.assertIn("plan_sha256=" + digest(self.out), receipt)
        self.assertTrue(Path(str(self.out) + ".json").exists())

    def test_implicit_local_without_metadata_is_approved_and_usable(self):
        self.set_implicit_local_without_metadata()
        result = self.run_plan()
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(self.calls.read_text(encoding="utf-8").splitlines()[0], "aws")

    def test_metadata_appearing_after_absent_sentinel_refuses_before_sts(self):
        self.set_implicit_local_without_metadata()
        (self.tf_data_dir / "terraform.tfstate").write_text('{"backend":{"type":"remote"}}', encoding="utf-8")
        result = self.run_plan()
        self.assertNotEqual(result.returncode, 0)
        self.assertFalse(self.calls.exists())
        self.assertIn("backend metadata appeared", result.stderr)

    def test_initialized_remote_metadata_refuses_before_sts(self):
        metadata = self.tf_data_dir / "terraform.tfstate"
        metadata.write_text(json.dumps({"backend": {"type": "remote", "config": {"path": str(self.state)}}}), encoding="utf-8")
        self.make_approval()
        result = self.run_plan()
        self.assertNotEqual(result.returncode, 0)
        self.assertFalse(self.calls.exists())
        self.assertIn("does not prove a local state path", result.stderr)

    def test_initialized_local_metadata_path_must_match_state_receipt(self):
        metadata = self.tf_data_dir / "terraform.tfstate"
        metadata.write_text(json.dumps({"backend": {"type": "local", "config": {"path": str(self.temp_path / "other.tfstate")}}}), encoding="utf-8")
        self.make_approval()
        result = self.run_plan()
        self.assertNotEqual(result.returncode, 0)
        self.assertFalse(self.calls.exists())
        self.assertIn("initialized local backend path differs", result.stderr)

    def test_conflicting_approved_tf_data_dir_refuses_before_sts(self):
        approval = json.loads(self.approval.read_text(encoding="utf-8"))
        approval["tf_data_dir"] = str(self.temp_path / "different-tfdata")
        self.approval.write_text(json.dumps(approval, separators=(",", ":")), encoding="utf-8")
        result = self.run_plan()
        self.assertNotEqual(result.returncode, 0)
        self.assertFalse(self.calls.exists())
        self.assertIn("Terraform data directory differs", result.stderr)

    def test_apply_approval_cli_rejects_manifest_for_different_account_before_execution(self):
        manifest = self.temp_path / "wrong-target-manifest.json"
        roles = ("query", "graph", "vector", "ranking", "synthesis", "verification", "worker")
        manifest_data = {"source_sha": "a" * 40, "roles": {}}
        for role in roles:
            manifest_data["roles"][role] = {
                "cluster_arn": f"arn:aws:ecs:us-east-2:999999999999:cluster/demo",
                "service_name": role,
                "task_definition_arn": f"arn:aws:ecs:us-east-2:999999999999:task-definition/demo-{role}:1",
                "repository_uri": f"999999999999.dkr.ecr.us-east-2.amazonaws.com/demo/{role}",
                "image_digest": "sha256:" + "d" * 64, "expected_running_count": 1,
            }
        manifest.write_text(json.dumps(manifest_data, separators=(",", ":")), encoding="utf-8")
        plan = self.temp_path / "saved.plan"
        receipt = self.temp_path / "saved.receipt"
        plan_json = self.temp_path / "saved.json"
        review = self.temp_path / "review.json"
        plan.write_bytes(b"mock-saved-plan")
        receipt.write_text("mock receipt", encoding="ascii")
        plan_json.write_text('{"resource_changes":[]}', encoding="utf-8")
        review.write_text("{}", encoding="utf-8")
        approval = json.loads(self.approval.read_text(encoding="utf-8"))
        approval.pop("plan_output_path")
        approval.update({
            "kind": "PHASE12_APPLY", "status": "HUMAN_APPROVED_EXACT_SAVED_PLAN_APPLY",
            "plan_sha256": digest(plan), "plan_receipt_sha256": digest(receipt),
            "plan_review_sha256": digest(review), "deployment_manifest_sha256": digest(manifest),
            "apply_evidence_path": str(self.temp_path / "evidence"), "max_stabilization_seconds": 1,
        })
        approval_path = self.temp_path / "apply-approval.json"
        approval_path.write_text(json.dumps(approval, separators=(",", ":")), encoding="utf-8")
        args = [sys.executable, str(SCRIPTS / "approval.py"), "--mode", "apply", "--preflight",
                "--approval", str(approval_path), "--approval-sha256", digest(approval_path),
                "--source-sha", "a" * 40, "--source-tree-sha", "b" * 40,
                "--region", "us-east-2", "--profile", "test-profile", "--tf-data-dir", str(self.tf_data_dir),
                "--tf-root", str(TF_ROOT), "--lock", str(TF_ROOT / ".terraform.lock.hcl"),
                "--tfvars", str(self.tfvars), "--backend", str(self.backend),
                "--terraform", str(self.bin / "terraform"), "--aws-cli", str(self.bin / "aws"),
                "--evidence-path", str(self.temp_path / "evidence"), "--plan", str(plan),
                "--plan-receipt", str(receipt), "--plan-json", str(plan_json),
                "--plan-review", str(review), "--manifest", str(manifest)]
        result = subprocess.run(args, capture_output=True, text=True, timeout=10, check=False)
        self.assertEqual(result.returncode, 2)
        self.assertIn("deployment manifest target differs", result.stderr)
        self.assertFalse(self.calls.exists(), "manifest target gate must not launch mocked AWS or Terraform")

    def test_independent_approval_hash_rejects_before_sts_and_terraform(self):
        result = self.run_plan("0" * 64)
        self.assertNotEqual(result.returncode, 0)
        self.assertFalse(self.calls.exists())
        self.assertIn("approval binding validation failed", result.stderr)

    def test_default_cli_refuses_without_approval_or_credentials(self):
        env = {"PATH": os.environ["PATH"]}
        result = subprocess.run(["bash", str(SCRIPTS / "plan.sh")], cwd=ROOT, env=env,
                                capture_output=True, text=True, timeout=10, check=False)
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("source-cleanliness", result.stderr)


if __name__ == "__main__":
    unittest.main()
