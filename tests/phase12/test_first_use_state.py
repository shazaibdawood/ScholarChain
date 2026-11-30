"""Focused adversarial tests for the Phase 12 validator and mocked plan adapter.

All state and tool files are synthetic. Tests call approval.check and inject
mock runner/source-reader seams into execute_plan; they never execute host
Terraform, AWS, Git, or a network client.
"""
from __future__ import annotations

import contextlib
import hashlib
import importlib.util
import io
import json
import os
from datetime import datetime, timedelta, timezone
from pathlib import Path
import tempfile
import types
import unittest
import sys
from unittest import mock


REPO_ROOT = Path(__file__).resolve().parents[2]
APPROVAL_SOURCE = Path(os.environ.get("PHASE12_APPROVAL_TEST_TARGET", REPO_ROOT / "scripts" / "phase12" / "approval.py"))
ADAPTER_SOURCE = Path(os.environ.get("PHASE12_PLAN_ADAPTER_TEST_TARGET", REPO_ROOT / "scripts" / "phase12" / "windows-plan.py"))
ACCOUNT = "123456789012"
REGION = "us-east-2"
PROFILE = "synthetic-phase12"
SOURCE = "a" * 40
TREE = "b" * 40
CAMPAIGN = "first-use-fixture-001"


def digest(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def write_json(path: Path, data: object) -> None:
    path.write_text(json.dumps(data, separators=(",", ":")), encoding="utf-8")


def config_digest(root: Path) -> str:
    h = hashlib.sha256()
    for path in sorted([*root.glob("*.tf"), *root.glob("*.tf.json")], key=lambda p: p.name):
        name, data = path.name.encode(), path.read_bytes()
        h.update(len(name).to_bytes(4, "big") + name + len(data).to_bytes(8, "big") + data)
    return h.hexdigest()


class FirstUseFixture(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        spec = importlib.util.spec_from_file_location("phase12_candidate_approval", APPROVAL_SOURCE)
        if spec is None or spec.loader is None:
            raise RuntimeError(f"cannot import candidate validator: {APPROVAL_SOURCE}")
        cls.validator = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(cls.validator)
        adapter_spec = importlib.util.spec_from_file_location("phase12_candidate_windows_plan", ADAPTER_SOURCE)
        if adapter_spec is None or adapter_spec.loader is None:
            raise RuntimeError(f"cannot import candidate plan adapter: {ADAPTER_SOURCE}")
        cls.adapter = importlib.util.module_from_spec(adapter_spec)
        adapter_spec.loader.exec_module(cls.adapter)

    def setUp(self):
        self.temp = tempfile.TemporaryDirectory(prefix="phase12-first-use-unit-")
        self.base = Path(self.temp.name)
        self.campaign_dir = self.base / CAMPAIGN
        self.campaign_dir.mkdir()
        self.state_dir = self.campaign_dir / "state"
        self.state_dir.mkdir()
        self.source_root = self.base / "checkout"
        self.tfroot = self.source_root / "infra" / "terraform" / "phase12-local-20261118"
        self.tfroot.mkdir(parents=True)
        (self.tfroot / "main.tf").write_text('terraform { required_version = "= 1.17.0" }\n', encoding="utf-8")
        (self.tfroot / ".terraform.lock.hcl").write_text('provider "hashicorp/aws" { version = "6.73.0" }\n', encoding="utf-8")
        self.datadir = self.base / "tfdata"
        self.datadir.mkdir()
        self.state = self.state_dir / "terraform.tfstate"
        self.tfvars = self.base / "reviewed.tfvars"
        self.tfvars.write_text('region = "us-east-2"\n', encoding="utf-8")
        self.terraform = self.base / "terraform.synthetic"
        self.aws = self.base / "aws.synthetic"
        self.terraform.write_bytes(b"synthetic terraform executable marker")
        self.aws.write_bytes(b"synthetic aws executable marker")
        self.metadata = self.datadir / "terraform.tfstate"
        self.backend = self.base / "backend.json"
        self.output = self.campaign_dir / "saved.plan"
        self.campaign = CAMPAIGN
        self.write_backend()
        self.approval = self.base / "approval.json"
        self.write_approval()

    def tearDown(self):
        self.temp.cleanup()

    def write_backend(self):
        write_json(self.backend, {
            "schema": "scholarchain.phase12.backend-state.v2",
            "backend_type": "local", "backend_key": str(self.state), "state_path": str(self.state),
            "tf_data_dir": str(self.datadir), "backend_metadata_sha256": "ABSENT",
            "workspace": "default", "account": ACCOUNT, "region": REGION,
            "state_lineage": None, "serial": None, "state_sha256": None,
            "backend_configuration_sha256": config_digest(self.tfroot),
            "observed_at": datetime.now(timezone.utc).isoformat(),
            "state_status": "ABSENT_FIRST_USE", "campaign_id": self.campaign,
        })

    def write_approval(self):
        write_json(self.approval, {
            "kind": "PHASE12_FIRST_USE_PLAN", "status": "HUMAN_APPROVED_ABSENT_STATE_PLAN_ONLY",
            "source_sha": SOURCE, "source_tree_sha": TREE,
            "expires_at": (datetime.now(timezone.utc) + timedelta(hours=1)).isoformat(),
            "account": ACCOUNT, "region": REGION,
            "principal_arn": f"arn:aws:iam::{ACCOUNT}:role/Phase12Synthetic",
            "aws_profile": PROFILE,
            "provider_lock_sha256": digest(self.tfroot / ".terraform.lock.hcl"),
            "tfvars_sha256": digest(self.tfvars), "backend_receipt_sha256": digest(self.backend),
            "configuration_sha256": config_digest(self.tfroot),
            "terraform_binary_sha256": digest(self.terraform), "aws_cli_binary_sha256": digest(self.aws),
            "tf_data_dir": str(self.datadir), "backend_metadata_sha256": "ABSENT",
            "max_runtime_seconds": 90, "max_gross_cost_usd": 1.0,
            "plan_output_path": str(self.output),
        })

    def args(self):
        return types.SimpleNamespace(
            mode="plan", approval=str(self.approval), identity=None, source_sha=SOURCE,
            source_tree_sha=TREE, region=REGION, profile=PROFILE, output_path=str(self.output),
            evidence_path=None, manifest=None, backend=str(self.backend), tf_data_dir=str(self.datadir),
            tf_root=str(self.tfroot), lock=str(self.tfroot / ".terraform.lock.hcl"),
            tfvars=str(self.tfvars), terraform=str(self.terraform), aws_cli=str(self.aws),
            plan=None, plan_receipt=None, plan_json=None, plan_review=None,
        )

    def assert_rejected(self, args=None):
        with self.assertRaises(self.validator.Invalid):
            self.validator.check(args or self.args())

    def test_valid_first_use_has_no_fabricated_state_lineage(self):
        result = self.validator.check(self.args())
        self.assertEqual(result[0], 90)
        receipt = json.loads(self.backend.read_text(encoding="utf-8"))
        self.assertEqual(receipt["state_status"], "ABSENT_FIRST_USE")
        self.assertIsNone(receipt["state_lineage"])
        self.assertIsNone(receipt["serial"])
        self.assertIsNone(receipt["state_sha256"])
        self.assertFalse(self.state.exists())

    def test_approval_target_and_expiry_mismatches_fail_closed(self):
        changes = (
            ("expired", lambda a: a.update(expires_at="2000-01-01T00:00:00Z")),
            ("account", lambda a: a.update(account="999999999999")),
            ("region", lambda a: a.update(region="us-west-1")),
            ("source", lambda a: a.update(source_sha="c" * 40)),
            ("tree", lambda a: a.update(source_tree_sha="d" * 40)),
            ("output", lambda a: a.update(plan_output_path=str(self.base / "other.plan"))),
            ("tf_data_dir", lambda a: a.update(tf_data_dir=str(self.base / "other-tfdata"))),
            ("backend metadata", lambda a: a.update(backend_metadata_sha256="0" * 64)),
            ("runtime ceiling", lambda a: a.update(max_runtime_seconds=601)),
            ("cost ceiling", lambda a: a.update(max_gross_cost_usd=25.01)),
        )
        for label, mutate in changes:
            with self.subTest(mutation=label):
                self.write_backend()
                self.write_approval()
                approval = json.loads(self.approval.read_text(encoding="utf-8"))
                mutate(approval)
                write_json(self.approval, approval)
                self.assert_rejected()

    def test_present_state_and_metadata_artifacts_are_not_first_use(self):
        artifacts = (
            self.state,
            Path(str(self.state) + ".backup"),
            Path(str(self.state) + ".lock.info"),
            Path(str(self.state) + ".tflock"),
            self.state.parent / f".{self.state.name}.lock.info",
            self.metadata,
            self.datadir / "terraform.tfstate.backup",
            self.datadir / "terraform.tfstate.lock.info",
            self.tfroot / ".terraform" / "terraform.tfstate",
            self.tfroot / "terraform.tfstate.backup",
            self.tfroot / ".terraform.tfstate.lock.info",
            self.tfroot / ".terraform" / "environment",
            self.datadir / "environment",  # workspace selection metadata
            self.tfroot / ".terraform" / "workspace",
            self.datadir / "workspaces",
            self.tfroot / "terraform.tfstate.d",
        )
        directories = {self.datadir / "workspaces", self.tfroot / "terraform.tfstate.d"}
        for artifact in artifacts:
            with self.subTest(artifact=artifact.name):
                artifact.parent.mkdir(parents=True, exist_ok=True)
                if artifact in directories:
                    artifact.mkdir()
                else:
                    artifact.write_text("synthetic unexpected state artifact", encoding="utf-8")
                self.assert_rejected()
                artifact.rmdir() if artifact in directories else artifact.unlink()

    def test_symlinked_state_or_tfdata_paths_are_rejected(self):
        link = self.state_dir / "linked-state.tfstate"
        try:
            link.symlink_to(self.state)
        except (OSError, NotImplementedError) as exc:
            self.skipTest(f"host cannot create a harmless synthetic symlink: {exc}")
        backend = json.loads(self.backend.read_text(encoding="utf-8"))
        backend["state_path"] = str(link)
        backend["backend_key"] = str(link)
        write_json(self.backend, backend)
        approval = json.loads(self.approval.read_text(encoding="utf-8"))
        approval["backend_receipt_sha256"] = digest(self.backend)
        write_json(self.approval, approval)
        self.assert_rejected()

    def test_mocked_junction_ancestor_is_rejected(self):
        original = getattr(Path, "is_junction", None)
        if original is None:
            self.skipTest("Path.is_junction is unavailable on this Python runtime")
        def junction(path):
            return path == self.campaign_dir or original(path)
        with mock.patch.object(Path, "is_junction", junction):
            self.assert_rejected()

    def test_adapter_snapshot_rejects_state_created_after_first_use_snapshot(self):
        helpers = {"lock": self.tfroot / ".terraform.lock.hcl"}
        before = self.adapter._input_snapshot(
            self.base, self.tfroot, helpers, self.tfvars, self.backend, self.approval,
            self.terraform, self.aws, self.datadir,
        )
        self.assertEqual(before["state"], "ABSENT")
        self.state.write_text('{"version":4,"lineage":"unexpected","serial":0}\n', encoding="utf-8")
        with self.assertRaises(self.adapter.Refused):
            self.adapter._input_snapshot(
                self.base, self.tfroot, helpers, self.tfvars, self.backend, self.approval,
                self.terraform, self.aws, self.datadir,
            )

    def _run_mocked_adapter(self, create_state_during_plan):
        helpers_root = self.source_root / "scripts" / "phase12"
        helpers_root.mkdir(parents=True)
        approval_helper = helpers_root / "approval.py"
        approval_helper.write_bytes(APPROVAL_SOURCE.read_bytes())
        synthetic = {}
        for name in ("python", "terraform", "aws"):
            path = self.base / f"{name}.mock-binary"
            path.write_bytes((name + " synthetic executable").encode("ascii"))
            synthetic[name] = (str(path), digest(path))
        calls = []

        def source_reader(root, expected_source, expected_tree):
            self.assertEqual(root, self.source_root)
            self.assertEqual((expected_source, expected_tree), (SOURCE, TREE))
            return SOURCE, TREE, {"approval.py": approval_helper, "lock": self.tfroot / ".terraform.lock.hcl"}

        def runner(argv, env, stdout, stderr, timeout, deadline, cap):
            calls.append(list(argv))
            stdout.parent.mkdir(parents=True, exist_ok=True)
            stderr.parent.mkdir(parents=True, exist_ok=True)
            if argv[1:2] == ["sts"]:
                stdout.write_text(json.dumps({"Account": ACCOUNT, "Arn": f"arn:aws:iam::{ACCOUNT}:role/Phase12Synthetic"}), encoding="utf-8")
                stderr.write_bytes(b"")
                return 0, {"capturedOutputBytes": stdout.stat().st_size}
            if "--preflight" in argv or "--identity" in argv:
                stdout.write_text("90\n", encoding="ascii")
                stderr.write_bytes(b"")
                return 0, {"capturedOutputBytes": 3}
            if "plan" in argv:
                plan_path = Path(next(item[5:] for item in argv if item.startswith("-out=")))
                plan_path.write_bytes(b"SYNTHETIC-SAVED-PLAN")
                if create_state_during_plan:
                    self.state.write_text('{"version":4,"lineage":"unexpected","serial":0}\n', encoding="utf-8")
                stdout.write_bytes(b"")
                stderr.write_bytes(b"")
                return 2, {"capturedOutputBytes": 0}
            if "show" in argv:
                stdout.write_text('{"resource_changes":[]}\n', encoding="utf-8")
                stderr.write_bytes(b"")
                return 0, {"capturedOutputBytes": stdout.stat().st_size}
            raise AssertionError(f"unexpected mocked child argv: {argv}")

        args = types.SimpleNamespace(
            source_root=str(self.source_root), approval=str(self.approval),
            approval_sha256=digest(self.approval), profile=PROFILE, region=REGION,
            tf_data_dir=str(self.datadir), tfvars=str(self.tfvars), backend=str(self.backend),
            output=str(self.output), receipt=None,
        )
        with mock.patch.dict(self.adapter.BINARIES, synthetic):
            result = self.adapter.execute_plan(args, runner=runner, source_reader=source_reader)
        return result, calls

    def test_mocked_adapter_rejects_state_created_during_plan(self):
        with self.assertRaises(self.adapter.Refused):
            self._run_mocked_adapter(create_state_during_plan=True)
        self.assertTrue(self.state.exists())
        self.assertTrue(self.output.exists())

    def test_mocked_adapter_creates_plan_with_state_still_absent(self):
        result, calls = self._run_mocked_adapter(create_state_during_plan=False)
        self.assertEqual(result["status"], "PLAN_ARTIFACT_CREATED")
        self.assertFalse(self.state.exists())
        self.assertEqual(sum(1 for argv in calls if len(argv) > 2 and argv[1].startswith("-chdir=") and argv[2] == "plan"), 1)
        self.assertEqual(sum(1 for argv in calls if len(argv) > 2 and argv[1].startswith("-chdir=") and argv[2] == "show"), 1)
        self.assertEqual(sum(1 for argv in calls if argv[1:2] == ["sts"]), 1)

    def test_campaign_backend_and_absence_status_are_bound(self):
        for key, value in (("campaign_id", "other-campaign"), ("state_status", "PRESENT"),
                           ("backend_type", "remote"), ("workspace", "other")):
            with self.subTest(field=key):
                self.write_backend()
                self.write_approval()
                backend = json.loads(self.backend.read_text(encoding="utf-8"))
                backend[key] = value
                write_json(self.backend, backend)
                # Approval digest remains deliberately stale for a receipt mutation.
                self.assert_rejected()

    def test_configuration_and_provider_lock_changes_are_rejected(self):
        self.write_approval()
        config = self.tfroot / "main.tf"
        original_config = config.read_text(encoding="utf-8")
        config.write_text(original_config + "# changed after approval\n", encoding="utf-8")
        self.assert_rejected()
        config.write_text(original_config, encoding="utf-8")
        lock = self.tfroot / ".terraform.lock.hcl"
        original_lock = lock.read_text(encoding="utf-8")
        lock.write_text(original_lock + "# changed after approval\n", encoding="utf-8")
        self.assert_rejected()

    def test_custom_state_name_hidden_lock_sidecar_is_rejected(self):
        backend = json.loads(self.backend.read_text(encoding="utf-8"))
        custom_state = self.state.parent / "custom-state.tfstate"
        backend["state_path"] = str(custom_state)
        backend["backend_key"] = str(custom_state)
        write_json(self.backend, backend)
        approval = json.loads(self.approval.read_text(encoding="utf-8"))
        approval["backend_receipt_sha256"] = digest(self.backend)
        write_json(self.approval, approval)
        sidecar = self.state.parent / ".custom-state.tfstate.lock.info"
        sidecar.write_text("stale synthetic lock", encoding="utf-8")
        self.assert_rejected()

    def test_duplicate_approval_keys_are_rejected(self):
        self.approval.write_text('{"kind":"PHASE12_FIRST_USE_PLAN","kind":"PHASE12_PLAN"}', encoding="utf-8")
        with self.assertRaises(self.validator.Invalid):
            self.validator.obj(self.approval)

    def test_cli_requires_independent_approval_hash(self):
        argv = [
            "approval.py", "--mode", "plan", "--preflight", "--approval", str(self.approval),
            "--source-sha", SOURCE, "--source-tree-sha", TREE, "--region", REGION,
            "--profile", PROFILE, "--tf-data-dir", str(self.datadir), "--tf-root", str(self.tfroot),
            "--lock", str(self.tfroot / ".terraform.lock.hcl"), "--tfvars", str(self.tfvars),
            "--backend", str(self.backend), "--terraform", str(self.terraform),
            "--aws-cli", str(self.aws), "--output-path", str(self.output),
        ]
        stderr = io.StringIO()
        with mock.patch.object(sys, "argv", argv), contextlib.redirect_stderr(stderr):
            with self.assertRaises(SystemExit) as raised:
                self.validator.main()
        self.assertEqual(raised.exception.code, 2)
        self.assertIn("--approval-sha256", stderr.getvalue())

    def test_existing_v1_state_receipt_acceptance_and_fingerprint_guard_remain(self):
        self.state.write_text('{"version":4,"lineage":"fixture-existing","serial":7}\n', encoding="utf-8")
        metadata = {
            "backend": {"type": "local", "config": {"path": str(self.state)}},
        }
        write_json(self.metadata, metadata)
        backend = {
            "schema": "scholarchain.phase12.backend-state.v1", "backend_type": "local",
            "backend_key": str(self.state), "state_path": str(self.state), "tf_data_dir": str(self.datadir),
            "backend_metadata_sha256": digest(self.metadata), "workspace": "default",
            "account": ACCOUNT, "region": REGION, "state_lineage": "fixture-existing",
            "serial": 7, "state_sha256": digest(self.state),
            "backend_configuration_sha256": config_digest(self.tfroot),
            "observed_at": datetime.now(timezone.utc).isoformat(),
        }
        write_json(self.backend, backend)
        approval = json.loads(self.approval.read_text(encoding="utf-8"))
        approval.update({
            "kind": "PHASE12_PLAN", "status": "HUMAN_APPROVED_PLAN_ONLY",
            "backend_receipt_sha256": digest(self.backend),
            "backend_metadata_sha256": digest(self.metadata),
        })
        write_json(self.approval, approval)
        self.assertEqual(self.validator.check(self.args())[0], 90)
        self.state.write_text('{"version":4,"lineage":"fixture-existing","serial":8}\n', encoding="utf-8")
        with self.assertRaises(self.validator.Invalid):
            self.validator.check(self.args())

    def test_first_use_approval_cannot_authorize_apply(self):
        args = self.args()
        args.mode = "apply"
        args.output_path = None
        args.evidence_path = str(self.base / "apply-evidence")
        self.assert_rejected(args)


if __name__ == "__main__":
    unittest.main(verbosity=2)
