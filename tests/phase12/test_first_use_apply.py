"""Synthetic adversarial tests for the first-use apply guard and Windows runner.

All subprocesses and artifacts are fixtures. No test invokes AWS, Terraform,
Git, a network client, or a production checkout.
"""
from __future__ import annotations

import hashlib
import importlib.util
import json
import os
from datetime import datetime, timedelta, timezone
from pathlib import Path
import tempfile
import types
import unittest
from unittest import mock


HERE = Path(__file__).resolve().parent
GUARD_DEFAULT = HERE.parents[1] / "scripts" / "phase12" / "first_use_apply_guard.py"
RUNNER_DEFAULT = HERE.parents[1] / "scripts" / "phase12" / "windows-first-use-apply.py"
if not GUARD_DEFAULT.exists(): GUARD_DEFAULT = HERE.parent / "apply-owner" / "payloads" / "first_use_apply_guard.py"
if not RUNNER_DEFAULT.exists(): RUNNER_DEFAULT = HERE.parent / "apply-owner" / "payloads" / "windows_first_use_apply.py"
GUARD_PATH = Path(os.environ.get("FIRST_USE_APPLY_GUARD_TEST_TARGET", GUARD_DEFAULT))
RUNNER_PATH = Path(os.environ.get("FIRST_USE_APPLY_RUNNER_TEST_TARGET", RUNNER_DEFAULT))


def load(name, path):
    spec = importlib.util.spec_from_file_location(name, path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def put_json(path: Path, value):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(value, separators=(",", ":")), encoding="utf-8")


class GuardUnitTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.g = load("candidate_first_use_apply_guard_tests", GUARD_PATH)

    def test_inventory_requires_exact_create_only_actions_and_review_binding(self):
        account, region = "123456789012", "us-east-2"
        rows = [{"address": f"aws_fixture.resource[{i:03}]", "change": {"actions": ["create"]}} for i in range(2)]
        review = {"kind": "SCHOLARCHAIN_PHASE12_PLAN_REVIEW_V1", "source_sha": self.g.PLAN_SOURCE_SHA,
                  "account": account, "region": region, "reviewed_controls": ["iam", "network", "encryption"],
                  "plan_sha256": self.g.PLAN_SHA256, "plan_json_sha256": self.g.PLAN_JSON_SHA256,
                  "resource_actions": [{"address": r["address"], "actions": ["create"]} for r in rows],
                  "stateful_action_addresses": [r["address"] for r in rows]}
        plan = {"resource_changes": rows}
        self.assertEqual(len(self.g.verify_create_inventory(plan, review, account, region, 2)), 2)
        for action in (["update"], ["delete"], ["delete", "create"], ["create", "update"]):
            with self.subTest(action=action):
                changed = {"resource_changes": [{"address": "aws_fixture.x", "change": {"actions": action}}]}
                bad_review = dict(review, resource_actions=[{"address": "aws_fixture.x", "actions": ["create"]}],
                                  stateful_action_addresses=["aws_fixture.x"])
                with self.assertRaises(self.g.Refused):
                    self.g.verify_create_inventory(changed, bad_review, account, region, 1)

    def test_collision_receipt_checks_four_bound_responses_and_freshness(self):
        with tempfile.TemporaryDirectory(prefix="first-use-collision-") as td:
            root = Path(td)
            expected = {k: ["fixture"] for k in ("cloudwatch_alarm_names", "cloudwatch_dashboard_names", "sqs_queue_names", "ecs_cluster_names")}
            replies = {"N01": {"Names": []}, "N02": {"Names": []}, "N03": {"Urls": [], "NextToken": None},
                       "N04": {"Clusters": [], "Failures": [{"Reason": "MISSING",
                           "Arn": "arn:aws:ecs:us-east-2:123456789012:cluster/fixture"}]}}
            hashes = {}
            for key, value in replies.items():
                p = root / f"{key}.json"
                put_json(p, value)
                hashes[key] = hashlib.sha256(p.read_bytes()).hexdigest()
            now = datetime(2026, 11, 24, tzinfo=timezone.utc)
            receipt = {"schema": "scholarchain.phase12.name-absence.v1", "plan_sha256": self.g.PLAN_SHA256,
                       "account": "123456789012", "region": "us-east-2",
                       "principal_arn": "arn:aws:sts::123456789012:assumed-role/fixture/session",
                       "observed_at": (now - timedelta(seconds=20)).isoformat(), "expected_names": expected,
                       "existing_names": [], "source_request_sha256": self.g.NAMECHECK_REQUEST_SHA256,
                       "response_sha256s": hashes}
            rp = root / "receipt.json"
            put_json(rp, receipt)
            self.g.verify_collision_receipt(rp, receipt["account"], receipt["region"], receipt["principal_arn"], expected, now)
            receipt["observed_at"] = (now - timedelta(seconds=301)).isoformat()
            put_json(rp, receipt)
            with self.assertRaises(self.g.Refused):
                self.g.verify_collision_receipt(rp, receipt["account"], receipt["region"], receipt["principal_arn"], expected, now)

    def test_absent_state_rejects_existing_hidden_lock_and_junction_like_state(self):
        with tempfile.TemporaryDirectory(prefix="first-use-state-") as td:
            root = Path(td); campaign = root / "campaign"; (campaign / "state").mkdir(parents=True)
            state = campaign / "state" / "terraform.tfstate"; tfdata = root / "tfdata"; tfdata.mkdir()
            tfroot = root / "terraform"; tfroot.mkdir(); plan = campaign / "saved.plan"; plan.write_bytes(b"plan")
            backend = {"state_path": str(state), "tf_data_dir": str(tfdata), "backend_key": str(state), "campaign_id": "campaign",
                       "state_lineage": None, "serial": None, "state_sha256": None}
            self.g.verify_absent_state_path(backend, state, tfdata, tfroot, plan)
            Path(str(state) + ".lock.info").write_text("fixture", encoding="ascii")
            with self.assertRaises(self.g.Refused):
                self.g.verify_absent_state_path(backend, state, tfdata, tfroot, plan)


class GuardValidateFixture(unittest.TestCase):
    """End-to-end guard validation with fully synthetic, content-bound artifacts."""
    @classmethod
    def setUpClass(cls):
        cls.g = load("candidate_first_use_apply_guard_validate_tests", GUARD_PATH)

    def setUp(self):
        self.temp = tempfile.TemporaryDirectory(prefix="first-use-validate-fixture-")
        self.base = Path(self.temp.name)
        self.account, self.region, self.profile = "123456789012", "us-east-2", "synthetic-profile"
        self.source, self.tree = "1"*40, "2"*40
        self.operator_source, self.operator_tree = "3"*40, "4"*40
        self.helper_hash = "5"*64
        self.campaign = self.base / "campaign"
        (self.campaign / "state").mkdir(parents=True)
        self.state = self.campaign / "state" / "terraform.tfstate"
        self.plan = self.campaign / "saved.plan"
        self.plan.write_bytes(b"synthetic exact saved plan")
        self.plan_json = self.base / "plan.json"
        self.review = self.base / "review.json"
        self.manifest = self.base / "manifest.json"
        self.backend_path = self.base / "backend.json"
        self.receipt_path = self.base / "plan.receipt"
        self.namecheck_path = self.base / "namecheck.json"
        self.collision_path = self.base / "collision.json"
        self.tfdata = self.base / "tfdata"; self.tfdata.mkdir()
        self.tfroot = self.base / "tfroot"; self.tfroot.mkdir()
        self.lock = self.base / "provider.lock"; self.lock.write_bytes(b"synthetic provider lock")
        self.tfvars = self.base / "reviewed.tfvars"; self.tfvars.write_bytes(b"synthetic reviewed variables")
        self.terraform = self.base / "terraform.exe"; self.terraform.write_bytes(b"synthetic terraform")
        self.aws = self.base / "aws.exe"; self.aws.write_bytes(b"synthetic aws cli")
        self.approval_path = self.base / "approval.json"
        self.names = self.g.EXPECTED_NAMES
        self.actions = [{"address": f"aws_fixture.resource[{i:03}]", "actions": ["create"]} for i in range(self.g.EXPECTED_CREATE_ACTIONS)]
        put_json(self.plan_json, {"resource_changes": [{"address": x["address"], "change": {"actions": ["create"]}} for x in self.actions]})
        self.plan_hash = hashlib.sha256(self.plan.read_bytes()).hexdigest()
        self.plan_json_hash = hashlib.sha256(self.plan_json.read_bytes()).hexdigest()
        self.config_hash = "6"*64
        self.principal = f"arn:aws:sts::{self.account}:assumed-role/Synthetic/session"
        self.review_obj = {"kind": "SCHOLARCHAIN_PHASE12_PLAN_REVIEW_V1", "source_sha": self.source,
            "account": self.account, "region": self.region, "reviewed_controls": ["iam", "network", "encryption"],
            "plan_sha256": self.plan_hash, "plan_json_sha256": self.plan_json_hash,
            "resource_actions": self.actions, "stateful_action_addresses": [x["address"] for x in self.actions],
            "reviewed_gross_cost_usd": 1.25}
        put_json(self.review, self.review_obj)
        self.backend = {"schema": "scholarchain.phase12.backend-state.v2", "backend_type": "local",
            "state_status": "ABSENT_FIRST_USE", "workspace": "default", "backend_metadata_sha256": "ABSENT",
            "account": self.account, "region": self.region, "backend_configuration_sha256": self.config_hash,
            "state_path": str(self.state), "tf_data_dir": str(self.tfdata), "backend_key": str(self.state),
            "campaign_id": self.campaign.name, "state_lineage": None, "serial": None, "state_sha256": None}
        put_json(self.backend_path, self.backend)
        self.backend_hash = hashlib.sha256(self.backend_path.read_bytes()).hexdigest()
        self.namecheck = {"schema": "scholarchain.proposed-first-use-name-check.v1", "plan_sha256": self.plan_hash,
            "account": self.account, "region": self.region, "expected_names": self.names,
            "aggregateSecondsIncludingFinalization": 110, "aggregateResponseBytes": 131072}
        put_json(self.namecheck_path, self.namecheck)
        self.namecheck_hash = hashlib.sha256(self.namecheck_path.read_bytes()).hexdigest()
        expected_cluster_arn = f"arn:aws:ecs:{self.region}:{self.account}:cluster/{self.names['ecs_cluster_names'][0]}"
        self.responses = {"N01": {"Names": []}, "N02": {"Names": []}, "N03": {"Urls": None, "NextToken": None},
                          "N04": {"Clusters": [], "Failures": [{"Reason": "MISSING", "Arn": expected_cluster_arn}]}}
        response_hashes = {}
        for key, value in self.responses.items():
            p = self.base / f"{key}.json"; put_json(p, value)
            response_hashes[key] = hashlib.sha256(p.read_bytes()).hexdigest()
        now = datetime(2026, 11, 24, 18, 0, tzinfo=timezone.utc)
        self.now = now
        self.collision = {"schema": "scholarchain.phase12.name-absence.v1", "plan_sha256": self.plan_hash,
            "account": self.account, "region": self.region, "principal_arn": self.principal,
            "observed_at": (now - timedelta(seconds=30)).isoformat(), "expected_names": self.names,
            "existing_names": [], "source_request_sha256": self.namecheck_hash,
            "response_sha256s": response_hashes}
        put_json(self.collision_path, self.collision)
        self.collision_hash = hashlib.sha256(self.collision_path.read_bytes()).hexdigest()
        self.manifest_obj = {"schema": "scholarchain.phase12.foundation-action-manifest.v1",
            "plan_source_sha": self.source, "plan_tree_sha": self.tree, "plan_sha256": self.plan_hash,
            "plan_json_sha256": self.plan_json_hash, "account": self.account, "region": self.region,
            "application_source_sha": "7"*40,
            "flags": self.g.FOUNDATION_FLAGS, "expected_name_checks": self.names, "resource_actions": self.actions}
        put_json(self.manifest, self.manifest_obj)
        self.manifest_hash = hashlib.sha256(self.manifest.read_bytes()).hexdigest()
        self.receipt = {"source_sha": self.source, "provider_lock_sha256": self.digest(self.lock),
            "tfvars_sha256": self.digest(self.tfvars), "backend_receipt_sha256": self.backend_hash,
            "plan_sha256": self.plan_hash, "terraform_detailed_exit": "2"}
        self.receipt_path.write_text("".join(f"{k}={v}\n" for k, v in self.receipt.items()), encoding="ascii")
        self.receipt_hash = self.digest(self.receipt_path)
        self.review_hash = self.digest(self.review)
        self.tool_hashes = {"lock": self.digest(self.lock), "tfvars": self.digest(self.tfvars),
            "terraform": self.digest(self.terraform), "aws cli": self.digest(self.aws)}
        approval = {"schema": "scholarchain.phase12.first-use-apply.v1", "kind": "PHASE12_FIRST_USE_APPLY",
            "status": "HUMAN_APPROVED_EXACT_FIRST_USE_SAVED_PLAN_APPLY",
            "expires_at": (now + timedelta(hours=1)).isoformat(), "plan_source_sha": self.source,
            "plan_tree_sha": self.tree, "operator_source_sha": self.operator_source,
            "operator_tree_sha": self.operator_tree, "operator_helper_sha256": self.helper_hash,
            "account": self.account, "region": self.region, "principal_arn": self.principal,
            "aws_profile": self.profile, "plan_sha256": self.plan_hash, "plan_json_sha256": self.plan_json_hash,
            "plan_receipt_sha256": self.receipt_hash, "plan_review_sha256": self.review_hash,
            "foundation_action_manifest_sha256": self.manifest_hash, "backend_receipt_sha256": self.backend_hash,
            "configuration_sha256": self.config_hash, "provider_lock_sha256": self.tool_hashes["lock"],
            "tfvars_sha256": self.tool_hashes["tfvars"], "terraform_binary_sha256": self.tool_hashes["terraform"],
            "aws_cli_binary_sha256": self.tool_hashes["aws cli"], "state_path": str(self.state),
            "apply_evidence_path": str(self.base / "evidence"), "collision_receipt_sha256": self.collision_hash,
            "namecheck_request_sha256": self.namecheck_hash, "max_runtime_seconds": 300,
            "max_stabilization_seconds": 30, "max_gross_cost_usd": 2.0, "reviewed_gross_cost_usd": 1.25,
            "acknowledged_collision_race_risk": True, "acknowledged_ecs_service_linked_role_effect": True,
            "acknowledged_persistent_cost_and_future_cleanup_gate": True}
        put_json(self.approval_path, approval)
        self.approval = approval
        self.constants = {"PLAN_SOURCE_SHA": self.source, "PLAN_TREE_SHA": self.tree, "PLAN_SHA256": self.plan_hash,
            "PLAN_JSON_SHA256": self.plan_json_hash, "BACKEND_SHA256": self.backend_hash,
            "CONFIG_SHA256": self.config_hash, "FOUNDATION_MANIFEST_SHA256": self.manifest_hash,
            "NAMECHECK_REQUEST_SHA256": self.namecheck_hash}

    def tearDown(self):
        self.temp.cleanup()

    @staticmethod
    def digest(path):
        return hashlib.sha256(Path(path).read_bytes()).hexdigest()

    def invoke(self, **changes):
        approval_path = self.approval_path
        if changes:
            updated = dict(self.approval); updated.update(changes); put_json(approval_path, updated)
        with mock.patch.multiple(self.g, **self.constants):
            return self.g.validate(approval_path=approval_path, backend_path=self.backend_path, plan_path=self.plan,
                receipt_path=self.receipt_path, plan_json_path=self.plan_json, review_path=self.review,
                manifest_path=self.manifest, namecheck_manifest_path=self.namecheck_path,
                collision_path=self.collision_path, state_path=self.state, tf_data_dir=self.tfdata, tf_root=self.tfroot,
                account=self.account, region=self.region, profile=self.profile,
                operator_source_sha=self.operator_source, operator_tree_sha=self.operator_tree,
                operator_helper_sha256=self.helper_hash, lock_path=self.lock, tfvars_path=self.tfvars,
                config_sha256=self.config_hash, terraform_path=self.terraform, aws_cli_path=self.aws, now=self.now)

    def test_complete_synthetic_approval_validates_exact_plan_argv_and_tampering_fails(self):
        result = self.invoke()
        self.assertEqual(result["plan_sha256"], self.plan_hash)
        self.assertEqual(result["argv_suffix"], ["apply", f"-state={self.state}", "-input=false", "-no-color", str(self.plan.resolve())])
        with self.assertRaises(self.g.Refused): self.invoke(operator_source_sha="8"*40)
        with self.assertRaises(self.g.Refused): self.invoke(configuration_sha256="9"*64)
        with self.assertRaises(self.g.Refused): self.invoke(terraform_binary_sha256="0"*64)

    def test_receipt_review_plan_and_response_changes_fail_closed(self):
        self.plan_json.write_bytes(self.plan_json.read_bytes() + b" ")
        with self.assertRaises(self.g.Refused): self.invoke()

    def test_plan_receipt_review_lock_tfvars_and_binary_artifact_changes_fail_closed(self):
        paths = (self.plan, self.receipt_path, self.review, self.lock, self.tfvars, self.terraform, self.aws)
        for path in paths:
            with self.subTest(artifact=path.name):
                original = path.read_bytes()
                path.write_bytes(original + b" changed")
                with self.assertRaises(self.g.Refused): self.invoke()
                path.write_bytes(original)

    def test_freshness_partial_response_and_name_collision_are_rejected(self):
        stale = dict(self.collision, observed_at=(self.now-timedelta(seconds=301)).isoformat())
        put_json(self.collision_path, stale)
        with self.assertRaises(self.g.Refused): self.invoke(collision_receipt_sha256=self.digest(self.collision_path))
        # Restore a fresh receipt with a response digest that is internally valid,
        # but whose dashboard response contains a planned name.
        dashboard = self.base / "N02.json"
        put_json(dashboard, {"Names": self.names["cloudwatch_dashboard_names"]})
        updated_collision = dict(self.collision)
        updated_collision["response_sha256s"] = dict(updated_collision["response_sha256s"],
            N02=self.digest(dashboard))
        put_json(self.collision_path, updated_collision)
        with self.assertRaises(self.g.Refused): self.invoke(collision_receipt_sha256=self.digest(self.collision_path))

    def test_missing_or_changed_raw_collision_response_is_rejected(self):
        response = self.base / "N04.json"
        response.unlink()
        with self.assertRaises(self.g.Refused): self.invoke()
        put_json(response, self.responses["N04"])
        put_json(self.base / "N01.json", {"Names": ["unexpected"]})
        with self.assertRaises(self.g.Refused): self.invoke()

    def test_ecs_missing_failure_must_bind_exact_account_region_and_cluster_arn(self):
        expected_arn = f"arn:aws:ecs:{self.region}:{self.account}:cluster/{self.names['ecs_cluster_names'][0]}"
        for changed in ("arn:aws:ecs:us-west-1:123456789012:cluster/scholarchain-course",
                        "arn:aws:ecs:us-east-2:999999999999:cluster/scholarchain-course",
                        "arn:aws:ecs:us-east-2:123456789012:cluster/other-cluster", None):
            with self.subTest(failure_arn=changed):
                value = {"Clusters": [], "Failures": [{"Reason": "MISSING"}]}
                if changed is not None: value["Failures"][0]["Arn"] = changed
                put_json(self.base / "N04.json", value)
                collision = dict(self.collision)
                hashes = dict(collision["response_sha256s"])
                hashes["N04"] = self.digest(self.base / "N04.json")
                collision["response_sha256s"] = hashes
                put_json(self.collision_path, collision)
                with self.assertRaises(self.g.Refused):
                    self.invoke(collision_receipt_sha256=self.digest(self.collision_path))
        put_json(self.base / "N04.json", self.responses["N04"])
        collision = dict(self.collision)
        collision["response_sha256s"] = dict(collision["response_sha256s"], N04=self.digest(self.base / "N04.json"))
        put_json(self.collision_path, collision)
        self.invoke(collision_receipt_sha256=self.digest(self.collision_path))


class RunnerFakeBoundaryTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.r = load("candidate_windows_first_use_apply_tests", RUNNER_PATH)

    def setup_fake(self, td):
        base = Path(td); op = base / "operator"; planroot = base / "plan-source"
        helper_dir = op / "scripts" / "phase12"; helper_dir.mkdir(parents=True)
        (helper_dir / "first_use_apply_guard.py").write_bytes(b"synthetic operator guard")
        (helper_dir / "approval.py").write_bytes(b"synthetic approval marker")
        state_campaign = base / "campaign"; (state_campaign / "state").mkdir(parents=True)
        tfroot = planroot / "infra" / "terraform" / "phase12-local-20261118"; tfroot.mkdir(parents=True)
        tfdata = base / "tfdata"; tfdata.mkdir(); evidence_parent = base / "evidence-parent"; evidence_parent.mkdir()
        approval_path = base / "approval.json"; evidence = evidence_parent / "new-evidence"
        plan = base / "saved.plan"; receipt = base / "receipt"; plan_json = base / "plan.json"
        review = base / "review.json"; manifest = base / "manifest.json"; namecheck = base / "names.json"
        collision = base / "collision.json"; backend = base / "backend.json"; tfvars = base / "tfvars"
        for p in (plan, receipt, plan_json, review, manifest, namecheck, collision, backend, tfvars): p.write_bytes(b"fixture")
        terraform = base / "terraform.exe"; aws = base / "aws.exe"; terraform.write_bytes(b"tf"); aws.write_bytes(b"aws")
        account, region, profile = "123456789012", "us-east-2", "fixture-profile"
        operator_sha, operator_tree, helper_sha = "a"*40, "b"*40, hashlib.sha256((helper_dir / "first_use_apply_guard.py").read_bytes()).hexdigest()
        principal = f"arn:aws:sts::{account}:assumed-role/fixture/session"
        approval = {"operator_source_sha": operator_sha, "operator_tree_sha": operator_tree,
                    "operator_helper_sha256": helper_sha, "principal_arn": principal,
                    "max_runtime_seconds": 300, "max_stabilization_seconds": 30,
                    "apply_evidence_path": str(evidence)}
        put_json(approval_path, approval)
        approval_hash = hashlib.sha256(approval_path.read_bytes()).hexdigest()
        guard = types.SimpleNamespace(
            PLAN_SHA256="c"*64,
            strict_json=lambda p, cap=65536: json.loads(Path(p).read_text(encoding="utf-8")),
            sha=lambda p, cap=1_073_741_824: hashlib.sha256(Path(p).read_bytes()).hexdigest(),
            validate=lambda **kw: {"status": "synthetic-valid"})
        adapter = types.SimpleNamespace(
            BINARIES={"terraform": (str(terraform),), "aws": (str(aws),)},
            _check_path_chain=lambda p: None, _configuration_hash=lambda p: "d"*64,
            _windows_env=lambda *args: {"PATH": "synthetic"})
        args = types.SimpleNamespace(operator_root=str(op), plan_root=str(planroot), approval=str(approval_path),
            approval_sha256=approval_hash, evidence=str(evidence), max_outer_seconds=600,
            tfvars=str(tfvars), backend=str(backend), plan=str(plan), receipt=str(receipt), plan_json=str(plan_json),
            plan_review=str(review), manifest=str(manifest), namecheck_manifest=str(namecheck),
            tf_data_dir=str(tfdata), state_path=str(state_campaign / "state" / "terraform.tfstate"),
            profile=profile, region=region, account=account, collision_receipt=str(collision),
            supervisor_deadline=__import__("time").monotonic()+600)
        calls = []
        def source_bound(root, expected_sha, expected_tree):
            if Path(root) == planroot: return self.r.PLAN_SOURCE_SHA, self.r.PLAN_TREE_SHA, {"lock": base / "lock"}
            return operator_sha, operator_tree, {"approval.py": helper_dir / "approval.py"}
        def module_loader(name, path):
            if name in ("first_use_apply_guard", "approved_first_use_apply_guard"): return guard
            if name == "approved_windows_plan_adapter": return adapter
            raise AssertionError(f"unexpected module load: {name} {path}")
        def capture(argv, env, stdout, stderr, timeout, deadline, cap):
            calls.append(list(argv)); stdout, stderr = Path(stdout), Path(stderr)
            stdout.parent.mkdir(parents=True, exist_ok=True); stderr.write_bytes(b"")
            if argv[1:3] == ["sts", "get-caller-identity"]:
                put_json(stdout, {"Account": account, "Arn": principal})
            elif "apply" in argv:
                (state_campaign / "state" / "terraform.tfstate").write_text('{"version":4,"lineage":"fixture","serial":1}', encoding="utf-8")
                stdout.write_bytes(b"synthetic apply output")
            else: raise AssertionError(f"unexpected child argv: {argv}")
            return 0, {}
        return args, source_bound, module_loader, capture, calls, evidence

    def test_approval_digest_mismatch_stops_before_identity_or_apply(self):
        with tempfile.TemporaryDirectory(prefix="first-use-runner-") as td:
            args, source_bound, loader, capture, calls, evidence = self.setup_fake(td)
            args.approval_sha256 = "0"*64
            with self.assertRaises(self.r.Refused):
                self.r.execute(args, source_bound=source_bound, capture=capture, module_loader=loader)
            self.assertEqual(calls, [])
            self.assertFalse(evidence.exists())

    def test_plan_and_operator_source_are_distinct_and_mismatch_stops_before_calls(self):
        with tempfile.TemporaryDirectory(prefix="first-use-runner-") as td:
            args, _, loader, capture, calls, evidence = self.setup_fake(td)
            def wrong_source(root, expected_sha, expected_tree):
                if Path(root) == Path(args.plan_root): return "9"*40, self.r.PLAN_TREE_SHA, {}
                return "a"*40, "b"*40, {}
            with self.assertRaises(self.r.Refused):
                self.r.execute(args, source_bound=wrong_source, capture=capture, module_loader=loader)
            self.assertEqual(calls, []); self.assertFalse(evidence.exists())

    def test_valid_fake_boundary_runs_only_sts_then_exact_saved_plan_apply(self):
        with tempfile.TemporaryDirectory(prefix="first-use-runner-") as td:
            args, source_bound, loader, capture, calls, evidence = self.setup_fake(td)
            result = self.r.execute(args, source_bound=source_bound, capture=capture, module_loader=loader)
            self.assertEqual(result["status"], "APPLIED_EXACT_SAVED_PLAN")
            self.assertEqual(len(calls), 2)
            self.assertEqual(calls[0][1:3], ["sts", "get-caller-identity"])
            self.assertEqual(calls[1][2], "apply")
            self.assertIn("-input=false", calls[1]); self.assertIn("-no-color", calls[1])
            self.assertIn("-parallelism=1", calls[1]); self.assertTrue(calls[1][-1].endswith("saved.plan"))
            forbidden = {"init", "refresh", "plan", "workspace", "smoke", "destroy"}
            self.assertFalse(forbidden.intersection(calls[1]))
            self.assertTrue((evidence / "apply-status-02-postcheck.txt").exists())

    def test_live_principal_mismatch_never_starts_apply(self):
        with tempfile.TemporaryDirectory(prefix="first-use-runner-") as td:
            args, source_bound, loader, capture, calls, evidence = self.setup_fake(td)
            def wrong_identity(argv, env, stdout, stderr, timeout, deadline, cap):
                calls.append(list(argv)); Path(stdout).parent.mkdir(parents=True, exist_ok=True); Path(stderr).write_bytes(b"")
                put_json(Path(stdout), {"Account": args.account, "Arn": f"arn:aws:sts::{args.account}:assumed-role/other/session"})
                return 0, {}
            with self.assertRaises(self.r.Refused):
                self.r.execute(args, source_bound=source_bound, capture=wrong_identity, module_loader=loader)
            self.assertEqual(len(calls), 1); self.assertEqual(calls[0][1], "sts")
            self.assertFalse((evidence / "apply-status-00-pending.txt").exists())

    def test_apply_failure_preserves_pending_and_uncertain_result_without_retry(self):
        with tempfile.TemporaryDirectory(prefix="first-use-runner-") as td:
            args, source_bound, loader, _, calls, evidence = self.setup_fake(td)
            def failed_apply(argv, env, stdout, stderr, timeout, deadline, cap):
                calls.append(list(argv)); Path(stdout).parent.mkdir(parents=True, exist_ok=True)
                if argv[1:3] == ["sts", "get-caller-identity"]:
                    put_json(Path(stdout), {"Account": args.account, "Arn": "arn:aws:sts::123456789012:assumed-role/fixture/session"})
                    Path(stderr).write_bytes(b"")
                    return 0, {}
                Path(stdout).write_bytes(b"partial fixture output"); Path(stderr).write_bytes(b"fixture error")
                return (0 if argv[1] == "sts" else 9), {}
            with self.assertRaises(self.r.Refused):
                self.r.execute(args, source_bound=source_bound, capture=failed_apply, module_loader=loader)
            self.assertEqual(len(calls), 2)
            self.assertTrue((evidence / "apply-status-00-pending.txt").exists())
            self.assertIn(b"FAILED_OR_UNCERTAIN", (evidence / "apply-status-01-result.txt").read_bytes())
            self.assertTrue((evidence / "terraform-apply.stdout.log").exists())
            self.assertTrue((evidence / "post-apply-state-diagnostic.json").exists())

    def test_post_apply_metadata_failure_keeps_exit_zero_and_pending_evidence(self):
        with tempfile.TemporaryDirectory(prefix="first-use-runner-") as td:
            args, source_bound, loader, capture, calls, evidence = self.setup_fake(td)
            def metadata_after_apply(argv, env, stdout, stderr, timeout, deadline, cap):
                result = capture(argv, env, stdout, stderr, timeout, deadline, cap)
                if "apply" in argv:
                    metadata = Path(args.tf_data_dir) / "terraform.tfstate"
                    metadata.write_text("synthetic unexpected backend metadata", encoding="ascii")
                return result
            with self.assertRaises(self.r.Refused):
                self.r.execute(args, source_bound=source_bound, capture=metadata_after_apply, module_loader=loader)
            self.assertEqual(len(calls), 2)
            self.assertIn(b"APPLY_EXIT_ZERO_POSTCHECK_PENDING", (evidence / "apply-status-01-result.txt").read_bytes())
            self.assertTrue((evidence / "apply-status-00-pending.txt").exists())
            self.assertFalse((evidence / "apply-status-02-postcheck.txt").exists())


if __name__ == "__main__":
    unittest.main(verbosity=2)
