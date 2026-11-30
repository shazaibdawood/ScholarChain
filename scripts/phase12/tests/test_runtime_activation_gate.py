import hashlib
import importlib.util
import json
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace

HERE = Path(__file__).resolve().parents[1]
MOD = HERE / "runtime_activation_gate.py"
spec = importlib.util.spec_from_file_location("runtime_activation_gate", MOD)
gate = importlib.util.module_from_spec(spec)
spec.loader.exec_module(gate)
ROLES = gate.ROLES

def sha(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()

def plan(counts):
    return {"planned_values": {"root_module": {"resources": [
        {"address": f'aws_ecs_service.service["{role}"]', "type": "aws_ecs_service", "values": {"desired_count": counts[role]}}
        for role in ROLES
    ]}}, "resource_changes": []}

class RuntimeActivationGateTests(unittest.TestCase):
    def test_off_plan_detects_no_activation(self):
        with tempfile.TemporaryDirectory() as td:
            path = Path(td) / "plan.json"
            path.write_text(json.dumps(plan({r: 0 for r in ROLES})))
            self.assertEqual(gate.detect_activation(path), "NO_TASK_ACTIVATION")

    def test_metadata_creation_is_zero_task_stage_and_switch_is_retained(self):
        with tempfile.TemporaryDirectory() as td:
            path = Path(td) / "plan.json"
            doc = plan({r: 0 for r in ROLES})
            doc["resource_changes"] += [{"type": "aws_secretsmanager_secret", "change": {"actions": ["create"]}}]
            path.write_text(json.dumps(doc))
            self.assertEqual(gate.detect_activation(path), "METADATA_CREATE_ZERO_TASKS")
            doc = plan({r: 1 for r in ROLES})
            doc["resource_changes"] += [{"type": "aws_secretsmanager_secret", "change": {"actions": ["create"]}}]
            path.write_text(json.dumps(doc))
            with self.assertRaisesRegex(gate.Refused, "separate_zero_task_stage"):
                gate.detect_activation(path)

    def test_all_seven_at_one_or_two_detects_activation(self):
        for count in (1, 2):
            with tempfile.TemporaryDirectory() as td:
                path = Path(td) / "plan.json"
                path.write_text(json.dumps(plan({r: count for r in ROLES})))
                self.assertEqual(gate.detect_activation(path), "ACTIVATION_REQUIRED")

    def test_partial_or_overbound_activation_fails_closed(self):
        for counts in (
            {r: (1 if r == "query" else 0) for r in ROLES},
            {r: (3 if r == "worker" else 1) for r in ROLES},
        ):
            with tempfile.TemporaryDirectory() as td:
                path = Path(td) / "plan.json"
                path.write_text(json.dumps(plan(counts)))
                with self.assertRaises(gate.Refused):
                    gate.detect_activation(path)

    def test_valid_activation_binds_exact_saved_plan_and_runs_readiness(self):
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            plan_bin = root / "plan.bin"; plan_bin.write_bytes(b"synthetic saved plan")
            plan_json = root / "plan.json"; plan_json.write_text(json.dumps(plan({r: 1 for r in ROLES})))
            scope = root / "scope.json"; scope.write_text('{"synthetic":true}')
            receipt = root / "receipt.json"; receipt.write_text('{"synthetic":true}')
            request = root / "request.json"; request.write_text('{"synthetic":true}')
            validator = root / "runtime_secret_preflight.py"; validator.write_text("# mocked validator")
            approval = root / "activation.json"
            fields = {
                "schema": "scholarchain.phase15.runtime-activation-plan-gate.v1",
                "status": "HUMAN_APPROVED_EXACT_SAVED_PLAN", "phase": "activate",
                "planSha256": sha(plan_bin), "planJsonSha256": sha(plan_json),
                "sourceCommit": "a" * 40, "sourceTree": "b" * 40,
                "accountId": "123456789012", "region": "us-east-2",
                "runtimeScopeSha256": sha(scope), "readinessReceiptSha256": sha(receipt),
                "privateOperatorRequestSha256": sha(request), "expiresUtc": "2099-01-01T00:00:00Z",
            }
            approval.write_text(json.dumps(fields, sort_keys=True, separators=(",", ":")))
            calls = []
            def fake_runner(argv, **kwargs):
                calls.append(argv)
                return SimpleNamespace(returncode=0, stdout='{"status":"ACTIVATION_READY_FOR_HUMAN_PLAN_REVIEW"}', stderr="")
            result = gate.run_gate(plan_bin=plan_bin, plan_json=plan_json, scope=scope, receipt=receipt,
                request=request, approval_path=approval, approval_sha=sha(approval),
                source_commit="a" * 40, source_tree="b" * 40, account_id="123456789012",
                region="us-east-2", validator=validator, runner=fake_runner)
            self.assertEqual(result["status"], "RUNTIME_ACTIVATION_PREFLIGHT_PASSED")
            self.assertEqual(sum(result["activeRoleCounts"].values()), 7)
            self.assertEqual(len(calls), 1)
            self.assertIn("--approved-private-operator-request-sha256", calls[0])

    def test_mismatched_plan_or_readiness_refusal_prevents_pass(self):
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            plan_bin = root / "plan.bin"; plan_bin.write_bytes(b"plan")
            plan_json = root / "plan.json"; plan_json.write_text(json.dumps(plan({r: 1 for r in ROLES})))
            scope = root / "scope"; scope.write_bytes(b"scope")
            receipt = root / "receipt"; receipt.write_bytes(b"receipt")
            request = root / "request"; request.write_bytes(b"request")
            validator = root / "validator"; validator.write_bytes(b"x")
            approval = root / "approval"
            fields = {"schema": "scholarchain.phase15.runtime-activation-plan-gate.v1", "status": "HUMAN_APPROVED_EXACT_SAVED_PLAN", "phase": "activate", "planSha256": sha(plan_bin), "planJsonSha256": sha(plan_json), "sourceCommit": "a"*40, "sourceTree": "b"*40, "accountId": "123456789012", "region": "us-east-2", "runtimeScopeSha256": sha(scope), "readinessReceiptSha256": sha(receipt), "privateOperatorRequestSha256": sha(request), "expiresUtc": "2099-01-01T00:00:00Z"}
            approval.write_text(json.dumps(fields))
            calls = []
            with self.assertRaisesRegex(gate.Refused, "binding_mismatch"):
                gate.run_gate(plan_bin=plan_bin, plan_json=plan_json, scope=scope, receipt=receipt, request=request,
                    approval_path=approval, approval_sha=sha(approval), source_commit="c"*40,
                    source_tree="b"*40, account_id="123456789012", region="us-east-2",
                    validator=validator, runner=lambda *a, **k: calls.append(a))
            self.assertEqual(calls, [])
            fields["sourceCommit"] = "a"*40
            approval.write_text(json.dumps(fields))
            with self.assertRaisesRegex(gate.Refused, "runtime_secret_preflight_refused"):
                gate.run_gate(plan_bin=plan_bin, plan_json=plan_json, scope=scope, receipt=receipt, request=request,
                    approval_path=approval, approval_sha=sha(approval), source_commit="a"*40,
                    source_tree="b"*40, account_id="123456789012", region="us-east-2",
                    validator=validator, runner=lambda *a, **k: SimpleNamespace(returncode=2, stdout="", stderr="sanitized"))

    def test_approval_template_is_not_an_approval(self):
        template = HERE / "templates" / "runtime-activation-approval.template.json"
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            plan_bin = root / "plan.bin"; plan_bin.write_bytes(b"plan")
            plan_json = root / "plan.json"; plan_json.write_text(json.dumps(plan({r: 1 for r in ROLES})))
            for name in ("scope", "receipt", "request", "validator"):
                (root / name).write_bytes(b"x")
            with self.assertRaisesRegex(gate.Refused, "exact_activation_plan_decision_required"):
                gate._approval(template, sha(template), {})

    def test_operator_policy_has_only_required_actions_and_bound_tags(self):
        source = (HERE.parent.parent / "infra" / "terraform" / "phase12-local-20261118" / "runtime.tf").read_text()
        for action in ("ecs:RunTask", "ecs:DescribeTasks", "ecs:StopTask", "ecs:TagResource", "iam:PassRole"):
            self.assertIn(action, source)
        for forbidden in ("ecs:ExecuteCommand", "iam:CreateRole", "AdministratorAccess", "Resource = [\"*\"]"):
            self.assertNotIn(forbidden, source)
        self.assertIn("scholarchain:run-id", source)
        self.assertIn("scholarchain:plan-sha256", source)
        self.assertIn("aws_iam_role.private_operator_task[0].arn", source)
        self.assertIn("aws_iam_role.private_operator_execution[0].arn", source)

    def test_parent_modules_are_default_off_and_bind_real_metadata_outputs(self):
        base = HERE.parent.parent / "infra" / "terraform" / "phase12-local-20261118"
        main = (base / "main.tf").read_text()
        variables = (base / "variables.tf").read_text()
        metadata = (base / "modules" / "secret-metadata" / "main.tf").read_text()
        iam = (base / "modules" / "secret-bootstrap-iam" / "main.tf").read_text()
        self.assertIn('module "runtime_secret_metadata"', main)
        self.assertIn('module "runtime_secret_bootstrap_iam"', main)
        self.assertIn("module.runtime_secret_metadata.secret_arns_by_physical_id", main)
        self.assertRegex(main, r"execution_secret_arns\s*=\s*var\.enable_execution_secret_kms_policy\s*\?\s*var\.secret_arns\s*:\s*\{\}")
        self.assertRegex(variables, r'variable "enable_secret_metadata"\s*\{[^}]*default\s*=\s*false')
        self.assertNotIn('resource "aws_secretsmanager_secret_version"', metadata)
        self.assertIn("remains enabled after creation", variables)
        self.assertIn('resource "aws_iam_role_policy" "secret_publisher"', iam)

    def test_deploy_operator_runs_preflight_before_identity_and_apply(self):
        script = (HERE / "deploy.sh").read_text()
        gate_at = script.index("runtime_activation_gate.py")
        identity_at = script.index('require_live_identity "$out/aws-identity.json"')
        apply_at = script.index("apply", script.index("step APPLY approved-saved-plan-only"))
        self.assertLess(gate_at, identity_at)
        self.assertLess(identity_at, apply_at)
        self.assertIn("runtime_secret_preflight.py", script)
        self.assertEqual(script.count("--mode activate"), 2)
        self.assertLess(script.rindex("--mode activate"), apply_at)
        self.assertNotIn("first_use_apply_guard.py", script)

if __name__ == "__main__":
    unittest.main()
