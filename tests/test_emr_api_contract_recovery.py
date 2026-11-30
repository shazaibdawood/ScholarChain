"""Cross-file regression tests for the actual EMR API compatibility repair.

The source root is selected explicitly for isolated candidate runs via
EMR_API_REPAIR_SOURCE_ROOT; default is the maintained repository layout.
Every input is local synthetic plan JSON. No AWS, Terraform, or state access.
"""
from __future__ import annotations

import importlib.util
import hashlib
import json
import os
from datetime import datetime, timedelta, timezone
from pathlib import Path
import tempfile
import unittest


def _source_root() -> Path:
    override = os.environ.get("EMR_API_REPAIR_SOURCE_ROOT")
    return Path(override).resolve() if override else Path(__file__).resolve().parents[1]


SOURCE_ROOT = _source_root()
FIXTURE_PATH = SOURCE_ROOT / "scripts" / "phase12" / "tests" / "test_emr_only_stage.py"
if not FIXTURE_PATH.is_file():
    raise RuntimeError(f"candidate source fixture is missing: {FIXTURE_PATH}")
_spec = importlib.util.spec_from_file_location("emr_api_recovery_source_fixture", FIXTURE_PATH)
if _spec is None or _spec.loader is None:
    raise RuntimeError("cannot load maintained EMR source fixture")
_fixture_module = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(_fixture_module)


class EmrApiContractRecoveryTests(unittest.TestCase):
    """Exercise public full-plan validation with source fixture rebinding."""

    def setUp(self):
        self.fixture = _fixture_module.EmrOnlyTests("test_positive_zero_tasks_exactly_emr")
        self.fixture.setUp()
        self.addCleanup(self.fixture.tearDown)
        # Keep the base plan valid for unrelated STS mutations; each IMDS
        # test explicitly changes the two reviewed security fields.
        self._set_imds(version=2, hop=1)

    def _security_config(self):
        row = next(r for r in self.fixture.plan["planned_values"]["root_module"]["resources"]
                   if r["address"] == "aws_emr_security_configuration.main[0]")
        parsed = json.loads(row["values"]["configuration"])
        return row, parsed

    def _sts_endpoint(self):
        return next(r for r in self.fixture.plan["planned_values"]["root_module"]["resources"]
                    if r["address"] == 'aws_vpc_endpoint.interface["sts"]')

    def _verify_after_rebinding(self):
        # Recompute all existing fixture bindings after each semantic mutation,
        # so the tested behavior is the validator, not stale digest rejection.
        self.fixture.save()
        self.fixture.bindings()
        return self.fixture.run_valid()

    def _set_imds(self, version=2, hop=1):
        row, parsed = self._security_config()
        parsed["InstanceMetadataServiceConfiguration"] = {
            "MinimumInstanceMetadataServiceVersion": version,
            "HttpPutResponseHopLimit": hop,
        }
        row["values"]["configuration"] = json.dumps(parsed, sort_keys=True)

    def _set_sts_policy(self, *, principal="*", role_condition=None, actions=None, resource=None):
        endpoint = self._sts_endpoint()
        policy = json.loads(endpoint["values"]["policy"])
        statement = policy["Statement"][0]
        statement["Principal"] = principal
        if role_condition is not None:
            statement["Condition"] = {"StringEquals": {"aws:PrincipalArn": role_condition}}
        if actions is not None:
            statement["Action"] = actions
        if resource is not None:
            statement["Resource"] = resource
        endpoint["values"]["policy"] = json.dumps(policy, sort_keys=True)

    def test_actual_imds_v2_and_hop_limit_shape_is_accepted(self):
        self._set_imds(version=2, hop=1)
        role = "arn:aws:iam::123456789012:role/scholarchain-course-emr-ec2"
        self._set_sts_policy(principal="*", role_condition=role,
                             actions=["sts:GetCallerIdentity"], resource=["*"])
        self._verify_after_rebinding()

    def test_imds_metadata_version_missing_is_refused(self):
        row, parsed = self._security_config()
        parsed["InstanceMetadataServiceConfiguration"] = {"HttpPutResponseHopLimit": 1}
        row["values"]["configuration"] = json.dumps(parsed, sort_keys=True)
        self.fixture.save()
        self.fixture.bindings()
        with self.assertRaises(_fixture_module.approval.Invalid):
            self.fixture.run_valid()

    def test_imds_metadata_version_downgrade_is_refused(self):
        self._set_imds(version=1, hop=1)
        self.fixture.save()
        self.fixture.bindings()
        with self.assertRaises(_fixture_module.approval.Invalid):
            self.fixture.run_valid()

    def test_imds_hop_limit_missing_is_refused(self):
        row, parsed = self._security_config()
        parsed["InstanceMetadataServiceConfiguration"] = {"MinimumInstanceMetadataServiceVersion": 2}
        row["values"]["configuration"] = json.dumps(parsed, sort_keys=True)
        self.fixture.save()
        self.fixture.bindings()
        with self.assertRaises(_fixture_module.approval.Invalid):
            self.fixture.run_valid()

    def test_imds_hop_limit_downgrade_is_refused(self):
        self._set_imds(version=2, hop=0)
        self.fixture.save()
        self.fixture.bindings()
        with self.assertRaises(_fixture_module.approval.Invalid):
            self.fixture.run_valid()

    def test_imds_hop_limit_change_is_refused(self):
        self._set_imds(version=2, hop=2)
        self.fixture.save()
        self.fixture.bindings()
        with self.assertRaises(_fixture_module.approval.Invalid):
            self.fixture.run_valid()

    def test_sts_wildcard_principal_with_exact_role_condition_is_accepted(self):
        role = "arn:aws:iam::123456789012:role/scholarchain-course-emr-ec2"
        self._set_sts_policy(principal="*", role_condition=role,
                             actions=["sts:GetCallerIdentity"], resource=["*"])
        self._verify_after_rebinding()

    def test_sts_wildcard_principal_without_exact_role_condition_is_refused(self):
        self._set_sts_policy(principal="*", role_condition="arn:aws:iam::123456789012:role/other-emr-ec2")
        self.fixture.save()
        self.fixture.bindings()
        with self.assertRaises(_fixture_module.approval.Invalid):
            self.fixture.run_valid()

    def test_sts_wildcard_principal_without_condition_is_refused(self):
        endpoint = self._sts_endpoint()
        policy = json.loads(endpoint["values"]["policy"])
        policy["Statement"][0]["Principal"] = "*"
        policy["Statement"][0].pop("Condition")
        endpoint["values"]["policy"] = json.dumps(policy, sort_keys=True)
        self.fixture.save()
        self.fixture.bindings()
        with self.assertRaises(_fixture_module.approval.Invalid):
            self.fixture.run_valid()

    def test_sts_policy_rejects_object_form_wildcard_principal(self):
        role = "arn:aws:iam::123456789012:role/scholarchain-course-emr-ec2"
        self._set_sts_policy(principal={"AWS": "*"}, role_condition=role,
                             actions=["sts:GetCallerIdentity"], resource=["*"])
        self.fixture.save()
        self.fixture.bindings()
        with self.assertRaises(_fixture_module.approval.Invalid):
            self.fixture.run_valid()

    def test_sts_policy_rejects_extra_actions(self):
        self._set_sts_policy(actions=["sts:GetCallerIdentity", "sts:AssumeRole"])
        self.fixture.save()
        self.fixture.bindings()
        with self.assertRaises(_fixture_module.approval.Invalid):
            self.fixture.run_valid()

    def test_sts_policy_rejects_missing_action(self):
        self._set_sts_policy(actions=[])
        self.fixture.save()
        self.fixture.bindings()
        with self.assertRaises(_fixture_module.approval.Invalid):
            self.fixture.run_valid()

    def test_sts_policy_rejects_wrong_resource(self):
        self._set_sts_policy(resource=["arn:aws:sts::123456789012:assumed-role/*"])
        self.fixture.save()
        self.fixture.bindings()
        with self.assertRaises(_fixture_module.approval.Invalid):
            self.fixture.run_valid()

    def test_budget_normalizer_accepts_only_finite_exact_twenty_encodings(self):
        normalize = _fixture_module.approval._budget_amount_is_exact_twenty
        for value in (20, 20.0, "20", "20.0", "20.00"):
            with self.subTest(value=value):
                self.assertTrue(normalize(value))
        for value in (21, 19.99, None, True, float("nan"), float("inf"), "20 USD", "020"):
            with self.subTest(value=value):
                self.assertFalse(normalize(value))

    def test_budget_amount_normalization_requires_all_five_safe_metadata_fields(self):
        approval = _fixture_module.approval
        email = "monitor@example.invalid"
        recipient_hash = hashlib.sha256(email.encode("utf-8")).hexdigest()
        values = {
            "name": "scholarchain-phase12-monthly-gross-monitor",
            "budget_type": "COST",
            "time_unit": "MONTHLY",
            "limit_amount": "20.0",
            "limit_unit": "USD",
            "account_id": "123456789012",
            "cost_types": [{"include_credit": False, "include_refund": False, "include_tax": True}],
            "notification": [
                {"threshold": n, "notification_type": "ACTUAL", "threshold_type": "ABSOLUTE_VALUE",
                 "comparison_operator": "GREATER_THAN", "subscriber_email_addresses": [email],
                 "subscriber_sns_topic_arns": []}
                for n in (10, 15, 20)
            ],
        }
        # This is a synthetic provider-format case. It does not assert the
        # failed apply's actual serialized limit_amount value.
        approval._verify_budget_values(values, recipient_hash, "123456789012")
        for key, wrong in (
            ("name", "other-budget"), ("budget_type", "USAGE"),
            ("time_unit", "DAILY"), ("limit_amount", "20.01"), ("limit_unit", "EUR"),
        ):
            changed = dict(values)
            changed[key] = wrong
            with self.subTest(field=key), self.assertRaises(approval.Invalid):
                approval._verify_budget_values(changed, recipient_hash, "123456789012")


def _load_campaign_test_fixture():
    path = SOURCE_ROOT / "scripts" / "phase15" / "tests" / "test_emr_campaign_supervisor.py"
    if not path.is_file():
        raise RuntimeError(f"campaign source fixture is missing: {path}")
    spec = importlib.util.spec_from_file_location("emr_api_recovery_campaign_fixture", path)
    if spec is None or spec.loader is None:
        raise RuntimeError("cannot load maintained campaign source fixture")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


class OriginalCampaignDeadlineTests(unittest.TestCase):
    """Check the real campaign methods keep the original ARM clock."""

    @classmethod
    def setUpClass(cls):
        cls.fixture = _load_campaign_test_fixture()
        cls.supervisor = cls.fixture.mod

    @staticmethod
    def _stamp(value):
        return value.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")

    def _request(self, *, arm, expiry=None):
        doc = self.fixture.request()
        doc["campaign"]["originalArmStartedUtc"] = self._stamp(arm)
        doc["expiresUtc"] = self._stamp(expiry or (arm + timedelta(seconds=8100)))
        doc["approvalSha256"] = self.supervisor.digest_doc(doc)
        return doc

    def test_request_rejects_expiry_extended_past_original_arm_window(self):
        now = datetime.now(timezone.utc)
        arm = now - timedelta(seconds=3600)
        doc = self._request(arm=arm, expiry=arm + timedelta(seconds=8101))
        with self.assertRaises(self.supervisor.Refused):
            self.supervisor.validate_request(doc, doc["approvalSha256"])

    def test_request_rejects_original_arm_in_the_future(self):
        now = datetime.now(timezone.utc)
        arm = now + timedelta(seconds=5)
        doc = self._request(arm=arm)
        with self.assertRaises(self.supervisor.Refused):
            self.supervisor.validate_request(doc, doc["approvalSha256"])

    def test_campaign_uses_remaining_original_window_and_fresh_creation_window(self):
        now = datetime.now(timezone.utc)
        arm = now - timedelta(seconds=3600)
        doc = self._request(arm=arm)
        created = now + timedelta(seconds=30)
        row = self.fixture.cluster(createdUtc=self._stamp(created))
        clock = self.fixture.Clock()
        port = self.fixture.FakePort(rows=[row], clock=clock)
        events = []
        result = self.supervisor.run_campaign(
            doc, doc["approvalSha256"], port, clock=clock,
            wall_clock=lambda: now, sink=events.append,
        )
        self.assertEqual(result["status"], "APPLY_AND_CLUSTER_TERMINATION_CONFIRMED")
        self.assertEqual(port.created_after, self._stamp(now))
        self.assertEqual(port.created_before, self._stamp(now + timedelta(seconds=doc["campaign"]["creationWindowMaxSeconds"])))
        self.assertLessEqual(max(port.deadlines), 1000 + 4500)
        armed = next(event for event in events if event.get("event") == "armed")
        self.assertEqual(armed["attemptStartUtc"], self._stamp(now))
        self.assertEqual(armed["elapsedAtAttemptStartSeconds"], 3600)
        self.assertEqual(armed["absoluteStopByUtc"], self._stamp(arm + timedelta(seconds=7200)))
        self.assertEqual(armed["absoluteGlobalEndUtc"], self._stamp(arm + timedelta(seconds=8100)))

    def test_late_identity_preflight_does_not_reset_campaign_clock(self):
        now = datetime.now(timezone.utc)
        arm = now - timedelta(seconds=4000)
        doc = self._request(arm=arm)
        clock = self.fixture.Clock()

        class DelayedIdentityPort(self.fixture.FakePort):
            def preflight_identity(inner, request, deadline):
                result = super(DelayedIdentityPort, inner).preflight_identity(request, deadline)
                clock.advance(3000)
                return result

        port = DelayedIdentityPort(rows=[], clock=clock)
        result = self.supervisor.run_campaign(
            doc, doc["approvalSha256"], port, clock=clock, wall_clock=lambda: now,
        )
        self.assertEqual(result["status"], "INSUFFICIENT_REMAINING_ORIGINAL_CAMPAIGN_WINDOW")
        self.assertEqual(getattr(port, "apply_calls", 0), 0)

    def test_stop_started_flag_uses_original_elapsed_time_after_late_final_discovery(self):
        now = datetime.now(timezone.utc)
        arm = now - timedelta(seconds=3600)
        doc = self._request(arm=arm)
        created = now + timedelta(seconds=30)
        row = self.fixture.cluster(createdUtc=self._stamp(created))
        clock = self.fixture.Clock()
        attempt_clock = clock()

        class LateFinalDiscoveryPort(self.fixture.FakePort):
            def discover(inner, request, created_after, created_before, deadline):
                inner.discover_count += 1
                if inner.discover_count == 2:
                    # A resumed run can spend >1 hour in this attempt; global
                    # elapsed time crosses 7200 despite a small fake monotonic delta.
                    clock.advance(3601)
                    raise RuntimeError("synthetic late final discovery")
                inner.events.append("discover")
                inner.created_after = created_after
                inner.created_before = created_before
                inner.deadlines.append(deadline)
                return inner.rows

        port = LateFinalDiscoveryPort(rows=[row], clock=clock)
        events = []
        result = self.supervisor.run_campaign(
            doc, doc["approvalSha256"], port, clock=clock,
            wall_clock=lambda: now, sink=events.append,
        )

        self.assertFalse(result["stopStartedBeforeDeadline"])
        self.assertEqual(result["discoveryRecoveryReason"], "RuntimeError")
        late = next(event for event in events if event.get("event") == "stop-reserve-late-start")
        self.assertGreater(late["elapsedSeconds"], 7200)
        # Recovery stop remains bounded by the existing global end, even when late.
        self.assertEqual(port.stops[0][1], min(attempt_clock + 4500, clock() + 900))


def _load_state_metadata_module():
    path = SOURCE_ROOT / "scripts" / "phase12" / "state-metadata.py"
    spec = importlib.util.spec_from_file_location("emr_api_recovery_state_metadata", path)
    if spec is None or spec.loader is None:
        raise RuntimeError(f"cannot load state metadata projector: {path}")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


class BudgetStateProjectionDiagnosticsTests(unittest.TestCase):
    """Use synthetic state bytes to check the real projector's safe budget path."""

    @classmethod
    def setUpClass(cls):
        cls.projector = _load_state_metadata_module()

    @staticmethod
    def _state(*, name="scholarchain-phase12-monthly-gross-monitor", budget_type="COST",
               time_unit="MONTHLY", limit_amount="20.0", limit_unit="USD"):
        return {
            "version": 4,
            "terraform_version": "1.12.2",
            "serial": 176,
            "lineage": "123e4567-e89b-12d3-a456-426614174000",
            "resources": [{
                "mode": "managed",
                "type": "aws_budgets_budget",
                "name": "monthly_gross_monitor",
                "instances": [{
                    "index_key": 0,
                    "attributes": {
                        "id": "001531385091:scholarchain-phase12-monthly-gross-monitor",
                        "name": name,
                        "budget_type": budget_type,
                        "time_unit": time_unit,
                        "limit_amount": limit_amount,
                        "limit_unit": limit_unit,
                    },
                }],
            }],
        }

    def _project(self, directory, state, *, diagnostic):
        raw = json.dumps(state, sort_keys=True, separators=(",", ":")).encode("utf-8")
        source = Path(directory) / "synthetic-state.json"
        output = Path(directory) / ("diagnostic.json" if diagnostic else "projection.json")
        source.write_bytes(raw)
        result = self.projector.project(
            source, hashlib.sha256(raw).hexdigest(), output, diagnose_budget=diagnostic,
        )
        return raw, output, result

    def test_diagnostic_exposes_only_five_safe_field_types_and_checks_then_normalizes(self):
        state = self._state(limit_amount="20.0")
        with tempfile.TemporaryDirectory() as directory:
            _, diagnostic_path, diagnostic = self._project(directory, state, diagnostic=True)
            self.assertEqual(diagnostic["status"], "DIAGNOSTIC_NOT_AUTHORITY")
            self.assertEqual(diagnostic["budget_row_count"], 1)
            budget = diagnostic["budget"]
            self.assertEqual(set(budget), {"fieldTypes", "checks", "limitAmountExactValue"})
            self.assertEqual(set(budget["fieldTypes"]), {"name", "budget_type", "time_unit", "limit_amount", "limit_unit"})
            self.assertEqual(set(budget["checks"]), {"name", "budgetType", "timeUnit", "limitAmount", "limitUnit"})
            self.assertTrue(all(budget["checks"].values()))
            self.assertEqual(budget["limitAmountExactValue"], "20.0")
            diagnostic_bytes = diagnostic_path.read_bytes()
            self.assertIn(b"20.0", diagnostic_bytes)  # exact value of the diagnosed safe field only
            self.assertIn(b"limit_amount", diagnostic_bytes)  # only a field-type label

            _, projection_path, projection = self._project(directory, state, diagnostic=False)
            self.assertEqual(projection["status"], "COMPLETE")
            row = projection["resource_rows"][0]
            self.assertEqual(row["budget"]["limit_amount"], "20")
            self.assertNotIn(b"20.0", projection_path.read_bytes())

    def test_diagnostic_reports_bad_amount_without_authorizing_projection(self):
        state = self._state(limit_amount="21.0")
        with tempfile.TemporaryDirectory() as directory:
            _, diagnostic_path, diagnostic = self._project(directory, state, diagnostic=True)
            self.assertEqual(diagnostic["status"], "DIAGNOSTIC_NOT_AUTHORITY")
            self.assertEqual(diagnostic["budget"]["checks"]["limitAmount"], False)
            self.assertIsNone(diagnostic["budget"]["limitAmountExactValue"])
            self.assertNotIn(b"21.0", diagnostic_path.read_bytes())
            source = Path(directory) / "synthetic-state.json"
            output = Path(directory) / "bad-projection.json"
            with self.assertRaisesRegex(self.projector.ProjectionError, "invalid_budget_monitor_metadata"):
                self.projector.project(source, hashlib.sha256(source.read_bytes()).hexdigest(), output)
            self.assertFalse(output.exists())

    def test_normalization_is_refused_when_any_other_safe_field_is_wrong(self):
        cases = (
            {"name": "other-budget"},
            {"budget_type": "USAGE"},
            {"time_unit": "DAILY"},
            {"limit_unit": "EUR"},
        )
        for changes in cases:
            with self.subTest(changes=changes), tempfile.TemporaryDirectory() as directory:
                state = self._state(**changes)
                source = Path(directory) / "synthetic-state.json"
                output = Path(directory) / "projection.json"
                raw = json.dumps(state, sort_keys=True, separators=(",", ":")).encode("utf-8")
                source.write_bytes(raw)
                with self.assertRaisesRegex(self.projector.ProjectionError, "invalid_budget_monitor_metadata"):
                    self.projector.project(source, hashlib.sha256(raw).hexdigest(), output)
                self.assertFalse(output.exists())


if __name__ == "__main__":
    unittest.main(verbosity=2)
