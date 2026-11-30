"""Synthetic boundary cases for the narrowly typed dashboard/Neptune stage."""
from __future__ import annotations

import copy
import hashlib
import importlib.util
import json
from pathlib import Path
import tempfile
import unittest
from unittest import mock

HERE = Path(__file__).resolve().parents[1]
SPEC = importlib.util.spec_from_file_location("dashboard_candidate_approval", HERE / "approval.py")
approval = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(approval)
BOUNDED_SPEC = importlib.util.spec_from_file_location("dashboard_candidate_bounded", HERE / "bounded-command.py")
bounded = importlib.util.module_from_spec(BOUNDED_SPEC)
BOUNDED_SPEC.loader.exec_module(bounded)
ROLES = ("query", "graph", "vector", "ranking", "synthesis", "verification", "worker")
BODY = '{"widgets":[{"title":"synthetic-only"}]}'
BODY_SHA = hashlib.sha256(BODY.encode("utf-8")).hexdigest()
CONFIG_SHA = "d" * 64


def alarm_row(address: str, **overrides):
    memory = "memory" in address
    known = {
        "alarm_name": "scholarchain-course-neptune-freeable-memory-low" if memory else "scholarchain-course-neptune-cpu-high",
        "namespace": "AWS/Neptune", "metric_name": "FreeableMemory" if memory else "CPUUtilization",
        "statistic": "Minimum" if memory else "Average", "period": 300, "evaluation_periods": 2,
        "threshold": 536870912 if memory else 80,
        "comparison_operator": "LessThanThreshold" if memory else "GreaterThanOrEqualToThreshold",
        "treat_missing_data": "breaching",
    }
    known.update(overrides)
    known.update({"actions_enabled": True, "alarm_actions": None, "ok_actions": None,
                  "insufficient_data_actions": None, "region": "us-east-2",
                  "tags": copy.deepcopy(approval.REVIEWED_NEPTUNE_ALARM_TAGS),
                  "tags_all": copy.deepcopy(approval.REVIEWED_NEPTUNE_ALARM_TAGS),
                  "alarm_description": None, "datapoints_to_alarm": None, "evaluation_criteria": [],
                  "evaluation_interval": None, "evaluation_window": [], "extended_statistic": None,
                  "metric_query": [], "threshold_metric_id": None, "unit": None,
                  "warm_up_configuration": []})
    return {"address": address, "type": "aws_cloudwatch_metric_alarm", "mode": "managed",
            "change": {"actions": ["create"], "before": None,
                       "after": known,
                       "after_unknown": copy.deepcopy(approval.REVIEWED_NEPTUNE_ALARM_UNKNOWN)}}


def build_case(directory: Path):
    planned = []
    changes = []
    for role in ROLES:
        address = f'aws_ecs_service.service["{role}"]'
        planned.append({"address": address, "mode": "managed", "type": "aws_ecs_service", "values": {"desired_count": 0}})
        task = f'aws_ecs_task_definition.service["{role}"]'
        container = {"name": role, "image": "synthetic.invalid/app", "secrets": [], "environment": []}
        planned.append({"address": task, "mode": "managed", "type": "aws_ecs_task_definition",
                        "values": {"container_definitions": json.dumps([container])}})
    required = ["aws_neptune_cluster.main[0]", "aws_neptune_cluster_instance.main[0]",
                "aws_neptune_subnet_group.main[0]", "aws_neptune_cluster_parameter_group.main[0]",
                "aws_neptune_parameter_group.main[0]", "aws_vpc_endpoint.s3", "aws_vpc_endpoint.dynamodb"]
    required.extend(f'aws_vpc_endpoint.interface["{endpoint}"]' for endpoint in
                    ("ecr.api", "ecr.dkr", "logs", "secretsmanager", "sqs", "s3vectors", "bedrock", "bedrock-runtime", "states"))
    for address in required:
        kind = address.split(".", 1)[0]
        if address.startswith("aws_vpc_endpoint"):
            kind = "aws_vpc_endpoint"
        planned.append({"address": address, "mode": "managed", "type": kind, "values": {}})
        changes.append({"address": address, "type": kind, "mode": "managed", "change": {"actions": ["create"]}})
    metadata = [f'module.runtime_secret_metadata.aws_secretsmanager_secret.metadata["fixture/secret-{n:02d}"]' for n in range(29)]
    for address in metadata:
        planned.append({"address": address, "mode": "managed", "type": "aws_secretsmanager_secret", "values": {"name": address.rsplit('"', 2)[1]}})
        changes.append({"address": address, "type": "aws_secretsmanager_secret", "mode": "managed", "change": {"actions": ["create"]}})
    alarms = ["aws_cloudwatch_metric_alarm.neptune_cpu[0]", "aws_cloudwatch_metric_alarm.neptune_memory[0]"]
    changes.extend(alarm_row(address) for address in alarms)
    changes.append({"address": "aws_cloudwatch_dashboard.main", "type": "aws_cloudwatch_dashboard", "mode": "managed",
                    "change": {"actions": ["update"],
                               "before": {"dashboard_name": "scholarchain-course", "dashboard_body": BODY},
                               "after": {"dashboard_name": "scholarchain-course", "dashboard_body": None},
                               "after_unknown": {"dashboard_body": True}}})
    plan_path = directory / "plan.json"
    plan_path.write_text(json.dumps({"planned_values": {"root_module": {"resources": planned}},
                                     "resource_changes": changes}, separators=(",", ":")), encoding="utf-8")
    descriptor = {"schema": approval.ZERO_TASK_DASHBOARD_STAGE_SCHEMA, "source_sha": "a" * 40,
                  "account": "001531385091", "region": "us-east-2", "plan_sha256": "b" * 64,
                  "plan_json_sha256": approval.sha(plan_path), "desired_role_counts": {role: 0 for role in ROLES},
                  "metadata_create_addresses": sorted(metadata),
                  "prerequisite_create_addresses": sorted(required + alarms),
                  "dashboard_name_expression": "local.name", "terraform_configuration_sha256": CONFIG_SHA,
                  "dashboard_update": {"address": "aws_cloudwatch_dashboard.main", "name": "scholarchain-course",
                                       "before_body_sha256": BODY_SHA, "after_body_unknown": True,
                                       "after_body_sha256": None}}
    descriptor_path = directory / "descriptor.json"
    descriptor_path.write_text(json.dumps(descriptor, separators=(",", ":")), encoding="utf-8")
    return plan_path, descriptor_path


class DashboardStageValidator(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory(prefix="dashboard-stage-synthetic-")
        self.directory = Path(self.tmp.name)
        self.plan, self.descriptor = build_case(self.directory)
        self.base_plan = self.plan.read_bytes()
        self.base_descriptor = self.descriptor.read_bytes()
        self.hash_patch = mock.patch.dict(approval.REVIEWED_DASHBOARD, {"before_body_sha256": BODY_SHA})
        self.hash_patch.start()

    def tearDown(self):
        self.hash_patch.stop()
        self.tmp.cleanup()

    def descriptor_obj(self):
        return json.loads(self.descriptor.read_text(encoding="utf-8"))

    def plan_obj(self):
        return json.loads(self.plan.read_text(encoding="utf-8"))

    def validate(self, mutate_plan=None, mutate_descriptor=None, config=CONFIG_SHA):
        self.plan.write_bytes(self.base_plan)
        self.descriptor.write_bytes(self.base_descriptor)
        plan = self.plan_obj()
        descriptor = self.descriptor_obj()
        if mutate_plan:
            mutate_plan(plan)
        if mutate_descriptor:
            mutate_descriptor(descriptor)
        self.plan.write_text(json.dumps(plan, separators=(",", ":")), encoding="utf-8")
        descriptor["plan_json_sha256"] = approval.sha(self.plan)
        self.descriptor.write_text(json.dumps(descriptor, separators=(",", ":")), encoding="utf-8")
        return approval.verify_manifest_target(self.descriptor, "a" * 40, "001531385091", "us-east-2",
                                                "b" * 64, self.plan, config)

    def test_synthetic_positive_exact_dashboard_and_two_neptune_alarm_creates(self):
        self.validate()

    def test_dashboard_identity_body_shape_and_config_drift_are_rejected(self):
        cases = [
            (lambda p: p["resource_changes"][-1]["change"]["before"].update(dashboard_name="other"), None, CONFIG_SHA),
            (lambda p: p["resource_changes"][-1]["change"]["after_unknown"].update(other=True), None, CONFIG_SHA),
            (lambda p: p["resource_changes"][-1]["change"]["after_unknown"].update(dashboard_body=1), None, CONFIG_SHA),
            (lambda p: p["resource_changes"][-1]["change"]["after"].update(extra="changed"), None, CONFIG_SHA),
            (lambda p: p["resource_changes"][-1]["change"].update(actions=["delete"]), None, CONFIG_SHA),
            (None, lambda d: d.update(dashboard_name_expression="arbitrary.expression"), CONFIG_SHA),
            (None, lambda d: d["dashboard_update"].update(after_body_unknown=1), CONFIG_SHA),
            (None, None, "e" * 64),
            (None, lambda d: d["dashboard_update"].update(after_body_sha256="f" * 64), CONFIG_SHA),
        ]
        for mutate_plan, mutate_descriptor, config in cases:
            with self.subTest(mutate_plan=mutate_plan, mutate_descriptor=mutate_descriptor, config=config):
                with self.assertRaises(approval.Invalid):
                    self.validate(mutate_plan, mutate_descriptor, config)

    def test_alarm_identity_metric_type_and_action_are_exact(self):
        def first_alarm(plan):
            return next(row for row in plan["resource_changes"] if row.get("address") == "aws_cloudwatch_metric_alarm.neptune_cpu[0]")
        cases = [
            lambda p: first_alarm(p).update(type="aws_cloudwatch_dashboard"),
            lambda p: first_alarm(p)["change"]["after"].update(metric_name="OtherMetric"),
            lambda p: first_alarm(p)["change"].update(actions=["delete"]),
            lambda p: first_alarm(p)["change"]["after_unknown"].update(arn=1),
            lambda p: first_alarm(p)["change"]["after"].update(tags={**approval.REVIEWED_NEPTUNE_ALARM_TAGS, "Extra": "drift"}),
            lambda p: first_alarm(p)["change"]["after"].update(extra_attribute="unexpected"),
            lambda p: first_alarm(p)["change"]["after"].update(actions_enabled=1),
            lambda p: p["resource_changes"].append(alarm_row("aws_cloudwatch_metric_alarm.unapproved[0]")),
        ]
        for mutate in cases:
            with self.subTest(mutate=mutate):
                with self.assertRaises(approval.Invalid):
                    self.validate(mutate_plan=mutate)

    def test_legacy_stage_still_rejects_dashboard_update_and_human_apply_status_is_exact(self):
        with self.assertRaises(approval.Invalid):
            self.validate(mutate_descriptor=lambda d: d.update(schema="scholarchain.phase12.zero-task-prerequisite-stage.v1"))
        with self.assertRaises(approval.Invalid):
            approval.validate_plan_authority({"kind": "PHASE12_APPLY", "status": "COORDINATOR_AUTHORIZED"}, "apply",
                                             "scholarchain.phase12.backend-state.v1")

    def test_apply_limit_is_stage_specific_and_finite(self):
        self.assertEqual(1800, approval.apply_runtime_limit_for_manifest(self.descriptor_obj()))
        self.assertEqual(900, approval.apply_runtime_limit_for_manifest({"schema": "scholarchain.phase12.zero-task-prerequisite-stage.v1"}))
        self.assertEqual(1800, approval.apply_runtime_limit_for_manifest({"schema": approval.EMR_ONLY_STAGE_SCHEMA}))
        self.assertEqual(900, approval.apply_runtime_limit_for_manifest({"schema": "unknown-stage"}))
        self.assertTrue(bounded.timeout_within_cap(900, 900))
        self.assertFalse(bounded.timeout_within_cap(901, 900))
        self.assertTrue(bounded.timeout_within_cap(1800, 1800))
        self.assertFalse(bounded.timeout_within_cap(1801, 1800))
        self.assertFalse(bounded.timeout_within_cap(1800, 2400))

    def test_emr_apply_limit_includes_stabilization_in_same_deadline(self):
        self.assertEqual(1800, approval.apply_runtime_limit_for_manifest({"schema": approval.EMR_ONLY_STAGE_SCHEMA}))
        deploy = (HERE / "deploy.sh").read_text(encoding="utf-8")
        self.assertIn('float(sys.argv[1])-time.monotonic()-int(sys.argv[2])', deploy)
        self.assertNotIn('float(sys.argv[1])+int(sys.argv[2])', deploy)


if __name__ == "__main__":
    unittest.main()
