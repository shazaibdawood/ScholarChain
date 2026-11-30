"""Adversarial tests for the exact Phase 12 EMR create-plan bindings.

Tests load the isolated production candidate through TEST_APPROVAL_ROOT. All plan
objects below are synthetic, source-shaped cases; they are not an AWS plan or
approval of the rejected saved plan.
"""
import importlib.util
import json
import os
from pathlib import Path
import unittest


def load_approval():
    # Adopted at tests/phase12/..., `parents[2]` is the repository root. For
    # isolated verification, the harness explicitly overrides that root.
    root = os.environ.get("TEST_APPROVAL_ROOT") or str(Path(__file__).resolve().parents[2])
    path = Path(root) / "scripts" / "phase12" / "approval.py"
    spec = importlib.util.spec_from_file_location("phase12_candidate_approval", path)
    if spec is None or spec.loader is None:
        raise RuntimeError("cannot load isolated approval candidate")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


approval = load_approval()
REGION = "us-east-2"
CLUSTER_ADDRESS = "aws_emr_cluster.main"
ROLE_REFS = ["aws_iam_role.emr_service[0].arn", "aws_iam_role.emr_service[0]", "aws_iam_role.emr_service"]
EC2_REFS = {
    "instance_profile": ["aws_iam_instance_profile.emr[0].arn", "aws_iam_instance_profile.emr[0]", "aws_iam_instance_profile.emr"],
    "emr_managed_master_security_group": ["aws_security_group.emr_primary[0].id", "aws_security_group.emr_primary[0]", "aws_security_group.emr_primary"],
    "emr_managed_slave_security_group": ["aws_security_group.emr_core[0].id", "aws_security_group.emr_core[0]", "aws_security_group.emr_core"],
    "service_access_security_group": ["aws_security_group.emr_service_access[0].id", "aws_security_group.emr_service_access[0]", "aws_security_group.emr_service_access"],
    "subnet_id": ["aws_subnet.data", "var.emr_subnet_az"],
}
DIMENSION_REFS = ["aws_emr_cluster.main[0].id", "aws_emr_cluster.main[0]", "aws_emr_cluster.main"]
SG_REFS = {
    "aws_vpc_security_group_egress_rule.emr_s3_gateway": EC2_REFS["emr_managed_master_security_group"],
    "aws_vpc_security_group_egress_rule.emr_core_s3_gateway": EC2_REFS["emr_managed_slave_security_group"],
}
PREFIX_REFS = ["aws_vpc_endpoint.s3.prefix_list_id", "aws_vpc_endpoint.s3"]


def computed_config_plan():
    ec2 = {name: {"references": refs.copy()} for name, refs in EC2_REFS.items()}
    return {"configuration": {"root_module": {"resources": [{
        "address": CLUSTER_ADDRESS,
        "expressions": {"service_role": {"references": ROLE_REFS.copy()}, "ec2_attributes": [ec2]},
    }]}}}


def unknown_change():
    return {"service_role": True, "ec2_attributes": [{
        "instance_profile": True,
        "emr_managed_master_security_group": True,
        "emr_managed_slave_security_group": True,
        "service_access_security_group": True,
        "subnet_ids": True,
    }]}


def computed_change():
    return {"after_unknown": unknown_change(), "after": {
        "service_role": None,
        "ec2_attributes": [{key: None for key in EC2_REFS if key != "subnet_id"} | {"subnet_ids": None}],
    }}


def endpoint_resources(azs=("us-east-2a", "us-east-2b")):
    subnets = {
        f'aws_subnet.app["{az}"]': {"type": "aws_subnet", "values": {"id": f"subnet-{i}", "availability_zone": az}}
        for i, az in enumerate(azs, 1)
    }
    return {
        "aws_vpc.main": {"type": "aws_vpc", "values": {"id": "vpc-owned"}},
        "aws_security_group.endpoint": {"type": "aws_security_group", "values": {"id": "sg-endpoint"}},
        **subnets,
        'aws_vpc_endpoint.interface["sts"]': {"type": "aws_vpc_endpoint", "values": {
            "service_name": f"com.amazonaws.{REGION}.sts", "vpc_endpoint_type": "Interface",
            "private_dns_enabled": True, "vpc_id": "vpc-owned",
            "subnet_ids": [f"subnet-{i}" for i in range(1, len(azs) + 1)],
            "security_group_ids": ["sg-endpoint"],
        }},
    }


def alarm_case(address):
    specs = {
        "aws_cloudwatch_metric_alarm.emr_idle[0]": ("scholarchain-course-emr-idle", "IsIdle", "Maximum", 2),
        "aws_cloudwatch_metric_alarm.emr_unhealthy[0]": ("scholarchain-course-emr-unhealthy-nodes", "YARNUnhealthyNodes", "Maximum", 1),
    }
    name, metric, statistic, periods = specs[address]
    return {
        "mode": "managed", "type": "aws_cloudwatch_metric_alarm",
        "change": {"actions": ["create"], "before": None, "replace_paths": [],
                   "after": {"alarm_name": name, "namespace": "AWS/ElasticMapReduce", "metric_name": metric,
                             "statistic": statistic, "period": 300, "evaluation_periods": periods,
                             "threshold": 1, "comparison_operator": "GreaterThanOrEqualToThreshold",
                             "treat_missing_data": "breaching", "actions_enabled": True, "region": REGION,
                             "alarm_actions": []},
                   "after_unknown": {"dimensions": True}},
    }


def alarm_plan(address):
    return {"configuration": {"root_module": {"resources": [{
        "address": address.removesuffix("[0]"),
        "expressions": {"dimensions": {"references": DIMENSION_REFS.copy()}},
    }]}}}


def s3_rule_case(address):
    group_refs = SG_REFS[address.removesuffix("[0]")]
    return {
        "mode": "managed", "type": "aws_vpc_security_group_egress_rule",
        "change": {"actions": ["create"], "before": None, "replace_paths": [],
                   "after": {"prefix_list_id": "pl-0123456789abcdef0", "ip_protocol": "tcp",
                             "from_port": 443, "to_port": 443, "cidr_ipv4": None, "cidr_ipv6": None,
                             "referenced_security_group_id": None, "region": REGION},
                   "after_unknown": {"security_group_id": True}},
    }


def s3_rule_plan(address):
    base = address.removesuffix("[0]")
    return {
        "planned_values": {"root_module": {"resources": [
            {"address": "aws_vpc_endpoint.s3", "type": "aws_vpc_endpoint", "values": {"prefix_list_id": "pl-0123456789abcdef0"}},
            {"address": "aws_security_group.emr_primary[0]", "type": "aws_security_group", "values": {}},
            {"address": "aws_security_group.emr_core[0]", "type": "aws_security_group", "values": {}},
        ]}},
        "configuration": {"root_module": {"resources": [{
            "address": base,
            "expressions": {"security_group_id": {"references": SG_REFS[base].copy()},
                            "prefix_list_id": {"references": PREFIX_REFS.copy()}},
        }]}},
    }


class ComputedBindingTests(unittest.TestCase):
    def test_exact_source_references_and_unknown_ids_are_accepted(self):
        self.assertTrue(approval._emr_cluster_config_proves_computed_bindings(computed_config_plan()))
        self.assertTrue(approval._emr_cluster_after_unknown_proves_computed_bindings(computed_change()))

    def test_each_required_configuration_reference_is_exact(self):
        for field in ("service_role", *EC2_REFS):
            with self.subTest(field=field):
                plan = computed_config_plan()
                expressions = plan["configuration"]["root_module"]["resources"][0]["expressions"]
                if field == "service_role":
                    expressions[field]["references"].pop()
                else:
                    expressions["ec2_attributes"][0][field]["references"].append("aws_iam_role.unrelated[0]")
                self.assertFalse(approval._emr_cluster_config_proves_computed_bindings(plan))

    def test_missing_or_duplicate_cluster_config_resource_rejects(self):
        for resources in ([], [*computed_config_plan()["configuration"]["root_module"]["resources"]] * 2):
            with self.subTest(count=len(resources)):
                plan = {"configuration": {"root_module": {"resources": resources}}}
                self.assertFalse(approval._emr_cluster_config_proves_computed_bindings(plan))

    def test_unknown_computed_values_require_all_exact_markers(self):
        change = unknown_change()
        for field in ("service_role", "instance_profile", "emr_managed_master_security_group",
                      "emr_managed_slave_security_group", "service_access_security_group", "subnet_ids"):
            with self.subTest(field=field):
                bad = computed_change()
                if field == "service_role":
                    bad["after_unknown"][field] = False
                else:
                    bad["after_unknown"]["ec2_attributes"][0].pop(field)
                self.assertFalse(approval._emr_cluster_after_unknown_proves_computed_bindings(bad))

    def test_unknown_shape_arity_and_nonlist_ec2_reject(self):
        for ec2 in ([], [{"instance_profile": True}] * 2, {"instance_profile": True}, None):
            with self.subTest(ec2=ec2):
                change = computed_change()
                change["after_unknown"]["ec2_attributes"] = ec2
                self.assertFalse(approval._emr_cluster_after_unknown_proves_computed_bindings(change))

    def test_nonnull_known_computed_value_cannot_be_hidden_by_unknown_marker(self):
        for field in ("service_role", "instance_profile", "emr_managed_master_security_group",
                      "emr_managed_slave_security_group", "service_access_security_group", "subnet_ids"):
            with self.subTest(field=field):
                change = computed_change()
                if field == "service_role":
                    change["after"][field] = "arn:aws:iam::123456789012:role/wrong"
                else:
                    change["after"]["ec2_attributes"][0][field] = "wrong-known-value"
                self.assertFalse(approval._emr_cluster_after_unknown_proves_computed_bindings(change))


class AvailabilityZoneEndpointTests(unittest.TestCase):
    def test_real_ohio_az_keys_keep_endpoint_subnet_ids_bound(self):
        resources = endpoint_resources()
        self.assertEqual(approval._verify_emr_first_endpoints(resources, REGION, ("sts",)),
                         ('aws_vpc_endpoint.interface["sts"]',))
        ids = set(resources['aws_vpc_endpoint.interface["sts"]']["values"]["subnet_ids"])
        self.assertEqual(ids, {resources['aws_subnet.app["us-east-2a"]']["values"]["id"],
                               resources['aws_subnet.app["us-east-2b"]']["values"]["id"]})

    def test_wrong_vpc_subnet_or_security_group_rejects(self):
        for field, value in (("vpc_id", "vpc-other"), ("subnet_ids", ["subnet-1", "subnet-other"]),
                             ("security_group_ids", ["sg-other"])):
            with self.subTest(field=field):
                resources = endpoint_resources()
                resources['aws_vpc_endpoint.interface["sts"]']["values"][field] = value
                with self.assertRaises(approval.Invalid):
                    approval._verify_emr_first_endpoints(resources, REGION, ("sts",))

        resources = endpoint_resources()
        resources['aws_subnet.app["us-east-2a"]']["values"]["availability_zone"] = "us-east-2b"
        with self.assertRaises(approval.Invalid):
            approval._verify_emr_first_endpoints(resources, REGION, ("sts",))

    def test_missing_extra_duplicate_or_wrong_az_subnets_reject(self):
        cases = (("us-east-2a",), ("us-east-2a", "us-east-2b", "us-east-2c"),
                 ("us-east-2a", "us-east-2a"), ("private-a", "us-east-2b"),
                 ("private-a", "private-b"), ("us-east-2c", "us-east-2d"))
        for azs in cases:
            with self.subTest(azs=azs):
                with self.assertRaises(approval.Invalid):
                    approval._verify_emr_first_endpoints(endpoint_resources(azs), REGION, ("sts",))


class ExactCreateRuleTests(unittest.TestCase):
    def test_only_two_cluster_scoped_alarm_creates_pass(self):
        for address in ("aws_cloudwatch_metric_alarm.emr_idle[0]", "aws_cloudwatch_metric_alarm.emr_unhealthy[0]"):
            with self.subTest(address=address):
                self.assertTrue(approval._verify_emr_alarm_create(alarm_case(address), address, alarm_plan(address), REGION))

    def test_alarm_neighbor_address_and_mutated_fields_or_reference_reject(self):
        address = "aws_cloudwatch_metric_alarm.emr_idle[0]"
        for mutate in (
            lambda row, plan: row.update(type="aws_cloudwatch_metric_alarm_copy"),
            lambda row, plan: row["change"].update(actions=["update"]),
            lambda row, plan: row["change"]["after"].update(threshold=2),
            lambda row, plan: row["change"]["after"].update(period=60),
            lambda row, plan: row["change"]["after"].update(dimensions={"JobFlowId": "forged"}),
            lambda row, plan: plan["configuration"]["root_module"]["resources"][0]["expressions"]["dimensions"].update(references=["aws_emr_cluster.other[0].id"]),
            lambda row, plan: row["change"]["after_unknown"].update(dimensions=False),
        ):
            row, plan = alarm_case(address), alarm_plan(address)
            mutate(row, plan)
            with self.assertRaises(approval.Invalid):
                approval._verify_emr_alarm_create(row, address, plan, REGION)
        self.assertFalse(approval._verify_emr_alarm_create(
            alarm_case(address), "aws_cloudwatch_metric_alarm.emr_cpu[0]", alarm_plan(address), REGION))

    def test_only_primary_and_core_https_s3_gateway_rules_pass(self):
        for address in ("aws_vpc_security_group_egress_rule.emr_s3_gateway[0]",
                        "aws_vpc_security_group_egress_rule.emr_core_s3_gateway[0]"):
            with self.subTest(address=address):
                self.assertTrue(approval._verify_emr_s3_egress_create(s3_rule_case(address), address, s3_rule_plan(address), REGION))

    def test_s3_gateway_neighbor_or_tampered_rule_and_references_reject(self):
        address = "aws_vpc_security_group_egress_rule.emr_s3_gateway[0]"
        for mutate in (
            lambda row, plan: row["change"]["after"].update(from_port=80),
            lambda row, plan: row["change"]["after"].update(to_port=444),
            lambda row, plan: row["change"]["after"].update(prefix_list_id="pl-other"),
            lambda row, plan: row["change"]["after"].update(security_group_id="sg-forged"),
            lambda row, plan: row["change"]["after_unknown"].update(security_group_id=False),
            lambda row, plan: plan["configuration"]["root_module"]["resources"][0]["expressions"]["security_group_id"].update(references=["aws_security_group.other[0].id"]),
            lambda row, plan: plan["configuration"]["root_module"]["resources"][0]["expressions"]["prefix_list_id"].update(references=["aws_vpc_endpoint.interface[\"s3\"]"]),
        ):
            row, plan = s3_rule_case(address), s3_rule_plan(address)
            mutate(row, plan)
            with self.assertRaises(approval.Invalid):
                approval._verify_emr_s3_egress_create(row, address, plan, REGION)

    def test_arbitrary_s3_rule_address_is_not_allowed(self):
        row = s3_rule_case("aws_vpc_security_group_egress_rule.emr_s3_gateway[0]")
        self.assertFalse(approval._verify_emr_s3_egress_create(
            row, "aws_vpc_security_group_egress_rule.emr_open_egress[0]", s3_rule_plan("aws_vpc_security_group_egress_rule.emr_s3_gateway[0]"), REGION))

    def prepare_full_emr_first_fixture(self, injected_row=None, add_extra_unknown=False,
                                       keep_descriptor_plan_hash=False):
        """Rebase the maintained synthetic fixture to source-bound Ohio subnet keys."""
        repo = next((parent for parent in Path(__file__).resolve().parents
                     if (parent / "scripts" / "phase12" / "tests" / "test_emr_only_stage.py").is_file()), None)
        if repo is None:
            raise RuntimeError("cannot locate maintained EMR stage test fixture from this test layout")
        prior_fixture = repo / "scripts" / "phase12" / "tests" / "test_emr_only_stage.py"
        spec = importlib.util.spec_from_file_location("prior_emr_stage_fixture", prior_fixture)
        fixture = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(fixture)
        # Reuse its established full EMR-first plan builder, but route all checks
        # through the isolated production candidate loaded above.
        fixture.approval = approval
        case = fixture.EmrOnlyTests("test_emr_first_exact_seven_endpoints_optional_budget_and_graph_lock")
        case.setUp()
        original_save = case.save

        def save_rebased_fixture():
            original_save()
            subnet_keys = {
                'aws_subnet.app["private-a"]': 'aws_subnet.app["us-east-2a"]',
                'aws_subnet.app["private-b"]': 'aws_subnet.app["us-east-2b"]',
            }
            rows = case.plan["planned_values"]["root_module"]["resources"]
            for row in rows:
                if row.get("address") in subnet_keys:
                    old_key = row["address"]
                    az = "us-east-2a" if old_key.endswith('"private-a"]') else "us-east-2b"
                    row["address"] = subnet_keys[old_key]
                    row["values"]["availability_zone"] = az
            # Add the same key/value pins if the maintained fixture already uses
            # Ohio keys but has not yet copied the provider-computed AZ field.
            for row in rows:
                address = row.get("address")
                if address in ('aws_subnet.app["us-east-2a"]', 'aws_subnet.app["us-east-2b"]'):
                    row.setdefault("values", {})["availability_zone"] = (
                        "us-east-2a" if address.endswith('"us-east-2a"]') else "us-east-2b")
            if injected_row is not None:
                case.plan["resource_changes"].append(injected_row)
            if add_extra_unknown:
                cluster_change = next(row["change"] for row in case.plan["resource_changes"]
                                      if row.get("address") == "aws_emr_cluster.main[0]")
                cluster_change.setdefault("after_unknown", {})["ebs_root_volume_size"] = True
            case.path.write_text(json.dumps(case.plan))
            if not keep_descriptor_plan_hash:
                case.manifest["plan_json_sha256"] = approval.sha(case.path)

        case.save = save_rebased_fixture
        return case

    def assert_full_emr_first_action_rejected(self, injected_row):
        case = self.prepare_full_emr_first_fixture(injected_row=injected_row)
        try:
            with self.assertRaises(approval.Invalid):
                case.test_emr_first_exact_seven_endpoints_optional_budget_and_graph_lock()
        finally:
            case.tearDown()

    def test_full_source_fixture_accepts_exact_emr_first_action_inventory(self):
        case = self.prepare_full_emr_first_fixture()
        try:
            case.test_emr_first_exact_seven_endpoints_optional_budget_and_graph_lock()
        finally:
            case.tearDown()

    def test_full_verifier_rejects_plan_with_unbound_extra_unknown_marker(self):
        """The old descriptor remains tied to its original serialized plan bytes."""
        case = self.prepare_full_emr_first_fixture(add_extra_unknown=True, keep_descriptor_plan_hash=True)
        try:
            with self.assertRaisesRegex(approval.Invalid, "descriptor plan/source/target binding mismatch"):
                case.test_emr_first_exact_seven_endpoints_optional_budget_and_graph_lock()
        finally:
            case.tearDown()

    @staticmethod
    def injected_sg_action(address, actions, kind="aws_vpc_security_group_egress_rule"):
        return {"address": address, "mode": "managed", "type": kind,
                "change": {"actions": actions, "before": None, "after": {"ip_protocol": "tcp"},
                           "after_unknown": {"security_group_id": True}, "replace_paths": []}}

    def test_full_action_loop_rejects_neighbor_and_noncreate_exact_sg_rules(self):
        cases = (
            self.injected_sg_action("aws_vpc_security_group_egress_rule.emr_open_egress[0]", ["create"]),
            self.injected_sg_action("aws_vpc_security_group_egress_rule.emr_s3_gateway[0]", ["update"]),
            self.injected_sg_action("aws_vpc_security_group_egress_rule.emr_core_s3_gateway[0]", ["delete"]),
            self.injected_sg_action("aws_vpc_security_group_egress_rule.emr_s3_gateway[0]", ["delete", "create"]),
            self.injected_sg_action("aws_vpc_security_group_egress_rule.emr_s3_gateway[0]", ["create"],
                                    kind="aws_vpc_security_group_ingress_rule"),
        )
        for row in cases:
            with self.subTest(address=row["address"], actions=row["change"]["actions"], kind=row["type"]):
                self.assert_full_emr_first_action_rejected(row)


if __name__ == "__main__":
    unittest.main(verbosity=2)

