"""Focused zero-cloud regressions for the EMR role/API and raw loader binding.

Run with explicit roots, for example:
  EMR_ROLE_RAW_INPUT_SOURCE_ROOT=<candidate-root>
  EMR_ROLE_RAW_INPUT_REFERENCE_ROOT=<clean-reference-root>

All plans/policies created here are synthetic and confer no apply authority.
"""
from __future__ import annotations

import hashlib
import importlib.util
import json
import os
from pathlib import Path
import shutil
import tempfile
import unittest


SOURCE_ROOT_TEXT = os.environ.get("EMR_ROLE_RAW_INPUT_SOURCE_ROOT")
REFERENCE_ROOT_TEXT = os.environ.get("EMR_ROLE_RAW_INPUT_REFERENCE_ROOT")
if not SOURCE_ROOT_TEXT or not REFERENCE_ROOT_TEXT:
    raise RuntimeError("explicit EMR_ROLE_RAW_INPUT_SOURCE_ROOT and EMR_ROLE_RAW_INPUT_REFERENCE_ROOT are required")
SOURCE_ROOT = Path(SOURCE_ROOT_TEXT).resolve(strict=True)
REFERENCE_ROOT = Path(REFERENCE_ROOT_TEXT).resolve(strict=True)


def _load(name: str, path: Path):
    spec = importlib.util.spec_from_file_location(name, path)
    if spec is None or spec.loader is None:
        raise RuntimeError(f"cannot import explicit test input: {path}")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


APPROVAL = _load("candidate_approval_raw_input_test", SOURCE_ROOT / "scripts/phase12/approval.py")
WINDOWS_PLAN = _load("candidate_windows_plan_raw_input_test", SOURCE_ROOT / "scripts/phase12/windows-plan.py")
FIXTURE = _load("reference_emr_only_fixture_raw_input_test",
                REFERENCE_ROOT / "scripts/phase12/tests/test_emr_only_stage.py")


ACCOUNT = "123456789012"
REGION = "us-east-2"
ROLE_ID = "scholarchain-course-emr-service"
SUBNET_ID = "subnet-12345678"
SG_IDS = ("sg-12345678", "sg-12345679", "sg-12345680")
NEW_ACTIONS = {
    "DescribeRegionalProvisioningResources": (
        "ec2:DescribeAccountAttributes", "ec2:DescribeNetworkInterfaces", "ec2:DescribeNetworkAcls"),
    "CreateFleetFromEmrTaggedLaunchTemplate": (
        "ec2:CreateLaunchTemplateVersion", "ec2:RunInstances"),
    "CreateFleetOnExactConfiguredNetworkAndRegionalImages": ("ec2:RunInstances",),
}
OLD_ACTIONS = {
    "DescribeRegionalProvisioningResources": [
        "ec2:DescribeAvailabilityZones", "ec2:DescribeInstances", "ec2:DescribeImages",
        "ec2:DescribeKeyPairs", "ec2:DescribeSubnets", "ec2:DescribeSecurityGroups",
        "ec2:DescribeRouteTables", "ec2:DescribeVpcAttribute", "ec2:DescribeVpcs",
        "ec2:DescribeInternetGateways", "ec2:DescribeNatGateways", "ec2:DescribeVpcEndpoints",
        "ec2:DescribeTags", "ec2:DescribeLaunchTemplates", "ec2:DescribeInstanceTypes"],
    "CreateFleetFromEmrTaggedLaunchTemplate": ["ec2:CreateFleet"],
    "CreateFleetOnExactConfiguredNetworkAndRegionalImages": ["ec2:CreateFleet"],
}


def _policy_and_rows():
    net_resources = [
        f"arn:aws:ec2:{REGION}:{ACCOUNT}:network-interface/*",
        f"arn:aws:ec2:{REGION}::image/ami-*",
        f"arn:aws:ec2:{REGION}:{ACCOUNT}:subnet/{SUBNET_ID}",
        *(f"arn:aws:ec2:{REGION}:{ACCOUNT}:security-group/{sg}" for sg in SG_IDS),
    ]
    resources = {
        "aws_iam_role.emr_service[0]": {"values": {"id": ROLE_ID}},
        "aws_iam_role.emr_ec2[0]": {"values": {"arn": f"arn:aws:iam::{ACCOUNT}:role/emr-node"}},
        "aws_iam_instance_profile.emr[0]": {"values": {"arn": f"arn:aws:iam::{ACCOUNT}:instance-profile/emr-node"}},
        "aws_kms_key.data": {"values": {"arn": f"arn:aws:kms:{REGION}:{ACCOUNT}:key/test-key"}},
        "aws_emr_cluster.main[0]": {"values": {"ec2_attributes": [{"subnet_id": SUBNET_ID}]}},
        'aws_subnet.data["us-east-2a"]': {"values": {"id": SUBNET_ID}},
        'aws_subnet.data["us-east-2b"]': {"values": {"id": "subnet-87654321"}},
        "aws_security_group.emr_primary[0]": {"values": {"id": SG_IDS[0]}},
        "aws_security_group.emr_core[0]": {"values": {"id": SG_IDS[1]}},
        "aws_security_group.emr_service_access[0]": {"values": {"id": SG_IDS[2]}},
    }
    # Obtain the exact source contract's before/after policy shapes, then exercise
    # its update validator against adversarial mutations of those shapes.
    baseline = APPROVAL._expected_emr_service_policy(resources, ACCOUNT, REGION, updated=False)
    updated = APPROVAL._expected_emr_service_policy(resources, ACCOUNT, REGION, updated=True)
    change = {"actions": ["update"], "replace_paths": [], "after_unknown": {},
              "before": {"name": "scholarchain-course-emr-provisioning", "role": ROLE_ID,
                         "policy": json.dumps(baseline, separators=(",", ":"))},
              "after": {"name": "scholarchain-course-emr-provisioning", "role": ROLE_ID,
                        "policy": json.dumps(updated, separators=(",", ":"))}}
    row = {"address": "aws_iam_role_policy.emr_service[0]", "type": "aws_iam_role_policy",
           "mode": "managed", "change": change}
    return row, resources, baseline, updated


class ServiceRolePolicyTests(unittest.TestCase):
    def setUp(self):
        self.row, self.resources, self.baseline, self.updated = _policy_and_rows()

    def test_positive_exact_additions_and_network_scope(self):
        self.assertTrue(APPROVAL._emr_service_policy_update_allowed(
            self.row, self.resources, ACCOUNT, REGION))
        before = json.loads(self.row["change"]["before"]["policy"])
        before_by_sid = {row["Sid"]: row for row in before["Statement"]}
        # The unchanged deployed policy stores these single actions as scalars;
        # the approved post-update policy stores each expanded action set as a list.
        self.assertEqual(before_by_sid["CreateFleetFromEmrTaggedLaunchTemplate"]["Action"],
                         "ec2:CreateFleet")
        self.assertEqual(before_by_sid["CreateFleetOnExactConfiguredNetworkAndRegionalImages"]["Action"],
                         "ec2:CreateFleet")
        statements = {row["Sid"]: row for row in self.updated["Statement"]}
        self.assertIsInstance(statements["CreateFleetFromEmrTaggedLaunchTemplate"]["Action"], list)
        self.assertIsInstance(statements["CreateFleetOnExactConfiguredNetworkAndRegionalImages"]["Action"], list)
        self.assertEqual(statements["DescribeRegionalProvisioningResources"]["Action"][-3:],
                         list(NEW_ACTIONS["DescribeRegionalProvisioningResources"]))
        self.assertEqual(statements["CreateFleetFromEmrTaggedLaunchTemplate"]["Action"][-2:],
                         list(NEW_ACTIONS["CreateFleetFromEmrTaggedLaunchTemplate"]))
        self.assertEqual(statements["CreateFleetOnExactConfiguredNetworkAndRegionalImages"]["Action"][-1:],
                         ["ec2:RunInstances"])
        self.assertEqual(statements["CreateFleetOnExactConfiguredNetworkAndRegionalImages"]["Resource"],
                         [f"arn:aws:ec2:{REGION}:{ACCOUNT}:network-interface/*",
                          f"arn:aws:ec2:{REGION}::image/ami-*",
                          f"arn:aws:ec2:{REGION}:{ACCOUNT}:subnet/{SUBNET_ID}",
                          *(f"arn:aws:ec2:{REGION}:{ACCOUNT}:security-group/{sg}" for sg in SG_IDS)])

    def test_refuse_noncanonical_before_action_shape(self):
        before = json.loads(self.row["change"]["before"]["policy"])
        statement = next(row for row in before["Statement"]
                         if row.get("Sid") == "CreateFleetFromEmrTaggedLaunchTemplate")
        statement["Action"] = ["ec2:CreateFleet"]
        self.row["change"]["before"]["policy"] = json.dumps(before, separators=(",", ":"))
        self.assertFalse(APPROVAL._emr_service_policy_update_allowed(
            self.row, self.resources, ACCOUNT, REGION))

    def _replace_after_policy(self, mutate):
        after = json.loads(self.row["change"]["after"]["policy"])
        mutate(after)
        self.row["change"]["after"]["policy"] = json.dumps(after, separators=(",", ":"))
        return APPROVAL._emr_service_policy_update_allowed(self.row, self.resources, ACCOUNT, REGION)

    def test_refuse_missing_or_unrelated_api_action(self):
        self.assertFalse(self._replace_after_policy(
            lambda doc: doc["Statement"][0]["Action"].remove("ec2:DescribeNetworkAcls")))

        def add_unrelated(doc):
            doc["Statement"][0]["Action"].append("ec2:CreateInternetGateway")
        self.assertFalse(self._replace_after_policy(add_unrelated))

    def test_refuse_wrong_region_tag_or_resource_cell(self):
        def wrong_region(doc):
            doc["Statement"][0]["Condition"]["StringEquals"]["aws:RequestedRegion"] = "us-west-2"
        self.assertFalse(self._replace_after_policy(wrong_region))

        def wrong_tag(doc):
            statement = next(row for row in doc["Statement"]
                             if row.get("Sid") == "CreateFleetFromEmrTaggedLaunchTemplate")
            statement["Condition"]["StringEquals"][
                "aws:ResourceTag/for-use-with-amazon-emr-managed-policies"] = "false"
        self.assertFalse(self._replace_after_policy(wrong_tag))

        def broad_network(doc):
            statement = next(row for row in doc["Statement"]
                             if row.get("Sid") == "CreateFleetOnExactConfiguredNetworkAndRegionalImages")
            statement["Resource"] = "*"
        self.assertFalse(self._replace_after_policy(broad_network))

    def test_refuse_wrong_bound_account_region_role_or_resource_address(self):
        self.assertFalse(APPROVAL._emr_service_policy_update_allowed(
            self.row, self.resources, ACCOUNT, "us-west-2"))
        self.assertFalse(APPROVAL._emr_service_policy_update_allowed(
            self.row, self.resources, "000000000000", REGION))
        wrong_role = json.loads(json.dumps(self.resources))
        wrong_role["aws_iam_role.emr_service[0]"]["values"]["id"] = "other-role"
        self.assertFalse(APPROVAL._emr_service_policy_update_allowed(
            self.row, wrong_role, ACCOUNT, REGION))
        wrong_address = json.loads(json.dumps(self.row))
        wrong_address["address"] = "aws_iam_policy.unrelated"
        self.assertFalse(APPROVAL._emr_service_policy_update_allowed(
            wrong_address, self.resources, ACCOUNT, REGION))

    def test_selected_subnet_is_bound_across_two_az_resources_independent_of_order(self):
        # The actual module plans both Ohio AZ subnets; policy scope must use the
        # selected cluster subnet, not whichever subnet row happens to appear first.
        reversed_resources = dict(reversed(list(self.resources.items())))
        self.assertTrue(APPROVAL._emr_service_policy_update_allowed(
            self.row, reversed_resources, ACCOUNT, REGION))

    def test_endpoint_must_remain_an_exact_noop(self):
        before_after = {"service_name": "com.amazonaws.us-east-2.sts", "vpc_id": "vpc-current",
                        "vpc_endpoint_type": "Interface", "private_dns_enabled": True,
                        "subnet_ids": ["subnet-a", "subnet-b"], "security_group_ids": ["sg-endpoint"]}
        row = {"address": 'aws_vpc_endpoint.interface["sts"]', "type": "aws_vpc_endpoint",
               "mode": "managed", "change": {"actions": ["no-op"], "before": before_after,
                                                  "after": json.loads(json.dumps(before_after)),
                                                  "replace_paths": [], "after_unknown": {}}}
        self.assertTrue(APPROVAL._is_exact_retained_sts_noop(row))
        row["change"]["actions"] = ["update"]
        self.assertFalse(APPROVAL._is_exact_retained_sts_noop(row))
        row["change"]["actions"] = ["no-op"]
        row["change"]["after"]["policy"] = "changed"
        self.assertFalse(APPROVAL._is_exact_retained_sts_noop(row))


class RawLoaderBindingTests(unittest.TestCase):
    def _make_root(self, root: Path, *, loader=True):
        tf_root = root / "infra/terraform/phase12-local-20261118"
        tf_root.mkdir(parents=True)
        (tf_root / "emr.tf").write_bytes((SOURCE_ROOT / "infra/terraform/phase12-local-20261118/emr.tf").read_bytes())
        dependency = root / "scripts/phase14/private_loader_bootstrap.py"
        dependency.parent.mkdir(parents=True)
        if loader:
            shutil.copyfile(SOURCE_ROOT / "scripts/phase14/private_loader_bootstrap.py", dependency)
        return tf_root, dependency

    def test_hash_implementations_agree_and_raw_eol_change_is_bound(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            tf_root, dependency = self._make_root(root)
            first_approval = APPROVAL.config_hash(tf_root)
            first_plan = WINDOWS_PLAN._configuration_hash(tf_root)
            self.assertEqual(first_approval, first_plan)

            raw = dependency.read_bytes()
            changed = raw.replace(b"\r\n", b"\n") if b"\r\n" in raw else raw.replace(b"\n", b"\r\n")
            self.assertNotEqual(raw, changed, "test input must exercise a raw EOL-only change")
            dependency.write_bytes(changed)
            second_approval = APPROVAL.config_hash(tf_root)
            second_plan = WINDOWS_PLAN._configuration_hash(tf_root)
            self.assertEqual(second_approval, second_plan)
            self.assertNotEqual(first_approval, second_approval)

    def test_missing_loader_dependency_is_refused_by_both_hashers(self):
        with tempfile.TemporaryDirectory() as temporary:
            tf_root, _ = self._make_root(Path(temporary), loader=False)
            with self.assertRaises(Exception):
                APPROVAL.config_hash(tf_root)
            with self.assertRaises(Exception):
                WINDOWS_PLAN._configuration_hash(tf_root)

    def test_symlinked_loader_dependency_is_refused(self):
        with tempfile.TemporaryDirectory() as temporary, tempfile.TemporaryDirectory() as outside:
            tf_root, dependency = self._make_root(Path(temporary), loader=False)
            target = Path(outside) / "private_loader_bootstrap.py"
            shutil.copyfile(SOURCE_ROOT / "scripts/phase14/private_loader_bootstrap.py", target)
            try:
                dependency.symlink_to(target)
            except (OSError, NotImplementedError) as error:
                self.skipTest(f"symlink creation unavailable in this Windows context: {error}")
            with self.assertRaises(Exception):
                APPROVAL.config_hash(tf_root)
            with self.assertRaises(Exception):
                WINDOWS_PLAN._configuration_hash(tf_root)


if __name__ == "__main__":
    unittest.main(verbosity=2)
