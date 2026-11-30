import importlib.util
from pathlib import Path
import unittest


ROOT = Path(__file__).resolve().parents[3]
SPEC = importlib.util.spec_from_file_location("fleet_contract_approval", ROOT / "scripts" / "phase12" / "approval.py")
approval = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(approval)


def _resources():
    return {
        "aws_iam_role.emr_ec2[0]": {"values": {"arn": "arn:aws:iam::001531385091:role/node"}},
        "aws_iam_instance_profile.emr[0]": {"values": {"arn": "arn:aws:iam::001531385091:instance-profile/node"}},
        "aws_kms_key.data": {"values": {"arn": "arn:aws:kms:us-east-2:001531385091:key/test"}},
        "aws_emr_cluster.main[0]": {"values": {"ec2_attributes": [{"subnet_id": "subnet-abc"}]}},
        'aws_subnet.data["us-east-2a"]': {"values": {"id": "subnet-abc"}},
        'aws_subnet.data["us-east-2b"]': {"values": {"id": "subnet-def"}},
        "aws_security_group.emr_primary[0]": {"values": {"id": "sg-aaa"}},
        "aws_security_group.emr_core[0]": {"values": {"id": "sg-bbb"}},
        "aws_security_group.emr_service_access[0]": {"values": {"id": "sg-ccc"}},
    }


def _new_policy():
    resources = _resources()
    return approval._add_exact_managed_network_statement(
        approval._expected_emr_service_policy(resources, "001531385091", "us-east-2", True,
                                              managed_network=True, fleet_contract=True),
        resources, "001531385091", "us-east-2")


class FleetContractTests(unittest.TestCase):
    def test_fleet_resource_is_account_region_scoped_without_request_tag(self):
        policy = _new_policy()
        rows = {row["Sid"]: row for row in policy["Statement"]}
        fleet = rows["CreateOnDemandFleetInAccountRegion"]
        self.assertEqual(fleet["Resource"], "arn:aws:ec2:us-east-2:001531385091:fleet/*")
        self.assertEqual(fleet["Condition"]["StringEquals"], {"aws:RequestedRegion": "us-east-2"})
        self.assertEqual(rows["LaunchOnDemandInstancesAndVolumesWithEmrRequestTag"]["Condition"]["StringEquals"][
            "aws:RequestTag/for-use-with-amazon-emr-managed-policies"], "true")

    def test_six_finite_describes_remain_region_guarded(self):
        actions = {row["Sid"]: row for row in _new_policy()["Statement"]}[
            "DescribeRegionalProvisioningResources"]
        self.assertTrue({
            "ec2:DescribeInstanceTypeOfferings", "ec2:DescribeCapacityReservations", "ec2:DescribeDhcpOptions",
            "ec2:DescribePlacementGroups", "ec2:DescribeVolumes", "ec2:DescribeVolumeStatus",
        }.issubset(set(actions["Action"])))
        self.assertEqual(actions["Resource"], "*")
        self.assertEqual(actions["Condition"]["StringEquals"], {"aws:RequestedRegion": "us-east-2"})

    def test_create_and_existing_resource_tagging_have_distinct_conditions(self):
        rows = {row["Sid"]: row for row in _new_policy()["Statement"]}
        create = rows["CreateTagsDuringSupportedProvisioning"]
        existing = rows["TagExistingEmrManagedResources"]
        self.assertEqual(create["Condition"]["StringEquals"], {
            "aws:RequestedRegion": "us-east-2",
            "ec2:CreateAction": ["RunInstances", "CreateFleet", "CreateLaunchTemplate", "CreateNetworkInterface"],
        })
        self.assertEqual(existing["Resource"], create["Resource"])
        self.assertEqual(existing["Condition"]["StringEquals"], {
            "aws:RequestedRegion": "us-east-2",
            "aws:ResourceTag/for-use-with-amazon-emr-managed-policies": "true",
        })

    def test_new_policy_is_not_accepted_outside_exact_account_or_region(self):
        resources = _resources()
        before = approval._add_exact_managed_network_statement(
            approval._expected_emr_service_policy(resources, "001531385091", "us-east-2", True, managed_network=True),
            resources, "001531385091", "us-east-2")
        after = _new_policy()
        row = {"address": "aws_iam_role_policy.emr_service[0]", "type": "aws_iam_role_policy", "mode": "managed",
               "change": {"actions": ["update"], "before": {"name": "scholarchain-course-emr-provisioning",
               "role": "service-role", "policy": __import__("json").dumps(before)},
               "after": {"name": "scholarchain-course-emr-provisioning", "role": "service-role",
               "policy": __import__("json").dumps(after)}, "replace_paths": []}}
        resources["aws_iam_role.emr_service[0]"] = {"values": {"id": "service-role"}}
        self.assertTrue(approval._emr_service_policy_update_allowed(row, resources, "001531385091", "us-east-2"))
        self.assertFalse(approval._emr_service_policy_update_allowed(row, resources, "999999999999", "us-east-2"))
        self.assertFalse(approval._emr_service_policy_update_allowed(row, resources, "001531385091", "us-west-2"))


if __name__ == "__main__":
    unittest.main()
