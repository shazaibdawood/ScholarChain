import importlib.util
from pathlib import Path
import unittest


ROOT = Path(__file__).resolve().parents[3]
SPEC = importlib.util.spec_from_file_location("approval_under_test", ROOT / "scripts" / "phase12" / "approval.py")
approval = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(approval)


TAG = "for-use-with-amazon-emr-managed-policies"
SUBNET_ADDR = 'aws_subnet.data["us-east-2a"]'
SG_ADDRS = ("aws_security_group.emr_primary[0]", "aws_security_group.emr_core[0]",
            "aws_security_group.emr_service_access[0]")


def _resources(tagged=True):
    tag_map = {"Project": "scholarchain"}
    if tagged:
        tag_map[TAG] = "true"
    resources = {
        "aws_emr_cluster.main[0]": {"type": "aws_emr_cluster", "values": {
            "tags": {TAG: "true"}, "ec2_attributes": [{"subnet_id": "subnet-a1"}]}},
        SUBNET_ADDR: {"type": "aws_subnet", "values": {"id": "subnet-a1", "tags": dict(tag_map)}},
    }
    for address, suffix in zip(SG_ADDRS, ("a", "b", "c")):
        resources[address] = {"type": "aws_security_group", "values": {
            "id": "sg-" + suffix, "tags": dict(tag_map)}}
    return resources


class ManagedTagGuardTests(unittest.TestCase):
    def test_selected_network_requires_tag_on_all_four_rows(self):
        approval._verify_emr_managed_network_tags(_resources())

    def test_missing_tag_on_one_security_group_refuses(self):
        resources = _resources()
        resources[SG_ADDRS[1]]["values"]["tags"].pop(TAG)
        with self.assertRaises(approval.Invalid):
            approval._verify_emr_managed_network_tags(resources)

    def test_wrong_selected_subnet_tag_refuses(self):
        resources = _resources()
        resources[SUBNET_ADDR]["values"]["tags"][TAG] = "false"
        with self.assertRaises(approval.Invalid):
            approval._verify_emr_managed_network_tags(resources)

    def test_exact_tag_only_selected_subnet_update_passes(self):
        resources = _resources(tagged=False)
        before_tags = {"Project": "scholarchain"}
        after_tags = {**before_tags, TAG: "true"}
        row = {"mode": "managed", "type": "aws_subnet", "address": SUBNET_ADDR,
               "change": {"actions": ["update"], "replace_paths": [], "after_unknown": {},
                          "before": {"id": "subnet-a1", "tags": before_tags, "tags_all": before_tags,
                                     "cidr_block": "10.0.0.0/20"},
                          "after": {"id": "subnet-a1", "tags": after_tags,
                                    "tags_all": after_tags, "cidr_block": "10.0.0.0/20"}}}
        self.assertTrue(approval._emr_managed_tag_update_allowed(row, resources))

    def test_foreign_subnet_update_refuses(self):
        resources = _resources(tagged=False)
        row = {"mode": "managed", "type": "aws_subnet", "address": 'aws_subnet.data["us-east-2b"]',
               "change": {"actions": ["update"], "replace_paths": [], "after_unknown": {},
                          "before": {"id": "subnet-b2", "tags": {"Project": "scholarchain"}},
                          "after": {"id": "subnet-b2", "tags": {"Project": "scholarchain", TAG: "true"}}}}
        self.assertFalse(approval._emr_managed_tag_update_allowed(row, resources))

    def test_unknown_resource_id_refuses(self):
        resources = _resources(tagged=False)
        row = {"mode": "managed", "type": "aws_subnet", "address": SUBNET_ADDR,
               "change": {"actions": ["update"], "replace_paths": [], "after_unknown": {},
                          "before": {"id": None, "tags": {"Project": "scholarchain"}},
                          "after": {"id": None, "tags": {"Project": "scholarchain", TAG: "true"}}}}
        self.assertFalse(approval._emr_managed_tag_update_allowed(row, resources))

    def test_non_tag_drift_refuses(self):
        resources = _resources(tagged=False)
        row = {"mode": "managed", "type": "aws_subnet", "address": SUBNET_ADDR,
               "change": {"actions": ["update"], "replace_paths": [], "after_unknown": {},
                          "before": {"id": "subnet-a1", "tags": {"Project": "scholarchain"}, "map_public_ip_on_launch": False},
                          "after": {"id": "subnet-a1", "tags": {"Project": "scholarchain", TAG: "true"}, "map_public_ip_on_launch": True}}}
        self.assertFalse(approval._emr_managed_tag_update_allowed(row, resources))

    def test_policy_matches_emr_tagged_network_resource_cells(self):
        resources = _resources()
        resources.update({
            "aws_iam_role.emr_ec2[0]": {"values": {"arn": "arn:aws:iam::001531385091:role/node"}},
            "aws_iam_instance_profile.emr[0]": {"values": {"arn": "arn:aws:iam::001531385091:instance-profile/node"}},
            "aws_kms_key.data": {"values": {"arn": "arn:aws:kms:us-east-2:001531385091:key/test"}},
        })
        base = approval._expected_emr_service_policy(resources, "001531385091", "us-east-2", updated=True)
        expected = approval._add_exact_managed_network_statement(
            approval._expected_emr_service_policy(resources, "001531385091", "us-east-2", updated=True,
                                                  managed_network=True),
            resources, "001531385091", "us-east-2")
        by_sid = {row["Sid"]: row for row in expected["Statement"]}
        self.assertEqual(by_sid["CreateInExactEmrTaggedNetwork"]["Resource"], [
            "arn:aws:ec2:us-east-2:001531385091:subnet/subnet-a1",
            "arn:aws:ec2:us-east-2:001531385091:security-group/sg-a",
            "arn:aws:ec2:us-east-2:001531385091:security-group/sg-b",
            "arn:aws:ec2:us-east-2:001531385091:security-group/sg-c",
        ])
        self.assertEqual(by_sid["CreateInExactEmrTaggedNetwork"]["Condition"]["StringEquals"][
            "aws:ResourceTag/for-use-with-amazon-emr-managed-policies"], "true")
        regional = by_sid["CreateFleetOnExactConfiguredNetworkAndRegionalImages"]
        self.assertEqual(regional["Resource"], ["arn:aws:ec2:us-east-2:001531385091:network-interface/*",
                                                 "arn:aws:ec2:us-east-2::image/ami-*"])
        self.assertEqual([row["Sid"] for row in base["Statement"]].count("CreateInExactEmrTaggedNetwork"), 0)


if __name__ == "__main__":
    unittest.main()
