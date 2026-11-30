from __future__ import annotations
import importlib.util
import hashlib
import json
from pathlib import Path
import tempfile
import unittest

BASE = Path(__file__).resolve().parents[1]
def load(name, path):
    spec = importlib.util.spec_from_file_location(name, path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod

approval = load("candidate_approval", BASE / "approval.py")
planner = load("candidate_windows_plan", BASE / "windows-plan.py")
cleanup = load("candidate_cleanup", BASE.parent.parent / "scripts" / "phase15" / "emr_ephemeral_cleanup.py")

class CandidateRepairTests(unittest.TestCase):
    def test_policy_update_is_exact_allowlisted_delta(self):
        role_id="scholarchain-course-emr-service"
        resources={
            "aws_iam_role.emr_service[0]":{"type":"aws_iam_role","values":{"id":role_id}},
            "aws_iam_role.emr_ec2[0]":{"type":"aws_iam_role","values":{"id":"node-role","arn":"arn:aws:iam::001531385091:role/node"}},
            "aws_iam_instance_profile.emr[0]":{"type":"aws_iam_instance_profile","values":{"arn":"arn:aws:iam::001531385091:instance-profile/nodes"}},
            "aws_kms_key.data":{"type":"aws_kms_key","values":{"arn":"arn:aws:kms:us-east-2:001531385091:key/00000000-0000-0000-0000-000000000001"}},
            'aws_subnet.data["us-east-2a"]':{"type":"aws_subnet","values":{"id":"subnet-abc"}},
            'aws_subnet.data["us-east-2b"]':{"type":"aws_subnet","values":{"id":"subnet-def"}},
            "aws_emr_cluster.main[0]":{"type":"aws_emr_cluster","values":{"ec2_attributes":[{"subnet_id":"subnet-abc"}]}},
            "aws_security_group.emr_primary[0]":{"type":"aws_security_group","values":{"id":"sg-aaa"}},
            "aws_security_group.emr_core[0]":{"type":"aws_security_group","values":{"id":"sg-bbb"}},
            "aws_security_group.emr_service_access[0]":{"type":"aws_security_group","values":{"id":"sg-ccc"}},
        }
        old=approval._add_exact_managed_network_statement(
            approval._expected_emr_service_policy(resources,"001531385091","us-east-2",True,managed_network=True),
            resources,"001531385091","us-east-2")
        new=approval._add_exact_managed_network_statement(
            approval._expected_emr_service_policy(resources,"001531385091","us-east-2",True,managed_network=True,fleet_contract=True),
            resources,"001531385091","us-east-2")
        old_by_sid={item["Sid"]:item for item in old["Statement"]}
        new_by_sid={item["Sid"]:item for item in new["Statement"]}
        self.assertIn("aws:RequestTag/for-use-with-amazon-emr-managed-policies", old_by_sid["CreateOnDemandFleetWithEmrRequestTag"]["Condition"]["StringEquals"])
        self.assertNotIn("aws:RequestTag/for-use-with-amazon-emr-managed-policies", new_by_sid["CreateOnDemandFleetInAccountRegion"]["Condition"]["StringEquals"])
        self.assertEqual(set(new_by_sid["DescribeRegionalProvisioningResources"]["Action"])-set(old_by_sid["DescribeRegionalProvisioningResources"]["Action"]), {
            "ec2:DescribeInstanceTypeOfferings", "ec2:DescribeCapacityReservations", "ec2:DescribeDhcpOptions",
            "ec2:DescribePlacementGroups", "ec2:DescribeVolumes", "ec2:DescribeVolumeStatus"})
        self.assertNotIn("aws:RequestTag/for-use-with-amazon-emr-managed-policies", new_by_sid["CreateTagsDuringSupportedProvisioning"]["Condition"]["StringEquals"])
        self.assertEqual(new_by_sid["TagExistingEmrManagedResources"]["Condition"]["StringEquals"]["aws:ResourceTag/for-use-with-amazon-emr-managed-policies"],"true")
        row={"address":"aws_iam_role_policy.emr_service[0]","type":"aws_iam_role_policy","mode":"managed","change":{"actions":["update"],"before":{"name":"scholarchain-course-emr-provisioning","role":role_id,"policy":json.dumps(old)},"after":{"name":"scholarchain-course-emr-provisioning","role":role_id,"policy":json.dumps(new)},"replace_paths":[]}}
        self.assertTrue(approval._emr_service_policy_update_allowed(row, resources, "001531385091", "us-east-2"))
        broader=json.loads(json.dumps(new)); broader["Statement"][0]["Action"].append("ec2:RunInstances")
        row["change"]["after"]["policy"]=json.dumps(broader)
        self.assertFalse(approval._emr_service_policy_update_allowed(row, resources, "001531385091", "us-east-2"))
        row["change"]["after"]["policy"]=json.dumps(new); row["address"]="aws_iam_role_policy.emr_node[0]"
        self.assertFalse(approval._emr_service_policy_update_allowed(row, resources, "001531385091", "us-east-2"))
        row["address"]="aws_iam_role_policy.emr_service[0]"; row["change"]["after"]["policy"]=json.dumps(new)
        resources["aws_emr_cluster.main[0]"]["values"]["ec2_attributes"][0]["subnet_id"]="subnet-foreign"
        self.assertFalse(approval._emr_service_policy_update_allowed(row, resources, "001531385091", "us-east-2"))
        resources["aws_emr_cluster.main[0]"]["values"]["ec2_attributes"][0]["subnet_id"]="subnet-abc"
        self.assertFalse(approval._emr_service_policy_update_allowed(row, resources, "999999999999", "us-east-2"))
        self.assertFalse(approval._emr_service_policy_update_allowed(row, resources, "001531385091", "us-west-2"))
        bad=json.loads(json.dumps(new))
        fleet=next(item for item in bad["Statement"] if item["Sid"]=="CreateOnDemandFleetInAccountRegion")
        fleet["Condition"]["StringEquals"]["aws:RequestTag/for-use-with-amazon-emr-managed-policies"]="true"
        row["change"]["after"]["policy"]=json.dumps(bad)
        self.assertFalse(approval._emr_service_policy_update_allowed(row, resources, "001531385091", "us-east-2"))

    def test_only_identical_managed_sts_noop_is_reusable(self):
        before={"service_name":"com.amazonaws.us-east-2.sts","vpc_endpoint_type":"Interface","private_dns_enabled":True}
        row={"address":'aws_vpc_endpoint.interface["sts"]',"type":"aws_vpc_endpoint","mode":"managed","change":{"actions":["no-op"],"before":before,"after":dict(before),"after_unknown":{},"replace_paths":[]}}
        self.assertTrue(approval._is_exact_retained_sts_noop(row))
        row["change"]["after"]["private_dns_enabled"]=False
        self.assertFalse(approval._is_exact_retained_sts_noop(row))
        row["change"]["after"]=dict(before); row["change"]["replace_paths"]=[["subnet_ids"]]
        self.assertFalse(approval._is_exact_retained_sts_noop(row))
        row["change"]["replace_paths"]=[]; row["change"]["after_unknown"]={"policy":True}
        self.assertFalse(approval._is_exact_retained_sts_noop(row))
        row["change"]["after_unknown"]={"policy":False}
        self.assertTrue(approval._is_exact_retained_sts_noop(row))

    def test_both_hashes_bind_raw_external_dependency(self):
        with tempfile.TemporaryDirectory() as temp:
            repo=Path(temp)
            tf=repo/"infra"/"terraform"/"phase12-local-20261118"
            tf.mkdir(parents=True)
            (tf/"main.tf").write_bytes(b"locals { x = 1 }\n")
            dep=repo/"scripts"/"phase14"/"private_loader_bootstrap.py"
            dep.parent.mkdir(parents=True)
            dep.write_bytes(b"raw\r\nbytes\n")
            first=approval.config_hash(tf)
            self.assertEqual(first, planner._configuration_hash(tf))
            dep.write_bytes(b"raw\nbytes\n")
            second=approval.config_hash(tf)
            self.assertNotEqual(first, second)
            self.assertEqual(second, planner._configuration_hash(tf))

    def test_transitive_helper_pins_match_candidate_bytes(self):
        root=BASE.parent.parent
        helper=cleanup._load_pinned_helper(root)
        self.assertEqual(helper.__file__, str(BASE / "windows-plan.py"))
        self.assertEqual(hashlib.sha256((BASE / "approval.py").read_bytes()).hexdigest(), helper.EXPECTED["approval.py"])

    def test_dependency_symlink_refused_when_supported(self):
        with tempfile.TemporaryDirectory() as temp:
            repo=Path(temp); tf=repo/"infra"/"terraform"/"phase12"; tf.mkdir(parents=True)
            (tf/"main.tf").write_text("x = 1\n")
            dep=repo/"scripts"/"phase14"/"private_loader_bootstrap.py"; dep.parent.mkdir(parents=True)
            target=repo/"target.py"; target.write_text("x=1\n")
            try: dep.symlink_to(target)
            except (OSError, NotImplementedError): self.skipTest("symlink creation unavailable")
            with self.assertRaises(approval.Invalid): approval.config_hash(tf)
            with self.assertRaises(planner.Refused): planner._configuration_hash(tf)

if __name__ == "__main__": unittest.main()

