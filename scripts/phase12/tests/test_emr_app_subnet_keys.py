import importlib.util
from pathlib import Path
import unittest

P = Path(__file__).parent.parent / "approval.py"
spec = importlib.util.spec_from_file_location("candidate_approval", P)
approval = importlib.util.module_from_spec(spec)
spec.loader.exec_module(approval)

REGION = "us-east-2"
ADDR = 'aws_vpc_endpoint.interface["sts"]'


def resources(keys=("us-east-2a", "us-east-2b")):
    rows = {
        "aws_vpc.main": {"type": "aws_vpc", "values": {"id": "vpc-1"}},
        "aws_security_group.endpoint": {"type": "aws_security_group", "values": {"id": "sg-1"}},
        ADDR: {"type": "aws_vpc_endpoint", "values": {
            "service_name": "com.amazonaws.us-east-2.sts", "vpc_endpoint_type": "Interface",
            "private_dns_enabled": True, "vpc_id": "vpc-1", "subnet_ids": ["subnet-1", "subnet-2"],
            "security_group_ids": ["sg-1"],
        }},
    }
    for i, key in enumerate(keys, 1):
        rows[f'aws_subnet.app["{key}"]'] = {"type": "aws_subnet", "values": {"id": f"subnet-{i}", "vpc_id": "vpc-1", "availability_zone": key}}
    return rows


class ActualAppSubnetKeyTests(unittest.TestCase):
    def test_actual_availability_zone_keys_pass_and_bind_endpoint_ids(self):
        self.assertEqual(approval._verify_emr_first_endpoints(resources(), REGION, ("sts",)), (ADDR,))

    def test_legacy_logical_keys_are_refused(self):
        with self.assertRaises(approval.Invalid):
            approval._verify_emr_first_endpoints(resources(("private-a", "private-b")), REGION, ("sts",))

    def test_availability_zone_must_match_address_key(self):
        r = resources()
        r['aws_subnet.app["us-east-2b"]']["values"]["availability_zone"] = "us-east-2a"
        with self.assertRaisesRegex(approval.Invalid, "availability zone"):
            approval._verify_emr_first_endpoints(r, REGION, ("sts",))

    def test_one_or_three_app_subnets_refused(self):
        for keys in (("us-east-2a",), ("us-east-2a", "us-east-2b", "us-east-2c")):
            with self.subTest(keys=keys), self.assertRaisesRegex(approval.Invalid, "exactly two app subnets"):
                approval._verify_emr_first_endpoints(resources(keys), REGION, ("sts",))

    def test_wrong_endpoint_subnet_or_vpc_refused(self):
        r = resources()
        r[ADDR]["values"]["subnet_ids"] = ["subnet-1", "foreign"]
        with self.assertRaisesRegex(approval.Invalid, "region/VPC/subnet/SG"):
            approval._verify_emr_first_endpoints(r, REGION, ("sts",))
        r = resources()
        r[ADDR]["values"]["vpc_id"] = "vpc-other"
        with self.assertRaisesRegex(approval.Invalid, "region/VPC/subnet/SG"):
            approval._verify_emr_first_endpoints(r, REGION, ("sts",))

    def test_duplicate_subnet_ids_refused(self):
        r = resources()
        r['aws_subnet.app["us-east-2b"]']["values"]["id"] = "subnet-1"
        with self.assertRaisesRegex(approval.Invalid, "identities are unavailable"):
            approval._verify_emr_first_endpoints(r, REGION, ("sts",))


if __name__ == "__main__":
    unittest.main()
