from pathlib import Path
import re
import unittest


REPO = Path(__file__).resolve().parents[3]
NETWORK = REPO / "infra/terraform/phase12-local-20261118/network.tf"
EMR = REPO / "infra/terraform/phase12-local-20261118/emr.tf"


def resource_block(source, resource_type, name):
    match = re.search(
        rf'resource\s+"{re.escape(resource_type)}"\s+"{re.escape(name)}"\s*\{{(.*?)\n\}}',
        source,
        re.DOTALL,
    )
    if not match:
        raise AssertionError(f"missing exact resource block {resource_type}.{name}")
    return match.group(1)


class StoppedRuntimeTaskEndpointRules(unittest.TestCase):
    def test_both_task_endpoint_sg_rules_require_runtime_services(self):
        source = NETWORK.read_text(encoding="utf-8")
        blocks = (
            resource_block(source, "aws_vpc_security_group_ingress_rule", "endpoint_tasks"),
            resource_block(source, "aws_vpc_security_group_egress_rule", "tasks_endpoint"),
        )
        for block in blocks:
            with self.subTest(block=block[:80]):
                self.assertRegex(
                    block,
                    r"count\s*=\s*var\.enable_interface_endpoints\s*&&\s*var\.enable_runtime_services\s*\?\s*1\s*:\s*0",
                )

    def test_emr_s3_gateway_rules_remain_unconditional(self):
        source = EMR.read_text(encoding="utf-8")
        for name in ("emr_s3_gateway", "emr_core_s3_gateway"):
            block = resource_block(source, "aws_vpc_security_group_egress_rule", name)
            with self.subTest(name=name):
                self.assertRegex(block, r"count\s*=\s*var\.enable_emr\s*\?\s*1\s*:\s*0")
                self.assertNotIn("enable_runtime_services", block)


if __name__ == "__main__":
    unittest.main()
