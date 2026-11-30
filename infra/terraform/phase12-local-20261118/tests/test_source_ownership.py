\
"""Guard Terraform source ownership against provider drift regressions."""
from pathlib import Path
import re
import unittest


def resource_body(source: str, resource_type: str, name: str) -> str:
    """Extract a Terraform resource block, balancing nested/interpolation braces."""
    header = re.compile(
        rf'(?m)^resource\s+"{re.escape(resource_type)}"\s+"{re.escape(name)}"\s*\{{'
    )
    match = header.search(source)
    if match is None:
        raise AssertionError(f"missing resource {resource_type}.{name}")
    opening = match.end() - 1
    depth = 0
    for offset in range(opening, len(source)):
        if source[offset] == "{":
            depth += 1
        elif source[offset] == "}":
            depth -= 1
            if depth == 0:
                return source[opening + 1 : offset]
    raise AssertionError(f"unterminated resource {resource_type}.{name}")


def security_group_names(source: str) -> list[str]:
    return re.findall(r'(?m)^resource\s+"aws_security_group"\s+"([^"]+)"\s*\{', source)


def egress_rule_blocks(sources: list[str]) -> list[str]:
    blocks = []
    header = re.compile(r'(?m)^resource\s+"aws_vpc_security_group_egress_rule"\s+"([^"]+)"\s*\{')
    for source in sources:
        for match in header.finditer(source):
            blocks.append(resource_body(source[match.start():], "aws_vpc_security_group_egress_rule", match.group(1)))
    return blocks


def ownership_violations(runtime: str, network: str, emr: str) -> list[str]:
    sources = [runtime, network, emr]
    violations = []
    rule_blocks = egress_rule_blocks(sources)
    for source in sources:
        for name in security_group_names(source):
            body = resource_body(source, "aws_security_group", name)
            inline_egress = re.search(r"(?m)^\s*egress\s*(?:=|\{)", body)
            standalone_egress = any(
                re.search(rf"(?m)^\s*security_group_id\s*=\s*aws_security_group\.{re.escape(name)}(?:\[[^]]+\])?\.id", rule)
                for rule in rule_blocks
            )
            if inline_egress and standalone_egress:
                violations.append(f"{name} mixes inline egress with standalone rule ownership")
    if re.search(r"(?m)^\s*health_check_custom_config\s*\{\s*\}", runtime):
        violations.append("empty optional Cloud Map custom health check block")
    return violations


class TerraformSourceOwnershipTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        module = Path(__file__).resolve().parents[1]
        cls.runtime = (module / "runtime.tf").read_text(encoding="utf-8")
        cls.network = (module / "network.tf").read_text(encoding="utf-8")
        cls.emr = (module / "emr.tf").read_text(encoding="utf-8")

    def test_all_security_groups_use_one_egress_owner(self):
        self.assertEqual(ownership_violations(self.runtime, self.network, self.emr), [])
        self.assertRegex(self.network, r'(?m)^resource "aws_vpc_security_group_egress_rule" "tasks_(?:neptune|endpoint|s3_gateway|dynamodb_gateway)"')
        self.assertRegex(self.emr, r'(?m)^resource "aws_vpc_security_group_egress_rule" "emr_')
        # Empty inline egress remains intentional where no standalone egress rule targets the SG.
        self.assertRegex(resource_body(self.network, "aws_security_group", "endpoint"), r"(?m)^\s*egress\s*=\s*\[\]")
        self.assertRegex(resource_body(self.network, "aws_security_group", "neptune"), r"(?m)^\s*egress\s*=\s*\[\]")

    def test_empty_cloud_map_custom_health_block_is_absent(self):
        self.assertNotRegex(self.runtime, r"(?m)^\s*health_check_custom_config\s*\{\s*\}")

    def test_old_mixed_ownership_patterns_are_rejected_for_each_group(self):
        variants = {
            "tasks": (self.runtime, self.network, self.emr, "network"),
            "private_operator_tasks": (self.runtime, self.network, self.emr, "runtime"),
            "emr_primary": (self.runtime, self.network, self.emr, "emr"),
            "emr_core": (self.runtime, self.network, self.emr, "emr"),
            "emr_service_access": (self.runtime, self.network, self.emr, "emr"),
        }
        for name, (runtime, network, emr, owner) in variants.items():
            with self.subTest(group=name):
                if owner == "network":
                    src = network
                elif owner == "runtime":
                    src = runtime
                else:
                    src = emr
                marker = f'resource "aws_security_group" "{name}" {{'
                self.assertIn(marker, src)
                damaged = src.replace(marker, marker + "\n  egress = []", 1)
                candidate = (runtime, damaged, emr) if owner == "network" else ((damaged, network, emr) if owner == "runtime" else (runtime, network, damaged))
                self.assertTrue(any(name + " mixes inline egress" in x for x in ownership_violations(*candidate)))

    def test_old_empty_cloud_map_pattern_is_rejected(self):
        marker = 'resource "aws_service_discovery_service" "runtime" {'
        self.assertIn(marker, self.runtime)
        damaged = self.runtime.replace(marker, marker + "\n  health_check_custom_config {}", 1)
        self.assertIn("empty optional Cloud Map", " ".join(ownership_violations(damaged, self.network, self.emr)))


if __name__ == "__main__":
    unittest.main()
