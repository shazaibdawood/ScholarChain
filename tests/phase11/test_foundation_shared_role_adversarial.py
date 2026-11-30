"""Static source guard for the accepted Phase 6 foundation boundary."""

import re
import unittest
from pathlib import Path


ROOT = Path(__file__).parents[2]
TERRAFORM = ROOT / "infra" / "terraform" / "phase6-ohio-candidate-20261112"


class FoundationSharedRoleAdversarialTest(unittest.TestCase):
    def test_foundation_excludes_account_shared_service_linked_role(self):
        main = (TERRAFORM / "main.tf").read_text(encoding="utf-8")
        variables = (TERRAFORM / "variables.tf").read_text(encoding="utf-8")

        resource_headers = re.findall(
            r'^\s*resource\s+"([^"\n]+)"\s+"([^"\n]+)"\s*\{',
            main,
            flags=re.MULTILINE,
        )
        shared_role = ("aws_iam_service_linked_role", "emr_cleanup")
        self.assertNotIn(
            shared_role,
            resource_headers,
            "FOUND: explicit aws_iam_service_linked_role.emr_cleanup resource header",
        )

        self.assertNotRegex(
            main,
            r"\baws_iam_service_linked_role\s*\.\s*emr_cleanup\b",
            "FOUND: dangling aws_iam_service_linked_role.emr_cleanup reference",
        )

        self.assertIn(
            ('aws_emr_cluster', 'phase6'),
            resource_headers,
            "MISSING: aws_emr_cluster.phase6 resource header",
        )
        self.assertRegex(
            variables,
            r'variable\s+"enable_cluster"\s*\{[^}]*\bdefault\s*=\s*false\b[^}]*\}',
            "MISSING: enable_cluster default false (foundation remains cluster-off)",
        )
        self.assertRegex(
            main,
            r'resource\s+"terraform_data"\s+"publication_gate"\s*\{',
            "MISSING: terraform_data.publication_gate",
        )

        cluster_start = re.search(
            r'resource\s+"aws_emr_cluster"\s+"phase6"\s*\{', main
        )
        self.assertIsNotNone(cluster_start, "MISSING: cluster source block boundary")
        cluster_body = main[cluster_start.end() :]
        next_resource = re.search(r'^resource\s+"', cluster_body, re.MULTILINE)
        if next_resource:
            cluster_body = cluster_body[: next_resource.start()]
        self.assertRegex(
            cluster_body,
            r"depends_on\s*=\s*\[[^]]*terraform_data\.publication_gate",
            "MISSING: aws_emr_cluster.phase6 dependency on publication_gate",
        )


if __name__ == "__main__":
    unittest.main()
