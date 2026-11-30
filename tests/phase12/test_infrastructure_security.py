"""Static prohibitions only; evaluated configuration invariants live in Terraform tests."""

from __future__ import annotations

from pathlib import Path
import hashlib
import json
import re
import unittest

ROOT = Path(__file__).resolve().parents[2]
TF_ROOT = ROOT / "infra" / "terraform" / "phase12-local-20261118"
MODEL_BINDING = ROOT / "docs" / "agent-runs" / "phase-12" / "local-20261118" / "accepted-local-model-binding.json"


def has_authored_emr_step(source: str) -> bool:
    """Recognize both Terraform block and attribute forms of an EMR step."""
    return re.search(r'(?m)^\s*step\s*(?:\{|=)', source) is not None


class InfrastructureSecurityTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.source = "\n".join(path.read_text(encoding="utf-8") for path in sorted(TF_ROOT.glob("*.tf")))

    def test_local_root_has_no_backend_provisioner_external_lookup_or_identity_discovery(self):
        source = self.source
        self.assertNotRegex(source, r'(?m)^\s*backend\s+"')
        self.assertNotRegex(source, r'(?m)^\s*(?:provisioner|connection)\s+"')
        self.assertNotRegex(source, r'(?m)^\s*data\s+"external"\b')
        self.assertNotRegex(source, r'(?m)^\s*data\s+"aws_caller_identity"\b')
        self.assertNotRegex(source, r'(?m)^\s*resource\s+"[^\"]+"[^\n]*\{[^}]*force_destroy\s*=\s*true')
        self.assertIsNone(re.search(r'AKIA[0-9A-Z]{16}|-----BEGIN (?:RSA |EC )?PRIVATE KEY-----', source, re.I))

    def test_all_stateful_data_blocks_have_destroy_protection(self):
        # Deliberately a narrow top-level block extractor, not a general HCL parser.
        blocks = list(re.finditer(r'(?m)^resource\s+"([^\"]+)"\s+"([^\"]+)"\s*\{', self.source))
        persistent = {"aws_s3_bucket", "aws_s3vectors_vector_bucket", "aws_s3vectors_index", "aws_dynamodb_table", "aws_neptune_cluster", "aws_neptune_cluster_instance", "aws_kms_key"}
        found = set()
        for index, match in enumerate(blocks):
            kind, name = match.group(1), match.group(2)
            if kind not in persistent:
                continue
            end = blocks[index + 1].start() if index + 1 < len(blocks) else len(self.source)
            block = self.source[match.start():end]
            if kind == "aws_dynamodb_table" or kind == "aws_s3_bucket" or kind.startswith("aws_s3vectors_") or kind.startswith("aws_neptune_") or kind == "aws_kms_key":
                found.add(kind)
            self.assertRegex(block, r'(?s)lifecycle\s*\{.*?prevent_destroy\s*=\s*true', f"{kind}.{name} lacks lifecycle protection")
        self.assertTrue(persistent <= found, f"missing reviewed resource classes: {persistent - found}")

    def test_secret_arns_are_validated_as_references_and_never_secret_values(self):
        variables = (TF_ROOT / "variables.tf").read_text(encoding="utf-8")
        source = self.source
        self.assertIn("secret_arns", variables)
        self.assertRegex(source, r'(?s)secret_arns.*?secretsmanager:[^\"]*secret:' )
        self.assertNotRegex(source, r'(?i)(password|secret_value)\s*=\s*"[^$][^\"]+"')

    def test_model_identity_is_recomputed_from_accepted_binding(self):
        binding = json.loads(MODEL_BINDING.read_text(encoding="utf-8"))
        canonical_identity = json.dumps(binding["identity"], ensure_ascii=False, sort_keys=True, separators=(",", ":"))
        derived_version = hashlib.sha256(canonical_identity.encode("utf-8")).hexdigest()
        self.assertEqual(canonical_identity, binding["canonicalJson"])
        self.assertEqual(derived_version, binding["modelVersion"])
        self.assertEqual(binding["identity"]["dimension"], 384)
        self.assertEqual(binding["distanceMetric"], "cosine")
        self.assertIn(derived_version, self.source)

    def test_emr_has_no_initial_job_step(self):
        # The pinned provider exposes step as an optional+computed list attribute,
        # not a nested block. Unset computed values remain unknown until apply.
        emr = (TF_ROOT / "emr.tf").read_text(encoding="utf-8")
        cluster = re.search(r'(?ms)^resource\s+"aws_emr_cluster"\s+"main"\s*\{(.*?)^\}', emr)
        self.assertIsNotNone(cluster, "EMR cluster resource must exist")
        body = cluster.group(1)
        self.assertRegex(body, r'(?m)^\s*keep_job_flow_alive_when_no_steps\s*=\s*true\s*$')
        self.assertFalse(has_authored_emr_step(body), "EMR must not author a startup step")

    def test_emr_step_detector_rejects_both_hcl_forms_and_accepts_absence(self):
        fixtures = (
            ('step {\n  name = "startup"\n}', True),
            ('step = [{ name = "startup" }]', True),
            ('keep_job_flow_alive_when_no_steps = true', False),
            ('# step = [{ name = "comment only" }]', False),
        )
        for fixture, expected in fixtures:
            with self.subTest(fixture=fixture):
                self.assertEqual(has_authored_emr_step(fixture), expected)


if __name__ == "__main__":
    unittest.main()
