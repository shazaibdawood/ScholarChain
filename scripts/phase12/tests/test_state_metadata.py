#!/usr/bin/env python3
"""Synthetic-only feature tests for state-metadata.py; never reads a real state."""

from __future__ import annotations

import hashlib
import importlib.util
import json
import tempfile
import unittest
from pathlib import Path


SCRIPT = Path(__file__).resolve().parents[1] / "state-metadata.py"
SPEC = importlib.util.spec_from_file_location("state_metadata", SCRIPT)
assert SPEC and SPEC.loader
state_metadata = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(state_metadata)

SECRET = "SYNTHETIC-DO-NOT-EMIT-93a1c70f"


def state_doc(resources=None):
    return {
        "version": 4,
        "terraform_version": "1.17.0",
        "serial": 12,
        "lineage": "12345678-1234-5678-9abc-1234567890ab",
        "outputs": {"private_output": {"value": SECRET, "type": ["string"]}},
        "resources": resources or [],
        "check_results": [{"sensitive": SECRET}],
    }


def resource(kind="aws_vpc", name="main", identifier="vpc-0257ee1662016fb1a", **attrs):
    return {
        "mode": "managed",
        "type": kind,
        "name": name,
        "provider": "provider[\"registry.terraform.io/hashicorp/aws\"]",
        "instances": [{"schema_version": 1, "index_key": 0, "attributes": {"id": identifier, "arn": "arn:aws:ec2:us-east-2:001531385091:vpc/vpc-0257ee1662016fb1a", "nested_secret": {"value": SECRET}, **attrs}}],
    }


class StateMetadataTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.root = Path(self.temp.name)
        self.source = self.root / "synthetic.tfstate"
        self.output = self.root / "metadata.json"

    def tearDown(self):
        self.temp.cleanup()

    def write(self, body: bytes) -> str:
        self.source.write_bytes(body)
        return hashlib.sha256(body).hexdigest()

    def run_projection(self, body: bytes):
        digest = self.write(body)
        result = state_metadata.project(self.source, digest, self.output)
        return result, self.output.read_bytes()

    def test_projects_only_hash_header_address_and_allowlisted_ids(self):
        body = json.dumps(state_doc([resource()])).encode()
        result, encoded = self.run_projection(body)
        parsed = json.loads(encoded)
        self.assertEqual(result["status"], "COMPLETE")
        self.assertEqual(parsed["lineage"], "12345678-1234-5678-9abc-1234567890ab")
        self.assertEqual(parsed["resource_rows"][0]["address"], "aws_vpc.main[0]")
        self.assertEqual(parsed["resource_rows"][0]["id"], "vpc-0257ee1662016fb1a")
        self.assertNotIn(SECRET.encode(), encoded)
        self.assertNotIn(b"outputs", encoded)
        self.assertNotIn(b"attributes", encoded)
        self.assertLessEqual(len(encoded), state_metadata.MAX_OUTPUT)

    def test_string_for_each_keys_use_valid_quoted_resource_and_module_addresses(self):
        item = resource(name="main")
        item["module"] = 'module.network["blue"].module.edge[0]'
        item["instances"][0]["index_key"] = "private-a"
        result, _ = self.run_projection(json.dumps(state_doc([item])).encode())
        self.assertEqual(
            result["resource_rows"][0]["address"],
            'module.network["blue"].module.edge[0].aws_vpc.main["private-a"]',
        )

    def test_unknown_type_and_invalid_identifier_withhold_ids(self):
        doc = state_doc([resource("aws_iam_role_policy", "policy", SECRET)])
        # A supported type with an ID outside its identifier grammar is withheld.
        body = json.dumps(doc).encode()
        result, encoded = self.run_projection(body)
        row = result["resource_rows"][0]
        self.assertEqual(row["id_status"], "withheld")
        self.assertNotIn(SECRET.encode(), encoded)

    def test_neptune_endpoint_is_projected_only_as_valid_public_dns_metadata(self):
        cluster = resource("aws_neptune_cluster", "main", "graph-main", endpoint="cluster-example.cluster-abc123.us-east-2.neptune.amazonaws.com")
        result, encoded = self.run_projection(json.dumps(state_doc([cluster])).encode())
        row = result["resource_rows"][0]
        self.assertEqual(row["endpoint"], "cluster-example.cluster-abc123.us-east-2.neptune.amazonaws.com")
        self.assertNotIn(SECRET.encode(), encoded)
        self.output.unlink()
        bad = resource("aws_neptune_cluster", "main", "graph-main", endpoint="https://bad.example/" + SECRET)
        digest = self.write(json.dumps(state_doc([bad])).encode())
        with self.assertRaisesRegex(state_metadata.ProjectionError, "invalid_neptune_cluster_endpoint"):
            state_metadata.project(self.source, digest, self.output)
        self.assertFalse(self.output.exists())

    def test_budget_exact_twenty_numeric_representation_is_canonicalized(self):
        row = resource(
            "aws_budgets_budget", "monthly_gross_monitor", "budget-example",
            budget_type="COST", time_unit="MONTHLY", limit_amount=20.0, limit_unit="USD",
        )
        row["instances"][0]["attributes"]["name"] = "scholarchain-phase12-monthly-gross-monitor"
        result, encoded = self.run_projection(json.dumps(state_doc([row])).encode())
        budget = result["resource_rows"][0]["budget"]
        self.assertEqual(budget["limit_amount"], "20")
        self.assertNotIn(SECRET.encode(), encoded)

    def test_budget_diagnostic_is_hash_bound_redacted_and_non_authorizing(self):
        row = resource(
            "aws_budgets_budget", "monthly_gross_monitor", "budget-example",
            budget_type="COST",
            time_unit="MONTHLY", limit_amount=20.0, limit_unit="USD",
            sensitive_private_field=SECRET,
        )
        row["instances"][0]["attributes"]["name"] = "scholarchain-phase12-monthly-gross-monitor"
        body = json.dumps(state_doc([row])).encode()
        digest = self.write(body)
        result = state_metadata.project(self.source, digest, self.output, diagnose_budget=True)
        encoded = self.output.read_bytes()
        self.assertEqual(result["status"], "DIAGNOSTIC_NOT_AUTHORITY")
        self.assertEqual(result["input_sha256"], digest)
        self.assertEqual(result["budget"]["fieldTypes"]["limit_amount"], "float")
        self.assertTrue(result["budget"]["checks"]["limitAmount"])
        self.assertNotIn("resource_rows", result)
        self.assertNotIn(SECRET.encode(), encoded)
        self.assertEqual(result["budget"]["limitAmountExactValue"], "20.0")

    def test_budget_diagnostic_rejects_mismatch_and_normal_projection_stays_strict(self):
        row = resource(
            "aws_budgets_budget", "monthly_gross_monitor", "budget-example",
            budget_type="COST", time_unit="MONTHLY", limit_amount="20.01", limit_unit="USD",
        )
        row["instances"][0]["attributes"]["name"] = "scholarchain-phase12-monthly-gross-monitor"
        digest = self.write(json.dumps(state_doc([row])).encode())
        result = state_metadata.project(self.source, digest, self.output, diagnose_budget=True)
        self.assertFalse(result["budget"]["checks"]["limitAmount"])
        self.assertEqual(result["status"], "DIAGNOSTIC_NOT_AUTHORITY")
        self.output.unlink()
        with self.assertRaisesRegex(state_metadata.ProjectionError, "invalid_budget_monitor_metadata"):
            state_metadata.project(self.source, digest, self.output)
        self.assertFalse(self.output.exists())

    def test_access_key_resource_type_is_rejected_without_content_echo(self):
        doc = state_doc([resource("aws_iam_access_key", "bad", SECRET)])
        digest = self.write(json.dumps(doc).encode())
        with self.assertRaisesRegex(state_metadata.ProjectionError, "disallowed_resource_type"):
            state_metadata.project(self.source, digest, self.output)
        self.assertFalse(self.output.exists())

    def test_hash_mismatch_rejected_before_json_parse(self):
        body = f"{SECRET} not json".encode()
        self.write(body)
        with self.assertRaisesRegex(state_metadata.ProjectionError, "input_hash_mismatch"):
            state_metadata.project(self.source, "0" * 64, self.output)
        self.assertFalse(self.output.exists())

    def test_duplicate_json_keys_are_rejected(self):
        body = b'{"version":4,"version":4}'
        digest = self.write(body)
        with self.assertRaisesRegex(state_metadata.ProjectionError, "duplicate_json_key"):
            state_metadata.project(self.source, digest, self.output)

    def test_oversized_input_returns_bounded_incomplete_projection(self):
        body = b"x" * (state_metadata.MAX_INPUT + 1)
        digest = self.write(body)
        result = state_metadata.project(self.source, digest, self.output)
        encoded = self.output.read_bytes()
        self.assertEqual(result["status"], "INCOMPLETE")
        self.assertEqual(result["reason"], "input_byte_cap_exceeded")
        self.assertIsNone(result["input_sha256"])
        self.assertNotIn(b"x" * 100, encoded)
        self.assertLessEqual(len(encoded), state_metadata.MAX_OUTPUT)

    def test_more_than_row_cap_is_incomplete_and_bounded(self):
        resources = [resource(name=f"vpc{i}", identifier="vpc-0257ee1662016fb1a") for i in range(state_metadata.MAX_ROWS + 1)]
        result, encoded = self.run_projection(json.dumps(state_doc(resources)).encode())
        self.assertEqual(result["status"], "INCOMPLETE")
        self.assertEqual(len(result["resource_rows"]), state_metadata.MAX_ROWS)
        self.assertLessEqual(len(encoded), state_metadata.MAX_OUTPUT)

    def test_output_cap_uses_minimal_incomplete_receipt(self):
        long_arn = "arn:aws:ec2:us-east-2:001531385091:vpc/" + "x" * 400
        resources = []
        for i in range(state_metadata.MAX_ROWS):
            item = resource(name=f"vpc{i}")
            item["instances"][0]["attributes"]["arn"] = long_arn
            resources.append(item)
        result, encoded = self.run_projection(json.dumps(state_doc(resources)).encode())
        self.assertEqual(result["status"], "INCOMPLETE")
        self.assertEqual(result["reason"], "output_byte_cap_exceeded")
        self.assertNotIn(long_arn.encode(), encoded)
        self.assertLessEqual(len(encoded), state_metadata.MAX_OUTPUT)

    def test_existing_output_is_never_overwritten(self):
        body = json.dumps(state_doc()).encode()
        digest = self.write(body)
        self.output.write_text("preserve", encoding="utf-8")
        with self.assertRaisesRegex(state_metadata.ProjectionError, "output_exists"):
            state_metadata.project(self.source, digest, self.output)
        self.assertEqual(self.output.read_text(encoding="utf-8"), "preserve")

    def test_wrong_format_is_rejected_without_raw_json_echo(self):
        body = json.dumps({"version": 5, "secret": SECRET}).encode()
        digest = self.write(body)
        with self.assertRaisesRegex(state_metadata.ProjectionError, "unsupported_state_format"):
            state_metadata.project(self.source, digest, self.output)
        self.assertFalse(self.output.exists())


if __name__ == "__main__":
    unittest.main()

