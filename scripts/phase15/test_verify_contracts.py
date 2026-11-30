"""Source-shape tests; no experiment or project code is executed."""
from __future__ import annotations

import unittest
from unittest import mock

from scripts.phase15 import verify_contracts as verifier


class VerifyContractsTest(unittest.TestCase):
    def test_current_execution_and_policy_contracts_pass(self):
        result = verifier.inspect_contracts()
        self.assertGreaterEqual(len(result), 10)
        self.assertTrue(all(value == "PASS" for value in result.values()))

    def test_mutated_cloud_classification_constant_fails_closed(self):
        original = verifier._read

        def altered(path):
            value = original(path)
            if path == "experiments/phase15/manifest.schema.json":
                expected = '"classification": {\n      "const": "LOCAL"'
                self.assertIn(expected, value, "schema mutation target must exist")
                return value.replace(expected, '"classification": {\n      "const": "CLOUD"', 1)
            return value

        with mock.patch.object(verifier, "_read", side_effect=altered):
            with self.assertRaisesRegex(verifier.ContractError, "manifest schema"):
                verifier.inspect_contracts()

    def test_missing_actual_source_fails_closed(self):
        original = verifier._read

        def missing(path):
            if path == "experiments/phase15/proposal.py":
                raise verifier.ContractError("required source missing")
            return original(path)

        with mock.patch.object(verifier, "_read", side_effect=missing):
            with self.assertRaisesRegex(verifier.ContractError, "required source missing"):
                verifier.inspect_contracts()

    def test_phase13_launcher_is_not_claimed_as_substantive_phase15(self):
        result = verifier.inspect_contracts()
        self.assertEqual(result["launcher dispatches only through the phase13 runner"], "PASS")
        self.assertEqual(result["Phase15 run dispatch calls unconditional refusal"], "PASS")


if __name__ == "__main__":
    unittest.main()
