"""Regression coverage for finite numeric dataset manifest limits."""
from __future__ import annotations

import copy
import importlib.util
import math
import unittest
from pathlib import Path


ROOT = Path(__file__).resolve().parents[2]
MANIFEST_PATH = ROOT / "datasets" / "dataset-manifest.yaml"
VALIDATOR_PATH = ROOT / "datasets" / "scripts" / "validate_manifest.py"
LIMITS = (
    "max_records_per_dataset",
    "max_request_bytes",
    "max_total_bytes_per_dataset",
    "request_timeout_seconds",
    "total_timeout_seconds",
)

spec = importlib.util.spec_from_file_location("manifest_validator", VALIDATOR_PATH)
assert spec is not None and spec.loader is not None
validator = importlib.util.module_from_spec(spec)
spec.loader.exec_module(validator)


class ManifestGlobalNumericLimitTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.manifest = validator.load(MANIFEST_PATH)

    def validate_with_limit(self, name: str, value: object) -> list[str]:
        manifest = copy.deepcopy(self.manifest)
        manifest["global_limits"][name] = value
        return validator.validate(manifest, root=ROOT / "datasets", release=False)

    def test_declared_numeric_limits_are_accepted(self) -> None:
        errors = validator.validate(self.manifest, root=ROOT / "datasets", release=False)
        self.assertEqual(errors, [])
        for name in LIMITS:
            with self.subTest(limit=name):
                self.assertIsInstance(self.manifest["global_limits"][name], (int, float))
                self.assertNotIsInstance(self.manifest["global_limits"][name], bool)

    def test_boolean_values_are_rejected_for_every_numeric_limit(self) -> None:
        for name in LIMITS:
            for value in (True, False):
                with self.subTest(limit=name, value=value):
                    errors = self.validate_with_limit(name, value)
                    self.assertTrue(
                        any(f"global limit {name} " in error for error in errors), errors
                    )

    def test_nan_is_rejected_for_every_numeric_limit(self) -> None:
        self.assertTrue(math.isnan(float("nan")))
        for name in LIMITS:
            with self.subTest(limit=name):
                errors = self.validate_with_limit(name, float("nan"))
                self.assertTrue(
                    any(f"global limit {name} " in error for error in errors), errors
                )


if __name__ == "__main__":
    unittest.main()
