from __future__ import annotations

import ast
import copy
import hashlib
import json
from pathlib import Path
import unittest

from scripts.phase14 import operations

REQUEST = Path(r"C:/s6lc261114/target/actual-plan14-approved-timing-renewal-20261127-01/ab-runtime/A/request.component.actual.json")
REQUEST_SHA256 = "7daacdbdc24e0126fb886fa7bd0bc85f66635eb498fd78681c24920fbde35d2a"
RUNNER = Path(r"C:/Users/shaza/.codex/worktrees/emr-role-input-repair/s6lc261114/experiments/phase15/live_runner.py")
RUNNER_SHA256 = "6a8fe7f2b1bd5fac1f1761df85edac1e9ca1f582309ec44c92ea23dbf01e082a"
EVIDENCE = {
    "manifest": ("$phase6EvidenceManifest", "phase6EvidenceManifest"),
    "graph_inventory": ("$phase4GraphInventoryEvidence", "phase4GraphInventoryEvidence"),
    "resolution": ("$phase5ResolutionEvidence", "phase5ResolutionEvidence"),
}


def _recipe(bucket, key, operation, suffix=None, **overrides):
    parameters = {"bucket": bucket, "key": key}
    if operation == "GetObject":
        parameters.update({"versionId": f"${suffix}Version", "range": f"${suffix}Range"})
    parameters.update(overrides.pop("parameters", {}))
    row = {"service": "s3", "operation": operation, "action": "collect_emr",
           "parameters": parameters, "maxCalls": 1, "maxPages": 1,
           "allowPageToken": False}
    row.update(overrides)
    return row


def _template_eight_recipes(bucket):
    rows = [
        _recipe(bucket, "$sparkDerivationReceipt", "HeadObject"),
        _recipe(bucket, "$sparkDerivationReceipt", "GetObject", "sparkDerivationReceipt"),
    ]
    for key, suffix in EVIDENCE.values():
        rows.append(_recipe(bucket, key, "HeadObject"))
        rows.append(_recipe(bucket, key, "GetObject", suffix))
    return rows


class TemplateRecipeInferenceTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        raw = REQUEST.read_bytes()
        if hashlib.sha256(raw).hexdigest() != REQUEST_SHA256:
            raise RuntimeError("public request bytes differ from fixed fixture pin")
        cls.base = json.loads(raw)

    def _session(self, request):
        session = object.__new__(operations.Session)
        session.request = request
        return session

    def _request_with_declared_evidence(self):
        request = copy.deepcopy(self.base)
        bucket = request["experiment"]["plan"]["jobRuns"][0]["outputBucket"]
        request["recipes"].extend(_template_eight_recipes(bucket))
        return request

    def test_actual_h4_caller_omits_optional_mapping_and_passes_derivation_indexes(self):
        raw = RUNNER.read_bytes()
        self.assertEqual(hashlib.sha256(raw).hexdigest(), RUNNER_SHA256)
        tree = ast.parse(raw.decode("utf-8"))
        calls = [node for node in ast.walk(tree)
                 if isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute)
                 and node.func.attr == "read_spark_event_log"
                 and any(keyword.arg is None and isinstance(keyword.value, ast.Name)
                         and keyword.value.id == "spark_reader_args" for keyword in node.keywords)]
        self.assertEqual(len(calls), 1)
        assignments = [node for node in ast.walk(tree)
                       if isinstance(node, ast.Assign)
                       and any(isinstance(target, ast.Name) and target.id == "spark_reader_args"
                               for target in node.targets)]
        self.assertTrue(assignments)
        self.assertNotIn("phase4_evidence_recipe_indices", raw.decode("utf-8"))
        self.assertIn("derivation_head_recipe_index", raw.decode("utf-8"))

    def test_infers_only_exact_three_head_get_pairs_from_declared_recipes(self):
        request = self._request_with_declared_evidence()
        session = self._session(request)
        start = len(self.base["recipes"]) + 2
        actual = session._infer_template_phase4_evidence_recipe_indices(0)
        self.assertEqual(actual, {
            "manifest": (start, start + 1),
            "graph_inventory": (start + 2, start + 3),
            "resolution": (start + 4, start + 5),
        })

    def test_missing_pair_refuses(self):
        request = self._request_with_declared_evidence()
        request["recipes"].pop()
        with self.assertRaisesRegex(operations.GateError, "phase6_phase4_evidence_recipe_pair_missing"):
            self._session(request)._infer_template_phase4_evidence_recipe_indices(0)

    def test_duplicate_pair_refuses(self):
        request = self._request_with_declared_evidence()
        request["recipes"].append(copy.deepcopy(request["recipes"][-1]))
        with self.assertRaisesRegex(operations.GateError, "phase6_phase4_evidence_recipe_duplicate"):
            self._session(request)._infer_template_phase4_evidence_recipe_indices(0)

    def test_wrong_bucket_refuses(self):
        request = self._request_with_declared_evidence()
        request["recipes"][-1]["parameters"]["bucket"] = "foreign-bucket"
        with self.assertRaisesRegex(operations.GateError, "phase6_phase4_evidence_recipe_binding_invalid"):
            self._session(request)._infer_template_phase4_evidence_recipe_indices(0)

    def test_wrong_action_or_service_refuses(self):
        for field, value in (("action", "export"), ("service", "logs")):
            with self.subTest(field=field):
                request = self._request_with_declared_evidence()
                request["recipes"][-1][field] = value
                with self.assertRaisesRegex(operations.GateError, "phase6_phase4_evidence_recipe_binding_invalid"):
                    self._session(request)._infer_template_phase4_evidence_recipe_indices(0)

    def test_wrong_operation_refuses(self):
        request = self._request_with_declared_evidence()
        request["recipes"][-1]["operation"] = "ListObjectsV2"
        with self.assertRaisesRegex(operations.GateError, "phase6_phase4_evidence_recipe_operation_invalid"):
            self._session(request)._infer_template_phase4_evidence_recipe_indices(0)

    def test_multiple_jobs_fail_closed(self):
        request = self._request_with_declared_evidence()
        request["experiment"]["plan"]["jobRuns"].append(copy.deepcopy(request["experiment"]["plan"]["jobRuns"][0]))
        with self.assertRaisesRegex(operations.GateError, "phase6_phase4_evidence_recipe_job_scope_ambiguous"):
            self._session(request)._infer_template_phase4_evidence_recipe_indices(0)
        with self.assertRaisesRegex(operations.GateError, "phase6_phase4_evidence_recipe_job_scope_ambiguous"):
            self._session(request)._infer_template_phase4_evidence_recipe_indices(1)

    def test_explicit_mapping_path_remains_optional_input(self):
        source = Path(operations.__file__).read_text(encoding="utf-8")
        self.assertIn("if phase4_evidence_recipe_indices is None:", source)
        self.assertIn("phase4_evidence_recipe_indices = self._infer_template_phase4_evidence_recipe_indices(job_run_index)", source)
        self.assertIn("set(phase4_evidence_recipe_indices) != set(evidence_placeholders)", source)


if __name__ == "__main__":
    unittest.main()
