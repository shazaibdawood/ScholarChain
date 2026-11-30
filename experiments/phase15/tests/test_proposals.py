import copy
import importlib.util
import hashlib
import json
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
SPEC = importlib.util.spec_from_file_location("proposal", ROOT / "experiments/phase15/proposal.py")
P = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(P)


class ProposalContracts(unittest.TestCase):
    def manifests(self):
        for path in sorted((ROOT / "experiments/phase15/manifests").glob("*.json")):
            yield path, json.loads(path.read_text(encoding="utf-8"))

    def test_v2_base64_witness_carrier_survives_lf_and_crlf_checkout_newlines(self):
        from pathlib import Path
        carrier = (P.ROOT / "experiments/phase15/reference-evidence/source-manifest-phase6-crlf.json.base64.txt").read_bytes()
        lf_payload = P._decode_raw_witness_carrier(carrier)
        crlf_payload = P._decode_raw_witness_carrier(carrier.replace(b"\n", b"\r\n"))
        self.assertEqual(lf_payload, crlf_payload)
        self.assertEqual(hashlib.sha256(lf_payload).hexdigest(), "de314129c14e0c1afa56e1d04592ec0b0e4f6342e6dec25bb40c73673cc9b4f0")
        self.assertEqual(hashlib.sha256(P._normalize_crlf_only(lf_payload)).hexdigest(),
            "0e22419a61c66b4974bf6fdf6651dcef8a1fe05a048dba91b7ac6fa4f89e5a16")

    def test_v2_line_ending_normalization_is_crlf_only_and_utf8(self):
        self.assertEqual(P._normalize_crlf_only(b"a\r\nb\r\n"), b"a\nb\n")
        for invalid in (b"a\nb\n", b"a\rb\r\n", b"\xff\r\n", b"a\x00\r\n"):
            with self.subTest(invalid=invalid):
                with self.assertRaises(P.ContractError): P._normalize_crlf_only(invalid)

    def test_all_six_validate_and_remain_unapproved(self):
        rows = list(self.manifests())
        self.assertEqual(6, len(rows))
        for path, manifest in rows:
            with self.subTest(path=path.name):
                self.assertIs(P.validate_manifest(manifest, manifest["experimentId"]), manifest)
                self.assertEqual("NOT_APPROVED", manifest["approval"]["human"])
                self.assertEqual("REFUSE", manifest["approval"]["substantiveExecution"])

    def test_wrong_source_input_hash_and_manifest_identity_refuse(self):
        _, original = next(self.manifests())
        bad = copy.deepcopy(original); bad["source"]["commit"] = "a" * 40
        with self.assertRaises(P.ContractError): P.validate_manifest(bad)
        bad = copy.deepcopy(original); bad["inputs"][0]["sha256"] = "a" * 64
        with self.assertRaises(P.ContractError): P.validate_manifest(bad)
        bad = copy.deepcopy(original); bad["source"]["manifestPath"] = "experiments/phase15/manifests/other.json"
        with self.assertRaises(P.ContractError): P.validate_manifest(bad)
        with self.assertRaises(P.ContractError): P.validate_manifest(original, "wrong-id")

    def test_nested_types_unknown_keys_nonfinite_and_bounds_refuse_as_contract_error(self):
        _, original = next(self.manifests())
        cases = []
        bad = copy.deepcopy(original); bad["parameters"]["seed"] = True; cases.append(bad)
        bad = copy.deepcopy(original); bad["parameters"]["details"]["taskMetrics"] = [1]; cases.append(bad)
        bad = copy.deepcopy(original); bad["parameters"]["unexpected"] = 1; cases.append(bad)
        bad = copy.deepcopy(original); bad["limits"]["wallSeconds"] = 10**20; cases.append(bad)
        bad = copy.deepcopy(original); bad["parameters"]["duration_seconds"] = float("nan"); cases.append(bad)
        for manifest in cases:
            with self.subTest(manifest=manifest):
                with self.assertRaises(P.ContractError): P.validate_manifest(manifest)

    def test_standard_schema_binds_detail_shape_to_experiment_id(self):
        schema = json.loads((ROOT / "experiments/phase15/manifest.schema.json").read_text(encoding="utf-8"))
        rows = list(self.manifests())
        for _, manifest in rows:
            P._check(manifest, schema)
        _, original = rows[0]
        valid = copy.deepcopy(original)
        wrong_id = copy.deepcopy(valid)
        wrong_id["experimentId"] = "phase15-B-burst"
        with self.assertRaises(P.ContractError): P._check(wrong_id, schema)
        unknown_nested = copy.deepcopy(valid)
        unknown_nested["parameters"]["details"]["undeclared"] = "x"
        with self.assertRaises(P.ContractError): P._check(unknown_nested, schema)
        blank_question = copy.deepcopy(valid)
        blank_question["parameters"]["question"] = ""
        with self.assertRaises(P.ContractError): P._check(blank_question, schema)
        with self.assertRaises(P.ContractError): P._check({}, {"x-unknown-assertion": True})

    def test_direct_api_bounds_structure_strings_and_types(self):
        _, original = next(self.manifests())
        cases = []
        bad = copy.deepcopy(original); bad["parameters"]["seed"] = 1.0; cases.append(bad)
        bad = copy.deepcopy(original); bad["parameters"]["question"] = "q" * 5000; cases.append(bad)
        bad = copy.deepcopy(original); bad["collectors"][0] = ""; cases.append(bad)
        bad = copy.deepcopy(original); bad["parameters"]["unexpected"] = {"nested": [[[[0]]]]}; cases.append(bad)
        for manifest in cases:
            with self.subTest(manifest=str(manifest)[:100]):
                with self.assertRaises(P.ContractError): P.validate_manifest(manifest)
        oversized = "x" * (P.MAX_MANIFEST_BYTES + 1)
        with self.assertRaises(P.ContractError): P.validate_manifest({"oversized": oversized})

    def test_cloud_fake_approval_pending_binding_and_unsafe_path_refuse(self):
        _, original = next(self.manifests())
        cases = []
        bad = copy.deepcopy(original); bad["classification"] = "CLOUD"; bad["region"] = "us-east-1"; cases.append(bad)
        bad = copy.deepcopy(original); bad["approval"]["human"] = "APPROVED"; cases.append(bad)
        bad = copy.deepcopy(original); bad["source"]["executionSource"] = ""; cases.append(bad)
        bad = copy.deepcopy(original); bad["inputs"][-1]["path"] = "../outside"; cases.append(bad)
        bad = copy.deepcopy(original); next(row for row in bad["inputs"] if row["status"] == "PENDING_VERIFIED_INPUT")["status"] = "REFERENCE_ONLY"; cases.append(bad)
        for manifest in cases:
            with self.assertRaises(P.ContractError): P.validate_manifest(manifest)

    def test_D_E_F_whole_run_budgets_fit_proposed_cells_and_phase_ceiling(self):
        manifests = {m["experimentId"]: m for _, m in self.manifests()}
        d = manifests["phase15-D-query-load"]
        d_cell_seconds = len(d["parameters"]["concurrency"]) * d["parameters"]["repetitions"] * (d["parameters"]["warmup_seconds"] + d["parameters"]["duration_seconds"])
        self.assertEqual(840, d_cell_seconds)
        self.assertLessEqual(d_cell_seconds, d["limits"]["wallSeconds"])
        self.assertEqual(1200, d["limits"]["wallSeconds"])
        self.assertEqual(1000, d["limits"]["maxRequests"])
        self.assertEqual(483, d["parameters"]["repetitions"] * sum(d["parameters"]["concurrency"]))
        e = manifests["phase15-E-retrieval-modes"]
        e_cell_seconds = len(e["parameters"]["details"]["modes"]) * e["parameters"]["repetitions"] * (e["parameters"]["warmup_seconds"] + e["parameters"]["duration_seconds"])
        self.assertEqual(630, e_cell_seconds)
        self.assertLessEqual(e_cell_seconds, e["limits"]["wallSeconds"])
        self.assertEqual(900, e["limits"]["wallSeconds"])
        f = manifests["phase15-F-failure-recovery"]
        f_details = f["parameters"]["details"]
        proposed_phases = 60 + 180 + 120 + f_details["maximumDurationSeconds"] + f_details["maximumObservationSeconds"] + 60 + 60
        proposed_requests = f_details["expectedPoisonAppends"] + f_details["expectedControlRequests"] + f_details["pollLimit"]
        self.assertEqual(1085, proposed_phases)
        self.assertLessEqual(proposed_phases, f["limits"]["wallSeconds"])
        self.assertEqual(1200, f["limits"]["wallSeconds"])
        self.assertEqual(128, f["limits"]["maxRequests"])
        self.assertLessEqual(proposed_requests, f["limits"]["maxRequests"])

    def test_E_F_protocol_and_unknown_costs_are_explicit(self):
        manifests = {m["experimentId"]: m for _, m in self.manifests()}
        retrieval = manifests["phase15-E-retrieval-modes"]["parameters"]["details"]
        self.assertEqual(["graph-only", "s3-vectors-only", "fused"], retrieval["modes"])
        self.assertIn("pending", retrieval["quality"].lower())
        failure = manifests["phase15-F-failure-recovery"]["parameters"]["details"]
        self.assertEqual(1, failure["injectionCount"])
        self.assertLessEqual(failure["maximumDurationSeconds"], 5)
        self.assertIn("PENDING", failure["targetDeploymentId"])
        fmanifest = manifests["phase15-F-failure-recovery"]
        self.assertEqual(1, fmanifest["parameters"]["repetitions"])
        self.assertEqual(1200, fmanifest["parameters"]["duration_seconds"])
        self.assertEqual(600, failure["maximumObservationSeconds"])
        self.assertEqual(100, failure["pollLimit"])
        self.assertEqual(128, fmanifest["limits"]["maxRequests"])
        self.assertEqual(1200, fmanifest["limits"]["wallSeconds"])
        self.assertEqual(1, failure["logicalPoisonFailureBudget"])
        self.assertEqual(1, failure["expectedPoisonAppends"])
        self.assertEqual(2, failure["expectedControlRequests"])
        self.assertEqual(3, failure["expectedPhysicalReceivesMaximum"])
        self.assertIn("malformed", failure["faultKind"])
        self.assertIn("redrive", " ".join(failure["recoveryChecks"]).lower())
        self.assertIn("dead_letter_count", fmanifest["evidence"]["requiredMetrics"])
        self.assertIn("NOT_APPROVED", failure["humanApproval"])
        self.assertIn("PENDING", failure["sentinelSemantics"])
        self.assertIn("same business idempotency key", failure["stateMutation"])
        self.assertIn("no cleanup", failure["cleanupOwner"].lower())
        self.assertEqual(3, len(failure["sourceReferences"]))
        self.assertIn("actually reached paired dlq", " ".join(failure["abortConditions"]).lower())
        for manifest in manifests.values():
            self.assertIn("PENDING", manifest["cost"]["estimate"])
            self.assertIn("PENDING", manifest["cost"]["maximum"])


if __name__ == "__main__":
    unittest.main()
