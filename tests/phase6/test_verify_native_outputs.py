"""Unit tests for the independent Phase 6 output verifier; no Spark execution."""

import importlib.util
import json
import tempfile
import unittest
from pathlib import Path


HERE = Path(__file__).resolve().parent
SPEC = importlib.util.spec_from_file_location("verify_native_outputs", HERE / "verify_native_outputs.py")
VERIFY = importlib.util.module_from_spec(SPEC)
assert SPEC.loader is not None
SPEC.loader.exec_module(VERIFY)


class VerifierContractTests(unittest.TestCase):
    def test_actual_to_oracle_mapping_and_undirected_normalization(self):
        mapping = {"researcher:scholarchain:phase6:z": "r-b", "researcher:scholarchain:phase6:a": "r-a"}
        left = VERIFY.mapped("researcher:scholarchain:phase6:z", mapping)
        right = VERIFY.mapped("researcher:scholarchain:phase6:a", mapping)
        self.assertEqual((min(left, right), max(left, right)), ("r-a", "r-b"))

    def test_duplicate_bounded_keys_fail_closed(self):
        with self.assertRaises(VERIFY.VerificationError):
            VERIFY.unique_rows([{"researcher_id": "r-a"}, {"researcher_id": "r-a"}], lambda row: row["researcher_id"], "metrics/primary")

    def test_nonzero_strict_semantic_check_fails(self):
        semantic = {name: {"observed": True, "violations": 0} for name in VERIFY.SEMANTIC_CHECKS}
        semantic["orphanPairReferences"]["violations"] = 1
        with self.assertRaises(VERIFY.VerificationError):
            VERIFY.verify_inspector({"inspector": "phase6-export-inspector-v1", "relations": {}, "semanticChecks": semantic}, {})

    def test_native_work_semantic_alias_requires_both_producer_checks(self):
        names = [
            "duplicateCanonicalNodes",
            "invalidResearcherIds",
            "missingAuthorshipNativeWorkId",
            "resolutionDecisionSchemaOrConfidence",
            "nonCanonicalOrSelfEdges",
            "duplicateEdgesPerWindow",
            "unclassifiedIntegrityRows",
            "orphanAuthorshipWorkReferences",
            "orphanPairResearcherReferences",
            "missingResearcherWindowMetricCoverage",
        ]
        semantic = {name: {"observed": True, "violations": 0} for name in names}
        with self.assertRaises(VERIFY.VerificationError):
            VERIFY.verify_inspector({"inspector": "phase6-export-inspector-v1", "relations": {}, "semanticChecks": semantic}, {})

    def test_schema_type_mismatch_fails_but_order_and_nullability_relaxation_are_allowed(self):
        semantic = {name: {"observed": True, "violations": "0"} for name in VERIFY.SEMANTIC_CHECKS}
        manifest = {"metrics": {"count": "1", "schema": {"type": "struct", "fields": [{"name": "b", "type": "long", "nullable": False}, {"name": "a", "type": "string", "nullable": False}]}}}
        matching = {"inspector": "phase6-export-inspector-v1", "relations": {"metrics": {"actualCount": "1", "schema": json.dumps({"type": "struct", "fields": [{"name": "a", "type": "string", "nullable": True}, {"name": "b", "type": "long", "nullable": True}]})}}, "semanticChecks": semantic}
        VERIFY.verify_inspector(matching, manifest)
        mismatch = json.loads(json.dumps(matching))
        mismatch["relations"]["metrics"]["schema"] = json.dumps({"type": "struct", "fields": [{"name": "a", "type": "integer"}, {"name": "b", "type": "long"}]})
        with self.assertRaises(VERIFY.VerificationError):
            VERIFY.verify_inspector(mismatch, manifest)

    def test_expected_edge_years_use_readonly_fixture_oracle_input(self):
        oracle = json.loads((HERE / ".." / ".." / "datasets" / "phase6" / "synthetic" / "expected-hand-checks.json").read_text())
        fixture_root = HERE / ".." / ".." / "datasets" / "phase6" / "synthetic" / "graph-export" / "schema_version=1"
        years = VERIFY.read_fixture_work_years(fixture_root)
        expected = VERIFY.expected_edges_for_window(oracle, "inclusive2020to2023", years)
        self.assertEqual(expected["r-a|r-b"]["firstCollaborationYear"], 2020)
        self.assertEqual(expected["r-a|r-b"]["lastCollaborationYear"], 2020)
        self.assertNotEqual(expected["r-a|r-b"]["lastCollaborationYear"], 2025)

    def test_partition_derived_bridge_corruption_fails(self):
        oracle = {
            "population": {"researchers": ["r-a", "r-b", "r-f"]},
            "temporalWindows": {
                "early": {"includedWorks": [], "metrics": {}},
                "late": {"includedWorks": [], "metrics": {}},
            },
        }
        rows = {
            "communities": [
                {"researcher_id": "r-a", "community_id": "c1", "community_size": 2, "converged": True, "validity_status": "valid", "schedule_passes": 1, "iterations": 1, "window_label": "early"},
                {"researcher_id": "r-b", "community_id": "c1", "community_size": 2, "converged": True, "validity_status": "valid", "schedule_passes": 1, "iterations": 1, "window_label": "early"},
                {"researcher_id": "r-f", "community_id": "c2", "community_size": 1, "converged": True, "validity_status": "valid", "schedule_passes": 1, "iterations": 1, "window_label": "early"},
                {"researcher_id": "r-a", "community_id": "c9", "community_size": 1, "converged": True, "validity_status": "valid", "schedule_passes": 1, "iterations": 1, "window_label": "late"},
                {"researcher_id": "r-b", "community_id": "c8", "community_size": 1, "converged": True, "validity_status": "valid", "schedule_passes": 1, "iterations": 1, "window_label": "late"},
                {"researcher_id": "r-f", "community_id": "c7", "community_size": 1, "converged": True, "validity_status": "valid", "schedule_passes": 1, "iterations": 1, "window_label": "late"},
            ],
            "edges": [
                {"researcher_a": "r-a", "researcher_b": "r-b", "window_label": "early"},
                {"researcher_a": "r-a", "researcher_b": "r-b", "window_label": "late"},
            ],
            "participation": [
                {"researcher_id": "r-a", "degree": 1, "participation_coefficient": 0.0, "distinct_neighbor_communities": 1, "cross_community_degree": 0, "window_label": "early"},
                {"researcher_id": "r-b", "degree": 1, "participation_coefficient": 0.0, "distinct_neighbor_communities": 1, "cross_community_degree": 0, "window_label": "early"},
                {"researcher_id": "r-f", "degree": 0, "participation_coefficient": 0.0, "distinct_neighbor_communities": 0, "cross_community_degree": 0, "window_label": "early"},
                {"researcher_id": "r-a", "degree": 1, "participation_coefficient": 0.0, "distinct_neighbor_communities": 1, "cross_community_degree": 1, "window_label": "late"},
                {"researcher_id": "r-b", "degree": 1, "participation_coefficient": 0.0, "distinct_neighbor_communities": 1, "cross_community_degree": 1, "window_label": "late"},
                {"researcher_id": "r-f", "degree": 0, "participation_coefficient": 0.0, "distinct_neighbor_communities": 0, "cross_community_degree": 0, "window_label": "late"},
            ],
            "community-edges": [{"researcher_a": "r-a", "researcher_b": "r-b", "community_a": "c9", "community_b": "c8", "window_label": "late"}],
        }
        VERIFY._verify_communities_and_bridges(rows, oracle, {}, {})
        rows["communities"][0]["converged"] = False
        rows["communities"][0]["validity_status"] = "exhausted-invalid"
        with self.assertRaises(VERIFY.VerificationError):
            VERIFY._verify_communities_and_bridges(rows, oracle, {}, {})
        rows["communities"][0]["converged"] = True
        rows["communities"][0]["validity_status"] = "valid"
        rows["participation"][4]["cross_community_degree"] = 0
        with self.assertRaises(VERIFY.VerificationError):
            VERIFY._verify_communities_and_bridges(rows, oracle, {}, {})

    def test_invalid_community_validity_flag_rejects_derived_exports(self):
        oracle = {
            "population": {"researchers": ["r-a"]},
            "temporalWindows": {"early": {"includedWorks": [], "metrics": {}}},
        }
        rows = {
            "communities": [{"researcher_id": "r-a", "community_id": "c1", "community_size": 1, "converged": False, "validity_status": "exhausted-invalid", "schedule_passes": 1, "iterations": 1, "window_label": "early"}],
        }
        with self.assertRaises(VERIFY.VerificationError):
            VERIFY._verify_communities_and_bridges(rows, oracle, {}, {})

    def test_schedule_passes_is_a_bounded_integer_count(self):
        def rows(schedule_passes):
            return {"communities": [{
                "researcher_id": "r-a",
                "community_id": "c1",
                "community_size": 1,
                "converged": True,
                "validity_status": "valid",
                "schedule_passes": schedule_passes,
                "iterations": 3,
                "window_label": "early",
            }]}

        for value in (0, 1, 3):
            VERIFY._require_valid_community_exports(rows(value), "early")
        for value in (True, False, -1, "1", 4):
            with self.subTest(value=value):
                with self.assertRaises(VERIFY.VerificationError):
                    VERIFY._require_valid_community_exports(rows(value), "early")

    def test_overlap_corruption_fails_without_relying_on_label_stability(self):
        partitions = {
            "early": {"r-a": "old-1", "r-b": "old-1", "r-f": "old-2"},
            "late": {"r-a": "new-9", "r-b": "new-8", "r-f": "new-7"},
        }
        oracle = {"temporalWindows": {"early": {}, "late": {}}}
        rows = {"temporal-community-overlap": [
            {"previous_community_id": "old-1", "current_community_id": "new-9", "intersection_count": 1, "previous_size": 2, "current_size": 1, "union_size": 2, "membership_jaccard": 0.5, "previous_window": "early", "current_window": "late"},
            {"previous_community_id": "old-1", "current_community_id": "new-8", "intersection_count": 1, "previous_size": 2, "current_size": 1, "union_size": 2, "membership_jaccard": 0.5, "previous_window": "early", "current_window": "late"},
            {"previous_community_id": "old-2", "current_community_id": "new-7", "intersection_count": 1, "previous_size": 1, "current_size": 1, "union_size": 1, "membership_jaccard": 1.0, "previous_window": "early", "current_window": "late"},
        ]}
        VERIFY._verify_temporal_overlaps(rows, oracle, partitions, {}, "temporal-community-overlap")
        rows["temporal-community-overlap"][0]["membership_jaccard"] = 1.0
        with self.assertRaises(VERIFY.VerificationError):
            VERIFY._verify_temporal_overlaps(rows, oracle, partitions, {}, "temporal-community-overlap")

    def test_community_validity_accepts_temporal_pair_scope_and_rejects_invalid_metadata(self):
        rows = {
            "communities": [{
                "researcher_id": "r-a", "community_id": "c1", "community_size": 1,
                "converged": True, "validity_status": "valid", "schedule_passes": 1,
                "iterations": 1, "window_label": "early",
            }],
            "temporal-community-overlap": [{
                "previous_community_id": "c1", "current_community_id": "c2",
                "intersection_count": 1, "previous_size": 1, "current_size": 1,
                "union_size": 1, "membership_jaccard": 1.0,
                "previous_window": "early", "current_window": "late",
            }],
        }
        VERIFY._require_valid_community_exports(rows, "early")
        rows["temporal-community-overlap"][0]["community_valid"] = False
        with self.assertRaises(VERIFY.VerificationError):
            VERIFY._require_valid_community_exports(rows, "early")

    def test_temporal_derived_row_without_pair_scope_fails_closed(self):
        rows = {
            "communities": [{
                "researcher_id": "r-a", "community_id": "c1", "community_size": 1,
                "converged": True, "validity_status": "valid", "schedule_passes": 0,
                "iterations": 0, "window_label": "early",
            }],
            "temporal-community-overlap": [{"intersection_count": 1}],
        }
        with self.assertRaisesRegex(VERIFY.VerificationError, "previous_window/current_window"):
            VERIFY._require_valid_community_exports(rows, "early")

    def test_load_manifest_row_count_corruption_fails(self):
        schema = json.dumps({"type": "struct", "fields": [{"name": "value", "type": "long"}]})
        rows = {"metrics": [{"value": 1}], "load-manifests": [
            {"destination": destination, "relation": "metrics", "source_location": "/outputs/output/metrics", "row_count": 1, "schema_json": schema}
            for destination in ("neptune", "dynamodb", "s3", "s3vectors")
        ]}
        VERIFY.verify_bounded_load_manifests(rows)
        root_manifest = {"relations": [{"relation": "metrics", "count": 1, "location": "/outputs/output/metrics", "schema": json.loads(schema)}]}
        VERIFY.verify_bounded_load_manifests(rows, root_manifest)
        VERIFY.verify_load_manifest_metadata({"load-manifests": rows["load-manifests"]}, root_manifest)
        root_manifest["relations"][0]["schema"]["fields"][0]["type"] = "string"
        with self.assertRaises(VERIFY.VerificationError):
            VERIFY.verify_bounded_load_manifests(rows, root_manifest)
        with self.assertRaises(VERIFY.VerificationError):
            VERIFY.verify_load_manifest_metadata({"load-manifests": rows["load-manifests"] * 251}, root_manifest)
        root_manifest["relations"][0]["schema"]["fields"][0]["type"] = "long"
        root_manifest["relations"][0]["location"] = "/other/output/metrics"
        with self.assertRaises(VERIFY.VerificationError):
            VERIFY.verify_bounded_load_manifests(rows, root_manifest)
        rows["load-manifests"][0]["row_count"] = 2
        with self.assertRaises(VERIFY.VerificationError):
            VERIFY.verify_bounded_load_manifests(rows)

    def test_count_parser_accepts_canonical_decimal_strings_and_rejects_ambiguous_values(self):
        self.assertEqual(VERIFY.parse_count("16", "count"), 16)
        self.assertEqual(VERIFY.parse_count(str((1 << 63) - 1), "count"), (1 << 63) - 1)
        for invalid in (True, 1.0, -1, "01", " 16", "+16", "-1", "1.0", "NaN", str(1 << 63)):
            with self.subTest(invalid=invalid):
                with self.assertRaises(VERIFY.VerificationError):
                    VERIFY.parse_count(invalid, "count")

    def test_manifest_location_is_fail_closed_even_when_local_relation_exists(self):
        with tempfile.TemporaryDirectory() as directory:
            output_root = Path(directory)
            (output_root / "metrics").mkdir()
            manifest = {
                "relations": [{
                    "relation": "metrics",
                    "count": "1",
                    "location": str(output_root / "wrong-prefix" / "metrics"),
                    "schema": {"type": "struct", "fields": []},
                }]
            }
            with self.assertRaisesRegex(VERIFY.VerificationError, "manifest location does not exist"):
                VERIFY.verify_manifest(manifest, output_root)


if __name__ == "__main__":
    unittest.main()
