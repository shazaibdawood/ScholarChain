"""Cross-module checks over the exact, hash-bound Phase 6 local outputs.

These tests read only the output roots named by the Phase 7 relation and hash
inventories. They do not call storage adapters or any cloud service.
"""

from __future__ import annotations

import hashlib
import json
import re
import unittest
from pathlib import Path

try:
    import pyarrow.parquet as parquet
except ImportError:  # The repo deliberately does not add PyArrow as a dependency.
    parquet = None


REPO = Path(__file__).resolve().parents[2]
EVIDENCE = REPO / "docs" / "agent-runs" / "phase-06" / "local-closure-20261114-v2"
RELATIONS = json.loads((EVIDENCE / "phase7-relation-schema-inventory.json").read_text())
HASHES = json.loads((EVIDENCE / "phase7-artifact-hash-inventory.json").read_text())
AUDIT = json.loads((EVIDENCE / "phase7-storage-contract-audit.json").read_text())
HASH_RUNS = {item["run"]: item for item in HASHES["runs"] if item["exists"]}
ID_RE = re.compile(r"^(researcher|work):scholarchain:phase6:[0-9a-f]{64}$")


def _table(root: Path, relation: str):
    root = root.resolve()
    relation_path = (root / relation).resolve()
    if not relation_path.is_relative_to(root):
        raise AssertionError(f"relation path escaped fixture root: {relation}")
    parts = sorted(relation_path.rglob("*.parquet"))
    if not parts:
        raise AssertionError(f"missing parquet relation: {relation}")
    for part in parts:
        if not part.resolve().is_relative_to(root):
            raise AssertionError(f"parquet path escaped fixture root: {part}")
    return parquet.read_table(parts)


@unittest.skipIf(parquet is None, "PyArrow is an existing local runtime prerequisite")
class LocalPhase6StorageFixtureTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.runs = RELATIONS["runs"]

    def test_inventory_is_bound_to_two_actual_runs_and_29_relations(self):
        self.assertEqual({run["run"] for run in self.runs}, set(HASH_RUNS))
        self.assertEqual(len(self.runs), 2)
        for run in self.runs:
            self.assertEqual(len(run["relations"]), 29)
            self.assertEqual(run["runId"], HASH_RUNS[run["run"]]["runId"])
            self.assertTrue(Path(run["hostOutputRoot"]).is_dir())
            self.assertEqual(run["windowPolicy"], "inclusive")
            self.assertEqual(len(run["windows"]), 2)

    def test_all_462_hash_bound_files_match_without_escaping_fixture_roots(self):
        total = 0
        for run in self.runs:
            root = Path(run["hostOutputRoot"]).resolve()
            inventory = HASH_RUNS[run["run"]]
            for record in inventory["files"]:
                relative = Path(record["path"])
                self.assertFalse(relative.is_absolute(), record["path"])
                self.assertNotIn("..", relative.parts, record["path"])
                candidate = (root / relative).resolve()
                self.assertEqual(candidate, root / relative)
                raw = candidate.read_bytes()
                self.assertEqual(len(raw), record["bytes"], record["path"])
                digest = hashlib.sha256(raw).hexdigest()
                self.assertEqual(digest, record["sha256"], record["path"])
                total += 1
        self.assertEqual(total, 462)

    def test_normalized_scala_fixture_is_byte_bound_to_actual_rows_and_schema_inventory(self):
        fixture_path = REPO / "tests" / "phase7" / "fixtures" / "acquired-connected-phase6.json"
        fixture_bytes = fixture_path.read_bytes()
        fixture = json.loads(fixture_bytes)
        source = fixture["sourceProof"]
        acquired = next(run for run in self.runs if run["run"] == "acquired-connected")
        bound = HASH_RUNS["acquired-connected"]
        inventory_path = EVIDENCE / "phase7-relation-schema-inventory.json"
        hashes_path = EVIDENCE / "phase7-artifact-hash-inventory.json"
        audit_path = EVIDENCE / "phase7-storage-contract-audit.json"
        self.assertEqual(source["runId"], acquired["runId"])
        self.assertEqual(source["bindingFileSha256"], HASHES["bindingFileSha256"])
        self.assertEqual(source["relationInventorySha256"], hashlib.sha256(inventory_path.read_bytes()).hexdigest())
        self.assertEqual(source["artifactInventorySha256"], hashlib.sha256(hashes_path.read_bytes()).hexdigest())
        self.assertEqual(source["storageAuditSha256"], hashlib.sha256(audit_path.read_bytes()).hexdigest())
        self.assertEqual(source["files"], [{key: file[key] for key in ("path", "bytes", "sha256")} for file in bound["files"]])
        self.assertEqual(fixture["maxFiles"], len(bound["files"]))
        self.assertEqual(fixture["maxRows"], sum(int(relation["count"]) for relation in acquired["relations"]))
        actual_relations = {item["relation"]: item for item in acquired["relations"]}
        normalized = {item["name"]: item for item in fixture["relations"]}
        self.assertEqual(set(normalized), set(actual_relations))
        for name, item in normalized.items():
            spec = actual_relations[name]
            canonical_schema = json.dumps(spec["schema"], sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode("utf-8")
            self.assertEqual(item["schema"], spec["schema"])
            self.assertEqual(item["schemaSha256CanonicalJson"], hashlib.sha256(canonical_schema).hexdigest())
            self.assertEqual(item["schemaSha256CanonicalJson"], spec["schemaSha256CanonicalJson"])
            source_files = [{"path": file["path"], "bytes": file["bytes"], "sha256": file["sha256"]}
                            for file in bound["files"] if file["path"].startswith(name + "/")]
            self.assertEqual(item["sourceArtifacts"], source_files)
            actual = _table(Path(acquired["hostOutputRoot"]), name)
            self.assertEqual(item["fields"], [field["name"] for field in spec["schema"]["fields"]])
            self.assertEqual(item["rows"], json.loads(json.dumps(actual.to_pylist(), ensure_ascii=False)))
        self.assertEqual(fixture["mappings"], [
            {"destination": row["destination"], "relation": row["relation"],
             "rowCount": row["row_count"], "source": row["source_location"]}
            for row in _table(Path(acquired["hostOutputRoot"]), "load-manifests").to_pylist()
        ])

    def test_all_relations_match_recorded_counts_and_schema_names(self):
        for run in self.runs:
            root = Path(run["hostOutputRoot"])
            for spec in run["relations"]:
                with self.subTest(run=run["run"], relation=spec["relation"]):
                    actual = _table(root, spec["relation"])
                    self.assertEqual(actual.num_rows, int(spec["count"]))
                    recorded = [field["name"] for field in spec["schema"]["fields"]]
                    self.assertEqual(set(actual.column_names), set(recorded))

    def test_empty_relations_remain_typed_and_readable(self):
        always_empty = {
            "community-edges",
            "source-integrity-violations",
            "work-year-conflicts",
        }
        for run in self.runs:
            with self.subTest(run=run["run"]):
                specs = {item["relation"]: item for item in run["relations"]}
                empty = {name for name, item in specs.items() if item["count"] == "0"}
                self.assertTrue(always_empty.issubset(empty))
                if run["run"] == "synthetic-full-oracle-r2":
                    self.assertEqual(empty, always_empty | {"institutions", "topics", "venues"})
                else:
                    self.assertEqual(empty, always_empty)
                for name in empty:
                    self.assertEqual(_table(Path(run["hostOutputRoot"]), name).num_rows, 0)

    def test_run_provenance_is_consistent_across_rows_and_load_descriptors(self):
        for run in self.runs:
            root = Path(run["hostOutputRoot"])
            for name in ("nodes", "edges", "edge-evidence", "paths", "metrics", "communities", "components", "coreness", "semantic-summaries", "load-manifests"):
                table = _table(root, name)
                if "run_id" in table.column_names:
                    self.assertEqual(set(table["run_id"].to_pylist()), {run["runId"]}, (run["run"], name))
            manifest = _table(root, "load-manifests")
            self.assertEqual(manifest.num_rows, 33)
            for row in manifest.to_pylist():
                self.assertEqual(row["run_id"], run["runId"])
                self.assertEqual(row["source_snapshot"], run["sourceSnapshot"])
                self.assertEqual(row["policy_version"], run["policyVersion"])
                self.assertTrue(row["source_location"].startswith("/outputs/output/"))

    def test_stable_ids_and_graph_references_are_closed(self):
        for run in self.runs:
            root = Path(run["hostOutputRoot"])
            nodes = _table(root, "nodes").to_pylist()
            node_by_id = {row["node_id"]: row for row in nodes}
            self.assertEqual(len(node_by_id), len(nodes))
            for node in nodes:
                prefix = node["node_id"].split(":", 1)[0]
                self.assertEqual(prefix, node["node_type"].lower())
                if node["node_type"] in {"Researcher", "Work"}:
                    self.assertRegex(node["node_id"], ID_RE)

            edges = _table(root, "edges").to_pylist()
            evidence = _table(root, "edge-evidence").to_pylist()
            for edge in edges:
                self.assertIn(edge["researcher_a"], node_by_id)
                self.assertIn(edge["researcher_b"], node_by_id)
                self.assertEqual(node_by_id[edge["researcher_a"]]["node_type"], "Researcher")
                self.assertEqual(node_by_id[edge["researcher_b"]]["node_type"], "Researcher")
                self.assertLess(edge["researcher_a"], edge["researcher_b"])
                supporting = [
                    row for row in evidence
                    if row["researcher_a"] == edge["researcher_a"]
                    and row["researcher_b"] == edge["researcher_b"]
                    and row["window_label"] == edge["window_label"]
                ]
                self.assertEqual(len(supporting), edge["joint_publication_count"])
                self.assertEqual(min(row["year"] for row in supporting), edge["first_year"])
                self.assertEqual(max(row["year"] for row in supporting), edge["last_year"])
            for row in evidence:
                self.assertIn(row["researcher_a"], node_by_id)
                self.assertIn(row["researcher_b"], node_by_id)
                self.assertIn(row["work_id"], node_by_id)
                self.assertRegex(row["evidence_id"], r"^edge-evidence:[0-9a-f]{64}$")
            self.assertEqual(len({row["evidence_id"] for row in evidence}), len(evidence))

    def test_found_paths_have_one_supported_work_per_hop(self):
        for run in self.runs:
            root = Path(run["hostOutputRoot"])
            evidence = _table(root, "edge-evidence").to_pylist()
            edge_support = {(e["researcher_a"], e["researcher_b"], e["window_label"], e["work_id"]) for e in evidence}
            for path in _table(root, "paths").to_pylist():
                researchers = path["path_researchers"]
                works = path["path_work_ids"]
                if path["status"] == "Found":
                    self.assertEqual(path["hops"], len(works))
                    self.assertEqual(len(researchers), path["hops"] + 1)
                    for left, right, work in zip(researchers, researchers[1:], works):
                        key = (min(left, right), max(left, right), path["window_label"], work)
                        self.assertIn(key, edge_support)
                elif path["status"] == "SelfQuery":
                    self.assertEqual(path["hops"], 0)
                    self.assertEqual(researchers, [path["source_id"]])
                    self.assertEqual(works, [])
                elif path["status"] in {"Disconnected", "MissingTarget"}:
                    self.assertEqual(researchers, [])
                    self.assertEqual(works, [])

    def test_metric_dimensions_and_window_bounds_remain_separate(self):
        required = {"P_r", "C_r", "T_r", "A_r", "M_r", "W_r"}
        for run in self.runs:
            root = Path(run["hostOutputRoot"])
            rows = _table(root, "metrics").to_pylist()
            for row in rows:
                self.assertTrue(required.issubset(row))
                self.assertEqual(row["P_r"], row["publication_count"])
                self.assertEqual(row["C_r"], row["distinct_coauthor_count"])
                self.assertEqual(row["T_r"], row["total_coauthor_occurrences"])
                self.assertEqual(row["A_r"], row["average_coauthors_per_paper"])
                self.assertEqual(row["M_r"], row["maximum_coauthors_on_one_paper"])
                self.assertAlmostEqual(row["W_r"], row["weighted_degree"])
                self.assertGreaterEqual(row["P_r"], 0)
                self.assertGreaterEqual(row["C_r"], 0)
                self.assertGreaterEqual(row["T_r"], row["C_r"])
            windows = {item["label"]: item for item in run["windows"]}
            for relation in ("edges", "edge-evidence", "metrics", "communities", "components", "paths"):
                for row in _table(root, relation).to_pylist():
                    window = windows[row["window_label"]]
                    self.assertEqual(row["window_start"], window["start"])
                    self.assertEqual(row["window_end"], window["end"])
                    if "year" in row and row["year"] is not None:
                        self.assertLessEqual(window["start"], row["year"])
                        self.assertLessEqual(row["year"], window["end"])

    def test_statuses_keep_conflict_unresolved_fallback_and_empty_distinct(self):
        expected = {
            "synthetic-full-oracle-r2": {"accepted", "rejected", "unresolved", "conflict", "unlinked-fallback"},
            "acquired-connected": {"unresolved", "conflict", "unlinked-fallback"},
        }
        for run in self.runs:
            observations = _table(Path(run["hostOutputRoot"]), "authorship-observations").to_pylist()
            statuses = {row["status"] for row in observations}
            self.assertTrue(expected[run["run"]].issubset(statuses))
            missing_provenance = [row for row in observations if not row["decision_run_id"] or not row["decision_policy_version"]]
            self.assertEqual(len(missing_provenance), 1)
            self.assertEqual(missing_provenance[0]["status"], "unlinked-fallback")

    def test_vector_source_is_summary_only_and_does_not_claim_embeddings(self):
        for run in self.runs:
            root = Path(run["hostOutputRoot"])
            summaries = _table(root, "semantic-summaries").to_pylist()
            vectors = [row for row in _table(root, "load-manifests").to_pylist() if row["destination"] == "s3vectors"]
            self.assertEqual(len(vectors), 1)
            self.assertEqual(vectors[0]["relation"], "semantic-summaries")
            self.assertTrue(summaries)
            self.assertTrue(all(row["summary_text"] for row in summaries if row["summary_text"] is not None))
            self.assertEqual(sum(not row["summary_text"] for row in summaries), 1 if run["run"] == "synthetic-full-oracle-r2" else 0)
            schema = json.loads(vectors[0]["schema_json"])
            names = {field["name"] for field in schema["fields"]}
            self.assertIn("summary_text", names)
            self.assertFalse({"embedding", "vector", "index_name", "vector_key"} & names)
            self.assertEqual(AUDIT["overall"]["phase7_storage_adapters_present"], False)


if __name__ == "__main__":
    unittest.main()
