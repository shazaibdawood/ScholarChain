"""Independent, source-grounded Phase 5 checks.

These checks use only the accepted Phase 4 graph export and the frozen manifest;
they intentionally do not import the resolver or trust its output. They catch
fixture drift, duplicate inflation, profile-only input loss, and label leakage
before a Scala integration test is even able to run.
"""

from __future__ import annotations

import gzip
import csv
import hashlib
import json
from collections import Counter, defaultdict
from pathlib import Path
import unittest


ROOT = Path(__file__).resolve().parents[2]
MANIFEST = ROOT / "tests/phase5/fixtures/phase4-source-manifest.json"


class Phase5SourceContract(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.manifest = json.loads(MANIFEST.read_text(encoding="utf-8"))
        cls.export = ROOT / cls.manifest["graphExportRoot"]
        cls.candidates = []
        cls.kinds = Counter()
        for path in sorted(cls.export.glob("kind=*/*.gz")):
            kind = path.parent.name.removeprefix("kind=")
            cls.kinds[kind] += 1
            with gzip.open(path, "rt", encoding="utf-8") as stream:
                for line in stream:
                    record = json.loads(line)
                    if kind == "match-candidate":
                        cls.candidates.append(record)

    def test_manifest_and_part_digests_are_frozen(self) -> None:
        self.assertTrue(self.export.is_dir(), self.export)
        self.assertEqual(self.manifest["runId"], "run-c241111a-9085-4764-a348-bbf951506d2f")
        self.assertEqual(self.manifest["snapshotVersion"], "bounded-371e65562601f337")
        for name, expected in self.manifest["integrity"]["matchCandidatePartSha256"].items():
            actual = hashlib.sha256((self.export / "kind=match-candidate" / name).read_bytes()).hexdigest()
            self.assertEqual(actual, expected, name)

    def test_all_phase4_context_kinds_and_categories_are_present(self) -> None:
        required_kinds = set(self.manifest["sourceKindsRequired"])
        missing_kinds = sorted(required_kinds - self.kinds.keys())
        self.assertFalse(missing_kinds, f"missing manifest-required source kinds: {missing_kinds}")
        self.assertEqual(len(self.candidates), 60)
        self.assertEqual(Counter(r["entityType"] for r in self.candidates), {"Researcher": 30, "Work": 30})
        self.assertTrue(any(r["entityType"] == "Researcher" and r["sourceWorkId"] is None for r in self.candidates))
        self.assertTrue(
            any(
                r["entityType"] == "Researcher"
                and (r["sourceWorkId"] is None or r["targetWorkId"] is None)
                for r in self.candidates
            )
        )

    def test_duplicate_accounting_is_by_unordered_pair_and_entity_type(self) -> None:
        grouped = defaultdict(list)
        for row in self.candidates:
            pair = tuple(sorted((row["sourceRef"], row["targetRef"])))
            grouped[(row["entityType"], pair)].append(row)
        self.assertEqual(len(grouped), 46)
        self.assertEqual(sum(len(rows) - 1 for rows in grouped.values()), 14)
        self.assertGreater(sum(len(rows) > 1 for rows in grouped.values()), 0)

    def test_candidate_records_do_not_carry_human_labels_or_pair_shortcuts(self) -> None:
        forbidden = {"humanDecision", "rationale", "goldLabel", "sameEntity", "label"}

        def walk(value):
            if isinstance(value, dict):
                for key, child in value.items():
                    yield key
                    yield from walk(child)
            elif isinstance(value, list):
                for child in value:
                    yield from walk(child)

        for record in self.candidates:
            self.assertTrue(forbidden.isdisjoint(set(walk(record))), record["candidateId"])
            self.assertNotIn(record["candidateId"], record.get("features", {}))

    def test_provenance_is_source_bearing_and_consistent(self) -> None:
        for row in self.candidates:
            provenance = row["provenance"]
            self.assertEqual(provenance["runId"], self.manifest["runId"])
            self.assertEqual(provenance["snapshotVersion"], self.manifest["snapshotVersion"])
            self.assertTrue(provenance["sourceRecordId"])
            self.assertTrue(provenance["sourceUri"])
            self.assertTrue(provenance["parentIds"])

    def test_source_exact_index_keeps_namespace_and_authoritative_conflict(self) -> None:
        exact = []
        for path in sorted(self.export.glob("kind=exact-index/*.gz")):
            with gzip.open(path, "rt", encoding="utf-8") as stream:
                exact.extend(json.loads(line) for line in stream)
        orcid = [row for row in exact if row["identifier"].startswith("exact:orcid:")]
        self.assertEqual(len(orcid), 1)
        self.assertTrue(orcid[0]["conflict"])
        self.assertEqual(orcid[0]["count"], "2")
        self.assertTrue(all(ref["entityKind"] == "mention" for ref in orcid[0]["refs"]))
        self.assertNotEqual(orcid[0]["refs"][0]["ref"], orcid[0]["refs"][1]["ref"])

    def test_metadata_and_profile_envelopes_decode_as_context_without_fabricating_works(self) -> None:
        profiles = []
        metadata = []
        for path in sorted(self.export.glob("kind=profile/*.gz")):
            with gzip.open(path, "rt", encoding="utf-8") as stream:
                profiles.extend(json.loads(line) for line in stream)
        for path in sorted(self.export.glob("kind=metadata/*.gz")):
            with gzip.open(path, "rt", encoding="utf-8") as stream:
                metadata.extend(json.loads(line) for line in stream)
        self.assertTrue(profiles)
        self.assertTrue(metadata)
        for profile in profiles:
            self.assertIn("mention", profile)
            self.assertTrue(profile["mention"]["mentionId"].startswith("mention:"))
            self.assertTrue(profile["sourceIdentifier"])
            self.assertNotIn("work", profile)
            self.assertNotIn("workId", profile)
        for record in metadata:
            self.assertTrue(record["workId"].startswith("work:"))
            self.assertIn("provenance", record)
            self.assertIn("sourceRecordId", record["provenance"])

    def test_human_packet_receipt_keeps_machine_and_human_fields_separate(self) -> None:
        review = ROOT / "datasets/phase5/review"
        manifest = json.loads((review / "manifest.json").read_text(encoding="utf-8"))
        self.assertEqual(manifest["records"], 360)
        self.assertEqual(manifest["work_records"], 120)
        self.assertEqual(manifest["researcher_records"], 240)
        self.assertFalse(manifest["human_labels_present"])
        with (review / "annotation.csv").open(newline="", encoding="utf-8") as stream:
            rows = list(csv.DictReader(stream))
        self.assertEqual(len(rows), 360)
        self.assertEqual(len({row["pair_id"] for row in rows}), 360)
        for row in rows:
            self.assertEqual(row["annotation_status"], "")
            self.assertEqual(row["human_choice"], "")
            self.assertEqual(row["human_rationale"], "")
        status = (ROOT / "datasets/phase5/STATUS.md").read_text(encoding="utf-8")
        self.assertIn("human labeling outstanding", status)

    def test_phase4_repair_variants_are_all_retained_for_downstream_conflict_detection(self) -> None:
        path = ROOT / "tests/phase4/repair01/fixtures/candidates-v4-order-0.jsonl"
        rows = []
        for line in path.read_text(encoding="utf-8").splitlines():
            _, payload = line.split("\t", 1)
            rows.append(json.loads(payload))
        self.assertEqual(len(rows), 4)
        self.assertEqual({row["work"]["workId"] for row in rows}, {"work:dblp:repair/conflict", "work:dblp:repair/distinct"})
        conflict = [row for row in rows if row["work"]["workId"].endswith("/conflict")]
        self.assertEqual(len(conflict), 3)
        self.assertEqual({row["work"]["title"] for row in conflict}, {"Deterministic title A", "Deterministic title B"})
        self.assertEqual({row["work"]["year"] for row in conflict}, {2024, 2025})
        self.assertEqual({row["work"]["authors"][1]["affiliations"][0] for row in conflict}, {"MIT", "Stanford"})


if __name__ == "__main__":
    unittest.main()
