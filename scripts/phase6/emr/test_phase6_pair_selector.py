import copy
import hashlib
import json
import unittest
from unittest.mock import patch

import phase6_pair_selector as selector
from phase6_pair_selector import (
    canonical_json_bytes,
    derive_phase6_inputs,
    policy_sha256,
)


def sha(value: bytes) -> str:
    return hashlib.sha256(value).hexdigest()


def row_prov(run_id: str, source_id: str) -> dict:
    return {"runId": run_id, "sourceRecordId": source_id}


class Phase6PairSelectorTests(unittest.TestCase):
    def setUp(self):
        self.phase4_run = "run-1fe01083-fb80-4cdd-b2f2-a247ddd2bf3c"
        self.spark_run = "run-fc029aea-097d-49e0-8dc0-abaf12f8b78f"
        self.config = {
            "runId": self.spark_run,
            "sourceSnapshot": "hdfs:///scholarchain/phase4/" + self.phase4_run,
            "sourceHash": "unavailable",
            "resolutionHash": "unavailable",
            "policyVersion": "phase5-current",
            "windows": [{"label": "early", "startYear": 2000, "endYear": 2010}],
            "selectedQueries": [],
            "partitions": 1,
            "maxComponentIterations": 100,
        }
        self.config_raw = canonical_json_bytes(self.config).decode("utf-8")
        self.binding = {"configSha256": sha(self.config_raw.encode()), "runId": self.spark_run, "sourceRun": self.phase4_run}
        self.binding_raw = canonical_json_bytes(self.binding).decode("utf-8")
        self.config_ref = {
            "uri": "s3://synthetic-test/config.json",
            "versionId": "synthetic-config-version",
            "sha256": sha(self.config_raw.encode()),
            "bytes": len(self.config_raw.encode()),
        }
        self.binding_ref = {
            "uri": "s3://synthetic-test/binding.json",
            "versionId": "synthetic-binding-version",
            "sha256": sha(self.binding_raw.encode()),
            "bytes": len(self.binding_raw.encode()),
        }
        self.authority = {
            "host": "host-source-commit",
            "app": "qualified-app-source",
            "runId": self.spark_run,
            "clusterId": "derived-after-apply",
            "planSha256": "a" * 64,
            "operation": "phase6-spark-run",
        }
        self.provenance = {
            "phase4RunId": self.phase4_run,
            "phase4OutputManifestSha256": "b" * 64,
            "graphRelationInventorySha256": "c" * 64,
            "resolutionSha256": "",
        }
        self.authors = [
            {"mentionId": "mention:z", "workId": "work:2", "year": 2004, "provenance": row_prov(self.phase4_run, "ap-z")},
            {"mentionId": "mention:a", "workId": "work:2", "year": 2004, "provenance": row_prov(self.phase4_run, "ap-a")},
            {"mentionId": "mention:c", "workId": "work:1", "year": 2005, "provenance": row_prov(self.phase4_run, "ap-c")},
            {"mentionId": "mention:d", "workId": "work:1", "year": 2005, "provenance": row_prov(self.phase4_run, "ap-d")},
        ]
        self.works = [
            {"workId": "work:2", "year": 2004, "provenance": row_prov(self.phase4_run, "w-2")},
            {"workId": "work:1", "year": 2005, "provenance": row_prov(self.phase4_run, "w-1")},
        ]
        self.pairs = [
            {"mentionA": "mention:z", "mentionB": "mention:a", "workId": "work:2", "year": 2004, "provenance": row_prov(self.phase4_run, "pc-z-a")},
            {"mentionA": "mention:c", "mentionB": "mention:d", "workId": "work:1", "year": 2005, "provenance": row_prov(self.phase4_run, "pc-c-d")},
        ]
        self.resolution = {"accepted": [], "rejected": [], "unresolved": [], "conflicts": []}
        self.resolution_raw = canonical_json_bytes(self.resolution).decode("utf-8")
        self.provenance["resolutionSha256"] = sha(self.resolution_raw.encode())

    def call(self, **overrides):
        has_resolution_map = "resolution_json" in overrides
        has_resolution_raw = "resolution_json_utf8" in overrides
        has_provenance = "phase4_provenance" in overrides
        resolution_map = overrides.pop("resolution_json", self.resolution)
        resolution_raw = overrides.pop(
            "resolution_json_utf8", canonical_json_bytes(resolution_map).decode("utf-8")
        )
        provenance = copy.deepcopy(overrides.pop("phase4_provenance", self.provenance))
        if has_resolution_map and not has_resolution_raw and not has_provenance:
            provenance["resolutionSha256"] = sha(resolution_raw.encode())
        args = {
            "expected_policy_sha256": policy_sha256(),
            "config_template_ref": self.config_ref,
            "binding_template_ref": self.binding_ref,
            "authority_context": self.authority,
            "phase4_provenance": provenance,
            "author_papers": self.authors,
            "work_rows": self.works,
            "pair_candidates": self.pairs,
            "resolution_json_utf8": resolution_raw,
            "window_label": "early",
        }
        args.update(overrides)
        return derive_phase6_inputs(self.config_raw, self.binding_raw, **args)

    def test_selects_lexicographically_smallest_actual_pair_independent_of_input_order(self):
        first = self.call()
        second = self.call(pair_candidates=list(reversed(self.pairs)))
        self.assertEqual(first["selectedPair"], second["selectedPair"])
        self.assertIn(first["selectedPair"]["nativeWorkId"], {"work:1", "work:2"})
        self.assertEqual(first["phase4Outputs"]["phase4RunId"], self.phase4_run)

    def test_only_allowlisted_config_and_binding_fields_change(self):
        receipt = self.call()
        self.assertEqual(
            set(receipt),
            {
                "schema",
                "authority",
                "templateConfig",
                "templateExecutionBinding",
                "selectorSourceSha256",
                "selectionPolicySha256",
                "selectedPair",
                "phase4Outputs",
                "actualConfig",
                "actualExecutionBinding",
                "jsonPathDiff",
            },
        )
        actual_config = json.loads(receipt["actualConfig"]["rawUtf8"])
        actual_binding = json.loads(receipt["actualExecutionBinding"]["rawUtf8"])
        self.assertEqual(actual_config["selectedQueries"], [{"source": receipt["selectedPair"]["source"], "target": receipt["selectedPair"]["target"]}])
        actual_config["selectedQueries"] = []
        self.assertEqual(actual_config, self.config)
        actual_binding["configSha256"] = self.binding["configSha256"]
        self.assertEqual(actual_binding, self.binding)
        self.assertEqual(receipt["actualConfig"]["sha256"], sha(receipt["actualConfig"]["rawUtf8"].encode()))
        self.assertEqual(receipt["actualExecutionBinding"]["sha256"], sha(receipt["actualExecutionBinding"]["rawUtf8"].encode()))
        self.assertEqual(receipt["jsonPathDiff"], {"config": ["/selectedQueries"], "executionBinding": ["/configSha256"]})
        self.assertEqual(receipt["templateConfig"]["uri"], self.config_ref["uri"])

    def test_refuses_empty_or_identity_linked_pair_set(self):
        with self.assertRaisesRegex(ValueError, "no eligible actual"):
            self.call(pair_candidates=[])
        linked = copy.deepcopy(self.resolution)
        linked["accepted"] = [
            {"sourceId": "mention:a", "targetId": "researcher:canonical:a"},
            {"sourceId": "mention:c", "targetId": "researcher:canonical:c"},
        ]
        with self.assertRaisesRegex(ValueError, "no eligible actual"):
            self.call(resolution_json=linked)

    def test_requires_both_authorship_memberships_for_same_work(self):
        with self.assertRaisesRegex(ValueError, "no eligible actual"):
            self.call(
                author_papers=[row for row in self.authors if row["workId"] == "work:1" and row["mentionId"] != "mention:d"],
                pair_candidates=[self.pairs[1]],
            )

    def test_rejects_unbound_run_or_window_rows(self):
        bad = copy.deepcopy(self.pairs)
        bad[0]["provenance"]["runId"] = "run-wrong"
        with self.assertRaisesRegex(ValueError, "does not match"):
            self.call(pair_candidates=bad)
        with self.assertRaisesRegex(ValueError, "window_label"):
            self.call(window_label="late")

    def test_config_binding_and_authority_must_share_the_approved_phase6_run(self):
        wrong_authority = dict(self.authority, runId="run-00000000-0000-4000-8000-000000000000")
        with self.assertRaisesRegex(ValueError, "authority_context.runId"):
            self.call(authority_context=wrong_authority)
        wrong_binding = dict(self.binding, runId="run-00000000-0000-4000-8000-000000000000")
        wrong_binding_raw = canonical_json_bytes(wrong_binding).decode()
        wrong_ref = {
            **self.binding_ref,
            "sha256": sha(wrong_binding_raw.encode()),
            "bytes": len(wrong_binding_raw.encode()),
        }
        with self.assertRaisesRegex(ValueError, "binding template runId"):
            derive_phase6_inputs(
                self.config_raw,
                wrong_binding_raw,
                expected_policy_sha256=policy_sha256(),
                config_template_ref=self.config_ref,
                binding_template_ref=wrong_ref,
                authority_context=self.authority,
                phase4_provenance=self.provenance,
                author_papers=self.authors,
                work_rows=self.works,
                pair_candidates=self.pairs,
                resolution_json_utf8=self.resolution_raw,
                window_label="early",
            )

    def test_row_iterables_stop_at_each_fixed_cap_plus_one(self):
        consumed = {"author": 0, "work": 0, "pair": 0}

        def rows(kind, template, count=20):
            for _ in range(count):
                consumed[kind] += 1
                yield copy.deepcopy(template)

        with patch.object(selector, "MAX_AUTHOR_PAPER_ROWS", 2):
            with self.assertRaisesRegex(ValueError, "author_papers exceeds its 2-row limit"):
                self.call(author_papers=rows("author", self.authors[0]))
        self.assertEqual(consumed["author"], 3)

        consumed["work"] = 0
        with patch.object(selector, "MAX_WORK_ROWS", 1):
            with self.assertRaisesRegex(ValueError, "work_rows exceeds its 1-row limit"):
                self.call(work_rows=rows("work", self.works[0]))
        self.assertEqual(consumed["work"], 2)

        consumed["pair"] = 0
        with patch.object(selector, "MAX_PAIR_CANDIDATE_ROWS", 1):
            with self.assertRaisesRegex(ValueError, "pair_candidates exceeds its 1-row limit"):
                self.call(pair_candidates=rows("pair", self.pairs[0]))
        self.assertEqual(consumed["pair"], 2)

    def test_resolution_and_retained_identifier_byte_caps_are_enforced(self):
        with patch.object(selector, "MAX_RESOLUTION_BYTES", 8):
            with self.assertRaisesRegex(ValueError, "resolution JSON exceeds its 8-byte limit"):
                self.call()
        with patch.object(selector, "MAX_RETAINED_ID_BYTES", 25):
            with self.assertRaisesRegex(ValueError, "retained identifiers exceed"):
                self.call()
        with patch.object(selector, "MAX_SINGLE_RETAINED_ID_BYTES", 5):
            with self.assertRaisesRegex(ValueError, "text limit"):
                self.call()

    def test_rejects_unapproved_policy_hash_and_template_mutations(self):
        with self.assertRaisesRegex(ValueError, "module-owned policy"):
            self.call(expected_policy_sha256="0" * 64)
        bad_binding = copy.deepcopy(self.binding)
        bad_binding["configSha256"] = "0" * 64
        bad_binding_raw = canonical_json_bytes(bad_binding).decode()
        with self.assertRaisesRegex(ValueError, "exact config template bytes"):
            derive_phase6_inputs(
                self.config_raw,
                bad_binding_raw,
                expected_policy_sha256=policy_sha256(),
                config_template_ref=self.config_ref,
                binding_template_ref={
                    **self.binding_ref,
                    "sha256": sha(bad_binding_raw.encode()),
                    "bytes": len(bad_binding_raw.encode()),
                },
                authority_context=self.authority,
                phase4_provenance=self.provenance,
                author_papers=self.authors,
                work_rows=self.works,
                pair_candidates=self.pairs,
                resolution_json_utf8=self.resolution_raw,
                window_label="early",
            )

    def test_rejects_ambiguous_or_nonfinite_template_json(self):
        duplicate = '{"runId":"x","runId":"y"}'
        with self.assertRaisesRegex(ValueError, "duplicate JSON key"):
            derive_phase6_inputs(
                duplicate,
                self.binding_raw,
                expected_policy_sha256=policy_sha256(),
                config_template_ref=self.config_ref,
                binding_template_ref=self.binding_ref,
                authority_context=self.authority,
                phase4_provenance=self.provenance,
                author_papers=self.authors,
                work_rows=self.works,
                pair_candidates=self.pairs,
                resolution_json_utf8=self.resolution_raw,
                window_label="early",
            )
        nonfinite = self.config_raw.replace('"maxComponentIterations":100', '"maxComponentIterations":NaN')
        with self.assertRaisesRegex(ValueError, "invalid JSON constant"):
            derive_phase6_inputs(
                nonfinite,
                self.binding_raw,
                expected_policy_sha256=policy_sha256(),
                config_template_ref={
                    **self.config_ref,
                    "sha256": sha(nonfinite.encode()),
                    "bytes": len(nonfinite.encode()),
                },
                binding_template_ref=self.binding_ref,
                authority_context=self.authority,
                phase4_provenance=self.provenance,
                author_papers=self.authors,
                work_rows=self.works,
                pair_candidates=self.pairs,
                resolution_json_utf8=self.resolution_raw,
                window_label="early",
            )
        duplicate_resolution = '{"accepted":[],"accepted":[],"rejected":[],"unresolved":[],"conflicts":[]}'
        duplicate_provenance = dict(
            self.provenance,
            resolutionSha256=sha(duplicate_resolution.encode()),
        )
        with self.assertRaisesRegex(ValueError, "duplicate JSON key"):
            self.call(
                resolution_json_utf8=duplicate_resolution,
                phase4_provenance=duplicate_provenance,
            )
        nonfinite_resolution = '{"accepted":[],"rejected":[],"unresolved":[],"conflicts":[],"extra":NaN}'
        nonfinite_provenance = dict(
            self.provenance,
            resolutionSha256=sha(nonfinite_resolution.encode()),
        )
        with self.assertRaisesRegex(ValueError, "invalid JSON constant"):
            self.call(
                resolution_json_utf8=nonfinite_resolution,
                phase4_provenance=nonfinite_provenance,
            )
        with self.assertRaisesRegex(ValueError, "raw SHA-256"):
            self.call(resolution_json_utf8=self.resolution_raw + " ")


if __name__ == "__main__":
    unittest.main()
