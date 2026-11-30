"""Focused tests for the bounded title inventory tool."""

from __future__ import annotations

import hashlib
import contextlib
import io
import json
import tempfile
import unittest
from unittest import mock
from pathlib import Path

import title_unit_inventory as inventory


class TitleUnitInventoryTests(unittest.TestCase):
    def setUp(self) -> None:
        self.temp = tempfile.TemporaryDirectory()
        self.root = Path(self.temp.name)
        self.projection = self.root / "projection.json"
        self.receipt = self.root / "receipt.json"
        self.policy = self.root / "model.json"
        self.receipt.write_text("{}", encoding="utf-8")
        identity = {k: v for k, v in inventory.MODEL_FIELDS.items() if k not in {"modelVersion", "distanceMetric"}}
        self.policy.write_text(json.dumps({"identity": identity, "modelVersion": inventory.MODEL_FIELDS["modelVersion"], "distanceMetric": inventory.MODEL_FIELDS["distanceMetric"]}), encoding="utf-8")

    def tearDown(self) -> None:
        self.temp.cleanup()

    @staticmethod
    def row(key: str, title: str) -> dict[str, str]:
        return {"key": key, "title": title, "sourceFragmentSha256": "a" * 64}

    def write_rows(self, rows: list[dict[str, str]]) -> str:
        data = json.dumps(rows, ensure_ascii=False).encode("utf-8")
        self.projection.write_bytes(data)
        receipt = {
            "license": "CC0", "snapshot": "DBLP 2026-11-01",
            "files": {"projection.json": {"bytes": len(data), "sha256": hashlib.sha256(data).hexdigest()}},
            "outputs": {self.root.name: {"stats": {"selectedWorks": len(rows)}}},
        }
        self.receipt.write_text(json.dumps(receipt), encoding="utf-8")
        return hashlib.sha256(data).hexdigest()

    def run_build(self, sha: str, count: int = 1, output: str = "out.json") -> dict:
        receipt_sha = hashlib.sha256(self.receipt.read_bytes()).hexdigest()
        return inventory.build_inventory(self.projection, self.receipt, self.policy, sha, receipt_sha, count, self.root / output, self.root)

    def test_full_population_counts_continue_after_quota_and_selection_is_stable(self) -> None:
        eligible = "A sufficiently long scholarly title containing eight useful words for inclusion"
        rows = [self.row("first", eligible), self.row("duplicate", eligible.upper()),
                self.row("filler", "Untitled scholarly work with enough words to satisfy the length requirement")]
        sha = self.write_rows(rows)
        result = self.run_build(sha)
        obj = json.loads((self.root / "out.json").read_text(encoding="utf-8"))
        self.assertEqual(result["counts"]["rows"], 3)
        self.assertEqual(result["counts"]["duplicate_normalized"], 1)
        self.assertEqual(result["counts"]["filler_rejected"], 1)
        self.assertEqual(result["counts"]["unique_eligible"], 1)
        self.assertEqual(obj["items"][0]["dblpKey"], "first")
        self.assertEqual(obj["status"], "CANDIDATE_TEXT_UNITS_NOT_CHUNKS_OR_EMBEDDINGS")
        self.assertEqual({k: v for k, v in obj["modelBinding"].items() if k != "acceptedPolicySha256"}, inventory.MODEL_FIELDS)
        self.assertEqual(len(obj["modelBinding"]["acceptedPolicySha256"]), 64)
        self.assertIn("normalizedTitle", obj["items"][0])

    def test_cli_prints_bounded_compact_receipt_and_prefix_scan_count(self) -> None:
        title = "A sufficiently long scholarly title containing eight useful words for inclusion"
        sha = self.write_rows([self.row("k", title)])
        receipt_sha = hashlib.sha256(self.receipt.read_bytes()).hexdigest()
        output = io.StringIO()
        args = ["--projection", str(self.projection), "--receipt", str(self.receipt),
                "--model-policy", str(self.policy), "--expected-sha256", sha,
                "--expected-receipt-sha256", receipt_sha, "--count", "1",
                "--output", str(self.root / "cli-out.json"), "--allowed-root", str(self.root)]
        with contextlib.redirect_stdout(output):
            self.assertEqual(inventory.main(args), 0)
        stdout = output.getvalue()
        self.assertLessEqual(len(stdout.encode("utf-8")), 8 * 1024)
        self.assertNotIn("originalTitle", stdout)
        self.assertNotIn(title, stdout)
        summary = json.loads(stdout)
        artifact_bytes = (self.root / "cli-out.json").read_bytes()
        artifact = json.loads(artifact_bytes)
        self.assertEqual(summary["outputBytes"], len(artifact_bytes))
        self.assertEqual(summary["outputSha256"], hashlib.sha256(artifact_bytes).hexdigest())
        self.assertEqual(artifact["prefixSelectionCounts"]["rowsScannedAtSelection"], 1)
        self.assertEqual(artifact["counts"]["rows"], 1)

    def test_output_write_crossing_deadline_preserves_partial_file_without_success(self) -> None:
        title = "A sufficiently long scholarly title containing eight useful words for inclusion"
        sha = self.write_rows([self.row("k", title)])
        target = self.root / "partial.json"
        real_fdopen = inventory.os.fdopen
        clock = [0.0]

        class AdvancingWriter:
            def __init__(self, stream):
                self.stream = stream

            def write(self, data):
                written = self.stream.write(data[:17])
                clock[0] = inventory.MAX_SECONDS + 1
                return written

            def flush(self):
                self.stream.flush()

            def close(self):
                self.stream.close()

        def fdopen(fd, mode):
            return AdvancingWriter(real_fdopen(fd, mode))

        with mock.patch.object(inventory.time, "monotonic", side_effect=lambda: clock[0]), \
                mock.patch.object(inventory.os, "fdopen", side_effect=fdopen):
            with self.assertRaisesRegex(inventory.InventoryError, "execution limit"):
                self.run_build(sha, output="partial.json")

        self.assertTrue(target.exists())
        self.assertEqual(target.stat().st_size, 17)
        self.assertFalse(target.read_bytes() == b"")

        receipt_sha = hashlib.sha256(self.receipt.read_bytes()).hexdigest()
        args = ["--projection", str(self.projection), "--receipt", str(self.receipt),
                "--model-policy", str(self.policy), "--expected-sha256", sha,
                "--expected-receipt-sha256", receipt_sha, "--count", "1",
                "--output", str(self.root / "partial-cli.json"), "--allowed-root", str(self.root)]
        output = io.StringIO()
        clock[0] = 0.0
        with mock.patch.object(inventory.time, "monotonic", side_effect=lambda: clock[0]), \
                mock.patch.object(inventory.os, "fdopen", side_effect=fdopen), \
                contextlib.redirect_stdout(output):
            self.assertEqual(inventory.main(args), 2)
        self.assertEqual(output.getvalue(), "")
        self.assertLessEqual(len(output.getvalue().encode("utf-8")), 8 * 1024)
        self.assertEqual((self.root / "partial-cli.json").stat().st_size, 17)

    def test_expected_hash_checked_before_json_decode(self) -> None:
        self.projection.write_text("not json", encoding="utf-8")
        with self.assertRaisesRegex(inventory.InventoryError, "does not match"):
            self.run_build("0" * 64)

    def test_existing_output_refused_without_overwrite(self) -> None:
        sha = self.write_rows([self.row("k", "A sufficiently long scholarly title containing eight useful words for inclusion")])
        target = self.root / "out.json"
        target.write_text("preserve", encoding="utf-8")
        with self.assertRaisesRegex(inventory.InventoryError, "already exists"):
            self.run_build(sha)
        self.assertEqual(target.read_text(encoding="utf-8"), "preserve")

    def test_model_binding_guard(self) -> None:
        sha = self.write_rows([self.row("k", "A sufficiently long scholarly title containing eight useful words for inclusion")])
        bad = {k: v for k, v in inventory.MODEL_FIELDS.items() if k not in {"modelVersion", "distanceMetric"}}
        bad["dimension"] = 768
        self.policy.write_text(json.dumps({"identity": bad, "modelVersion": inventory.MODEL_FIELDS["modelVersion"], "distanceMetric": inventory.MODEL_FIELDS["distanceMetric"]}), encoding="utf-8")
        with self.assertRaisesRegex(inventory.InventoryError, "accepted MiniLM"):
            self.run_build(sha)

    def test_policy_version_and_settings_mismatches_refused(self) -> None:
        sha = self.write_rows([self.row("k", "A sufficiently long scholarly title containing eight useful words for inclusion")])
        identity = {k: v for k, v in inventory.MODEL_FIELDS.items() if k not in {"modelVersion", "distanceMetric"}}
        identity["settingsHash"] = "0" * 64
        self.policy.write_text(json.dumps({"identity": identity, "modelVersion": "0" * 64, "distanceMetric": "cosine"}), encoding="utf-8")
        with self.assertRaisesRegex(inventory.InventoryError, "accepted MiniLM"):
            self.run_build(sha)

    def test_oversized_receipt_rejected_before_complete_read(self) -> None:
        sha = self.write_rows([self.row("k", "A sufficiently long scholarly title containing eight useful words for inclusion")])
        self.receipt.write_bytes(b" " * (inventory.MAX_RECEIPT_BYTES + 1))
        with self.assertRaisesRegex(inventory.InventoryError, "receipt exceeds"):
            self.run_build(sha)

    def test_receipt_hash_checked_before_json_decode(self) -> None:
        sha = self.write_rows([self.row("k", "A sufficiently long scholarly title containing eight useful words for inclusion")])
        self.receipt.write_text("not json", encoding="utf-8")
        with self.assertRaisesRegex(inventory.InventoryError, "receipt SHA-256"):
            inventory.build_inventory(self.projection, self.receipt, self.policy, sha, "0" * 64, 1, self.root / "out.json", self.root)

    def test_wrong_projection_digest_in_receipt_refused(self) -> None:
        sha = self.write_rows([self.row("k", "A sufficiently long scholarly title containing eight useful words for inclusion")])
        receipt = json.loads(self.receipt.read_text(encoding="utf-8"))
        receipt["files"]["projection.json"]["sha256"] = "0" * 64
        self.receipt.write_text(json.dumps(receipt), encoding="utf-8")
        with self.assertRaisesRegex(inventory.InventoryError, "inventory does not match"):
            self.run_build(sha)

    def test_duplicate_keys_and_bad_source_hash_refused(self) -> None:
        title = "A sufficiently long scholarly title containing eight useful words for inclusion"
        sha = self.write_rows([self.row("same", title), self.row("same", title + " another")])
        with self.assertRaisesRegex(inventory.InventoryError, "unique"):
            self.run_build(sha)
        sha = self.write_rows([{"key": "k", "title": title, "sourceFragmentSha256": "bad"}])
        with self.assertRaisesRegex(inventory.InventoryError, "sourceFragmentSha256"):
            self.run_build(sha)

    def test_source_fragment_bytes_bound_to_hash(self) -> None:
        xml = "<article>fixture</article>"
        row = self.row("k", "A sufficiently long scholarly title containing eight useful words for inclusion")
        row["sourceFragmentXml"] = xml
        row["sourceFragmentSha256"] = hashlib.sha256(xml.encode("utf-8")).hexdigest()
        sha = self.write_rows([row])
        self.run_build(sha)
        self.assertTrue((self.root / "out.json").exists())
        row["sourceFragmentXml"] = "<article>tampered</article>"
        sha = self.write_rows([row])
        with self.assertRaisesRegex(inventory.InventoryError, "does not match"):
            self.run_build(sha, output="bad.json")

    def test_symlinked_input_ancestor_refused(self) -> None:
        sha = self.write_rows([self.row("k", "A sufficiently long scholarly title containing eight useful words for inclusion")])
        real = self.root / "real"
        real.mkdir()
        (real / "projection.json").write_bytes(self.projection.read_bytes())
        link = self.root / "linked"
        try:
            link.symlink_to(real, target_is_directory=True)
        except (OSError, NotImplementedError):
            self.skipTest("directory symlinks unavailable")
        with self.assertRaisesRegex(inventory.InventoryError, "component refused"):
            inventory.build_inventory(link / "projection.json", self.receipt, self.policy, sha, hashlib.sha256(self.receipt.read_bytes()).hexdigest(), 1, self.root / "out.json", self.root)

    def test_output_outside_allowed_root_refused(self) -> None:
        sha = self.write_rows([self.row("k", "A sufficiently long scholarly title containing eight useful words for inclusion")])
        with self.assertRaisesRegex(inventory.InventoryError, "outside allowed root"):
            inventory.build_inventory(self.projection, self.receipt, self.policy, sha, hashlib.sha256(self.receipt.read_bytes()).hexdigest(), 1, self.root.parent / "escape.json", self.root)


if __name__ == "__main__":
    unittest.main()

