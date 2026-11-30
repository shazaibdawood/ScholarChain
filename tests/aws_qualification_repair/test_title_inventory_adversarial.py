"""Adversarial, synthetic-only checks for the bounded title inventory CLI."""

from __future__ import annotations

import hashlib
import json
import sys
import tempfile
import unittest
from pathlib import Path
from unittest import mock

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "modules" / "rag" / "tools"))
import title_unit_inventory as inventory  # noqa: E402


class TitleInventoryAdversarialTests(unittest.TestCase):
    TITLE = "A sufficiently long scholarly title containing eight useful words for inclusion"

    def setUp(self) -> None:
        self.temp = tempfile.TemporaryDirectory()
        self.root = Path(self.temp.name)
        self.parent = self.root / "materialized"
        self.parent.mkdir()
        self.projection = self.parent / "projection.json"
        self.receipt = self.parent / "receipt.json"
        self.policy = self.root / "policy.json"
        identity = {k: v for k, v in inventory.MODEL_FIELDS.items()
                    if k not in {"modelVersion", "distanceMetric"}}
        self.policy.write_text(json.dumps({
            "identity": identity,
            "modelVersion": inventory.MODEL_FIELDS["modelVersion"],
            "distanceMetric": inventory.MODEL_FIELDS["distanceMetric"],
        }), encoding="utf-8")

    def tearDown(self) -> None:
        self.temp.cleanup()

    def write_pair(self, rows: list[dict], *, selected: int | None = None) -> tuple[str, str]:
        data = json.dumps(rows, ensure_ascii=False).encode("utf-8")
        self.projection.write_bytes(data)
        receipt = {
            "license": "CC0", "snapshot": "DBLP 2026-11-01",
            "files": {"projection.json": {
                "bytes": len(data), "sha256": hashlib.sha256(data).hexdigest()}},
            "outputs": {self.parent.name: {"stats": {
                "selectedWorks": len(rows) if selected is None else selected}}},
        }
        raw_receipt = json.dumps(receipt).encode("utf-8")
        self.receipt.write_bytes(raw_receipt)
        return hashlib.sha256(data).hexdigest(), hashlib.sha256(raw_receipt).hexdigest()

    @staticmethod
    def row(key: str = "fixture", title: str = TITLE) -> dict:
        return {"key": key, "title": title, "sourceFragmentSha256": "a" * 64}

    def invoke(self, digests: tuple[str, str], *, output: str = "out.json") -> dict:
        return inventory.build_inventory(
            self.projection, self.receipt, self.policy, *digests, 1,
            self.root / output, self.root,
        )

    def test_receipt_selected_count_must_match_projection(self) -> None:
        digests = self.write_pair([self.row()], selected=2)
        with self.assertRaisesRegex(inventory.InventoryError, "selectedWorks"):
            self.invoke(digests)
        self.assertFalse((self.root / "out.json").exists())

    def test_projection_hash_mismatch_rejected_before_decode(self) -> None:
        self.projection.write_text("not JSON", encoding="utf-8")
        self.receipt.write_text("{}", encoding="utf-8")
        with self.assertRaisesRegex(inventory.InventoryError, "projection SHA-256"):
            inventory.build_inventory(self.projection, self.receipt, self.policy,
                "0" * 64, "0" * 64, 1, self.root / "out.json", self.root)

    def test_receipt_digest_mismatch_rejected_before_decode(self) -> None:
        projection_sha, _ = self.write_pair([self.row()])
        self.receipt.write_text("not JSON", encoding="utf-8")
        with self.assertRaisesRegex(inventory.InventoryError, "receipt SHA-256"):
            inventory.build_inventory(self.projection, self.receipt, self.policy,
                projection_sha, "0" * 64, 1, self.root / "out.json", self.root)

    def test_duplicate_key_rejected(self) -> None:
        digests = self.write_pair([self.row("repeat"), self.row("repeat", self.TITLE + " variation")])
        with self.assertRaisesRegex(inventory.InventoryError, "unique"):
            self.invoke(digests)

    def test_source_fragment_tampering_rejected(self) -> None:
        fragment = "<article>original fixture</article>"
        row = self.row()
        row.update(sourceFragmentXml=fragment,
                   sourceFragmentSha256=hashlib.sha256(fragment.encode()).hexdigest())
        row["sourceFragmentXml"] = "<article>tampered fixture</article>"
        digests = self.write_pair([row])
        with self.assertRaisesRegex(inventory.InventoryError, "sourceFragmentXml SHA-256"):
            self.invoke(digests)

    def test_projection_byte_limit_checked_before_json_decode(self) -> None:
        projection_sha, receipt_sha = self.write_pair([self.row()])
        self.projection.write_text("not JSON", encoding="utf-8")
        with mock.patch.object(inventory, "MAX_PROJECTION_BYTES", 4):
            with self.assertRaisesRegex(inventory.InventoryError, "projection exceeds 4 bytes"):
                inventory.build_inventory(self.projection, self.receipt, self.policy,
                    projection_sha, receipt_sha, 1, self.root / "out.json", self.root)

    def test_deadline_checked_during_bounded_read(self) -> None:
        digests = self.write_pair([self.row()])
        ticks = iter([0.0, 0.0, 2.0])
        with mock.patch.object(inventory, "MAX_SECONDS", 1), \
             mock.patch.object(inventory.time, "monotonic", side_effect=lambda: next(ticks)):
            with self.assertRaisesRegex(inventory.InventoryError, "execution limit"):
                self.invoke(digests)

    def test_preexisting_output_content_is_preserved(self) -> None:
        digests = self.write_pair([self.row()])
        output = self.root / "out.json"
        output.write_text("preserve exact bytes", encoding="utf-8")
        with self.assertRaisesRegex(inventory.InventoryError, "already exists"):
            self.invoke(digests)
        self.assertEqual(output.read_text(encoding="utf-8"), "preserve exact bytes")


if __name__ == "__main__":
    unittest.main()
