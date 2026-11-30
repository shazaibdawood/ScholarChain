import hashlib
import json
import tempfile
import unittest
from pathlib import Path

from prepare_campaign_bindings import prepare_bindings


ROOT = Path(__file__).resolve().parents[2]
POLICY = ROOT / "docs/agent-runs/phase-12/local-20261118/accepted-local-model-binding.json"


def raw_json(obj):
    return (json.dumps(obj, sort_keys=True, indent=2) + "\n").encode()


def seal(root: Path):
    receipt_path = root / "materialized/receipt.json"
    if receipt_path.exists():
        receipt = json.loads(receipt_path.read_text(encoding="utf-8"))
        receipt["files"] = {}
        for path in sorted((root / "materialized").rglob("*")):
            if path.is_file() and path != receipt_path:
                data = path.read_bytes()
                receipt["files"][path.relative_to(root / "materialized").as_posix()] = {
                    "bytes": len(data), "sha256": hashlib.sha256(data).hexdigest()
                }
        receipt_path.write_bytes(raw_json(receipt))
    files = {}
    for path in sorted(root.rglob("*")):
        if path.is_file() and path.name not in ("capture-inventory.json", "capture-inventory.sha256"):
            data = path.read_bytes()
            files[path.relative_to(root).as_posix()] = {"bytes": len(data), "sha256": hashlib.sha256(data).hexdigest()}
    inventory = raw_json({"files": files, "selfExcluded": ["capture-inventory.json", "capture-inventory.sha256"]})
    (root / "capture-inventory.json").write_bytes(inventory)
    (root / "capture-inventory.sha256").write_bytes(
        (hashlib.sha256(inventory).hexdigest() + "  capture-inventory.json\n").encode("ascii")
    )


class CampaignBindingTests(unittest.TestCase):
    def fixture(self, root: Path):
        materialized = root / "materialized"
        outputs = {}
        all_keys = []
        for count in (10_000, 50_000):
            records = []
            for i in range(count):
                key = f"DBLP:{i:05d}"
                fragment = f"<article key='{key}'><title>Paper {i}</title></article>"
                records.append({"key": key, "kind": "article", "title": f"Paper {i}", "authors": ["Author"],
                                "year": "2026", "sourceOffset": i, "sourceFragmentSha256": hashlib.sha256(fragment.encode()).hexdigest(),
                                "sourceFragmentXml": fragment})
            keys = [r["key"] for r in records]
            if count == 10_000:
                all_keys = keys
            outdir = materialized / str(count)
            outdir.mkdir(parents=True)
            (outdir / "projection.json").write_bytes(raw_json(records))
            (outdir / "selected.xml").write_text("<dblp/>\n", encoding="utf-8")
            outputs[str(count)] = {"stats": {"selectedWorks": count, "authorshipRelations": count},
                                   "selection": "sha256-original-dblp-key-v1"}
        # The producer selection is globally ordered by (sha256(key), key); construct fixtures in that order.
        for count in (10_000, 50_000):
            path = materialized / str(count) / "projection.json"
            records = json.loads(path.read_text(encoding="utf-8"))
            records.sort(key=lambda r: (hashlib.sha256(r["key"].encode()).hexdigest(), r["key"]))
            path.write_bytes(raw_json(records))
        # Ensure the smaller producer cohort is exactly the prefix of the larger one.
        large = json.loads((materialized / "50000/projection.json").read_text(encoding="utf-8"))
        small_keys = {f"DBLP:{i:05d}" for i in range(10_000)}
        # Producer chooses one sorted 50K sequence and takes its first 10K for the smaller output.
        selected10 = large[:10_000]
        (materialized / "10000/projection.json").write_bytes(raw_json(selected10))
        outputs["10000"]["stats"]["selectedWorks"] = len(selected10)
        receipt_files = {}
        for path in sorted(materialized.rglob("*")):
            if path.is_file():
                data = path.read_bytes()
                receipt_files[path.relative_to(materialized).as_posix()] = {"bytes": len(data), "sha256": hashlib.sha256(data).hexdigest()}
        receipt = {"sourcePage": "https://example.invalid/page", "license": "CC0", "snapshot": "DBLP 2026-11-01",
                   "partialCapture": True, "prefixSelectionBias": True, "fullArchiveIntegrityVerified": False,
                   "outputs": outputs, "files": receipt_files}
        (materialized / "receipt.json").write_bytes(raw_json(receipt))
        seal(root)

    def invoke(self, root: Path, output: Path):
        return prepare_bindings(capture_dir=root, inventory_path=root / "capture-inventory.json", model_policy_path=POLICY,
                                source_commit="975410de667214bb9f4d89fc1dbf05b19a690480",
                                candidate_sha256="a" * 64, output=output)

    def test_emits_two_provenance_bound_runs_without_claiming_generation(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp) / "capture"
            root.mkdir()
            self.fixture(root)
            manifest = self.invoke(root, root / "manifest.json")
            self.assertEqual([r["selectedRecordCount"] for r in manifest["runs"]], [10_000, 50_000])
            self.assertTrue(all(r["providedTitleTextRecordCount"] == r["selectedRecordCount"] for r in manifest["runs"]))
            self.assertTrue(all(r["actualVectorCount"] is None and r["vectorGeneration"] == "NOT_AUTHORIZED" for r in manifest["runs"]))
            self.assertFalse(manifest["humanApproval"])
            with self.assertRaises(FileExistsError):
                self.invoke(root, root / "manifest.json")

    def test_rejects_payload_hash_mismatch_against_root_inventory(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp) / "capture"
            root.mkdir()
            self.fixture(root)
            with (root / "materialized/10000/projection.json").open("ab") as stream:
                stream.write(b" ")
            with self.assertRaisesRegex(ValueError, "payload mismatch"):
                self.invoke(root, root / "out.json")

    def test_rejects_duplicate_original_keys(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp) / "capture"
            root.mkdir()
            self.fixture(root)
            path = root / "materialized/10000/projection.json"
            rows = json.loads(path.read_text(encoding="utf-8"))
            rows[1]["key"] = rows[0]["key"]
            path.write_bytes(raw_json(rows))
            seal(root)
            with self.assertRaisesRegex(ValueError, "unique original DBLP keys"):
                self.invoke(root, root / "out.json")

    def test_rejects_receipt_selected_record_count_mismatch(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp) / "capture"
            root.mkdir()
            self.fixture(root)
            path = root / "materialized/receipt.json"
            receipt = json.loads(path.read_text(encoding="utf-8"))
            receipt["outputs"]["50000"]["stats"]["selectedWorks"] = 49_999
            path.write_bytes(raw_json(receipt))
            seal(root)
            with self.assertRaisesRegex(ValueError, "selectedWorks count mismatch"):
                self.invoke(root, root / "out.json")


if __name__ == "__main__":
    unittest.main()
