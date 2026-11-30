from __future__ import annotations

import hashlib
import importlib.util
import os
import tempfile
import time
import unittest
from pathlib import Path

CANDIDATE = Path(__file__).with_name("prepare_native_supported_cohorts.py")
PREFIX = Path(os.environ["SCHOLARCHAIN_DBLP_PREFIX"]) if os.environ.get("SCHOLARCHAIN_DBLP_PREFIX") else None
FROZEN = Path(os.environ["SCHOLARCHAIN_DBLP_FROZEN_DIR"]) if os.environ.get("SCHOLARCHAIN_DBLP_FROZEN_DIR") else None
PREFIX_BYTES = 16_777_216
PREFIX_SHA256 = "62d59ff664ae15fdf4a3dfb0a64b4e1e2559642198477b09555d92658ca07c2f"
EXPECTED = {
    "10000/projection.json": "7825699207570d614d1a43b256c04f746ca4cba222c512ff8c20b9060ff65397",
    "10000/selected.xml": "6af2bb73dbea22a1fb38ac9739fe4e925120af0cb5a4f6230ad207d1ca5d6e93",
    "50000/projection.json": "ec66874a7eb9bbfec891b5b54ebd5800b165592e54c84967818934abad440b1d",
    "50000/selected.xml": "c700fda8923826794214a9cc82d30016ac789312b15442074f7dc22f6ccb4908",
}


def find_transform() -> Path:
    sibling = Path(__file__).with_name("dblp_qualification.py")
    if sibling.is_file():
        return sibling
    for parent in Path(__file__).resolve().parents:
        candidate = parent / "datasets" / "campaign" / "dblp_qualification.py"
        if candidate.is_file():
            return candidate
    raise FileNotFoundError("pinned dblp_qualification.py not found in this checkout")


def load_candidate():
    spec = importlib.util.spec_from_file_location("prepare_native_supported_cohorts", CANDIDATE)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def xml_record(kind: str, key: str, title: str = "A Meaningful Scholarly Work", authors=("Ada Example",)) -> bytes:
    attrs = f' key="{key}"' if key else ""
    author_xml = "".join(f"<author>{a}</author>" for a in authors)
    title_xml = f"<title>{title}</title>" if title is not None else ""
    return f"<{kind}{attrs}>{title_xml}{author_xml}</{kind}>".encode("utf-8")


class CompatibleCorpusTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.candidate = load_candidate()
        cls.transform_path = find_transform()
        cls.transform, cls.transform_sha = cls.candidate.load_transform(cls.transform_path)

    def parse_records(self, xml: bytes):
        return list(self.transform.scan_records(xml, time.monotonic(), 160_000))

    def test_eligibility_excludes_data_profiles_and_invalid_work_rows(self):
        xml = b"<dblp>" + b"".join([
            xml_record("article", "good/1"),
            xml_record("data", "data/1"),
            xml_record("www", "www/1"),
            xml_record("article", "", title="A Valid Title", authors=("Ada",)),
            xml_record("book", "missing-title", title=None, authors=("Ada",)),
            xml_record("incollection", "missing-author", title="A Valid Title", authors=()),
        ]) + b"</dblp>"
        cohorts, stats = self.candidate.select_supported(self.parse_records(xml), self.transform, (1,))
        self.assertEqual(cohorts[1][0][1]["key"], "good/1")
        self.assertEqual(stats["candidateRootCounts"]["data"], 1)
        self.assertEqual(stats["nonWorkRootCounts"]["data"], 1)
        self.assertEqual(stats["uniqueNativeWorkKeys"], 1)
        self.assertEqual(stats["invalidSupportedRootCounts"]["book"], 1)
        self.assertEqual(stats["invalidSupportedRootCounts"]["incollection"], 1)

    def test_deterministic_key_order_and_nested_small_cohorts(self):
        records = []
        for i in range(12):
            records.extend(self.parse_records(xml_record("article", f"key/{i:02}", f"Unique Title {i}")))
        cohorts, stats = self.candidate.select_supported(records, self.transform, (3, 5))
        keys3 = [row[1]["key"] for row in cohorts[3]]
        keys5 = [row[1]["key"] for row in cohorts[5]]
        expected = sorted((f"key/{i:02}" for i in range(12)), key=lambda k: (hashlib.sha256(k.encode()).hexdigest(), k))
        self.assertEqual(keys3, expected[:3])
        self.assertEqual(keys5, expected[:5])
        self.assertEqual(keys3, keys5[:3])
        self.assertEqual(stats["uniqueNativeWorkKeys"], 12)

    def test_duplicate_key_dedup_and_conflict_refusal(self):
        same = xml_record("article", "dup/1")
        cohorts, stats = self.candidate.select_supported(self.parse_records(same + same), self.transform, (1,))
        self.assertEqual(stats["uniqueNativeWorkKeys"], 1)
        self.assertEqual(stats["duplicateEligibleKeys"], 1)
        conflict = self.parse_records(same + xml_record("article", "dup/1", "Different Meaningful Title"))
        with self.assertRaises(self.candidate.PreparationError):
            self.candidate.select_supported(conflict, self.transform, (1,))

    def test_limits_and_existing_output_are_refused_without_overwrite(self):
        with self.assertRaises(self.candidate.PreparationError):
            self.candidate.validate_limits(16 * 1024 * 1024 + 1, 160_000)
        with self.assertRaises(self.candidate.PreparationError):
            self.candidate.validate_limits(1, 160_001)
        with self.assertRaises(self.candidate.PreparationError):
            self.candidate.validate_limits(1, 0)
        with tempfile.TemporaryDirectory() as td:
            out = Path(td) / "exists"
            out.mkdir()
            sentinel = out / "keep.txt"
            sentinel.write_text("preserve", encoding="utf-8")
            with self.assertRaises(FileExistsError):
                self.candidate._safe_fresh_output(out)
            self.assertEqual(sentinel.read_text(encoding="utf-8"), "preserve")

    @unittest.skipUnless(PREFIX is not None and FROZEN is not None,
                         "set SCHOLARCHAIN_DBLP_PREFIX and SCHOLARCHAIN_DBLP_FROZEN_DIR to run frozen-data reproduction")
    def test_frozen_prefix_reproduces_all_four_ready_artifacts(self):
        self.assertEqual(PREFIX.stat().st_size, PREFIX_BYTES)
        self.assertEqual(hashlib.sha256(PREFIX.read_bytes()).hexdigest(), PREFIX_SHA256)
        with tempfile.TemporaryDirectory() as td:
            out = Path(td) / "fresh-output"
            result = self.candidate.prepare(
                input_prefix=PREFIX,
                expected_input_bytes=PREFIX_BYTES,
                expected_input_sha256=PREFIX_SHA256,
                output_dir=out,
                transform_path=self.transform_path,
                scan_cap=160_000,
            )
            self.assertEqual(result["selection"]["uniqueNativeWorkKeys"], 111_765)
            self.assertEqual(result["selection"]["completeRecordsObserved"], 154_515)
            self.assertTrue(result["selection"]["nested10KIn50K"])
            for rel, expected_sha in EXPECTED.items():
                self.assertEqual(hashlib.sha256((out / rel).read_bytes()).hexdigest(), expected_sha, rel)
                self.assertEqual(
                    hashlib.sha256((FROZEN / rel).read_bytes()).hexdigest(),
                    expected_sha,
                    f"frozen reference {rel}",
                )
            with self.assertRaises(FileExistsError):
                self.candidate.prepare(
                    input_prefix=PREFIX,
                    expected_input_bytes=PREFIX_BYTES,
                    expected_input_sha256=PREFIX_SHA256,
                    output_dir=out,
                    transform_path=self.transform_path,
                    scan_cap=160_000,
                )


if __name__ == "__main__":
    unittest.main(verbosity=2)
