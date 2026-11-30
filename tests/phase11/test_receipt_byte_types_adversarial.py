"""Adversarial type checks for publication receipt byte counts."""

import contextlib
import importlib.util
import io
import json
from pathlib import Path
import tempfile
import unittest


REPOSITORY = Path(__file__).resolve().parents[2]
ASSEMBLER_PATH = (
    REPOSITORY
    / "scripts/phase6/emr/ohio-candidate-20261112/assemble_publication_receipt.py"
)
SPEC = importlib.util.spec_from_file_location("assemble_publication_receipt", ASSEMBLER_PATH)
if SPEC is None or SPEC.loader is None:
    raise ImportError(f"cannot load receipt assembler from {ASSEMBLER_PATH}")
assembler = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(assembler)


class ReceiptByteTypesAdversarialTests(unittest.TestCase):
    @staticmethod
    def valid_documents(size):
        key = f"runs/{assembler.RUN_ID}/input/file.bin"
        digest = "a" * 64
        publication = {
            "account": assembler.ACCOUNT,
            "region": assembler.REGION,
            "bucket": assembler.BUCKET,
            "runId": assembler.RUN_ID,
            "profile": "scholarchain-readiness",
            "objects": [
                {
                    "localPath": "file.bin",
                    "key": key,
                    "uri": f"s3://{assembler.BUCKET}/{key}",
                    "role": "input-file",
                    "sha256": digest,
                    "bytes": size,
                    "versionId": "version-one",
                }
            ],
        }
        receipt = {
            "status": "COMPLETE_FULL_BYTE_READBACK",
            "account": assembler.ACCOUNT,
            "region": assembler.REGION,
            "bucket": assembler.BUCKET,
            "runId": assembler.RUN_ID,
            "profile": "scholarchain-readiness",
            "objects": [
                {
                    "key": key,
                    "sha256": digest,
                    "bytes": size,
                    "versionId": "version-one",
                    "readbackSha256": digest,
                    "readbackBytes": size,
                    "readbackStatus": "PASS",
                }
            ],
        }
        return publication, receipt

    def test_accepts_valid_non_boolean_zero_and_one_sizes(self):
        for size in (0, 1):
            with self.subTest(size=size), tempfile.TemporaryDirectory() as directory:
                root = Path(directory)
                publication, receipt = self.valid_documents(size)
                publication_path = root / "publication.json"
                receipt_path = root / "receipt.json"
                publication_path.write_text(json.dumps(publication), encoding="utf-8")
                receipt_path.write_text(json.dumps(receipt), encoding="utf-8")

                result = assembler.assemble(publication_path, [receipt_path])

                self.assertEqual(result["status"], "COMPLETE_FULL_BYTE_READBACK")
                self.assertEqual(result["objectCount"], 1)
                self.assertEqual(result["objects"][0]["bytes"], size)

    def test_rejects_boolean_sizes_and_emits_no_output(self):
        cases = (
            ("publication.bytes.true-matches-one", "publication", "bytes", True, 1, 1),
            ("publication.bytes.false-matches-zero", "publication", "bytes", False, 0, 0),
            ("receipt.bytes.true-matches-one", "receipt", "bytes", True, 1, 1),
            ("receipt.bytes.false-matches-zero", "receipt", "bytes", False, 0, 0),
            ("receipt.readbackBytes.true-matches-one", "receipt", "readbackBytes", True, 1, 1),
            ("receipt.readbackBytes.false-matches-zero", "receipt", "readbackBytes", False, 0, 0),
        )
        for name, document, field, boolean_value, paired_size, valid_size in cases:
            with self.subTest(case=name), tempfile.TemporaryDirectory() as directory:
                root = Path(directory)
                publication, receipt = self.valid_documents(valid_size)
                if document == "publication":
                    publication["objects"][0][field] = boolean_value
                    receipt["objects"][0]["bytes"] = paired_size
                    receipt["objects"][0]["readbackBytes"] = paired_size
                else:
                    receipt["objects"][0][field] = boolean_value
                    if field == "bytes":
                        receipt["objects"][0]["readbackBytes"] = paired_size
                publication_path = root / "publication.json"
                receipt_path = root / "receipt.json"
                output_path = root / "assembled.json"
                publication_path.write_text(json.dumps(publication), encoding="utf-8")
                receipt_path.write_text(json.dumps(receipt), encoding="utf-8")

                with self.assertRaises(assembler.ReceiptError):
                    assembler.assemble(publication_path, [receipt_path])

                stderr = io.StringIO()
                with contextlib.redirect_stderr(stderr):
                    status = assembler.main(
                        [
                            "--publication",
                            str(publication_path),
                            "--receipt",
                            str(receipt_path),
                            "--output",
                            str(output_path),
                        ]
                    )
                self.assertEqual(status, 2)
                self.assertFalse(output_path.exists())


if __name__ == "__main__":
    unittest.main()
