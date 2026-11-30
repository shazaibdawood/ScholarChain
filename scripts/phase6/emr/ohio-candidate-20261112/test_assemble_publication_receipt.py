import json
import tempfile
import unittest
from pathlib import Path

import assemble_publication_receipt as assembler


class AssemblyTests(unittest.TestCase):
    def test_joins_exact_versions_and_bytes(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            object_record = {"localPath": "runtime.bin", "key": "runs/p6s25-ohio-1112/runtime/runtime.bin", "uri": "s3://scholarchain-p6-ohio-p6s25-ohio-1112-20261113005802859200000001/runs/p6s25-ohio-1112/runtime/runtime.bin", "role": "runtime-artifact", "sha256": "a" * 64, "bytes": 3, "versionId": "version-one"}
            publication = {"account": assembler.ACCOUNT, "region": assembler.REGION, "bucket": assembler.BUCKET, "runId": assembler.RUN_ID, "profile": "scholarchain-readiness", "objects": [object_record]}
            receipt_object = {"key": object_record["key"], "sha256": object_record["sha256"], "bytes": 3, "versionId": "version-one", "readbackSha256": "a" * 64, "readbackBytes": 3, "readbackStatus": "PASS"}
            receipt = {"status": "COMPLETE_FULL_BYTE_READBACK", "account": assembler.ACCOUNT, "region": assembler.REGION, "bucket": assembler.BUCKET, "runId": assembler.RUN_ID, "profile": "scholarchain-readiness", "objects": [receipt_object]}
            pub_path, rec_path = root / "publication.json", root / "receipt.json"
            pub_path.write_text(json.dumps(publication), encoding="utf-8")
            rec_path.write_text(json.dumps(receipt), encoding="utf-8")
            result = assembler.assemble(pub_path, [rec_path])
            self.assertEqual(result["status"], "COMPLETE_FULL_BYTE_READBACK")
            self.assertEqual(result["objectCount"], 1)

    def test_rejects_wrong_version_or_unread_object(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            key = f"runs/{assembler.RUN_ID}/input/file.bin"
            publication = {"account": assembler.ACCOUNT, "region": assembler.REGION, "bucket": assembler.BUCKET, "runId": assembler.RUN_ID, "profile": "scholarchain-readiness", "objects": [{"localPath": "file.bin", "key": key, "uri": f"s3://{assembler.BUCKET}/{key}", "role": "input-file", "sha256": "b" * 64, "bytes": 1, "versionId": "expected"}]}
            receipt = {"status": "COMPLETE_FULL_BYTE_READBACK", "account": assembler.ACCOUNT, "region": assembler.REGION, "bucket": assembler.BUCKET, "runId": assembler.RUN_ID, "profile": "scholarchain-readiness", "objects": [{"key": key, "sha256": "b" * 64, "bytes": 1, "versionId": "wrong", "readbackSha256": "b" * 64, "readbackBytes": 1, "readbackStatus": "PASS"}]}
            pub_path, rec_path = root / "publication.json", root / "receipt.json"
            pub_path.write_text(json.dumps(publication), encoding="utf-8")
            rec_path.write_text(json.dumps(receipt), encoding="utf-8")
            with self.assertRaises(assembler.ReceiptError):
                assembler.assemble(pub_path, [rec_path])

    def test_accepts_exact_nonnegative_integer_byte_counts(self):
        for byte_count in (0, 1):
            with self.subTest(byte_count=byte_count):
                publication, receipt = self._valid_evidence(byte_count)
                self.assertEqual(self._assemble(publication, receipt)["objectCount"], 1)

    def test_rejects_boolean_byte_counts_in_publication_and_receipt(self):
        cases = (
            ("publication", "bytes", True),
            ("publication", "bytes", False),
            ("receipt", "bytes", True),
            ("receipt", "bytes", False),
            ("receipt", "readbackBytes", True),
            ("receipt", "readbackBytes", False),
        )
        for target, field, value in cases:
            with self.subTest(target=target, field=field, value=value):
                publication, receipt = self._valid_evidence(1)
                evidence = publication if target == "publication" else receipt
                record = evidence["objects"][0]
                record[field] = value
                with self.assertRaises(assembler.ReceiptError):
                    self._assemble(publication, receipt)

    @staticmethod
    def _valid_evidence(byte_count):
        key = f"runs/{assembler.RUN_ID}/runtime/runtime.bin"
        object_record = {"localPath": "runtime.bin", "key": key, "uri": f"s3://{assembler.BUCKET}/{key}", "role": "runtime-artifact", "sha256": "a" * 64, "bytes": byte_count, "versionId": "version-one"}
        publication = {"account": assembler.ACCOUNT, "region": assembler.REGION, "bucket": assembler.BUCKET, "runId": assembler.RUN_ID, "profile": "scholarchain-readiness", "objects": [object_record]}
        receipt_object = {"key": key, "sha256": "a" * 64, "bytes": byte_count, "versionId": "version-one", "readbackSha256": "a" * 64, "readbackBytes": byte_count, "readbackStatus": "PASS"}
        receipt = {"status": "COMPLETE_FULL_BYTE_READBACK", "account": assembler.ACCOUNT, "region": assembler.REGION, "bucket": assembler.BUCKET, "runId": assembler.RUN_ID, "profile": "scholarchain-readiness", "objects": [receipt_object]}
        return publication, receipt

    @staticmethod
    def _assemble(publication, receipt):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            pub_path, rec_path = root / "publication.json", root / "receipt.json"
            pub_path.write_text(json.dumps(publication), encoding="utf-8")
            rec_path.write_text(json.dumps(receipt), encoding="utf-8")
            return assembler.assemble(pub_path, [rec_path])


if __name__ == "__main__":
    unittest.main()
