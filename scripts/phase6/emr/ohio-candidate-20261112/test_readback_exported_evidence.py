import unittest
import hashlib
import json

import readback_exported_evidence as readback


class ExportReadbackTests(unittest.TestCase):
    def valid_manifest(self):
        return {
            "mode": "pretermination-hdfs-evidence-export",
            "account": readback.ACCOUNT,
            "region": readback.REGION,
            "bucket": readback.BUCKET,
            "runId": readback.RUN_ID,
            "destinationPrefix": f"s3://{readback.BUCKET}/{readback.EXPORT_PREFIX.rstrip('/')}",
            "files": [{"key": readback.EXPORT_PREFIX + "output/a.parquet", "uri": f"s3://{readback.BUCKET}/{readback.EXPORT_PREFIX}output/a.parquet", "versionId": "v1", "bytes": 3, "sha256": "a" * 64, "relativePath": "output/a.parquet"}],
            "totalBytes": 3,
            "limits": {"maxFiles": readback.MAX_FILES, "maxBytes": readback.MAX_BYTES},
            "missingSources": [],
            "completeEvidenceClosure": False,
        }

    def test_exact_manifest_bindings_pass(self):
        rows = readback.validate_manifest(self.valid_manifest())
        self.assertEqual(len(rows), 1)

    def test_wrong_version_scope_and_totals_fail(self):
        document = self.valid_manifest()
        document["files"][0]["key"] = "runs/other/output/a.parquet"
        with self.assertRaises(readback.ReadbackError):
            readback.validate_manifest(document)
        document = self.valid_manifest()
        document["totalBytes"] = 4
        with self.assertRaises(readback.ReadbackError):
            readback.validate_manifest(document)

    def test_unsafe_path_or_null_version_fail(self):
        document = self.valid_manifest()
        document["files"][0]["relativePath"] = "../escape"
        with self.assertRaises(readback.ReadbackError):
            readback.validate_manifest(document)

    def test_final_publication_hash_binds_versions(self):
        document = {"account": readback.ACCOUNT, "region": readback.REGION,
                    "bucket": readback.BUCKET, "runId": readback.RUN_ID,
                    "profile": "scholarchain-readiness",
                    "objects": [{"uri": f"s3://{readback.BUCKET}/runs/{readback.RUN_ID}/runtime/a",
                                 "versionId": "v1", "sha256": "c" * 64, "bytes": 5, "role": "runtime-artifact"}]}
        raw = json.dumps(document).encode()
        binding = readback.validate_publication(document, raw, hashlib.sha256(raw).hexdigest())
        self.assertEqual(len(binding), 1)
        with self.assertRaises(readback.ReadbackError):
            readback.validate_publication(document, raw, "0" * 64)
        document = self.valid_manifest()
        document["files"][0]["versionId"] = "null"
        with self.assertRaises(readback.ReadbackError):
            readback.validate_manifest(document)


if __name__ == "__main__":
    unittest.main()
