import io
import unittest
from unittest.mock import patch

import export_hdfs_evidence as exporter
import stage_hdfs_bundle as stager
import verify_publication as publication_verifier


class HdfsExporterContractTests(unittest.TestCase):
    def test_hadoop_find_uses_supported_print_predicate(self):
        class Process:
            observed = None

            def __init__(self, *args, **kwargs):
                Process.observed = args[0]
                self.stdout = io.StringIO("/tmp/run/a\n")

            def wait(self, timeout=None):
                return 0

        with patch.object(exporter.subprocess, "Popen", Process):
            self.assertEqual(exporter.find_hdfs_entries("hdfs:///tmp/run"), ["/tmp/run/a"])
        self.assertEqual(Process.observed, ["hdfs", "dfs", "-find", "hdfs:///tmp/run", "-print"])

    def test_hdfs_find_paths_are_normalized_and_confined(self):
        self.assertEqual(exporter.root_relative_path("/tmp/run/a", "hdfs:///tmp/run"), ("/tmp/run/a", "a"))
        self.assertEqual(exporter.root_relative_path("hdfs://nn/tmp/run/a", "hdfs:///tmp/run"), ("/tmp/run/a", "a"))
        self.assertIsNone(exporter.root_relative_path("/tmp/run", "hdfs:///tmp/run"))
        with self.assertRaises(SystemExit):
            exporter.root_relative_path("/tmp/run-other/a", "hdfs:///tmp/run")
        with self.assertRaises(SystemExit):
            exporter.root_relative_path("/tmp/run/../outside", "hdfs:///tmp/run")

    def test_stage_manifest_object_count_is_bounded_before_api_planning(self):
        manifest = {"schemaVersion": 1, "account": "001531385091", "region": "us-east-2", "bucket": "candidate-bucket", "hdfsRoot": "hdfs:///tmp/run", "objects": [{}] * (stager.MAX_OBJECTS + 1)}
        with self.assertRaisesRegex(SystemExit, "10,000-object"):
            stager.validate_manifest(manifest)

    def test_publication_requires_exact_object_version_ids(self):
        record = {"localPath": "object.bin", "uri": "s3://candidate-bucket/runs/run/object.bin", "sha256": "0" * 64, "bytes": 0, "role": "input-file"}
        with self.assertRaisesRegex(publication_verifier.VerificationError, "VersionId"):
            publication_verifier._records({"objects": [record]})
        record["versionId"] = "v1"
        self.assertEqual(publication_verifier._records({"objects": [record]})[0].version_id, "v1")


if __name__ == "__main__":
    unittest.main()
