from __future__ import annotations
import contextlib
import hashlib
import importlib.util
import io
import json
import os
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch
import build_phase4_hdfs_stage_manifest as stage

RUN = "run-2d775d57-2f61-4c77-9be3-2092197c1449"
ACCOUNT = "001531385091"
RAW = "scholarchain-course-raw-001531385091"
ART = "scholarchain-course-artifacts-001531385091"
CONFIG = {
    "runId": RUN, "dblpInput": "s3://old/dblp", "openAlexInput": "s3://old/oa",
    "crossrefInput": "s3://old/cr", "orcidInput": "s3://old/orcid",
    "dblpSidecar": "s3://old/dblp-side", "openAlexSidecar": "s3://old/oa-side",
    "crossrefSidecar": "s3://old/cr-side", "orcidSidecar": "s3://old/orcid-side",
    "inputManifest": "s3://old/manifest", "other": "kept-by-byte-binding"
}
ROLES = stage.REQUIRED_ROLES

class StageManifestTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.root = Path(self.temp.name)
        self.config = self.root / "config.json"
        self.config_raw = json.dumps(CONFIG, separators=(",", ":")).encode()
        self.config.write_bytes(self.config_raw)
        self.receipt = self.root / "publication.json"
        self.objects = []
        data = {role: (b"synthetic:" + role.encode()) for role in ROLES}
        for raw_role, side_role in zip(stage.RAW_ROLES, stage.SIDECAR_ROLES):
            side = {"output_sha256": hashlib.sha256(data[raw_role]).hexdigest(),
                    "output_bytes": len(data[raw_role]), "source_url": "https://example.invalid/source",
                    "retrieved_at": "2026-11-25T00:00:00Z", "runId": "historic-source-run"}
            data[side_role] = json.dumps(side, separators=(",", ":")).encode()
        def uri_for(role):
            bucket = RAW if role in stage.RAW_ROLES else ART
            prefix = "raw/phase4/" if bucket == RAW else "artifacts/phase4/"
            return f"s3://{bucket}/{prefix}{role}.bin"
        def record_for(role):
            i = ROLES.index(role)
            return {"uri": uri_for(role), "versionId": f"synthetic-version-{i}",
                    "sha256": hashlib.sha256(data[role]).hexdigest(), "bytes": len(data[role])}
        data[stage.MANIFEST_ROLE] = json.dumps({
            "schemaVersion": 1, "recordType": "scholarchain-phase4-input-closure-v1",
            "runId": RUN, "sourceSelection": "synthetic-test-only",
            "inputs": [{"role": source, **record_for(source),
                        "sidecarUri": record_for(side)["uri"],
                        "sidecarVersionId": record_for(side)["versionId"],
                        "sidecarSha256": record_for(side)["sha256"],
                        "sidecarBytes": record_for(side)["bytes"]}
                       for source, side in zip(stage.RAW_ROLES, stage.SIDECAR_ROLES)]
        }, separators=(",", ":")).encode()
        for i, role in enumerate(ROLES):
            object_path = self.root / f"obj-{i}.bin"
            object_path.write_bytes(data[role])
            bucket = RAW if role in stage.RAW_ROLES else ART
            prefix = "raw/phase4/" if bucket == RAW else "artifacts/phase4/"
            self.objects.append({"role": role, "uri": f"s3://{bucket}/{prefix}{role}.bin",
                                 "versionId": f"synthetic-version-{i}",
                                 "sha256": hashlib.sha256(data[role]).hexdigest(), "bytes": len(data[role]),
                                 "localPath": object_path.name})
        self.document = {"account": ACCOUNT, "region": "us-east-2", "runId": RUN, "objects": self.objects}
        self.write_receipt()
    def tearDown(self): self.temp.cleanup()
    def write_receipt(self): self.receipt.write_text(json.dumps(self.document), encoding="utf-8")
    def build(self):
        return stage.build(self.config, self.receipt, run_id=RUN, account=ACCOUNT, region="us-east-2",
                           raw_bucket=RAW, artifact_bucket=ART, hdfs_root="hdfs:///phase4")
    def test_valid_binding_splits_buckets_and_renders_hdfs_config(self):
        result = self.build()
        self.assertEqual(result["configTemplateSha256"], hashlib.sha256(self.config_raw).hexdigest())
        self.assertEqual([len(x["objects"]) for x in result["stagingManifests"]], [4, 5])
        self.assertEqual([x["bucket"] for x in result["stagingManifests"]], [RAW, ART])
        self.assertEqual(len(result["jarBindings"]), 2)
        rendered = json.loads(result["renderedConfigBytes"])
        fields = ("dblpInput", "openAlexInput", "crossrefInput", "orcidInput", "dblpSidecar",
                  "openAlexSidecar", "crossrefSidecar", "orcidSidecar", "inputManifest")
        self.assertEqual(len(fields), 9)
        for field in fields:
            self.assertTrue(rendered[field].startswith("hdfs:///phase4/" + RUN + "/"))
        self.assertTrue(result["hadoopStepBinding"]["configObjectUriPendingPublication"])
        self.assertEqual(len(result["rawObjectArns"]), 4)
        self.assertTrue(all(arn.startswith(f"arn:aws:s3:::{RAW}/raw/phase4/") for arn in result["rawObjectArns"]))
        self.assertTrue(all("--execute-stage" in x["argv"] for x in result["stagerInvocations"]))
        self.assertFalse(result["cloudExecution"])
        validator_path = Path(os.environ.get(
            "SCHOLARCHAIN_STAGE_HDFS_BUNDLE",
            Path(__file__).with_name("ohio-candidate-20261112").joinpath("stage_hdfs_bundle.py")))
        spec = importlib.util.spec_from_file_location("existing_stage_hdfs_bundle", validator_path)
        self.assertIsNotNone(spec); self.assertIsNotNone(spec.loader)
        validator = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(validator)
        for manifest in result["stagingManifests"]:
            self.assertEqual(len(validator.validate_manifest(manifest)), len(manifest["objects"]))
    def test_cli_writes_two_exact_bucket_manifests_without_cloud_execution(self):
        output = self.root / "prepared" / "plan.json"
        args = ["builder", "--config", str(self.config), "--publication-receipt", str(self.receipt),
                "--run-id", RUN, "--account", ACCOUNT, "--region", "us-east-2", "--raw-bucket", RAW,
                "--artifact-bucket", ART, "--hdfs-root", "hdfs:///phase4", "--output", str(output)]
        with patch("sys.argv", args), contextlib.redirect_stdout(io.StringIO()):
            self.assertEqual(stage.main(), 0)
        plan = json.loads(output.read_text(encoding="utf-8"))
        self.assertFalse(plan["cloudExecution"])
        self.assertEqual([x["bucket"] for x in plan["stagingManifests"]], [RAW, ART])
        self.assertEqual([x["objects"] for x in plan["stagerInvocations"]], [4, 5])
        rendered_path = Path(plan["renderedConfig"]["path"])
        rendered_raw = rendered_path.read_bytes()
        self.assertEqual(len(rendered_raw), plan["renderedConfig"]["bytes"])
        self.assertEqual(hashlib.sha256(rendered_raw).hexdigest(), plan["renderedConfig"]["sha256"])
        self.assertEqual(plan["hadoopStepBinding"]["argsAfterConfigPublication"][1], plan["renderedConfig"]["sha256"])
        for invocation in plan["stagerInvocations"]:
            self.assertTrue(invocation["preparedOnly"])
            argv = invocation["argv"]
            self.assertEqual(argv[1], "scripts/phase6/emr/ohio-candidate-20261112/stage_hdfs_bundle.py")
            self.assertIn("--execute-stage", argv)
            manifest = Path(argv[argv.index("--manifest") + 1])
            self.assertTrue(manifest.is_file())
            self.assertEqual(json.loads(manifest.read_text(encoding="utf-8"))["bucket"], invocation["bucket"])
        self.assertFalse((self.root / f"{RUN}-raw-stage-receipt.json").exists())
    def test_missing_any_source_sidecar_manifest_or_jar_refuses(self):
        self.document["objects"] = self.objects[:-1]
        self.write_receipt()
        with self.assertRaisesRegex(stage.StageInputError, "exactly the 11 required"):
            self.build()
    def test_missing_required_role_refuses(self):
        self.document["objects"][-1] = dict(self.document["objects"][-1], role="extra")
        self.write_receipt()
        with self.assertRaisesRegex(stage.StageInputError, "unknown or duplicate role"):
            self.build()
    def test_sidecar_must_bind_exact_source_bytes(self):
        side = self.document["objects"][ROLES.index("dblp-sidecar")]
        side_raw = (self.root / side["localPath"]).read_bytes()
        side_doc = json.loads(side_raw)
        side_doc["output_sha256"] = "0" * 64
        raw = json.dumps(side_doc, separators=(",", ":")).encode()
        (self.root / side["localPath"]).write_bytes(raw)
        side["sha256"] = hashlib.sha256(raw).hexdigest(); side["bytes"] = len(raw)
        self.write_receipt()
        with self.assertRaisesRegex(stage.StageInputError, "does not hash-bind"):
            self.build()
    def test_wrong_bucket_and_path_escape_refuse(self):
        self.document["objects"][0]["uri"] = f"s3://{ART}/artifacts/not-raw"
        self.write_receipt()
        with self.assertRaisesRegex(stage.StageInputError, "bucket or shape"):
            self.build()
        self.document["objects"][0]["uri"] = f"s3://{RAW}/raw/phase4/../escape"
        self.write_receipt()
        with self.assertRaisesRegex(stage.StageInputError, "safe key"):
            self.build()
    def test_runid_mismatch_refuses_before_output(self):
        self.document["runId"] = "2d775d57-2f61-4c77-9be3-2092197c1448"
        self.write_receipt()
        with self.assertRaisesRegex(stage.StageInputError, "receipt account/region/run binding mismatch"):
            self.build()
    def test_config_missing_sidecar_field_refuses(self):
        bad = dict(CONFIG); del bad["orcidSidecar"]
        self.config.write_text(json.dumps(bad), encoding="utf-8")
        with self.assertRaisesRegex(stage.StageInputError, "required source, sidecar"):
            self.build()
    def test_historical_dataset_catalog_is_not_a_new_run_manifest(self):
        item = next(x for x in self.document["objects"] if x["role"] == stage.MANIFEST_ROLE)
        raw = json.dumps({"datasets": {"dblp": {"local_sha256": "a" * 64}}}).encode()
        (self.root / item["localPath"]).write_bytes(raw)
        item["sha256"] = hashlib.sha256(raw).hexdigest(); item["bytes"] = len(raw)
        self.write_receipt()
        with self.assertRaisesRegex(stage.StageInputError, "historical dataset catalog"):
            self.build()
    def test_input_manifest_uri_mismatch_refuses(self):
        item = next(x for x in self.document["objects"] if x["role"] == stage.MANIFEST_ROLE)
        path = self.root / item["localPath"]
        doc = json.loads(path.read_bytes())
        doc["inputs"][0]["uri"] = f"s3://{RAW}/raw/phase4/forged.xml"
        raw = json.dumps(doc, separators=(",", ":")).encode()
        path.write_bytes(raw); item["sha256"] = hashlib.sha256(raw).hexdigest(); item["bytes"] = len(raw)
        self.write_receipt()
        with self.assertRaisesRegex(stage.StageInputError, "source/sidecar binding mismatch"):
            self.build()
    def test_non_uuid4_refuses(self):
        with self.assertRaisesRegex(stage.StageInputError, "run-.*UUIDv4"):
            stage.build(self.config, self.receipt, run_id="run-1", account=ACCOUNT, region="us-east-2",
                        raw_bucket=RAW, artifact_bucket=ART, hdfs_root="hdfs:///phase4")
    def test_bare_uuidv4_refuses(self):
        bare = RUN.removeprefix("run-")
        with self.assertRaisesRegex(stage.StageInputError, "run-.*UUIDv4"):
            stage.build(self.config, self.receipt, run_id=bare, account=ACCOUNT, region="us-east-2",
                        raw_bucket=RAW, artifact_bucket=ART, hdfs_root="hdfs:///phase4")
    def test_rejects_all_eleven_objects_over_aggregate_bound_before_open(self):
        for item in self.document["objects"]:
            item["bytes"] = stage.MAX_OBJECT_BYTES
        self.write_receipt()
        with self.assertRaisesRegex(stage.StageInputError, "11 published objects exceed"):
            self.build()
    def test_file_size_is_checked_before_hashing(self):
        self.document["objects"][0]["bytes"] += 1
        self.write_receipt()
        with self.assertRaisesRegex(stage.StageInputError, "file size differs"):
            self.build()
    def test_local_path_escape_refuses(self):
        self.document["objects"][0]["localPath"] = "../secret"
        self.write_receipt()
        with self.assertRaisesRegex(stage.StageInputError, "escapes"):
            self.build()

if __name__ == "__main__": unittest.main(verbosity=2)


