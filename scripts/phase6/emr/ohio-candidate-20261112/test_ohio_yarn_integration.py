import json
import unittest
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parent))
import build_ohio_hdfs_stage_manifest
import stage_hdfs_bundle


ROOT = Path(__file__).resolve().parents[4]
CANDIDATE = ROOT / "scripts/phase6/emr/ohio-candidate-20261112"
EXPERIMENT = ROOT / "experiments/phase6/ohio-candidate-20261112"


class OhioYarnIntegrationTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.wrapper = (CANDIDATE / "submit_yarn_ohio_source25_with_evidence.sh").read_text()
        cls.stage = json.loads((EXPERIMENT / "staging-plan.json").read_text())
        cls.yarn = json.loads((EXPERIMENT / "yarn-submit-plan.json").read_text())

    def test_wrapper_localizes_exact_plan_files(self):
        hdfs = self.stage["hdfs"]
        files = ",".join((
            hdfs["graphRoot"].split("/input/")[0] + "/input/phase6-config-hdfs.json#phase6-config-hdfs.json",
            hdfs["resolution"] + "#source-decisions.json",
            hdfs["policy"] + "#phase5-policy.conf",
            hdfs["buildManifest"] + "#source-hash-inventory-after.json",
        ))
        archives = hdfs["codeRoot"]
        if not archives:
            archives = hdfs["graphRoot"].split("/input/")[0] + "/runtime/code-root.zip#code"
        self.assertIn("PHASE6_SUBMIT_FILES='" + files + "'", self.wrapper)
        self.assertIn("PHASE6_CODE_ARCHIVE_URI='" + archives + "'", self.wrapper)
        self.assertNotIn("s3://", self.wrapper.split("PHASE6_SUBMIT_FILES=", 1)[1].split("\n", 1)[0])
        self.assertIn("--files \"$PHASE6_SUBMIT_FILES\" \\", self.wrapper)
        self.assertIn("--archives \"$PHASE6_CODE_ARCHIVE_URI\" \\", self.wrapper)

    def test_wrapper_uses_staged_jar_and_config_contract(self):
        runtime = self.stage["runtime"]
        self.assertIn('"$PHASE6_ROOT/phase6-bundle.jar" --config phase6-config-hdfs.json', self.wrapper)
        self.assertIn('test -f "$PHASE6_ROOT/phase6-config.json"', self.wrapper)
        self.assertIn('sha256sum "$PHASE6_ROOT/phase6-config.json"', self.wrapper)
        self.assertIn(runtime["configSha256"], self.yarn["configSha256"])

    def test_existing_bootstrap_install_path_accepts_additive_wrapper(self):
        bootstrap = (CANDIDATE / "bootstrap.sh").read_text()
        terraform = (ROOT / "infra/terraform/phase6-ohio-candidate-20261112/main.tf").read_text()
        self.assertIn('submitWrapper) target="$root/bin/submit_yarn_smoke_with_evidence.sh"', bootstrap)
        self.assertIn('exec "$root/bin/submit_yarn_smoke_with_evidence.sh" "$@"', bootstrap)
        self.assertIn(r'exec \"$root/bin/submit_yarn_smoke_with_evidence.sh\"', terraform)
        self.assertIn(r'\"$root/bin/submit_yarn_smoke_with_evidence.sh\"', terraform)
        self.assertIn('roles=("stageManifest", "stageTool", "evidenceExporter", "submitWrapper")', bootstrap)
        self.assertIn('version=x.get("versionId")', bootstrap)
        self.assertIn('sha=x.get("sha256")', bootstrap)

    def test_stage_builder_binds_every_submit_file_and_archive_version(self):
        objects = []
        inp = self.stage["input"]
        for item in inp["objects"]:
            objects.append({"uri": item["destinationS3Uri"], "versionId": "test-version", "sha256": item["sha256"], "bytes": item["bytes"]})
        for item in inp["supportingManifestAndConfigArtifacts"]:
            objects.append({"uri": item["destinationS3Uri"], "versionId": "test-version", "sha256": item["sha256"], "bytes": item["bytes"]})
        for item in self.stage["runtime"]["artifacts"]:
            if item["purpose"] in {"Phase6Main buildHash input", "YARN Spark archive; staged to HDFS spark-yarn-archive.zip"}:
                objects.append({"uri": item["destinationS3Uri"], "versionId": "test-version", "sha256": item["sha256"], "bytes": item["bytes"]})
        code = self.stage["runtime"]["codeArchive"]
        objects.append({"uri": code["destinationS3Uri"], "versionId": "test-version", "sha256": code["sha256"], "bytes": code["bytes"]})
        publication = {"account": self.stage["accountId"], "region": self.stage["region"], "bucket": self.stage["bucket"], "runId": self.stage["runId"], "objects": objects}
        manifest = build_ohio_hdfs_stage_manifest.build(self.stage, publication)
        by_role = {item["role"]: item for item in manifest["objects"]}
        self.assertEqual(sum(1 for x in manifest["objects"] if x["role"] == "input-file"), 23)
        root = self.stage["hdfs"]["graphRoot"].split("/input/")[0]
        self.assertEqual(by_role["code-file"]["destination"], root + "/runtime/code-root.zip")
        self.assertEqual(by_role["config-file"]["destination"], root + "/input/phase6-config-hdfs.json")
        self.assertTrue(all(x["versionId"] == "test-version" for x in manifest["objects"]))
        self.assertTrue(set(manifest["requiredRoles"]).issubset({x["role"] for x in manifest["objects"]}))
        self.assertEqual(len(stage_hdfs_bundle.validate_manifest(manifest)), len(manifest["objects"]))
        self.assertIn('roles=("stageManifest", "stageTool", "evidenceExporter", "submitWrapper")', (CANDIDATE / "bootstrap.sh").read_text())
        self.assertIn('version=x.get("versionId")', (CANDIDATE / "bootstrap.sh").read_text())
        self.assertIn('sha=x.get("sha256")', (CANDIDATE / "bootstrap.sh").read_text())

    def test_plan_and_wrapper_keep_runtime_aliases_and_yarn_layout(self):
        command = self.yarn["command"]
        confs = [command[i + 1] for i, x in enumerate(command[:-1]) if x == "--conf"]
        self.assertIn("spark.yarn.archive=" + self.stage["hdfs"]["yarnArchive"], confs)
        self.assertIn("spark.eventLog.dir=" + self.stage["hdfs"]["eventLog"], confs)
        self.assertIn("--archives", command)
        cfg = json.loads((EXPERIMENT / "phase6-config-hdfs.json").read_text())
        self.assertEqual(cfg["codeRoot"], "code")
        self.assertIn("--config phase6-config-hdfs.json", self.wrapper)
        self.assertIn("source-decisions.json#source-decisions.json", self.wrapper)
        self.assertIn("phase5-policy.conf#phase5-policy.conf", self.wrapper)
        self.assertIn("source-hash-inventory-after.json#source-hash-inventory-after.json", self.wrapper)


if __name__ == "__main__":
    unittest.main()
