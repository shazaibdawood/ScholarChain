"""Feature tests for the frozen repair publisher to consumer/readback bridge."""
from __future__ import annotations

import json
import subprocess
import tempfile
import unittest
import hashlib
import failure_evidence
import readback_exported_evidence as readback
from pathlib import Path
from unittest.mock import patch

import bootstrap_repair_publication as publisher
import validate_local_launch_binding as consumer


ROOT = Path(__file__).resolve().parents[4]


class RepairPublicationBridgeTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.inputs = publisher.load_static_inputs(ROOT)

    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.work = Path(self.temp.name)

    def tearDown(self):
        self.temp.cleanup()

    def produce_binding(self) -> tuple[dict, Path]:
        paths = {"tool_aws": self.work / "aws.exe", "basePublication": self.work / "publication.json",
                 "baseReceipt": self.work / "receipt.json", "baseLedger": self.work / "ledger.json"}
        paths["basePublication"].write_text("{}", encoding="utf-8")
        paths["baseReceipt"].write_text("{}", encoding="utf-8")
        paths["baseLedger"].write_text('{"Versions":[]}', encoding="utf-8")
        workroot = self.work / "publisher-output"
        source = {"sourceCommit": "a" * 40, "sourceTree": "b" * 40,
                  "commitManifestSha256": "c" * 64, "completeSourceBindingSha256": "d" * 64}

        def fake_call(exe, env, *argv, timeout=120, deadline=None):
            if argv[:2] == ("s3api", "put-object"):
                return subprocess.CompletedProcess([], 0, '{"VersionId":"version-1","ETag":"fixture-etag"}', "")
            if argv[:2] == ("s3api", "get-object"):
                Path(argv[-1]).write_bytes(self.inputs["sourceBytes"])
                return subprocess.CompletedProcess([], 0, '{"VersionId":"version-1"}', "")
            if argv[:2] == ("s3api", "put-bucket-policy"):
                return subprocess.CompletedProcess([], 0, "{}", "")
            self.fail(f"unexpected synthetic publisher call: {argv}")

        def fake_json(exe, env, *argv, deadline=None):
            return {"Policy": publisher.canonical_policy(self.inputs["afterPolicy"]).decode()}

        def fake_prechecks(inputs, paths_arg, env, policy_path, ledger):
            policy_path.write_bytes(inputs["afterPolicyBytes"])
            return {"fixture": True}

        args = type("Args", (), {"source_root": str(ROOT), "workroot": str(workroot)})()
        with patch.object(publisher, "prechecks", side_effect=fake_prechecks), \
             patch.object(publisher, "aws_call", side_effect=fake_call), \
             patch.object(publisher, "aws_json", side_effect=fake_json):
            binding = publisher.execute_transaction(args, self.inputs, {}, paths, source)
        binding_path = workroot / "final-binding.json"
        return binding, binding_path

    def validate(self, binding_path: Path):
        proposal = ROOT / "docs/agent-runs/phase-06/emr-repair-20261113/bootstrap-publication-proposal.json"
        raw = proposal.read_bytes()
        import hashlib
        return consumer.load_repair_extension({}, str(proposal), hashlib.sha256(raw).hexdigest(),
                                              str(binding_path), consumer.digest(binding_path), "a" * 40)

    def test_actual_publisher_binding_is_accepted_by_consumer(self):
        produced, binding_path = self.produce_binding()
        self.assertEqual(produced["kind"], "phase6-bootstrap-repair")
        self.assertNotIn("localPath", produced["object"])
        self.assertTrue(Path(produced["readback"]["localPath"]).is_absolute())
        result = self.validate(binding_path)
        self.assertEqual(result["versionId"], "version-1")

    def test_changed_version_and_readback_bytes_fail_closed(self):
        _, binding_path = self.produce_binding()
        original = json.loads(binding_path.read_text(encoding="utf-8"))
        changed = dict(original)
        changed["object"] = dict(original["object"], versionId="wrong-version")
        binding_path.write_text(json.dumps(changed), encoding="utf-8")
        with self.assertRaisesRegex(ValueError, "VersionId"):
            self.validate(binding_path)
        binding_path.write_text(json.dumps(original), encoding="utf-8")
        Path(original["readback"]["localPath"]).write_bytes(b"changed bytes")
        with self.assertRaisesRegex(ValueError, "external repair readback bytes"):
            self.validate(binding_path)

    def test_readback_reuses_repair_and_prior_logs_and_fetches_only_new_current_outputs(self):
        _, binding_path = self.produce_binding()
        prior_path = Path(r"C:\s6emr1\readback-receipt.json")
        prior_sha = "78917503d5cee535a121c65bf12893913f7909d541bb78d50c8f49a8b728026f"
        prior = json.loads(prior_path.read_text(encoding="utf-8"))
        _, prior_pairs, _ = failure_evidence._readback_logs(prior_path, prior_sha, prior["clusterId"])
        accepted_versions = {}
        live = []
        for i in range(48):
            key = f"runs/{readback.RUN_ID}/runtime/base-{i}"
            ident = (key, f"base-v-{i}")
            row = {"bytes": i + 1, "isLatest": True}
            accepted_versions[ident] = row
            live.append({"Key": key, "VersionId": ident[1], "Size": row["bytes"], "IsLatest": True})
        # Three prior versions preserve the accepted 51-version/48-key ledger shape.
        for i in range(3):
            key = f"runs/{readback.RUN_ID}/runtime/base-{i}"
            ident = (key, f"base-old-{i}")
            row = {"bytes": i + 10, "isLatest": False}
            accepted_versions[ident] = row
            live.append({"Key": key, "VersionId": ident[1], "Size": row["bytes"], "IsLatest": False})
        for row in prior["objects"]:
            live.append({"Key": row["key"], "VersionId": row["versionId"], "Size": row["bytes"], "IsLatest": True})
        binding = json.loads(binding_path.read_text(encoding="utf-8"))
        repair_obj = binding["object"]
        live.append({"Key": repair_obj["key"], "VersionId": repair_obj["versionId"],
                     "Size": repair_obj["bytes"], "IsLatest": True})
        cluster_id = "j-NEWCLUSTER123456"
        fresh = [
            {"Key": f"runs/{readback.RUN_ID}/output/new-result.bin", "VersionId": "output-v1", "Size": 4, "IsLatest": True},
            {"Key": f"runs/{readback.RUN_ID}/logs/{cluster_id}/node/i-0123456789abcdef0/stderr.gz", "VersionId": "log-v1", "Size": 3, "IsLatest": True},
        ]
        live.extend(fresh)
        fetched = []

        def fake_aws(profile, *args, runner=subprocess.run):
            if args[:2] == ("s3api", "get-object"):
                key, version, target = args[args.index("--key") + 1], args[args.index("--version-id") + 1], Path(args[-1])
                content = b"data" if version == "output-v1" else b"log"
                target.write_bytes(content)
                fetched.append((key, version))
                return subprocess.CompletedProcess([], 0, json.dumps({"VersionId": version}), "")
            if args[:2] == ("emr", "describe-cluster"):
                return subprocess.CompletedProcess([], 0, json.dumps({"Cluster": {"Id": cluster_id,
                    "Tags": [{"Key": "RunId", "Value": readback.RUN_ID},
                             {"Key": "Purpose", "Value": "scholarchain-phase6-validation"}],
                    "Status": {"State": "TERMINATED_WITH_ERRORS"}}}), "")
            if args[:2] == ("s3api", "get-bucket-versioning"):
                return subprocess.CompletedProcess([], 0, '{"Status":"Enabled"}', "")
            raise AssertionError(f"unexpected synthetic readback call {args}")

        fake_published = {}
        accepted = {"versions": accepted_versions, "sha256": readback.ACCEPTED_LEDGER_SHA256}
        with patch.object(readback.pub, "verify_executor_identity"), \
             patch.object(readback, "validate_reused_proofs", return_value=(fake_published, {}, accepted)), \
             patch.object(readback, "list_all_versions", return_value=(live, [])), \
             patch.object(readback, "aws", side_effect=fake_aws):
            receipt = readback.readback_new_outputs(
                "scholarchain-readiness", cluster_id, self.work / "output", self.work / "receipt.json",
                self.work / "unused-publication.json", readback.ACCEPTED_PUBLICATION_SHA256,
                self.work / "unused-complete-receipt.json", readback.ACCEPTED_RECEIPT_SHA256,
                self.work / "unused-ledger.json", readback.ACCEPTED_LEDGER_SHA256, True,
                bootstrap_repair_proposal=ROOT / "docs/agent-runs/phase-06/emr-repair-20261113/bootstrap-publication-proposal.json",
                bootstrap_repair_proposal_sha=hashlib.sha256((ROOT / "docs/agent-runs/phase-06/emr-repair-20261113/bootstrap-publication-proposal.json").read_bytes()).hexdigest(),
                bootstrap_repair_binding=binding_path, bootstrap_repair_binding_sha=consumer.digest(binding_path),
                repair_source_commit="a" * 40, prior_failed_readback=prior_path,
                prior_failed_readback_sha=prior_sha)
        self.assertEqual(len(receipt["reusedRepairBootstrap"]), 1)
        self.assertEqual(len(receipt["reusedPriorFailureLogs"]), 30)
        self.assertEqual(set(fetched), {(row["Key"], row["VersionId"]) for row in fresh})
        self.assertEqual(receipt["status"], "PARTIAL_MISSING_EXPORT_MANIFEST")

    def test_unknown_repair_version_and_old_log_version_fail_closed(self):
        _, binding_path = self.produce_binding()
        prior_path = Path(r"C:\s6emr1\readback-receipt.json")
        prior_sha = "78917503d5cee535a121c65bf12893913f7909d541bb78d50c8f49a8b728026f"
        prior = json.loads(prior_path.read_text(encoding="utf-8"))
        accepted_versions = {}
        live = []
        for i in range(48):
            key = f"runs/{readback.RUN_ID}/runtime/base-{i}"
            ident = (key, f"base-v-{i}")
            accepted_versions[ident] = {"bytes": i + 1, "isLatest": True}
            live.append({"Key": key, "VersionId": ident[1], "Size": i + 1, "IsLatest": True})
        for i in range(3):
            key = f"runs/{readback.RUN_ID}/runtime/base-{i}"
            ident = (key, f"base-old-{i}")
            accepted_versions[ident] = {"bytes": i + 10, "isLatest": False}
            live.append({"Key": key, "VersionId": ident[1], "Size": i + 10, "IsLatest": False})
        binding = json.loads(binding_path.read_text(encoding="utf-8"))
        repair_obj = binding["object"]
        repair_row = {"Key": repair_obj["key"], "VersionId": repair_obj["versionId"], "Size": repair_obj["bytes"], "IsLatest": True}
        live.append(repair_row)
        live.extend({"Key": row["key"], "VersionId": row["versionId"], "Size": row["bytes"], "IsLatest": True} for row in prior["objects"])
        old_log = prior["objects"][0]
        live.append({"Key": old_log["key"], "VersionId": "unknown-old-version", "Size": old_log["bytes"], "IsLatest": False})
        cluster_id = "j-NEWCLUSTER123456"
        def fake_aws(profile, *args, runner=subprocess.run):
            if args[:2] == ("emr", "describe-cluster"):
                return subprocess.CompletedProcess([], 0, json.dumps({"Cluster": {"Id": cluster_id,
                    "Tags": [{"Key": "RunId", "Value": readback.RUN_ID},
                             {"Key": "Purpose", "Value": "scholarchain-phase6-validation"}],
                    "Status": {"State": "TERMINATED_WITH_ERRORS"}}}), "")
            if args[:2] == ("s3api", "get-bucket-versioning"):
                return subprocess.CompletedProcess([], 0, '{"Status":"Enabled"}', "")
            raise AssertionError(f"unexpected synthetic AWS call {args}")
        def attempt():
            with patch.object(readback.pub, "verify_executor_identity"), \
                 patch.object(readback, "validate_reused_proofs", return_value=({}, {}, {"versions": accepted_versions})), \
                 patch.object(readback, "list_all_versions", return_value=(live, [])), \
                 patch.object(readback, "aws", side_effect=fake_aws):
                readback.readback_new_outputs(
                    "scholarchain-readiness", cluster_id, self.work / "out", self.work / "receipt.json",
                    self.work / "pub", readback.ACCEPTED_PUBLICATION_SHA256, self.work / "pr", readback.ACCEPTED_RECEIPT_SHA256,
                    self.work / "ledger", readback.ACCEPTED_LEDGER_SHA256, True,
                    bootstrap_repair_proposal=ROOT / "docs/agent-runs/phase-06/emr-repair-20261113/bootstrap-publication-proposal.json",
                    bootstrap_repair_proposal_sha=hashlib.sha256((ROOT / "docs/agent-runs/phase-06/emr-repair-20261113/bootstrap-publication-proposal.json").read_bytes()).hexdigest(),
                    bootstrap_repair_binding=binding_path, bootstrap_repair_binding_sha=consumer.digest(binding_path),
                    repair_source_commit="a" * 40, prior_failed_readback=prior_path, prior_failed_readback_sha=prior_sha)
        live[live.index(repair_row)] = {**repair_row, "VersionId": "unknown-repair-version"}
        with self.assertRaisesRegex(readback.ReadbackError, "unknown bootstrap repair key or VersionId"):
            attempt()
        live[live.index({**repair_row, "VersionId": "unknown-repair-version"})] = repair_row
        with self.assertRaisesRegex(readback.ReadbackError, "unknown old failed-attempt log version"):
            attempt()


if __name__ == "__main__":
    unittest.main()
