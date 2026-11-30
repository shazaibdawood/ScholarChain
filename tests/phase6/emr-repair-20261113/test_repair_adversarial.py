"""Offline adversarial contracts for the Phase 6 EMR repair attempt.

All AWS-shaped payloads below are synthetic fixtures.  The tests never create
an AWS client and never invoke a cloud CLI.
"""
from __future__ import annotations

import ast
import copy
import hashlib
import importlib.util
import json
import os
from pathlib import Path
import shutil
import tempfile
import unittest
from unittest.mock import patch


SOURCE_ROOT = Path(__file__).resolve().parents[3]
EMR = SOURCE_ROOT / "scripts/phase6/emr/ohio-candidate-20261112"


def load(name: str, path: Path):
    spec = importlib.util.spec_from_file_location(name, path)
    if spec is None or spec.loader is None:
        raise RuntimeError(f"cannot load {path}")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


ENCRYPTION = load("repair_adversarial_encryption", EMR / "verify_ebs_encryption.py")
FAILURE = load("repair_adversarial_failure", EMR / "failure_evidence.py")
SUPERVISOR = load("repair_adversarial_supervisor", EMR / "launch_supervisor.py")
WATCHDOG = load("repair_adversarial_watchdog", EMR / "bound_watchdog.py")

KEY = "arn:aws:kms:us-east-2:001531385091:key/11111111-2222-3333-4444-555555555555"
ACTUAL_BUNDLE_ROOT = Path(r"C:\Users\shaza\AppData\Local\Temp\s6repair1\actual-failure-fixture-v2")
ACTUAL_INVENTORY_SHA256 = "cf0339a861f75c42a458a24326fb73d8224b290bc5456875ed4941c0c1871d24"
ACTUAL_SELECTION_SHA256 = "c06e370f3828dd8460dad9819e5c46911084fc97c936ab2927e3059014889314"


def synthetic_encryption_evidence(node_count: int = 2) -> dict:
    """Construct synthetic describe/list response envelopes for offline tests."""
    listed, ec2, volumes = [], [], []
    for index in range(node_count):
        iid = f"i-synthetic-{index}"
        root, data = f"vol-synthetic-root-{index}", f"vol-synthetic-data-{index}"
        listed.append({"Ec2InstanceId": iid})
        ec2.append({"InstanceId": iid, "RootDeviceName": "/dev/sda1", "BlockDeviceMappings": [
            {"DeviceName": "/dev/sda1", "Ebs": {"VolumeId": root}},
            {"DeviceName": "/dev/sdf", "Ebs": {"VolumeId": data}},
        ]})
        volumes.extend([
            {"VolumeId": root, "Encrypted": True, "KmsKeyId": KEY, "Size": 30,
             "Attachments": [{"InstanceId": iid}]},
            {"VolumeId": data, "Encrypted": True, "KmsKeyId": KEY, "Size": 32, "VolumeType": "gp3",
             "Attachments": [{"InstanceId": iid}]},
        ])
    return {
        "cluster": {"Cluster": {"Id": "j-SYNTHETIC", "Name": "synthetic-repair",
            "SecurityConfiguration": "synthetic-ebs", "Tags": [
                {"Key": "RunId", "Value": "synthetic-run"},
                {"Key": "Purpose", "Value": "synthetic-test"}]}},
        "instances": {"Instances": listed},
        "ec2Instances": {"Reservations": [{"Instances": ec2}]},
        "volumes": {"Volumes": volumes},
    }


ENCRYPTION_ARGS = {"cluster_id": "j-SYNTHETIC", "cluster_name": "synthetic-repair",
    "run_id": "synthetic-run", "purpose": "synthetic-test",
    "security_configuration": "synthetic-ebs", "kms_key_arn": KEY}


class EncryptionAdversarialTests(unittest.TestCase):
    def test_exactly_two_synthetic_cluster_instances_are_accepted(self):
        result = ENCRYPTION.verify(synthetic_encryption_evidence(2), **ENCRYPTION_ARGS)
        self.assertEqual(result["status"], "PASS")
        self.assertEqual(result["instanceCount"], 2)
        self.assertEqual(result["volumeCount"], 4)

    def test_one_or_three_synthetic_instances_cannot_satisfy_exact_two_node_contract(self):
        for count in (1, 3):
            with self.subTest(count=count), self.assertRaises(ENCRYPTION.EvidenceError):
                ENCRYPTION.verify(synthetic_encryption_evidence(count), **ENCRYPTION_ARGS)

    def test_wrong_key_on_either_root_or_data_volume_fails_closed(self):
        for volume_index in (0, 1):
            evidence = synthetic_encryption_evidence()
            evidence["volumes"]["Volumes"][volume_index]["KmsKeyId"] = "arn:aws:kms:us-east-2:001531385091:key/wrong"
            with self.subTest(volume_index=volume_index), self.assertRaises(ENCRYPTION.EvidenceError):
                ENCRYPTION.verify(evidence, **ENCRYPTION_ARGS)

    def test_live_encryption_probe_accepts_official_top_level_emr_response_and_rejects_wrapper_or_wrong_key(self):
        security_name = "scholarchain-p6-ohio-p6s25-ohio-1112-ebs-encryption"
        cluster_id = "j-SYNTHETIC-LIVE"
        expected_key = "arn:aws:kms:us-east-2:001531385091:key/11111111-2222-3333-4444-555555555555"
        recipe_path = SOURCE_ROOT / "docs/agent-runs/phase-06/emr-repair-20261113/encryption-recipe.json"
        recipe = json.loads(recipe_path.read_text(encoding="utf-8"))

        def probe(security_response):
            evidence = synthetic_encryption_evidence(2)
            cluster = evidence["cluster"]["Cluster"]
            cluster.update({"Id": cluster_id, "Name": SUPERVISOR.CLUSTER_NAME,
                            "SecurityConfiguration": security_name,
                            "Tags": [{"Key": "RunId", "Value": SUPERVISOR.RUN_ID},
                                     {"Key": "Purpose", "Value": SUPERVISOR.PURPOSE}]})
            evidence["instances"]["Instances"] = [
                {"Ec2InstanceId": row["InstanceId"]}
                for row in evidence["ec2Instances"]["Reservations"][0]["Instances"]]
            evidence["securityConfiguration"] = security_response

            def fake_aws(_exe, command):
                if command[:2] == ["emr", "describe-security-configuration"]:
                    return security_response
                if command[:2] == ["emr", "describe-cluster"]:
                    return evidence["cluster"]
                if command[:2] == ["emr", "list-instances"]:
                    return evidence["instances"]
                if command[:2] == ["ec2", "describe-instances"]:
                    return evidence["ec2Instances"]
                if command[:2] == ["ec2", "describe-volumes"]:
                    return evidence["volumes"]
                raise AssertionError(f"synthetic AWS mock received unexpected command: {command}")

            terraform_json = json.dumps({
                "ebs_encryption_security_configuration_name": {"value": security_name},
                "ebs_encryption_kms_key_arn": {"value": expected_key},
            })
            with tempfile.TemporaryDirectory() as temp:
                root = Path(temp)
                (root / "terraform-output-readback.json").write_text("", encoding="utf-8")
                completed = SUPERVISOR.subprocess.CompletedProcess([], 0, terraform_json, "")
                with patch.object(SUPERVISOR.subprocess, "run", return_value=completed), \
                     patch.object(SUPERVISOR, "aws_json", side_effect=fake_aws):
                    return SUPERVISOR.verify_live_ebs_encryption("synthetic-terraform", cluster_id,
                        terraform_exe="synthetic-terraform", module=SOURCE_ROOT,
                        tf_data_dir=root, evidence_root=root)

        config = copy.deepcopy(recipe)
        config["EncryptionConfiguration"]["AtRestEncryptionConfiguration"][
            "LocalDiskEncryptionConfiguration"]["AwsKmsKey"] = expected_key
        official_envelope = {"Name": security_name, "SecurityConfiguration": json.dumps(config),
                             "CreationDateTime": "2026-11-13T00:00:00Z"}
        passed = probe(official_envelope)
        self.assertEqual(passed["status"], "PASS")
        self.assertEqual(passed["verification"]["instanceCount"], 2)

        malformed_wrapper = {"SecurityConfigurationDetail": official_envelope}
        with self.assertRaises(SUPERVISOR.GateError):
            probe(malformed_wrapper)

        wrong_key_config = copy.deepcopy(config)
        wrong_key_config["EncryptionConfiguration"]["AtRestEncryptionConfiguration"][
            "LocalDiskEncryptionConfiguration"]["AwsKmsKey"] = (
                "arn:aws:kms:us-east-2:001531385091:key/aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee")
        wrong_key_envelope = {"Name": security_name, "SecurityConfiguration": json.dumps(wrong_key_config)}
        with self.assertRaisesRegex(SUPERVISOR.GateError, "exact customer KMS key recipe"):
            probe(wrong_key_envelope)

    def test_missing_or_extra_instance_identifiers_and_unreferenced_volumes_are_rejected(self):
        mutations = (
            lambda x: x["instances"]["Instances"].pop(),
            lambda x: x["instances"]["Instances"].append({"Ec2InstanceId": "i-unexpected"}),
            lambda x: x["volumes"]["Volumes"].append({"VolumeId": "vol-unreferenced",
                "Encrypted": True, "KmsKeyId": KEY, "Attachments": []}),
        )
        for mutate in mutations:
            evidence = copy.deepcopy(synthetic_encryption_evidence())
            mutate(evidence)
            with self.assertRaises(ENCRYPTION.EvidenceError):
                ENCRYPTION.verify(evidence, **ENCRYPTION_ARGS)


class EvidenceLifecycleAdversarialTests(unittest.TestCase):
    def test_launch_reserves_evidence_then_starts_watchdog_before_terraform_apply(self):
        source = (EMR / "launch_supervisor.py").read_text(encoding="utf-8")
        module = ast.parse(source)
        main = next(node for node in module.body if isinstance(node, ast.FunctionDef) and node.name == "main")
        calls = sorted((node for node in ast.walk(main) if isinstance(node, ast.Call)
                        and isinstance(node.func, ast.Attribute)
                        and isinstance(node.func.value, ast.Name)
                        and node.func.value.id == "subprocess" and node.func.attr == "Popen"),
                       key=lambda node: node.lineno)
        self.assertEqual(len(calls), 2)
        watchdog_call, terraform_call = (ast.unparse(node) for node in calls)
        self.assertIn("bound_watchdog.py", watchdog_call)
        self.assertIn("args.terraform_exe", terraform_call)
        self.assertIn("'apply'", terraform_call)
        reservation_calls = [node for node in ast.walk(main) if isinstance(node, ast.Call)
                             and isinstance(node.func, ast.Name)
                             and node.func.id == "reserve_stage_evidence"]
        self.assertEqual(len(reservation_calls), 1)
        self.assertLess(reservation_calls[0].lineno, calls[0].lineno)
        self.assertLess(calls[0].lineno, calls[1].lineno)

    @unittest.skipUnless(Path(r"C:\s6emr1\readback-receipt.json").is_file(),
                         "immutable partial-readback fixture is available only in this repair workspace")
    def test_actual_partial_readback_closes_over_30_physical_log_files_without_success_claim(self):
        receipt_path = Path(r"C:\s6emr1\readback-receipt.json")
        receipt, tuples, paths = FAILURE._readback_logs(
            receipt_path, FAILURE.CURRENT_PARTIAL_RECEIPT_SHA256, "j-0457538KRIY6OWKXPWF")
        self.assertEqual(receipt["status"], "PARTIAL_MISSING_EXPORT_MANIFEST")
        self.assertFalse(receipt["transportComplete"])
        self.assertFalse(receipt["evidenceClosure"])
        self.assertEqual(receipt["applicationEvidenceComplete"], "PENDING_SEMANTIC_CHECK")
        self.assertEqual(len(tuples), 30)
        self.assertEqual(len(paths), 30)
        self.assertEqual(receipt["totalBytes"], 44080)

    def actual_bundle_copy(self) -> tuple[Path, dict]:
        target = Path(tempfile.mkdtemp(prefix="synthetic-mutant-actual-failure-bundle-"))
        self.addCleanup(lambda: shutil.rmtree(target, ignore_errors=True))
        shutil.copytree(ACTUAL_BUNDLE_ROOT, target, dirs_exist_ok=True)
        bundle_path = target / "bundle.json"
        return target, json.loads(bundle_path.read_text(encoding="utf-8"))

    def validate_actual_bundle(self, root: Path, doc: dict, *, inventory_sha=ACTUAL_INVENTORY_SHA256,
                               selection_sha=ACTUAL_SELECTION_SHA256):
        return FAILURE.validate_bootstrap_failure_bundle(doc, evidence_root=root,
            expected_cluster_id="j-0457538KRIY6OWKXPWF",
            expected_inventory_sha256=inventory_sha,
            expected_selection_sha256=selection_sha,
            partial_receipt_path=root / "partial-readback-receipt.json",
            partial_receipt_sha256="78917503d5cee535a121c65bf12893913f7909d541bb78d50c8f49a8b728026f")

    @unittest.skipUnless((ACTUAL_BUNDLE_ROOT / "bundle.json").is_file(),
                         "orchestrator-assembled immutable actual-failure fixture is unavailable")
    def test_actual_complete_failure_bundle_validates_as_partial_evidence_only(self):
        root, doc = self.actual_bundle_copy()
        result = self.validate_actual_bundle(root, doc)
        self.assertEqual(result["status"], "PARTIAL_FAILURE_EVIDENCE_VALIDATED_ONLY")
        self.assertEqual(result["clusterId"], "j-0457538KRIY6OWKXPWF")
        self.assertEqual(result["sourceReadbackStatus"], "PARTIAL_MISSING_EXPORT_MANIFEST")
        self.assertFalse(result["applicationEvidenceComplete"])
        self.assertFalse(result["cleanupAuthority"])

    @unittest.skipUnless((ACTUAL_BUNDLE_ROOT / "bundle.json").is_file(),
                         "orchestrator-assembled immutable actual-failure fixture is unavailable")
    def test_actual_failure_bundle_rejects_cluster_id_version_and_nonlog_selection_mutants(self):
        root, doc = self.actual_bundle_copy()
        doc["clusterId"] = "j-SYNTHETIC-OTHER"
        with self.assertRaises(FAILURE.FailureEvidenceError):
            self.validate_actual_bundle(root, doc)

        root, doc = self.actual_bundle_copy()
        inventory_path = root / doc["boundInventory"]["path"]
        inventory = json.loads(inventory_path.read_text(encoding="utf-8"))
        inventory["versions"][0]["versionId"] = "synthetic-wrong-version"
        raw = json.dumps(inventory, indent=2).encode("utf-8")
        inventory_path.write_bytes(raw)
        changed_inventory_sha = hashlib.sha256(raw).hexdigest()
        doc["boundInventory"]["sha256"] = changed_inventory_sha
        with self.assertRaises(FAILURE.FailureEvidenceError):
            self.validate_actual_bundle(root, doc, inventory_sha=changed_inventory_sha)

        root, doc = self.actual_bundle_copy()
        selection_path = root / doc["exactSelection"]["path"]
        selection = json.loads(selection_path.read_text(encoding="utf-8"))
        selection["objects"][0]["key"] = f"runs/{FAILURE.RUN_ID}/runtime/synthetic-nonlog"
        raw = json.dumps(selection, indent=2).encode("utf-8")
        selection_path.write_bytes(raw)
        changed_selection_sha = hashlib.sha256(raw).hexdigest()
        doc["exactSelection"]["sha256"] = changed_selection_sha
        with self.assertRaisesRegex(FAILURE.FailureEvidenceError, "selection"):
            self.validate_actual_bundle(root, doc, selection_sha=changed_selection_sha)

    @unittest.skipUnless((ACTUAL_BUNDLE_ROOT / "bundle.json").is_file(),
                         "orchestrator-assembled immutable actual-failure fixture is unavailable")
    def test_actual_partial_failure_status_cannot_be_relabelled_success(self):
        root, doc = self.actual_bundle_copy()
        doc["status"] = "SUCCESS"
        with self.assertRaises(FAILURE.FailureEvidenceError):
            self.validate_actual_bundle(root, doc)

    def test_failure_evidence_must_remain_partial_and_cannot_claim_success(self):
        # Existing contract suite builds a fully bound failure bundle. Here we
        # pin the status boundary independently against a superficially complete
        # synthetic record; no success artifacts are fabricated.
        with tempfile.TemporaryDirectory() as temp:
            evidence_root = Path(temp)
            raw = b'{"Cluster":{"Id":"j-SYNTHETIC","Status":{"State":"TERMINATED"}}}'
            path = evidence_root / "terminal.json"
            path.write_bytes(raw)
            record = {"kind": "bootstrap-failure", "status": "SUCCESS",
                      "cleanupAuthority": False, "clusterId": "j-SYNTHETIC",
                      "rawTerminalCluster": {"path": "terminal.json", "sha256": hashlib.sha256(raw).hexdigest()}}
            with self.assertRaisesRegex(FAILURE.FailureEvidenceError, "partial bootstrap-failure label"):
                FAILURE.validate_bootstrap_failure_bundle(record, evidence_root=evidence_root,
                    expected_cluster_id="j-SYNTHETIC", expected_inventory_sha256="a" * 64,
                    expected_selection_sha256="b" * 64,
                    partial_receipt_path=Path(r"C:\s6emr1\readback-receipt.json"))

    def test_five_generic_manifest_placeholders_cannot_stand_in_for_failure_evidence(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            fake = {"kind": "bootstrap-failure", "status": "PARTIAL_BOOTSTRAP_FAILURE",
                    "cleanupAuthority": False, "clusterId": "j-SYNTHETIC",
                    "manifests": [{"status": "PASS"} for _ in range(5)]}
            with self.assertRaises(FAILURE.FailureEvidenceError):
                FAILURE.validate_bootstrap_failure_bundle(fake, evidence_root=root,
                    expected_cluster_id="j-SYNTHETIC", expected_inventory_sha256="a" * 64,
                    expected_selection_sha256="b" * 64,
                    partial_receipt_path=Path(r"C:\s6emr1\readback-receipt.json"))

    def test_stage_evidence_collision_preserves_existing_file_and_prevents_partial_reservation(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            collision = root / "watchdog.json"
            collision.write_text("preserve-me", encoding="utf-8")
            with self.assertRaises(SUPERVISOR.GateError):
                SUPERVISOR.reserve_stage_evidence(root)
            self.assertEqual(collision.read_text(encoding="utf-8"), "preserve-me")
            self.assertEqual(sorted(p.name for p in root.iterdir()), ["watchdog.json"])

    def test_child_failure_is_durable_partial_and_secret_sanitized(self):
        class SyntheticChild:
            def poll(self):
                return 17

        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            (root / "terraform.stdout.txt").write_text(
                "AWS_SECRET_ACCESS_KEY=synthetic-secret\n", encoding="utf-8")
            (root / "terraform.stderr.txt").write_text(
                "Authorization: Bearer synthetic-bearer\nAKIA1234567890ABCDEF\n", encoding="utf-8")
            record = {}
            SUPERVISOR.attach_child_result(record, root, SyntheticChild())
            child = record["terraformChild"]
            self.assertEqual(child["exitCode"], 17)
            self.assertEqual(child["status"], "COMPLETE")
            self.assertTrue(record["partialResult"])
            self.assertNotIn("synthetic-secret", (root / "terraform.stdout.txt").read_text(encoding="utf-8"))
            self.assertNotIn("synthetic-bearer", (root / "terraform.stderr.txt").read_text(encoding="utf-8"))
            self.assertNotIn("AKIA1234567890ABCDEF", (root / "terraform.stderr.txt").read_text(encoding="utf-8"))


class SyntheticAws:
    """Strictly synthetic AWS CLI runner; unexpected argv is a test failure."""
    def __init__(self, *, list_clusters, detail):
        self.list_clusters = list_clusters
        self.detail = detail
        self.calls = []

    def __call__(self, argv, **kwargs):
        self.calls.append(list(argv))
        if "list-clusters" in argv:
            return WATCHDOG.subprocess.CompletedProcess(argv, 0, json.dumps(self.list_clusters), "")
        if "describe-cluster" in argv:
            return WATCHDOG.subprocess.CompletedProcess(argv, 0, json.dumps(self.detail), "")
        raise AssertionError(f"synthetic mock received unexpected command: {argv}")


class WatchdogDiscoveryAdversarialTests(unittest.TestCase):
    def test_same_name_old_cluster_is_excluded_by_creation_time_and_exact_tags(self):
        listing = {"Clusters": [{"Id": "j-OLD", "Name": "same-name"}]}
        detail = {"Cluster": {"Id": "j-OLD", "Name": "same-name",
            "Tags": [{"Key": "RunId", "Value": "synthetic-run"},
                     {"Key": "Purpose", "Value": "synthetic-purpose"}],
            "Status": {"Timeline": {"CreationDateTime": "2026-11-13T00:00:00Z"}}}}
        aws = SyntheticAws(list_clusters=listing, detail=detail)
        found, status = WATCHDOG.discover_exact_cluster(name="same-name", run_id="synthetic-run",
            purpose="synthetic-purpose", attempt_start_epoch=1794600000,
            now_epoch=1794603600, runner=aws)
        self.assertIsNone(found)
        self.assertEqual(status, "candidate-outside-attempt-window")
        self.assertFalse(any("terminate-clusters" in call for call in aws.calls))

    def test_wrong_exact_attempt_tag_is_excluded(self):
        listing = {"Clusters": [{"Id": "j-SYNTHETIC", "Name": "same-name"}]}
        detail = {"Cluster": {"Id": "j-SYNTHETIC", "Name": "same-name",
            "Tags": [{"Key": "RunId", "Value": "different-run"},
                     {"Key": "Purpose", "Value": "synthetic-purpose"}],
            "Status": {"Timeline": {"CreationDateTime": "2026-11-13T01:00:00Z"}}}}
        aws = SyntheticAws(list_clusters=listing, detail=detail)
        found, status = WATCHDOG.discover_exact_cluster(name="same-name", run_id="synthetic-run",
            purpose="synthetic-purpose", attempt_start_epoch=1794530000,
            now_epoch=1794603600, runner=aws)
        self.assertIsNone(found)
        self.assertEqual(status, "candidate-tags-mismatch")

    def test_discovery_stops_at_original_first_attempt_deadline(self):
        class NoClusterAws:
            """Synthetic read-only responses: correct account and no visible clusters."""
            def __init__(self): self.calls = []
            def __call__(self, argv, **kwargs):
                self.calls.append(list(argv))
                if "get-caller-identity" in argv:
                    payload = {"Account": WATCHDOG.ACCOUNT_BOUND.ACCOUNT}
                elif "list-clusters" in argv:
                    payload = {"Clusters": []}
                else:
                    raise AssertionError(f"synthetic mock received unexpected command: {argv}")
                return WATCHDOG.subprocess.CompletedProcess(argv, 0, json.dumps(payload), "")

        now = [100.0]
        def clock(): return now[0]
        def sleep(seconds): now[0] += seconds
        aws = NoClusterAws()
        with tempfile.TemporaryDirectory() as temp, patch.dict(os.environ, {"SCHOLARCHAIN_HUMAN_APPROVED": "YES"}):
            manifest_path = Path(temp) / "synthetic-watchdog.json"
            args = ["--discover-name", "synthetic-name", "--discover-run-id", "synthetic-run",
                    "--discover-purpose", "synthetic-purpose", "--attempt-start-epoch", "100",
                    "--max-runtime-minutes", "1", "--poll-seconds", "15", "--manifest-path",
                    str(manifest_path), "--execute", "--human-approved"]
            code = WATCHDOG.main(args, runner=aws, clock=clock, sleeper=sleep)
            manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
        self.assertEqual(code, 2)
        self.assertEqual(manifest["deadlineEpoch"], 160.0)
        self.assertEqual(now[0], 1060.0)
        self.assertEqual(manifest["outcome"], "exact-cluster-not-identified-no-mutation")
        self.assertEqual(manifest["discoveryTailDeadlineEpoch"], manifest["deadlineEpoch"] + WATCHDOG.TAIL_SECONDS)
        self.assertFalse(any("terminate-clusters" in call for call in aws.calls))


if __name__ == "__main__":
    unittest.main(verbosity=2)
