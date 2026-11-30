from __future__ import annotations

import hashlib
import importlib.util
import json
import copy
import tempfile
import unittest
from unittest.mock import patch
from datetime import datetime, timezone
from pathlib import Path

SCRIPT = Path(__file__).parents[1] / "candidate" / "scripts" / "prepare_later_cf_trusted_launch.v02.py"
SPEC = importlib.util.spec_from_file_location("cf_launch_candidate", SCRIPT)
assert SPEC and SPEC.loader
M = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(M)


def raw(obj: object) -> bytes:
    return (json.dumps(obj, sort_keys=True, indent=2) + "\n").encode()


def sha(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


class Fixture:
    def __init__(self, root: Path):
        self.root = root
        self.root.mkdir(parents=True, exist_ok=True)
        self.future = datetime(2029, 1, 1, tzinfo=timezone.utc)
        config_raw = b'{"synthetic":true}\n'
        manifest_raw = b'{"syntheticManifest":true}\n'
        experiment_raw = b'{"syntheticExperimentManifest":true}\n'
        source_seal_raw = b'{"syntheticSourceSeal":true}\n'
        published_binding_raw = b'{"syntheticPublishedRunBinding":true}\n'
        self.experiment_manifest_path = self.write_bytes("experiment-manifest.json", experiment_raw)
        self.source_seal_path = self.write_bytes("source-seal.json", source_seal_raw)
        self.published_binding_path = self.write_bytes("published-run-binding.json", published_binding_raw)
        self.approval = {
            "schema": M.APPROVAL_SCHEMA, "decision": "APPROVED", "approvalId": "synthetic-approval",
            "approverId": "synthetic-person", "approvedAtUtc": "2028-12-01T00:00:00Z",
            "expiresAtUtc": "2030-01-01T00:00:00Z", "experimentManifestSha256": sha(experiment_raw),
            "sourceSealSha256": sha(source_seal_raw), "runtimeConfigSha256": sha(config_raw),
            "publishedRunBindingSha256": sha(published_binding_raw), "publishedRunId": "synthetic-run",
            "semanticManifestSha256": sha(manifest_raw), "vectorBucketName": "synthetic-vectors",
            "indexNames": ["scholarchain-papers-v1"],
            "model": {"provider": M.TITAN_IDENTITY["provider"], "modelId": M.TITAN_IDENTITY["modelId"],
                      "version": M.TITAN_IDENTITY["revision"],
                      "artifactSha256": M.TITAN_IDENTITY["artifactSha256"],
                      "settingsSha256": M.TITAN_SETTINGS["settingsHash"], "dimension": 512},
            "applicationArtifactSha256": "0" * 64,
            "limits": {"maxManifestBytes": 1048576, "maxDocuments": 10000,
                       "maxTotalTextBytes": 67108864, "maxBatchDocuments": 50,
                       "maxBatchBytes": 67108864, "maxAttempts": 3, "maxStageCalls": 20000,
                       "maxTotalGuardedCalls": 30000, "maxReadbackCalls": 10000,
                       "maxExpectedVectorBytes": 67108864, "maxDurationMillis": 3600000,
                       "maxPerCallTimeoutMillis": 30000},
            "deadlineUtc": "2029-12-01T00:00:00Z",
        }
        self.artifact_raw = b"synthetic-qualified-image-descriptor-only"
        self.approval["applicationArtifactSha256"] = sha(self.artifact_raw)
        self.approval_path = self.write("approval.json", self.approval)
        self.approval_raw = self.approval_path.read_bytes()
        self.artifact_path = self.write_bytes("application.artifact", self.artifact_raw)
        self.config_path = self.write_bytes("runtime-config.json", config_raw)
        self.manifest_path = self.write_bytes("manifest.json", manifest_raw)
        self.binding = {
            "schema": M.BINDING_SCHEMA, "decision": "APPROVED",
            "runtimeConfigSha256": sha(self.config_path.read_bytes()),
            "publishedRunBindingSha256": self.approval["publishedRunBindingSha256"],
            "manifestSha256": self.approval["semanticManifestSha256"],
            "humanInferenceApprovalSha256": sha(self.approval_raw),
            "experimentManifestSha256": self.approval["experimentManifestSha256"],
            "sourceSealSha256": self.approval["sourceSealSha256"],
            "applicationArtifactSha256": self.approval["applicationArtifactSha256"],
            "runId": self.approval["publishedRunId"], "modelVersion": M._titan_combined_model_version(),
            "settingsSha256": self.approval["model"]["settingsSha256"], "dimension": 512,
            "deadlineEpochMillis": int(datetime(2029, 12, 1, tzinfo=timezone.utc).timestamp() * 1000),
            "vectorBucketName": self.approval["vectorBucketName"],
            "indexNames": list(self.approval["indexNames"]), "limits": copy.deepcopy(self.approval["limits"]),
        }
        self.binding_path = self.write("binding.json", self.binding)
        self.request = {
            "schema": M.REQUEST_SCHEMA, "configPath": str(self.config_path),
            "configSha256": sha(self.config_path.read_bytes()), "manifestPath": str(self.manifest_path),
            "manifestSha256": sha(self.manifest_path.read_bytes()), "bindingPath": str(self.binding_path),
            "bindingSha256": sha(self.binding_path.read_bytes()), "outputPath": str(self.root / "report.json"),
        }
        self.request_path = self.write("request.json", self.request)
        self.packet_path = self.write("packet.json", {"fixture": "synthetic; not an approval"})
        deployment = {
            "accountId": "111122223333", "region": "us-east-2", "taskDefinitionArn": "arn:aws:ecs:us-east-2:111122223333:task-definition/synthetic:1",
            "taskDefinitionSha256": "8" * 64, "containerName": "semantic-once", "imageDigest": "sha256:" + "9" * 64,
            "entrypointSha256": "a" * 64,
        }
        tuple_sha = M._canonical_sha({"approvalRecord": self.approval, "deployment": deployment})
        self.human = {
            "schema": M.HUMAN_SCHEMA, "decision": "APPROVED", "approvalId": self.approval["approvalId"],
            "approverId": self.approval["approverId"], "observedAtUtc": self.approval["approvedAtUtc"],
            "expiresAtUtc": self.approval["expiresAtUtc"], "approvedPacketSha256": sha(self.packet_path.read_bytes()),
            "requestSha256": sha(self.request_path.read_bytes()), "approvalRecordSha256": sha(self.approval_raw),
            "applicationArtifactSha256": sha(self.artifact_raw), "accountId": deployment["accountId"],
            "region": deployment["region"], "tupleSha256": tuple_sha,
        }
        self.human_path = self.write("human.json", self.human)
        self.root_go = {
            "schema": M.ROOT_SCHEMA, "decision": "GO", "humanDecisionSha256": sha(self.human_path.read_bytes()),
            "approvedPacketSha256": sha(self.packet_path.read_bytes()), "requestSha256": sha(self.request_path.read_bytes()),
            "approvalRecordSha256": sha(self.approval_raw), "applicationArtifactSha256": sha(self.artifact_raw),
            "accountId": deployment["accountId"], "region": deployment["region"], "tupleSha256": tuple_sha,
            "issuedAtUtc": "2028-12-01T00:00:00Z", "expiresAtUtc": "2030-01-01T00:00:00Z",
        }
        self.root_path = self.write("root-go.json", self.root_go)
        self.work_order = {
            "schema": M.WORK_ORDER_SCHEMA, "status": "SYNTHETIC_TEST_ONLY", "launchId": "synthetic-launch",
            "packet": self.ref(self.packet_path), "humanDecision": self.ref(self.human_path),
            "rootGo": self.ref(self.root_path), "approvalRecord": self.ref(self.approval_path),
            "experimentManifest": self.ref(self.experiment_manifest_path),
            "sourceSeal": self.ref(self.source_seal_path),
            "publishedRunBinding": self.ref(self.published_binding_path),
            "request": self.ref(self.request_path), "applicationArtifact": {"path": str(self.artifact_path), "sha256": sha(self.artifact_raw)},
            "deployment": deployment, "tupleSha256": tuple_sha,
            "issuedAtUtc": "2028-12-01T00:00:00Z", "expiresAtUtc": "2029-11-01T00:00:00Z",
            "outputs": {"trustedLaunchPath": str(self.root / "out" / "trusted-launch.json"),
                        "provenancePath": str(self.root / "out" / "launch-provenance.json")},
        }
        self.work_order_path = self.write("work-order.json", self.work_order)
        self.work_order_sha = sha(self.work_order_path.read_bytes())

    def write(self, name: str, obj: object) -> Path:
        return self.write_bytes(name, raw(obj))

    def write_bytes(self, name: str, data: bytes) -> Path:
        path = self.root / name
        path.write_bytes(data)
        return path

    @staticmethod
    def ref(path: Path) -> dict[str, str]:
        return {"path": str(path), "sha256": sha(path.read_bytes())}


class TrustedLaunchTests(unittest.TestCase):
    def test_synthetic_positive_derives_service_binding_and_provenance_without_execution(self):
        with tempfile.TemporaryDirectory() as tmp:
            f = Fixture(Path(tmp))
            result = M.validate_work_order_bundle(str(f.work_order_path), f.work_order_sha,
                                                  now=f.future, allow_synthetic_fixture=True)
            launch = result["launch"]
            self.assertEqual(launch["schema"], M.LAUNCH_SCHEMA)
            self.assertEqual(launch["approvalRecordSha256"], sha(f.approval_raw))
            self.assertEqual(launch["requestSha256"], sha(f.request_path.read_bytes()))
            self.assertEqual(launch["applicationArtifactSha256"], sha(f.artifact_raw))
            argv = result["provenance"]["serviceArgv"]
            self.assertEqual(argv[argv.index("--trusted-launch-sha256") + 1], result["launchSha256"])
            self.assertEqual(argv[argv.index("--approval-record") + 1], str(f.approval_path))
            self.assertFalse(result["provenance"]["executionPerformed"])
            self.assertEqual(result["provenance"]["authority"], "NOT_ASSERTED_BY_MATERIALIZER")
            self.assertEqual(result["provenance"]["evidenceClass"], "SYNTHETIC_TEST_ONLY")

    def test_self_asserted_matching_forgery_fails_against_fixed_work_order_pin(self):
        with tempfile.TemporaryDirectory() as tmp:
            f = Fixture(Path(tmp))
            fixed_pin = f.work_order_sha
            forged_approval = dict(f.approval)
            forged_approval["approvalId"] = "self-asserted-attacker-approval"
            forged_approval_path = f.write("forged-approval.json", forged_approval)
            forged_binding = dict(f.binding)
            forged_binding["humanInferenceApprovalSha256"] = sha(forged_approval_path.read_bytes())
            forged_binding_path = f.write("forged-binding.json", forged_binding)
            forged_request = dict(f.request)
            forged_request["bindingPath"] = str(forged_binding_path)
            forged_request["bindingSha256"] = sha(forged_binding_path.read_bytes())
            forged_request_path = f.write("forged-request.json", forged_request)
            forged = dict(f.work_order)
            forged["launchId"] = "attacker-chosen"
            forged["approvalRecord"] = f.ref(forged_approval_path)
            forged["request"] = f.ref(forged_request_path)
            forged_path = f.write("forged-work-order.json", forged)
            caller_supplied_forgery_sha = sha(forged_path.read_bytes())
            self.assertNotEqual(caller_supplied_forgery_sha, fixed_pin)
            # A self-consistent APPROVED/request/digest bundle still cannot replace
            # the fixed operator/task work-order pin.
            with self.assertRaisesRegex(M.Refused, "exact raw bytes"):
                M.validate_work_order_bundle(str(forged_path), fixed_pin, now=f.future, allow_synthetic_fixture=True)

    def test_wrong_root_human_packet_request_or_approval_bytes_refuse(self):
        for label in ("rootGo", "humanDecision", "packet", "request", "approvalRecord",
                      "experimentManifest", "sourceSeal", "publishedRunBinding"):
            with self.subTest(label=label), tempfile.TemporaryDirectory() as tmp:
                f = Fixture(Path(tmp))
                ref = f.work_order[label]
                Path(ref["path"]).write_bytes(b'{"decision":"APPROVED","selfAsserted":true}\n')
                with self.assertRaises(M.Refused):
                    M.validate_work_order_bundle(str(f.work_order_path), f.work_order_sha,
                                                 now=f.future, allow_synthetic_fixture=True)

    def test_pending_approval_and_tuple_drift_refuse(self):
        with tempfile.TemporaryDirectory() as tmp:
            f = Fixture(Path(tmp))
            f.approval["decision"] = "PENDING"
            with self.assertRaises(M.Refused):
                M._validate_approval(f.approval)
        with tempfile.TemporaryDirectory() as tmp:
            f = Fixture(Path(tmp))
            f.binding["limits"]["maxDocuments"] = 9999
            f.binding_path.write_bytes(raw(f.binding))
            request = dict(f.request)
            request["bindingSha256"] = sha(f.binding_path.read_bytes())
            with self.assertRaisesRegex(M.Refused, "tuple mismatch: limits"):
                M._validate_request_binding(request, sha(raw(request)), f.approval, sha(f.approval_raw))

    def test_provider_revision_is_not_the_combined_execution_model_version(self):
        with tempfile.TemporaryDirectory() as tmp:
            f = Fixture(Path(tmp))
            combined = M._titan_combined_model_version()
            self.assertEqual(combined, "c40e707737663e4456f6ee04473076665dc7a52d9363f3733d5a89cd9bd6f3e6")
            self.assertEqual(f.approval["model"]["version"], "provider-managed")
            self.assertNotEqual(f.approval["model"]["version"], combined)
            request = dict(f.request)
            M._validate_request_binding(request, sha(raw(request)), f.approval, sha(f.approval_raw))

            f.binding["modelVersion"] = f.approval["model"]["version"]
            f.binding_path.write_bytes(raw(f.binding))
            request["bindingSha256"] = sha(f.binding_path.read_bytes())
            with self.assertRaisesRegex(M.Refused, "tuple mismatch: modelVersion"):
                M._validate_request_binding(request, sha(raw(request)), f.approval, sha(f.approval_raw))

    def test_materialization_is_create_only_and_never_launches(self):
        with tempfile.TemporaryDirectory() as tmp:
            f = Fixture(Path(tmp))
            result = M.materialize(str(f.work_order_path), f.work_order_sha, allow_synthetic_fixture=True, now=f.future)
            launch_path = Path(result["launchPath"])
            provenance_path = Path(result["provenancePath"])
            launch = json.loads(launch_path.read_bytes())
            provenance = json.loads(provenance_path.read_bytes())
            self.assertEqual(launch["requestSha256"], sha(f.request_path.read_bytes()))
            self.assertEqual(provenance["status"], "PREPARED_NOT_EXECUTED")
            self.assertEqual(provenance["authority"], "NOT_ASSERTED_BY_MATERIALIZER")
            self.assertFalse(provenance["actualTaskLaunch"])
            self.assertEqual((provenance["awsCalls"], provenance["modelCalls"], provenance["vectorWrites"]), (0, 0, 0))
            launch_before = launch_path.read_bytes()
            with self.assertRaises(M.Refused):
                M.materialize(str(f.work_order_path), f.work_order_sha, allow_synthetic_fixture=True, now=f.future)
            self.assertEqual(launch_path.read_bytes(), launch_before)

    def test_real_cli_is_fail_closed_without_governed_operator_work_order_pin(self):
        self.assertIsNone(M.EXPECTED_OPERATOR_WORK_ORDER_SHA256)
        self.assertEqual(M.main(["--prepare-only", "--operator-work-order", "C:/absent.json",
                                 "--operator-work-order-sha256", "0" * 64]), 2)

    def test_no_process_or_socket_can_escape_the_inert_validator(self):
        with tempfile.TemporaryDirectory() as tmp:
            f = Fixture(Path(tmp))
            with patch("subprocess.Popen", side_effect=AssertionError("process launch denied")), \
                 patch("socket.socket", side_effect=AssertionError("socket denied")):
                result = M.validate_work_order_bundle(str(f.work_order_path), f.work_order_sha,
                                                      now=f.future, allow_synthetic_fixture=True)
            self.assertEqual(result["provenance"]["awsCalls"], 0)
            self.assertEqual(result["provenance"]["modelCalls"], 0)


if __name__ == "__main__":
    unittest.main(verbosity=2)
