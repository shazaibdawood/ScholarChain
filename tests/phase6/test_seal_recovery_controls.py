from __future__ import annotations

import base64
import hashlib
import importlib
import json
import sys
import tempfile
import unittest
from unittest.mock import patch
from pathlib import Path
from typing import Any, Mapping


CANDIDATE = Path(__file__).resolve().parents[2]
SCRIPTS = CANDIDATE / "scripts" / "phase6" / "emr" / "ohio-candidate-20261112"
BINDING_PATH = CANDIDATE / "docs" / "agent-runs" / "phase-06" / "seal-recovery-20261113" / "recovery-binding.json"
W3_KEY = "runs/p6s25-ohio-1112/runtime/phase6-stage-manifest.json"
W4_KEY = "runs/p6s25-ohio-1112/runtime/runtime-closure-manifest.json"
W5_KEY = "runs/p6s25-ohio-1112/runtime/phase6-deployment-manifest.json"
SEAL_KEYS = (W3_KEY, W4_KEY, W5_KEY)
# Test-only fake gate; this is not an operational authorization.
TEST_ONLY_OPERATOR_WINDOW = True

sys.path.insert(0, str(SCRIPTS))
controls = importlib.import_module("seal_recovery_controls")
guard = importlib.import_module("seal_recovery_guard")


def load_binding() -> dict[str, Any]:
    return json.loads(BINDING_PATH.read_bytes().decode("utf-8", errors="strict"))


def digest(raw: bytes) -> str:
    return hashlib.sha256(raw).hexdigest()


class OfflineS3:
    """Stateful versioned-object fake; no process, socket, SDK, or AWS CLI use."""

    def __init__(self, binding: dict[str, Any], *, fault: str | None = None) -> None:
        self.binding = binding
        self.fault = fault
        self.initial = binding["initialLedger"]["objects"]
        self.current = {row["key"]: row["versionId"] for row in self.initial}
        self.etags = {key: f'"opaque-etag-{i}"' for i, key in enumerate(self.current)}
        self.contents: dict[tuple[str, str], bytes] = {}
        for name, key in (("oldW3Payload", W3_KEY), ("oldW4Payload", W4_KEY), ("oldW5Payload", W5_KEY)):
            info = binding["inputFiles"][name]
            raw = Path(info["path"]).read_bytes()
            self.contents[(key, self.current[key])] = raw
        self.put_calls: list[tuple[str, str, str, str]] = []
        self.list_calls = 0
        self.new_versions: list[tuple[str, str]] = []
        self.readback_calls = 0
        self.identity_calls = 0
        self.calls: list[str] = []
        self.receipt_path: Path | None = None
        self.raw_put_responses: list[dict[str, Any]] = []
        self.durable_before_readback: list[dict[str, Any]] = []
        self.post_put_get_calls = 0

    def verify_identity(self) -> Mapping[str, Any]:
        self.calls.append("verify_identity")
        self.identity_calls += 1
        account = self.binding["identity"]["account"]
        arn = f"arn:aws:sts::{account}:assumed-role/AccountFullAccessRole/synthetic-test-session"
        if self.fault == "wrong-account":
            account = "999999999999"
        elif self.fault == "wrong-role":
            arn = f"arn:aws:sts::{account}:assumed-role/OtherRole/synthetic-test-session"
        return {"Account": account, "Arn": arn}

    def verify_bucket_controls(self) -> Mapping[str, Any]:
        self.calls.append("verify_bucket_controls")
        if self.fault in {"versioning-disabled", "wrong-region", "bad-encryption", "public-block-off", "bucket-policy", "lifecycle"}:
            raise controls.RecoveryError(f"injected bucket control failure: {self.fault}")
        return {"versioning": {"Status": "Enabled"}, "location": {"LocationConstraint": "us-east-2"},
                "encryption": {"SSEAlgorithm": "AES256"}, "publicAccessBlock": {"allFour": True},
                "bucketPolicy": "ABSENT", "lifecycle": "ABSENT"}

    def list_versions(self, prefix: str, key_marker=None, version_marker=None) -> Mapping[str, Any]:
        self.calls.append("list_versions")
        self.list_calls += 1
        rows = [{"Key": key, "VersionId": version} for key, version in self._versions()]
        if self.fault == "extra-version":
            rows.append({"Key": prefix + "unexpected.bin", "VersionId": "SYNTHETIC-EXTRA"})
        if self.fault == "too-many-page-versions":
            rows.extend({"Key": f"{prefix}extra-{i:02d}", "VersionId": f"SYNTHETIC-EXTRA-{i:02d}"} for i in range(17))
        response: dict[str, Any] = {"Versions": rows, "DeleteMarkers": [], "IsTruncated": False}
        if self.fault == "delete-marker":
            response["DeleteMarkers"] = [{"Key": prefix + "deleted.bin", "VersionId": "SYNTHETIC-DELETE-MARKER"}]
        if self.fault == "truncated-missing-markers":
            response["IsTruncated"] = True
        if self.fault == "truncated-repeated-markers":
            response.update({"IsTruncated": True, "NextKeyMarker": "same-key", "NextVersionIdMarker": "same-version"})
        return response

    def _versions(self) -> list[tuple[str, str]]:
        return [(row["key"], row["versionId"]) for row in self.initial] + list(self.new_versions)

    def head(self, key: str) -> Mapping[str, Any]:
        self.calls.append("head")
        version_id = self.current[key]
        etag = self.etags[key]
        if self.fault == "missing-etag" and key == W3_KEY:
            etag = '""'
        if self.fault == "same-etag-different-version" and key == W3_KEY:
            version_id = "SYNTHETIC-INTERVENING-VERSION"
        if self.fault == "different-current-version" and key == W3_KEY:
            version_id = "SYNTHETIC-INTERVENING-VERSION"
        return {"VersionId": version_id, "ETag": etag}

    def get_version(self, key: str, version_id: str) -> bytes:
        self.calls.append("get_version")
        self.readback_calls += 1
        if self.raw_put_responses:
            self.post_put_get_calls += 1
        if version_id.startswith("SYNTHETIC-CORRECTED") and self.receipt_path is not None:
            journal = json.loads(self.receipt_path.read_bytes())
            self.durable_before_readback.append(journal)
        if self.fault == "bad-readback" and version_id.startswith("SYNTHETIC-CORRECTED"):
            return b"wrong readback bytes"
        return self.contents[(key, version_id)]

    def put_if_match(self, key: str, body: bytes, etag: str, checksum_sha256: str) -> Mapping[str, Any]:
        self.calls.append("put_if_match")
        self.put_calls.append((key, digest(body), etag, checksum_sha256))
        if self.fault in {"http-409", "http-412"} and key == W3_KEY:
            # A conditional conflict is surfaced once and never silently retried.
            raise controls.RecoveryError(f"injected conditional {self.fault}")
        if etag != self.etags[key]:
            raise controls.RecoveryError("If-Match ETag precondition differed")
        if self.fault == "aba-after-head" and key == W3_KEY:
            # Simulate an intervening version after HEAD but before PUT while
            # retaining the same opaque ETag. If-Match alone cannot stop this;
            # the bounded ledger check after the write must detect it.
            intervening = "SYNTHETIC-ABA-INTERVENING-VERSION"
            self.contents[(key, intervening)] = self.contents[(key, self.current[key])]
            self.new_versions.append((key, intervening))
            self.current[key] = intervening
        expected_checksum = base64.b64encode(hashlib.sha256(body).digest()).decode("ascii")
        if checksum_sha256 != expected_checksum:
            raise controls.RecoveryError("checksum mismatch")
        index = len(self.new_versions) + 3
        version_id = f"SYNTHETIC-CORRECTED-SEAL-{index}"
        if self.fault == "missing-version-id" and key == W3_KEY:
            result = {"ChecksumSHA256": checksum_sha256}
            self.raw_put_responses.append(result)
            return result
        if self.fault == "null-version-id" and key == W3_KEY:
            result = {"VersionId": None, "ChecksumSHA256": checksum_sha256}
            self.raw_put_responses.append(result)
            return result
        if self.fault == "nonstring-version-id" and key == W3_KEY:
            result = {"VersionId": 17, "ChecksumSHA256": checksum_sha256}
            self.raw_put_responses.append(result)
            return result
        if self.fault == "reused-version-id" and key == W3_KEY:
            version_id = self.current[key]
            result = {"VersionId": version_id, "ChecksumSHA256": checksum_sha256}
            self.raw_put_responses.append(result)
            return result
        self.contents[(key, version_id)] = body
        self.current[key] = version_id
        self.etags[key] = f'"new-opaque-etag-{index}"'
        self.new_versions.append((key, version_id))
        result = {"VersionId": version_id, "ChecksumSHA256": checksum_sha256}
        self.raw_put_responses.append(result)
        return result


class OfflineRecoveryControlTests(unittest.TestCase):
    def setUp(self) -> None:
        self.binding = load_binding()

    def _candidate_paths(self, root: Path) -> dict[str, Path]:
        # Recovery creates each candidate with no-replace byte writes from the
        # preserved incident templates; these paths must start absent.
        return {W3_KEY: root / "w3.json", W4_KEY: root / "w4.json", W5_KEY: root / "w5.json"}

    def _run(self, client: OfflineS3, *, crlf_w3: bool = False):
        temp = tempfile.TemporaryDirectory(prefix="seal-recovery-offline-test-")
        self.addCleanup(temp.cleanup)
        root = Path(temp.name)
        candidates = self._candidate_paths(root)
        receipt_path = root / "recovery-receipt.json"
        client.receipt_path = receipt_path
        wave_receipts = {key: root / f"{index}-receipt.json" for index, key in enumerate(SEAL_KEYS, 3)}
        result = controls.recover(client, self.binding, candidates, receipt_path, guard,
                                  BINDING_PATH, wave_receipts, exclusive_operator_window_confirmed=TEST_ONLY_OPERATOR_WINDOW)
        return result, candidates, receipt_path

    def test_successful_offline_recovery_preserves_45_static_versions(self):
        fake = OfflineS3(self.binding)
        result, candidates, receipt_path = self._run(fake)
        self.assertEqual(result["status"], "THREE_CORRECTED_VERSIONS_FULL_BYTE_READBACK_PASS")
        self.assertEqual([item["key"] for item in result["objects"]], list(SEAL_KEYS))
        self.assertEqual(len(fake.put_calls), 3)
        self.assertEqual([call[0] for call in fake.put_calls], list(SEAL_KEYS))
        self.assertEqual(fake.calls[:2], ["verify_identity", "verify_bucket_controls"])
        self.assertTrue(all(call[2] and call[2] != '""' for call in fake.put_calls))
        self.assertTrue(all(call[3] == base64.b64encode(bytes.fromhex(call[1])).decode("ascii") for call in fake.put_calls))
        initial = {(row["key"], row["versionId"]) for row in self.binding["initialLedger"]["objects"]}
        static_initial = {(row["key"], row["versionId"]) for row in self.binding["initialLedger"]["objects"] if row["wave"] in {"W1", "W2"}}
        after = set(fake._versions())
        self.assertEqual(len(static_initial), 45)
        self.assertTrue(static_initial.issubset(after))
        self.assertTrue(initial.issubset(after))
        self.assertEqual(len(after), 51)
        self.assertEqual(len(fake.new_versions), 3)
        self.assertEqual(len(fake.durable_before_readback), 3)
        for journal, response in zip(fake.durable_before_readback, fake.raw_put_responses):
            self.assertEqual(journal["attempts"][-1]["putResponse"], response)
        self.assertTrue(all(row["readbackStatus"] == "PASS" for row in result["objects"]))
        durable = json.loads(receipt_path.read_bytes())
        self.assertEqual(durable["status"], result["status"])
        self.assertTrue(candidates[W5_KEY].exists())
        for key, receipt_path in zip(SEAL_KEYS, sorted(receipt_path.parent.glob("*-receipt.json"))):
            payload = candidates[key].read_bytes()
            self.assertNotIn(b"\r", payload)
            row = json.loads(receipt_path.read_bytes())["objects"][0]
            self.assertEqual(row["key"], key)
            self.assertEqual(set(row), {"key", "sha256", "bytes", "versionId", "readbackSha256", "readbackBytes", "readbackStatus"})

    def test_missing_or_changed_current_head_stops_before_conditional_put(self):
        for fault in ("missing-etag", "different-current-version", "same-etag-different-version"):
            with self.subTest(fault=fault):
                fake = OfflineS3(self.binding, fault=fault)
                temp = tempfile.TemporaryDirectory(prefix="seal-recovery-head-")
                self.addCleanup(temp.cleanup)
                root = Path(temp.name)
                candidates = self._candidate_paths(root)
                wave_receipts = {key: root / f"{index}-receipt.json" for index, key in enumerate(SEAL_KEYS, 3)}
                with self.assertRaises(controls.RecoveryError):
                    controls.recover(fake, self.binding, candidates, root / "receipt.json", guard, BINDING_PATH, wave_receipts, exclusive_operator_window_confirmed=TEST_ONLY_OPERATOR_WINDOW)
                self.assertEqual(fake.put_calls, [])

    def test_bucket_security_controls_are_checked_before_any_put(self):
        for fault in ("versioning-disabled", "wrong-region", "bad-encryption", "public-block-off", "bucket-policy", "lifecycle"):
            with self.subTest(control=fault):
                fake = OfflineS3(self.binding, fault=fault)
                temp = tempfile.TemporaryDirectory(prefix="seal-recovery-bucket-controls-")
                self.addCleanup(temp.cleanup)
                root = Path(temp.name)
                candidates = self._candidate_paths(root)
                wave_receipts = {key: root / f"{index}-receipt.json" for index, key in enumerate(SEAL_KEYS, 3)}
                with self.assertRaises(controls.RecoveryError):
                    controls.recover(fake, self.binding, candidates, root / "receipt.json", guard,
                                     BINDING_PATH, wave_receipts, exclusive_operator_window_confirmed=TEST_ONLY_OPERATOR_WINDOW)
                self.assertEqual(fake.calls[:2], ["verify_identity", "verify_bucket_controls"])
                self.assertEqual(fake.put_calls, [])

    def test_wrong_cloud_account_or_role_stops_before_bucket_controls(self):
        for fault in ("wrong-account", "wrong-role"):
            with self.subTest(identity=fault):
                fake = OfflineS3(self.binding, fault=fault)
                temp = tempfile.TemporaryDirectory(prefix="seal-recovery-identity-")
                self.addCleanup(temp.cleanup)
                root = Path(temp.name)
                candidates = self._candidate_paths(root)
                wave_receipts = {key: root / f"{index}-receipt.json" for index, key in enumerate(SEAL_KEYS, 3)}
                with self.assertRaises(controls.RecoveryError):
                    controls.recover(fake, self.binding, candidates, root / "receipt.json", guard,
                                     BINDING_PATH, wave_receipts, exclusive_operator_window_confirmed=TEST_ONLY_OPERATOR_WINDOW)
                self.assertEqual(fake.calls, ["verify_identity"])
                self.assertEqual(fake.put_calls, [])

    def test_conditional_409_412_and_missing_version_are_single_attempt_failures(self):
        for fault in ("http-409", "http-412", "missing-version-id", "null-version-id",
                      "nonstring-version-id", "reused-version-id"):
            with self.subTest(fault=fault):
                fake = OfflineS3(self.binding, fault=fault)
                temp = tempfile.TemporaryDirectory(prefix="seal-recovery-put-failure-")
                self.addCleanup(temp.cleanup)
                root = Path(temp.name)
                candidates = self._candidate_paths(root)
                receipt_path = root / "receipt.json"
                fake.receipt_path = receipt_path
                wave_receipts = {key: root / f"{index}-receipt.json" for index, key in enumerate(SEAL_KEYS, 3)}
                original_validate = controls._version_from_put
                snapshots = []
                def observe_before_validation(result, key, old_version):
                    journal_now = json.loads(receipt_path.read_bytes())
                    snapshots.append(journal_now["attempts"][-1].copy())
                    return original_validate(result, key, old_version)
                with patch.object(controls, "_version_from_put", side_effect=observe_before_validation):
                    with self.assertRaises(controls.RecoveryError):
                        controls.recover(fake, self.binding, candidates, receipt_path, guard, BINDING_PATH, wave_receipts, exclusive_operator_window_confirmed=TEST_ONLY_OPERATOR_WINDOW)
                self.assertEqual(len(fake.put_calls), 1)
                self.assertEqual(fake.put_calls[0][0], W3_KEY)
                self.assertEqual(fake.post_put_get_calls, 0)
                journal = json.loads(receipt_path.read_bytes())
                self.assertNotEqual(journal.get("status"), "THREE_CORRECTED_VERSIONS_FULL_BYTE_READBACK_PASS")
                if fault not in {"http-409", "http-412"}:
                    self.assertEqual(len(snapshots), 1)
                    self.assertEqual(snapshots[0]["state"], "PUT_RESPONSE_RECEIVED_NOT_YET_VALIDATED")
                    self.assertEqual(snapshots[0]["putResponse"], fake.raw_put_responses[-1])
                    self.assertEqual(journal["attempts"][-1]["putResponse"], fake.raw_put_responses[-1])
                    self.assertEqual(journal["status"], "STOPPED_AFTER_UNEXPECTED_PUT_RESPONSE")

    def test_failed_exact_readback_retains_durable_version_receipt_and_stops(self):
        fake = OfflineS3(self.binding, fault="bad-readback")
        temp = tempfile.TemporaryDirectory(prefix="seal-recovery-readback-failure-")
        self.addCleanup(temp.cleanup)
        root = Path(temp.name)
        candidates = self._candidate_paths(root)
        receipt_path = root / "receipt.json"
        wave_receipts = {key: root / f"{index}-receipt.json" for index, key in enumerate(SEAL_KEYS, 3)}
        with self.assertRaises(controls.RecoveryError):
            controls.recover(fake, self.binding, candidates, receipt_path, guard, BINDING_PATH, wave_receipts, exclusive_operator_window_confirmed=TEST_ONLY_OPERATOR_WINDOW)
        self.assertEqual(len(fake.put_calls), 1)
        journal = json.loads(receipt_path.read_bytes())
        self.assertEqual(len(journal["objects"]), 1)
        self.assertEqual(journal["objects"][0]["key"], W3_KEY)
        self.assertTrue(journal["objects"][0]["versionId"].startswith("SYNTHETIC-CORRECTED"))
        self.assertEqual(journal["objects"][0]["readbackStatus"], "PENDING")
        self.assertEqual(len(fake.new_versions), 1)

    def test_incomplete_or_unexpected_version_ledger_and_delete_markers_stop_without_put(self):
        for fault in ("extra-version", "too-many-page-versions", "delete-marker", "truncated-missing-markers", "truncated-repeated-markers"):
            with self.subTest(fault=fault):
                fake = OfflineS3(self.binding, fault=fault)
                temp = tempfile.TemporaryDirectory(prefix="seal-recovery-ledger-")
                self.addCleanup(temp.cleanup)
                root = Path(temp.name)
                candidates = self._candidate_paths(root)
                wave_receipts = {key: root / f"{index}-receipt.json" for index, key in enumerate(SEAL_KEYS, 3)}
                with self.assertRaises(controls.RecoveryError):
                    controls.recover(fake, self.binding, candidates, root / "receipt.json", guard, BINDING_PATH, wave_receipts, exclusive_operator_window_confirmed=TEST_ONLY_OPERATOR_WINDOW)
                self.assertEqual(fake.put_calls, [])

    def test_same_etag_intervening_version_is_detected_by_post_put_version_ledger(self):
        fake = OfflineS3(self.binding, fault="aba-after-head")
        temp = tempfile.TemporaryDirectory(prefix="seal-recovery-aba-")
        self.addCleanup(temp.cleanup)
        root = Path(temp.name)
        candidates = self._candidate_paths(root)
        receipt_path = root / "receipt.json"
        wave_receipts = {key: root / f"{index}-receipt.json" for index, key in enumerate(SEAL_KEYS, 3)}
        with self.assertRaises(controls.RecoveryError):
            controls.recover(fake, self.binding, candidates, receipt_path, guard, BINDING_PATH, wave_receipts, exclusive_operator_window_confirmed=TEST_ONLY_OPERATOR_WINDOW)
        self.assertEqual(len(fake.put_calls), 1)
        journal = json.loads(receipt_path.read_bytes())
        # The returned version was durably recorded before the ledger detected
        # the concurrent VersionId; no retry or cleanup follows.
        self.assertEqual(len(journal["objects"]), 1)
        self.assertEqual(journal["objects"][0]["key"], W3_KEY)
        self.assertEqual(fake.new_versions[0][1], "SYNTHETIC-ABA-INTERVENING-VERSION")

    def test_exact_three_keys_and_fresh_w5_output_path_are_required(self):
        cases = [
            ({W3_KEY: Path("w3"), W4_KEY: Path("w4")}, "missing-seal"),
            ({W3_KEY: Path("w3"), W4_KEY: Path("w4"), W5_KEY: Path("w5"), "runs/x": Path("x")}, "extra-key"),
        ]
        for candidates, label in cases:
            with self.subTest(case=label):
                fake = OfflineS3(self.binding)
                with self.assertRaises(controls.RecoveryError):
                    controls.recover(fake, self.binding, candidates, Path("unused-receipt"), guard, BINDING_PATH, {key: Path(f"unused-{index}") for index, key in enumerate(SEAL_KEYS)}, exclusive_operator_window_confirmed=TEST_ONLY_OPERATOR_WINDOW)
                self.assertEqual(fake.put_calls, [])

        fake = OfflineS3(self.binding)
        temp = tempfile.TemporaryDirectory(prefix="seal-recovery-existing-w5-")
        self.addCleanup(temp.cleanup)
        root = Path(temp.name)
        candidates = self._candidate_paths(root)
        preserved = b"previous W5 candidate must not be replaced"
        candidates[W5_KEY].write_bytes(preserved)
        wave_receipts = {key: root / f"{index}-receipt.json" for index, key in enumerate(SEAL_KEYS, 3)}
        with self.assertRaises(controls.RecoveryError):
            controls.recover(fake, self.binding, candidates, root / "receipt.json", guard, BINDING_PATH, wave_receipts, exclusive_operator_window_confirmed=TEST_ONLY_OPERATOR_WINDOW)
        self.assertEqual(candidates[W5_KEY].read_bytes(), preserved)
        self.assertEqual(fake.put_calls, [])


if __name__ == "__main__":
    unittest.main(verbosity=2)

