from __future__ import annotations

import copy
import hashlib
import importlib
import json
import sys
import unittest
from pathlib import Path
from typing import Any


CANDIDATE = Path(__file__).resolve().parents[2]
GUARD_DIR = CANDIDATE / "scripts" / "phase6" / "emr" / "ohio-candidate-20261112"
BINDING_PATH = CANDIDATE / "docs" / "agent-runs" / "phase-06" / "seal-recovery-20261113" / "recovery-binding.json"
W3_KEY = "runs/p6s25-ohio-1112/runtime/phase6-stage-manifest.json"
W4_KEY = "runs/p6s25-ohio-1112/runtime/runtime-closure-manifest.json"
W5_KEY = "runs/p6s25-ohio-1112/runtime/phase6-deployment-manifest.json"
SYNTHETIC_W3_ID = "SYNTHETIC-TEST-CORRECTED-W3-ID"
SYNTHETIC_W4_ID = "SYNTHETIC-TEST-CORRECTED-W4-ID"

sys.path.insert(0, str(GUARD_DIR))
guard = importlib.import_module("seal_recovery_guard")


def oracle_json(value: object, *, sort_keys: bool) -> bytes:
    """Test-side serialization oracle; intentionally independent of guard helpers."""
    text = json.dumps(
        value,
        ensure_ascii=True,
        allow_nan=False,
        sort_keys=sort_keys,
        indent=2,
        separators=(",", ": "),
    ) + "\n"
    return text.encode("utf-8", errors="strict")


def digest(raw: bytes) -> str:
    return hashlib.sha256(raw).hexdigest()


def receipt(binding: dict[str, Any], key: str, version_id: str, payload: bytes) -> dict[str, Any]:
    identity = binding["identity"]
    checksum = digest(payload)
    return {
        "status": "COMPLETE_FULL_BYTE_READBACK",
        "account": identity["account"],
        "profile": identity["profile"],
        "region": identity["region"],
        "bucket": identity["bucket"],
        "runId": identity["runId"],
        "objects": [
            {
                "key": key,
                "sha256": checksum,
                "bytes": len(payload),
                "versionId": version_id,
                "readbackSha256": checksum,
                "readbackBytes": len(payload),
                "readbackStatus": "PASS",
            }
        ],
    }


class RecoveryOracleTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.binding = json.loads(BINDING_PATH.read_bytes().decode("utf-8", errors="strict"))
        cls.preview_w3 = cls.binding["canonicalPreviews"]["w3"]
        cls.preview_w4 = cls.binding["canonicalPreviews"]["w4"]

    def expected(self, key: str, *, w3_receipt=None, w4_receipt=None):
        return guard.reconstruct_expected(
            key,
            BINDING_PATH,
            corrected_w3_receipt=w3_receipt,
            corrected_w4_receipt=w4_receipt,
        )

    def test_independent_w3_w4_oracle_matches_pinned_canonical_bytes(self):
        # These are separately pinned by the orchestrator's reviewed byte audit.
        for key, preview, sort_keys in (
            (W3_KEY, self.preview_w3, False),
            (W4_KEY, self.preview_w4, True),
        ):
            with self.subTest(key=key):
                expected = self.expected(key)
                raw = oracle_json(expected, sort_keys=sort_keys)
                self.assertEqual(len(raw), preview["bytes"])
                self.assertEqual(digest(raw), preview["sha256"])
                self.assertNotIn(b"\r", raw)
                self.assertFalse(raw.startswith(b"\xef\xbb\xbf"))
                result = guard.validate_recovery_payload(key, raw, BINDING_PATH)
                self.assertEqual(result["sha256"], preview["sha256"])
                self.assertEqual(result["bytes"], preview["bytes"])

    def test_crlf_translation_bom_and_noncanonical_bytes_are_rejected_for_each_seal(self):
        # Models Windows text-mode newline translation without changing host settings.
        expected_w3 = self.expected(W3_KEY)
        expected_w4 = self.expected(W4_KEY)
        # W5 is bound to corrected W3/W4 actual receipt IDs; use explicit synthetic fixtures.
        w3_bytes = oracle_json(expected_w3, sort_keys=False)
        w4_bytes = oracle_json(expected_w4, sort_keys=True)
        w3_receipt = receipt(self.binding, W3_KEY, SYNTHETIC_W3_ID, w3_bytes)
        w4_receipt = receipt(self.binding, W4_KEY, SYNTHETIC_W4_ID, w4_bytes)
        expected_w5 = self.expected(W5_KEY, w3_receipt=w3_receipt, w4_receipt=w4_receipt)
        for key, expected, sort_keys, wr3, wr4 in (
            (W3_KEY, expected_w3, False, None, None),
            (W4_KEY, expected_w4, True, None, None),
            (W5_KEY, expected_w5, True, w3_receipt, w4_receipt),
        ):
            canonical = oracle_json(expected, sort_keys=sort_keys)
            variants = {
                "windows-crlf": canonical.replace(b"\n", b"\r\n"),
                "utf8-bom": b"\xef\xbb\xbf" + canonical,
                "missing-final-lf": canonical[:-1],
                "extra-final-lf": canonical + b"\n",
            }
            for label, candidate in variants.items():
                with self.subTest(key=key, variant=label), self.assertRaises(guard.SealGuardError):
                    guard.validate_recovery_payload(
                        key,
                        candidate,
                        BINDING_PATH,
                        corrected_w3_receipt=wr3,
                        corrected_w4_receipt=wr4,
                    )

    def test_semantic_type_hash_and_field_mutations_are_rejected(self):
        for key, sort_keys in ((W3_KEY, False), (W4_KEY, True)):
            expected = copy.deepcopy(self.expected(key))
            mutations = []
            if key == W3_KEY:
                bad_type = copy.deepcopy(expected)
                bad_type["schemaVersion"] = True  # bool must not pass for integer 1.
                mutations.append(("bool-for-int", bad_type))
                bad_role = copy.deepcopy(expected)
                bad_role["objects"][0]["role"] = "unapproved-role"
                mutations.append(("role-tamper", bad_role))
                extra = copy.deepcopy(expected)
                extra["unapproved"] = "field"
                mutations.append(("extra-field", extra))
            else:
                missing = copy.deepcopy(expected)
                missing["artifacts"].pop()
                mutations.append(("missing-artifact", missing))
                artifact_hash = copy.deepcopy(expected)
                artifact_hash["artifacts"][0]["sha256"] = "0" * 64
                mutations.append(("stale-artifact-hash", artifact_hash))
                wrong_order = copy.deepcopy(expected)
                wrong_order["artifacts"][0], wrong_order["artifacts"][1] = (
                    wrong_order["artifacts"][1], wrong_order["artifacts"][0]
                )
                mutations.append(("artifact-order", wrong_order))
            for label, mutant in mutations:
                candidate = oracle_json(mutant, sort_keys=sort_keys)
                with self.subTest(key=key, mutation=label), self.assertRaises(guard.SealGuardError):
                    guard.validate_recovery_payload(key, candidate, BINDING_PATH)

    def test_w5_uses_corrected_synthetic_w3_w4_receipts_and_preserves_static_versions(self):
        w3 = self.expected(W3_KEY)
        w4 = self.expected(W4_KEY)
        w3_raw = oracle_json(w3, sort_keys=False)
        w4_raw = oracle_json(w4, sort_keys=True)
        w3_receipt = receipt(self.binding, W3_KEY, SYNTHETIC_W3_ID, w3_raw)
        w4_receipt = receipt(self.binding, W4_KEY, SYNTHETIC_W4_ID, w4_raw)
        w5 = self.expected(W5_KEY, w3_receipt=w3_receipt, w4_receipt=w4_receipt)

        # Stage operational-package ref binds W3's corrected key/hash/VersionId.
        package = w5["phase6OperationalPackage"]
        runtime_prefix = self.binding["identity"]["runtimePrefix"]
        stage_ref = package["stageManifest"]
        self.assertEqual(stage_ref["uri"], runtime_prefix + "phase6-stage-manifest.json")
        self.assertEqual(stage_ref["versionId"], SYNTHETIC_W3_ID)
        self.assertEqual(stage_ref["sha256"], digest(w3_raw))
        # W4 is represented by its content hash in W5; its VersionId belongs to the
        # complete publication receipt and must not be invented as a new W5 field.
        self.assertEqual(w5["runtimeClosureManifestSha256"], digest(w4_raw))
        self.assertNotIn("runtimeClosureManifestVersionId", w5)

        # All four W4 artifact VersionIds remain tied to the original W1/W2 ledger.
        ledger = {item["key"]: item for item in self.binding["initialLedger"]["objects"]}
        self.assertEqual(len(w4["artifacts"]), 4)
        for artifact in w4["artifacts"]:
            uri_basename = artifact["uri"].rsplit("/", 1)[-1]
            key = next(key for key in ledger if key.endswith("/" + uri_basename))
            self.assertEqual(artifact["versionId"], ledger[key]["versionId"])
        static_ids = {
            item["key"]: item["versionId"]
            for item in self.binding["initialLedger"]["objects"]
            if item["wave"] in {"W1", "W2"}
        }
        self.assertEqual(len(static_ids), 45)
        self.assertEqual(
            {key: value["versionId"] for key, value in ledger.items() if key in static_ids},
            static_ids,
        )

        candidate = oracle_json(w5, sort_keys=True)
        result = guard.validate_recovery_payload(
            W5_KEY,
            candidate,
            BINDING_PATH,
            corrected_w3_receipt=w3_receipt,
            corrected_w4_receipt=w4_receipt,
        )
        self.assertEqual(result["sha256"], digest(candidate))

    def test_w5_rejects_stale_or_tampered_corrected_receipts(self):
        w3 = self.expected(W3_KEY)
        w4 = self.expected(W4_KEY)
        w3_raw = oracle_json(w3, sort_keys=False)
        w4_raw = oracle_json(w4, sort_keys=True)
        good_w3 = receipt(self.binding, W3_KEY, SYNTHETIC_W3_ID, w3_raw)
        good_w4 = receipt(self.binding, W4_KEY, SYNTHETIC_W4_ID, w4_raw)

        stale_w3 = receipt(
            self.binding,
            W3_KEY,
            self.binding["supersededTargets"][0]["versionId"],
            w3_raw,
        )
        stale_w4 = receipt(
            self.binding,
            W4_KEY,
            self.binding["supersededTargets"][1]["versionId"],
            w4_raw,
        )
        for name, bad_w3, bad_w4 in (
            ("old-w3-version", stale_w3, good_w4),
            ("old-w4-version", good_w3, stale_w4),
        ):
            with self.subTest(receipt=name), self.assertRaises(guard.SealGuardError):
                self.expected(W5_KEY, w3_receipt=bad_w3, w4_receipt=bad_w4)

        alternate_actual_id = copy.deepcopy(good_w3)
        alternate_actual_id["objects"][0]["versionId"] = "SYNTHETIC-OTHER-CORRECTED-W3-ID"
        alternate_w5 = self.expected(W5_KEY, w3_receipt=alternate_actual_id, w4_receipt=good_w4)
        self.assertEqual(
            alternate_w5["phase6OperationalPackage"]["stageManifest"]["versionId"],
            "SYNTHETIC-OTHER-CORRECTED-W3-ID",
        )

        wrong_hash = copy.deepcopy(good_w3)
        wrong_hash["objects"][0]["sha256"] = "0" * 64
        with self.assertRaises(guard.SealGuardError):
            self.expected(W5_KEY, w3_receipt=wrong_hash, w4_receipt=good_w4)

        wrong_readback = copy.deepcopy(good_w4)
        wrong_readback["objects"][0]["readbackStatus"] = "FAIL"
        with self.assertRaises(guard.SealGuardError):
            self.expected(W5_KEY, w3_receipt=good_w3, w4_receipt=wrong_readback)

    def test_receipt_tuple_and_scope_tampering_are_rejected(self):
        w3 = self.expected(W3_KEY)
        w4 = self.expected(W4_KEY)
        good_w3 = receipt(self.binding, W3_KEY, SYNTHETIC_W3_ID, oracle_json(w3, sort_keys=False))
        good_w4 = receipt(self.binding, W4_KEY, SYNTHETIC_W4_ID, oracle_json(w4, sort_keys=True))
        for mutation in ("account", "region", "bucket", "runId", "duplicate-key", "extra-row"):
            bad = copy.deepcopy(good_w3)
            if mutation == "account":
                bad["account"] = "999999999999"
            elif mutation == "region":
                bad["region"] = "us-west-2"
            elif mutation == "bucket":
                bad["bucket"] = "different-bucket"
            elif mutation == "runId":
                bad["runId"] = "different-run"
            elif mutation == "duplicate-key":
                bad["objects"].append(copy.deepcopy(bad["objects"][0]))
            else:
                bad["objects"].append({**bad["objects"][0], "key": W4_KEY})
            with self.subTest(mutation=mutation), self.assertRaises(guard.SealGuardError):
                self.expected(W5_KEY, w3_receipt=bad, w4_receipt=good_w4)

    def test_fixed_key_allowlist_and_size_cap_are_enforced(self):
        expected = self.expected(W3_KEY)
        canonical = oracle_json(expected, sort_keys=False)
        with self.assertRaises(guard.SealGuardError):
            guard.validate_recovery_payload("runs/other/key.json", canonical, BINDING_PATH)
        # A valid JSON document padded with legal whitespace exceeds the approved
        # one-MiB byte cap before semantic/canonical comparison can matter.
        oversized = canonical + b" " * (guard.MAX_SEAL_BYTES - len(canonical) + 1)
        with self.assertRaises(guard.SealGuardError):
            guard.validate_recovery_payload(W3_KEY, oversized, BINDING_PATH)


if __name__ == "__main__":
    unittest.main(verbosity=2)


