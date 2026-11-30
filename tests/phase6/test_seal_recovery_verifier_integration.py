from __future__ import annotations

import hashlib
import importlib.util
import json
import os
import sys
import tempfile
import unittest
from pathlib import Path
from typing import Any


CANDIDATE = Path(__file__).resolve().parents[2]
BINDING_PATH = CANDIDATE / "docs" / "agent-runs" / "phase-06" / "seal-recovery-20261113" / "recovery-binding.json"
INCIDENT_ROOT = Path(r"C:\s6p3")
CLEAN_BASE = Path(os.environ.get(
    "SCHOLARCHAIN_CLEAN_BASE",
    r"C:\Users\shaza\AppData\Local\Temp\s6p2-clean-20261113",
))
W3_KEY = "runs/p6s25-ohio-1112/runtime/phase6-stage-manifest.json"
W4_KEY = "runs/p6s25-ohio-1112/runtime/runtime-closure-manifest.json"
W5_KEY = "runs/p6s25-ohio-1112/runtime/phase6-deployment-manifest.json"
SEAL_KEYS = (W3_KEY, W4_KEY, W5_KEY)
SYNTHETIC_IDS = {
    W3_KEY: "SYNTHETIC-VERIFIER-TEST-CORRECTED-W3",
    W4_KEY: "SYNTHETIC-VERIFIER-TEST-CORRECTED-W4",
    W5_KEY: "SYNTHETIC-VERIFIER-TEST-CORRECTED-W5",
}


class VersionAwareLocalGetter:
    supports_version_ids = True

    def __init__(self, version_to_path: dict[tuple[str, str], Path], verifier_error_type: type[Exception]) -> None:
        self.version_to_path = version_to_path
        self.verifier_error_type = verifier_error_type
        self.requests: list[tuple[str, str]] = []

    def __call__(self, uri: str, version_id: str):
        identity = (uri, version_id)
        self.requests.append(identity)
        path = self.version_to_path.get(identity)
        if path is None:
            raise self.verifier_error_type(f"no local fixture for exact URI/VersionId: {uri} / {version_id}")
        return path.open("rb")


def sha256(raw: bytes) -> str:
    return hashlib.sha256(raw).hexdigest()


def receipt(binding: dict[str, Any], key: str, version_id: str, payload: bytes) -> dict[str, Any]:
    identity = binding["identity"]
    digest = sha256(payload)
    return {
        "status": "COMPLETE_FULL_BYTE_READBACK",
        "account": identity["account"],
        "profile": identity["profile"],
        "region": identity["region"],
        "bucket": identity["bucket"],
        "runId": identity["runId"],
        "objects": [{
            "key": key,
            "sha256": digest,
            "bytes": len(payload),
            "versionId": version_id,
            "readbackSha256": digest,
            "readbackBytes": len(payload),
            "readbackStatus": "PASS",
        }],
    }


class CorrectedClosureVerifierIntegrationTests(unittest.TestCase):
    """Exercise the unchanged 48-object verifier over synthetic corrected seal IDs."""

    def test_assembled_48_object_closure_passes_unchanged_committed_verifier_offline(self):
        binding = json.loads(BINDING_PATH.read_bytes().decode("utf-8", errors="strict"))
        repository = CLEAN_BASE
        verifier_path = repository / "scripts/phase6/emr/ohio-candidate-20261112/verify_publication.py"
        assembler_path = repository / "scripts/phase6/emr/ohio-candidate-20261112/assemble_publication_receipt.py"
        self.assertTrue(verifier_path.is_file(), f"missing clean-base verifier: {verifier_path}")
        self.assertTrue(assembler_path.is_file(), f"missing clean-base assembler: {assembler_path}")
        self.assertEqual(sha256(verifier_path.read_bytes()), "922066be292bfa6be1e69960623490d8b9b20c1e8fc4c8f3b2c45874f2d15f56")
        self.assertEqual(sha256(assembler_path.read_bytes()), "951052279676d52968321675d5fb087ed567d9d1613356435b9ba38cdd7c7d13")

        spec = importlib.util.spec_from_file_location("unchanged_phase6_verify_publication", verifier_path)
        self.assertIsNotNone(spec)
        self.assertIsNotNone(spec.loader)
        verifier = importlib.util.module_from_spec(spec)
        sys.modules[spec.name] = verifier
        spec.loader.exec_module(verifier)
        controls_path = CANDIDATE / "scripts" / "phase6" / "emr" / "ohio-candidate-20261112"
        sys.path.insert(0, str(controls_path))
        controls = importlib.import_module("seal_recovery_controls")
        guard = importlib.import_module("seal_recovery_guard")

        helper_pins_path = CANDIDATE / "docs" / "agent-runs" / "phase-06" / "seal-recovery-20261113" / "post-stage-helper-pins.json"
        helper_pins_raw = helper_pins_path.read_bytes()
        self.assertEqual(sha256(helper_pins_raw), controls.POST_STAGE_HELPER_PINS_SHA256)
        helper_pins = json.loads(helper_pins_raw.decode("utf-8", errors="strict"))
        self.assertEqual(helper_pins["baseCommit"], binding["source"]["commit"])
        self.assertEqual(len(helper_pins["helpers"]), 3)
        for helper in helper_pins["helpers"]:
            path = repository.joinpath(*helper["path"].split("/"))
            raw = path.read_bytes()
            self.assertEqual(len(raw), helper["bytes"])
            self.assertEqual(sha256(raw), helper["sha256"])

        # Short root on the same volume keeps all approved localPath bindings below
        # Windows MAX_PATH. Only hardlinks to the 45 existing, hash-bound static
        # files from the explicitly reviewed incident artifact root are created;
        # no source bytes are rewritten or regenerated.
        with tempfile.TemporaryDirectory(prefix="s6v-", dir="C:\\") as temporary:
            work_root = Path(temporary)
            index_binding = binding["inputFiles"]["objectIndex"]
            object_index = json.loads(Path(index_binding["path"]).read_bytes())
            self.assertEqual(len(object_index["objects"]), 45)
            linked = 0
            for item in object_index["objects"]:
                relative = Path(*item["localPath"].split("/"))
                destination = work_root / relative
                destination.parent.mkdir(parents=True, exist_ok=True)
                source = INCIDENT_ROOT / relative
                self.assertTrue(source.is_file(), f"approved static source missing: {source}")
                destination.hardlink_to(source)
                linked += 1
            self.assertEqual(linked, 45)

            w3 = guard.reconstruct_expected(W3_KEY, BINDING_PATH)
            w4 = guard.reconstruct_expected(W4_KEY, BINDING_PATH)
            w3_bytes = guard.canonical_json_bytes(w3, sort_keys=False)
            w4_bytes = guard.canonical_json_bytes(w4, sort_keys=True)
            w3_receipt = receipt(binding, W3_KEY, SYNTHETIC_IDS[W3_KEY], w3_bytes)
            w4_receipt = receipt(binding, W4_KEY, SYNTHETIC_IDS[W4_KEY], w4_bytes)
            w5 = guard.reconstruct_expected(
                W5_KEY, BINDING_PATH,
                corrected_w3_receipt=w3_receipt,
                corrected_w4_receipt=w4_receipt,
            )
            w5_bytes = guard.canonical_json_bytes(w5, sort_keys=True)
            corrected = {W3_KEY: w3_bytes, W4_KEY: w4_bytes, W5_KEY: w5_bytes}
            dynamic_local_paths = {
                W3_KEY: "experiments/phase6/ohio-candidate-20261112/phase6-stage-manifest.json",
                W4_KEY: "experiments/phase6/ohio-candidate-20261112/runtime-closure-manifest.json",
                W5_KEY: "experiments/phase6/ohio-candidate-20261112/phase6-deployment-manifest.json",
            }
            wave_receipts: dict[str, Path] = {}
            for key in SEAL_KEYS:
                target = work_root / Path(*dynamic_local_paths[key].split("/"))
                target.parent.mkdir(parents=True, exist_ok=True)
                target.write_bytes(corrected[key])
                wave_path = work_root / "evidence" / f"w{SEAL_KEYS.index(key) + 3}-receipt.json"
                wave_path.parent.mkdir(parents=True, exist_ok=True)
                wave_path.write_bytes(json.dumps(receipt(binding, key, SYNTHETIC_IDS[key], corrected[key]), sort_keys=True, indent=2).encode("utf-8") + b"\n")
                wave_receipts[key] = wave_path

            publication_path = work_root / "phase6-publication.json"
            assembled_receipt_path = work_root / "complete-publication-receipt.json"
            closure = controls.assemble_final_closure(
                repository, work_root, binding, wave_receipts,
                publication_path, assembled_receipt_path, helper_pins,
            )
            self.assertEqual(closure["status"], "COMPLETE_FULL_BYTE_READBACK")
            self.assertEqual(closure["objectCount"], 48)
            self.assertEqual(json.loads(assembled_receipt_path.read_bytes())["objectCount"], 48)

            publication = json.loads(publication_path.read_bytes())
            objects = publication["objects"]
            self.assertEqual(len(objects), 48)
            self.assertEqual(sum(item["wave"] in {"W1", "W2"} for item in binding["initialLedger"]["objects"]), 45)
            by_role = {item["role"]: item for item in objects}
            expected = {
                "account": publication["account"],
                "expected_bucket_owner": publication["account"],
                "profile": publication["profile"],
                "region": publication["region"],
                "bucket": publication["bucket"],
                "runId": publication["runId"],
                "runtime_manifest_uri": by_role["sealed-deployment-manifest"]["uri"],
                "runtime_bootstrap_uri": by_role["bootstrap"]["uri"],
                "bundle_uri": by_role["application-bundle"]["uri"],
                "config_uri": by_role["config"]["uri"],
                "runtime_manifest_sha256": by_role["sealed-deployment-manifest"]["sha256"],
                "bundle_sha256": by_role["application-bundle"]["sha256"],
            }
            version_map = {
                (item["uri"], item["versionId"]): work_root / Path(*item["localPath"].split("/"))
                for item in objects
            }
            getter = VersionAwareLocalGetter(version_map, verifier.VerificationError)
            result = verifier.verify_publication(
                publication_path, closure["publicationSha256"], expected, getter,
            )
            self.assertEqual(result["status"], "PASS")
            self.assertEqual(result["objects"], 48)
            self.assertEqual(len(getter.requests), 48)
            self.assertEqual(set(getter.requests), set(version_map))
            for key in SEAL_KEYS:
                self.assertEqual(
                    next(item for item in objects if item["key"] == key)["versionId"],
                    SYNTHETIC_IDS[key],
                )

            # Repoint the W3 package reference at the preserved superseded ID. The
            # unchanged verifier must reject that W5 while the corrected W3 object
            # and its returned synthetic VersionId remain in the publication.
            old_w3_id = next(item["versionId"] for item in binding["supersededTargets"] if item["key"] == W3_KEY)
            stale_manifest = dict(w5)
            stale_manifest["phase6OperationalPackage"] = dict(w5["phase6OperationalPackage"])
            stale_manifest["phase6OperationalPackage"]["stageManifest"] = dict(w5["phase6OperationalPackage"]["stageManifest"])
            stale_manifest["phase6OperationalPackage"]["stageManifest"]["versionId"] = old_w3_id
            stale_bytes = guard.canonical_json_bytes(stale_manifest, sort_keys=True)
            stale_path = work_root / "experiments/phase6/ohio-candidate-20261112/stale-w5.json"
            stale_path.write_bytes(stale_bytes)
            stale_publication = json.loads(publication_path.read_bytes())
            stale_w5 = next(item for item in stale_publication["objects"] if item["role"] == "sealed-deployment-manifest")
            stale_w5.update({"localPath": "experiments/phase6/ohio-candidate-20261112/stale-w5.json",
                             "sha256": sha256(stale_bytes), "bytes": len(stale_bytes)})
            stale_publication_path = work_root / "phase6-publication-stale-w3.json"
            stale_publication_path.write_bytes(json.dumps(stale_publication, sort_keys=True, indent=2).encode("utf-8") + b"\n")
            stale_expected = dict(expected)
            stale_expected["runtime_manifest_sha256"] = stale_w5["sha256"]
            stale_map = dict(version_map)
            stale_map[(stale_w5["uri"], stale_w5["versionId"])] = stale_path
            stale_getter = VersionAwareLocalGetter(stale_map, verifier.VerificationError)
            with self.assertRaises(verifier.VerificationError):
                verifier.verify_publication(
                    stale_publication_path, sha256(stale_publication_path.read_bytes()), stale_expected, stale_getter,
                )

            # W4 VersionId is captured by the complete publication closure. A stale
            # W4 ID has no matching local fixture and must fail at the version-pinned
            # getter instead of being mistaken for the corrected object.
            old_w4_id = next(item["versionId"] for item in binding["supersededTargets"] if item["key"] == W4_KEY)
            stale_w4_publication = json.loads(publication_path.read_bytes())
            stale_w4_record = next(item for item in stale_w4_publication["objects"] if item["key"] == W4_KEY)
            stale_w4_record["versionId"] = old_w4_id
            stale_w4_path = work_root / "phase6-publication-stale-w4.json"
            stale_w4_path.write_bytes(json.dumps(stale_w4_publication, sort_keys=True, indent=2).encode("utf-8") + b"\n")
            with self.assertRaises(verifier.VerificationError):
                verifier.verify_publication(
                    stale_w4_path, sha256(stale_w4_path.read_bytes()), expected,
                    VersionAwareLocalGetter(version_map, verifier.VerificationError),
                )


if __name__ == "__main__":
    unittest.main(verbosity=2)
