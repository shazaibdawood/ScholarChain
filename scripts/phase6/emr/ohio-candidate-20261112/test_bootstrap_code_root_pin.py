"""Offline tests of the embedded bootstrap runtime-manifest validator.

The production pins are asserted literally below. To exercise the extracted
validator without requiring private/large archive files, each validator run
makes an explicit test-only substitution of those two code-root constants to
match a deterministic synthetic payload. This does not qualify archive bytes;
that is covered by the separate immutable archive provenance receipt.
"""
from __future__ import annotations

import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
import zipfile

HERE = Path(__file__).resolve().parent
BOOTSTRAP = HERE / "bootstrap_publication_complete.sh"
CODE_ROOT_PATH = "experiments/phase6/ohio-candidate-20261112/runtime-code-root.zip"
PRODUCTION_SHA = "fd369b68ae0073e1250d0a484e0d5f8c4127b026483b243e0e9651f669b4066d"
PRODUCTION_BYTES = 25938
OLD_SHA = "ee86751422de7a153dd9479da5cedbeb19d9fec7ad562954ec20379be84b0cb8"
OLD_BYTES = 25307
SYNTHETIC_CODE_ROOT = b"synthetic test-only qualified-code-root payload v1\n"
SYNTHETIC_SHA = hashlib.sha256(SYNTHETIC_CODE_ROOT).hexdigest()


def sha(raw: bytes) -> str:
    return hashlib.sha256(raw).hexdigest()


def extract_validator(source: str) -> str:
    start = 'python3 - "$root/runtime-manifest.json" "$runtime" <<\'PY\'\n'
    end = "\nPY\n"
    left = source.index(start) + len(start)
    right = source.index(end, left)
    return source[left:right]


class BootstrapCodeRootPinTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.source = BOOTSTRAP.read_text(encoding="utf-8")
        cls.validator = extract_validator(cls.source)

    def test_production_pin_is_static_and_exact(self):
        self.assertIn(CODE_ROOT_PATH, self.source)
        self.assertIn(f'expected.lower() != "{PRODUCTION_SHA}"', self.source)
        self.assertIn(f"declared_bytes != {PRODUCTION_BYTES}", self.source)
        self.assertIn("kind=file is allowed only for the exact pinned Ohio code-root.zip bytes", self.source)

    def test_test_source_has_no_machine_specific_fallbacks(self):
        raw = Path(__file__).read_text(encoding="utf-8")
        self.assertNotRegex(raw, r"(?i)[A-Z]:[\\/]")

    def _yarn_zip(self) -> bytes:
        import io
        stream = io.BytesIO()
        with zipfile.ZipFile(stream, "w", zipfile.ZIP_DEFLATED) as archive:
            archive.writestr("placeholder.jar", b"synthetic-test-only")
        return stream.getvalue()

    def _run_validator(self, code_root: bytes, *, code_sha: str, code_size: int, artifacts_override=None):
        temp_root = Path(os.environ.get("BOOTSTRAP_TEST_TMPROOT", tempfile.gettempdir())).resolve()
        temp_root.mkdir(parents=True, exist_ok=True)
        root = Path(tempfile.mkdtemp(prefix="validator-case-", dir=temp_root))
        payloads = {
            "runtime/jdk.tgz": b"synthetic-jdk-archive",
            "runtime/custom-spark.tgz": b"synthetic-spark-archive",
            "runtime/yarn.zip": self._yarn_zip(),
            "runtime/code-root.zip": code_root,
        }
        artifacts = [
            {"path": "target/phase6-runtime/custom-spark-3.5.7-yarn-layout-sanitized-20261020T5/jdk/OpenJDK17U-jdk_x64_linux_hotspot_17.0.20.1_1.tar.gz", "uri": "s3://synthetic/runtime/jdk.tgz", "versionId": "v-jdk", "sha256": sha(payloads["runtime/jdk.tgz"]), "bytes": len(payloads["runtime/jdk.tgz"]), "kind": "archive"},
            {"path": "target/phase6-runtime/custom-spark-3.5.7-yarn-layout-sanitized-20261020T5/custom-spark-3.5.7-scala2.13-yarn.tgz", "uri": "s3://synthetic/runtime/custom-spark.tgz", "versionId": "v-spark", "sha256": sha(payloads["runtime/custom-spark.tgz"]), "bytes": len(payloads["runtime/custom-spark.tgz"]), "kind": "archive"},
            {"path": "target/phase6-runtime/custom-spark-3.5.7-yarn-layout-rootzip-20261020T/spark-yarn-jars-3.5.7-scala2.13.zip", "uri": "s3://synthetic/runtime/yarn.zip", "versionId": "v-yarn", "sha256": sha(payloads["runtime/yarn.zip"]), "bytes": len(payloads["runtime/yarn.zip"]), "kind": "yarnArchive", "format": "zip", "jarRoot": True, "jarCount": 1},
            {"path": CODE_ROOT_PATH, "uri": "s3://synthetic/runtime/code-root.zip", "versionId": "v-code", "sha256": code_sha, "bytes": code_size, "kind": "file"},
        ] if artifacts_override is None else artifacts_override
        manifest = {"sealedDeploymentManifest": True, "jdkRelease": "17.0.20.1+1", "artifacts": artifacts,
                    "jdkSha256": artifacts[0]["sha256"], "customSparkArchiveSha256": artifacts[1]["sha256"],
                    "yarnArchiveSha256": artifacts[2]["sha256"]}
        manifest_path = root / "manifest.json"
        manifest_path.write_text(json.dumps(manifest), encoding="utf-8")
        # Transparent test-only pin substitution: production constants remain
        # statically asserted in test_production_pin_is_static_and_exact.
        validator = self.validator.replace(PRODUCTION_SHA, SYNTHETIC_SHA, 1)
        validator = validator.replace(f"declared_bytes != {PRODUCTION_BYTES}", f"declared_bytes != {len(SYNTHETIC_CODE_ROOT)}", 1)
        if PRODUCTION_SHA in validator or f"declared_bytes != {PRODUCTION_BYTES}" in validator:
            raise AssertionError("test-only pin substitution was incomplete")
        validator_path = root / "validator.py"
        validator_path.write_text(validator, encoding="utf-8")
        sitecustomize = root / "sitecustomize.py"
        sitecustomize.write_text(
            "import json, os, pathlib, subprocess\n"
            "_original = subprocess.run\n"
            "_payloads = {k: bytes.fromhex(v) for k,v in json.loads(os.environ['BOOTSTRAP_TEST_PAYLOADS']).items()}\n"
            "def _fake(args, *a, **kw):\n"
            "    if args[0] == 'aws':\n"
            "        key = args[args.index('--key') + 1]\n"
            "        name = key.rsplit('/', 1)[-1]\n"
            "        role = {'jdk.tgz':'runtime/jdk.tgz','custom-spark.tgz':'runtime/custom-spark.tgz','yarn.zip':'runtime/yarn.zip','code-root.zip':'runtime/code-root.zip'}[name]\n"
            "        pathlib.Path(args[-1]).write_bytes(_payloads[role])\n"
            "        return subprocess.CompletedProcess(args, 0)\n"
            "    if args[0] == 'tar': return subprocess.CompletedProcess(args, 0)\n"
            "    return _original(args, *a, **kw)\n"
            "subprocess.run = _fake\n", encoding="utf-8")
        env = dict(os.environ)
        env["PYTHONPATH"] = str(root)
        env["BOOTSTRAP_TEST_PAYLOADS"] = json.dumps({k: v.hex() for k, v in payloads.items()})
        completed = subprocess.run([sys.executable, str(validator_path), str(manifest_path), str(root / "runtime")],
                                   capture_output=True, text=True, env=env, timeout=15, check=False)
        installed = root / "runtime" / Path(CODE_ROOT_PATH)
        return completed, installed.read_bytes() if installed.exists() else None

    def _base_artifacts_without_code_root(self):
        yarn = self._yarn_zip()
        jdk, spark = b"synthetic-jdk-archive", b"synthetic-spark-archive"
        return [
            {"path": "target/phase6-runtime/custom-spark-3.5.7-yarn-layout-sanitized-20261020T5/jdk/OpenJDK17U-jdk_x64_linux_hotspot_17.0.20.1_1.tar.gz", "uri": "s3://synthetic/runtime/jdk.tgz", "versionId": "v-jdk", "sha256": sha(jdk), "bytes": len(jdk), "kind": "archive"},
            {"path": "target/phase6-runtime/custom-spark-3.5.7-yarn-layout-sanitized-20261020T5/custom-spark-3.5.7-scala2.13-yarn.tgz", "uri": "s3://synthetic/runtime/custom-spark.tgz", "versionId": "v-spark", "sha256": sha(spark), "bytes": len(spark), "kind": "archive"},
            {"path": "target/phase6-runtime/custom-spark-3.5.7-yarn-layout-rootzip-20261020T/spark-yarn-jars-3.5.7-scala2.13.zip", "uri": "s3://synthetic/runtime/yarn.zip", "versionId": "v-yarn", "sha256": sha(yarn), "bytes": len(yarn), "kind": "yarnArchive", "format": "zip", "jarRoot": True, "jarCount": 1},
        ]

    def test_actual_qualified_pin_route_accepts_synthetic_payload_after_declared_substitution(self):
        result, installed = self._run_validator(SYNTHETIC_CODE_ROOT, code_sha=SYNTHETIC_SHA, code_size=len(SYNTHETIC_CODE_ROOT))
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(installed, SYNTHETIC_CODE_ROOT)

    def test_legacy_pin_is_refused_by_new_static_pin(self):
        legacy = b"synthetic test-only legacy code-root payload\n"
        result, _ = self._run_validator(legacy, code_sha=sha(legacy), code_size=len(legacy))
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("kind=file is allowed only for the exact pinned Ohio code-root.zip bytes", result.stderr)

    def test_wrong_hash_is_refused(self):
        result, _ = self._run_validator(SYNTHETIC_CODE_ROOT, code_sha="0" * 64, code_size=len(SYNTHETIC_CODE_ROOT))
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("runtime hash mismatch", result.stderr)

    def test_wrong_size_is_refused(self):
        result, _ = self._run_validator(SYNTHETIC_CODE_ROOT, code_sha=SYNTHETIC_SHA, code_size=len(SYNTHETIC_CODE_ROOT) - 1)
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("runtime byte-count mismatch", result.stderr)

    def test_missing_code_root_refuses(self):
        artifacts = self._base_artifacts_without_code_root()
        result, _ = self._run_validator(SYNTHETIC_CODE_ROOT, code_sha=SYNTHETIC_SHA, code_size=len(SYNTHETIC_CODE_ROOT), artifacts_override=artifacts)
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("exactly one kind=file Ohio code-root archive", result.stderr)

    def test_extra_kind_file_refuses(self):
        artifacts = self._base_artifacts_without_code_root()
        for suffix in ("", "-extra"):
            artifacts.append({"path": CODE_ROOT_PATH, "uri": f"s3://synthetic/runtime/code-root{suffix}.zip", "versionId": f"v-code{suffix}", "sha256": SYNTHETIC_SHA, "bytes": len(SYNTHETIC_CODE_ROOT), "kind": "file"})
        result, _ = self._run_validator(SYNTHETIC_CODE_ROOT, code_sha=SYNTHETIC_SHA, code_size=len(SYNTHETIC_CODE_ROOT), artifacts_override=artifacts)
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("exactly one kind=file Ohio code-root archive", result.stderr)

    def test_code_root_rejects_archive_metadata(self):
        artifacts = self._base_artifacts_without_code_root()
        artifacts.append({"path": CODE_ROOT_PATH, "uri": "s3://synthetic/runtime/code-root.zip", "versionId": "v-code", "sha256": SYNTHETIC_SHA, "bytes": len(SYNTHETIC_CODE_ROOT), "kind": "file", "extractTo": "expanded"})
        result, _ = self._run_validator(SYNTHETIC_CODE_ROOT, code_sha=SYNTHETIC_SHA, code_size=len(SYNTHETIC_CODE_ROOT), artifacts_override=artifacts)
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("must not request extraction or archive metadata", result.stderr)


if __name__ == "__main__":
    unittest.main(verbosity=2)



