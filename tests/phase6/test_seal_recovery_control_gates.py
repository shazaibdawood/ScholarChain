from __future__ import annotations

import hashlib
import importlib
import json
import sys
import tempfile
import unittest
import subprocess
from pathlib import Path
from unittest.mock import patch


CANDIDATE = Path(__file__).resolve().parents[2]
SCRIPTS = CANDIDATE / "scripts" / "phase6" / "emr" / "ohio-candidate-20261112"
sys.path.insert(0, str(SCRIPTS))
controls = importlib.import_module("seal_recovery_controls")

SCRIPT_REL = "scripts/phase6/emr/ohio-candidate-20261112/seal_recovery_controls.py"
BASE = controls.EXPECTED_BASE
COMMIT = "1" * 40


class FakeProcessResult:
    def __init__(self, args, stdout, *, text):
        self.args = args
        self.returncode = 0
        self.stdout = stdout.decode() if text and isinstance(stdout, bytes) else stdout
        self.stderr = "" if text else b""


class TransportAndSourceGateTests(unittest.TestCase):
    def test_sts_transport_has_no_s3_owner_parameter_and_20_second_bound(self):
        with tempfile.TemporaryDirectory(prefix="seal-recovery-cli-pin-") as temp:
            exe = Path(temp) / "aws.exe"
            raw = b"offline fake executable; never launched"
            exe.write_bytes(raw)
            observed = {}

            def fake_run(args, **kwargs):
                observed["args"] = list(args)
                observed["kwargs"] = kwargs
                return FakeProcessResult(args, '{"Account":"001531385091"}', text=True)

            with patch.object(controls, "AWS_SHA256", hashlib.sha256(raw).hexdigest()), patch.object(
                controls.subprocess, "run", side_effect=fake_run
            ) as run:
                client = controls.AwsCliS3(executable=exe)
                client.set_environment({"AWS_PROFILE": controls.PROFILE, "AWS_REGION": controls.REGION})
                identity = client.verify_identity()

            self.assertEqual(identity["Account"], "001531385091")
            self.assertEqual(run.call_count, 1)
            args = observed["args"]
            self.assertIn("sts", args)
            self.assertIn("get-caller-identity", args)
            self.assertNotIn("--expected-bucket-owner", args)
            self.assertEqual(observed["kwargs"]["timeout"], 20)
            self.assertTrue(observed["kwargs"]["check"])
            self.assertEqual(observed["kwargs"]["env"], {"AWS_PROFILE": controls.PROFILE, "AWS_REGION": controls.REGION})

    def test_version_listing_uses_one_bounded_raw_cli_page(self):
        client = object.__new__(controls.AwsCliS3)
        client.executable = Path("synthetic-aws.exe")
        client.environment = {"AWS_PROFILE": controls.PROFILE, "AWS_REGION": controls.REGION}
        observed = {}

        def fake_call(*args):
            observed["args"] = list(args)
            return {"Versions": [], "DeleteMarkers": [], "IsTruncated": False}

        client._call = fake_call
        client.list_versions("runs/p6s25-ohio-1112/", "key-marker", "version-marker")
        args = observed["args"]
        self.assertIn("--no-paginate", args)
        self.assertIn("--max-keys", args)
        limit = int(args[args.index("--max-keys") + 1])
        self.assertLessEqual(limit, 65)
        self.assertIn("--key-marker", args)
        self.assertIn("--version-id-marker", args)

    def _aws_control_client(self, mutation: str | None = None):
        client = object.__new__(controls.AwsCliS3)
        client.executable = Path("synthetic-aws.exe")
        client.environment = {"AWS_PROFILE": controls.PROFILE, "AWS_REGION": controls.REGION}
        calls = []
        block = {"BlockPublicAcls": True, "IgnorePublicAcls": True,
                 "BlockPublicPolicy": True, "RestrictPublicBuckets": True}
        if mutation and mutation.startswith("public-"):
            block[mutation.removeprefix("public-")] = False
        values = {
            "get-bucket-versioning": {"Status": "Enabled"},
            "get-bucket-location": {"LocationConstraint": controls.REGION},
            "get-bucket-encryption": {"ServerSideEncryptionConfiguration": {"Rules": [
                {"ApplyServerSideEncryptionByDefault": {"SSEAlgorithm": "AES256"}}
            ]}},
            "get-public-access-block": {"PublicAccessBlockConfiguration": block},
        }
        if mutation == "versioning":
            values["get-bucket-versioning"] = {"Status": "Suspended"}
        elif mutation == "location":
            values["get-bucket-location"] = {"LocationConstraint": "us-west-2"}
        elif mutation == "encryption":
            values["get-bucket-encryption"] = {"ServerSideEncryptionConfiguration": {"Rules": [
                {"ApplyServerSideEncryptionByDefault": {"SSEAlgorithm": "aws:kms"}}
            ]}}

        def fake_call(*args):
            operation = args[1]
            calls.append(operation)
            if operation == "get-bucket-policy" and mutation == "policy-present":
                return {"Policy": "{}"}
            if operation == "get-bucket-lifecycle-configuration" and mutation == "lifecycle-present":
                return {"Rules": []}
            if operation in {"get-bucket-policy", "get-bucket-lifecycle-configuration"}:
                code = "NoSuchBucketPolicy" if operation == "get-bucket-policy" else "NoSuchLifecycleConfiguration"
                error = subprocess.CalledProcessError(1, list(args))
                error.stderr = f"An error occurred ({code}) when calling operation"
                raise error
            return values[operation]

        client._call = fake_call
        return client, calls

    def test_bucket_security_readbacks_are_all_required_and_fail_closed(self):
        client, calls = self._aws_control_client()
        result = client.verify_bucket_controls()
        self.assertEqual(result["bucketPolicy"], "ABSENT")
        self.assertEqual(result["lifecycle"], "ABSENT")
        self.assertEqual(calls, [
            "get-bucket-versioning", "get-bucket-location", "get-bucket-encryption",
            "get-public-access-block", "get-bucket-policy", "get-bucket-lifecycle-configuration",
        ])

        for mutation in ("versioning", "location", "encryption", "public-BlockPublicAcls",
                         "public-IgnorePublicAcls", "public-BlockPublicPolicy", "public-RestrictPublicBuckets",
                         "policy-present", "lifecycle-present"):
            with self.subTest(mutation=mutation):
                client, _ = self._aws_control_client(mutation)
                with self.assertRaises(controls.RecoveryError):
                    client.verify_bucket_controls()

    def _approval(self, relpath: str) -> tuple[dict, bytes]:
        blob = b"reviewed committed helper bytes"
        approval = {
            "status": "APPROVED_FOR_SEAL_RECOVERY",
            "scope": "THREE_CONDITIONAL_SEAL_SUPERSESSIONS_PLUS_REVIEWED_CLOSURE_FREEZE",
            "humanApproved": True,  # synthetic in-memory gate fixture only; never an execution authorization
            "bindingSha256": controls.RECOVERY_BINDING_SHA256,
            "freezePolicySha256": "dd5314ddc99eb43277a4deb627a005c57da497d2d734d5addbb3d08354fff693",
            "allowFullVerifier": True,
            "allowInstallFreeze": True,
            "allowVerifyFreeze": True,
            "exclusiveOperatorWindowConfirmed": True,
            "commit": COMMIT,
            "parent": BASE,
            "scriptPath": relpath,
            "changedPaths": [relpath],
            "blobSha256": {relpath: hashlib.sha256(blob).hexdigest()},
        }
        return approval, blob

    def _mock_git(self, relpath: str, blob: bytes):
        def fake_run(args, **kwargs):
            command = args[3:]
            if command == ["rev-parse", "HEAD"]:
                out = COMMIT
            elif command == ["rev-parse", "HEAD^"]:
                out = BASE
            elif command == ["status", "--porcelain", "--untracked-files=all", "--ignored=matching"]:
                out = ""
            elif command == ["diff-tree", "--no-commit-id", "--name-only", "-r", COMMIT]:
                out = relpath
            elif command == ["show", f"{COMMIT}:{relpath}"]:
                return FakeProcessResult(args, blob, text=bool(kwargs.get("text")))
            else:
                raise AssertionError(f"unexpected git command: {command!r}")
            return FakeProcessResult(args, out, text=bool(kwargs.get("text")))
        return fake_run

    def test_source_commit_gate_accepts_only_exact_repository_relative_script_path(self):
        with tempfile.TemporaryDirectory(prefix="seal-recovery-source-gate-") as temp:
            suite = CommitManifestRegressionTests()
            approval, script, blobs, _ = suite._fixture(Path(temp))
            calls = suite._run_valid(approval, script, blobs)
            self.assertEqual(sum(1 for args, _ in calls if args[3] == "show"), 12)

    def test_source_commit_gate_rejects_same_basename_from_another_path(self):
        wrong = "elsewhere/seal_recovery_controls.py"
        approval, blob = self._approval(wrong)
        with tempfile.TemporaryDirectory(prefix="seal-recovery-source-alias-") as temp:
            repository = Path(temp)
            script = repository / SCRIPT_REL
            script.parent.mkdir(parents=True)
            script.write_bytes(blob)
            with patch.object(controls.subprocess, "run", side_effect=self._mock_git(wrong, blob)):
                with self.assertRaises(controls.RecoveryError):
                    controls.validate_source_commit(repository, approval, script, Path("synthetic-git.exe"), {"PYTHONDONTWRITEBYTECODE": "1"})

    def test_missing_or_out_of_scope_execution_approval_fails_before_git(self):
        approval, _ = self._approval(SCRIPT_REL)
        approval["status"] = "REVIEW_ONLY"
        with patch.object(controls.subprocess, "run") as run:
            with self.assertRaises(controls.RecoveryError):
                controls.validate_source_commit(Path("offline-repository"), approval, Path(SCRIPT_REL), Path("synthetic-git.exe"), {})
        run.assert_not_called()


class CommitManifestRegressionTests(unittest.TestCase):
    """Offline source-gate regressions using synthetic raw Git objects, never a real commit."""

    MANIFEST_REL = controls.COMMIT_MANIFEST_REL
    FIXED_PATHS = {
        "docs/agent-runs/phase-06/seal-recovery-20261113/focused-test-report.json",
        "docs/agent-runs/phase-06/seal-recovery-20261113/post-stage-helper-pins.json",
        "docs/agent-runs/phase-06/seal-recovery-20261113/recovery-binding.json",
        "docs/agent-runs/phase-06/seal-recovery-20261113/recovery-procedure.md",
        "docs/agent-runs/phase-06/seal-recovery-20261113/requirements-and-evidence.md",
        "scripts/phase6/emr/ohio-candidate-20261112/seal_recovery_controls.py",
        "scripts/phase6/emr/ohio-candidate-20261112/seal_recovery_guard.py",
        "tests/phase6/test_seal_recovery_control_gates.py",
        "tests/phase6/test_seal_recovery_controls.py",
        "tests/phase6/test_seal_recovery_guard.py",
        "tests/phase6/test_seal_recovery_verifier_integration.py",
    }

    def _fixture(self, root: Path):
        payloads = {rel: (b"synthetic reviewed bytes\0" + rel.encode()) for rel in self.FIXED_PATHS}
        rows = []
        for rel, raw in sorted(payloads.items()):
            rows.append({
                "baseBlob": None, "bytes": len(raw), "change": "add",
                "gitBlobSha1": hashlib.sha1(b"blob " + str(len(raw)).encode() + b"\0" + raw).hexdigest(),
                "gitMode": "100644", "owner": "synthetic-test", "path": rel,
                "sha256": hashlib.sha256(raw).hexdigest(),
            })
        manifest = {
            "baseCommit": BASE, "changedPathsIncludingManifest": 12,
            "files": rows, "manifestPath": self.MANIFEST_REL, "payloadFiles": 11,
            "schemaVersion": 1, "status": "PROPOSED_ONLY_NO_STAGING_OR_COMMIT",
        }
        manifest_raw = (json.dumps(manifest, sort_keys=True, indent=2) + "\n").encode()
        manifest_sha = hashlib.sha256(manifest_raw).hexdigest()
        all_blobs = {**payloads, self.MANIFEST_REL: manifest_raw}
        script = root / SCRIPT_REL
        script.parent.mkdir(parents=True, exist_ok=True)
        script.write_bytes(payloads[SCRIPT_REL])
        mpath = root / self.MANIFEST_REL
        mpath.parent.mkdir(parents=True, exist_ok=True)
        mpath.write_bytes(manifest_raw)
        changed = sorted(all_blobs)
        approval = {
            "status": "APPROVED_FOR_SEAL_RECOVERY",
            "scope": "THREE_CONDITIONAL_SEAL_SUPERSESSIONS_PLUS_REVIEWED_CLOSURE_FREEZE",
            "humanApproved": True, "bindingSha256": controls.RECOVERY_BINDING_SHA256,
            "freezePolicySha256": "dd5314ddc99eb43277a4deb627a005c57da497d2d734d5addbb3d08354fff693",
            "allowFullVerifier": True, "allowInstallFreeze": True, "allowVerifyFreeze": True,
            "exclusiveOperatorWindowConfirmed": True,
            "commit": COMMIT, "parent": BASE, "baseCommit": BASE,
            "scriptPath": SCRIPT_REL,
            "guardPath": "scripts/phase6/emr/ohio-candidate-20261112/seal_recovery_guard.py",
            "commitManifestPath": self.MANIFEST_REL, "commitManifestSha256": manifest_sha,
            "changedPaths": changed,
            "blobSha256": {rel: hashlib.sha256(raw).hexdigest() for rel, raw in all_blobs.items()},
        }
        return approval, script, all_blobs, manifest_raw

    def _git(self, blobs, *, corrupt=None):
        calls = []
        def fake_run(args, **kwargs):
            calls.append((list(args), kwargs))
            command = args[3:]
            if command == ["rev-parse", "HEAD"]:
                out = COMMIT.encode()
            elif command == ["rev-parse", "HEAD^"]:
                out = BASE.encode()
            elif command == ["status", "--porcelain", "--untracked-files=all", "--ignored=matching"]:
                out = b""
            elif command == ["diff-tree", "--no-commit-id", "--name-only", "-r", COMMIT]:
                out = "\n".join(sorted(blobs)).encode()
            elif len(command) == 5 and command[0] == "ls-tree" and command[1] == "-z":
                _, _, tree, _, rel = command
                blob_id = hashlib.sha1(b"blob " + str(len(blobs[rel])).encode() + b"\0" + blobs[rel]).hexdigest()
                out = b"" if tree == BASE else (f"100644 blob {blob_id}\t{rel}".encode() + b"\0")
                if corrupt == ("mode", rel) and out:
                    out = out.replace(b"100644", b"100755", 1)
                if corrupt == ("object", rel) and out:
                    out = out.replace(hashlib.sha1(b"blob " + str(len(blobs[rel])).encode() + b"\0" + blobs[rel]).hexdigest().encode(), b"0" * 40)
            elif len(command) == 2 and command[0] == "show":
                _, spec = command
                _, rel = spec.split(":", 1)
                out = blobs[rel]
                if corrupt == ("raw", rel):
                    out += b"tampered"
            else:
                raise AssertionError(f"unexpected Git call: {command!r}")
            return FakeProcessResult(args, out, text=False)
        return fake_run, calls

    def _run_valid(self, approval, script, blobs, *, corrupt=None):
        fake, calls = self._git(blobs, corrupt=corrupt)
        with patch.object(controls.subprocess, "run", side_effect=fake):
            controls.validate_source_commit(script.parents[4], approval, script, Path("C:/pinned/git.exe"), {"GIT_CONFIG_NOSYSTEM": "1"})
        return calls

    def test_manifest_anchored_exact_12_path_set_and_all_git_calls_pinned(self):
        with tempfile.TemporaryDirectory(prefix="seal-manifest-valid-") as temp:
            approval, script, blobs, _ = self._fixture(Path(temp))
            calls = self._run_valid(approval, script, blobs)
            self.assertTrue(calls)
            self.assertTrue(all(args[0] == str(Path("C:/pinned/git.exe")) and kwargs["env"] == {"GIT_CONFIG_NOSYSTEM": "1"} for args, kwargs in calls))
            self.assertEqual(sum(1 for args, _ in calls if args[3] == "show"), 12)

    def test_external_manifest_hash_tamper_or_changed_paths_fail_before_git(self):
        for mutation in ("external-hash", "manifest-bytes", "extra-path", "missing-path", "blob-map-extra", "blob-map-missing"):
            with self.subTest(mutation=mutation), tempfile.TemporaryDirectory(prefix="seal-manifest-negative-") as temp:
                approval, script, blobs, manifest_raw = self._fixture(Path(temp))
                if mutation == "external-hash":
                    approval["commitManifestSha256"] = "0" * 64
                elif mutation == "manifest-bytes":
                    (Path(temp) / self.MANIFEST_REL).write_bytes(manifest_raw + b" ")
                elif mutation == "extra-path":
                    approval["changedPaths"].append("unreviewed/extra")
                elif mutation == "missing-path":
                    approval["changedPaths"].pop()
                elif mutation == "blob-map-extra":
                    approval["blobSha256"]["unreviewed/extra"] = "0" * 64
                elif mutation == "blob-map-missing":
                    approval["blobSha256"].pop(self.MANIFEST_REL)
                with patch.object(controls.subprocess, "run") as run:
                    with self.assertRaises(controls.RecoveryError):
                        controls.validate_source_commit(Path(temp), approval, script, Path("C:/pinned/git.exe"), {})
                run.assert_not_called()

    def test_git_raw_mode_and_object_id_tampering_rejected(self):
        rel = sorted(self.FIXED_PATHS)[0]
        for kind in ("raw", "mode", "object"):
            with self.subTest(kind=kind), tempfile.TemporaryDirectory(prefix="seal-git-object-negative-") as temp:
                approval, script, blobs, _ = self._fixture(Path(temp))
                fake, _ = self._git(blobs, corrupt=(kind, rel))
                with patch.object(controls.subprocess, "run", side_effect=fake):
                    with self.assertRaises(controls.RecoveryError):
                        controls.validate_source_commit(Path(temp), approval, script, Path("C:/pinned/git.exe"), {})

    def test_manifest_row_sha_size_and_path_set_tampering_rejected(self):
        for mutation in ("row-sha", "row-size", "row-path"):
            with self.subTest(mutation=mutation), tempfile.TemporaryDirectory(prefix="seal-row-negative-") as temp:
                approval, script, blobs, manifest_raw = self._fixture(Path(temp))
                doc = json.loads(manifest_raw)
                if mutation == "row-sha":
                    doc["files"][0]["sha256"] = "0" * 64
                elif mutation == "row-size":
                    doc["files"][0]["bytes"] += 1
                else:
                    doc["files"][0]["path"] = "unreviewed/extra"
                changed_raw = (json.dumps(doc, sort_keys=True, indent=2) + "\n").encode()
                (Path(temp) / self.MANIFEST_REL).write_bytes(changed_raw)
                approval["commitManifestSha256"] = hashlib.sha256(changed_raw).hexdigest()
                approval["blobSha256"][self.MANIFEST_REL] = approval["commitManifestSha256"]
                # Source-controlled rows must still match the committed synthetic manifest bytes.
                blobs[self.MANIFEST_REL] = changed_raw
                fake, _ = self._git(blobs)
                with patch.object(controls.subprocess, "run", side_effect=fake):
                    with self.assertRaises(controls.RecoveryError):
                        controls.validate_source_commit(Path(temp), approval, script, Path("C:/pinned/git.exe"), {})

    def test_support_blob_verification_uses_pinned_git_and_environment(self):
        required = {
            "docs/agent-runs/phase-06/seal-recovery-20261113/recovery-binding.json": controls.RECOVERY_BINDING_SHA256,
            "docs/agent-runs/phase-06/seal-recovery-20261113/post-stage-helper-pins.json": controls.POST_STAGE_HELPER_PINS_SHA256,
        }
        raw_by_path = {}
        for rel in required:
            raw = (CANDIDATE / rel).read_bytes()
            self.assertEqual(hashlib.sha256(raw).hexdigest(), required[rel])
            raw_by_path[rel] = raw
        approval = {"changedPaths": list(required), "blobSha256": required}
        fake, calls = self._git(raw_by_path)
        # The support checker issues `show HEAD:<path>`; the mock accepts precisely those calls.
        with patch.object(controls.subprocess, "run", side_effect=fake):
            controls.verify_committed_support_blobs(Path("offline-repo"), approval, Path("C:/pinned/git.exe"), {"GIT_CONFIG_NOSYSTEM": "1"})
        self.assertEqual(len(calls), 2)
        self.assertTrue(all(args[0] == str(Path("C:/pinned/git.exe")) and kwargs["env"] == {"GIT_CONFIG_NOSYSTEM": "1"} for args, kwargs in calls))


if __name__ == "__main__":
    unittest.main(verbosity=2)
