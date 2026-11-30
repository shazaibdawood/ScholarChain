from __future__ import annotations

import hashlib
import io
import json
import os
import pathlib
import sys
import tempfile
import unittest
from unittest.mock import patch


EMR = pathlib.Path(__file__).resolve().parents[2] / "scripts" / "phase6" / "emr"
sys.path.insert(0, str(EMR))
import verify_publication as verifier  # noqa: E402


def digest(raw: bytes) -> str:
    return hashlib.sha256(raw).hexdigest()


def directory_attestation(files: list[tuple[str, pathlib.Path]]) -> tuple[str, int, int]:
    hasher = hashlib.sha256()
    total = 0
    for relative, path in sorted(files):
        hasher.update(relative.encode("utf-8"))
        hasher.update(b"\0")
        raw = path.read_bytes()
        hasher.update(raw)
        total += len(raw)
    return hasher.hexdigest(), len(files), total


def terraform_resource(source: str, resource_type: str, name: str) -> str:
    """Return one HCL resource block, bounded by the next top-level resource."""
    marker = f'resource "{resource_type}" "{name}" {{'
    start = source.index(marker)
    end = source.find("\nresource ", start + len(marker))
    return source[start:] if end < 0 else source[start:end]


class ChunkStream:
    def __init__(self, total: int, byte: bytes = b"x") -> None:
        self.remaining = total
        self.byte = byte

    def read(self, size: int = -1) -> bytes:
        if self.remaining <= 0:
            return b""
        amount = min(self.remaining, 1024 * 1024 if size < 0 else size)
        self.remaining -= amount
        return self.byte * amount


class PublicationCase:
    def __init__(self) -> None:
        self.root = pathlib.Path(tempfile.mkdtemp(prefix="phase6-publication-independent-"))
        self.objects: list[dict] = []
        self.payload: dict = {}
        self.expected: dict[str, str] = {}
        self._build()

    def write(self, relative: str, content: bytes) -> pathlib.Path:
        path = self.root / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(content)
        return path

    def add_object(self, local_path: str, role: str, source_path: str | None = None) -> dict:
        path = self.root / local_path
        record = {
            "localPath": local_path,
            "uri": f"s3://publication-test-bucket/runs/run-1/{local_path}",
            "sha256": digest(path.read_bytes()),
            "bytes": path.stat().st_size,
            "role": role,
        }
        if source_path is not None:
            record["sourcePath"] = source_path
        self.objects.append(record)
        return record

    def _build(self) -> None:
        required = {
            "bootstrap": "bootstrap.sh",
            "application-bundle": "spark-bundle.jar",
            "config": "phase6-config.json",
            "resolver-manifest": "resolver.json",
            "policy-manifest": "policy.json",
            "code-manifest": "code-manifest.json",
            "build-manifest": "build-manifest.json",
            "source-manifest": "source-manifest.json",
        }
        for role, local in required.items():
            self.write(local, f"{role}-bytes".encode())

        input_records = []
        for index in range(46):
            source = f"input/record-{index:02d}.jsonl"
            local = f"payload/{source}"
            raw = f"{{\"record\":{index}}}\n".encode()
            self.write(local, raw)
            input_records.append({"path": source, "bytes": len(raw), "sha256": digest(raw), "rows": 1})
        input_manifest = json.dumps({"files": input_records}, separators=(",", ":")).encode()
        self.write("input-manifest.json", input_manifest)

        runtime_records = []
        for index in range(3):
            source = f"runtime/runtime-{index:02d}.tgz"
            local = f"payload/{source}"
            raw = (f"runtime-{index}-bytes" * 3).encode()
            self.write(local, raw)
            runtime_records.append({"path": source, "uri": f"s3://publication-test-bucket/runs/run-1/{local}", "localPath": local, "sha256": digest(raw), "bytes": len(raw), "kind": "archive"})

        code_files = []
        code_local_paths = []
        for source, local, raw in (
            ("code/src/Main.scala", "payload/code/src/Main.scala", b"object Main extends App {}\n"),
            ("code/resources/schema.json", "payload/code/resources/schema.json", b"{\"schema\":1}\n"),
        ):
            path = self.write(local, raw)
            code_files.append({"path": source, "bytes": len(raw), "sha256": digest(raw)})
            code_local_paths.append(path)
        code_hash, code_count, code_bytes = directory_attestation(list(zip((item["path"] for item in code_files), code_local_paths)))
        code_manifest = json.dumps({"files": code_files}, separators=(",", ":")).encode()
        self.write("code-manifest.json", code_manifest)
        closure_manifest = json.dumps({"artifacts": runtime_records}, separators=(",", ":")).encode()
        self.write("runtime-closure-manifest.json", closure_manifest)

        manifest = {
            "sealedDeploymentManifest": True,
            "artifacts": runtime_records,
            "bundleSha256": digest((self.root / "spark-bundle.jar").read_bytes()),
            "configSha256": digest((self.root / "phase6-config.json").read_bytes()),
            "inputManifestSha256": digest(input_manifest),
            "resolutionSha256": digest((self.root / "resolver.json").read_bytes()),
            "policySha256": digest((self.root / "policy.json").read_bytes()),
            "buildManifestSha256": digest((self.root / "build-manifest.json").read_bytes()),
            "sourceManifestSha256": digest((self.root / "source-manifest.json").read_bytes()),
            "codeRootSha256": code_hash,
            "codeRoot": {"path": "code-root", "sha256": code_hash, "hashAlgorithm": "sha256-relative-path-nul-bytes-v1", "fileCount": code_count, "totalBytes": code_bytes},
            "runtimeClosureManifestSha256": digest(closure_manifest),
        }
        sealed = json.dumps(manifest, separators=(",", ":")).encode()
        self.write("sealed-deployment-manifest.json", sealed)

        self.add_object("bootstrap.sh", "bootstrap")
        self.add_object("sealed-deployment-manifest.json", "sealed-deployment-manifest")
        self.add_object("spark-bundle.jar", "application-bundle")
        self.add_object("phase6-config.json", "config")
        self.add_object("input-manifest.json", "input-manifest")
        self.add_object("resolver.json", "resolver-manifest")
        self.add_object("policy.json", "policy-manifest")
        self.add_object("code-manifest.json", "code-manifest")
        self.add_object("build-manifest.json", "build-manifest")
        self.add_object("source-manifest.json", "source-manifest")
        self.add_object("runtime-closure-manifest.json", "runtime-closure-manifest")
        for record in input_records:
            self.add_object(f"payload/{record['path']}", "input-file", record["path"])
        for record in runtime_records:
            self.add_object(record["localPath"], "runtime-artifact", record["path"])
        for item, local in zip(code_files, ("payload/code/src/Main.scala", "payload/code/resources/schema.json")):
            self.add_object(local, "code-file", item["path"])

        self.payload = {
            "account": "123456789012",
            "profile": "publication-test-profile",
            "region": "us-east-1",
            "bucket": "publication-test-bucket",
            "runId": "run-1",
            "attestations": {"codeRootSha256": code_hash},
            "objects": self.objects,
        }
        self.expected = {
            "account": self.payload["account"],
            "expected_bucket_owner": self.payload["account"],
            "profile": self.payload["profile"],
            "region": self.payload["region"],
            "bucket": self.payload["bucket"],
            "runId": self.payload["runId"],
            "runtime_manifest_uri": self.objects[1]["uri"],
            "runtime_bootstrap_uri": self.objects[0]["uri"],
            "bundle_uri": self.objects[2]["uri"],
            "config_uri": self.objects[3]["uri"],
            "runtime_manifest_sha256": self.objects[1]["sha256"],
            "bundle_sha256": self.objects[2]["sha256"],
        }
        self.persist()

    @property
    def publication_path(self) -> pathlib.Path:
        return self.root / "publication.json"

    def persist(self) -> None:
        self.publication_path.write_text(json.dumps(self.payload, separators=(",", ":")), encoding="utf-8")

    def refresh_sealed(self, manifest: dict) -> None:
        raw = json.dumps(manifest, separators=(",", ":")).encode()
        path = self.write("sealed-deployment-manifest.json", raw)
        record = next(item for item in self.objects if item["role"] == "sealed-deployment-manifest")
        record["sha256"] = digest(raw)
        record["bytes"] = len(raw)
        self.expected["runtime_manifest_sha256"] = digest(raw)
        self.persist()

    def verify(self, getter=None):
        self.persist()
        if getter is None:
            getter = lambda uri: (self.root / next(item for item in self.payload["objects"] if item["uri"] == uri)["localPath"]).read_bytes()
        return verifier.verify_publication(self.publication_path, digest(self.publication_path.read_bytes()), self.expected, getter)


class IndependentPublicationGateTests(unittest.TestCase):
    def expect_rejected(self, case: PublicationCase) -> None:
        with self.assertRaises(verifier.VerificationError):
            case.verify()

    def test_complete_schema_has_62_objects_and_passes(self):
        case = PublicationCase()
        self.assertEqual(len(case.payload["objects"]), 62)
        result = case.verify()
        self.assertEqual(result["status"], "PASS")
        self.assertEqual(result["objects"], 62)

    def test_removing_each_of_46_input_and_3_runtime_objects_is_rejected(self):
        baseline = PublicationCase()
        self.assertEqual(len(baseline.payload["objects"]), 62)
        indices = [index for index, item in enumerate(baseline.payload["objects"]) if item["role"] in {"input-file", "runtime-artifact"}]
        self.assertEqual(len(indices), 49)
        for index in indices:
            case = PublicationCase()
            del case.payload["objects"][index]
            self.expect_rejected(case)

    def test_removing_each_required_publication_role_is_rejected(self):
        required_roles = verifier.REQUIRED_ROLES
        baseline = PublicationCase()
        indices = [index for index, item in enumerate(baseline.payload["objects"]) if item["role"] in required_roles]
        self.assertEqual(len(indices), len(required_roles))
        for index in indices:
            case = PublicationCase()
            del case.payload["objects"][index]
            self.expect_rejected(case)

    def test_approved_identity_and_fake_getter_cover_every_canonical_uri(self):
        case = PublicationCase()
        calls = []

        def getter(uri):
            calls.append(uri)
            return (case.root / next(item for item in case.payload["objects"] if item["uri"] == uri)["localPath"]).open("rb")

        result = case.verify(getter)
        self.assertEqual(result["status"], "PASS")
        self.assertEqual(set(calls), {item["uri"] for item in case.payload["objects"]})
        self.assertEqual(len(calls), 62)
        for uri in calls:
            self.assertEqual(uri, f"s3://publication-test-bucket/runs/run-1/{uri.split('runs/run-1/', 1)[1]}")

    def test_local_and_remote_byte_mutations_fail(self):
        case = PublicationCase()
        (case.root / "spark-bundle.jar").write_bytes(b"mutated-local")
        self.expect_rejected(case)

        case = PublicationCase()
        target = case.objects[0]["uri"]
        self.expect_rejected_with_getter(case, lambda uri: b"mutated-remote" if uri == target else (case.root / next(item for item in case.payload["objects"] if item["uri"] == uri)["localPath"]).read_bytes())

    def expect_rejected_with_getter(self, case: PublicationCase, getter) -> None:
        with self.assertRaises(verifier.VerificationError):
            case.verify(getter)

    def test_wrong_hash_size_role_uri_and_configuration_bindings_fail(self):
        for mutation in ("hash", "size", "role", "uri"):
            case = PublicationCase()
            item = case.payload["objects"][0]
            if mutation == "hash":
                item["sha256"] = "0" * 64
            elif mutation == "size":
                item["bytes"] += 1
            elif mutation == "role":
                item["role"] = "config"
            else:
                item["uri"] = "s3://publication-test-bucket/runs/run-1/swapped-bootstrap.sh"
            self.expect_rejected(case)

        for field in ("account", "profile", "region", "bucket", "runId", "runtime_manifest_uri", "runtime_bootstrap_uri", "bundle_uri", "config_uri"):
            case = PublicationCase()
            case.expected[field] = "different-value"
            self.expect_rejected(case)

    def test_placeholders_duplicates_traversal_and_noncanonical_paths_fail(self):
        mutations = [
            lambda case: case.payload.update(account="REQUIRED_ACCOUNT"),
            lambda case: case.payload["objects"].append(dict(case.payload["objects"][0])),
            lambda case: case.payload["objects"][0].update(localPath="../escape"),
            lambda case: case.payload["objects"][0].update(localPath="objects//bootstrap.sh"),
            lambda case: case.payload["objects"][0].update(localPath="C:/escape"),
            lambda case: case.payload["objects"][0].update(uri="s3://publication-test-bucket/runs/run-1/./bootstrap.sh"),
            lambda case: case.payload["objects"][0].update(uri="s3://publication-test-bucket/runs//run-1/bootstrap.sh"),
        ]
        for mutate in mutations:
            case = PublicationCase()
            mutate(case)
            self.expect_rejected(case)

    def test_directory_attestation_cannot_be_skipped_or_replaced_by_file_hash(self):
        for replacement in (None, "code-manifest.json"):
            case = PublicationCase()
            manifest = json.loads((case.root / "sealed-deployment-manifest.json").read_text(encoding="utf-8"))
            if replacement is None:
                del manifest["codeRoot"]
            else:
                file_hash = next(item["sha256"] for item in case.objects if item["role"] == "code-manifest")
                manifest["codeRoot"] = replacement
                manifest["codeRootSha256"] = file_hash
                case.payload["attestations"]["codeRootSha256"] = file_hash
            case.refresh_sealed(manifest)
            self.expect_rejected(case)

    def test_runtime_manifest_uri_is_bound_to_each_runtime_artifact(self):
        case = PublicationCase()
        manifest = json.loads((case.root / "sealed-deployment-manifest.json").read_text(encoding="utf-8"))
        manifest["artifacts"][0]["uri"] = "s3://publication-test-bucket/runs/run-1/wrong-runtime.tgz"
        case.refresh_sealed(manifest)
        self.expect_rejected(case)

    def test_manifest_and_input_sets_reject_unlisted_extra_objects(self):
        for role, local, source in (("runtime-artifact", "payload/runtime/extra.tgz", "runtime/extra.tgz"), ("input-file", "payload/input/extra.jsonl", "input/extra.jsonl")):
            case = PublicationCase()
            raw = b"extra-object"
            case.write(local, raw)
            case.payload["objects"].append({"localPath": local, "uri": f"s3://publication-test-bucket/runs/run-1/{local}", "sha256": digest(raw), "bytes": len(raw), "role": role, "sourcePath": source})
            self.expect_rejected(case)

    def test_runtime_closure_hash_field_is_validated_when_present(self):
        case = PublicationCase()
        manifest = json.loads((case.root / "sealed-deployment-manifest.json").read_text(encoding="utf-8"))
        manifest["runtimeClosureManifestSha256"] = "not-a-sha256"
        case.refresh_sealed(manifest)
        self.expect_rejected(case)

    def test_unknown_roles_are_rejected(self):
        case = PublicationCase()
        extra = case.write("payload/unknown.bin", b"unknown-role")
        case.payload["objects"].append({"localPath": "payload/unknown.bin", "uri": "s3://publication-test-bucket/runs/run-1/payload/unknown.bin", "sha256": digest(extra.read_bytes()), "bytes": extra.stat().st_size, "role": "unknown-role"})
        self.expect_rejected(case)

    def test_symlink_escape_is_rejected_when_platform_allows_symlinks(self):
        case = PublicationCase()
        outside = case.root.parent / "phase6-independent-outside.bin"
        outside.write_bytes(b"outside")
        link = case.root / "payload" / "symlink.bin"
        try:
            link.symlink_to(outside)
        except (OSError, NotImplementedError):
            self.skipTest("symlink creation unavailable on this platform")
        case.payload["objects"][0]["localPath"] = "payload/symlink.bin"
        self.expect_rejected(case)

    def test_bootstrap_role_is_unique(self):
        case = PublicationCase()
        extra = case.write("payload/extra-bootstrap.sh", b"extra-bootstrap")
        case.payload["objects"].insert(0, {"localPath": "payload/extra-bootstrap.sh", "uri": "s3://publication-test-bucket/runs/run-1/payload/extra-bootstrap.sh", "sha256": digest(extra.read_bytes()), "bytes": extra.stat().st_size, "role": "bootstrap"})
        self.expect_rejected(case)

    def test_streams_over_64_mib_are_supported_and_over_limit_is_rejected(self):
        total = 65 * 1024 * 1024
        expected = digest(b"x" * total)
        verifier._hash_stream(ChunkStream(total), total, expected)
        with patch.object(verifier, "MAX_OBJECT_BYTES", 4 * 1024 * 1024):
            with self.assertRaises(verifier.VerificationError):
                verifier._hash_stream(ChunkStream(5 * 1024 * 1024), 5 * 1024 * 1024, digest(b"x" * (5 * 1024 * 1024)))

    def test_fake_aws_getter_uses_argument_array_and_no_network(self):
        old = dict(os.environ)
        observed = {}
        try:
            os.environ.update({"SCHOLARCHAIN_PUBLICATION_PROFILE": "profile-x", "SCHOLARCHAIN_PUBLICATION_REGION": "us-east-1", "SCHOLARCHAIN_PUBLICATION_EXPECTED_BUCKET_OWNER": "123456789012"})

            def fake_run(command, **kwargs):
                observed["command"] = command
                observed["kwargs"] = kwargs
                pathlib.Path(command[-1]).write_bytes(b"fake-remote")

            with patch.object(verifier.subprocess, "run", side_effect=fake_run):
                stream = verifier._aws_getter_factory()("s3://bucket/runs/run-1/object.bin")
                self.assertEqual(stream.read(), b"fake-remote")
                stream.close()
            command = observed["command"]
            self.assertEqual(command[:2], ["aws", "s3api"])
            self.assertEqual(command[command.index("--profile") + 1], "profile-x")
            self.assertEqual(command[command.index("--region") + 1], "us-east-1")
            self.assertEqual(command[command.index("--expected-bucket-owner") + 1], "123456789012")
            self.assertEqual(command[command.index("--bucket") + 1], "bucket")
            self.assertEqual(command[command.index("--key") + 1], "runs/run-1/object.bin")
            self.assertEqual(command[command.index("--range") + 1], f"bytes=0-{verifier.MAX_OBJECT_BYTES}")
            self.assertEqual(observed["kwargs"]["timeout"], 120)
        finally:
            os.environ.clear()
            os.environ.update(old)

    def test_zero_byte_416_readback_fails_closed_and_cleans_temp_file(self):
        old = dict(os.environ)
        observed = {}
        try:
            os.environ.update({"SCHOLARCHAIN_PUBLICATION_PROFILE": "profile-x", "SCHOLARCHAIN_PUBLICATION_REGION": "us-east-1", "SCHOLARCHAIN_PUBLICATION_EXPECTED_BUCKET_OWNER": "123456789012"})

            def fake_run(command, **kwargs):
                observed["target"] = pathlib.Path(command[-1])
                observed["target"].write_bytes(b"")
                raise verifier.subprocess.CalledProcessError(416, command)

            with patch.object(verifier.subprocess, "run", side_effect=fake_run):
                with self.assertRaises(verifier.subprocess.CalledProcessError):
                    verifier._aws_getter_factory()("s3://bucket/runs/run-1/zero.bin")
            self.assertFalse(observed["target"].exists())
        finally:
            os.environ.clear()
            os.environ.update(old)

    def test_terraform_gate_is_default_off_and_precedes_cluster(self):
        root = pathlib.Path(__file__).resolve().parents[2]
        candidate = root / "infra/terraform/phase6-ohio-candidate-20261112"
        variables = (candidate / "variables.tf").read_text(encoding="utf-8")
        main = (candidate / "main.tf").read_text(encoding="utf-8")
        self.assertRegex(variables, r'variable\s+"enable_cluster"\s*\{[^}]*default\s*=\s*false')
        self.assertIn('default     = "C:/Program Files/Python314/python.exe"', variables)
        self.assertIn('default     = "03168c01b7b7491423350e82c26fee71f35b43694d1319d3c668bda6903a0c38"', variables)

        gate = terraform_resource(main, "terraform_data", "publication_gate")
        cluster = terraform_resource(main, "aws_emr_cluster", "phase6")
        self.assertRegex(gate, r"count\s*=\s*var\.enable_cluster\s*\?\s*1\s*:\s*0")
        self.assertRegex(cluster, r"count\s*=\s*var\.enable_cluster\s*\?\s*1\s*:\s*0")

        triggers = gate.split("triggers_replace", 1)[1].split("provisioner", 1)[0]
        for binding in (
            "var.approved_publication_sha256",
            "var.publication_receipt_sha256",
            "var.repair_bootstrap_sha256",
            "var.bootstrap_repair_proposal_sha256",
            "var.bootstrap_repair_binding_sha256",
            "var.bootstrap_repair_source_commit",
            "filesha256(var.python_executable)",
            "filesha256(local.local_launch_validator)",
        ):
            self.assertIn(binding, triggers)
        self.assertIn("var.python_executable", gate)
        self.assertIn("local.local_launch_validator", gate)
        self.assertIn("publication_manifest_path", gate)
        self.assertIn("publication_receipt_path", gate)
        self.assertIn("approved_publication_sha256", gate)
        self.assertIn("publication_receipt_sha256", gate)
        self.assertIn("publication_account", gate)
        self.assertIn("publication_profile", gate)
        self.assertIn("publication_bucket", gate)
        self.assertIn("publication_expected_bucket_owner", gate)
        self.assertIn('filesha256(var.python_executable) == var.python_sha256', gate)
        self.assertIn('var.publication_manifest_path != ""', gate)
        self.assertIn('var.publication_receipt_path != ""', gate)
        self.assertIn('var.repair_bootstrap_sha256 == "" ||', gate)
        self.assertIn("terraform_data.publication_gate", cluster)


if __name__ == "__main__":
    unittest.main(verbosity=2)
