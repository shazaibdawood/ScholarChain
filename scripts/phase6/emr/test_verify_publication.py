import hashlib
import io
import json
import tempfile
import unittest
from unittest.mock import patch
from pathlib import Path

from verify_publication import VerificationError, verify_publication
from stage_artifacts import sha256 as stage_sha256


class PublicationVerifierTests(unittest.TestCase):
    def make_case(self):
        root = Path(tempfile.mkdtemp())
        records = []

        def write(name, content, role, source=None):
            path = root / name
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_bytes(content)
            records.append({"localPath": name, "uri": f"s3://bucket/runs/run-1/{name}", "sha256": stage_sha256(path), "bytes": len(content), "role": role, **({"sourcePath": source} if source else {})})
            return content

        def add_existing(name, role, source=None):
            path = root / name
            records.append({"localPath": name, "uri": f"s3://bucket/runs/run-1/{name}", "sha256": stage_sha256(path), "bytes": path.stat().st_size, "role": role, **({"sourcePath": source} if source else {})})

        support = {}
        for role, name in [("bootstrap", "bootstrap.sh"), ("application-bundle", "spark-bundle.jar"), ("config", "config.json"), ("resolver-manifest", "resolver.json"), ("policy-manifest", "policy.json"), ("build-manifest", "build.json"), ("source-manifest", "source.json"), ("code-manifest", "code-manifest.json")]:
            support[role] = write(name, f"{role}-bytes".encode(), role)
        inputs = []
        for source, content in [("input/a.jsonl", b"a\n"), ("input/b.jsonl", b"b\n")]:
            write(Path(source).name, content, "input-file", source)
            inputs.append({"path": source, "bytes": len(content), "sha256": stage_sha256(root / Path(source).name), "rows": 1})
        input_manifest = {"files": inputs}
        input_bytes = json.dumps(input_manifest, separators=(",", ":")).encode()
        (root / "input-manifest.json").write_bytes(input_bytes)
        records.append({"localPath": "input-manifest.json", "uri": "s3://bucket/runs/run-1/input-manifest.json", "sha256": stage_sha256(root / "input-manifest.json"), "bytes": len(input_bytes), "role": "input-manifest"})
        runtime = []
        for name, content in [("runtime/spark.tgz", b"spark-runtime"), ("runtime/jdk.tgz", b"jdk-runtime"), ("runtime/yarn.zip", b"yarn-runtime")]:
            write(name, content, "runtime-artifact", name)
            runtime.append({"path": name, "uri": f"s3://bucket/runs/run-1/{name}", "bytes": len(content), "sha256": stage_sha256(root / name), "kind": "archive"})
        code_files = []
        for source, content in [("code/Main.scala", b"object Main"), ("code/Util.scala", b"object Util")]:
            path = root / Path(source).name
            path.write_bytes(content)
            code_files.append({"path": source, "bytes": len(content), "sha256": stage_sha256(path)})
        code_manifest_bytes = json.dumps({"files": code_files}, separators=(",", ":")).encode()
        (root / "code-manifest.json").write_bytes(code_manifest_bytes)
        code_record = next(item for item in records if item["role"] == "code-manifest")
        code_record["sha256"] = stage_sha256(root / "code-manifest.json")
        code_record["bytes"] = len(code_manifest_bytes)
        code_digest = hashlib.sha256()
        for item in sorted(code_files, key=lambda value: value["path"]):
            code_digest.update(item["path"].encode()); code_digest.update(b"\0"); code_digest.update((root / Path(item["path"]).name).read_bytes())
        closure_bytes = json.dumps({"artifacts": runtime}, separators=(",", ":")).encode()
        (root / "runtime-closure.json").write_bytes(closure_bytes)
        code_hash = code_digest.hexdigest()
        manifest = {"sealedDeploymentManifest": True, "artifacts": runtime, "bundleSha256": next(x["sha256"] for x in records if x["role"] == "application-bundle"), "configSha256": next(x["sha256"] for x in records if x["role"] == "config"), "inputManifestSha256": records[-4]["sha256"], "resolutionSha256": next(x["sha256"] for x in records if x["role"] == "resolver-manifest"), "policySha256": next(x["sha256"] for x in records if x["role"] == "policy-manifest"), "buildManifestSha256": next(x["sha256"] for x in records if x["role"] == "build-manifest"), "sourceManifestSha256": next(x["sha256"] for x in records if x["role"] == "source-manifest"), "codeRootSha256": code_hash, "codeRoot": {"path": "code", "sha256": code_hash, "hashAlgorithm": "sha256-relative-path-nul-bytes-v1", "fileCount": len(code_files), "totalBytes": sum(item["bytes"] for item in code_files)}, "runtimeClosureManifestSha256": hashlib.sha256(closure_bytes).hexdigest(), "attestations": {"codeRootSha256": code_hash}}
        sealed_bytes = json.dumps(manifest, separators=(",", ":")).encode()
        (root / "sealed.json").write_bytes(sealed_bytes)
        records.append({"localPath": "sealed.json", "uri": "s3://bucket/runs/run-1/sealed.json", "sha256": stage_sha256(root / "sealed.json"), "bytes": len(sealed_bytes), "role": "sealed-deployment-manifest"})
        add_existing("runtime-closure.json", "runtime-closure-manifest")
        for item in code_files:
            add_existing(Path(item["path"]).name, "code-file", item["path"])
        payload = {"account": "123456789012", "profile": "test-profile", "region": "us-east-1", "bucket": "bucket", "runId": "run-1", "attestations": {"codeRootSha256": code_hash}, "objects": records}
        path = root / "publication.json"
        path.write_text(json.dumps(payload, separators=(",", ":")), encoding="utf-8")
        expected = {"account": "123456789012", "profile": "test-profile", "region": "us-east-1", "bucket": "bucket", "runId": "run-1", "expected_bucket_owner": "123456789012", "runtime_manifest_uri": "s3://bucket/runs/run-1/sealed.json", "runtime_bootstrap_uri": "s3://bucket/runs/run-1/bootstrap.sh", "bundle_uri": "s3://bucket/runs/run-1/spark-bundle.jar", "config_uri": "s3://bucket/runs/run-1/config.json", "runtime_manifest_sha256": next(x["sha256"] for x in records if x["role"] == "sealed-deployment-manifest"), "bundle_sha256": next(x["sha256"] for x in records if x["role"] == "application-bundle")}
        getter = lambda uri: io.BytesIO(next((root / x["localPath"]).read_bytes() for x in records if x["uri"] == uri))
        return path, payload, expected, getter, root

    def verify(self, path, payload, expected, getter):
        return verify_publication(path, hashlib.sha256(path.read_bytes()).hexdigest(), expected, getter)

    def test_actual_sealer_shape_passes_with_all_runtime_and_input_files(self):
        path, payload, expected, getter, _ = self.make_case()
        self.assertEqual(self.verify(path, payload, expected, getter)["status"], "PASS")

    def test_missing_one_runtime_or_input_file_fails(self):
        for role in ("runtime-artifact", "input-file"):
            path, payload, expected, getter, _ = self.make_case()
            payload["objects"] = [x for x in payload["objects"] if x["role"] != role or x.get("sourcePath") not in ("runtime/spark.tgz", "input/a.jsonl")]
            path.write_text(json.dumps(payload, separators=(",", ":")), encoding="utf-8")
            with self.assertRaises(VerificationError): self.verify(path, payload, expected, getter)

    def test_wrong_role_uri_size_or_remote_bytes_fails(self):
        for change in (lambda x: x.update(role="config"), lambda x: x.update(uri="s3://bucket/runs/run-1/swapped"), lambda x: x.update(bytes=x["bytes"] + 1)):
            path, payload, expected, getter, _ = self.make_case()
            change(payload["objects"][0])
            path.write_text(json.dumps(payload, separators=(",", ":")), encoding="utf-8")
            with self.assertRaises(VerificationError): self.verify(path, payload, expected, getter)
        path, payload, expected, _, _ = self.make_case()
        with self.assertRaises(VerificationError): verify_publication(path, hashlib.sha256(path.read_bytes()).hexdigest(), expected, lambda _: b"wrong")

    def test_hash_binding_duplicate_traversal_placeholder_and_account_fail(self):
        path, payload, expected, getter, _ = self.make_case()
        payload["objects"].append(dict(payload["objects"][0]))
        path.write_text(json.dumps(payload, separators=(",", ":")), encoding="utf-8")
        with self.assertRaises(VerificationError): self.verify(path, payload, expected, getter)
        for field, value in (("account", "123"), ("bucket", "REQUIRED_BUCKET"), ("runId", "../run")):
            path, payload, expected, getter, _ = self.make_case(); payload[field] = value; expected[field] = value
            path.write_text(json.dumps(payload, separators=(",", ":")), encoding="utf-8")
            with self.assertRaises(VerificationError): self.verify(path, payload, expected, getter)

    def test_local_symlink_escape_and_expected_publication_hash_fail(self):
        path, payload, expected, getter, root = self.make_case()
        outside = root.parent / "outside.bin"; outside.write_bytes(b"outside")
        link = root / "link.bin"
        try:
            link.symlink_to(outside)
        except (OSError, NotImplementedError):
            self.skipTest("symlink creation unavailable")
        payload["objects"][0]["localPath"] = "link.bin"
        path.write_text(json.dumps(payload, separators=(",", ":")), encoding="utf-8")
        with self.assertRaises(VerificationError): self.verify(path, payload, expected, getter)
        path, payload, expected, getter, _ = self.make_case()
        with self.assertRaises(VerificationError): verify_publication(path, "0" * 64, expected, getter)

    def test_oversize_and_boolean_size_are_rejected_before_reads(self):
        for value in (512 * 1024 * 1024 + 1, True):
            path, payload, expected, getter, _ = self.make_case()
            payload["objects"][0]["bytes"] = value
            path.write_text(json.dumps(payload, separators=(",", ":")), encoding="utf-8")
            with self.assertRaises(VerificationError): self.verify(path, payload, expected, getter)

    def test_aws_getter_uses_profile_region_owner_argument_array_without_network(self):
        import os
        from verify_publication import _aws_getter_factory
        old = dict(os.environ)
        try:
            os.environ.update({"SCHOLARCHAIN_PUBLICATION_PROFILE": "profile-x", "SCHOLARCHAIN_PUBLICATION_REGION": "us-east-1", "SCHOLARCHAIN_PUBLICATION_EXPECTED_BUCKET_OWNER": "123456789012"})
            observed = {}
            def fake_run(command, **kwargs):
                observed["command"] = command
                Path(command[-1]).write_bytes(b"x")
            with patch("verify_publication.subprocess.run", side_effect=fake_run):
                stream = _aws_getter_factory()("s3://bucket/runs/run-1/x")
                stream.close()
            self.assertIn("--profile", observed["command"]); self.assertIn("profile-x", observed["command"])
            self.assertIn("--region", observed["command"]); self.assertIn("--expected-bucket-owner", observed["command"])
            self.assertEqual(observed["command"][observed["command"].index("--range") + 1], "bytes=0-536870912")
            self.assertEqual(observed["command"][observed["command"].index("--expected-bucket-owner") + 1], "123456789012")
        finally:
            os.environ.clear(); os.environ.update(old)

    def test_fake_bounded_file_getter_is_only_network_surface(self):
        path, payload, expected, _, root = self.make_case(); calls = []
        def getter(uri):
            calls.append(uri)
            return io.BytesIO(next((root / x["localPath"]).read_bytes() for x in payload["objects"] if x["uri"] == uri))
        self.assertEqual(self.verify(path, payload, expected, getter)["objects"], len(payload["objects"]))
        self.assertEqual(len(calls), len(payload["objects"]))

    def test_terraform_gate_is_default_off_and_precedes_cluster(self):
        root = Path(__file__).resolve().parents[3]
        module = root / "infra/terraform/phase6-ohio-candidate-20261112"
        variables = (module / "variables.tf").read_text(encoding="utf-8")
        main = (module / "main.tf").read_text(encoding="utf-8")
        self.assertIn('variable "enable_cluster"', variables)
        self.assertRegex(variables, r'variable "enable_cluster"\s*\{[^}]*default\s*=\s*false')
        def resource_block(resource_type, name):
            marker = f'resource "{resource_type}" "{name}" {{'
            start = main.index(marker)
            end = main.find("\nresource ", start + len(marker))
            return main[start:] if end < 0 else main[start:end]

        gate = resource_block("terraform_data", "publication_gate")
        for binding in ("var.approved_publication_sha256", "var.publication_receipt_sha256",
                        "var.repair_bootstrap_sha256", "local.local_launch_validator"):
            self.assertIn(binding, gate)
        for resource_type, name in (("terraform_data", "publication_gate"),
                                    ("aws_emr_security_configuration", "phase6_ebs_encryption"),
                                    ("aws_emr_cluster", "phase6")):
            block = resource_block(resource_type, name)
            self.assertRegex(block, r"count\s*=\s*var\.enable_cluster\s*\?\s*1\s*:\s*0")
        cluster = resource_block("aws_emr_cluster", "phase6")
        self.assertIn("terraform_data.publication_gate", cluster)
        self.assertIn("depends_on", cluster)


if __name__ == "__main__":
    unittest.main()
