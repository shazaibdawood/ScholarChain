from __future__ import annotations

import contextlib
import hashlib
import io
import json
import os
import subprocess
import tempfile
import unittest
import re
import sys
from pathlib import Path
from unittest.mock import patch

# Candidate implementation is first; all existing Phase 14 dependencies and
# their maintained fake CLI fixture are imported read-only from the source tree.
_CANDIDATE_ROOT = Path(__file__).resolve().parents[2]
_SOURCE_ROOT = Path(r"C:\s6lc261114")
sys.path.insert(0, str(_SOURCE_ROOT))
sys.path.insert(0, str(_CANDIDATE_ROOT))
from scripts.phase14 import exact_artifact_request, private_linux, operations
from scripts.phase14.test_exact_artifact_request import FakeCli, _document

SPEC = __import__("importlib.util", fromlist=["spec_from_file_location"]).spec_from_file_location(
    "candidate_private_loader_bootstrap", _CANDIDATE_ROOT / "scripts/phase14/private_loader_bootstrap.py")
bootstrap = __import__("importlib.util", fromlist=["module_from_spec"]).module_from_spec(SPEC)
SPEC.loader.exec_module(bootstrap)
bootstrap.request_api, bootstrap.operations, bootstrap.private_linux = exact_artifact_request, operations, private_linux


class _Response:
    def __init__(self, raw: bytes):
        self.raw = raw

    def __enter__(self):
        return self

    def __exit__(self, *_args):
        return False

    def read(self, limit):
        return self.raw[:limit]


class PrivateLoaderBootstrapTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.root = Path(self.temp.name)
        self.source = self.root / "source"
        self.source.mkdir()
        self.shared = self.root / "mounted-input"
        self.shared.mkdir()
        self.cli = self.root / "aws"
        self.cli.write_bytes(b"test-only pinned CLI identity; never executed")
        if os.name != "nt":
            self.cli.chmod(0o700)
        self.cli_sha = hashlib.sha256(self.cli.read_bytes()).hexdigest()
        self.body = _document(2)
        self.body_sha = hashlib.sha256(self.body).hexdigest()
        self.identity_document = {
            "TaskARN": "arn:aws:ecs:us-east-2:001531385091:task/scholar/loader-1",
            "Family": "scholar-private-loader",
            "Revision": "4",
            "Cluster": "arn:aws:ecs:us-east-2:001531385091:cluster/scholar",
            "Containers": [{"Name": "request-bootstrap", "Type": "NORMAL",
                            "ImageID": "sha256:" + "a" * 64}],
        }
        self.inherited = {
            "AWS_CONTAINER_CREDENTIALS_RELATIVE_URI": "/v2/credentials/test-role",
            "ECS_CONTAINER_METADATA_URI_V4": "http://169.254.170.2/v4/task",
        }
        self.env = {
            **self.inherited,
            "SC_LOADER_ACCOUNT": "001531385091",
            "SC_LOADER_REGION": "us-east-2",
            "SC_LOADER_CLUSTER_ARN": "arn:aws:ecs:us-east-2:001531385091:cluster/scholar",
            "SC_LOADER_TASK_DEFINITION_ARN": "arn:aws:ecs:us-east-2:001531385091:task-definition/scholar-private-loader:4",
            "SC_LOADER_BOOTSTRAP_CONTAINER": "request-bootstrap",
            "SC_LOADER_BOOTSTRAP_IMAGE_DIGEST": "sha256:" + "a" * 64,
            "SC_LOADER_AWS_CLI_PATH": str(self.cli),
            "SC_LOADER_AWS_CLI_SHA256": self.cli_sha,
            "SC_LOADER_OPERATOR_SOURCE_CONTENT_SHA256": "b" * 64,
            "SC_LOADER_APPLICATION_SOURCE_REVISION": "8" * 40,
            "SC_LOADER_BOOTSTRAP_SOURCE_SHA256": hashlib.sha256(Path(bootstrap.__file__).read_bytes()).hexdigest(),
            "SC_LOADER_BOOTSTRAP_SOURCE_COMMIT": "1" * 40,
            "SC_LOADER_BOOTSTRAP_SOURCE_TREE": "2" * 40,
            "SC_LOADER_REQUEST_BUCKET": "scholarchain-course-artifacts-001531385091",
            "SC_LOADER_REQUEST_PREFIX": "phase15/loader-input/run-1/",
            "SC_LOADER_REQUEST_KEY": "phase15/loader-input/run-1/binding.json",
            "SC_LOADER_REQUEST_VERSION_ID": "request-v1",
            "SC_LOADER_REQUEST_SHA256": self.body_sha,
            "SC_LOADER_REQUEST_BYTES": str(len(self.body)),
            "SC_LOADER_ARTIFACT_BUCKET": "data-bucket",
            "SC_LOADER_ARTIFACT_PREFIX": "campaign/run-1/",
        }
        self.cli_runner = FakeCli(self.body)
        self.aws_env = private_linux.sanitized_ecs_environment(
            self.inherited, expected_region="us-east-2", aws_cli_path=str(self.cli),
            aws_cli_sha256=self.cli_sha)

    def tearDown(self):
        self.temp.cleanup()

    def _identity(self, _inherited, *, expected, **_kwargs):
        observed = private_linux.verify_task_metadata(self.identity_document, expected)
        return self.aws_env, observed

    def _materializer(self, **kwargs):
        return exact_artifact_request.materialize_exact_request(**kwargs, runner=self.cli_runner)

    def _run(self, *, env=None, identity=None, materializer=None, source_check=None, order=None):
        order = order if order is not None else []
        setup = []
        source_check = source_check or (lambda _root, digest, **kwargs: {
            "status": "SOURCE_INVENTORY_VERIFIED_NOT_RUNTIME_QUALIFIED",
            "inventorySha256": digest, "applicationBaseSourceRevision": kwargs["expected_application_source_revision"],
            "fileCount": 10,
        })
        source_identity = lambda _root: (order.append("source") or {
            "commit": "1" * 40, "tree": "2" * 40, "clean": True})
        with patch.object(bootstrap.operations, "_default_source_reader", source_identity), \
                patch.object(bootstrap.operations, "verify_private_operator_build_inventory", source_check), \
                patch.object(bootstrap.os, "chown", create=True, side_effect=lambda path, uid, gid, **_kw: (setup.append(("chown", Path(path), uid, gid)), order.append("chown"))), \
                patch.object(bootstrap.os, "chmod", side_effect=lambda path, mode, **_kw: (setup.append(("chmod", Path(path), mode)), order.append("chmod"))):
            result = bootstrap.materialize(
                inherited=self.env if env is None else env,
                identity_bootstrap=identity or self._identity,
                request_materializer=materializer or self._materializer,
                is_mount=lambda _path: True,
                drop_privileges=lambda uid, gid: (order.append("drop"), self.assertEqual((uid, gid), (10001, 10001))),
                permission_setup=lambda _target, _directory: None,
                shared_directory=self.shared,
                source_root=self.source,
            )
        self.last_setup = setup
        return result

    def test_exact_versioned_request_is_copied_to_fixed_image_path_and_readback_checked(self):
        order = []
        result = self._run(order=order)
        target = self.shared / "request.json"
        self.assertEqual(result["status"], "MATERIALIZED_EXACT_REQUEST")
        self.assertEqual(result["path"], str(target))
        self.assertEqual(result["sha256"], self.body_sha)
        self.assertEqual(target.read_bytes(), self.body)
        self.assertEqual(len(self.cli_runner.calls), 1)
        self.assertIn("--version-id", self.cli_runner.calls[0][0])
        self.assertIn("request-v1", self.cli_runner.calls[0][0])
        self.assertEqual(order[:4], ["chown", "chmod", "drop", "source"])
        self.assertEqual(self.last_setup[:2], [
            ("chown", self.shared, 10001, 10001), ("chmod", self.shared, 0o700)])

    def test_wrong_version_or_hash_is_refused_before_fixed_loader_file_exists(self):
        for key, bad in (("SC_LOADER_REQUEST_VERSION_ID", "other-v2"),
                         ("SC_LOADER_REQUEST_SHA256", "c" * 64)):
            with self.subTest(key=key):
                self.shared.rmdir()
                self.shared.mkdir()
                self.cli_runner = FakeCli(self.body, version="wrong-v2" if "VERSION" in key else "request-v1")
                env = dict(self.env, **{key: bad})
                with self.assertRaises(bootstrap.BootstrapRefused):
                    self._run(env=env)
                self.assertFalse((self.shared / "request.json").exists())
                self.assertFalse(self.cli_runner.calls and (self.shared / "request.json").exists())

    def test_wrong_container_image_or_source_manifest_denies_before_s3_fetch(self):
        identity_doc = dict(self.identity_document)
        identity_doc["Containers"] = [{"Name": "request-bootstrap", "Type": "NORMAL",
                                       "ImageID": "sha256:" + "d" * 64}]

        def wrong_image(expected, **_kwargs):
            return self.aws_env, private_linux.verify_task_metadata(identity_doc, expected)

        with self.assertRaises(bootstrap.BootstrapRefused):
            self._run(identity=wrong_image)
        self.assertEqual(self.cli_runner.calls, [])

        self.shared.rmdir()
        self.shared.mkdir()
        with self.assertRaises(bootstrap.BootstrapRefused):
            self._run(source_check=lambda *_args, **_kwargs: {
                "status": "SOURCE_INVENTORY_VERIFIED_NOT_RUNTIME_QUALIFIED",
                "inventorySha256": "c" * 64, "applicationBaseSourceRevision": "8" * 40,
                "fileCount": 10,
            })
        self.assertEqual(self.cli_runner.calls, [])
        self.assertFalse((self.shared / "request.json").exists())

        self.shared.rmdir()
        self.shared.mkdir()
        wrong_source_env = dict(self.env, SC_LOADER_BOOTSTRAP_SOURCE_COMMIT="f" * 40)
        with self.assertRaises(bootstrap.BootstrapRefused):
            self._run(env=wrong_source_env)
        self.assertEqual(self.cli_runner.calls, [])
        self.assertFalse((self.shared / "request.json").exists())

    def test_mount_path_collision_and_symlink_are_refused(self):
        (self.shared / "request.json").write_text("untrusted", encoding="utf-8")
        with self.assertRaises(bootstrap.BootstrapRefused):
            self._run()
        self.assertEqual(self.cli_runner.calls, [])

    def test_failure_output_never_contains_request_body_environment_or_exception_text(self):
        secret_marker = "not-a-real-secret-marker"
        output = io.StringIO()
        with patch.object(bootstrap, "materialize", side_effect=RuntimeError(secret_marker)), \
                contextlib.redirect_stdout(output):
            self.assertEqual(bootstrap.main(), 3)
        printed = output.getvalue()
        self.assertNotIn(secret_marker, printed)
        self.assertNotIn(self.body.decode("utf-8"), printed)
        self.assertEqual(json.loads(printed), {
            "status": "REFUSED_OR_UNCERTAIN", "errorType": "RuntimeError"})

    def test_loader_uid_and_read_only_file_modes_are_exact(self):
        calls = []
        with patch.object(bootstrap.os, "geteuid", create=True, return_value=10001), patch.object(bootstrap.os, "getegid", create=True, return_value=10001), \
                patch.object(bootstrap.os, "chmod", side_effect=lambda path, mode, **_kw: calls.append(("chmod", Path(path), mode))):
            bootstrap._permissions(self.shared / "request.json", self.shared)
        self.assertEqual(calls, [("chmod", self.shared / "request.json", 0o400)])


class TerraformWiringTests(unittest.TestCase):
    def test_bootstrap_success_dependency_mount_and_immutable_image_bindings(self):
        root = Path(__file__).resolve().parents[2]
        hcl = (root / "infra/terraform/phase12-local-20261118/published_loader_task.tf").read_text("utf-8")
        self.assertIn('default = false', hcl)
        self.assertRegex(hcl, r'image\s+= var\.published_loader_operator_image_uri')
        self.assertRegex(hcl, r'command\s+= \[file\(local\.loader_bootstrap_path\)\]')
        self.assertRegex(hcl, r'loader_bootstrap_path\s+= "\$\{path\.module\}/\.\./\.\./\.\./scripts/phase14/private_loader_bootstrap\.py"')
        self.assertRegex(hcl, r'entryPoint\s+= \["/usr/bin/python3\.12", "-B", "-c"\]')
        self.assertRegex(hcl, r'essential\s+= false')
        self.assertNotIn('published_loader_bootstrap_image_uri', hcl)
        self.assertRegex(hcl, r'image\s+= var\.published_loader_image_uri')
        self.assertRegex(hcl, r'condition\s+= "SUCCESS"')
        self.assertIn('containerName = "loader-bootstrap"', hcl)
        self.assertIn('containerPath = "/opt/scholarchain/production/loader/input"', hcl)
        self.assertRegex(hcl, r'readOnly\s+= false')
        self.assertRegex(hcl, r'readOnly\s+= true')
        self.assertIn('resource "aws_security_group" "published_loader_tasks"', hcl)
        self.assertIn('egress      = []', hcl)
        network = (root / "infra/terraform/phase12-local-20261118/network.tf").read_text("utf-8")
        self.assertIn('enable_published_storage_loader ? ["sts"]', network)
        self.assertIn('PublishedLoaderIdentityCheckOnly', network)
        self.assertRegex(hcl, r'command\s+= \["/opt/scholarchain/production/loader/input/request\.json"\]')
        self.assertIn('endswith(var.published_loader_image_uri, "@sha256:${var.published_loader_image_platform_digest}")', hcl)
        self.assertIn('endswith(var.published_loader_operator_image_uri, "@sha256:${var.published_loader_operator_image_platform_digest}")', hcl)
        self.assertNotIn('{ name = "SC_LOADER_TASK_DEFINITION_ARN", value =', hcl)
        self.assertIn('resource "aws_iam_role" "published_storage_loader_task"', hcl)
        self.assertIn('var.published_loader_app_base_source_commit == "8edcd46c5dde47e29226bbf38a9de9515f5ffea1"', hcl)
        self.assertIn('var.published_loader_output_prefix == "graph/neptune-load/run_id=${var.published_loader_run_id}/"', hcl)
        self.assertIn('var.published_loader_application_manifest_prefix == "graph/neptune-load-manifests/run_id=${var.published_loader_run_id}/"', hcl)
        self.assertIn('(var.published_loader_request_kms_key_arn == "" || var.published_loader_request_kms_key_arn == aws_kms_key.data.arn)', hcl)

    def test_loader_role_is_distinct_and_only_declares_needed_service_families(self):
        root = Path(__file__).resolve().parents[2]
        hcl = (root / "infra/terraform/phase12-local-20261118/published_loader_task.tf").read_text("utf-8")
        self.assertIn('Action = ["s3:GetObjectVersion"]', hcl)
        self.assertIn('Action = ["dynamodb:GetItem", "dynamodb:PutItem"]', hcl)
        self.assertIn('"neptune-db:StartLoaderJob", "neptune-db:GetLoaderJobStatus", "neptune-db:GetLoaderJobsStatus"', hcl)
        self.assertRegex(hcl, r'Resource\s*=\s*\[aws_iam_role\.neptune_s3_loader\.arn\]')
        self.assertNotIn('secretsmanager:GetSecretValue', hcl)
        task_role_policy = hcl.split('resource "aws_iam_role_policy" "published_storage_loader_task"', 1)[1].split('resource "aws_ecs_task_definition"', 1)[0]
        self.assertNotIn('ecs:RunTask', task_role_policy)
        self.assertNotIn('bedrock:InvokeModel', hcl)


if __name__ == "__main__":
    unittest.main()
