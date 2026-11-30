from __future__ import annotations

import hashlib
import importlib.util
import json
import os
from pathlib import Path
import re
import shutil
import stat
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch


ROOT = Path(__file__).resolve().parents[1]


def load(name: str, path: Path):
    spec = importlib.util.spec_from_file_location(name, path)
    module = importlib.util.module_from_spec(spec)
    assert spec and spec.loader
    spec.loader.exec_module(module)
    return module


context = load("prepare_context", ROOT / "prepare_context.py")
toolcheck = load("verify_tool_closure", ROOT / "verify_tool_closure.py")
buildcheck = load("verify_build_inputs", ROOT / "verify_build_inputs.py")
d1check = load("verify_d1_request", ROOT / "verify_d1_request.py")
publisher = load("publisher_v17_contract", Path("C:/s6lc261114/target/private-loader-inventory-composition-owner-20261126-01/publisher-v17/ecr_publish_candidate.py"))
REAL_PATH_LSTAT = Path.lstat

PROJECT_ROOT = Path("C:/s6lc261114")
OPS_V5_ROOT = PROJECT_ROOT / "target/runtime-activation-successor-20261124-02/next-preflight/N/phase14-native-adapter-owner-v5-20261125-01/materialization"
OPS_V5_INVENTORY_SHA256 = "8636da923446f11730bff8e41ff34d6ddb78c413741e2dee39f0dcaf3847bf38"
OPS_V5_MANIFEST_RAW_SHA256 = "5729dadc6c2661785c932b864cbec9fe8b8870deb5724f894a7e79d73ea90189"
OPS_V6_ROOT = PROJECT_ROOT / "target/private-loader-inventory-composition-owner-20261126-01/materialization"
OPS_V6_INVENTORY_SHA256 = "844ee34909fff78bb17c8f27dac985455345751fcede9927e6bcb85f824d5dff"
OPS_V6_MANIFEST_RAW_SHA256 = "60dc7c4ce46765940c8b40c68a8744587d1aef2c0c0174cc3a4903f82cfeb376"
APP_SOURCE_REVISION = "8edcd46c5dde47e29226bbf38a9de9515f5ffea1"
APP_LOCAL_REPO_DIGEST = "scholarchain@sha256:729d7286bba8f3b21d21e619921bf7eae1b312c9a80144648090a1cded397ff8"
APP_PLATFORM_DIGEST = "dd9596a3911a34ab35caec1a71ae7d4e8be11165b5bfa3a2a66f4bc493c73bd0"


def git(root: Path, *args: str) -> str:
    env = {"PATH": os.environ.get("PATH", ""), "GIT_CONFIG_NOSYSTEM": "1", "GIT_CONFIG_GLOBAL": os.devnull,
           "GIT_AUTHOR_NAME": "Synthetic Fixture", "GIT_AUTHOR_EMAIL": "fixture@example.invalid",
           "GIT_COMMITTER_NAME": "Synthetic Fixture", "GIT_COMMITTER_EMAIL": "fixture@example.invalid",
           "GIT_TERMINAL_PROMPT": "0"}
    done = subprocess.run([shutil.which("git") or "git", "-C", str(root), *args], cwd=root, env=env,
                          stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.PIPE, check=True)
    return done.stdout.decode().strip()


def fake_elf() -> bytes:
    header = bytearray(64)
    header[:4] = b"\x7fELF"
    header[4] = 2
    header[5] = 1
    header[6] = 1
    header[18:20] = (62).to_bytes(2, "little")
    return bytes(header) + b"synthetic-fixture-only\n"


def linux_exec_mode_lstat(path: Path):
    original = REAL_PATH_LSTAT(path)
    if path.name in ("aws", "git") and stat.S_ISREG(original.st_mode):
        return os.stat_result(((original.st_mode & ~0o777) | 0o755, *original[1:]))
    return original


class ContextTests(unittest.TestCase):
    @staticmethod
    def raw_hashes(root: Path, paths: list[str]) -> dict[str, str]:
        return {name: hashlib.sha256(root.joinpath(*Path(name).parts).read_bytes()).hexdigest() for name in paths}

    def test_candidate_dockerfile_uses_finite_owned_offline_inputs(self):
        dockerfile = (ROOT / "Dockerfile").read_text(encoding="utf-8")
        ignore = (ROOT / ".dockerignore").read_text(encoding="utf-8")
        self.assertIn("COPY --chown=10001:10001 source/ /opt/scholarchain/source/", dockerfile)
        self.assertNotIn("COPY source/. /opt/scholarchain/source/", dockerfile)
        self.assertIn("RUN --network=none", dockerfile)
        self.assertIn("COPY verify_build_inputs.py /opt/operator-build/verify_build_inputs.py", dockerfile)
        self.assertIn("COPY --from=offline_verify /opt/operator-tools/aws-cli/v2/current/ /opt/aws-cli/v2/current/", dockerfile)
        self.assertIn("COPY --from=offline_verify /opt/operator-tools/git/ /opt/git/", dockerfile)
        self.assertIn("ENTRYPOINT [\"/usr/bin/python3.12\", \"-B\", \"-m\", \"scripts.phase14.private_operator_worker\"]", dockerfile)
        self.assertIn('ARG PRIVATE_OPERATOR_SOURCE_MANIFEST_SHA256', dockerfile)
        self.assertIn('io.scholarchain.operator.phase15-source-commit="${PRIVATE_OPERATOR_SOURCE_COMMIT}"', dockerfile)
        self.assertIn('io.scholarchain.operator.source-manifest-sha256="${PRIVATE_OPERATOR_SOURCE_MANIFEST_SHA256}"', dockerfile)
        self.assertIn('io.scholarchain.operator.source-content-sha256="${PRIVATE_OPERATOR_BUILD_INVENTORY_SHA256}"', dockerfile)
        self.assertTrue(ignore.startswith("**\n"))
        self.assertIn("!source/**", ignore)

    def test_docker_labels_match_actual_publisher_v3_contract_and_fail_closed(self):
        dockerfile = (ROOT / "Dockerfile").read_text(encoding="utf-8")
        release = {"sourceCommit": "a" * 40, "sourceTree": "b" * 40,
                   "phase15RuntimeSourceRevision": "a" * 40, "awsCliSha256": "c" * 64,
                   "gitSha256": "d" * 64, "baseAppImage": "local/app@sha256:" + "e" * 64}
        expected = publisher.expected_operator_labels_for_release(release)
        args = {"PRIVATE_OPERATOR_SOURCE_COMMIT": release["sourceCommit"],
                "PRIVATE_OPERATOR_SOURCE_TREE": release["sourceTree"],
                "PRIVATE_OPERATOR_SOURCE_MANIFEST_SHA256": publisher.OPERATOR_RUNTIME_V3_MANIFEST_SHA256,
                "PRIVATE_OPERATOR_BUILD_INVENTORY_SHA256": publisher.OPERATOR_RUNTIME_V3_CONTENT_SHA256,
                "PRIVATE_OPERATOR_AWS_CLI_SHA256": release["awsCliSha256"],
                "PRIVATE_OPERATOR_GIT_SHA256": release["gitSha256"],
                "PRIVATE_OPERATOR_BASE_IMAGE": release["baseAppImage"]}

        def resolve(text, values):
            block = text.split("LABEL ", 1)[1].split("\nUSER ", 1)[0]
            result = {}
            for raw in block.splitlines():
                line = raw.strip().removesuffix("\\").strip()
                if "=" not in line:
                    continue
                key, value = line.split("=", 1)
                value = value.strip().strip('"')
                value = re.sub(r"\$\{([A-Z0-9_]+)\}", lambda m: values.get(m.group(1), "<UNBOUND>"), value)
                result[key] = value
            return result

        actual = resolve(dockerfile, args)
        self.assertEqual({key: actual.get(key) for key in expected}, expected)
        missing = '      io.scholarchain.operator.source-manifest-sha256="${PRIVATE_OPERATOR_SOURCE_MANIFEST_SHA256}" \\\n'
        self.assertIn(missing, dockerfile)
        without_manifest = resolve(dockerfile.replace(missing, ""), args)
        self.assertNotEqual({key: actual.get(key) for key in expected},
                            {key: without_manifest.get(key) for key in expected})
        wrong_args = dict(args, PRIVATE_OPERATOR_SOURCE_MANIFEST_SHA256="0" * 64)
        wrong = resolve(dockerfile, wrong_args)
        self.assertNotEqual({key: actual.get(key) for key in expected},
                            {key: wrong.get(key) for key in expected})

    def test_local_qualified_app_base_reference_is_digest_bound(self):
        result = buildcheck.verify(OPS_V5_ROOT, inventory_sha256=OPS_V5_INVENTORY_SHA256,
                                   source_manifest_sha256=OPS_V5_MANIFEST_RAW_SHA256,
                                   application_source_revision=APP_SOURCE_REVISION,
                                   base_image=APP_LOCAL_REPO_DIGEST,
                                   base_platform_digest=APP_PLATFORM_DIGEST)
        self.assertEqual(result["status"], "QUALIFIED_APPLICATION_BASE_AND_BUILD_INVENTORY_BOUND_NOT_OPERATOR_QUALIFIED")
        self.assertEqual(result["applicationImagePlatformDigest"], APP_PLATFORM_DIGEST)
        with self.assertRaisesRegex(ValueError, "application_base_index_digest_mismatch"):
            buildcheck.verify(OPS_V5_ROOT, inventory_sha256=OPS_V5_INVENTORY_SHA256,
                              source_manifest_sha256=OPS_V5_MANIFEST_RAW_SHA256,
                              application_source_revision=APP_SOURCE_REVISION,
                              base_image="scholarchain@sha256:" + "0" * 64,
                              base_platform_digest=APP_PLATFORM_DIGEST)

    def test_raw_manifest_arg_binds_final_composed_inventory(self):
        result = buildcheck.verify(OPS_V6_ROOT, inventory_sha256=OPS_V6_INVENTORY_SHA256,
                                   source_manifest_sha256=OPS_V6_MANIFEST_RAW_SHA256,
                                   application_source_revision=APP_SOURCE_REVISION,
                                   base_image=APP_LOCAL_REPO_DIGEST,
                                   base_platform_digest=APP_PLATFORM_DIGEST)
        self.assertEqual(result["sourceManifestSha256"], OPS_V6_MANIFEST_RAW_SHA256)
        with self.assertRaisesRegex(ValueError, "source_manifest_raw_hash_mismatch"):
            buildcheck.verify(OPS_V6_ROOT, inventory_sha256=OPS_V6_INVENTORY_SHA256,
                              source_manifest_sha256="0" * 64,
                              application_source_revision=APP_SOURCE_REVISION,
                              base_image=APP_LOCAL_REPO_DIGEST,
                              base_platform_digest=APP_PLATFORM_DIGEST)

    def test_synthetic_d1_fixture_pure_validation_and_live_designation_refusal(self):
        sys.path.insert(0, str(PROJECT_ROOT))
        fixture = ROOT / "validation/d1-request.json"
        digest = __import__("hashlib").sha256(fixture.read_bytes()).hexdigest()
        result = d1check.validate(fixture, digest)
        self.assertEqual(result["status"], "D1_PURE_VALIDATION_PASS_NOT_EXECUTED")
        self.assertEqual(result["experimentId"], "phase15-D")
        import tempfile
        with tempfile.TemporaryDirectory() as temp:
            data = json.loads(fixture.read_text(encoding="utf-8"))
            data["designation"] = "LIVE"
            wrong = Path(temp) / "wrong.json"
            wrong.write_text(json.dumps(data, sort_keys=True, separators=(",", ":")), encoding="utf-8")
            wrong_hash = __import__("hashlib").sha256(wrong.read_bytes()).hexdigest()
            with self.assertRaisesRegex(ValueError, "d1_validation_fixture_must_be_synthetic"):
                d1check.validate(wrong, wrong_hash)

    def test_sparse_standalone_context_excludes_ignored_canary(self):
        with tempfile.TemporaryDirectory() as temp:
            base = Path(temp)
            src = base / "source-repo"
            src.mkdir()
            git(src, "init", "-q")
            git(src, "config", "core.autocrlf", "input")
            (src / ".gitignore").write_bytes(b"ignored-secret.txt\n")
            (src / "app.py").write_bytes(b"print('synthetic')\n")
            (src / "ignored-secret.txt").write_text("CANARY-NOT-TO-COPY\n", encoding="utf-8")
            git(src, "add", ".gitignore", "app.py")
            git(src, "commit", "-qm", "synthetic fixture")
            committed_blob = git(src, "rev-parse", "HEAD:app.py")
            (src / "app.py").write_bytes(b"print('synthetic')\r\n")
            git(src, "add", "app.py")
            self.assertEqual(git(src, "rev-parse", ":app.py"), committed_blob)
            self.assertEqual(git(src, "status", "--porcelain"), "")
            commit = git(src, "rev-parse", "HEAD")
            tree = git(src, "rev-parse", "HEAD^{tree}")
            out = base / "out" / "source"
            receipt = context.materialize(src, out, commit=commit, tree=tree, approved_paths=["app.py"],
                                         approved_raw_sha256=self.raw_hashes(src, ["app.py"]))
            self.assertEqual(receipt["status"], "LOCAL_CONTEXT_MATERIALIZED_NOT_IMAGE_QUALIFIED")
            self.assertEqual((out / "app.py").read_text(encoding="utf-8"), "print('synthetic')\n")
            self.assertFalse((out / "ignored-secret.txt").exists())
            self.assertFalse((out / ".git" / "objects" / "info" / "alternates").exists())
            self.assertEqual(git(out, "status", "--porcelain", "--untracked-files=normal"), "")

    def test_approved_crlf_postimage_matches_lf_git_blob_and_stays_clean(self):
        with tempfile.TemporaryDirectory() as temp:
            base = Path(temp)
            src = base / "source-repo"
            src.mkdir()
            git(src, "init", "-q")
            git(src, "config", "core.autocrlf", "input")
            (src / "app.py").write_bytes(b"print('synthetic')\n")
            git(src, "add", "app.py")
            git(src, "commit", "-qm", "synthetic LF fixture")
            commit = git(src, "rev-parse", "HEAD")
            tree = git(src, "rev-parse", "HEAD^{tree}")
            approved = b"print('synthetic')\r\n"
            (src / "app.py").write_bytes(approved)
            git(src, "add", "app.py")
            self.assertEqual(git(src, "status", "--porcelain"), "")
            out = base / "out" / "source"
            digest = hashlib.sha256(approved).hexdigest()
            receipt = context.materialize(src, out, commit=commit, tree=tree, approved_paths=["app.py"],
                                          approved_raw_sha256={"app.py": digest})
            self.assertEqual(receipt["status"], "LOCAL_CONTEXT_MATERIALIZED_NOT_IMAGE_QUALIFIED")
            self.assertEqual((out / "app.py").read_bytes(), approved)
            self.assertEqual(git(out, "config", "core.autocrlf"), "input")
            self.assertEqual(git(out, "status", "--porcelain", "--untracked-files=normal"), "")

    def test_crlf_raw_hash_mismatch_refused(self):
        with tempfile.TemporaryDirectory() as temp:
            base = Path(temp)
            src = base / "source-repo"
            src.mkdir()
            git(src, "init", "-q")
            git(src, "config", "core.autocrlf", "input")
            (src / "app.py").write_bytes(b"print('synthetic')\n")
            git(src, "add", "app.py")
            git(src, "commit", "-qm", "synthetic LF fixture")
            commit, tree = git(src, "rev-parse", "HEAD"), git(src, "rev-parse", "HEAD^{tree}")
            (src / "app.py").write_bytes(b"print('synthetic')\r\n")
            git(src, "add", "app.py")
            out = base / "out" / "source"
            with self.assertRaisesRegex(context.ContextError, "approved_raw_source_hash_mismatch"):
                context.materialize(src, out, commit=commit, tree=tree, approved_paths=["app.py"],
                                    approved_raw_sha256={"app.py": "0" * 64})
            self.assertFalse(out.exists())

    def test_crlf_raw_bytes_with_different_canonical_blob_refused(self):
        with tempfile.TemporaryDirectory() as temp:
            base = Path(temp)
            src = base / "source-repo"
            src.mkdir()
            git(src, "init", "-q")
            git(src, "config", "core.autocrlf", "input")
            (src / "app.py").write_bytes(b"print('committed')\n")
            git(src, "add", "app.py")
            git(src, "commit", "-qm", "synthetic LF fixture")
            commit, tree = git(src, "rev-parse", "HEAD"), git(src, "rev-parse", "HEAD^{tree}")
            raw = b"print('different')\r\n"
            (src / "app.py").write_bytes(raw)
            out = base / "out" / "source"
            with self.assertRaisesRegex(context.ContextError, "approved_raw_source_not_canonical_git_blob"):
                context._verify_approved_postimage("app.py", raw, hashlib.sha256(raw).hexdigest(),
                                                   "different-clean-filter-result", git(src, "rev-parse", "HEAD:app.py"))
            self.assertFalse(out.exists())

    def test_rejects_untracked_approval_path(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            root.mkdir(exist_ok=True)
            with self.assertRaisesRegex(context.ContextError, "inventory_path_escapes_context"):
                context.materialize(root, root / "out", commit="a" * 40, tree="b" * 40,
                                    approved_paths=["../escape"], approved_raw_sha256={})

    def test_alternates_detector_refuses_external_object_store(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            (root / ".git/objects/info").mkdir(parents=True)
            (root / ".git/objects/info/alternates").write_text("/outside/objects\n", encoding="utf-8")
            with self.assertRaisesRegex(context.ContextError, "git_object_alternates_forbidden"):
                context._check_no_alternates(root)


class ToolClosureTests(unittest.TestCase):
    def make_tree(self, root: Path):
        aws = root / "aws-cli/v2/current/dist/aws"
        gitbin = root / "git/bin/git"
        aws.parent.mkdir(parents=True)
        gitbin.parent.mkdir(parents=True)
        aws.write_bytes(fake_elf())
        gitbin.write_bytes(fake_elf())
        aws.chmod(0o755)
        gitbin.chmod(0o755)
        rows = []
        for name, root_rel, entry in (("aws-cli", "aws-cli", "v2/current/dist/aws"), ("git", "git", "bin/git")):
            p = root.joinpath(*Path(root_rel, entry).parts)
            rows.append({"name": name, "root": root_rel, "entrypoint": entry, "files": [
                {"path": entry, "kind": "file", "sha256": hashlib.sha256(p.read_bytes()).hexdigest(),
                 "mode": 0o755}]})
        manifest = {"schema": "scholarchain.operator-tool-closure.v1", "platform": "linux-x86_64", "tools": rows}
        raw = json.dumps(manifest, sort_keys=True, separators=(",", ":")).encode()
        mpath = root / "tool-closure.json"
        mpath.write_bytes(raw)
        return mpath, hashlib.sha256(raw).hexdigest(), hashlib.sha256(aws.read_bytes()).hexdigest(), hashlib.sha256(gitbin.read_bytes()).hexdigest()

    def test_synthetic_linux_x86_64_tool_closure_positive(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            manifest, digest, aws_hash, git_hash = self.make_tree(root)
            with patch.object(toolcheck.Path, "lstat", linux_exec_mode_lstat):
                result = toolcheck.verify(root, manifest, digest, aws_hash, git_hash)
            self.assertEqual(result["status"], "TOOL_CLOSURES_VERIFIED_NOT_RUNTIME_QUALIFIED")
            self.assertEqual(result["totalBytes"], len(fake_elf()) * 2)

    def test_rejects_extra_tool_file_and_tampered_executable(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            manifest, digest, aws_hash, git_hash = self.make_tree(root)
            (root / "aws-cli/unlisted-helper").write_text("unexpected", encoding="utf-8")
            with self.assertRaisesRegex(toolcheck.ClosureError, "tool_closure_file_set_mismatch"):
                toolcheck.verify(root, manifest, digest, aws_hash, git_hash)
            (root / "aws-cli/unlisted-helper").unlink()
            (root / "git/bin/git").write_bytes(b"changed")
            with patch.object(toolcheck.Path, "lstat", linux_exec_mode_lstat):
                with self.assertRaisesRegex(toolcheck.ClosureError, "tool_closure_regular_file_binding_mismatch"):
                    toolcheck.verify(root, manifest, digest, aws_hash, git_hash)

    def test_rejects_path_traversal_in_manifest(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            manifest, _, aws_hash, git_hash = self.make_tree(root)
            data = json.loads(manifest.read_text(encoding="utf-8"))
            data["tools"][0]["files"][0]["path"] = "../../outside"
            raw = json.dumps(data, sort_keys=True, separators=(",", ":")).encode()
            manifest.write_bytes(raw)
            with self.assertRaisesRegex(toolcheck.ClosureError, "tool_path_escape"):
                toolcheck.verify(root, manifest, hashlib.sha256(raw).hexdigest(), aws_hash, git_hash)


if __name__ == "__main__":
    unittest.main()
