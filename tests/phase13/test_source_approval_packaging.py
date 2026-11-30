"""Synthetic contract probes for Phase 13 source and approval gates.

Every repository, Git response, plan, receipt and human-signoff-shaped record in
this module is an ephemeral test fixture. None represents cloud state or actual
human approval.
"""
import hashlib
import importlib
import json
import os
from pathlib import Path
import stat
import tempfile
import unittest
from unittest import mock

from tests.phase13.test_runner_adversarial import ROOT
from scripts.phase13 import common, gates, runtime
smoke_module = importlib.import_module("scripts.phase13.smoke")
runner_module = importlib.import_module("scripts.phase13.runner")

BASE = "1dffad321f2aa1203db198e044fcec7488bd2270"
ACCOUNT = "123456789012"
PLAN_FIXTURE = Path(__file__).parent / "fixtures" / "synthetic-plan.json"


class SyntheticSourceInventoryTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory(dir=Path(__file__).parent)
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name) / "toyrepo"
        self.root.mkdir()
        files = {
            "README.md": b"toy readme\n",
            "config/app.json": b"{}\n",
            ".claude/hooks/check.sh": b"true\n",
            "datasets/sample.gz": b"synthetic compressed bytes",
            "scripts/phase13/collector.py": b"collector-v1\n",
            "tests/phase13/test_new.py": b"test-v1\n",
            "modules/core/Record.scala": b"case class Record()\n",
            "modules/hadoop/Parser.scala": b"object Parser\n",
            "modules/entity-resolution/Matcher.scala": b"object Matcher\n",
            "modules/spark/Graph.scala": b"object Graph\n",
            "modules/storage/Store.scala": b"object Store\n",
            "modules/rag/Retrieval.scala": b"object Retrieval\n",
            "modules/services/Routes.scala": b"object Routes\n",
            "infra/terraform/main.tf": b"terraform {}\n",
            "docs/agent-runs/old.txt": b"excluded history\n",
            "target/classes/ignored.class": b"excluded build output\n",
        }
        for rel, data in files.items():
            path = self.root / rel
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_bytes(data)
        self.eligible = sorted(set(files) - {"docs/agent-runs/old.txt", "target/classes/ignored.class"})
        self.tracked = ["README.md", "config/app.json", ".claude/hooks/check.sh", "datasets/sample.gz",
            "modules/core/Record.scala", "modules/hadoop/Parser.scala",
            "modules/entity-resolution/Matcher.scala", "modules/spark/Graph.scala",
            "modules/storage/Store.scala", "modules/rag/Retrieval.scala",
            "modules/services/Routes.scala", "infra/terraform/main.tf"]
        self.untracked = ["scripts/phase13/collector.py", "tests/phase13/test_new.py",
                          "docs/agent-runs/old.txt", "target/classes/ignored.class"]
        self.git = mock.patch.object(common, "_git", return_value=BASE)
        self.git.start(); self.addCleanup(self.git.stop)
        self.git_bytes = mock.patch.object(common, "_git_bytes", side_effect=self._git_bytes)
        self.git_bytes.start(); self.addCleanup(self.git_bytes.stop)
        self.root_patch = mock.patch.object(common, "ROOT", self.root)
        self.root_patch.start(); self.addCleanup(self.root_patch.stop)
        # Windows denies lstat on the drive root in this restricted runtime.
        # Preserve the production symlink/reparse checks for every component
        # within the accessible repository subtree.
        self.safe_path_patch = mock.patch.object(common, "_safe_path", side_effect=self._accessible_safe_path)
        self.safe_path_patch.start(); self.addCleanup(self.safe_path_patch.stop)

    @staticmethod
    def _accessible_safe_path(path, *, must_exist):
        absolute = Path(os.path.abspath(Path(path).expanduser()))
        repo = Path(__file__).resolve().parents[2]
        try:
            absolute.relative_to(repo)
        except ValueError:
            raise common.Failure("synthetic path escaped accessible test workspace")
        current = repo
        for part in absolute.relative_to(repo).parts:
            current = current / part
            if not current.exists():
                continue
            metadata = current.lstat()
            if stat.S_ISLNK(metadata.st_mode) or getattr(metadata, "st_file_attributes", 0) & 0x400:
                raise common.Failure("symlink or reparse point in synthetic path")
        if must_exist and not absolute.exists():
            raise common.Failure("synthetic path does not exist")
        return absolute

    def _git_bytes(self, *args):
        if args == ("ls-files", "-z"):
            return ("\0".join(self.tracked) + "\0").encode()
        if args == ("ls-files", "--others", "--exclude-standard", "-z"):
            return ("\0".join(self.untracked) + "\0").encode()
        if args == ("status", "--porcelain=v1", "--untracked-files=all", "-z"):
            return b"M README.md\0" if self.dirty else b""
        if args == ("diff", "--name-only", "-z", "HEAD", "--"):
            return b"README.md\0" if self.dirty else b""
        raise AssertionError(f"unexpected synthetic Git request: {args}")

    dirty = False

    def manifest(self, changes=None):
        rows = []
        for rel in self.eligible:
            data = (self.root / rel).read_bytes()
            rows.append({"path": rel, "bytes": len(data), "sha256": hashlib.sha256(data).hexdigest()})
        if changes:
            changes(rows)
        path = Path(self.temp.name) / "candidate.json"
        path.write_text(json.dumps({"kind": "PHASE13_CANDIDATE_MATERIALIZATION",
                                    "baseCommit": BASE, "files": rows}), encoding="utf-8")
        return path

    def test_positive_manifest_binds_full_multirole_candidate(self):
        self.dirty = True
        result = common.source_info(self.manifest())
        self.assertEqual(result["sourceCommit"], BASE)
        self.assertEqual(result["sourceKind"], "UNCOMMITTED_CANDIDATE")
        self.assertRegex(result["candidateContentSha256"], r"^[0-9a-f]{64}$")

    def test_changed_collector_new_test_configuration_and_dataset_bytes_fail(self):
        self.dirty = True
        manifest = self.manifest()
        for rel, replacement in (("scripts/phase13/collector.py", b"collector-v2\n"),
                                 ("tests/phase13/test_new.py", b"test-v2\n"),
                                 ("config/app.json", b"{\"changed\":true}\n"),
                                 ("datasets/sample.gz", b"different synthetic bytes")):
            with self.subTest(path=rel):
                target = self.root / rel
                original = target.read_bytes()
                target.write_bytes(replacement)
                with self.assertRaises(common.Failure):
                    common.source_info(manifest)
                target.write_bytes(original)

    def test_omitted_new_source_wrong_base_duplicate_and_traversal_fail(self):
        self.dirty = True
        mutations = (
            lambda rows: rows.pop(),
            lambda rows: rows.append(dict(rows[0], path="README.md")),
            lambda rows: rows.append({"path": "../../outside", "bytes": 0, "sha256": "0" * 64}),
        )
        for mutate in mutations:
            with self.subTest(mutate=mutate):
                with self.assertRaises(common.Failure):
                    common.source_info(self.manifest(mutate))
        wrong = self.manifest()
        doc = json.loads(wrong.read_text(encoding="utf-8")); doc["baseCommit"] = "2" * 40
        wrong.write_text(json.dumps(doc), encoding="utf-8")
        with self.assertRaises(common.Failure):
            common.source_info(wrong)

    def test_dirty_source_without_candidate_manifest_fails(self):
        self.dirty = True
        with self.assertRaises(common.Failure):
            common.source_info(None)


class SyntheticPlanGateTests(unittest.TestCase):
    def test_synthetic_plan_binding_and_action_summary(self):
        output = Path(tempfile.mkdtemp(dir=Path(__file__).parent)) / "summary.json"
        self.addCleanup(lambda: __import__("shutil").rmtree(output.parent))
        args = type("Args", (), {"synthetic_plan": str(PLAN_FIXTURE), "source_sha": BASE,
                                  "account": ACCOUNT, "region": "us-east-2", "output": str(output)})()
        with mock.patch.object(common, "ROOT", ROOT), \
             mock.patch.object(common, "new_output", return_value=output), \
             mock.patch.object(common, "_safe_path", side_effect=SyntheticSourceInventoryTests._accessible_safe_path):
            gates.plan(args)
        result = json.loads(output.read_text(encoding="utf-8"))
        self.assertEqual(result["kind"], "SYNTHETIC_PHASE13_PLAN")
        self.assertIn("synthetic", result["meaning"].lower())
        self.assertNotIn("savedPlan", result)
        self.assertNotIn("savedPlanSha256", result)
        self.assertNotIn("accountEvidence", result)
        summary = result["terraformPlan"]
        self.assertEqual((summary["create"], summary["change"], summary["destroy"], summary["replacement"]), (2, 1, 1, 1))
        self.assertEqual(len(summary["iamActions"]), 2)
        self.assertEqual(len(summary["statefulActions"]), 2)

    def test_plan_rejects_wrong_identity_and_missing_expected_flags(self):
        for field, value in (("source_sha", "2" * 40), ("account", "999999999999"),
                             ("region", "us-west-2")):
            args = type("Args", (), {"synthetic_plan": str(PLAN_FIXTURE), "source_sha": BASE,
                                      "account": ACCOUNT, "region": "us-east-2", "output": None})()
            setattr(args, field, value)
            with self.subTest(field=field), mock.patch.object(common, "_safe_path", side_effect=SyntheticSourceInventoryTests._accessible_safe_path), self.assertRaises(common.Failure):
                gates.plan(args)

    def test_cli_selected_environment_binds_exact_example_and_hash(self):
        for environment, relative in gates.ENVIRONMENT_TFVARS.items():
            with self.subTest(environment=environment), tempfile.TemporaryDirectory(dir=Path(__file__).parent) as temp:
                output = Path(temp) / "selected-environment.json"
                argv = ["plan", "--synthetic-plan", str(PLAN_FIXTURE),
                        "--source-sha", BASE, "--account", ACCOUNT,
                        "--region", "us-east-2", "--environment", environment,
                        "--output", str(output)]
                with mock.patch.object(common, "ROOT", ROOT), \
                     mock.patch.object(gates, "ROOT", ROOT), \
                     mock.patch.object(common, "new_output", return_value=output), \
                     mock.patch.object(common, "_safe_path", side_effect=SyntheticSourceInventoryTests._accessible_safe_path):
                    args = runner_module.parser().parse_args(argv)
                    self.assertIs(args.handler, gates.plan)
                    args.handler(args)
                result = json.loads(output.read_text(encoding="utf-8"))
                example = ROOT / relative
                self.assertEqual(result["selectedEnvironment"], environment)
                self.assertEqual(result["environmentTfvarsExample"], relative)
                self.assertEqual(result["environmentTfvarsExampleSha256"],
                                 hashlib.sha256(example.read_bytes()).hexdigest())
                self.assertEqual(result["kind"], "SYNTHETIC_PHASE13_PLAN")
                self.assertIn("synthetic", result["meaning"].lower())

    def test_cli_rejects_unknown_environment_names(self):
        for environment in ("staging", "production"):
            with self.subTest(environment=environment), self.assertRaises(SystemExit) as caught:
                runner_module.parser().parse_args(
                    ["plan", "--synthetic-plan", str(PLAN_FIXTURE), "--environment", environment])
            self.assertEqual(caught.exception.code, 2)

    def test_non_synthetic_plan_is_local_only_even_with_environment_overrides(self):
        environment = {
            "AWS_PROFILE": "synthetic-test-profile",
            "AWS_REGION": "us-east-2",
            "AWS_ACCESS_KEY_ID": "synthetic-test-value",
            "AWS_SECRET_ACCESS_KEY": "synthetic-test-value",
            "AWS_SESSION_TOKEN": "synthetic-test-value",
            "TF_IN_AUTOMATION": "1",
            "ENABLE_TF_OPERATIONS": "1",
            "READ_OPERATIONS_ONLY": "false",
        }
        argv = ["plan", "--environment", "persistent", "--source-sha", BASE,
                "--account", ACCOUNT, "--region", "us-east-2"]
        with mock.patch.dict(os.environ, environment), \
             mock.patch.object(common, "run") as child:
            args = runner_module.parser().parse_args(argv)
            with self.assertRaises(common.Failure) as caught:
                args.handler(args)
        self.assertEqual(caught.exception.code, 20)
        self.assertIn("LOCAL_ONLY", str(caught.exception))
        child.assert_not_called()


class SyntheticPlanReceiptTests(unittest.TestCase):
    def test_exact_plan_receipt_and_signoff_bindings(self):
        with tempfile.TemporaryDirectory(dir=Path(__file__).parent) as temp:
            root = Path(temp)
            values = {name: (name + " synthetic bytes\n").encode()
                      for name in ("plan", "lock", "tfvars", "backend")}
            for name, data in values.items():
                (root / name).write_bytes(data)
            hashes = {"source_sha": BASE,
                      "plan_sha256": hashlib.sha256(values["plan"]).hexdigest(),
                      "provider_lock_sha256": hashlib.sha256(values["lock"]).hexdigest(),
                      "tfvars_sha256": hashlib.sha256(values["tfvars"]).hexdigest(),
                      "backend_receipt_sha256": hashlib.sha256(values["backend"]).hexdigest()}
            receipt_fields = {"source_sha": "source_sha", "plan_sha256": "plan_sha256",
                              "provider_lock_sha256": "provider_lock_sha256",
                              "tfvars_sha256": "tfvars_sha256", "backend_receipt_sha256": "backend_receipt_sha256"}
            receipt = "\n".join(f"{field}={hashes[key]}" for field, key in receipt_fields.items())
            receipt += "\nterraform_detailed_exit=2\n"
            (root / "receipt").write_text(receipt, encoding="ascii")
            signoff = {"status": "HUMAN_APPROVED_EXACT_PLAN", **hashes}
            (root / "signoff").write_text(json.dumps(signoff), encoding="utf-8")
            args = type("Args", (), {"receipt": str(root / "receipt"), "plan": str(root / "plan"),
                                      "lock": str(root / "lock"), "tfvars": str(root / "tfvars"),
                                      "backend_receipt": str(root / "backend"), "signoff": str(root / "signoff")})()
            info = {"sourceCommit": BASE}
            # This approval-shaped object exists only in a TemporaryDirectory.
            self.assertEqual(gates._receipt_verify(args, info)["source_sha"], BASE)
            mutations = (
                lambda: (root / "plan").write_bytes(b"changed plan"),
                lambda: setattr(info, "sourceCommit", "2" * 40),
                lambda: (root / "signoff").write_text(json.dumps({**signoff, "status": "PENDING"})),
                lambda: (root / "lock").write_bytes(b"changed provider lock"),
                lambda: (root / "tfvars").write_bytes(b"changed variables"),
                lambda: (root / "backend").write_bytes(b"changed backend receipt"),
            )
            for mutate in mutations:
                with self.subTest(mutation=mutate):
                    # Rebuild pristine byte-bound files and records per probe.
                    for name, data in values.items():
                        (root / name).write_bytes(data)
                    (root / "receipt").write_text(receipt, encoding="ascii")
                    (root / "signoff").write_text(json.dumps(signoff), encoding="utf-8")
                    info = {"sourceCommit": BASE}
                    if mutate.__code__.co_firstlineno == mutations[1].__code__.co_firstlineno:
                        info["sourceCommit"] = "2" * 40
                    else:
                        mutate()
                    with self.assertRaises(Exception):
                        gates._receipt_verify(args, info)

    def test_deploy_default_refuses_even_without_cloud_capability(self):
        with mock.patch.object(common, "source_info", return_value={"sourceCommit": BASE}), \
             mock.patch.object(common, "run") as child:
            args = type("Args", (), {"check_source": False, "offline_check": False})()
            with self.assertRaises(common.Failure) as caught:
                gates.deploy(args)
            self.assertEqual(caught.exception.code, 20)
            child.assert_not_called()


class SyntheticPackagingAndSmokeTests(unittest.TestCase):
    SOURCE = {"sourceCommit": BASE, "candidateContentSha256": "a" * 64,
              "sourceKind": "UNCOMMITTED_CANDIDATE"}

    def test_missing_or_empty_bundle_fails_before_docker(self):
        required = ("target/phase4-jobs/hadoop-bundle.jar", "target/phase6-bundle/spark-bundle.jar")
        for missing in required + ("EMPTY:" + required[0], "EMPTY:" + required[1]):
            with self.subTest(artifact=missing), tempfile.TemporaryDirectory(dir=Path(__file__).parent) as temp:
                repo = Path(temp) / "repo"; out = Path(temp) / "output"
                repo.mkdir()
                for rel in required:
                    if rel == missing or "EMPTY:" + rel == missing:
                        if missing.startswith("EMPTY:"):
                            path = repo / rel; path.parent.mkdir(parents=True, exist_ok=True); path.write_bytes(b"")
                        continue
                    path = repo / rel; path.parent.mkdir(parents=True, exist_ok=True); path.write_bytes(b"synthetic jar")
                manifest = repo / "target/phase13-service/manifest.txt"
                manifest.parent.mkdir(parents=True, exist_ok=True); manifest.write_text("synthetic runtime manifest\n")
                with mock.patch.object(runtime, "ROOT", repo), \
                     mock.patch.object(runtime, "_output", return_value=out), \
                     mock.patch.object(runtime, "_source", return_value=self.SOURCE), \
                     mock.patch.object(common, "_safe_path", side_effect=SyntheticSourceInventoryTests._accessible_safe_path), \
                     mock.patch.object(runtime, "_sbt") as sbt, \
                     mock.patch.object(common, "local_docker") as docker:
                    with self.assertRaises(common.Failure):
                        runtime.package(type("Args", (), {"output": str(out), "candidate_manifest": None})())
                    sbt.assert_called_once()
                    docker.assert_not_called()

    def _package_fixture(self, *, alias_id=None, base_inspect_id=None, source_base_id=None):
        """Run the real package dispatcher against ephemeral files and synthetic Docker replies."""
        required = ("target/phase4-jobs/hadoop-bundle.jar", "target/phase6-bundle/spark-bundle.jar")
        with tempfile.TemporaryDirectory(dir=Path(__file__).parent) as temp:
            temp = Path(temp)
            repo, out = temp / "repo", temp / "output"
            repo.mkdir()
            for rel in required:
                path = repo / rel
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_bytes(b"synthetic jar bytes")
            manifest = repo / "target/phase13-service/manifest.txt"
            manifest.parent.mkdir(parents=True, exist_ok=True)
            manifest.write_text("synthetic runtime manifest\n", encoding="utf-8")

            base_id = source_base_id or runtime.EXPECTED_FIXTURE_BASE_IMAGE_ID
            expected_labels = {
                "org.opencontainers.image.revision": self.SOURCE["sourceCommit"],
                "io.scholarchain.candidate-content-sha256": self.SOURCE["candidateContentSha256"],
                "io.scholarchain.source-kind": self.SOURCE["sourceKind"],
                "io.scholarchain.runtime-kind": "local-fixture",
            }
            expected_alias = "scholarchain-phase13-fixture-base:sha256-" + base_id.removeprefix("sha256:")
            aliases = {} if alias_id is None else {expected_alias: alias_id}
            calls = []
            config_snapshots = []
            def synthetic_docker(argv, run_out, label, **kwargs):
                calls.append((list(argv), label))
                if "--config" in argv:
                    config_file = Path(argv[argv.index("--config") + 1]) / "config.json"
                    config_snapshots.append(config_file.read_text(encoding="utf-8"))
                if label == "fixture-base-inspect":
                    (run_out / f"{label}.stdout.log").write_text(
                        (base_inspect_id or base_id) + "|[]\n", encoding="utf-8")
                elif label == "fixture-base-alias-inspect-before":
                    if expected_alias not in aliases:
                        (run_out / f"{label}.stderr.log").write_text(
                            "Error: No such image: synthetic-owned-alias\n", encoding="utf-8")
                        raise common.Failure("synthetic missing alias", 1)
                    (run_out / f"{label}.stdout.log").write_text(aliases[expected_alias] + "\n", encoding="utf-8")
                elif label == "fixture-base-alias-create":
                    aliases[expected_alias] = base_id
                elif label in {"fixture-base-alias-identity-before", "fixture-base-alias-identity-after"}:
                    (run_out / f"{label}.stdout.log").write_text(aliases[expected_alias] + "\n", encoding="utf-8")
                elif label == "local-buildx-builder-inspect":
                    (run_out / f"{label}.stdout.log").write_text(
                        "Name: default\nDriver: docker\nNodes:\nName: default\nEndpoint: default\n", encoding="utf-8")
                elif label == "docker-build-local-fixture":
                    pass
                elif label == "fixture-image-identity":
                    (run_out / f"{label}.stdout.log").write_text(
                        "sha256:" + "b" * 64 + "|[]|" + json.dumps(expected_labels) + "\n", encoding="utf-8")
                else:
                    self.fail(f"unexpected synthetic Docker operation label: {label}")
                return {"exitCode": 0}

            with mock.patch.object(runtime, "ROOT", repo), \
                 mock.patch.object(runtime, "_output", return_value=out), \
                 mock.patch.object(runtime, "_source", return_value=self.SOURCE), \
                 mock.patch.object(common, "_safe_path", side_effect=SyntheticSourceInventoryTests._accessible_safe_path), \
                 mock.patch.object(runtime, "_sbt") as sbt, \
                 mock.patch.object(common, "local_docker", return_value=("docker", "default", "unix:///local/docker.sock")), \
                 mock.patch.object(common, "run", side_effect=synthetic_docker):
                error = None
                try:
                    runtime.package(type("Args", (), {"output": str(out), "candidate_manifest": None})())
                except common.Failure as exc:
                    error = exc
                sbt.assert_called_once()
            manifest_path = out / "manifest.json"
            package_manifest = json.loads(manifest_path.read_text(encoding="utf-8")) if manifest_path.is_file() else None
            if package_manifest is not None:
                package_manifest["_syntheticDockerConfigSnapshots"] = config_snapshots
            return calls, error, package_manifest

    def test_missing_owned_base_alias_is_tagged_only_after_verified_base_identity(self):
        calls, error, manifest = self._package_fixture()
        self.assertIsNone(error)
        labels = [label for _, label in calls]
        self.assertLess(labels.index("fixture-base-inspect"), labels.index("fixture-base-alias-create"))
        self.assertLess(labels.index("fixture-base-alias-create"), labels.index("docker-build-local-fixture"))
        self.assertLess(labels.index("fixture-base-alias-identity-before"), labels.index("docker-build-local-fixture"))
        inspected = next(argv for argv, label in calls if label == "fixture-base-inspect")
        tagged = next(argv for argv, label in calls if label == "fixture-base-alias-create")
        expected_id = runtime.EXPECTED_FIXTURE_BASE_IMAGE_ID
        expected_alias = "scholarchain-phase13-fixture-base:sha256-" + expected_id.removeprefix("sha256:")
        self.assertIn(runtime.FIXTURE_BASE, inspected)
        self.assertEqual(tagged[-2:], [expected_id, expected_alias])
        build = next(argv for argv, label in calls if label == "docker-build-local-fixture")
        self.assertIn("--network=none", build)
        self.assertIn("--pull=false", build)
        self.assertIn("--load", build)
        self.assertIn("LOCAL_FIXTURE_BASE=" + expected_alias, build)
        self.assertNotIn(expected_id, build)
        self.assertFalse(any(any(word in {"push", "login", "pull"} or "remote" in word.lower() for word in argv)
                             for argv, _ in calls))
        self.assertIsNotNone(manifest)
        self.assertEqual(manifest["serviceImage"]["actualBaseImageId"], expected_id)
        self.assertEqual(manifest["serviceImage"]["baseAliasImageIdBeforeBuild"], expected_id)
        self.assertEqual(manifest["serviceImage"]["baseAliasImageIdAfterBuild"], expected_id)
        for index, (argv, _) in enumerate(calls):
            self.assertIn("--config", argv)
            config = json.loads(manifest["_syntheticDockerConfigSnapshots"][index])
            self.assertEqual(config.get("auths"), {})
            self.assertNotIn("credsStore", config)
            self.assertNotIn("credHelpers", config)
            self.assertIn("--host", argv)
            self.assertEqual(argv[argv.index("--host") + 1], "unix:///local/docker.sock")

    def test_preexisting_owned_alias_with_wrong_id_fails_without_overwrite_or_build(self):
        calls, error, _ = self._package_fixture(alias_id="sha256:" + "c" * 64)
        self.assertIsNotNone(error)
        labels = [label for _, label in calls]
        self.assertIn("fixture-base-alias-inspect-before", labels)
        self.assertNotIn("fixture-base-alias-create", labels)
        self.assertNotIn("docker-build-local-fixture", labels)

    def test_base_source_identity_mismatch_fails_before_alias_tag_or_build(self):
        calls, error, _ = self._package_fixture(source_base_id=runtime.EXPECTED_FIXTURE_BASE_IMAGE_ID,
            base_inspect_id="sha256:" + "e" * 64)
        self.assertIsNotNone(error)
        labels = [label for _, label in calls]
        self.assertEqual(labels, ["fixture-base-inspect"])
        self.assertNotIn("docker-build-local-fixture", labels)

    def test_smoke_refuses_mismatched_source_label_before_container_create(self):
        source = dict(self.SOURCE)
        args = type("Args", (), {"output": "synthetic-output", "candidate_manifest": "synthetic-manifest",
                                  "image": "synthetic:tag", "endpoint": None})()
        calls = []
        def fake_run(argv, *unused, **kwargs):
            calls.append(argv)
            out = Path(unused[0])
            (out / "smoke-image-inspect.stdout.log").write_text("sha256:" + "1" * 64 +
                '|["java","LocalServiceMain","--mode local-fixture"]|{"org.opencontainers.image.revision":"' +
                "2" * 40 + '"}', encoding="utf-8")
            return {"exitCode": 0}
        with mock.patch.object(smoke_module, "_runtime", return_value=(common, runtime)), \
             mock.patch.object(common, "source_info", return_value=source), \
             mock.patch.object(common, "local_docker", return_value="docker"), \
             mock.patch.object(common, "run", side_effect=fake_run):
            # The synthetic image advertises an accepted entrypoint and a mismatched
            # source revision label; the guard must stop before create.
            with tempfile.TemporaryDirectory(dir=Path(__file__).parent) as temp:
                out = Path(temp) / "out"
                with mock.patch.object(runtime, "_output", return_value=out):
                    with self.assertRaises(common.Failure):
                        smoke_module.smoke(args)
        self.assertEqual(len(calls), 1)
        self.assertIn("inspect", calls[0])
        for field in ("source_sha", "account", "region"):
            args = type("Args", (), {"synthetic_plan": str(PLAN_FIXTURE), "source_sha": BASE,
                                      "account": ACCOUNT, "region": "us-east-2", "output": None})()
            setattr(args, field, None)
            with self.subTest(missing=field), mock.patch.object(common, "_safe_path", side_effect=SyntheticSourceInventoryTests._accessible_safe_path), self.assertRaises(common.Failure):
                gates.plan(args)


if __name__ == "__main__":
    unittest.main()
