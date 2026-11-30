"""Offline Git integration tests for strict Phase 6 publisher provenance.

Every Git child made here is synthetic and lives in a disposable temporary
clone. AWS is replaced only at the publisher's aws_call/aws_json boundary.
"""
from __future__ import annotations

import contextlib
import hashlib
import io
import json
import os
from pathlib import Path
import shutil
import subprocess
import tempfile
import unittest

SOURCE_ROOT_ENV = "SCHOLARCHAIN_PROVENANCE_TEST_SOURCE_ROOT"
VARIANT_SELECTOR_ENV = "SCHOLARCHAIN_PROVENANCE_TEST_VARIANT"
SOURCE_ATTACK_VARIANTS = (
    "modified-legacy-manifest", "extra-successor-path", "missing-successor-path",
    "unsupported-successor-schema", "successor-blob-substitution",
    "successor-mode-substitution", "wrong-parent", "assume-unchanged-overlay",
    "skip-worktree-overlay",
)
EXECUTE_ATTACK_VARIANTS = (
    "modified-history-overlay", "extra-path", "missing-path", "unsupported-schema",
    "wrong-blob", "wrong-mode", "wrong-parent", "assume-unchanged-overlay",
    "skip-worktree-overlay",
)
VALID_VARIANT_SELECTORS = {"all"} | {f"source:{name}" for name in SOURCE_ATTACK_VARIANTS} | {
    "execute:base", *(f"execute:{name}" for name in EXECUTE_ATTACK_VARIANTS)
}


def selected_attack_rows(group: str, rows: list[tuple]):
    selector = os.environ.get(VARIANT_SELECTOR_ENV, "all")
    if selector == "all":
        return rows
    if selector == f"{group}:base":
        return []
    prefix = f"{group}:"
    if not selector.startswith(prefix):
        raise RuntimeError(f"{VARIANT_SELECTOR_ENV} is for a different attack group: {selector}")
    selected_name = selector[len(prefix):]
    selected = [row for row in rows if row[0] == selected_name]
    if not selected:
        raise RuntimeError(f"{VARIANT_SELECTOR_ENV} selects no {group} attack: {selector}")
    return selected


def selected_source_root() -> Path:
    configured = os.environ.get(SOURCE_ROOT_ENV)
    source = Path(configured) if configured is not None else Path(__file__).resolve().parents[3]
    if not source.is_absolute():
        raise RuntimeError(f"{SOURCE_ROOT_ENV} must be an absolute path")
    source = source.resolve()
    if not source.is_dir():
        raise RuntimeError(f"{SOURCE_ROOT_ENV} must name an existing directory: {source}")
    return source


SOURCE = selected_source_root()
PUBLISHER_REL = Path("scripts/phase6/emr/ohio-candidate-20261112/bootstrap_repair_publication.py")
FEATURE_TEST_REL = Path("scripts/phase6/emr/ohio-candidate-20261112/test_bootstrap_repair_publication.py")
MANIFEST_REL = Path("docs/agent-runs/phase-06/publisher-provenance-20261113/commit-manifest.json")
BINDING_REL = Path("docs/agent-runs/phase-06/publisher-provenance-20261113/execution-source-binding.json")
MANIFEST = SOURCE / MANIFEST_REL
BINDING = Path(r"C:\Users\shaza\AppData\Local\Temp\s6provenance1\complete-commit-path-binding.json")
HISTORICAL_BINDING = Path(r"C:\Users\shaza\AppData\Local\ScholarChainReviewer-Phase6-20261112\emr-repair-proposal-20261113\complete-commit-path-binding.json")
BASE_LEDGER = Path(r"C:\Users\shaza\AppData\Local\Temp\s6provenance1\accepted-inputs\immutable-freeze-ledger.json")
REAL_CLONE = Path(r"C:\Users\shaza\AppData\Local\Temp\s6-emr-repair-source-20261113")
BASE_COMMIT = "6263198cdfdb3acfbe6e8893c485f36e514ed102"
BASE_TREE = "ce7b141868fb9f5efcf59fff1023ebfff34dcffd"
HISTORICAL_MANIFEST_SHA = "517f2e496e8f566ad266179509deae32c9246693e207b77e2aefe30ed455f66e"
HISTORICAL_BINDING_SHA = "d79f35fd5cbecca43dc27929b227797d95174155582c6ee0112eab4f8c043464"
PYTHON = Path(r"C:\Program Files\Python314\python.exe")
GIT = Path(r"C:\Program Files\Git\cmd\git.exe")
REPORT = Path(r"C:\Users\shaza\AppData\Local\Temp\s6provenance1\independent-contract-test-report.json")
REPORT_ENV = "SCHOLARCHAIN_PROVENANCE_TEST_REPORT"


def selected_report_path() -> Path:
    configured = os.environ.get(REPORT_ENV)
    report = Path(configured) if configured is not None else REPORT
    if not report.is_absolute():
        raise RuntimeError(f"{REPORT_ENV} must be an absolute path")
    report = report.resolve()
    if report.exists() or report.is_symlink():
        raise RuntimeError(f"refusing to overwrite existing report: {report}")
    return report


def sha(raw: bytes) -> str:
    return hashlib.sha256(raw).hexdigest()


def git(root: Path, env: dict[str, str], *args: str) -> str:
    command = [str(GIT), "-C", str(root), *args]
    p = subprocess.run(command, env=env, capture_output=True, text=True, check=False)
    _record_git(env, command, p)
    if p.returncode:
        raise RuntimeError(f"Git command failed ({p.returncode}): {command!r}\nstdout={p.stdout}\nstderr={p.stderr}")
    return p.stdout.strip()


def _record_git(env: dict[str, str], command: list[str], result: subprocess.CompletedProcess[str]) -> None:
    log_dir = Path(env["SCHOLARCHAIN_PROVENANCE_TEST_LOG_DIR"])
    log_dir.mkdir(parents=True, exist_ok=True)
    index_path = log_dir / "git-command-index.txt"
    index = int(index_path.read_text(encoding="ascii")) + 1 if index_path.exists() else 1
    index_path.write_text(str(index), encoding="ascii")
    stem = log_dir / f"git-{index:04d}"
    Path(str(stem) + ".command.json").write_text(json.dumps(command, indent=2) + "\n", encoding="utf-8")
    Path(str(stem) + ".stdout.log").write_text(result.stdout or "", encoding="utf-8")
    Path(str(stem) + ".stderr.log").write_text(result.stderr or "", encoding="utf-8")
    Path(str(stem) + ".exit.txt").write_text(str(result.returncode) + "\n", encoding="ascii")


def make_env(home: Path) -> dict[str, str]:
    env = {k: v for k, v in os.environ.items()
           if not (k.startswith("GIT_") or k.startswith("AWS_") or k in {"HOME", "USERPROFILE"})}
    empty_cfg = home / "empty.gitconfig"
    empty_cfg.write_text("", encoding="ascii")
    hooks = home / "disabled-hooks"
    hooks.mkdir()
    env.update({"GIT_CONFIG_NOSYSTEM": "1", "GIT_CONFIG_GLOBAL": str(empty_cfg),
                "HOME": str(home), "USERPROFILE": str(home), "GIT_TERMINAL_PROMPT": "0",
                "GIT_CONFIG_COUNT": "2", "GIT_CONFIG_KEY_0": "core.longpaths", "GIT_CONFIG_VALUE_0": "true",
                "GIT_CONFIG_KEY_1": "core.autocrlf", "GIT_CONFIG_VALUE_1": "false",
                "GIT_AUTHOR_NAME": "Synthetic Phase 6 Test", "GIT_AUTHOR_EMAIL": "synthetic@example.invalid",
                "GIT_COMMITTER_NAME": "Synthetic Phase 6 Test", "GIT_COMMITTER_EMAIL": "synthetic@example.invalid",
                "PYTHONDONTWRITEBYTECODE": "1", "PYTHONNOUSERSITE": "1"})
    return env


class OfflineGitFixture:
    """A disposable synthetic successor commit extending real accepted 626 history."""
    def __init__(self, work: Path, *, log_dir: Path, wrong_parent: bool = False, omit_paths=(), extra_path: bool = False,
                 bad_successor_schema: bool = False, bad_payload_mode: bool = False, bad_payload_blob: bool = False,
                 mutate_historical: bool = False, hidden_index_flag: str | None = None):
        self.work = work
        self.root = work / "synthetic-source"
        self.home = work / "git-home"
        self.work.mkdir(parents=True, exist_ok=True)
        self.home.mkdir()
        self.env = make_env(self.home)
        self.env["SCHOLARCHAIN_PROVENANCE_TEST_LOG_DIR"] = str(log_dir)
        self.root.mkdir()
        git_parent = REAL_CLONE
        self._run([str(GIT), "clone", "--quiet", "--shared", "--no-checkout", str(git_parent), str(self.root)])
        git(self.root, self.env, "checkout", "--quiet", BASE_COMMIT)
        if wrong_parent:
            git(self.root, self.env, "-c", "commit.gpgSign=false", "commit", "--allow-empty", "--no-gpg-sign",
                "-m", "SYNTHETIC wrong-parent fixture base")
        self.manifest_doc = json.loads(MANIFEST.read_text(encoding="utf-8"))
        # Copy the exact production payload whose bytes are bound by the real
        # proposal manifest. No test or hand-built replacement payload enters.
        payload = [row["path"] for row in self.manifest_doc["files"]]
        if set(payload) != {"scripts/phase6/emr/ohio-candidate-20261112/bootstrap_repair_publication.py",
                            "scripts/phase6/emr/ohio-candidate-20261112/test_bootstrap_repair_publication.py",
                            "tests/phase6/publisher-provenance-20261113/test_publisher_provenance_integration.py",
                            "docs/agent-runs/phase-06/publisher-provenance-20261113/execution-source-binding.json",
                            "docs/agent-runs/phase-06/publisher-provenance-20261113/repair-summary.md"}:
            raise AssertionError(f"unexpected producer payload path set: {payload!r}")
        for rel in payload:
            if rel in omit_paths:
                continue
            src = SOURCE / Path(rel)
            dst = self.root / Path(rel)
            dst.parent.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(src, dst)
        if bad_successor_schema:
            self.manifest_doc["schemaVersion"] = 2
        if bad_payload_mode or bad_payload_blob:
            row = next(row for row in self.manifest_doc["files"] if row["path"] == PUBLISHER_REL.as_posix())
            if bad_payload_mode:
                row["mode"] = "100755" if row["mode"] == "100644" else "100644"
            if bad_payload_blob:
                row["gitObjectId"] = "0" * 40
        manifest_dst = self.root / MANIFEST_REL
        manifest_dst.parent.mkdir(parents=True, exist_ok=True)
        if bad_successor_schema or bad_payload_mode or bad_payload_blob:
            manifest_dst.write_text(json.dumps(self.manifest_doc, sort_keys=True, indent=2) + "\n", encoding="utf-8")
        else:
            shutil.copyfile(MANIFEST, manifest_dst)
        self.binding_doc = json.loads(BINDING.read_text(encoding="utf-8"))
        if bad_payload_mode or bad_payload_blob:
            row = next(row for row in self.binding_doc["files"] if row["path"] == PUBLISHER_REL.as_posix())
            if bad_payload_mode:
                row["mode"] = "100755" if row["mode"] == "100644" else "100644"
            if bad_payload_blob:
                row["gitObjectId"] = "0" * 40
        self.binding_path = work / "successor-binding.json"
        if bad_successor_schema or bad_payload_mode or bad_payload_blob:
            manifest_raw = manifest_dst.read_bytes()
            manifest_proof = next(row for row in self.binding_doc["files"] if row["path"] == MANIFEST_REL.as_posix())
            manifest_proof.update({"bytes": len(manifest_raw), "sha256": sha(manifest_raw),
                                   "gitObjectId": hashlib.sha1(b"blob " + str(len(manifest_raw)).encode() + b"\0" + manifest_raw).hexdigest()})
            self.binding_path.write_text(json.dumps(self.binding_doc, sort_keys=True, indent=2) + "\n", encoding="utf-8")
        else:
            shutil.copyfile(BINDING, self.binding_path)
        if mutate_historical:
            historical = self.root / "docs/agent-runs/phase-06/emr-repair-20261113/commit-manifest.json"
            historical.write_bytes(historical.read_bytes() + b"\n")
        extra = []
        if extra_path:
            extra_file = self.root / "synthetic-extra-path.txt"
            extra_file.write_text("extra synthetic commit path\n", encoding="utf-8")
            extra = ["synthetic-extra-path.txt"]
        git(self.root, self.env, "-c", f"core.hooksPath={self.home / 'disabled-hooks'}", "switch", "-c", self.manifest_doc["branch"])
        changes = [rel for rel in payload if rel not in omit_paths] + [MANIFEST_REL.as_posix()] + extra
        git(self.root, self.env, "add", "--", *changes)
        git(self.root, self.env, "-c", "commit.gpgSign=false", "-c", f"core.hooksPath={self.home / 'disabled-hooks'}",
            "commit", "--no-gpg-sign", "-m", self.manifest_doc["commitMessage"])
        self.commit = git(self.root, self.env, "rev-parse", "HEAD")
        self.tree = git(self.root, self.env, "rev-parse", "HEAD^{tree}")
        self.asserted_parent = git(self.root, self.env, "rev-parse", "HEAD^")
        if hidden_index_flag:
            worktree_file = self.root / FEATURE_TEST_REL
            worktree_file.write_bytes(worktree_file.read_bytes() + b"\n# synthetic worktree overlay\n")
            git(self.root, self.env, "update-index", f"--{hidden_index_flag}", "--", FEATURE_TEST_REL.as_posix())
        if not mutate_historical and git(self.root, self.env, "status", "--porcelain=v1", "--untracked-files=all", "--ignored=matching"):
            raise AssertionError("synthetic fixture source is not clean")

    def _run(self, command: list[str]) -> subprocess.CompletedProcess[str]:
        result = subprocess.run(command, env=self.env, capture_output=True, text=True, check=False)
        _record_git(self.env, command, result)
        if result.returncode:
            raise RuntimeError(f"Git command failed ({result.returncode}): {command!r}\nstdout={result.stdout}\nstderr={result.stderr}")
        return result


def load_module(path: Path):
    import importlib.util
    spec = importlib.util.spec_from_file_location("synthetic_fixture_publisher", path)
    if spec is None or spec.loader is None:
        raise RuntimeError("cannot load publisher from synthetic fixture")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


class SyntheticAwsBoundary:
    """Small deterministic fake for only aws_call/aws_json, never the transaction."""
    def __init__(self, publisher, inputs, ledger):
        self.publisher = publisher
        self.inputs = inputs
        self.ledger = ledger
        self.calls: list[tuple[str, ...]] = []
        self.policy = inputs["beforePolicy"]
        self.version = "SYNTHETIC-fixture-version-v1"

    def aws_json(self, _exe, _env, *argv, deadline=None):
        call = tuple(argv); self.calls.append(call)
        p = self.publisher
        if call[:2] == ("sts", "get-caller-identity"):
            return {"Account": p.ACCOUNT, "Arn": f"arn:aws:sts::{p.ACCOUNT}:assumed-role/AccountFullAccessRole/SYNTHETIC", "UserId": "SYNTHETICROLE:SYNTHETIC"}
        if call[:2] == ("iam", "get-role"):
            return {"Role": {"Arn": p.ROLE_ARN, "RoleId": "SYNTHETICROLE"}}
        if call[:2] == ("s3api", "get-bucket-location"):
            return {"LocationConstraint": p.REGION}
        if call[:2] == ("s3api", "get-bucket-versioning"):
            return {"Status": "Enabled"}
        if call[:2] == ("s3api", "get-bucket-encryption"):
            return {"ServerSideEncryptionConfiguration": {"Rules": [{"ApplyServerSideEncryptionByDefault": {"SSEAlgorithm": "AES256"}}]}}
        if call[:2] == ("s3api", "get-public-access-block"):
            return {"PublicAccessBlockConfiguration": {"BlockPublicAcls": True, "IgnorePublicAcls": True, "BlockPublicPolicy": True, "RestrictPublicBuckets": True}}
        if call[:2] == ("s3api", "get-bucket-policy"):
            return {"Policy": json.dumps(self.policy, sort_keys=True, separators=(",", ":"))}
        if call[:2] == ("s3api", "list-object-versions"):
            prefix = call[call.index("--prefix") + 1]
            if "/repairs/" in prefix:
                return {"Versions": [], "DeleteMarkers": [], "IsTruncated": False}
            rows = [row for row in self.ledger["Versions"] if row["Key"].startswith(prefix)]
            markers = [row for row in self.ledger.get("DeleteMarkers", []) if row["Key"].startswith(prefix)]
            return {"Versions": rows, "DeleteMarkers": markers, "IsTruncated": False}
        raise AssertionError(f"unexpected synthetic AWS JSON boundary call: {call}")

    def aws_call(self, _exe, _env, *argv, timeout=120, deadline=None):
        call = tuple(argv); self.calls.append(call)
        p = self.publisher
        if call[:2] == ("s3api", "get-bucket-lifecycle-configuration"):
            return p.subprocess.CompletedProcess(call, 1, "", "NoSuchLifecycleConfiguration")
        if call[:2] == ("s3api", "put-object"):
            return p.subprocess.CompletedProcess(call, 0, json.dumps({"VersionId": self.version, "ETag": "SYNTHETIC-etag"}), "")
        if call[:2] == ("s3api", "get-object"):
            Path(call[-1]).write_bytes(self.inputs["sourceBytes"])
            return p.subprocess.CompletedProcess(call, 0, json.dumps({"VersionId": self.version}), "")
        if call[:2] == ("s3api", "put-bucket-policy"):
            path_arg = next(x for x in call if x.startswith("file://"))
            self.policy = json.loads(Path(path_arg[len("file://"):]).read_text(encoding="utf-8"))
            return p.subprocess.CompletedProcess(call, 0, "{}", "")
        raise AssertionError(f"unexpected synthetic AWS boundary call: {call}")


class PublisherProvenanceIntegrationTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        selector = os.environ.get(VARIANT_SELECTOR_ENV, "all")
        if selector not in VALID_VARIANT_SELECTORS:
            raise RuntimeError(f"unknown {VARIANT_SELECTOR_ENV} value: {selector}")
        cls.variant_selector = selector
        cls.report_path = selected_report_path()
        for path in (PYTHON, GIT, REAL_CLONE, MANIFEST, BINDING, HISTORICAL_BINDING):
            if not path.exists():
                raise RuntimeError(f"required authorized source artifact is missing: {path}")
        if sha((SOURCE / MANIFEST_REL).read_bytes()) == "":
            raise AssertionError("unreachable digest check")
        cls.report_dir = Path(tempfile.mkdtemp(prefix="s6provenance1-logs-"))
        cls.records = []

    @classmethod
    def tearDownClass(cls):
        cls.report_path.parent.mkdir(parents=True, exist_ok=True)
        report = {"suite": cls.__name__, "fixtureCommits": [r["fixtureCommit"] for r in cls.records if r.get("fixtureCommit")],
                  "inputSourceRoot": str(SOURCE),
                  "selectedVariant": cls.variant_selector,
                  "effectiveInput": {"sourceRoot": str(SOURCE), "variantSelector": cls.variant_selector},
                  "reportPath": str(cls.report_path),
                  "syntheticOnly": True, "awsBoundary": "aws_call/aws_json deterministic fakes only",
                  "cases": cls.records}
        with cls.report_path.open("x", encoding="utf-8") as stream:
            stream.write(json.dumps(report, indent=2, sort_keys=True) + "\n")

    def setUp(self):
        short_temp = Path(r"C:\p")
        short_temp.mkdir(exist_ok=True)
        self.temp = tempfile.TemporaryDirectory(prefix="t-", dir=short_temp)
        self.addCleanup(self.temp.cleanup)
        self.work = Path(self.temp.name)
        selector = self.__class__.variant_selector
        self.selected_group, self.selected_name = (selector.split(":", 1) if selector != "all" else (None, None))
        fixture_options = {}
        if selector.startswith("source:"):
            cases = {
                "modified-legacy-manifest": {"mutate_historical": True}, "extra-successor-path": {"extra_path": True},
                "missing-successor-path": {"omit_paths": (FEATURE_TEST_REL.as_posix(),)}, "unsupported-successor-schema": {"bad_successor_schema": True},
                "successor-blob-substitution": {"bad_payload_blob": True}, "successor-mode-substitution": {"bad_payload_mode": True},
                "wrong-parent": {"wrong_parent": True}, "assume-unchanged-overlay": {"hidden_index_flag": "assume-unchanged"},
                "skip-worktree-overlay": {"hidden_index_flag": "skip-worktree"},
            }
            fixture_options = cases[self.selected_name]
        elif selector.startswith("execute:") and self.selected_name not in ("base",):
            cases = {
                "modified-history-overlay": {"mutate_historical": True}, "extra-path": {"extra_path": True},
                "missing-path": {"omit_paths": (FEATURE_TEST_REL.as_posix(),)}, "unsupported-schema": {"bad_successor_schema": True},
                "wrong-blob": {"bad_payload_blob": True}, "wrong-mode": {"bad_payload_mode": True},
                "wrong-parent": {"wrong_parent": True}, "assume-unchanged-overlay": {"hidden_index_flag": "assume-unchanged"},
                "skip-worktree-overlay": {"hidden_index_flag": "skip-worktree"},
            }
            fixture_options = cases[self.selected_name]
        self.fixture = OfflineGitFixture(self.work, log_dir=self.report_dir, **fixture_options)
        if self.selected_group == "source" and self._testMethodName != "test_modified_legacy_manifest_and_successor_git_pathset_schema_blob_and_parent_are_rejected":
            self.skipTest("selector targets source attack method")
        if self.selected_group == "execute" and self._testMethodName not in ("test_execute_entrypoint_reaches_actual_transaction_using_only_synthetic_aws_boundary", "test_execute_entrypoint_rejects_provenance_attacks_before_any_aws_call"):
            self.skipTest("selector targets execute entrypoint method")
        if self.selected_group == "execute" and self.selected_name != "base" and self._testMethodName == "test_execute_entrypoint_reaches_actual_transaction_using_only_synthetic_aws_boundary":
            self.skipTest("selector targets execute attack variant")
        if self.selected_group == "execute" and self.selected_name == "base" and self._testMethodName == "test_execute_entrypoint_reaches_actual_transaction_using_only_synthetic_aws_boundary":
            self.skipTest("base selector runs pre-loop rejection checks only")
        self.publisher = load_module(self.fixture.root / PUBLISHER_REL)
        self.record = {"fixtureCommit": self.fixture.commit, "fixtureCommitType": "SYNTHETIC disposable Git child of accepted 626 history", "result": "pending",
                       "selectedVariant": self.__class__.variant_selector,
                       "effectiveInput": {"sourceRoot": str(SOURCE), "variantSelector": self.__class__.variant_selector},
                       "reportPath": str(self.__class__.report_path)}

    def tearDown(self):
        self.record.setdefault("test", self.id())
        self.__class__.records.append(self.record)

    def cli_args(self, *, commit=None, tree=None, manifest_sha=None, binding_sha=None, historical_sha=HISTORICAL_BINDING_SHA):
        return ["--source-root", str(self.fixture.root), "--validate-source-only",
                "--source-commit", commit or self.fixture.commit, "--source-tree", tree or self.fixture.tree,
                "--commit-manifest", str(self.fixture.root / MANIFEST_REL), "--commit-manifest-sha256", manifest_sha or sha((self.fixture.root / MANIFEST_REL).read_bytes()),
                "--source-binding", str(self.fixture.binding_path), "--source-binding-sha256", binding_sha or sha(self.fixture.binding_path.read_bytes()),
                "--historical-binding", str(HISTORICAL_BINDING), "--historical-binding-sha256", historical_sha]

    def invoke_source_only(self, name: str, **kwargs):
        args = self.cli_args(**kwargs)
        command = [str(PYTHON), "-B", str(self.fixture.root / PUBLISHER_REL), *args]
        env = dict(self.fixture.env)
        env["GIT_OPTIONAL_LOCKS"] = "0"
        result = subprocess.run(command, cwd=self.fixture.root, env=env, capture_output=True, text=True)
        stem = self.report_dir / f"{self.id().split('.')[-1]}-{name}"
        (Path(str(stem) + ".command.json")).write_text(json.dumps(command, indent=2) + "\n", encoding="utf-8")
        Path(str(stem) + ".stdout.log").write_text(result.stdout, encoding="utf-8")
        Path(str(stem) + ".stderr.log").write_text(result.stderr, encoding="utf-8")
        Path(str(stem) + ".exit.txt").write_text(str(result.returncode) + "\n", encoding="ascii")
        self.record.setdefault("invocations", []).append({"name": name, "exit": result.returncode, "stdout": str(stem) + ".stdout.log",
                                                           "stderr": str(stem) + ".stderr.log", "command": str(stem) + ".command.json"})
        return result

    def save_main_invocation(self, name: str, args: list[str], code: int, stdout: str, stderr: str):
        stem = self.report_dir / f"{self.id().split('.')[-1]}-{name}"
        command = [str(PYTHON), "-B", str(self.fixture.root / PUBLISHER_REL), *args, "<AWS boundary patched in-process>"]
        (Path(str(stem) + ".command.json")).write_text(json.dumps(command, indent=2) + "\n", encoding="utf-8")
        Path(str(stem) + ".stdout.log").write_text(stdout, encoding="utf-8")
        Path(str(stem) + ".stderr.log").write_text(stderr, encoding="utf-8")
        Path(str(stem) + ".exit.txt").write_text(str(code) + "\n", encoding="ascii")
        self.record.setdefault("invocations", []).append({"name": name, "exit": code, "stdout": str(stem) + ".stdout.log",
                                                           "stderr": str(stem) + ".stderr.log", "command": str(stem) + ".command.json"})

    def test_actual_legacy_manifest_and_binding_plus_exact_synthetic_child_are_accepted(self):
        legacy = json.loads((self.fixture.root / "docs/agent-runs/phase-06/emr-repair-20261113/commit-manifest.json").read_text(encoding="utf-8"))
        self.assertNotIn("schemaVersion", legacy)
        self.assertEqual(sha((self.fixture.root / "docs/agent-runs/phase-06/emr-repair-20261113/commit-manifest.json").read_bytes()), HISTORICAL_MANIFEST_SHA)
        self.assertEqual(sha(HISTORICAL_BINDING.read_bytes()), HISTORICAL_BINDING_SHA)
        result = self.invoke_source_only("positive-exact-child")
        self.assertEqual(result.returncode, 0, result.stderr)
        output = json.loads(result.stdout)
        self.assertEqual(output["status"], "OFFLINE_SOURCE_VALIDATED_NOT_EXECUTION_APPROVAL")
        self.assertEqual(output["sourceCommit"], self.fixture.commit)
        self.assertEqual(output["sourceTree"], self.fixture.tree)
        self.assertEqual(output["awsCalls"], 0)
        self.record["result"] = "PASS exact actual legacy predecessor + exact producer successor artifacts"

    def test_commit_tree_binding_and_historical_binding_substitutions_fail_before_any_aws(self):
        scenarios = [
            ("wrong-commit", {"commit": "f" * 40}, "actual source HEAD/tree/base parent"),
            ("wrong-tree", {"tree": "e" * 40}, "actual source HEAD/tree/base parent"),
            ("wrong-successor-binding-digest", {"binding_sha": "0" * 64}, "successor binding bytes differ"),
            ("wrong-manifest-digest", {"manifest_sha": "0" * 64}, "successor manifest bytes differ"),
            ("wrong-historical-binding-digest", {"historical_sha": "0" * 64}, "historical binding SHA-256 differs"),
        ]
        for name, kwargs, expected in scenarios:
            with self.subTest(name=name):
                result = self.invoke_source_only(name, **kwargs)
                self.assertEqual(result.returncode, 2, result.stdout)
                self.assertIn(expected, result.stderr)
        self.record["result"] = "PASS all mismatched source arguments/bindings rejected by production CLI; AWS calls structurally impossible in source-only mode"

    def test_modified_legacy_manifest_and_successor_git_pathset_schema_blob_and_parent_are_rejected(self):
        cases = [
            ("modified-legacy-manifest", {"mutate_historical": True}, "actual source HEAD/tree/base parent"),
            ("extra-successor-path", {"extra_path": True}, "actual commit path set differs from complete binding"),
            ("missing-successor-path", {"omit_paths": (FEATURE_TEST_REL.as_posix(),)}, "actual commit path set differs from complete binding"),
            ("unsupported-successor-schema", {"bad_successor_schema": True}, "commit manifest branch/message/exclusions/count differ"),
            ("successor-blob-substitution", {"bad_payload_blob": True}, "bound commit bytes/Git mode/blob differ"),
            ("successor-mode-substitution", {"bad_payload_mode": True}, "bound commit bytes/Git mode/blob differ"),
            ("wrong-parent", {"wrong_parent": True}, "actual source HEAD/tree/base parent"),
            ("assume-unchanged-overlay", {"hidden_index_flag": "assume-unchanged"}, "source index contains assume-unchanged or skip-worktree paths"),
            ("skip-worktree-overlay", {"hidden_index_flag": "skip-worktree"}, "source index contains assume-unchanged or skip-worktree paths"),
        ]
        observed = []
        rows = selected_attack_rows("source", cases)
        for i, (name, options, expected) in enumerate(rows):
            with self.subTest(name=name):
                if self.selected_group != "source":
                    self.fixture = OfflineGitFixture(self.work / f"v{i}", log_dir=self.report_dir, **options)
                    self.publisher = load_module(self.fixture.root / PUBLISHER_REL)
                result = self.invoke_source_only(name)
                self.assertEqual(result.returncode, 2, result.stdout)
                self.assertIn(expected, result.stderr)
                observed.append({"case": name, "returnCode": result.returncode, "stderr": result.stderr.strip()})
        self.record["result"] = "PASS historical-manifest overlay, path additions/omissions, unsupported schema, altered blob/mode, wrong parent, and hidden index flags rejected"
        self.record["negativeEvidence"] = observed

    def test_dirty_fixture_is_rejected_by_actual_source_validator(self):
        (self.fixture.root / "synthetic-untracked.txt").write_text("fixture dirt\n", encoding="utf-8")
        result = self.invoke_source_only("dirty-source")
        self.assertEqual(result.returncode, 2, result.stdout)
        self.assertIn("actual source HEAD/tree/base parent", result.stderr)
        self.record["result"] = "PASS dirty synthetic source rejected"

    def _execute_args(self, approval_path: Path, approval_sha: str, workroot: Path, *,
                      manifest_path: Path | None = None, binding_path: Path | None = None,
                      historical_sha: str = HISTORICAL_BINDING_SHA):
        return ["--source-root", str(self.fixture.root), "--proposal", str(self.fixture.root / "docs/agent-runs/phase-06/emr-repair-20261113/bootstrap-publication-proposal.json"),
                "--execute", "--approval", str(approval_path), "--approval-sha256", approval_sha,
                "--commit-manifest", str(manifest_path or (self.fixture.root / MANIFEST_REL)),
                "--source-binding", str(binding_path or self.fixture.binding_path),
                "--historical-binding", str(HISTORICAL_BINDING), "--historical-binding-sha256", historical_sha,
                "--base-publication", r"C:\s6p4\phase6-publication.json",
                "--base-receipt", r"C:\s6p4\publication\complete-publication-receipt.json",
                "--base-ledger", str(BASE_LEDGER), "--workroot", str(workroot)]

    def _synthetic_approval(self, *, source_commit=None, source_tree=None, manifest_path: Path | None = None,
                            binding_path: Path | None = None, human_approved: bool = True):
        p = self.publisher
        manifest_path = manifest_path or (self.fixture.root / MANIFEST_REL)
        binding_path = binding_path or self.fixture.binding_path
        doc = {"operation": "phase6-bootstrap-repair-publication", "humanApproved": human_approved,
               "proposalSha256": p.PROPOSAL_SHA256, "sourceCommit": source_commit or self.fixture.commit,
               "sourceTree": source_tree or self.fixture.tree, "commitManifestSha256": sha(manifest_path.read_bytes()),
               "completeSourceBindingSha256": sha(binding_path.read_bytes()),
               "tools": {key: {"path": path, "sha256": digest} for key, (path, digest) in p.TOOL_PINS.items()},
               "objectKey": f"runs/{p.RUN_ID}/repairs/bootstrap-{p.OBJECT_SHA256}.sh", "objectSha256": p.OBJECT_SHA256,
               "previousFreezeCanonicalSha256": p.BEFORE_POLICY_SHA256, "effectiveFreezeCanonicalSha256": p.AFTER_POLICY_SHA256,
               "account": p.ACCOUNT, "profile": p.PROFILE, "region": p.REGION, "bucket": p.BUCKET,
               "executionPrincipalArn": p.ROLE_ARN}
        return json.dumps(doc, sort_keys=True, separators=(",", ":")).encode()

    def run_execute_case(self, name: str, *, source_commit=None, source_tree=None,
                         manifest_path: Path | None = None, binding_path: Path | None = None,
                         historical_sha: str = HISTORICAL_BINDING_SHA, human_approved: bool = True):
        import unittest.mock
        self.publisher = load_module(self.fixture.root / PUBLISHER_REL)
        approval_raw = self._synthetic_approval(source_commit=source_commit, source_tree=source_tree,
                                                manifest_path=manifest_path, binding_path=binding_path,
                                                human_approved=human_approved)
        approval_path = self.work / f"{name}-synthetic-approval.json"
        approval_path.write_bytes(approval_raw)
        fake = SyntheticAwsBoundary(self.publisher, self.publisher.load_static_inputs(self.fixture.root),
                                    json.loads(BASE_LEDGER.read_text(encoding="utf-8")))
        args = self._execute_args(approval_path, sha(approval_raw), self.work / f"{name}-workroot",
                                  manifest_path=manifest_path, binding_path=binding_path, historical_sha=historical_sha)
        out, err = io.StringIO(), io.StringIO()
        with unittest.mock.patch.object(self.publisher, "aws_call", side_effect=fake.aws_call), \
             unittest.mock.patch.object(self.publisher, "aws_json", side_effect=fake.aws_json), \
             contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
            code = self.publisher.main(args)
        self.save_main_invocation(name, args, code, out.getvalue(), err.getvalue())
        return code, err.getvalue(), fake.calls

    def test_execute_entrypoint_reaches_actual_transaction_using_only_synthetic_aws_boundary(self):
        import unittest.mock
        approval_raw = self._synthetic_approval()
        approval_path = self.work / "synthetic-test-approval.json"
        approval_path.write_bytes(approval_raw)
        inputs = self.publisher.load_static_inputs(self.fixture.root)
        ledger = json.loads(BASE_LEDGER.read_text(encoding="utf-8"))
        fake = SyntheticAwsBoundary(self.publisher, inputs, ledger)
        out, err = io.StringIO(), io.StringIO()
        args = self._execute_args(approval_path, sha(approval_raw), self.work / "synthetic-workroot")
        with unittest.mock.patch.object(self.publisher, "aws_call", side_effect=fake.aws_call), \
             unittest.mock.patch.object(self.publisher, "aws_json", side_effect=fake.aws_json), \
             contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
            code = self.publisher.main(args)
        self.save_main_invocation("valid-synthetic-execute", args, code, out.getvalue(), err.getvalue())
        self.assertEqual(code, 0, err.getvalue())
        final = json.loads(out.getvalue())
        self.assertEqual(final["sourceCommit"], self.fixture.commit)
        self.assertEqual(final["sourceTree"], self.fixture.tree)
        self.assertEqual(final["object"]["versionId"], "SYNTHETIC-fixture-version-v1")
        self.assertEqual(sum(call[:2] == ("s3api", "put-object") for call in fake.calls), 1)
        self.assertEqual(sum(call[:2] == ("s3api", "put-bucket-policy") for call in fake.calls), 1)
        final_path = self.work / "synthetic-workroot" / "final-binding.json"
        self.assertTrue(final_path.is_file())

        # Feed the actual publisher output through the existing local consumer
        # and readback source-check path using the same synthetic successor ID.
        import sys
        import unittest.mock
        emr_dir = self.fixture.root / "scripts/phase6/emr/ohio-candidate-20261112"
        sys.path.insert(0, str(emr_dir))
        try:
            readback = load_module(emr_dir / "readback_exported_evidence.py")
        finally:
            sys.path.pop(0)
        proposal_path = self.fixture.root / "docs/agent-runs/phase-06/emr-repair-20261113/bootstrap-publication-proposal.json"
        consumer_result = readback.launch_binding.load_repair_extension(
            {}, str(proposal_path), self.publisher.PROPOSAL_SHA256,
            str(final_path), sha(final_path.read_bytes()), self.fixture.commit)
        self.assertEqual(consumer_result["binding"]["sourceCommit"], self.fixture.commit)
        accepted_publication = Path(r"C:\s6p4\phase6-publication.json")
        accepted_receipt = Path(r"C:\s6p4\publication\complete-publication-receipt.json")
        readback.validate_reused_proofs(
            accepted_publication, accepted_receipt, BASE_LEDGER,
            readback.ACCEPTED_PUBLICATION_SHA256, readback.ACCEPTED_RECEIPT_SHA256,
            readback.ACCEPTED_LEDGER_SHA256)
        readback_calls = []

        def readback_runner(command, *, check, capture_output, text, timeout, env):
            call = tuple(command[1:])
            readback_calls.append(call)
            if call[:2] == ("emr", "describe-cluster"):
                result = {"Cluster": {"Id": "j-SYNTHETIC123456",
                    "Tags": [{"Key": "RunId", "Value": readback.RUN_ID},
                             {"Key": "Purpose", "Value": "scholarchain-phase6-validation"}],
                    "Status": {"State": "TERMINATED_WITH_ERRORS"}}}
            elif call[:2] == ("s3api", "get-bucket-versioning"):
                result = {"Status": "Enabled"}
            elif call[:2] == ("s3api", "list-object-versions"):
                rows = list(ledger["Versions"]) + [{"Key": consumer_result["object"]["key"],
                    "VersionId": consumer_result["versionId"], "Size": consumer_result["object"]["bytes"], "IsLatest": True}]
                result = {"Versions": rows, "DeleteMarkers": [], "IsTruncated": False}
            else:
                raise AssertionError(f"unexpected synthetic readback AWS call: {call}")
            return subprocess.CompletedProcess(command, 0, json.dumps(result), "")

        def identity_aws(profile, *argv, **kwargs):
            call = tuple(argv); readback_calls.append(call)
            return subprocess.CompletedProcess(list(argv), 0, json.dumps({"Account": readback.ACCOUNT,
                "Arn": f"arn:aws:sts::{readback.ACCOUNT}:assumed-role/AccountFullAccessRole/SYNTHETIC"}), "")

        with unittest.mock.patch.object(readback.pub, "aws", side_effect=identity_aws):
            receipt = readback.readback_new_outputs(
                self.publisher.PROFILE, "j-SYNTHETIC123456", self.work / "downstream-output",
                self.work / "downstream-readback-receipt.json", accepted_publication,
                readback.ACCEPTED_PUBLICATION_SHA256, accepted_receipt, readback.ACCEPTED_RECEIPT_SHA256,
                BASE_LEDGER, readback.ACCEPTED_LEDGER_SHA256, True,
                bootstrap_repair_proposal=proposal_path, bootstrap_repair_proposal_sha=self.publisher.PROPOSAL_SHA256,
                bootstrap_repair_binding=final_path, bootstrap_repair_binding_sha=sha(final_path.read_bytes()),
                repair_source_commit=self.fixture.commit, runner=readback_runner)
        self.assertEqual(receipt["status"], "PARTIAL_MISSING_EXPORT_MANIFEST")
        self.assertEqual(receipt["reusedRepairBootstrap"][0]["versionId"], consumer_result["versionId"])
        self.assertEqual(receipt["reusedRepairBootstrap"][0]["classification"], "REUSED_IMMUTABLE_REPAIR_EXTENSION_NO_GET")
        self.record["result"] = "PASS production transaction and actual emitted binding accepted by consumer/readback sourcecheck for the exact synthetic successor commit"
        self.record["awsCalls"] = [list(row[:2]) for row in fake.calls]
        self.record["downstreamSyntheticAwsCalls"] = [list(row[:2]) for row in readback_calls]

    def test_execute_entrypoint_wrong_commit_stops_with_zero_aws_calls(self):
        import unittest.mock
        approval_raw = self._synthetic_approval(source_commit="f" * 40)
        approval_path = self.work / "synthetic-wrong-commit-approval.json"
        approval_path.write_bytes(approval_raw)
        fake = SyntheticAwsBoundary(self.publisher, self.publisher.load_static_inputs(self.fixture.root),
                                    json.loads(BASE_LEDGER.read_text(encoding="utf-8")))
        out, err = io.StringIO(), io.StringIO()
        args = self._execute_args(approval_path, sha(approval_raw), self.work / "never-reserved-workroot")
        with unittest.mock.patch.object(self.publisher, "aws_call", side_effect=fake.aws_call), \
             unittest.mock.patch.object(self.publisher, "aws_json", side_effect=fake.aws_json), \
             contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
            code = self.publisher.main(args)
        self.save_main_invocation("wrong-commit-zero-aws", args, code, out.getvalue(), err.getvalue())
        self.assertEqual(code, 2)
        self.assertIn("actual source HEAD/tree/base parent", err.getvalue())
        self.assertEqual(fake.calls, [])
        self.assertFalse((self.work / "never-reserved-workroot").exists())
        self.record["result"] = "PASS production execute entrypoint rejected wrong approved commit before any AWS boundary call"
        self.record["awsCalls"] = []

    def test_execute_entrypoint_rejects_provenance_attacks_before_any_aws_call(self):
        failures = []

        def expect_reject(label: str, expected_reason: str, **kwargs):
            code, stderr, calls = self.run_execute_case(label, **kwargs)
            self.assertEqual(code, 2, f"{label}: unexpectedly accepted")
            self.assertEqual(calls, [], f"{label}: reached the AWS boundary")
            self.assertIn(expected_reason, stderr, f"{label}: failed at an unrelated earlier gate: {stderr}")
            failures.append({"case": label, "exit": code, "awsCalls": len(calls), "stderr": stderr.strip()})

        if self.variant_selector in ("all", "execute:base"):
            expect_reject("wrong-tree-approval", "actual source HEAD/tree/base parent", source_tree="e" * 40)
            expect_reject("wrong-historical-binding-hash", "historical binding SHA-256 differs", historical_sha="0" * 64)
            expect_reject("false-approval", "approval does not bind exact proposal/object/policy/account/profile/operator scope", human_approved=False)

            dirty = self.fixture.root / "synthetic-dirty-untracked.txt"
            dirty.write_text("synthetic dirty state\n", encoding="utf-8")
            expect_reject("dirty-source", "actual source HEAD/tree/base parent")
            dirty.unlink()

            corrupt_binding = self.work / "synthetic-corrupt-binding.json"
            binding_doc = json.loads(self.fixture.binding_path.read_text(encoding="utf-8"))
            binding_doc["changedPathCount"] = binding_doc["changedPathCount"] + 1
            corrupt_binding.write_text(json.dumps(binding_doc, sort_keys=True), encoding="utf-8")
            expect_reject("wrong-source-binding", "complete source binding top-level schema/count differs", binding_path=corrupt_binding)

            hist_manifest = self.fixture.root / "docs/agent-runs/phase-06/emr-repair-20261113/commit-manifest.json"
            expect_reject("substituted-historical-manifest", "successor manifest path is not", manifest_path=hist_manifest)

        variants = [
            ("modified-history-overlay", {"mutate_historical": True}, "actual source HEAD/tree/base parent"),
            ("extra-path", {"extra_path": True}, "actual commit path set differs from complete binding"),
            ("missing-path", {"omit_paths": (FEATURE_TEST_REL.as_posix(),)}, "actual commit path set differs from complete binding"),
            ("unsupported-schema", {"bad_successor_schema": True}, "commit manifest branch/message/exclusions/count differ"),
            ("wrong-blob", {"bad_payload_blob": True}, "bound commit bytes/Git mode/blob differ"),
            ("wrong-mode", {"bad_payload_mode": True}, "bound commit bytes/Git mode/blob differ"),
            ("wrong-parent", {"wrong_parent": True}, "actual source HEAD/tree/base parent"),
            ("assume-unchanged-overlay", {"hidden_index_flag": "assume-unchanged"}, "source index contains assume-unchanged or skip-worktree paths"),
            ("skip-worktree-overlay", {"hidden_index_flag": "skip-worktree"}, "source index contains assume-unchanged or skip-worktree paths"),
        ]
        for i, (label, options, expected) in enumerate(selected_attack_rows("execute", variants)):
            if self.selected_group != "execute":
                self.fixture = OfflineGitFixture(self.work / f"v{i+1}", log_dir=self.report_dir, **options)
                self.publisher = load_module(self.fixture.root / PUBLISHER_REL)
            expect_reject(label, expected)

        self.record["result"] = "PASS every selected synthetic execute-entrypoint provenance attack rejected with zero AWS boundary calls"
        self.record["executeNegativeCases"] = failures


if __name__ == "__main__":
    unittest.main(verbosity=2)
