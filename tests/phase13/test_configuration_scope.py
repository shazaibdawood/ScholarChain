"""Regression tests for the Phase 13 configuration JSON boundary.

All repository contents and command responses here are disposable synthetic
fixtures; no hook, Terraform, or sbt command is executed.
"""
import os
from pathlib import Path
import tempfile
import unittest
from unittest import mock

from scripts.phase13 import common, runtime


FIXTURES = Path(__file__).parent / "_local-fixtures"


class ConfigurationJsonScopeTests(unittest.TestCase):
    def setUp(self):
        FIXTURES.mkdir(exist_ok=True)
        self.temp = tempfile.TemporaryDirectory(dir=FIXTURES)
        self.addCleanup(self.temp.cleanup)
        self.base = Path(self.temp.name)
        self.root = self.base / "toyrepo"
        self.root.mkdir()
        self.output = self.base / "check-output"
        self.valid = {
            ".mcp.json": b'{"servers":{}}\n',
            ".claude/settings.json": b'{"hooks":[]}\n',
            "config/runtime.json": b'{"mode":"fixture"}\n',
            "prompts/schemas/answer.schema.json": b'{"type":"object"}\n',
            "modules/services/src/main/resources/runtime.json": b'{"port":8080}\n',
            "experiments/phase13/manifest-template.json": b'{"schemaVersion":1}\n',
            "experiments/phase13/fixture-input.json": b'{"designation":"local-test-fixture"}\n',
        }
        self.out_of_scope = {
            "docs/agent-runs/old/report.json": b'{"historical":}\n{"line":2}\n',
            "reports/experiments/old/provenance.json": b'{"historical":}\n{"line":2}\n',
            "target/cache/old.json": b'{"cache":}\n',
        }
        for rel, data in {**self.valid, **self.out_of_scope}.items():
            path = self.root / rel
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_bytes(data)
        hook = self.root / ".claude/hooks/validate-agent-files.sh"
        hook.parent.mkdir(parents=True, exist_ok=True)
        hook.write_text("true\n", encoding="utf-8")

    def _run_check(self):
        env = {"PHASE13_BASH": str(self.base / "bash.exe"),
               "PHASE13_TERRAFORM": "synthetic-terraform",
               "PHASE13_TF_PROVIDER_CACHE": str(self.base / "cache"),
               "PHASE13_TF_WORKSPACE": str(self.base / "workspace")}
        with mock.patch.object(runtime, "ROOT", self.root), \
             mock.patch.object(runtime, "_output", return_value=self.output), \
             mock.patch.object(runtime, "_source", return_value={"sourceCommit": "a" * 40,
                          "candidateContentSha256": "b" * 64}), \
             mock.patch.object(common, "_safe_path", side_effect=lambda path, **_: Path(path)), \
             mock.patch.object(common, "run", return_value={"exitCode": 0}) as run, \
             mock.patch.object(runtime, "_sbt", return_value={"exitCode": 0}) as sbt, \
             mock.patch.dict(os.environ, env, clear=True):
            runtime.check(type("Args", (), {"output": str(self.output), "candidate_manifest": "synthetic"})())
        return run, sbt

    def test_json_gate_checks_configurations_but_preserves_history_reports_and_cache(self):
        before = {rel: (self.root / rel).read_bytes()
                  for rel in (*self.valid, *self.out_of_scope)}
        with mock.patch.object(runtime, "ROOT", self.root), \
             mock.patch.object(common, "_safe_path", side_effect=lambda path, **_: Path(path)):
            paths = {path.relative_to(self.root).as_posix()
                     for path in runtime._configuration_json_files()}
        self.assertTrue(set(self.valid).issubset(paths), f"missing config JSON paths: {set(self.valid) - paths}")
        self.assertTrue(set(self.out_of_scope).isdisjoint(paths))

        run, sbt = self._run_check()

        self.assertGreater(run.call_count, 1)  # all commands are mocked; no subprocess executes
        sbt.assert_called_once()
        self.assertEqual(before, {rel: (self.root / rel).read_bytes() for rel in before})

    def test_malformed_configuration_fails_before_terraform_or_sbt_and_keeps_history(self):
        history_path = self.root / "docs/agent-runs/old/report.json"
        history_before = history_path.read_bytes()
        (self.root / "config/runtime.json").write_bytes(b'{"broken":}\n')

        env = {"PHASE13_BASH": str(self.base / "bash.exe")}
        with mock.patch.object(runtime, "ROOT", self.root), \
             mock.patch.object(runtime, "_output", return_value=self.output), \
             mock.patch.object(runtime, "_source", return_value={"sourceCommit": "a" * 40,
                          "candidateContentSha256": "b" * 64}), \
             mock.patch.object(common, "_safe_path", side_effect=lambda path, **_: Path(path)), \
             mock.patch.object(common, "run", return_value={"exitCode": 0}) as run, \
             mock.patch.object(runtime, "_sbt") as sbt, \
             mock.patch.dict(os.environ, env, clear=True):
            with self.assertRaisesRegex(common.Failure, r"invalid JSON config[\\/]runtime\.json"):
                runtime.check(type("Args", (), {"output": str(self.output), "candidate_manifest": "synthetic"})())

        self.assertEqual(run.call_count, 1)
        sbt.assert_not_called()
        self.assertEqual(history_path.read_bytes(), history_before)


if __name__ == "__main__":
    unittest.main(verbosity=2)
