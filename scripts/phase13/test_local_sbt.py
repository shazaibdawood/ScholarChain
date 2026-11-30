"""Focused contracts for local-sbt fixture binding and whole-command budget."""
from __future__ import annotations

import unittest
from unittest import mock
import subprocess
import time
import importlib.util
from pathlib import Path
from scripts.phase13 import runtime

_SPEC = importlib.util.spec_from_file_location("phase13_local_sbt", Path(__file__).with_name("local-sbt.py"))
if _SPEC is None or _SPEC.loader is None:
    raise RuntimeError("cannot load local sbt adapter")
local_sbt = importlib.util.module_from_spec(_SPEC)
_SPEC.loader.exec_module(local_sbt)


class LocalSbtDeadlineTests(unittest.TestCase):
    def test_focused_module_tasks_are_exactly_allowlisted(self):
        tasks = (
            "hadoop/testOnly edu.uic.scholarchain.hadoop.HadoopFilesSuite",
            "hadoop/testOnly edu.uic.scholarchain.hadoop.DblpInputSuite",
            "sparkAnalytics/testOnly edu.uic.scholarchain.spark.Phase6NativeExecutionSuite",
            "hadoop/Compile/scalafmt", "hadoop/Test/scalafmt",
            "sparkAnalytics/Compile/scalafmt", "sparkAnalytics/Test/scalafmt",
            "hadoop/Compile/scalafmtCheck", "hadoop/Test/scalafmtCheck",
            "sparkAnalytics/Compile/scalafmtCheck", "sparkAnalytics/Test/scalafmtCheck",
        )
        for task in tasks:
            with self.subTest(task=task):
                self.assertTrue(local_sbt.validate_tasks([task]))
        rejected = (
            tasks[0] + "; check", tasks[1] + "Extra",
            tasks[2] + "; check", tasks[2] + "Extra",
            "hadoop/testOnly *", "hadoop/testOnly edu.uic.scholarchain.hadoop.Dblp*",
            "hadoop/testOnly edu.uic.scholarchain.hadoop.DblpInputSuite ",
            "hadoop/testOnly edu.uic.scholarchain.hadoop.DblpInputSuite\nroot/test",
            "hadoop/testOnly edu.uic.scholarchain.hadoop.DblpInputSuite\rroot/test",
            "sparkAnalytics/testOnly edu.uic.scholarchain.spark.*",
            "hadoop/Compile/scalafmt; check", "hadoop/Test/scalafmtCheck ",
        )
        for task in rejected:
            with self.subTest(task=task):
                self.assertFalse(local_sbt.validate_tasks([task]))

    def test_parent_budget_validation_is_finite(self):
        for value in ("0", "3601", "unlimited", "1.5"):
            with self.subTest(value=value), mock.patch.dict(
                    local_sbt.os.environ, {"PHASE13_LOCAL_SBT_REMAINING_SECONDS": value}):
                self.assertEqual(local_sbt.main(["check"]), 2)

    def test_global_operation_deadline_caps_children_and_refuses_exhaustion(self):
        now = [100.0]
        with mock.patch.object(runtime.time, "monotonic", side_effect=lambda: now[0]), \
                mock.patch.object(runtime.common, "run", return_value={"ok": True}) as child:
            with runtime._operation_deadline() as deadline:
                now[0] += 3400
                runtime.common.run(["fake"], Path("out"), "preflight", timeout=1800)
                self.assertLessEqual(child.call_args.kwargs["timeout"], 100)
                now[0] = deadline - runtime.LOCAL_OPERATION_CLEANUP_SECONDS
                child.reset_mock()
                with self.assertRaises(runtime.common.Failure):
                    runtime.common.run(["fake"], Path("out"), "late", timeout=1800)
                child.assert_not_called()

    def test_sbt_inherits_remaining_parent_budget_and_cleanup_reserve(self):
        now = [10.0]
        with mock.patch.object(runtime.time, "monotonic", side_effect=lambda: now[0]):
            with runtime._operation_deadline() as deadline:
                now[0] += 3300
                with mock.patch.dict(runtime.os.environ, {"PHASE13_SBT_MODE": "cached-docker"}), \
                        mock.patch.object(runtime.common, "run", return_value={"exitCode": 0}) as child:
                    runtime._sbt(object(), Path("out"), ["check"], timeout=3600)
                self.assertLessEqual(child.call_args.kwargs["timeout"], 180)
                env = child.call_args.kwargs["env"]
                self.assertLessEqual(int(env["PHASE13_LOCAL_SBT_REMAINING_SECONDS"]), 180)
                self.assertGreater(deadline, now[0])

    def test_remaining_budget_is_passed_to_docker_child(self):
        deadline = time.monotonic() + 12
        with mock.patch.object(local_sbt.subprocess, "run", return_value="ok") as run:
            result = local_sbt._docker("docker", ["inspect"], timeout=30,
                                       deadline=deadline, reserve=2)
        self.assertEqual(result, "ok")
        self.assertGreater(run.call_args.kwargs["timeout"], 0)
        self.assertLessEqual(run.call_args.kwargs["timeout"], 10)

    def test_remaining_budget_refuses_to_start_child_after_deadline(self):
        deadline = time.monotonic() - 1
        with mock.patch.object(local_sbt.subprocess, "run") as run:
            with self.assertRaises(subprocess.TimeoutExpired):
                local_sbt._docker("docker", ["inspect"], deadline=deadline)
        run.assert_not_called()

    def test_clean_checkout_passes_none_candidate_to_real_verifier_boundary(self):
        expected = {"path": "verified", "files": 245}
        with mock.patch.object(local_sbt, "verify_bundle", return_value=expected) as verify:
            result = local_sbt._verified_check_bundle("accepted-bundle", None,
                                                      time.monotonic() + 300)
        self.assertIs(result, expected)
        verify.assert_called_once_with(local_sbt.Path("accepted-bundle"), None)

    def test_candidate_manifest_is_forwarded_for_dirty_checkout_binding(self):
        with mock.patch.object(local_sbt, "verify_bundle", return_value={"path": "ok"}) as verify:
            local_sbt._verified_check_bundle("accepted-bundle", "candidate.json",
                                              time.monotonic() + 300)
        verify.assert_called_once_with(local_sbt.Path("accepted-bundle"),
                                       local_sbt.Path("candidate.json"))

    def test_verifier_refusals_propagate_without_accepting_bundle(self):
        for refusal in (ValueError("dirty checkout"), RuntimeError("wrong inventory"),
                        OSError("incomplete bundle"), ValueError("source changed")):
            with self.subTest(refusal=refusal), mock.patch.object(
                    local_sbt, "verify_bundle", side_effect=refusal):
                with self.assertRaises(type(refusal)):
                    local_sbt._verified_check_bundle("bundle", "candidate.json",
                                                      time.monotonic() + 300)

    def test_validation_must_leave_cleanup_reserve_in_global_budget(self):
        with mock.patch.object(local_sbt, "verify_bundle", return_value={"path": "ok"}):
            with self.assertRaises(subprocess.TimeoutExpired):
                local_sbt._verified_check_bundle("bundle", None,
                                                  time.monotonic() + local_sbt.DOCKER_CLEANUP_SECONDS / 2)


if __name__ == "__main__":
    unittest.main(verbosity=2)
