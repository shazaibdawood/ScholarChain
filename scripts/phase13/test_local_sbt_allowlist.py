"""Contract tests for the fixed cached-sbt CLI task allowlist."""
from __future__ import annotations

import importlib.util
from pathlib import Path
import unittest

SCRIPT = Path(__file__).with_name("local-sbt.py")
spec = importlib.util.spec_from_file_location("phase13_local_sbt", SCRIPT)
if spec is None or spec.loader is None:
    raise RuntimeError("Cannot load the cached sbt adapter.")
adapter = importlib.util.module_from_spec(spec)
spec.loader.exec_module(adapter)


class FixedSbtAllowlistTests(unittest.TestCase):
    def test_exact_production_http_rag_boundary_suite_is_allowlisted(self):
        task = "root/testOnly edu.uic.scholarchain.services.ProductionHttpRagRpcBoundarySuite"
        self.assertIn(task, adapter.TASKS)
        self.assertTrue(adapter.validate_tasks([task]))

    def test_exact_production_durable_http_worker_suite_is_allowlisted(self):
        task = "root/testOnly edu.uic.scholarchain.storage.ProductionDurableHttpWorkerIntegrationSuite"
        self.assertIn(task, adapter.TASKS)
        self.assertTrue(adapter.validate_tasks([task]))

    def test_production_image_contract_runtime_task_is_allowlisted_exactly(self):
        task = "phase13ProductionContractRuntime"
        self.assertIn(task, adapter.TASKS)
        self.assertTrue(adapter.validate_tasks([task]))

    def test_exact_hadoop_dblp_input_suite_is_allowlisted_only(self):
        task = "hadoop/testOnly edu.uic.scholarchain.hadoop.DblpInputSuite"
        self.assertIn(task, adapter.TASKS)
        self.assertTrue(adapter.validate_tasks([task]))
        for invalid in (task + "; check", task + "Extra",
                        "hadoop/testOnly *", "hadoop/testOnly edu.uic.scholarchain.hadoop.Dblp*",
                        task + " ", task + "\nroot/test", task + "\rroot/test"):
            with self.subTest(invalid=invalid):
                self.assertFalse(adapter.validate_tasks([invalid]))

    def test_root_test_scalafmt_is_allowlisted_as_a_single_exact_task(self):
        task = "root/Test/scalafmt"
        self.assertIn(task, adapter.TASKS)
        self.assertTrue(adapter.validate_tasks([task]))
        self.assertFalse(adapter.validate_tasks([task + "; root/test"]))

    def test_unknown_and_composed_tasks_remain_rejected(self):
        allowed_tasks = (
            "root/testOnly edu.uic.scholarchain.services.ProductionHttpRagRpcBoundarySuite",
            "root/testOnly edu.uic.scholarchain.storage.ProductionDurableHttpWorkerIntegrationSuite",
            "phase13ProductionContractRuntime",
            "root/Test/scalafmt",
        )
        for allowed in allowed_tasks:
            for tasks in (["root/testOnly UnknownSuite"], [allowed + "; root/test"],
                          [allowed + "\nroot/test"], [allowed + "\rroot/test"], [], None):
                with self.subTest(allowed=allowed, tasks=tasks):
                    self.assertFalse(adapter.validate_tasks(tasks))


if __name__ == "__main__":
    unittest.main(verbosity=2)
