from __future__ import annotations

import importlib.util
import sys
import tempfile
import unittest
from pathlib import Path

HERE = Path(__file__).resolve().parent
SPEC = importlib.util.spec_from_file_location("candidate_phase14_operations", HERE / "operations.py")
ops = importlib.util.module_from_spec(SPEC)
sys.modules[SPEC.name] = ops
SPEC.loader.exec_module(ops)

CLUSTER = "j-SYNTHETIC"
ADD_PARAMETERS = {"clusterId": CLUSTER, "steps": [{"Name": "approved-hadoop-helper", "ActionOnFailure": "CANCEL_AND_WAIT",
    "HadoopJarStep": {"Jar": "command-runner.jar", "Args": ["python3", "-c", "approved"]}}]}


class InertNativeAdapter:
    """Explicitly inert adapter; exercises the real candidate Session.aws method."""
    def __init__(self, *, describe=None, describe_error=False):
        self.calls = []
        self.describe = describe
        self.describe_error = describe_error

    def bind(self, _allowed, _deadline):
        pass

    def aws(self, service, operation, parameters):
        self.calls.append((service, operation, dict(parameters)))
        if (service, operation) == ("emr", "DescribeCluster"):
            if self.describe_error:
                raise RuntimeError("synthetic native adapter error")
            return self.describe or {"Cluster": {"Id": parameters["clusterId"], "Status": {"State": "WAITING"}}}
        if (service, operation) == ("emr", "AddJobFlowSteps"):
            return {"StepIds": ["s-SYNTHETIC"]}
        if (service, operation) == ("emr", "DescribeStep"):
            return {"Step": {"Id": parameters["stepId"], "Status": {"State": "COMPLETED"}}}
        raise AssertionError(f"unexpected synthetic operation: {service}:{operation}")


def recipe(action, operation, parameters, *, max_calls=1, max_pages=1, allow_page_token=False):
    return {"action": action, "service": "emr", "operation": operation, "parameters": parameters,
        "maxCalls": max_calls, "maxPages": max_pages, "allowPageToken": allow_page_token}


def make_session(output, adapter, recipes):
    request = {
        "runId": "synthetic-presubmit-observation",
        "identity": {"account": "001531385091", "region": "us-east-2"},
        "deployment": {"resources": {"emrClusterId": CLUSTER}},
        "cost": {"ledgerSha256": "a" * 64, "cutoffUtc": "2026-11-27T00:00:00Z",
            "grossCeilingCents": 25, "reconciledGrossCents": 0, "residualReserveCents": 25, "maximumRunCents": 25},
        "bounds": {"maxCalls": 20, "maxBytes": 100_000, "maxPages": 10},
        "actions": ["verify_identity", "launch_emr", "collect_emr"],
        "recipes": recipes,
        "experiment": {},
    }
    session = ops.Session(request, {}, output, adapter, 9999999999.0,
        {"emr:DescribeCluster", "emr:AddJobFlowSteps", "emr:DescribeStep"},
        lambda: 1.0, lambda: None)
    session._identity_result = {"Account": "001531385091", "Arn": "arn:aws:sts::001531385091:assumed-role/test/session"}
    session._deployment_result = {"status": "SYNTHETIC_VERIFIED"}
    session._phase15_ab_host_admitted = True
    return session


class PreSubmitClusterObservationTests(unittest.TestCase):
    def _recipes(self, describe=True):
        rows = []
        if describe:
            rows.append(recipe("collect_emr", "DescribeCluster", {"clusterId": CLUSTER}))
        rows.extend([
            recipe("launch_emr", "AddJobFlowSteps", ADD_PARAMETERS),
            recipe("collect_emr", "DescribeStep", {"clusterId": CLUSTER}),
        ])
        return rows

    def test_missing_describe_recipe_refuses_before_native_adapter(self):
        with tempfile.TemporaryDirectory() as temp:
            adapter = InertNativeAdapter()
            session = make_session(temp, adapter, self._recipes(describe=False))
            add_index = next(i for i, row in enumerate(session.request["recipes"]) if row["operation"] == "AddJobFlowSteps")
            with self.assertRaisesRegex(ops.GateError, "emr_presubmit_cluster_observation_recipe_missing_or_ambiguous"):
                session.aws("emr", "AddJobFlowSteps", ADD_PARAMETERS, recipe_index=add_index)
            self.assertEqual(adapter.calls, [])
            self.assertEqual(session._observed_emr_cluster_ids, set())

    def test_real_session_path_observes_then_submits_and_derives_step(self):
        with tempfile.TemporaryDirectory() as temp:
            adapter = InertNativeAdapter()
            session = make_session(temp, adapter, self._recipes())
            add_index = next(i for i, row in enumerate(session.request["recipes"]) if row["operation"] == "AddJobFlowSteps")
            step_index = next(i for i, row in enumerate(session.request["recipes"]) if row["operation"] == "DescribeStep")
            added = session.aws("emr", "AddJobFlowSteps", ADD_PARAMETERS, recipe_index=add_index)
            self.assertEqual([row[1] for row in adapter.calls], ["DescribeCluster", "AddJobFlowSteps"])
            self.assertEqual(session._observed_emr_cluster_ids, {CLUSTER})
            self.assertEqual(added["StepIds"], ["s-SYNTHETIC"])
            step = session.aws("emr", "DescribeStep", {"clusterId": CLUSTER, "stepId": "s-SYNTHETIC"}, recipe_index=step_index)
            self.assertEqual(step["Step"]["Status"]["State"], "COMPLETED")
            self.assertEqual([row[1] for row in adapter.calls], ["DescribeCluster", "AddJobFlowSteps", "DescribeStep"])

    def test_ambiguous_exact_describe_recipes_refuse_before_adapter(self):
        with tempfile.TemporaryDirectory() as temp:
            rows = self._recipes()
            rows.insert(1, recipe("collect_emr", "DescribeCluster", {"clusterId": CLUSTER}))
            adapter = InertNativeAdapter()
            session = make_session(temp, adapter, rows)
            add_index = next(i for i, row in enumerate(rows) if row["operation"] == "AddJobFlowSteps")
            with self.assertRaisesRegex(ops.GateError, "emr_presubmit_cluster_observation_recipe_missing_or_ambiguous"):
                session.aws("emr", "AddJobFlowSteps", ADD_PARAMETERS, recipe_index=add_index)
            self.assertEqual(adapter.calls, [])

    def test_wrong_cluster_recipe_refuses_before_adapter(self):
        with tempfile.TemporaryDirectory() as temp:
            rows = self._recipes()
            rows[0]["parameters"] = {"clusterId": "j-FOREIGN"}
            adapter = InertNativeAdapter()
            session = make_session(temp, adapter, rows)
            add_index = next(i for i, row in enumerate(rows) if row["operation"] == "AddJobFlowSteps")
            with self.assertRaisesRegex(ops.GateError, "emr_presubmit_cluster_observation_recipe_missing_or_ambiguous"):
                session.aws("emr", "AddJobFlowSteps", ADD_PARAMETERS, recipe_index=add_index)
            self.assertEqual(adapter.calls, [])

    def test_mismatched_describe_response_refuses_before_add(self):
        with tempfile.TemporaryDirectory() as temp:
            adapter = InertNativeAdapter(describe={"Cluster": {"Id": "j-FOREIGN", "Status": {"State": "WAITING"}}})
            session = make_session(temp, adapter, self._recipes())
            add_index = next(i for i, row in enumerate(session.request["recipes"]) if row["operation"] == "AddJobFlowSteps")
            with self.assertRaisesRegex(ops.GateError, "emr_cluster_response_scope_mismatch"):
                session.aws("emr", "AddJobFlowSteps", ADD_PARAMETERS, recipe_index=add_index)
            self.assertEqual([row[1] for row in adapter.calls], ["DescribeCluster"])
            self.assertEqual(session._observed_emr_cluster_ids, set())

    def test_describe_adapter_error_refuses_before_add(self):
        with tempfile.TemporaryDirectory() as temp:
            adapter = InertNativeAdapter(describe_error=True)
            session = make_session(temp, adapter, self._recipes())
            add_index = next(i for i, row in enumerate(session.request["recipes"]) if row["operation"] == "AddJobFlowSteps")
            with self.assertRaisesRegex(RuntimeError, "synthetic native adapter error"):
                session.aws("emr", "AddJobFlowSteps", ADD_PARAMETERS, recipe_index=add_index)
            self.assertEqual([row[1] for row in adapter.calls], ["DescribeCluster"])
            self.assertEqual(session._observed_emr_cluster_ids, set())

    def test_bad_describe_recipe_bounds_refuse_before_adapter(self):
        with tempfile.TemporaryDirectory() as temp:
            rows = self._recipes()
            rows[0]["maxCalls"] = 2
            adapter = InertNativeAdapter()
            session = make_session(temp, adapter, rows)
            add_index = next(i for i, row in enumerate(rows) if row["operation"] == "AddJobFlowSteps")
            with self.assertRaisesRegex(ops.GateError, "emr_presubmit_cluster_observation_recipe_bounds_invalid"):
                session.aws("emr", "AddJobFlowSteps", ADD_PARAMETERS, recipe_index=add_index)
            self.assertEqual(adapter.calls, [])


if __name__ == "__main__":
    unittest.main(verbosity=2)
