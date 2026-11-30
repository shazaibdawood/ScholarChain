import hashlib
import importlib.util
from pathlib import Path
import sys
import unittest

FILE = Path(__file__).parents[1] / "runtime_stop.py"
spec = importlib.util.spec_from_file_location("runtime_stop", FILE)
runtime = importlib.util.module_from_spec(spec)
sys.modules[spec.name] = runtime
spec.loader.exec_module(runtime)


def make_plan(**changes):
    values = dict(
        approval_sha256="0" * 64, account=runtime.ACCOUNT, profile=runtime.PROFILE, region=runtime.REGION,
        admission_id="arn:aws:elasticloadbalancing:us-east-2:001531385091:loadbalancer/app/abc/123456",
        autoscaling_ids=("asg-one", "asg-two"),
        services=tuple(("arn:aws:ecs:us-east-2:001531385091:cluster/c", f"arn:aws:ecs:us-east-2:001531385091:service/c/s{i}") for i in range(7)),
        tasks=(), emr_cluster_id="j-ABC123", emr_step_ids=("s-ABC123",), neptune_cluster_id="db-abc123",
        new_interface_vpc_endpoint_ids=tuple(f"vpce-00000000{i:04d}" for i in range(12)),
        preserved_endpoint_ids=("vpce-preserved0001",), endpoint_deletion_human_confirmed=False,
    )
    values.update(changes)
    provisional = runtime.Plan(**values)
    values["approval_sha256"] = runtime.plan_digest(provisional)
    return runtime.Plan(**values)


class Fake:
    def __init__(self):
        self.calls = []
        self.terminal = False
    def _do(self, name, value=None):
        self.calls.append(name)
        return value if value is not None else {"status": "ok"}
    def identity(self): return self._do("identity", {"Account": runtime.ACCOUNT, "Profile": runtime.PROFILE, "Region": runtime.REGION})
    def inventory(self, p): return self._do("inventory", {"compute_drained": True, "evidence_durable": True})
    def stop_admission(self, x): return self._do("admission")
    def disable_autoscaling(self, x): return self._do("autoscaling")
    def scale_service_zero(self, c, s): return self._do("service")
    def stop_task(self, c, t): return self._do("task")
    def emr_step_state(self, c, s): return self._do("step-state", "COMPLETED")
    def cancel_emr_step(self, c, s): return self._do("step-cancel")
    def emr_cluster(self, c): return self._do("emr-state", {"state": "TERMINATED" if self.terminal else "WAITING", "terminationProtection": False})
    def set_emr_termination_protection(self, c, enabled): return self._do("protection")
    def terminate_emr(self, c): self.terminal = True; return self._do("terminate")
    def stop_neptune(self, c): return self._do("neptune", {"state": "stopped", "observedStopTimeUtc": "2026-11-25T12:00:00Z"})
    def delete_interface_endpoint(self, e): return self._do("endpoint-delete")


class RuntimeStopTests(unittest.TestCase):
    def test_static_scope_rejected_before_any_effect(self):
        fake = Fake()
        plan = make_plan(account="000000000000")
        with self.assertRaises(runtime.StopError): runtime.execute(plan, fake)
        self.assertEqual(fake.calls, [])

    def test_order_and_preservation(self):
        fake = Fake()
        result = runtime.execute(make_plan(), fake)
        self.assertTrue(result["complete"])
        self.assertFalse(result["endpointDeletionPerformed"])
        self.assertEqual(fake.calls[:4], ["identity", "inventory", "admission", "autoscaling"])
        self.assertEqual(fake.calls.count("endpoint-delete"), 0)
        self.assertLess(fake.calls.index("neptune"), fake.calls.index("inventory", 2) if fake.calls.count("inventory") > 2 else len(fake.calls))

    def test_already_terminal_emr_skips_termination(self):
        fake = Fake(); fake.terminal = True
        runtime.execute(make_plan(), fake)
        self.assertNotIn("terminate", fake.calls)

    def test_zero_autoscaling_targets_are_valid_and_skip_target_mutation(self):
        fake=Fake(); result=runtime.execute(make_plan(autoscaling_ids=()),fake)
        self.assertTrue(result["complete"])
        self.assertNotIn("autoscaling",fake.calls)

    def test_unknown_effect_is_partial_failure_without_retry(self):
        fake = Fake()
        def broken(): fake.calls.append("identity"); raise TimeoutError()
        fake.identity = broken
        with self.assertRaisesRegex(runtime.StopError, "unknown"):
            runtime.execute(make_plan(), fake)
        self.assertEqual(fake.calls, ["identity"])

    def test_budget_exhaustion_never_reports_complete(self):
        fake = Fake()
        with self.assertRaisesRegex(runtime.StopError, "budget exhausted"):
            runtime.execute(make_plan(), fake, call_budget=1)

    def test_endpoint_deletion_needs_explicit_invocation_confirmation(self):
        p = make_plan(endpoint_deletion_human_confirmed=True)
        fake = Fake()
        with self.assertRaisesRegex(runtime.StopError, "explicit invocation"):
            runtime.execute(p, fake)
        self.assertEqual(fake.calls, [])


if __name__ == "__main__":
    unittest.main()
