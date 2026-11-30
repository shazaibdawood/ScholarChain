import hashlib
import importlib.util
import json
import tempfile
import unittest
from pathlib import Path
import re

SPEC = importlib.util.spec_from_file_location("rollback_gate", Path(__file__).with_name("rollback-gate.py"))
gate = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(gate)
ROLES = ("query", "graph", "vector", "ranking", "synthesis", "verification", "worker")


class RollbackGateTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.root = Path(self.temp.name)
        self.current_sha, self.previous_sha = "a" * 40, "b" * 40
        cluster = "arn:aws:ecs:us-east-2:123456789012:cluster/demo"
        repo = "123456789012.dkr.ecr.us-east-2.amazonaws.com/demo"
        def manifest(source, rev):
            return {"source_sha": source, "roles": {r: {
                "cluster_arn": cluster, "service_name": r,
                "task_definition_arn": f"arn:aws:ecs:us-east-2:123456789012:task-definition/demo-{r}:{rev}",
                "repository_uri": f"{repo}/{r}", "image_digest": "sha256:" + rev * 64,
                "expected_running_count": 1} for r in ROLES}}
        self.current = self.write("current.json", manifest(self.current_sha, "1"))
        self.previous = self.write("previous.json", manifest(self.previous_sha, "2"))
        self.drain_events = {}
        for r in ROLES:
            event = self.write(f"service-drain-{r}.json", {"event": "service_drain", "drained": True,
                "uncertainWork": 0, "interrupted": False, "executorTerminationUncertain": False})
            self.drain_events[r] = event
        self.drain = {"current_manifest_sha256": self.digest(self.current), "current_git_sha": self.current_sha,
                      "captured_at_start": "2026-11-21T10:00:00Z", "captured_at_end": "2026-11-21T10:01:00Z",
                      "roles": {r: {"task_definition_arn": f"arn:aws:ecs:us-east-2:123456789012:task-definition/demo-{r}:1",
                                   "config_sha256": "c" * 64, "image_digest": "sha256:" + "1" * 64,
                                   "admissions_stopped": True, "unfinished": 0, "uncertain": 0,
                                   "interrupted": False, "service_drain_file": str(self.drain_events[r]),
                                   "service_drain_sha256": self.digest(self.drain_events[r])} for r in ROLES}}
        self.drain_path = self.write("drain.json", self.drain)
        self.compat = {"status": "COMPATIBLE", "current_git_sha": self.current_sha, "previous_git_sha": self.previous_sha,
                       "current_manifest_sha256": self.digest(self.current), "previous_manifest_sha256": self.digest(self.previous),
                       "current_durable_fingerprint": "e" * 64, "previous_durable_fingerprint": "f" * 64,
                       "raw_observation_sha256": ["0" * 64]}
        self.compat_path = self.write("compat.json", self.compat)
        self.signoff = self.write("signoff.json", {
            "current_manifest_sha256": self.digest(self.current), "previous_manifest_sha256": self.digest(self.previous),
            "current_git_sha": self.current_sha, "previous_git_sha": self.previous_sha,
            "drain_set_sha256": self.digest(self.drain_path), "compatibility_sha256": self.digest(self.compat_path)})
        self.args = type("Args", (), {"current_manifest": str(self.current), "previous_manifest": str(self.previous),
            "drain_set": str(self.drain_path), "compatibility": str(self.compat_path), "signoff": str(self.signoff),
            "current_sha": self.current_sha, "previous_sha": self.previous_sha, "evidence": str(self.root / "new-evidence")})()

    def tearDown(self):
        self.temp.cleanup()

    def write(self, name, value):
        p = self.root / name
        p.write_text(json.dumps(value, separators=(",", ":")), encoding="utf-8")
        return p

    def digest(self, p):
        return hashlib.sha256(p.read_bytes()).hexdigest()

    def rejected(self, message):
        with self.assertRaisesRegex(gate.Invalid, message):
            gate.validate(self.args)

    def test_complete_synthetic_set_passes_local_gate_only(self):
        self.assertEqual(gate.validate(self.args), "LOCAL_GATE")
        self.assertFalse(Path(self.args.evidence).exists())

    def test_changed_manifest_breaks_drain_and_signoff_binding(self):
        data = json.loads(self.current.read_text()); data["source_sha"] = "c" * 40
        self.current.write_text(json.dumps(data))
        self.rejected("source SHA mismatch")

    def test_incomplete_roles_rejected(self):
        self.drain["roles"].pop("worker"); self.write("drain.json", self.drain)
        self.rejected("seven roles")

    def test_wrong_current_task_configuration_or_image_rejected(self):
        for field, value in (("task_definition_arn", "wrong"), ("config_sha256", "invalid"), ("image_digest", "wrong")):
            row = self.drain["roles"]["query"]; old = row[field]; row[field] = value
            self.write("drain.json", self.drain)
            with self.subTest(field=field):
                self.rejected("differs from current manifest|fingerprint")
            row[field] = old

    def test_nonquiescent_and_interrupted_work_rejected(self):
        for field, value in (("admissions_stopped", False), ("unfinished", 1), ("uncertain", 1), ("interrupted", True)):
            row = self.drain["roles"]["query"]; old = row[field]; row[field] = value
            self.write("drain.json", self.drain)
            with self.subTest(field=field): self.rejected("not quiescent")
            row[field] = old

    def test_unknown_compatibility_and_hash_mismatch_rejected(self):
        self.compat["status"] = "UNKNOWN"; self.write("compat.json", self.compat)
        self.rejected("unknown or not bound")

    def test_signoff_hash_mismatch_rejected(self):
        value = json.loads(self.signoff.read_text()); value["drain_set_sha256"] = "0" * 64
        self.signoff.write_text(json.dumps(value))
        self.rejected("signoff does not bind")

    def test_symlink_input_rejected(self):
        link = self.root / "link.json"
        try: link.symlink_to(self.current)
        except OSError: self.skipTest("symlinks unavailable")
        self.args.current_manifest = str(link)
        self.rejected("regular non-symlink")


class RollbackCandidateTests(unittest.TestCase):
    script = Path(__file__).with_name("rollback.sh").read_text(encoding="utf-8")

    def test_refusal_is_first_and_unconditional(self):
        invocation = self.script.index("require_cloud_authorization\nrollback_candidate", self.script.index("# This refusal"))
        self.assertGreater(invocation, self.script.index("rollback_candidate()"))
        self.assertEqual(self.script.count("require_cloud_authorization\nrollback_candidate"), 1)

    def test_all_roles_and_manifest_bound_verification(self):
        self.assertIn("roles=(query graph vector ranking synthesis verification worker)", self.script)
        self.assertIn("verify-role --manifest \"$previous_manifest\" --source-sha \"$previous\" --role \"$role\"", self.script)
        self.assertIn("--task-definition \"$definitionfile\"", self.script)
        self.assertNotIn("collector must materialize", self.script)

    def test_list_tasks_is_only_source_for_describe_tasks_and_empty_is_derived(self):
        self.assertIn('json.load(open(sys.argv[1]', self.script)
        self.assertIn('"$fields/task-arns.json"', self.script)
        self.assertIn('ecs describe-tasks --cluster "$cluster" --tasks "${row[@]}"', self.script)
        self.assertIn('"api_called":false', self.script)
        self.assertIn('derived-empty-tasks.json', self.script)

    def test_deadline_retry_controls_and_no_automatic_update_retry(self):
        self.assertRegex(self.script, r'time\.monotonic\(\)\+600')
        self.assertIn("AWS_MAX_ATTEMPTS=1 AWS_RETRY_MODE=standard AWS_PAGER=", self.script)
        self.assertIn("--cli-connect-timeout 5 --cli-read-timeout 20", self.script)
        self.assertEqual(self.script.count("ecs update-service"), 1)
        self.assertIn("OUTCOME_UNCERTAIN_STOP", self.script)
        self.assertIn("(( rc == 3 ))", self.script)
        self.assertIn("PREVIOUS_REVISIONS_VERIFIED_APPLICATION_SMOKE_PENDING", self.script)

    def test_attempt_paths_are_unique_and_verification_has_finite_poll_cap(self):
        self.assertIn('printf -v fields \'%s/attempt-%03d\' "$evidence/$role" "$attempt"', self.script)
        self.assertIn('attempt<=20', self.script)
        self.assertRegex(self.script, r'\$evidence/\$role-attempt-001-update\.result')


class ServiceDrainAdapterTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.root = Path(self.temp.name)
        self.expected = {"task_definition_arn": "arn:aws:ecs:region:123456789012:task-definition/demo-query:1",
                         "image_digest": "sha256:" + "a" * 64}
        self.row = {"task_definition_arn": self.expected["task_definition_arn"],
                    "image_digest": self.expected["image_digest"], "config_sha256": "b" * 64,
                    "admissions_stopped": True}
        self.start, self.end = "2026-11-21T10:00:00Z", "2026-11-21T10:01:00Z"
        self.event = {"event": "service_drain", "drained": True, "uncertainWork": 0,
                      "interrupted": False, "executorTerminationUncertain": False}
        self.write_event()

    def tearDown(self):
        self.temp.cleanup()

    def write_event(self):
        self.path = self.root / "service-drain.json"
        self.path.write_text(json.dumps(self.event, separators=(",", ":")), encoding="utf-8")
        self.row["service_drain_sha256"] = hashlib.sha256(self.path.read_bytes()).hexdigest()

    def validate(self):
        gate.validate_service_drain(self.path, self.row, self.expected, self.start, self.end, "query")

    def test_native_event_accepts_manifest_bound_local_observation(self):
        self.validate()

    def test_executor_uncertainty_true_or_missing_rejected(self):
        for mode in ("true", "missing"):
            with self.subTest(mode=mode):
                if mode == "true":
                    self.event["executorTerminationUncertain"] = True
                else:
                    self.event.pop("executorTerminationUncertain")
                self.write_event()
                with self.assertRaises(gate.Invalid):
                    self.validate()

    def test_interrupted_and_nonzero_work_rejected(self):
        for field, value in (("interrupted", True), ("uncertainWork", 1)):
            with self.subTest(field=field):
                self.event[field] = value
                self.write_event()
                with self.assertRaises(gate.Invalid):
                    self.validate()

    def test_boolean_work_counter_rejected_as_non_integer_counter(self):
        self.event["uncertainWork"] = False
        self.write_event()
        with self.assertRaises(gate.Invalid):
            self.validate()

    def test_raw_hash_and_role_identity_mismatch_rejected(self):
        self.row["service_drain_sha256"] = "0" * 64
        with self.assertRaisesRegex(gate.Invalid, "raw hash mismatch"):
            self.validate()
        self.row["service_drain_sha256"] = hashlib.sha256(self.path.read_bytes()).hexdigest()
        self.row["task_definition_arn"] = "wrong-role-task"
        with self.assertRaisesRegex(gate.Invalid, "identity differs"):
            self.validate()

    def test_event_schema_rejects_unknown_fields(self):
        self.event["extra"] = 1
        self.write_event()
        with self.assertRaisesRegex(gate.Invalid, "unexpected or missing"):
            self.validate()


if __name__ == "__main__":
    unittest.main()
