"""Pure local tests for receipt and deployment evidence validation.

All files are synthetic temporary fixtures. These tests do not invoke cloud tools
and never represent human approval or a deployed service.
"""

from __future__ import annotations

import hashlib
import json
from pathlib import Path
import tempfile
import unittest
from argparse import Namespace

from scripts.phase12 import receipts


SOURCE_SHA = "d68194b694961cc2d278c928c822d9d0236a789d"
ROLES = receipts.ROLES


class ReceiptTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory(prefix="phase12-receipts-")
        self.root = Path(self.temp.name)

    def tearDown(self):
        self.temp.cleanup()

    def put(self, name: str, content: bytes | str) -> Path:
        path = self.root / name
        path.write_bytes(content.encode("utf-8") if isinstance(content, str) else content)
        return path

    def write_json(self, name: str, value) -> Path:
        return self.put(name, json.dumps(value, separators=(",", ":")))

    @staticmethod
    def sha(path: Path) -> str:
        return hashlib.sha256(path.read_bytes()).hexdigest()

    def plan_fixture(self):
        plan = self.put("plan.bin", b"synthetic-plan")
        lock = self.put("lock.hcl", b"synthetic-lock")
        tfvars = self.put("vars.tfvars", b"synthetic-vars")
        backend = self.put("backend.json", b"synthetic-backend-receipt")
        actual = {
            "source_sha": SOURCE_SHA,
            "plan_sha256": self.sha(plan),
            "provider_lock_sha256": self.sha(lock),
            "tfvars_sha256": self.sha(tfvars),
            "backend_receipt_sha256": self.sha(backend),
        }
        receipt_lines = [f"{key}={value}" for key, value in actual.items()]
        receipt_lines.insert(1, "terraform_detailed_exit=2")
        receipt = self.put("plan.receipt", "\n".join(receipt_lines) + "\n")
        signoff = self.write_json("signoff.json", {"status": "HUMAN_APPROVED_EXACT_PLAN", **actual})
        args = Namespace(receipt=str(receipt), plan=str(plan), lock=str(lock), tfvars=str(tfvars),
                         backend_receipt=str(backend), signoff=str(signoff), source_sha=SOURCE_SHA)
        return args, (plan, lock, tfvars, backend, receipt, signoff)

    def test_plan_receipt_and_signoff_require_exact_content_bindings(self):
        args, _ = self.plan_fixture()
        self.assertEqual(receipts.verify_plan(args)["source_sha"], SOURCE_SHA)

    def test_plan_tampering_each_bound_input_or_signoff_is_rejected(self):
        args, paths = self.plan_fixture()
        for path in paths:
            with self.subTest(path=path.name):
                original = path.read_bytes()
                path.write_bytes(original + b"tampered")
                with self.assertRaises(receipts.Invalid):
                    receipts.verify_plan(args)
                path.write_bytes(original)

    def test_receipts_reject_duplicate_json_keys(self):
        duplicate = self.put("duplicate.json", b'{"status":"a","status":"b"}')
        with self.assertRaisesRegex(receipts.Invalid, "duplicate JSON key"):
            receipts.json_file(str(duplicate))

    def test_receipts_reject_oversized_inputs(self):
        oversized = self.put("large.json", b"x" * (receipts.MAX_BYTES + 1))
        with self.assertRaisesRegex(receipts.Invalid, "exceeds"):
            receipts.read_bytes(str(oversized))

    def test_receipts_reject_symlink_inputs(self):
        oversized = self.put("large.json", b"x" * (receipts.MAX_BYTES + 1))
        link = self.root / "linked.json"
        try:
            link.symlink_to(oversized)
        except (OSError, NotImplementedError) as exc:
            self.skipTest(f"native symlink check unavailable without Windows privilege: {exc}")
        with self.assertRaisesRegex(receipts.Invalid, "non-symlink"):
            receipts.read_bytes(str(link))

    def manifest_fixture(self):
        rows = {}
        for index, role in enumerate(ROLES):
            rows[role] = {
                "cluster_arn": "arn:aws:ecs:us-east-2:123456789012:cluster/scholarchain-local",
                "service_name": role,
                "task_definition_arn": f"arn:aws:ecs:us-east-2:123456789012:task-definition/scholarchain-local-{role}:1",
                "repository_uri": f"123456789012.dkr.ecr.us-east-2.amazonaws.com/scholarchain-local/{role}",
                "image_digest": "sha256:" + f"{index + 1:064x}",
                "expected_running_count": 1,
            }
        return self.write_json("manifest.json", {"source_sha": SOURCE_SHA, "roles": rows}), rows

    def test_manifest_requires_full_source_sha_and_immutable_image_digests(self):
        manifest, _ = self.manifest_fixture()
        self.assertEqual(len(receipts.verify_manifest(str(manifest), SOURCE_SHA)["roles"]), 7)
        malformed = json.loads(manifest.read_text())
        malformed["source_sha"] = SOURCE_SHA[:12]
        manifest.write_text(json.dumps(malformed))
        with self.assertRaises(receipts.Invalid):
            receipts.verify_manifest(str(manifest), SOURCE_SHA)
        malformed["source_sha"] = SOURCE_SHA
        malformed["roles"][ROLES[0]]["image_digest"] = "latest"
        manifest.write_text(json.dumps(malformed))
        with self.assertRaises(receipts.Invalid):
            receipts.verify_manifest(str(manifest), SOURCE_SHA)

    def test_role_evidence_rejects_empty_wrong_revision_digest_and_zero_running(self):
        manifest, rows = self.manifest_fixture()
        role = ROLES[0]
        row = rows[role]
        service_arn = f"arn:aws:ecs:us-east-2:123456789012:service/scholarchain-local/{role}"
        services = {"failures": [], "services": [{"serviceName": role, "serviceArn": service_arn, "clusterArn": row["cluster_arn"],
                                   "status": "ACTIVE", "taskDefinition": row["task_definition_arn"], "desiredCount": 1,
                                   "runningCount": 1, "deployments": [{"rolloutState": "COMPLETED",
                                   "taskDefinition": row["task_definition_arn"]}]}]}
        task_arn = f"arn:aws:ecs:us-east-2:123456789012:task/scholarchain-local/{'a' * 32}"
        tasks = {"failures": [], "tasks": [{"taskArn": task_arn, "clusterArn": row["cluster_arn"],
                "taskDefinitionArn": row["task_definition_arn"], "group": "service:" + role,
                "desiredStatus": "RUNNING", "lastStatus": "RUNNING", "containers":
                [{"name": role, "image": row["repository_uri"] + ":" + SOURCE_SHA,
                  "imageDigest": row["image_digest"], "lastStatus": "RUNNING"}]}]}
        definition = {"taskDefinition": {"taskDefinitionArn": row["task_definition_arn"],
                      "family": f"scholarchain-local-{role}", "containerDefinitions":
                      [{"name": role, "essential": True, "image": row["repository_uri"] + ":" + SOURCE_SHA}]}}
        paths = [self.write_json("services.json", services), self.write_json("tasks.json", tasks),
                 self.write_json("definition.json", definition)]

        def check():
            return receipts.verify_role(Namespace(manifest=str(manifest), source_sha=SOURCE_SHA,
                                                   role=role, services=str(paths[0]), tasks=str(paths[1]),
                                                   task_definition=str(paths[2])))

        paths[1].write_text('{"failures":[],"tasks":[]}')
        with self.assertRaises(receipts.Invalid):
            check()  # Empty fixture is never accepted as service evidence.
        paths[1].write_text(json.dumps(tasks))
        self.assertEqual(check(), None)  # Valid synthetic fixture prints a receipt only.
        bad = json.loads(paths[0].read_text())
        bad["services"][0]["taskDefinition"] = "arn:aws:ecs:us-east-2:123456789012:task-definition/old:1"
        paths[0].write_text(json.dumps(bad))
        with self.assertRaises(receipts.Invalid):
            check()
        paths[0].write_text(json.dumps(services))
        bad_tasks = {"failures": [], "tasks": [{"taskArn": task_arn, "clusterArn": row["cluster_arn"],
                     "taskDefinitionArn": row["task_definition_arn"], "lastStatus": "RUNNING",
                     "containers": [{"name": role, "imageDigest": "sha256:" + "0" * 64}]}]}
        paths[1].write_text(json.dumps(bad_tasks))
        with self.assertRaises(receipts.Invalid):
            check()
        paths[1].write_text(json.dumps({"failures": [], "tasks": []}))
        with self.assertRaises(receipts.Invalid):
            check()

    def test_role_evidence_binds_exact_identity_inventory_and_image_digest(self):
        manifest, rows = self.manifest_fixture()
        role = ROLES[0]
        row = rows[role]
        task_arn = f"arn:aws:ecs:us-east-2:123456789012:task/scholarchain-local/{'b' * 32}"
        service = {"serviceName": role, "serviceArn": f"arn:aws:ecs:us-east-2:123456789012:service/scholarchain-local/{role}",
                   "clusterArn": row["cluster_arn"], "status": "ACTIVE",
                   "taskDefinition": row["task_definition_arn"], "desiredCount": 1, "runningCount": 1,
                   "deployments": [{"rolloutState": "COMPLETED", "taskDefinition": row["task_definition_arn"]}]}
        task = {"taskArn": task_arn, "clusterArn": row["cluster_arn"], "taskDefinitionArn": row["task_definition_arn"],
                "group": "service:" + role, "desiredStatus": "RUNNING", "lastStatus": "RUNNING",
                "containers": [{"name": role, "image": row["repository_uri"] + ":" + SOURCE_SHA,
                                "imageDigest": row["image_digest"], "lastStatus": "RUNNING"}]}
        definition = {"taskDefinitionArn": row["task_definition_arn"], "family": f"scholarchain-local-{role}",
                      "containerDefinitions": [{"name": role, "essential": True,
                          "image": row["repository_uri"] + ":" + SOURCE_SHA}]}
        service_path = self.write_json("identity-service.json", {"services": [service]})
        tasks_path = self.write_json("identity-tasks.json", {"failures": [], "tasks": [task]})
        definition_path = self.write_json("identity-definition.json", {"taskDefinition": definition})

        def check():
            return receipts.verify_role(Namespace(manifest=str(manifest), source_sha=SOURCE_SHA, role=role,
                services=str(service_path), tasks=str(tasks_path), task_definition=str(definition_path)))

        check()
        rejects = []
        for key, value in (("serviceName", "other"), ("clusterArn", row["cluster_arn"] + "-other"),
                           ("status", "DRAINING")):
            changed = dict(service); changed[key] = value; rejects.append(({"services": [changed]}, None, None))
        changed = dict(service); changed["taskDefinition"] += "-other"; rejects.append(({"services": [changed]}, None, None))
        rejects.append(({"failures": [{"reason": "MISSING"}], "services": [service]}, None, None))
        changed_task = dict(task); changed_task["clusterArn"] += "-other"; rejects.append((None, {"failures": [], "tasks": [changed_task]}, None))
        changed_task = dict(task); changed_task["lastStatus"] = "STOPPED"; rejects.append((None, {"failures": [], "tasks": [changed_task]}, None))
        changed_task = dict(task); changed_task["group"] = "service:other"; rejects.append((None, {"failures": [], "tasks": [changed_task]}, None))
        changed_task = dict(task); changed_task["desiredStatus"] = "STOPPED"; rejects.append((None, {"failures": [], "tasks": [changed_task]}, None))
        rejects.append((None, {"failures": [{"reason": "NOT_FOUND"}], "tasks": [task]}, None))
        rejects.append((None, {"failures": [], "tasks": [task, task]}, None))
        for bad_containers in (
            [{**task["containers"][0], "image": row["repository_uri"] + ":wrong"}],
            [{**task["containers"][0], "name": "other"}],
            [task["containers"][0], {"name": "sidecar", "image": "sidecar:1", "imageDigest": row["image_digest"], "lastStatus": "RUNNING"}],
        ):
            changed_task = dict(task); changed_task["containers"] = bad_containers
            rejects.append((None, {"failures": [], "tasks": [changed_task]}, None))
        for field, value in (("taskDefinitionArn", definition["taskDefinitionArn"] + "-other"),
                             ("family", "other")):
            changed = dict(definition); changed[field] = value; rejects.append((None, None, {"taskDefinition": changed}))
        changed_service = dict(service); changed_service["status"] = "DRAINING"
        rejects.append(({"services": [changed_service]}, None, None))
        for containers in ([{**definition["containerDefinitions"][0], "name": "other"}],
                           [definition["containerDefinitions"][0], definition["containerDefinitions"][0]],
                           [definition["containerDefinitions"][0], {"name": "sidecar", "essential": False, "image": "sidecar:1"}],
                           [{**definition["containerDefinitions"][0], "essential": False}]):
            changed = dict(definition); changed["containerDefinitions"] = containers
            rejects.append((None, None, {"taskDefinition": changed}))
        for bad_service, bad_tasks, bad_definition in rejects:
            with self.subTest(service=bad_service, tasks=bad_tasks, definition=bad_definition):
                service_path.write_text(json.dumps(bad_service or {"failures": [], "services": [service]}))
                tasks_path.write_text(json.dumps(bad_tasks or {"failures": [], "tasks": [task]}))
                definition_path.write_text(json.dumps(bad_definition or {"taskDefinition": definition}))
                with self.assertRaises(receipts.Invalid):
                    check()
        service_path.write_text(json.dumps({"failures": [], "services": [service]}))
        wrong_digest = {**task, "containers": [{"name": role, "imageDigest": "sha256:" + "0" * 64}]}
        tasks_path.write_text(json.dumps({"failures": [], "tasks": [wrong_digest]}))
        with self.assertRaises(receipts.Invalid):
            check()
        bad_services = json.loads(service_path.read_text())
        bad_services["services"][0]["runningCount"] = 0
        service_path.write_text(json.dumps(bad_services))
        with self.assertRaises(receipts.Invalid):
            check()


if __name__ == "__main__":
    unittest.main()
