import importlib.util
import json
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace

MODULE = Path(__file__).with_name("receipts.py")
SPEC = importlib.util.spec_from_file_location("phase12_receipts", MODULE)
receipts = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(receipts)


class ReadinessClassificationTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.root = Path(self.temp.name)
        self.sha = "a" * 40
        cluster = "arn:aws:ecs:us-east-2:123456789012:cluster/demo"
        taskdef = "arn:aws:ecs:us-east-2:123456789012:task-definition/demo-query:1"
        repo = "123456789012.dkr.ecr.us-east-2.amazonaws.com/demo/query"
        role = {"cluster_arn": cluster, "service_name": "query", "task_definition_arn": taskdef,
                "repository_uri": repo, "image_digest": "sha256:" + "b" * 64,
                "expected_running_count": 1}
        manifest = {"source_sha": self.sha, "roles": {name: dict(role, service_name=name,
                    task_definition_arn=taskdef.replace("query:1", name + ":1"),
                    repository_uri=repo.rsplit("/", 1)[0] + "/" + name)
                    for name in receipts.ROLES}}
        self.write("manifest.json", manifest)
        self.write("services.json", {"services": [{"serviceName": "query", "clusterArn": cluster,
                    "serviceArn": "arn:aws:ecs:us-east-2:123456789012:service/demo/query",
                    "status": "ACTIVE", "taskDefinition": taskdef, "desiredCount": 1,
                    "runningCount": 0, "deployments": [{"taskDefinition": taskdef,
                    "rolloutState": "IN_PROGRESS"}]}]})
        self.write("tasks.json", {"tasks": [], "failures": []})
        self.write("definition.json", {"taskDefinition": {"taskDefinitionArn": taskdef,
                    "family": "demo-query", "containerDefinitions": [{"name": "query",
                    "image": repo + "@sha256:" + "b" * 64, "essential": True}]}})
        self.args = SimpleNamespace(manifest=str(self.root / "manifest.json"), source_sha=self.sha,
                    role="query", services=str(self.root / "services.json"), tasks=str(self.root / "tasks.json"),
                    task_definition=str(self.root / "definition.json"))

    def tearDown(self):
        self.temp.cleanup()

    def write(self, name, value):
        (self.root / name).write_text(json.dumps(value), encoding="utf-8")

    def test_expected_service_with_empty_task_list_is_pending(self):
        with self.assertRaises(receipts.Pending):
            receipts.verify_role(self.args)

    def test_wrong_task_definition_is_fatal(self):
        service = json.loads((self.root / "services.json").read_text())
        service["services"][0]["taskDefinition"] += ":wrong"
        self.write("services.json", service)
        with self.assertRaisesRegex(receipts.Invalid, "differs from manifest") as error:
            receipts.verify_role(self.args)
        self.assertNotIsInstance(error.exception, receipts.Pending)

    def test_failed_rollout_is_fatal(self):
        service = json.loads((self.root / "services.json").read_text())
        service["services"][0]["deployments"][0]["rolloutState"] = "FAILED"
        self.write("services.json", service)
        with self.assertRaisesRegex(receipts.Invalid, "failed or unknown"):
            receipts.verify_role(self.args)

    def test_excess_running_count_is_fatal(self):
        service = json.loads((self.root / "services.json").read_text())
        service["services"][0]["runningCount"] = 2
        self.write("services.json", service)
        with self.assertRaisesRegex(receipts.Invalid, "exceeds manifest"):
            receipts.verify_role(self.args)

    def test_labeled_derived_empty_inventory_stays_pending(self):
        self.write("tasks.json", {"evidence_kind": "derived_empty_inventory", "source": "list-tasks.json",
                                  "source_sha256": "c" * 64, "api_called": False,
                                  "tasks": [], "failures": []})
        with self.assertRaisesRegex(receipts.Pending, "not DescribeTasks evidence"):
            receipts.verify_role(self.args)


if __name__ == "__main__":
    unittest.main()
