"""Regression for digest-pinned and legacy source-tagged role images."""

from __future__ import annotations

import copy
import json
from pathlib import Path
import tempfile
from argparse import Namespace
import unittest

from tests.phase12 import test_receipts as receipt_test_helpers
from scripts.phase12 import receipts

SOURCE_SHA = receipt_test_helpers.SOURCE_SHA
ROLES = receipt_test_helpers.ROLES


class Phase12RoleImageCompatibilityTests(unittest.TestCase):
    def setUp(self):
        self.helper = receipt_test_helpers.ReceiptTests()
        self.helper.temp = tempfile.TemporaryDirectory(prefix="_phase14-receipts-", dir=Path(__file__).parent)
        self.helper.root = Path(self.helper.temp.name)

    def tearDown(self):
        self.helper.tearDown()

    def _role_evidence(self, role):
        manifest, rows = self.helper.manifest_fixture()
        row = rows[role]
        task_arn = f"arn:aws:ecs:us-east-2:123456789012:task/scholarchain-local/{'c' * 32}"
        service = {"serviceName": role,
                   "serviceArn": f"arn:aws:ecs:us-east-2:123456789012:service/scholarchain-local/{role}",
                   "clusterArn": row["cluster_arn"], "status": "ACTIVE",
                   "taskDefinition": row["task_definition_arn"], "desiredCount": 1, "runningCount": 1,
                   "deployments": [{"rolloutState": "COMPLETED", "taskDefinition": row["task_definition_arn"]}]}
        image_digest = row["image_digest"]
        task = {"taskArn": task_arn, "clusterArn": row["cluster_arn"],
                "taskDefinitionArn": row["task_definition_arn"], "group": "service:" + role,
                "desiredStatus": "RUNNING", "lastStatus": "RUNNING",
                "containers": [{"name": role, "image": row["repository_uri"] + "@" + image_digest,
                                "imageDigest": image_digest, "lastStatus": "RUNNING"}]}
        definition = {"taskDefinitionArn": row["task_definition_arn"],
                      "family": f"scholarchain-local-{role}",
                      "containerDefinitions": [{"name": role, "essential": True,
                          "image": row["repository_uri"] + "@" + image_digest}]}
        paths = [self.helper.write_json("compat-services.json", {"failures": [], "services": [service]}),
                 self.helper.write_json("compat-tasks.json", {"failures": [], "tasks": [task]}),
                 self.helper.write_json("compat-definition.json", {"taskDefinition": definition})]
        args = Namespace(manifest=str(manifest), source_sha=SOURCE_SHA, role=role,
                         services=str(paths[0]), tasks=str(paths[1]), task_definition=str(paths[2]))
        return args, row, task, definition, paths

    def test_accepts_digest_uri_and_legacy_exact_source_tag_with_digest_binding(self):
        args, row, task, definition, paths = self._role_evidence(ROLES[0])
        receipts.verify_role(args)
        task["containers"][0]["image"] = row["repository_uri"] + ":" + SOURCE_SHA
        definition["containerDefinitions"][0]["image"] = row["repository_uri"] + ":" + SOURCE_SHA
        paths[1].write_text(json.dumps({"failures": [], "tasks": [task]}))
        paths[2].write_text(json.dumps({"taskDefinition": definition}))
        receipts.verify_role(args)
        task["containers"][0]["imageDigest"] = "sha256:" + "0" * 64
        paths[1].write_text(json.dumps({"failures": [], "tasks": [task]}))
        with self.assertRaises(receipts.Invalid):
            receipts.verify_role(args)

    def test_rejects_wrong_digest_tag_task_revision_account_and_region(self):
        for role in ROLES:
            args, row, task, definition, paths = self._role_evidence(role)
            cases = []
            bad = copy.deepcopy(task); bad["containers"][0]["image"] = row["repository_uri"] + "@sha256:" + "0" * 64
            cases.append(("wrong digest", bad, definition))
            bad = copy.deepcopy(task); bad["containers"][0]["image"] = row["repository_uri"] + ":wrong"
            cases.append(("wrong tag", bad, definition))
            baddef = copy.deepcopy(definition); baddef["taskDefinitionArn"] += "-wrong"
            cases.append(("wrong revision", task, baddef))
            bad = copy.deepcopy(task); bad["taskArn"] = bad["taskArn"].replace(":us-east-2:", ":us-west-2:")
            cases.append(("wrong Region", bad, definition))
            for label, badtask, baddef in cases:
                with self.subTest(role=role, case=label):
                    paths[1].write_text(json.dumps({"failures": [], "tasks": [badtask]}))
                    paths[2].write_text(json.dumps({"taskDefinition": baddef}))
                    with self.assertRaises(receipts.Invalid):
                        receipts.verify_role(args)
        args, row, task, definition, paths = self._role_evidence(ROLES[0])
        manifest_path = self.helper.root / "manifest.json"
        manifest = json.loads(manifest_path.read_text())
        manifest["roles"][args.role]["cluster_arn"] = "arn:aws:ecs:us-east-2:000000000000:cluster/scholarchain-local"
        manifest_path.write_text(json.dumps(manifest))
        with self.assertRaises(receipts.Invalid):
            receipts.verify_role(args)


if __name__ == "__main__":
    unittest.main()
