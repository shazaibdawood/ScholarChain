from __future__ import annotations

import hashlib
import importlib.util
import json
import shutil
import tempfile
import unittest
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
SPEC = importlib.util.spec_from_file_location("candidate_private_loader_launch", ROOT / "scripts/phase14/private_loader_launch.py")
launch = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(launch)


def canonical(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":")).encode("utf-8")


def sha(raw):
    return hashlib.sha256(raw).hexdigest()


class PrivateLoaderLaunchTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.root = Path(self.temp.name) / "checkout"
        (self.root / "scripts/phase14").mkdir(parents=True)
        shutil.copyfile(ROOT / "scripts/phase14/private_loader_launch.py", self.root / "scripts/phase14/private_loader_launch.py")
        shutil.copyfile(ROOT / "scripts/phase14/private_loader_bootstrap.py", self.root / "scripts/phase14/private_loader_bootstrap.py")
        self.bootstrap = (self.root / "scripts/phase14/private_loader_bootstrap.py").read_bytes()
        self.request = {
            "schema": launch.REQUEST_SCHEMA, "requestId": "loader-run-20261126-01",
            "createdUtc": "2026-11-26T01:00:00Z", "expiresUtc": "2026-11-26T03:00:00Z",
            "account": launch.ACCOUNT, "region": launch.REGION, "profile": launch.PROFILE,
            "principalArn": "arn:aws:iam::001531385091:role/phase15-deploy",
            "principalUserId": "AROA1234567890EXAMPLE:phase15",
            "source": {
                "commit": "1" * 40, "tree": "2" * 40,
                "launcherSha256": sha((ROOT / "scripts/phase14/private_loader_launch.py").read_bytes()),
                "bootstrapSha256": sha(self.bootstrap), "operatorManifestSha256": "3" * 64,
                "operatorImageSourceCommit": "4" * 40, "operatorImageSourceTree": "5" * 40,
                "appBaseSourceCommit": launch.APP_BASE_SOURCE_COMMIT,
            },
            "runtime": {
                "hostAwsCliPath": r"C:\Users\shaza\Tools\aws.exe", "hostAwsCliSha256": "6" * 64,
                "containerAwsCliPath": "/usr/local/bin/aws", "containerAwsCliSha256": "7" * 64,
                "windowsPlanSha256": "a" * 64,
                "boundedCommandSha256": "8" * 64, "runtimeContextSha256": "9" * 64,
            },
            "plan": {"sourceCommit": "1" * 40, "sourceTree": "2" * 40,
                "savedPlanSha256": "a" * 64, "safeProjectionSha256": "b" * 64,
                "reviewSha256": "c" * 64, "backendStateSha256": "d" * 64,
                "stateLineage": "11111111-2222-3333-4444-555555555555", "stateSerial": 176},
            "task": {
                "clusterArn": "arn:aws:ecs:us-east-2:001531385091:cluster/scholarchain",
                "taskDefinitionArn": "arn:aws:ecs:us-east-2:001531385091:task-definition/scholarchain-loader:1",
                "taskRoleArn": "arn:aws:iam::001531385091:role/scholarchain-loader-task",
                "executionRoleArn": "arn:aws:iam::001531385091:role/scholarchain-loader-execution",
                "imageRepositoryUri": "001531385091.dkr.ecr.us-east-2.amazonaws.com/scholarchain-course-local/worker",
                "operatorImageUri": "001531385091.dkr.ecr.us-east-2.amazonaws.com/scholarchain-course-local/worker@sha256:" + "e" * 64,
                "operatorImageDigest": "e" * 64,
                "loaderImageUri": "001531385091.dkr.ecr.us-east-2.amazonaws.com/scholarchain-course-local/worker@sha256:" + "f" * 64,
                "loaderImageDigest": "f" * 64, "fargatePlatformVersion": "1.4.0",
                "logGroupName": "/scholarchain/local/published-storage-loader",
                "subnetIds": ["subnet-12345678"], "securityGroupId": "sg-12345678", "runId": "run-10k-01",
            },
            "requestObject": {"bucket": launch.ARTIFACT_BUCKET,
                "key": "phase15/loader-input/run-10k-01/request.json", "versionId": "version-1",
                "sha256": "1" * 64, "byteLength": 1234, "kmsKeyArn": None},
            "artifactScope": {"bucket": launch.ARTIFACT_BUCKET, "artifactPrefix": "graph/run_id=run-10k-01/",
                "outputPrefix": "graph/neptune-load/run_id=run-10k-01/",
                "applicationManifestPrefix": "graph/neptune-load-manifests/run_id=run-10k-01/",
                "tableArns": ["arn:aws:dynamodb:us-east-2:001531385091:table/scholarchain-ArtifactRegistry"],
                "neptuneResourceArn": "arn:aws:neptune-db:us-east-2:001531385091:cluster-" + "a" * 32 + "/*"},
            "bounds": {"maxDurationSeconds": 1800, "pollIntervalSeconds": 10, "maxOutputBytes": 65536},
        }
        self.now = datetime(2026, 11, 26, 1, 1, tzinfo=timezone.utc)
        self.request_raw = canonical(self.request)
        self.approval = {"schema": launch.APPROVAL_SCHEMA, "status": launch.APPROVAL_STATUS,
            "requestSha256": sha(self.request_raw), "expiresUtc": "2026-11-26T02:00:00Z",
            "coordinatorDecisionId": "decision-01", "coordinatorReceiptSha256": "2" * 64,
            "planSha256": "a" * 64, "taskDefinitionArn": self.request["task"]["taskDefinitionArn"]}
        self.approval_raw = canonical(self.approval)

    def tearDown(self):
        self.temp.cleanup()

    def _validate(self):
        return launch.validate(self.request, self.approval, sha(self.request_raw), sha(self.approval_raw),
            sha(self.approval_raw), self.root, self.now)

    def test_valid_typed_request_binds_three_source_identities_and_exact_approval(self):
        got = self._validate()
        self.assertEqual(got["requestHash"], sha(self.request_raw))
        self.assertEqual(self.request["source"]["appBaseSourceCommit"], "8edcd46c5dde47e29226bbf38a9de9515f5ffea1")
        self.assertNotEqual(self.request["source"]["commit"], self.request["source"]["operatorImageSourceCommit"])
        self.assertNotEqual(self.request["source"]["appBaseSourceCommit"], self.request["source"]["operatorImageSourceCommit"])

    def test_app_source_cannot_be_mislabeled_as_operator_image_source(self):
        self.request["source"]["appBaseSourceCommit"] = "0" * 40
        self.request_raw = canonical(self.request)
        self.approval["requestSha256"] = sha(self.request_raw)
        self.approval_raw = canonical(self.approval)
        with self.assertRaises(launch.Refused):
            self._validate()

    def test_runtime_requires_explicit_windows_plan_hash(self):
        del self.request["runtime"]["windowsPlanSha256"]
        self.request_raw = canonical(self.request)
        self.approval["requestSha256"] = sha(self.request_raw)
        self.approval_raw = canonical(self.approval)
        with self.assertRaises(launch.Refused):
            self._validate()

    def test_pinned_module_mismatch_refuses_before_import_side_effect(self):
        module_root = self.root / "scripts/phase12"
        module_root.mkdir(parents=True)
        marker = self.root / "import-was-executed"
        planner = module_root / "windows-plan.py"
        planner.write_text(f"from pathlib import Path\nPath({str(marker)!r}).write_text('bad')\n", encoding="utf-8")
        with self.assertRaisesRegex(launch.Refused, "windows_plan_pin_mismatch"):
            launch._load_pinned_module("tampered_plan_probe", planner, self.root, "0" * 64,
                "windows_plan_pin_mismatch")
        self.assertFalse(marker.exists())

    def test_pinned_module_rejects_path_escape_and_oversize_before_import(self):
        outside = Path(self.temp.name) / "outside.py"
        outside.write_text("raise RuntimeError('must not execute')\n", encoding="utf-8")
        with self.assertRaisesRegex(launch.Refused, "pinned_helper_path_invalid"):
            launch._load_pinned_module("escape_probe", outside, self.root, sha(outside.read_bytes()),
                "unexpected_hash_reason")
        huge = self.root / "scripts/phase12/huge.py"
        huge.parent.mkdir(parents=True, exist_ok=True)
        huge.write_bytes(b"#" + b"x" * launch.MAX_PINNED_SOURCE)
        with self.assertRaisesRegex(launch.Refused, "pinned_helper_path_invalid"):
            launch._load_pinned_module("oversize_probe", huge, self.root, sha(huge.read_bytes()),
                "unexpected_hash_reason")

    def test_request_override_contains_only_exact_s3_scalars_and_stays_bounded(self):
        params = launch._run_params(self.request)
        self.assertEqual(params["count"], 1)
        self.assertIs(params["enableExecuteCommand"], False)
        self.assertEqual(params["networkConfiguration"]["awsvpcConfiguration"]["assignPublicIp"], "DISABLED")
        env = params["overrides"]["containerOverrides"][0]["environment"]
        self.assertLessEqual(len(canonical(params)), 8192)
        self.assertEqual({row["name"] for row in env}, {
            "SC_LOADER_TASK_DEFINITION_ARN", "SC_LOADER_REQUEST_BUCKET", "SC_LOADER_REQUEST_PREFIX",
            "SC_LOADER_REQUEST_KEY", "SC_LOADER_REQUEST_VERSION_ID", "SC_LOADER_REQUEST_SHA256", "SC_LOADER_REQUEST_BYTES"})
        self.assertEqual(next(x["value"] for x in env if x["name"] == "SC_LOADER_REQUEST_KEY"), self.request["requestObject"]["key"])

    def test_task_definition_is_exact_and_rejects_extra_credentials_or_command(self):
        containers = list(launch._expected_containers(self.request, self.bootstrap.decode("utf-8")).values())
        response = {"taskDefinition": {"taskDefinitionArn": self.request["task"]["taskDefinitionArn"],
            "taskRoleArn": self.request["task"]["taskRoleArn"], "executionRoleArn": self.request["task"]["executionRoleArn"],
            "networkMode": "awsvpc", "cpu": "1024", "memory": "4096", "requiresCompatibilities": ["FARGATE"],
            "runtimePlatform": {"operatingSystemFamily": "LINUX", "cpuArchitecture": "X86_64"},
            "volumes": [{"name": "loader_request"}], "containerDefinitions": containers}}
        launch.validate_task_definition(response, self.request, self.bootstrap.decode("utf-8"))
        bad = json.loads(json.dumps(response))
        bad["taskDefinition"]["containerDefinitions"][0]["environment"].append({"name": "AWS_SECRET_ACCESS_KEY", "value": "x"})
        with self.assertRaises(launch.Refused):
            launch.validate_task_definition(bad, self.request, self.bootstrap.decode("utf-8"))

    def test_one_fake_run_completes_and_no_run_task_retry_occurs(self):
        td_response = {"taskDefinition": {"taskDefinitionArn": self.request["task"]["taskDefinitionArn"],
            "taskRoleArn": self.request["task"]["taskRoleArn"], "executionRoleArn": self.request["task"]["executionRoleArn"],
            "networkMode": "awsvpc", "cpu": "1024", "memory": "4096", "requiresCompatibilities": ["FARGATE"],
            "runtimePlatform": {"operatingSystemFamily": "LINUX", "cpuArchitecture": "X86_64"},
            "volumes": [{"name": "loader_request"}],
            "containerDefinitions": list(launch._expected_containers(self.request, self.bootstrap.decode("utf-8")).values())}}
        task_arn = "arn:aws:ecs:us-east-2:001531385091:task/scholarchain/task-1234"
        containers = [
            {"name": "loader-bootstrap", "imageDigest": "sha256:" + "e" * 64, "exitCode": 0},
            {"name": "private-storage-loader", "imageDigest": "sha256:" + "f" * 64, "exitCode": 0},
        ]
        task = {"taskArn": task_arn, "clusterArn": self.request["task"]["clusterArn"],
            "taskDefinitionArn": self.request["task"]["taskDefinitionArn"], "lastStatus": "STOPPED", "desiredStatus": "STOPPED",
            "tags": [{"key": "scholarchain:run-id", "value": "run-10k-01"},
                     {"key": "scholarchain:plan-sha256", "value": "a" * 64}], "containers": containers}
        calls = []
        def runner(args, label, _deadline):
            calls.append(label)
            if label == "identity":
                return {"Account": launch.ACCOUNT, "Arn": self.request["principalArn"], "UserId": self.request["principalUserId"]}
            if label == "task-definition": return td_response
            if label == "run-task":
                return {"tasks": [{k: task[k] for k in ("taskArn", "clusterArn", "taskDefinitionArn", "lastStatus", "desiredStatus")}], "failures": []}
            if label.startswith("describe-"): return {"tasks": [task], "failures": []}
            raise AssertionError(label)
        request_path = self.root.parent / "request.json"
        approval_path = self.root.parent / "approval.json"
        request_path.write_bytes(self.request_raw)
        approval_path.write_bytes(self.approval_raw)
        output = self.root.parent / "out"
        result = launch.execute(request_path, approval_path, sha(self.approval_raw), output,
            source_root=self.root, runner=runner, wall_clock=lambda: self.now, clock=lambda: 100.0, sleep=lambda _: None)
        self.assertEqual(result["status"], "LOADER_COMPLETED")
        self.assertEqual(calls.count("run-task"), 1)
        self.assertEqual(calls, ["identity", "task-definition", "run-task", "describe-001"])

    def test_uncertain_run_task_with_one_returned_task_gets_one_stop_attempt(self):
        td_response = {"taskDefinition": {"taskDefinitionArn": self.request["task"]["taskDefinitionArn"],
            "taskRoleArn": self.request["task"]["taskRoleArn"], "executionRoleArn": self.request["task"]["executionRoleArn"],
            "networkMode": "awsvpc", "cpu": "1024", "memory": "4096", "requiresCompatibilities": ["FARGATE"],
            "runtimePlatform": {"operatingSystemFamily": "LINUX", "cpuArchitecture": "X86_64"},
            "volumes": [{"name": "loader_request"}],
            "containerDefinitions": list(launch._expected_containers(self.request, self.bootstrap.decode("utf-8")).values())}}
        task = {"taskArn": "arn:aws:ecs:us-east-2:001531385091:task/scholarchain/task-partial",
            "clusterArn": self.request["task"]["clusterArn"],
            "taskDefinitionArn": self.request["task"]["taskDefinitionArn"]}
        calls = []
        def runner(args, label, _deadline):
            calls.append(label)
            if label == "identity":
                return {"Account": launch.ACCOUNT, "Arn": self.request["principalArn"], "UserId": self.request["principalUserId"]}
            if label == "task-definition": return td_response
            if label == "run-task": return {"tasks": [task], "failures": [{"reason": "synthetic"}]}
            if label == "stop-after-run-task-uncertainty": return {"task": task}
            raise AssertionError(label)
        request_path = self.root.parent / "partial-request.json"
        approval_path = self.root.parent / "partial-approval.json"
        request_path.write_bytes(self.request_raw)
        approval_path.write_bytes(self.approval_raw)
        result = launch.execute(request_path, approval_path, sha(self.approval_raw), self.root.parent / "partial-out",
            source_root=self.root, runner=runner, wall_clock=lambda: self.now, clock=lambda: 100.0, sleep=lambda _: None)
        self.assertEqual(result["status"], "UNKNOWN_NO_RETRY")
        self.assertEqual(result["taskArn"], task["taskArn"])
        self.assertEqual(calls.count("run-task"), 1)
        self.assertEqual(calls.count("stop-after-run-task-uncertainty"), 1)
        self.assertEqual(calls, ["identity", "task-definition", "run-task", "stop-after-run-task-uncertainty"])

    def test_invalid_source_fails_before_any_fake_aws_call(self):
        self.request["source"]["launcherSha256"] = "0" * 64
        self.request_raw = canonical(self.request)
        self.approval["requestSha256"] = sha(self.request_raw)
        self.approval_raw = canonical(self.approval)
        request_path = self.root.parent / "bad-request.json"
        approval_path = self.root.parent / "bad-approval.json"
        request_path.write_bytes(self.request_raw)
        approval_path.write_bytes(self.approval_raw)
        calls = []
        with self.assertRaises(launch.Refused):
            launch.execute(request_path, approval_path, sha(self.approval_raw), self.root.parent / "no-output",
                source_root=self.root, runner=lambda *args: calls.append(args), wall_clock=lambda: self.now)
        self.assertEqual(calls, [])


if __name__ == "__main__":
    unittest.main()
