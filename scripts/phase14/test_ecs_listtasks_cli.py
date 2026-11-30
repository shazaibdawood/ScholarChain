"""Pinned AWS CLI loopback tests for bounded ECS ListTasks serialization."""
from __future__ import annotations

import hashlib
import importlib.util
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import unittest


SOURCE = Path(__file__).with_name("operations.py")
AWS_CLI = Path(r"C:\Users\shaza\AppData\Local\Programs\Amazon\AWSCLIV2\aws.exe")
EXPECTED_CLI_SHA256 = "a7396ba231e73fa9f3126486154301d15a1128780bc8cf27a7823658279a5b8d"
REGION = "us-east-2"
ACCOUNT = "123456789012"
CLUSTER = "arn:aws:ecs:us-east-2:123456789012:cluster/synthetic-cluster"
SERVICE_A = "synthetic-service-a"
SERVICE_B = "synthetic-service-b"
ISSUED_TOKEN = "loopback-issued-next-token"

if not SOURCE.is_file():
    raise RuntimeError("adjacent operations.py is missing")
spec = importlib.util.spec_from_file_location("phase14_ecs_listtasks_operations_under_test", SOURCE)
ops = importlib.util.module_from_spec(spec)
sys.modules[spec.name] = ops
spec.loader.exec_module(ops)


class LoopbackEcsEndpoint:
    """One-process inert ECS JSON endpoint; request headers are never retained."""
    def __init__(self, responses):
        self.responses = list(responses)
        self.requests = []
        self._lock = threading.Lock()
        outer = self

        class Handler(BaseHTTPRequestHandler):
            def do_POST(self):
                length = int(self.headers.get("Content-Length", "0"))
                body = json.loads(self.rfile.read(length).decode("utf-8"))
                target = self.headers.get("X-Amz-Target")
                with outer._lock:
                    outer.requests.append({"target": target, "body": body})
                    response = outer.responses.pop(0) if outer.responses else {}
                payload = json.dumps(response, separators=(",", ":")).encode("utf-8")
                self.send_response(200)
                self.send_header("Content-Type", "application/x-amz-json-1.1")
                self.send_header("Content-Length", str(len(payload)))
                self.end_headers()
                self.wfile.write(payload)

            def log_message(self, _format, *_args):
                # Never log request headers, which include a dummy signed auth header.
                return

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()
        self.endpoint_url = f"http://127.0.0.1:{self.server.server_port}"

    def close(self):
        self.server.shutdown()
        self.server.server_close()
        self.thread.join(timeout=2)


class PinnedCliEcsAdapter:
    """Test adapter invokes the real serializer and pinned CLI against loopback only."""
    def __init__(self, request, endpoint):
        self.request = request
        self.endpoint = endpoint
        self.allowed = {"ecs:ListTasks"}
        self.deadline = 1000
        self._serializer = object.__new__(ops.RealAdapter)
        self._serializer.request = request
        self._serializer.identity = request["identity"]
        self.argv_shapes = []
        self._temp = tempfile.TemporaryDirectory(prefix="SYNTHETIC_NOAUTHORITY-")
        temp = Path(self._temp.name)
        self.config_file = temp / "empty-config"
        self.credentials_file = temp / "empty-credentials"
        self.config_file.write_bytes(b"")
        self.credentials_file.write_bytes(b"")
        self.capture_root = temp / "capture-output"
        self.capture_root.mkdir()
        self._publisher = object.__new__(ops.RealAdapter)
        self._publisher.output = self.capture_root
        self._publisher._sequence_lock = threading.Lock()
        self._publisher._sequence = 0

    def bind(self, allowed, deadline):
        self.allowed, self.deadline = set(allowed), deadline

    def aws(self, service, operation, parameters):
        if (service, operation) != ("ecs", "ListTasks"):
            raise AssertionError("unexpected operation blocked in loopback test adapter")
        argv = self._serializer._custom_aws_argv("ecs:ListTasks", parameters)
        cli_input = json.loads(argv[argv.index("--cli-input-json") + 1])
        self.argv_shapes.append({
            "command": argv[:3],
            "hasCliInputJson": "--cli-input-json" in argv,
            "hasNoPaginate": "--no-paginate" in argv,
            "hasNoCliPager": "--no-cli-pager" in argv,
            "hasMaxResultsFlag": "--max-results" in argv,
            "hasPageSizeFlag": "--page-size" in argv,
            "hasNextTokenFlag": "--next-token" in argv,
            "inputKeys": sorted(cli_input),
        })
        env = {key: value for key, value in os.environ.items()
               if not key.upper().startswith("AWS_")
               and key.upper() not in {"HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY",
                                       "http_proxy", "https_proxy", "all_proxy"}}
        env.update({
            "AWS_ACCESS_KEY_ID": "LOOPBACK_DUMMY_ACCESS_KEY",
            "AWS_SECRET_ACCESS_KEY": "LOOPBACK_DUMMY_SECRET_KEY",
            "AWS_DEFAULT_REGION": REGION,
            "AWS_CONFIG_FILE": str(self.config_file),
            "AWS_SHARED_CREDENTIALS_FILE": str(self.credentials_file),
            "AWS_EC2_METADATA_DISABLED": "true",
            "AWS_MAX_ATTEMPTS": "1",
            "AWS_PAGER": "",
            "NO_PROXY": "127.0.0.1,localhost",
            "no_proxy": "127.0.0.1,localhost",
        })
        # The endpoint option is injected only by this test adapter; production
        # _custom_aws_argv never receives or emits a caller-selected endpoint.
        command = [str(AWS_CLI), "--endpoint-url", self.endpoint,
                   "--region", REGION, *argv[1:]]
        completed = subprocess.run(command, env=env, capture_output=True,
                                   timeout=20, check=False)
        if completed.returncode != 0:
            stderr = completed.stderr or b""
            raise AssertionError(
                f"pinned CLI loopback exit={completed.returncode}; "
                f"stderrBytes={len(stderr)}; stderrSha256={hashlib.sha256(stderr).hexdigest()}"
            )
        if completed.stderr:
            raise AssertionError(
                f"pinned CLI loopback stderrBytes={len(completed.stderr)}; "
                f"stderrSha256={hashlib.sha256(completed.stderr).hexdigest()}"
            )
        response = json.loads(completed.stdout.decode("utf-8"))
        # Reuse the actual safe-capture path so response-issued ECS tokens stay
        # transient just as they do in production while Session receives control.
        return self._publisher._publish_capture(
            str(self.capture_root), "ecs:ListTasks", response, None)

    def close(self):
        self._temp.cleanup()


def make_session(adapter, output, *, max_rows, recipes=None):
    if recipes is None:
        recipes = [{
            "action": "collect_deployment", "service": "ecs", "operation": "ListTasks",
            "parameters": {"cluster": CLUSTER, "serviceName": SERVICE_A},
            "maxCalls": 4, "maxPages": 4, "allowPageToken": True,
        }]
    request = adapter.request if hasattr(adapter, "request") else {
        "runId": "SYNTHETIC-NOAUTHORITY",
        "identity": {"account": ACCOUNT, "region": REGION},
        "deployment": {"resources": {}},
        "actions": ["collect_deployment"],
        "recipes": recipes,
        "bounds": {"maxCalls": 8, "maxBytes": 100000, "maxPages": 8,
                   "maxRows": max_rows, "maxDurationSeconds": 600},
        "cost": {"ledgerSha256": "a" * 64, "cutoffUtc": "2026-11-27T00:00:00Z",
                 "grossCeilingCents": 100, "reconciledGrossCents": 0,
                 "residualReserveCents": 100, "maximumRunCents": 100},
    }
    request["bounds"]["maxRows"] = max_rows
    output.mkdir(parents=True, exist_ok=True)
    session = ops.Session(request, {}, output, adapter, 999, {"ecs:ListTasks"},
                          lambda: 0.0, lambda: 0.0)
    session._identity_result = {"verified": True}
    return session


def session_request(max_rows, *, two_services=False):
    recipes = [{
        "action": "collect_deployment", "service": "ecs", "operation": "ListTasks",
        "parameters": {"cluster": CLUSTER, "serviceName": SERVICE_A},
        "maxCalls": 4, "maxPages": 4, "allowPageToken": True,
    }]
    if two_services:
        recipes.append({
            "action": "collect_deployment", "service": "ecs", "operation": "ListTasks",
            "parameters": {"cluster": CLUSTER, "serviceName": SERVICE_B},
            "maxCalls": 4, "maxPages": 4, "allowPageToken": True,
        })
    return {
        "runId": "SYNTHETIC-NOAUTHORITY",
        "identity": {"account": ACCOUNT, "region": REGION},
        "deployment": {"resources": {}},
        "actions": ["collect_deployment"],
        "recipes": recipes,
        "bounds": {"maxCalls": 8, "maxBytes": 100000, "maxPages": 8,
                   "maxRows": max_rows, "maxDurationSeconds": 600},
        "cost": {"ledgerSha256": "a" * 64, "cutoffUtc": "2026-11-27T00:00:00Z",
                 "grossCeilingCents": 100, "reconciledGrossCents": 0,
                 "residualReserveCents": 100, "maximumRunCents": 100},
    }


class EcsListTasksCliTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        if not AWS_CLI.is_file():
            raise unittest.SkipTest("pinned AWS CLI executable is unavailable")
        actual = hashlib.sha256(AWS_CLI.read_bytes()).hexdigest()
        if actual != EXPECTED_CLI_SHA256:
            raise unittest.SkipTest("pinned AWS CLI binary hash differs from work order")

    def test_low_bound_is_sent_as_api_max_results_without_cli_pagination(self):
        endpoint = LoopbackEcsEndpoint([{"taskArns": []}])
        request = session_request(23)
        adapter = PinnedCliEcsAdapter(request, endpoint.endpoint_url)
        try:
            with tempfile.TemporaryDirectory(prefix="SYNTHETIC_NOAUTHORITY-") as temp:
                session = make_session(adapter, Path(temp) / "evidence", max_rows=23)
                session.aws("ecs", "ListTasks", {"cluster": CLUSTER, "serviceName": SERVICE_A},
                            recipe_index=0)
            self.assertEqual(len(endpoint.requests), 1, "one API page only")
            sent = endpoint.requests[0]
            self.assertEqual(sent.get("target"), "AmazonEC2ContainerServiceV20141113.ListTasks")
            self.assertEqual(sent.get("body", {}).get("cluster"), CLUSTER)
            self.assertEqual(sent.get("body", {}).get("serviceName"), SERVICE_A)
            self.assertEqual(sent.get("body", {}).get("maxResults"), 23)
            self.assertNotIn("nextToken", sent.get("body", {}))
            shape = adapter.argv_shapes[0]
            self.assertTrue(shape["hasCliInputJson"] and shape["hasNoPaginate"] and shape["hasNoCliPager"])
            self.assertFalse(shape["hasMaxResultsFlag"] or shape["hasPageSizeFlag"] or shape["hasNextTokenFlag"])
        finally:
            adapter.close()
            endpoint.close()

    def test_cap_and_response_issued_token_round_trip_through_genuine_session(self):
        endpoint = LoopbackEcsEndpoint([
            {"taskArns": [], "nextToken": ISSUED_TOKEN},
            {"taskArns": []},
        ])
        request = session_request(10000, two_services=True)
        adapter = PinnedCliEcsAdapter(request, endpoint.endpoint_url)
        try:
            with tempfile.TemporaryDirectory(prefix="SYNTHETIC_NOAUTHORITY-") as temp:
                session = make_session(adapter, Path(temp) / "evidence", max_rows=10000,
                                       recipes=request["recipes"])
                first = session.aws("ecs", "ListTasks",
                    {"cluster": CLUSTER, "serviceName": SERVICE_A}, recipe_index=0)
                continuation = session.next_page_parameters(first, 0)
                self.assertIsInstance(continuation, dict, "response-issued continuation expected")
                self.assertEqual(continuation.get("cluster"), CLUSTER)
                self.assertEqual(continuation.get("serviceName"), SERVICE_A)
                self.assertEqual(continuation.get("nextToken"), ISSUED_TOKEN)
                self.assertNotIn("nextToken", first)

                with self.assertRaisesRegex(ops.GateError, "aws_page_token_not_response_issued"):
                    session.aws("ecs", "ListTasks",
                        {"cluster": CLUSTER, "serviceName": SERVICE_A,
                         "nextToken": "not-issued-by-this-recipe"}, recipe_index=0)
                with self.assertRaisesRegex(ops.GateError, "aws_parameters_not_exact_recipe"):
                    session.aws("ecs", "ListTasks",
                        {"cluster": CLUSTER, "serviceName": SERVICE_B,
                         "nextToken": continuation["nextToken"]}, recipe_index=0)
                with self.assertRaisesRegex(ops.GateError, "aws_page_token_not_response_issued"):
                    session.aws("ecs", "ListTasks",
                        {"cluster": CLUSTER, "serviceName": SERVICE_B,
                         "nextToken": continuation["nextToken"]}, recipe_index=1)

                second = session.aws("ecs", "ListTasks", continuation, recipe_index=0)
                self.assertEqual(second.get("taskArns"), [])
            self.assertEqual(len(endpoint.requests), 2, "CLI auto-pagination must stay disabled")
            for sent in endpoint.requests:
                self.assertEqual(sent.get("target"), "AmazonEC2ContainerServiceV20141113.ListTasks")
                self.assertEqual(sent.get("body", {}).get("cluster"), CLUSTER)
                self.assertEqual(sent.get("body", {}).get("serviceName"), SERVICE_A)
                self.assertEqual(sent.get("body", {}).get("maxResults"), 100)
            self.assertNotIn("nextToken", endpoint.requests[0]["body"])
            self.assertEqual(endpoint.requests[1]["body"].get("nextToken"), ISSUED_TOKEN)
            self.assertTrue(all(shape["hasNoPaginate"] and shape["hasCliInputJson"]
                                and not shape["hasMaxResultsFlag"] and not shape["hasPageSizeFlag"]
                                and not shape["hasNextTokenFlag"] for shape in adapter.argv_shapes))
        finally:
            adapter.close()
            endpoint.close()


if __name__ == "__main__":
    unittest.main()
