"""Offline adversarial tests for the Phase 12 smoke workflow.

The smoke_candidate function is byte-extracted from the candidate entrypoint and
called in a temporary harness. This exercises only the function with synthetic
manifests and fake aws/curl commands; it is not proof that the guarded entrypoint
can operate. test_script_safety separately asserts the original LOCAL_ONLY CLI
guard remains final and refuses operational routes.
"""

from __future__ import annotations

import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[2]
SMOKE = ROOT / "scripts" / "phase12" / "smoke-test.sh"
COMMON = ROOT / "scripts" / "phase12" / "common.sh"
ROLES = ("query", "graph", "vector", "ranking", "synthesis", "verification", "worker")
SOURCE_SHA = "d68194b694961cc2d278c928c822d9d0236a789d"
FROZEN_SMOKE_SHA256 = "5c9c1ddf6a00297f4f20dc9392a7b4f07df02f705b69f5cdc313fea9242a6027"


def extract_function(source: str) -> str:
    start = source.index("smoke_candidate() {")
    end = source.index("\n}\n\nrequire_cloud_authorization", start) + 2
    return source[start:end]


class SmokeSharedDeadlineTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.smoke_bytes = SMOKE.read_bytes()
        cls.smoke_sha256 = hashlib.sha256(cls.smoke_bytes).hexdigest()
        if cls.smoke_sha256 != FROZEN_SMOKE_SHA256:
            raise RuntimeError(f"smoke-test.sh is not the frozen source: {cls.smoke_sha256}")
        cls.function = extract_function(cls.smoke_bytes.decode("utf-8"))
        cls.bash = os.environ.get("PHASE12_BASH") or shutil.which("bash")
        if not cls.bash:
            candidate = Path(r"C:\Program Files\Git\usr\bin\bash.exe")
            cls.bash = str(candidate) if candidate.is_file() else None
        if not cls.bash:
            raise unittest.SkipTest("Bash is required for isolated smoke function tests")
        if os.name != "posix":
            raise unittest.SkipTest("bounded-command process supervision requires POSIX")

    def setUp(self):
        self.temp = tempfile.TemporaryDirectory(prefix="phase12-smoke-offline-")
        self.root = Path(self.temp.name)
        self.bin = self.root / "bin"
        self.bin.mkdir()
        self.evidence = self.root / "evidence"
        self.manifest = self.root / "manifest.json"
        self.rows = {}
        for index, role in enumerate(ROLES):
            self.rows[role] = {
                "cluster_arn": "arn:aws:ecs:us-east-2:123456789012:cluster/scholarchain-local",
                "service_name": role,
                "task_definition_arn": f"arn:aws:ecs:us-east-2:123456789012:task-definition/scholarchain-local-{role}:1",
                "repository_uri": f"123456789012.dkr.ecr.us-east-2.amazonaws.com/scholarchain-local/{role}",
                "image_digest": "sha256:" + f"{index + 1:064x}",
                "expected_running_count": 1,
            }
        self.manifest.write_text(json.dumps({"source_sha": SOURCE_SHA, "roles": self.rows}), encoding="utf-8")
        self._write("aws", self._aws_shim())
        self._write("curl", self._curl_shim())
        self._write("python3", self._python_shim())
        self.log = self.root / "commands.jsonl"
        self.harness = self.root / "harness.sh"
        self.common_fixture = self.root / "common.sh"
        self.common_fixture.write_bytes(COMMON.read_bytes().replace(b"\r\n", b"\n"))
        # Source common.sh for the canonical local helpers, then call only the
        # exact extracted function. The entrypoint-level operational guard is
        # tested separately and is never removed from the candidate.
        self.harness.write_text(
            "#!/usr/bin/env bash\nset -Eeuo pipefail\n"
            f"source {self._quote(str(self.common_fixture))}\n"
            f"ROOT={self._quote(str(ROOT))}\n"
            + self.function.replace("\r", "")
            + "\nsmoke_candidate\n",
            encoding="utf-8",
        )

    def tearDown(self):
        self.temp.cleanup()

    def _quote(self, value: str) -> str:
        return "'" + value.replace("'", "'\\''") + "'"

    def _write(self, name: str, body: str):
        path = self.bin / name
        path.write_text(body, encoding="utf-8", newline="\n")
        path.chmod(0o755)

    def _aws_shim(self) -> str:
        return r'''#!/usr/bin/env python3
import json, os, pathlib, sys, time
args = sys.argv[1:]
if "ecs" not in args:
    raise SystemExit(90)
op = args[args.index("ecs") + 1]
def value(flag): return args[args.index(flag) + 1]
manifest = json.loads(pathlib.Path(os.environ["PHASE12_DEPLOYMENT_MANIFEST"]).read_text())
rows = manifest["roles"]
if op == "describe-services":
    role = value("--services"); row = rows[role]
elif op == "list-tasks":
    role = value("--service-name"); row = rows[role]
elif op == "describe-task-definition":
    taskdef = value("--task-definition")
    role = next(r for r in rows if rows[r]["task_definition_arn"] == taskdef); row = rows[role]
elif op == "describe-tasks":
    task = value("--tasks"); role = next(r for r in rows if task.endswith("/" + str(list(rows).index(r) + 1).zfill(32))); row = rows[role]
else:
    raise SystemExit(91)
with open(os.environ["PHASE12_TEST_LOG"], "a", encoding="utf-8") as f:
    f.write(json.dumps({"tool":"aws", "operation":op, "role":role}) + "\n")
delay = float(os.environ.get("PHASE12_AWS_DELAY", "0"))
if delay: time.sleep(delay)
if os.environ.get("PHASE12_AWS_FAIL_ROLE") == role:
    print("synthetic primary AWS failure", file=sys.stderr); raise SystemExit(23)
cluster = row["cluster_arn"]
td = row["task_definition_arn"]
image = row["repository_uri"] + "@" + row["image_digest"]
if op == "describe-services":
    service = {"serviceName":role,"serviceArn":cluster.replace(":cluster/", ":service/")+"/"+role,
      "clusterArn":cluster,"status":"ACTIVE","taskDefinition":td,"desiredCount":1,"runningCount":1,
      "deployments":[{"rolloutState":"COMPLETED","taskDefinition":td}]}
    print(json.dumps({"failures":[],"services":[service]}))
elif op == "list-tasks":
    task = "arn:aws:ecs:us-east-2:123456789012:task/scholarchain-local/" + str(list(rows).index(role)+1).zfill(32)
    print(json.dumps({"failures":[],"taskArns":[task]}))
elif op == "describe-tasks":
    task = value("--tasks")
    container = {"name":role,"image":image,"imageDigest":row["image_digest"],"lastStatus":"RUNNING"}
    print(json.dumps({"failures":[],"tasks":[{"taskArn":task,"clusterArn":cluster,"taskDefinitionArn":td,
      "group":"service:"+role,"desiredStatus":"RUNNING","lastStatus":"RUNNING","containers":[container]}]}))
else:
    definition = {"taskDefinitionArn":td,"family":"scholarchain-local-"+role,
      "containerDefinitions":[{"name":role,"essential":True,"image":image}]}
    print(json.dumps({"taskDefinition":definition}))
'''

    def _curl_shim(self) -> str:
        return r'''#!/usr/bin/env python3
import json, os, pathlib, sys
args = sys.argv[1:]
url = args[-1]
path = url.rsplit("/", 1)[-1]
out = pathlib.Path(args[args.index("--output") + 1])
with open(os.environ["PHASE12_TEST_LOG"], "a", encoding="utf-8") as f:
    f.write(json.dumps({"tool":"curl", "path":path}) + "\n")
out.write_text(json.dumps({"status":"alive" if path == "healthz" else "ready","role":"query","mode":"production"}))
print("200", end="")
'''

    def _python_shim(self) -> str:
        real_python = shutil.which("python3") or shutil.which("python")
        if not real_python:
            raise unittest.SkipTest("python3 is required")
        # Keep the function unchanged while making its absolute monotonic
        # deadline short in this test harness only. All other python calls are
        # delegated unchanged to the real interpreter.
        return "#!/bin/sh\ncase \"$*\" in\n  *'time.monotonic()+90'*) exec " + self._quote(real_python) + " -c 'import os,time; print(\"%.9f\" % (time.monotonic()+float(os.environ.get(\"PHASE12_TEST_DEADLINE_OFFSET\",\"20\"))))' ;;\n  *) exec " + self._quote(real_python) + " \"$@\" ;;\nesac\n"

    def run_function(self, *, aws_delay="0", fail_role="", deadline_offset="90", timeout=120):
        env = {
            **os.environ,
            "PATH": str(self.bin) + os.pathsep + os.environ.get("PATH", ""),
            "PHASE12_SMOKE_ENDPOINT": "https://smoke.invalid",
            "PHASE12_EXPECTED_GIT_SHA": SOURCE_SHA,
            "PHASE12_SMOKE_ROLE": "query",
            "PHASE12_EXPECTED_READY_VALUE": "ready",
            "PHASE12_SMOKE_ATTEMPTS": "2",
            "PHASE12_SMOKE_TIMEOUT_SECONDS": "5",
            "PHASE12_DEPLOYMENT_MANIFEST": str(self.manifest),
            "PHASE12_SMOKE_EVIDENCE_DIR": str(self.evidence),
            "PHASE12_TEST_LOG": str(self.log),
            "PHASE12_AWS_DELAY": aws_delay,
            "PHASE12_AWS_FAIL_ROLE": fail_role,
            "PHASE12_TEST_DEADLINE_OFFSET": deadline_offset,
        }
        return subprocess.run([self.bash, str(self.harness)], env=env, text=True,
                              capture_output=True, timeout=timeout, check=False)

    def events(self):
        if not self.log.exists():
            return []
        return [json.loads(line) for line in self.log.read_text(encoding="utf-8").splitlines()]

    def evidence_text(self):
        if not self.evidence.exists():
            return "<no evidence directory>"
        return "\n".join(f"--- {p.name} ---\n{p.read_text(encoding='utf-8', errors='replace')}"
                         for p in sorted(self.evidence.glob("*.stderr")))

    def test_success_collects_identity_evidence_for_all_seven_roles_and_health_paths(self):
        result = self.run_function()
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr + self.evidence_text())
        aws = [e for e in self.events() if e["tool"] == "aws"]
        self.assertEqual(len(aws), 28)
        self.assertEqual({e["role"] for e in aws}, set(ROLES))
        self.assertEqual({e["operation"] for e in aws}, {"describe-services", "list-tasks", "describe-tasks", "describe-task-definition"})
        for role in ROLES:
            self.assertTrue((self.evidence / f"{role}-verification.stdout").is_file())
            self.assertEqual(json.loads((self.evidence / f"{role}-verification.stdout").read_text())["role"], role)
        self.assertEqual([e["path"] for e in self.events() if e["tool"] == "curl"], ["healthz", "readyz"])

    def test_shared_deadline_stops_later_reads_and_preserves_timeout_evidence(self):
        result = self.run_function(aws_delay="4", deadline_offset="10", timeout=25)
        self.assertNotEqual(result.returncode, 0, result.stdout + result.stderr)
        events = self.events()
        self.assertGreater(len([e for e in events if e["tool"] == "aws"]), 0,
                           result.stdout + result.stderr + self.evidence_text())
        self.assertLess(len([e for e in events if e["tool"] == "aws"]), 28)
        self.assertFalse(any(e["tool"] == "curl" for e in events))
        self.assertIn("deadline", result.stderr.lower())

    def test_primary_aws_failure_is_captured_and_later_roles_are_not_started(self):
        result = self.run_function(fail_role="graph")
        self.assertNotEqual(result.returncode, 0, result.stdout + result.stderr)
        events = self.events()
        aws = [e for e in events if e["tool"] == "aws"]
        self.assertEqual([e["role"] for e in aws], ["query"] * 4 + ["graph"],
                         result.stdout + result.stderr + self.evidence_text())
        self.assertIn("synthetic primary AWS failure", (self.evidence / "graph-services.stderr").read_text())
        self.assertIn("DescribeServices failed", result.stderr)
        self.assertFalse(any(e["tool"] == "curl" for e in events))

    def test_deadline_and_entrypoint_guard_source_are_still_separate(self):
        source = self.smoke_bytes.decode("utf-8")
        self.assertEqual(hashlib.sha256(SMOKE.read_bytes()).hexdigest(), self.smoke_sha256)
        self.assertTrue(source.rstrip().endswith("require_cloud_authorization\nsmoke_candidate"))
        self.assertIn("require_cloud_authorization\nsmoke_candidate", source)

    def test_unmodified_operational_entrypoint_still_refuses_before_fake_tools(self):
        env = {**os.environ, "PATH": str(self.bin) + os.pathsep + os.environ.get("PATH", ""),
               "PHASE12_TEST_LOG": str(self.log)}
        # Invoke the canonical frozen candidate path and its actual common.sh.
        result = subprocess.run([self.bash, str(SMOKE)], env=env, text=True,
                                capture_output=True, timeout=5, check=False)
        self.assertEqual(result.returncode, 2, result.stdout + result.stderr)
        self.assertIn("LOCAL_ONLY", result.stderr)
        self.assertFalse(self.log.exists(), "guarded CLI invoked a fake operational command")


if __name__ == "__main__":
    unittest.main(verbosity=2)
