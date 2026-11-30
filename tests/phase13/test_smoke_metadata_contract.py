"""Managed smoke metadata contract with a synthetic Docker dispatcher.

No Docker daemon, network, image, service, or cloud resource is used. The
HTTP exec response is synthetic and cannot count as genuine smoke evidence.
"""
import json
import os
from pathlib import Path
import tempfile
import unittest
from unittest import mock

from scripts.phase13 import common
from scripts.phase13 import smoke as smoke_module


IMAGE_ID = "sha256:" + "a" * 64
CONTAINER_ID = "b" * 64
ENTRYPOINT = ["java", "LocalServiceMain", "--mode local-fixture", "--bind 127.0.0.1", "--port 8080"]
SOURCE = {"sourceCommit": "1dffad321f2aa1203db198e044fcec7488bd2270",
          "candidateContentSha256": "c" * 64, "sourceKind": "synthetic-test-fixture"}


class ManagedSmokeMetadataContractTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory(dir=Path(__file__).parent)
        self.addCleanup(self.temp.cleanup)
        self.out = Path(self.temp.name) / "output"
        self.args = mock.Mock(output=str(self.out), candidate_manifest="synthetic", image="synthetic:image",
                              endpoint=None, production=False)
        self.commands = []
        self.started = []
        self.removed = []
        self.http_exec = []
        labels = {"org.opencontainers.image.revision": SOURCE["sourceCommit"],
                  "io.scholarchain.candidate-content-sha256": SOURCE["candidateContentSha256"],
                  "io.scholarchain.source-kind": SOURCE["sourceKind"],
                  "io.scholarchain.runtime-kind": "local-fixture"}
        self.image_output = f"{IMAGE_ID}|{json.dumps(ENTRYPOINT)}|{json.dumps(labels)}\n"
        self.mounts = [{"Destination": "/workspace", "RW": False},
                       {"Destination": "/phase13-output", "RW": True}]
        self.original_run = mock.patch.object(common, "run", side_effect=self.dispatch)
        self.original_run.start()
        self.addCleanup(self.original_run.stop)
        self.patches = [
            mock.patch.object(common, "local_docker", return_value="synthetic-docker"),
            mock.patch.object(common, "source_info", return_value=SOURCE),
            mock.patch.object(common, "_safe_path", side_effect=self.safe_test_path),
            mock.patch("scripts.phase13.runtime._output", return_value=self.out),
            mock.patch.object(smoke_module, "_remove_owned", side_effect=self.remove_owned),
            mock.patch.object(smoke_module, "_assert_token_absent", side_effect=lambda token, root: None),
            mock.patch.dict(os.environ, {"SCHOLARCHAIN_LOCAL_BEARER_TOKEN": "synthetic-token-" + "x" * 32}),
        ]
        for patcher in self.patches:
            patcher.start()
            self.addCleanup(patcher.stop)

    def dispatch(self, argv, out, label, **kwargs):
        self.commands.append(list(argv))
        output = Path(out) / f"{label}.stdout.log"
        output.parent.mkdir(parents=True, exist_ok=True)
        if label == "smoke-image-inspect":
            value = self.image_output
        elif label == "smoke-container-create":
            value = CONTAINER_ID + "\n"
        elif label == "smoke-container-inspect":
            query = argv[argv.index("--format") + 1]
            cpu = "0" if "HostConfig.CpuQuota" in query else "1000000000"
            value = "|".join((CONTAINER_ID, IMAGE_ID, json.dumps(ENTRYPOINT), "none", cpu,
                              str(1024**3), "128", "true", json.dumps(self.mounts))) + "\n"
        elif label == "smoke-http-validation":
            self.http_exec.append(list(argv))
            summary = Path(out) / "result" / "smoke-summary.json"
            summary.write_text(json.dumps({"kind": "synthetic unit-test HTTP response", "cloud": False,
                                           "generation": False}) + "\n", encoding="utf-8")
            value = "synthetic HTTP exec completed\n"
        else:
            value = "synthetic step completed\n"
        output.write_text(value, encoding="utf-8")
        (Path(out) / f"{label}.stderr.log").write_text("", encoding="utf-8")
        return mock.Mock(returncode=0)

    def remove_owned(self, common_module, docker, container_id, out, token, original_failure):
        self.removed.append(container_id)

    @staticmethod
    def safe_test_path(path, *, must_exist):
        resolved = Path(os.path.abspath(path))
        if must_exist and not resolved.exists():
            raise common.Failure("synthetic test artifact missing")
        return resolved

    def test_valid_nano_cpus_metadata_reaches_http_validation(self):
        self.assertIs(self.args.production, False, "metadata contract must exercise accepted local smoke mode")
        smoke_module.smoke(self.args)
        self.assertEqual(len(self.http_exec), 1)
        inspect = next(command for command in self.commands if "--format" in command and command[1] == "inspect")
        self.assertIn("HostConfig.NanoCpus", inspect[inspect.index("--format") + 1])
        self.assertNotIn("HostConfig.CpuQuota", inspect[inspect.index("--format") + 1])
        create = next(command for command in self.commands if command[1] == "create")
        self.assertIn("--network=none", create)
        self.assertIn("--memory=1g", create)
        self.assertIn("--pids-limit=128", create)
        self.assertIn("--read-only", create)
        self.assertIn(f"type=bind,source={common.ROOT},target=/workspace,readonly", create)
        self.assertIn(f"type=bind,source={self.out},target=/phase13-output", create)
        receipt = json.loads((self.out / "smoke-receipt.json").read_text(encoding="utf-8"))
        self.assertEqual(receipt["kind"], "local scripted model-free fixture smoke")
        self.assertEqual(self.removed, [CONTAINER_ID])

    def test_wrong_nano_cpus_refuses_before_start_and_cleans_only_created_id(self):
        self.assertIs(self.args.production, False, "metadata contract must exercise accepted local smoke mode")
        self.image_output = self.image_output
        original_dispatch = self.dispatch

        def wrong_cpu(argv, out, label, **kwargs):
            if label == "smoke-container-inspect":
                self.commands.append(list(argv))
                query = argv[argv.index("--format") + 1]
                value = "|".join((CONTAINER_ID, IMAGE_ID, json.dumps(ENTRYPOINT), "none", "2000000000",
                                  str(1024**3), "128", "true", json.dumps(self.mounts))) + "\n"
                Path(out, f"{label}.stdout.log").write_text(value, encoding="utf-8")
                Path(out, f"{label}.stderr.log").write_text("", encoding="utf-8")
                return mock.Mock(returncode=0)
            return original_dispatch(argv, out, label, **kwargs)

        with mock.patch.object(common, "run", side_effect=wrong_cpu):
            with self.assertRaises(common.Failure):
                smoke_module.smoke(self.args)
        self.assertFalse(any(command[1] == "start" for command in self.commands))
        self.assertEqual(self.http_exec, [])
        self.assertEqual(self.removed, [CONTAINER_ID])
        self.assertTrue(all(container_id == CONTAINER_ID for container_id in self.removed))


if __name__ == "__main__":
    unittest.main(verbosity=2)
