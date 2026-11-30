from __future__ import annotations

import importlib.util
import os
import sys
import tempfile
import types
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[3]
SOURCE = ROOT / "scripts/phase14/ecr-publisher/ecr_publish_candidate.py"
CONTEXT = ROOT / "scripts/phase12/windows-runtime-context.py"
OS_KEYS = {"SystemRoot", "WINDIR", "USERPROFILE", "HOMEDRIVE", "HOMEPATH", "APPDATA", "LOCALAPPDATA"}
RUNTIME_KEYS = {
    "PATH", "AWS_PROFILE", "AWS_REGION", "AWS_DEFAULT_REGION", "AWS_EC2_METADATA_DISABLED",
    "AWS_SDK_LOAD_CONFIG", "AWS_MAX_ATTEMPTS", "AWS_RETRY_MODE", "AWS_PAGER",
    "AWS_CLI_AUTO_PROMPT", "AWS_IGNORE_CONFIGURED_ENDPOINT_URLS", "TF_DATA_DIR",
    "CHECKPOINT_DISABLE", "TF_WORKSPACE", "TF_IN_AUTOMATION", "TF_CLI_CONFIG_FILE",
}


def fresh_module():
    spec = importlib.util.spec_from_file_location("publisher_default_branch_candidate", SOURCE)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


class Credentials:
    _expiry_time = datetime.now(timezone.utc) + timedelta(hours=2)

    @staticmethod
    def get_frozen_credentials():
        return types.SimpleNamespace(access_key="dummy-access", secret_key="dummy-secret", token="dummy-session")


class DefaultResolverBranchTests(unittest.TestCase):
    def setUp(self):
        self.original = dict(os.environ)
        self.original_path = list(sys.path)
        self.host_env = {
            "SystemRoot": r"C:\Windows", "WINDIR": r"C:\Windows", "USERPROFILE": r"C:\Users\synthetic",
            "HOMEDRIVE": "C:", "HOMEPATH": r"\Users\synthetic", "APPDATA": r"C:\Users\synthetic\AppData\Roaming",
            "LOCALAPPDATA": r"C:\Users\synthetic\AppData\Local", "PATH": "synthetic-host-path",
            "UNRELATED_SENTINEL": "must-be-removed-during-resolution", "AWS_ACCESS_KEY_ID": "must-not-pass",
        }
        os.environ.clear()
        os.environ.update(self.host_env)
        self.tmp = tempfile.TemporaryDirectory(prefix="publisher-resolver-fake-")
        self.root = Path(self.tmp.name)
        self.pointer = self.root / "resolver-pointer.json"
        self.dep = self.root / "isolated-sdk"
        self.dep.mkdir()
        (self.dep / "awscrt.py").write_text("# fake path marker\n", encoding="utf-8")
        self.context = self.root / "windows-runtime-context.py"
        self.context.write_bytes(CONTEXT.read_bytes())

    def tearDown(self):
        os.environ.clear()
        os.environ.update(self.original)
        sys.path[:] = self.original_path
        self.tmp.cleanup()

    def invoke(self, version="1.43.36"):
        mod = fresh_module()
        fake_awscrt = types.ModuleType("awscrt")
        fake_awscrt.__file__ = str(self.dep / "awscrt.py")
        fake_boto3 = types.ModuleType("boto3")
        fake_boto3.__version__ = version
        observations = {}

        class FakeSession:
            def __init__(self, *, profile_name, region_name):
                observations["profile"] = profile_name
                observations["region"] = region_name
                observations["env"] = dict(os.environ)
                observations["sys_path"] = list(sys.path)

            @staticmethod
            def get_credentials():
                return Credentials()

        fake_boto3.Session = FakeSession
        module_loader = importlib.util.spec_from_file_location("publisher_test_context", self.context)
        context_module = importlib.util.module_from_spec(module_loader)
        module_loader.loader.exec_module(context_module)
        binding = {"profile": "synthetic-profile", "resolverPointerPath": str(self.pointer)}
        before_env, before_path = dict(os.environ), list(sys.path)
        with patch.object(mod, "load", return_value={"synthetic": True}), \
             patch.object(mod, "verify_sdk_runtime", return_value=self.dep), \
             patch.object(mod, "load_windows_context_helper", return_value=context_module), \
             patch.dict(sys.modules, {"awscrt": fake_awscrt, "boto3": fake_boto3}):
            if version == "1.43.36":
                result = mod.resolve_profile_credentials(binding, "us-east-2", 600)
            else:
                with self.assertRaisesRegex(mod.Refuse, "publisher_boto3_version"):
                    mod.resolve_profile_credentials(binding, "us-east-2", 600)
                result = None
        self.assertEqual(os.environ, before_env)
        self.assertEqual(sys.path, before_path)
        return result, observations

    def test_default_session_factory_success_restores_process_state(self):
        result, observed = self.invoke()
        self.assertEqual(result, {"accessKeyId": "dummy-access", "secretAccessKey": "dummy-secret", "sessionToken": "dummy-session"})
        self.assertEqual(observed["profile"], "synthetic-profile")
        self.assertEqual(observed["region"], "us-east-2")
        expected = OS_KEYS | RUNTIME_KEYS
        self.assertEqual({key.casefold() for key in observed["env"]}, {key.casefold() for key in expected})
        self.assertNotIn("UNRELATED_SENTINEL", observed["env"])
        self.assertNotIn("AWS_ACCESS_KEY_ID", observed["env"])
        self.assertEqual(observed["env"]["AWS_PROFILE"], "synthetic-profile")
        self.assertEqual(observed["env"]["AWS_REGION"], "us-east-2")
        self.assertEqual(observed["env"]["AWS_EC2_METADATA_DISABLED"], "true")
        self.assertIn(str(self.dep), observed["sys_path"])

    def test_default_session_factory_refusal_restores_process_state(self):
        result, observed = self.invoke(version="synthetic-wrong-version")
        self.assertIsNone(result)
        self.assertEqual(observed, {})


if __name__ == "__main__":
    unittest.main(verbosity=2)




