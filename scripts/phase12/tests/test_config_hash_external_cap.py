from __future__ import annotations
import importlib.util
from pathlib import Path
import tempfile
import unittest

BASE=Path(__file__).resolve().parents[1]
def load(name,path):
    spec=importlib.util.spec_from_file_location(name,path)
    module=importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module
approval=load("config_approval",BASE/"approval.py")
planner=load("config_windows_plan",BASE/"windows-plan.py")

class ConfigurationHashCapTests(unittest.TestCase):
    def test_actual_h2_full_tf_module_hashes_match_with_large_runtime_tf(self):
        tfroot=BASE.parent.parent/"infra"/"terraform"/"phase12-local-20261118"
        loader=BASE.parent.parent/"scripts"/"phase14"/"private_loader_bootstrap.py"
        self.assertGreater((tfroot/"runtime.tf").stat().st_size,64*1024)
        self.assertEqual(loader.stat().st_size,16970)
        self.assertEqual(approval.config_hash(tfroot),planner._configuration_hash(tfroot))

    def test_external_loader_cap_still_rejects_oversized_dependency(self):
        with tempfile.TemporaryDirectory() as temp:
            repo=Path(temp); tf=repo/"infra"/"terraform"/"phase12-local-20261118"; tf.mkdir(parents=True)
            (tf/"main.tf").write_bytes(b"terraform { required_version = \\\"~> 1.0\\\" }\\n")
            loader=repo/"scripts"/"phase14"/"private_loader_bootstrap.py"; loader.parent.mkdir(parents=True)
            loader.write_bytes(b"x"*(64*1024))
            self.assertEqual(approval.config_hash(tf),planner._configuration_hash(tf))
            loader.write_bytes(b"x"*(64*1024+1))
            with self.assertRaises(approval.Invalid): approval.config_hash(tf)
            with self.assertRaises(planner.Refused): planner._configuration_hash(tf)

if __name__=="__main__":unittest.main()
