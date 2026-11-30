"""Feature tests for the single fixed Phase 14 bootstrap staging exception."""
import hashlib
import importlib.util
import tempfile
import unittest
from pathlib import Path

SCRIPT = Path(__file__).resolve().parents[1] / "offline-checks.py"
SPEC = importlib.util.spec_from_file_location("offline_checks_bootstrap_candidate", SCRIPT)
offline = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(offline)


class FixedBootstrapStagingTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name) / "checkout"
        (self.root / "scripts/phase14").mkdir(parents=True)
        self.source = self.root / offline.BOOTSTRAP_RELATIVE
        self.source.write_bytes(b"fixed bootstrap bytes\n")
        self.workspace = Path(self.tmp.name) / "fresh-workspace"
        self.workspace.mkdir()
        self.old_root = offline.ROOT
        self.old_relative = offline.BOOTSTRAP_RELATIVE
        offline.ROOT = self.root

    def tearDown(self):
        offline.ROOT = self.old_root
        offline.BOOTSTRAP_RELATIVE = self.old_relative
        self.tmp.cleanup()

    def digest(self, data):
        return hashlib.sha256(data).hexdigest()

    def test_only_fixed_file_is_hashed_and_staged_at_preserved_layout(self):
        source = offline.fixed_bootstrap_source()
        expected = self.digest(source.read_bytes())
        staged = offline.stage_fixed_bootstrap(self.workspace, expected)
        self.assertEqual(staged, self.workspace / "scripts/phase14/private_loader_bootstrap.py")
        self.assertEqual(staged.read_bytes(), source.read_bytes())
        self.assertEqual(offline.sha(staged), expected)

    def test_missing_fixed_source_refuses(self):
        self.source.unlink()
        with self.assertRaises(SystemExit):
            offline.fixed_bootstrap_source()

    def test_source_change_after_preflight_refuses_without_staging(self):
        expected = self.digest(self.source.read_bytes())
        self.source.write_bytes(b"changed source bytes\n")
        with self.assertRaises(SystemExit):
            offline.stage_fixed_bootstrap(self.workspace, expected)
        self.assertFalse((self.workspace / offline.BOOTSTRAP_RELATIVE).exists())

    def test_path_escape_and_noncanonical_workspace_refuse(self):
        offline.BOOTSTRAP_RELATIVE = Path("../outside.py")
        with self.assertRaises(SystemExit):
            offline.fixed_bootstrap_source()
        offline.BOOTSTRAP_RELATIVE = self.old_relative
        escaped = self.workspace.parent / "other" / ".." / self.workspace.name
        with self.assertRaises(SystemExit):
            offline.stage_fixed_bootstrap(escaped, self.digest(self.source.read_bytes()))

    def test_nested_module_layout_preserves_exact_hcl_bootstrap_path(self):
        source_root, module_root = offline.staged_workspace_layout(self.workspace, True)
        fixed = source_root / "scripts/phase14/private_loader_bootstrap.py"
        referenced = (module_root / "../../../scripts/phase14/private_loader_bootstrap.py").resolve(strict=False)
        self.assertEqual(referenced, fixed.resolve(strict=False))
        self.assertEqual(module_root, source_root / "infra/terraform/phase12-local-20261118")
        referenced.relative_to(source_root)

    def test_legacy_layout_remains_flat_when_loader_feature_is_absent(self):
        source_root, module_root = offline.staged_workspace_layout(self.workspace, False)
        self.assertEqual(source_root, self.workspace / "root")
        self.assertEqual(module_root, source_root)

    def test_only_exact_loader_file_path_selects_nested_layout(self):
        old_relative = offline.TF_SOURCE_RELATIVE
        offline.TF_SOURCE_RELATIVE = Path("infra/terraform/phase12-local-20261118")
        module = self.root / offline.TF_SOURCE_RELATIVE
        module.mkdir(parents=True)
        task_file = module / "published_loader_task.tf"
        task_file.write_text(
            'loader_bootstrap_path   = "${path.module}/../../../scripts/phase14/private_loader_bootstrap.py"\n'
            'loader_bootstrap_sha256 = filesha256(local.loader_bootstrap_path)\n'
            'command                = [file(local.loader_bootstrap_path)]\n', encoding="utf-8")
        try:
            self.assertTrue(offline.loader_requires_fixed_bootstrap(module))
        finally:
            offline.TF_SOURCE_RELATIVE = old_relative

    def test_unknown_loader_file_reference_refuses_instead_of_copying_arbitrary_path(self):
        old_relative = offline.TF_SOURCE_RELATIVE
        offline.TF_SOURCE_RELATIVE = Path("infra/terraform/phase12-local-20261118")
        module = self.root / offline.TF_SOURCE_RELATIVE
        module.mkdir(parents=True)
        (module / "published_loader_task.tf").write_text(
            'loader_bootstrap_path = "../../../../outside.py"\n', encoding="utf-8")
        try:
            with self.assertRaises(SystemExit):
                offline.loader_requires_fixed_bootstrap(module)
        finally:
            offline.TF_SOURCE_RELATIVE = old_relative

    def test_unknown_module_relative_path_that_escapes_is_refused(self):
        old_relative = offline.TF_SOURCE_RELATIVE
        try:
            offline.TF_SOURCE_RELATIVE = Path("../../../outside")
            with self.assertRaises(SystemExit):
                offline.staged_workspace_layout(self.workspace, True)
        finally:
            offline.TF_SOURCE_RELATIVE = old_relative

    def test_existing_destination_is_never_overwritten(self):
        dest = self.workspace / offline.BOOTSTRAP_RELATIVE
        dest.parent.mkdir(parents=True)
        dest.write_bytes(b"preexisting")
        with self.assertRaises(SystemExit):
            offline.stage_fixed_bootstrap(self.workspace, self.digest(self.source.read_bytes()))
        self.assertEqual(dest.read_bytes(), b"preexisting")


if __name__ == "__main__":
    unittest.main()
