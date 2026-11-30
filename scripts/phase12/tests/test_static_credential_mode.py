import importlib.util
import hashlib
import json
from pathlib import Path
import re
import sys
import tempfile
import unittest


SOURCE = Path(__file__).resolve().parents[1] / "bounded-command.py"
SPEC = importlib.util.spec_from_file_location("bounded_command_under_test", SOURCE)
MODULE = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(MODULE)
OPERATIONS_SOURCE = SOURCE.parents[1] / "phase14" / "operations.py"
OPS_SPEC = importlib.util.spec_from_file_location("phase14_operations_under_test", OPERATIONS_SOURCE)
OPS = importlib.util.module_from_spec(OPS_SPEC)
OPS_SPEC.loader.exec_module(OPS)
ENTRY_SOURCE = SOURCE.parents[1] / "phase14" / "native_static_transport.py"
ENTRY_SPEC = importlib.util.spec_from_file_location("phase15_transport_entry_under_test", ENTRY_SOURCE)
ENTRY = importlib.util.module_from_spec(ENTRY_SPEC)
ENTRY_SPEC.loader.exec_module(ENTRY)
H4_ROOT = Path(r"C:\Users\shaza\.codex\worktrees\emr-role-input-repair\s6lc261114")
if str(H4_ROOT) not in sys.path:
    sys.path.insert(0, str(H4_ROOT))
H4_RUNNER_PATH = H4_ROOT / "experiments" / "phase15" / "live_runner.py"
H4_RUNNER_SPEC = importlib.util.spec_from_file_location("actual_c46_live_runner_under_test", H4_RUNNER_PATH)
H4_RUNNER = importlib.util.module_from_spec(H4_RUNNER_SPEC)
H4_RUNNER_SPEC.loader.exec_module(H4_RUNNER)


def assignments(**overrides):
    result = {
        "AWS_ACCESS_KEY_ID": "TESTACCESS",
        "AWS_SECRET_ACCESS_KEY": "test-secret",
        "AWS_SESSION_TOKEN": "test-session",
        "AWS_CONFIG_FILE": "NUL",
        "AWS_SHARED_CREDENTIALS_FILE": "NUL",
        "AWS_PROFILE": "",
        "AWS_REGION": "us-east-2",
    }
    result.update(overrides)
    return result


class StaticCredentialModeTests(unittest.TestCase):
    def test_exact_static_credentials_and_closed_config_enable_mode(self):
        self.assertTrue(MODULE._static_credential_mode(assignments()))

    def test_absent_profile_is_valid_for_static_mode(self):
        values = assignments()
        values.pop("AWS_PROFILE")
        self.assertTrue(MODULE._static_credential_mode(values))

    def test_named_or_default_profile_keeps_profile_route(self):
        self.assertFalse(MODULE._static_credential_mode(assignments(AWS_PROFILE="scholarchain-readiness")))
        self.assertFalse(MODULE._static_credential_mode(assignments(AWS_DEFAULT_PROFILE="default")))

    def test_missing_or_empty_static_credential_keeps_profile_route(self):
        for name in ("AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "AWS_SESSION_TOKEN"):
            with self.subTest(name=name):
                values = assignments()
                values.pop(name)
                self.assertFalse(MODULE._static_credential_mode(values))
                self.assertFalse(MODULE._static_credential_mode(assignments(**{name: ""})))

    def test_control_characters_in_credentials_keep_profile_route(self):
        self.assertFalse(MODULE._static_credential_mode(assignments(AWS_SESSION_TOKEN="bad\nvalue")))
        self.assertFalse(MODULE._static_credential_mode(assignments(AWS_ACCESS_KEY_ID="bad\x00value")))

    def test_non_nul_config_paths_keep_profile_route(self):
        self.assertFalse(MODULE._static_credential_mode(assignments(AWS_CONFIG_FILE="C:/temp/aws-config")))
        self.assertFalse(MODULE._static_credential_mode(assignments(AWS_SHARED_CREDENTIALS_FILE="C:/temp/aws-creds")))

    def test_phase14_pins_this_exact_bounded_helper(self):
        self.assertEqual(OPS.TRANSPORT_BOUNDED_COMMAND_SHA256, hashlib.sha256(SOURCE.read_bytes()).hexdigest())


class TransportComponentSchemaTests(unittest.TestCase):
    def component(self):
        return {
            "schema": OPS.TRANSPORT_COMPONENT_SCHEMA,
            "kind": OPS.TRANSPORT_COMPONENT_KIND,
            "componentRoot": str(OPS.TRANSPORT_COMPONENT_ROOT).replace("\\", "/"),
            "componentSource": {"commit": "1" * 40, "tree": "2" * 40, "clean": True},
            "componentModuleSha256": "a" * 64,
            "boundedCommandSha256": OPS.TRANSPORT_BOUNDED_COMMAND_SHA256,
            "baselineCommit": OPS.TRANSPORT_BASELINE_COMMIT,
            "reviewedDiffSha256": "b" * 64,
        }

    def request(self, component):
        return {
            "transportComponent": component,
            "source": {"commit": OPS.TRANSPORT_BASELINE_COMMIT,
                       "tree": OPS.TRANSPORT_WORKLOAD_TREE, "clean": True},
            "experiment": {"experimentId": "phase15-A"},
            "actions": sorted(OPS.PHASE15_AB_HOST_ACTIONS),
        }

    def test_closed_component_record_is_accepted_for_phase15_host(self):
        self.assertEqual(OPS._validate_transport_component_shape(self.request(self.component())), self.component())

    def test_component_is_optional_but_present_null_is_rejected(self):
        self.assertIsNone(OPS._validate_transport_component_shape({"actions": []}))
        with self.assertRaises(OPS.GateError):
            OPS._validate_transport_component_shape(self.request(None))

    def test_component_is_rejected_for_other_request_types(self):
        req = self.request(self.component())
        req["experiment"]["experimentId"] = "other"
        with self.assertRaises(OPS.GateError):
            OPS._validate_transport_component_shape(req)

    def test_extra_fields_foreign_roots_and_non_c46_workload_are_rejected(self):
        component = self.component() | {"extra": True}
        with self.assertRaises(OPS.GateError):
            OPS._validate_transport_component_shape(self.request(component))
        component = self.component(); component["componentRoot"] = "C:/untrusted"
        with self.assertRaises(OPS.GateError):
            OPS._validate_transport_component_shape(self.request(component))
        req = self.request(self.component()); req["source"]["commit"] = "3" * 40
        with self.assertRaises(OPS.GateError):
            OPS._validate_transport_component_shape(req)


class TransportEntrypointPreimportTests(unittest.TestCase):
    def test_module_hash_mismatch_fails_before_module_code_executes(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            marker = root / "executed.marker"
            module_path = root / "candidate.py"
            module_path.write_text(f"from pathlib import Path\nPath({str(marker)!r}).write_text('bad')\n", encoding="utf-8")
            with self.assertRaisesRegex(RuntimeError, "digest mismatch"):
                ENTRY._load_exact_module("untrusted_test_module", module_path, "0" * 64)
            self.assertFalse(marker.exists())

    def test_wrong_operations_pin_refuses_before_import(self):
        component = {
            "schema": ENTRY.COMPONENT_SCHEMA,
            "kind": ENTRY.COMPONENT_KIND,
            "componentRoot": str(ENTRY.COMPONENT_ROOT).replace("\\", "/"),
            "componentSource": {"commit": "1" * 40, "tree": "2" * 40, "clean": True},
            "componentModuleSha256": "0" * 64,
            "boundedCommandSha256": ENTRY.BOUNDED_COMMAND_SHA256,
            "baselineCommit": ENTRY.COMPONENT_BASELINE_COMMIT,
            "reviewedDiffSha256": "b" * 64,
        }
        request = {"source": {"commit": ENTRY.COMPONENT_BASELINE_COMMIT,
                              "tree": ENTRY.WORKLOAD_TREE, "clean": True},
                   "transportComponent": component}
        request_raw = json.dumps(request, sort_keys=True, separators=(",", ":")).encode("utf-8")
        approval_raw = json.dumps({"requestSha256": hashlib.sha256(request_raw).hexdigest()},
                                  sort_keys=True, separators=(",", ":")).encode("utf-8")
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            req = root / "request.json"; req.write_bytes(request_raw)
            approval = root / "approval.json"; approval.write_bytes(approval_raw)
            with self.assertRaisesRegex(RuntimeError, "operations module digest mismatch before import"):
                ENTRY._preflight(["--request", str(req), "--approval", str(approval),
                                  "--approval-sha256", hashlib.sha256(approval_raw).hexdigest(),
                                  "--output", str(root / "new-evidence")])


class TransportAttestationExportTests(unittest.TestCase):
    def _session(self, output, with_component):
        component = {
            "schema": OPS.TRANSPORT_COMPONENT_SCHEMA,
            "kind": OPS.TRANSPORT_COMPONENT_KIND,
            "componentRoot": str(OPS.TRANSPORT_COMPONENT_ROOT).replace("\\", "/"),
            "componentSource": {"commit": "1" * 40, "tree": "2" * 40, "clean": True},
            "componentModuleSha256": "a" * 64,
            "boundedCommandSha256": OPS.TRANSPORT_BOUNDED_COMMAND_SHA256,
            "baselineCommit": OPS.TRANSPORT_BASELINE_COMMIT,
            "reviewedDiffSha256": "b" * 64,
        }
        request = {
            "runId": "transport-export-test",
            "source": {"commit": OPS.TRANSPORT_BASELINE_COMMIT,
                       "tree": OPS.TRANSPORT_WORKLOAD_TREE, "clean": True},
            "actions": ["export"],
            "evidence": {"directory": str(output), "requiredArtifacts": [
                "sample.json", "cost-inputs.json", "interruption.json"]},
        }
        if with_component:
            request["transportComponent"] = component
        output.mkdir()
        (output / "cost-inputs.json").write_text("{}\n", encoding="utf-8")
        (output / "interruption.json").write_text("{}\n", encoding="utf-8")
        if with_component:
            attestation = {
                "schema": "scholarchain.native-transport-attestation.v1",
                "requestSha256": hashlib.sha256(json.dumps(request, sort_keys=True, separators=(",", ":")).encode()).hexdigest(),
                "componentSource": component["componentSource"],
                "workloadSource": request["source"],
                "componentModuleSha256": component["componentModuleSha256"],
                "boundedCommandSha256": component["boundedCommandSha256"],
                "componentEntrypointSha256": "c" * 64,
                "workloadRunnerSha256": "d" * 64,
                "reviewedDiffSha256": component["reviewedDiffSha256"],
                "componentRoot": str(OPS.TRANSPORT_COMPONENT_ROOT.resolve()),
                "workloadRoot": str(OPS.TRANSPORT_WORKLOAD_ROOT.resolve()),
            }
            raw = json.dumps(attestation, sort_keys=True, separators=(",", ":")).encode() + b"\n"
            (output / "native-transport-attestation.json").write_bytes(raw)
        session = OPS.Session.__new__(OPS.Session)
        session.request = request
        session.output = output
        session.primary_error_type = None
        session.export_verified = False
        session.executionDesignation = "LIVE_OPERATION"
        return session

    def test_component_export_contains_both_source_identities(self):
        with tempfile.TemporaryDirectory() as directory:
            session = self._session(Path(directory) / "evidence", with_component=True)
            result = session.export({"sample.json": {"status": "ok"}})
            item = next(row for row in result["artifacts"] if row["name"] == "native-transport-attestation.json")
            exported = session.output / item["path"]
            value = json.loads(exported.read_text(encoding="utf-8"))
            self.assertEqual(value["componentSource"]["commit"], "1" * 40)
            self.assertEqual(value["workloadSource"]["commit"], OPS.TRANSPORT_BASELINE_COMMIT)

    def test_component_export_refuses_missing_attestation(self):
        with tempfile.TemporaryDirectory() as directory:
            session = self._session(Path(directory) / "evidence", with_component=True)
            (session.output / "native-transport-attestation.json").unlink()
            with self.assertRaises(OPS.GateError):
                session.export({"sample.json": {"status": "ok"}})
            self.assertFalse((session.output / "export").exists())

    def test_legacy_export_does_not_add_transport_attestation(self):
        with tempfile.TemporaryDirectory() as directory:
            session = self._session(Path(directory) / "evidence", with_component=False)
            result = session.export({"sample.json": {"status": "ok"}})
            self.assertNotIn("native-transport-attestation.json", {row["name"] for row in result["artifacts"]})


class ExactC46ArtifactInteropTests(unittest.TestCase):
    def _request_and_approval(self):
        fixture = Path(r"C:\s6lc261114\target\actual-plan12-approved-timing-renewal-20261127-01\ab-runtime\A\request.actual.v04.json")
        request = json.loads(fixture.read_text(encoding="utf-8"))
        request["transportComponent"] = {
            "schema": OPS.TRANSPORT_COMPONENT_SCHEMA,
            "kind": OPS.TRANSPORT_COMPONENT_KIND,
            "componentRoot": str(OPS.TRANSPORT_COMPONENT_ROOT).replace("\\", "/"),
            "componentSource": {"commit": "1" * 40, "tree": "2" * 40, "clean": True},
            "componentModuleSha256": "a" * 64,
            "boundedCommandSha256": OPS.TRANSPORT_BOUNDED_COMMAND_SHA256,
            "baselineCommit": OPS.TRANSPORT_BASELINE_COMMIT,
            "reviewedDiffSha256": "b" * 64,
        }
        self.assertEqual(set(request["evidence"]["requiredArtifacts"]),
                         {"cost-inputs.json", "interruption.json", "phase15-live-raw.json"})
        request_sha = hashlib.sha256(json.dumps(request, sort_keys=True, separators=(",", ":")).encode()).hexdigest()
        approval = {
            "schema": "scholarchain.phase14-15-operation-approval.v1",
            "requestSha256": request_sha,
            "account": request["identity"]["account"], "region": request["identity"]["region"],
            "sourceCommit": request["source"]["commit"], "runId": request["runId"],
            "actions": request["actions"], "notBeforeUtc": "2026-11-27T00:00:00Z",
            "expiresAtUtc": request["bounds"]["deadlineUtc"], "approver": "synthetic-test-only",
            "approvalId": "synthetic-no-authority", "decision": "APPROVE",
            "maximumRunCents": request["cost"]["maximumRunCents"], "ledgerSha256": request["cost"]["ledgerSha256"],
        }
        approval_raw = json.dumps(approval, sort_keys=True, separators=(",", ":")).encode()
        return request, approval, hashlib.sha256(approval_raw).hexdigest()

    def test_actual_c46_runner_and_ops_accept_component_with_exact_three_artifacts(self):
        request, approval, approval_digest = self._request_and_approval()
        H4_RUNNER.validate_experiment(request["experiment"], request)
        OPS._validate_transport_component_shape(request)

    def test_actual_c46_runner_rejects_fourth_required_artifact(self):
        request, _approval, _digest = self._request_and_approval()
        request["evidence"]["requiredArtifacts"].append("native-transport-attestation.json")
        with self.assertRaisesRegex(H4_RUNNER.LiveContractError, "phase15_export_artifacts_must_be_exact"):
            H4_RUNNER.validate_experiment(request["experiment"], request)

if __name__ == "__main__":
    unittest.main()
