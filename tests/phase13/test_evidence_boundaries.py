"""Behavioral archive and experiment boundary tests using synthetic local fixtures."""
import hashlib
import json
import os
from pathlib import Path
import stat
import tempfile
import unittest
from unittest import mock

from scripts.phase13 import common, evidence


IDENTITY = {"sourceCommit": "a" * 40, "candidateContentSha256": "b" * 64}


class EvidenceBoundaryTests(unittest.TestCase):
    def setUp(self):
        fixture_parent = Path(__file__).parent / "_local-fixtures"
        fixture_parent.mkdir(exist_ok=True)
        self.temp = tempfile.TemporaryDirectory(dir=fixture_parent)
        self.base = Path(self.temp.name)
        self.root = self.base / "synthetic-code-root"
        self.root.mkdir()
        fixture_boundary = fixture_parent.resolve()
        def owned_safe_path(path, *, must_exist):
            candidate = Path(os.path.abspath(Path(path).expanduser()))
            try:
                candidate.relative_to(fixture_boundary)
            except ValueError:
                return original_safe_path(path, must_exist=must_exist)
            chain = [candidate]
            while chain[-1] != fixture_boundary:
                chain.append(chain[-1].parent)
            for part in reversed(chain):
                try:
                    mode = part.lstat().st_mode
                except FileNotFoundError:
                    continue
                if stat.S_ISLNK(mode):
                    common.fail(f"symlink in owned test fixture: {part}")
            if must_exist and not candidate.exists():
                common.fail(f"fixture path missing: {candidate}")
            return candidate
        original_safe_path = common._safe_path
        self.safe_patch = mock.patch.object(common, "_safe_path", side_effect=owned_safe_path)
        self.safe_patch.start()
        self.addCleanup(self.safe_patch.stop)
        original_ancestors = evidence._ancestors
        def owned_ancestors(path):
            candidate = Path(os.path.abspath(path))
            try:
                candidate.relative_to(fixture_boundary)
            except ValueError:
                return original_ancestors(path)
            owned_safe_path(candidate, must_exist=False)
            return candidate
        self.ancestors_patch = mock.patch.object(evidence, "_ancestors", side_effect=owned_ancestors)
        self.ancestors_patch.start()
        self.addCleanup(self.ancestors_patch.stop)
        self.identity_patch = mock.patch.object(evidence, "_identity", return_value=(IDENTITY, "synthetic-candidate"))
        self.identity_patch.start()
        self.addCleanup(self.identity_patch.stop)
        self.root_patch = mock.patch.object(common, "ROOT", self.root)
        self.root_patch.start()
        self.addCleanup(self.root_patch.stop)
        self.source = self.root / "selected-evidence"
        self.source.mkdir()
        self.output = self.base / "archive-output"

    def tearDown(self):
        self.temp.cleanup()

    def _archive(self, rows=None, deferred=None, output=None):
        rows = rows if rows is not None else [self._row("report.txt", b"synthetic report\n", "test-report")]
        manifest_path = self.base / "archive-input.json"
        manifest_path.write_text(json.dumps({"kind": "PHASE13_EVIDENCE_ARCHIVE", **IDENTITY,
                                             "files": rows, "missingOrDeferred": deferred or ["cloud metrics not collected"]}), encoding="utf-8")
        args = type("Args", (), {"source": str(self.source), "manifest": str(manifest_path),
                                  "output": str(output or self.output), "candidate_manifest": None})()
        evidence.archive(args)

    def _row(self, name, data, kind="synthetic"):
        path = self.source / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(data)
        return {"path": name, "bytes": len(data), "sha256": hashlib.sha256(data).hexdigest(), "kind": kind}

    def assert_refused_without_output(self, rows, *, source=None, output=None):
        target = output or self.output
        with self.assertRaises(common.Failure):
            self._archive(rows, output=target)
        self.assertFalse(target.exists(), "invalid archive must fail before creating output")

    def test_archive_copies_valid_allowlisted_bytes_and_binds_provenance(self):
        row = self._row("reports/result.txt", b"synthetic, model-free fixture\n", "test-report")
        before = (self.source / row["path"]).read_bytes()
        self._archive([row], ["AWS exports deferred", "human review pending"])
        receipt = json.loads((self.output / "archive-manifest.json").read_text(encoding="utf-8"))
        self.assertEqual((self.output / row["path"]).read_bytes(), before)
        self.assertEqual((self.source / row["path"]).read_bytes(), before)
        self.assertEqual(receipt["sourceCommit"], IDENTITY["sourceCommit"])
        self.assertEqual(receipt["candidateContentSha256"], IDENTITY["candidateContentSha256"])
        self.assertEqual(receipt["files"], [{"sourcePath": row["path"], "path": row["path"],
                                               "bytes": len(before), "sha256": row["sha256"], "kind": "test-report"}])
        self.assertEqual(receipt["missingOrDeferred"], ["AWS exports deferred", "human review pending"])
        self.assertFalse(receipt["uploaded"])

    def test_archive_rejects_credential_json_and_environment_assignments(self):
        payloads = (
            b'{"AWS_SECRET_ACCESS_KEY":"synthetic-fixture-only"}',
            b'{"AWS_SESSION_TOKEN":"synthetic-fixture-only"}',
            b'{"api_key":"synthetic-fixture-only"}',
            b'{"client_secret":"synthetic-fixture-only"}',
            b'{"\\u0041WS_SECRET_ACCESS_KEY":"synthetic-fixture-only"}',
            b'AWS_SECRET_ACCESS_KEY=synthetic-fixture-only\n',
            b'AWS_SESSION_TOKEN=synthetic-fixture-only\n',
            b'api_key=synthetic-fixture-only\n',
            b'client_secret=synthetic-fixture-only\n',
        )
        for index, payload in enumerate(payloads):
            with self.subTest(payload=payload):
                self.output = self.base / f"credential-refusal-{index}"
                row = self._row("benign-notes-filename.txt", payload, "instructions")
                self.assert_refused_without_output([row])
                self.assertFalse((self.output / row["path"]).exists(),
                                 "rejected evidence must not be copied")

    def test_archive_rejects_private_key_envelopes_before_output(self):
        # Synthetic marker text only; these are header-shape fixtures, never key material.
        envelopes = (
            ("RSA", b"-----BEGIN RSA PRIVATE KEY-----"),
            ("EC", b"-----BEGIN EC PRIVATE KEY-----"),
            ("OPENSSH", b"-----BEGIN OPENSSH PRIVATE KEY-----"),
            ("DSA", b"-----BEGIN DSA PRIVATE KEY-----"),
            ("plain-private-key", b"-----BEGIN PRIVATE KEY-----"),
            ("PKCS8", b"-----BEGIN PRIVATE KEY-----"),
            ("encrypted-private-key", b"-----BEGIN ENCRYPTED PRIVATE KEY-----"),
        )
        for index, (label, header) in enumerate(envelopes):
            with self.subTest(envelope=label):
                self.output = self.base / f"private-key-refusal-{index}"
                payload = header + b"\nSYNTHETIC FIXTURE BODY ONLY\n-----END " + header[11:-5] + b"-----\n"
                row = self._row("synthetic-header-fixture.txt", payload, "synthetic-fixture")
                self.assert_refused_without_output([row])
                self.assertFalse((self.output / row["path"]).exists(),
                                 "rejected evidence must not be copied")

    def test_archive_accepts_environment_variable_names_without_values(self):
        payload = json.dumps({"requiredEnvironmentVariables": [
            "AWS_SECRET_ACCESS_KEY", "AWS_SESSION_TOKEN", "AWS_REGION", "api_key", "client_secret"
        ]}).encode("utf-8")
        row = self._row("notes.txt", payload, "instructions")
        self._archive([row])
        self.assertEqual((self.output / row["path"]).read_bytes(), payload)

    def test_archive_refuses_path_escape_absolute_hash_size_duplicate_and_collision(self):
        row = self._row("ok.txt", b"ok")
        for altered in (
            {**row, "path": "../outside.txt"}, {**row, "path": str(self.source / "ok.txt")},
            {**row, "sha256": "c" * 64}, {**row, "bytes": row["bytes"] + 1},
        ):
            with self.subTest(row=altered):
                self.assert_refused_without_output([altered])
                self.output = self.base / ("archive-" + str(len(list(self.base.iterdir()))))
        self.output = self.base / "duplicate"
        self.assert_refused_without_output([row, row])
        self.output = self.base / "selected-manifest-collision"
        collision = self._row("archive-manifest.json", b"selected")
        self.assert_refused_without_output([collision])

    def test_archive_preserves_existing_output_marker_and_refuses_source_overlap(self):
        self.output.mkdir()
        marker = self.output / "keep.txt"
        marker.write_text("preserve", encoding="utf-8")
        row = self._row("ok.txt", b"ok")
        with self.assertRaises(common.Failure):
            self._archive([row])
        self.assertEqual(marker.read_text(encoding="utf-8"), "preserve")
        nested = self.source / "nested-output"
        with self.assertRaises(common.Failure):
            self._archive([row], output=nested)
        self.assertFalse(nested.exists())

    def test_archive_rejects_symlink_file_and_output_ancestor_when_supported(self):
        outside = self.base / "outside-canary.txt"
        outside.write_text("synthetic canary", encoding="utf-8")
        linked = self.source / "linked.txt"
        try:
            linked.symlink_to(outside)
        except (OSError, NotImplementedError) as exc:
            self.skipTest(f"native symlink creation unavailable: {type(exc).__name__}")
        row = {"path": "linked.txt", "bytes": outside.stat().st_size,
               "sha256": hashlib.sha256(outside.read_bytes()).hexdigest(), "kind": "fixture"}
        with self.assertRaises(common.Failure):
            self._archive([row])
        self.assertEqual(outside.read_text(encoding="utf-8"), "synthetic canary")

    def test_archive_rejects_oversized_advertisement_and_entry_count(self):
        row = self._row("small.txt", b"x")
        with self.assertRaises(common.Failure):
            self._archive([{**row, "bytes": 8 * 1024 * 1024 + 1}])
        self.assertFalse(self.output.exists())
        self.output = self.base / "too-many"
        with self.assertRaises(common.Failure):
            self._archive([row] * 513)
        self.assertFalse(self.output.exists())

    def _experiment_fixture(self):
        input_rel = Path("experiments/phase13/fixture-input.json")
        input_path = self.root / input_rel
        input_path.parent.mkdir(parents=True)
        data = json.dumps({"designation": "local-test-fixture", "fixtureId": "phase13-bounded-collector-v1",
                           "modelFree": True, "observations": [{"id": "synthetic-001", "value": 2}]}).encode()
        input_path.write_bytes(data)
        collector = self.root / "experiments/phase13/fixture_collector.py"
        collector.write_text("# synthetic fixture collector\n", encoding="utf-8")
        manifest = {"schemaVersion": 1, "designation": "local-test-fixture", "fixtureId": "phase13-bounded-collector-v1",
                    "humanApproved": False, "modelFree": True, "region": "LOCAL", **IDENTITY,
                    "resourceLimits": {"maxSeconds": 5, "maxOutputBytes": 1024, "maxItems": 2,
                                       "cpuCount": 1, "memoryMiB": 64},
                    "input": {"path": input_rel.as_posix(), "bytes": len(data),
                              "sha256": hashlib.sha256(data).hexdigest()}}
        manifest_path = self.base / "experiment.json"
        manifest_path.write_text(json.dumps(manifest), encoding="utf-8")
        return manifest, manifest_path

    def test_experiment_mutations_fail_before_output_or_docker(self):
        base, manifest_path = self._experiment_fixture()
        cases = []
        for key, value in (("designation", "substantive"), ("humanApproved", True),
                           ("sourceCommit", "d" * 40), ("candidateContentSha256", "e" * 64)):
            changed = json.loads(json.dumps(base)); changed[key] = value; cases.append((key, changed))
        for key, value in (("maxSeconds", 31), ("maxItems", 11), ("maxOutputBytes", 65537),
                           ("cpuCount", 2), ("memoryMiB", 128)):
            changed = json.loads(json.dumps(base)); changed["resourceLimits"][key] = value; cases.append((key, changed))
        for key, value in (("bytes", base["input"]["bytes"] + 1), ("sha256", "f" * 64),
                           ("path", "../escape.json")):
            changed = json.loads(json.dumps(base)); changed["input"][key] = value; cases.append(("input." + key, changed))
        changed = json.loads(json.dumps(base)); changed["unexpected"] = 1; cases.append(("unknown key", changed))
        for label, changed in cases:
            with self.subTest(mutation=label):
                manifest_path.write_text(json.dumps(changed), encoding="utf-8")
                output = self.base / ("experiment-output-" + str(cases.index((label, changed))))
                args = type("Args", (), {"manifest": str(manifest_path), "output": str(output), "candidate_manifest": None})()
                with mock.patch.object(evidence, "_identity", return_value=(IDENTITY, "synthetic-candidate")), \
                     mock.patch.object(evidence.common, "local_docker") as docker:
                    with self.assertRaises(common.Failure):
                        evidence.experiment(args)
                    docker.assert_not_called()
                self.assertFalse(output.exists())

        for raw in ('{"schemaVersion":1,"schemaVersion":1}', '{"invalid":NaN}'):
            manifest_path.write_text(raw, encoding="utf-8")
            args = type("Args", (), {"manifest": str(manifest_path), "output": str(self.base / "invalid-json-output"),
                                      "candidate_manifest": None})()
            with self.subTest(raw=raw), mock.patch.object(evidence, "_identity", return_value=(IDENTITY, "synthetic-candidate")), \
                 mock.patch.object(evidence.common, "local_docker") as docker:
                with self.assertRaises(common.Failure):
                    evidence.experiment(args)
                docker.assert_not_called()
            self.assertFalse(Path(args.output).exists())


if __name__ == "__main__":
    unittest.main(verbosity=2)
