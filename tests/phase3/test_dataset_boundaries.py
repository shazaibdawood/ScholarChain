"""Independent cross-boundary adversarial tests for Phase 3 dataset scripts.

These tests deliberately use only stdlib fakes and temporary files.  They do
not call the network and are kept outside the dataset owner's feature tests.
"""
import gzip
import hashlib
import importlib.util
import json
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch


ROOT = Path(__file__).parents[2]
SCRIPTS = ROOT / "datasets" / "scripts"
sys.path.insert(0, str(SCRIPTS))


def load(name, filename):
    spec = importlib.util.spec_from_file_location(name, SCRIPTS / filename)
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    spec.loader.exec_module(module)
    return module


io = load("phase3_bounded_io", "bounded_io.py")
# acquire_samples imports this conventional module name; alias it so the
# exception identity used by these independent tests is the implementation's.
sys.modules["bounded_io"] = io
acquire = load("phase3_acquire", "acquire_samples.py")
manifest = load("phase3_manifest", "validate_manifest.py")
sample_native = load("phase3_sample_native", "sample_native.py")


class FakeResponse:
    def __init__(self, body, *, status=200, headers=None):
        self.body = body
        self.offset = 0
        self.status = status
        self.headers = headers or {}

    def read(self, size=-1):
        if size < 0:
            size = len(self.body) - self.offset
        chunk = self.body[self.offset : self.offset + size]
        self.offset += len(chunk)
        return chunk


class DatasetBoundaryTests(unittest.TestCase):
    def test_release_rejects_declared_count_different_from_parsed_sample(self):
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            sample = root / "sample.json"
            payload = b'{"results":[{"id":"W1"},{"id":"W2"}]}\n'
            sample.write_bytes(payload)
            descriptor = root / "sample.json.provenance.json"
            descriptor.write_text(json.dumps({
                "dataset": "dblp", "schema_version": "dblp-native-bounded-v1",
                "output_sha256": hashlib.sha256(payload).hexdigest(),
                "output_bytes": len(payload), "records": 4,
                "runId": "run-12345678-1234-1234-1234-123456789012",
                "source_url": "https://example.invalid", "transformation_lineage": "fixture",
            }))
            m = manifest.load(ROOT / "datasets/dataset-manifest.yaml")
            m["portfolio_status"] = "acquired_bounded_samples"
            for name, item in m["datasets"].items():
                item.update({"acquisition_status": "acquired", "local_sample_path": "sample.json",
                             "provenance_path": "sample.json.provenance.json", "schema_version": "dblp-native-bounded-v1",
                             "local_sha256": hashlib.sha256(payload).hexdigest(), "observed_size_bytes": len(payload)})
            self.assertTrue(any("record" in e.lower() for e in manifest.validate(m, root=root, release=True)))

    def test_release_rejects_descriptor_schema_source_and_required_provenance_fields(self):
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            payload = b'{"results":[{"id":"W1"}]}\n'
            (root / "sample.json").write_bytes(payload)
            (root / "sample.json.provenance.json").write_text(json.dumps({
                "dataset": "not-dblp", "schema_version": "wrong", "output_sha256": hashlib.sha256(payload).hexdigest(),
                "output_bytes": len(payload), "records": 1, "runId": "bad", "source_url": "", "transformation_lineage": "",
            }))
            m = manifest.load(ROOT / "datasets/dataset-manifest.yaml")
            for item in m["datasets"].values():
                item.update({"acquisition_status": "acquired", "local_sample_path": "sample.json",
                             "provenance_path": "sample.json.provenance.json", "schema_version": "expected-v1",
                             "local_sha256": hashlib.sha256(payload).hexdigest(), "observed_size_bytes": len(payload)})
            errors = manifest.validate(m, root=root, release=True)
            self.assertTrue(any("schema" in e or "dataset" in e or "provenance" in e for e in errors))

    def test_release_rejects_hash_and_byte_tampering(self):
        with tempfile.TemporaryDirectory() as td:
            root = Path(td); payload = b'{"results":[{"id":"W1"}]}\n'
            (root / "sample.json").write_bytes(payload)
            (root / "sample.json.provenance.json").write_text(json.dumps({
                "dataset": "dblp", "schema_version": "expected-v1", "output_sha256": "0" * 64,
                "output_bytes": 1, "records": 1, "runId": "run-12345678-1234-1234-1234-123456789012",
                "source_url": "https://example.invalid", "transformation_lineage": "fixture",
            }))
            m = manifest.load(ROOT / "datasets/dataset-manifest.yaml")
            for item in m["datasets"].values():
                item.update({"acquisition_status": "acquired", "local_sample_path": "sample.json",
                             "provenance_path": "sample.json.provenance.json", "schema_version": "expected-v1",
                             "local_sha256": "0" * 64, "observed_size_bytes": 1})
            errors = manifest.validate(m, root=root, release=True)
        self.assertTrue(any("SHA" in e or "observed" in e for e in errors))

    def test_content_range_must_describe_returned_byte_span(self):
        raw = gzip.compress(b'<dblp><article key="a"/></dblp>')
        fake = FakeResponse(raw, status=206, headers={
            "Content-Range": f"bytes 0-{len(raw)-2}/999", "Content-Length": str(len(raw)),
            "Content-Type": "application/gzip",
        })
        with patch("phase3_acquire.urllib.request.urlopen") as opener:
            opener.return_value.__enter__.return_value = fake
            with tempfile.TemporaryDirectory() as td:
                self.assertNotEqual(0, acquire.acquire("dblp", Path(td)))

    def test_json_record_overflow_is_rejected_not_truncated(self):
        body = json.dumps({"results": [{"id": f"W{i}"} for i in range(5)]}).encode()
        with self.assertRaises(io.AcquisitionError):
            acquire.validate_payload("openalex", body, "application/json")

    def test_dblp_gzip_prefix_strips_external_doctype_without_fetching_dtd(self):
        plain = b'<?xml version="1.0"?><!DOCTYPE dblp SYSTEM "dblp.dtd"><dblp><article key="a"><title>A</title></article><article key="b"><title>B</title></article></dblp>'
        raw = gzip.compress(plain)
        with patch("phase3_acquire.urllib.request.urlopen") as opener, patch("phase3_acquire.urllib.request.Request") as request:
            response = FakeResponse(raw, status=206, headers={"Content-Range": f"bytes 0-{len(raw)-1}/{len(raw)}", "Content-Length": str(len(raw)), "Content-Type": "application/gzip"})
            opener.return_value.__enter__.return_value = response
            with tempfile.TemporaryDirectory() as td:
                self.assertEqual(0, acquire.acquire("dblp", Path(td)))
            request.assert_called_once()
            self.assertEqual(1, opener.call_count)

    def test_truncated_xml_is_rejected(self):
        with self.assertRaises(io.AcquisitionError):
            acquire.validate_payload("dblp", b"<dblp><article key='x'>", "application/xml")

    def test_output_failure_does_not_report_success_or_promote_file(self):
        with patch("phase3_acquire.urllib.request.urlopen") as opener, patch("phase3_acquire.atomic_write", side_effect=OSError("disk full")):
            body = b'{"results":[{"id":"https://openalex.org/W1"}]}'
            opener.return_value.__enter__.return_value = FakeResponse(body, headers={"Content-Type": "application/json", "Content-Length": str(len(body))})
            with tempfile.TemporaryDirectory() as td:
                out = Path(td)
                with self.assertRaises(OSError):
                    acquire.acquire("openalex", out)
                self.assertFalse((out / "openalex.metadata").exists())

    def test_orcid_response_identifier_must_not_disagree_with_requested_source(self):
        body = json.dumps({"orcid-identifier": {"path": "0000-0000-0000-0001"}, "person": {}}).encode()
        with patch("phase3_acquire.urllib.request.urlopen") as opener:
            opener.return_value.__enter__.return_value = FakeResponse(body, headers={"Content-Type": "application/json", "Content-Length": str(len(body))})
            with tempfile.TemporaryDirectory() as td:
                self.assertEqual(2, acquire.acquire("orcid", Path(td), orcid_id="0000-0000-0000-0002"))

    def test_native_sample_lineage_is_deterministic_for_same_input(self):
        with tempfile.TemporaryDirectory() as td:
            root = Path(td); source = root / "input.json"
            payload = b'{"results":[{"id":"W1"},{"id":"W2"}]}'
            source.write_bytes(payload)
            (root / "input.json.provenance.json").write_text(json.dumps({
                "dataset": "synthetic",
                "runId": "12345678-1234-4234-8234-123456789012",
                "retrieved_at": "2026-01-01T00:00:00+00:00",
                "source_url": "https://example.invalid/synthetic-input.json",
                "source_record_ids": ["W1", "W2"],
                "raw_bytes": len(payload),
                "raw_sha256": hashlib.sha256(payload).hexdigest(),
                "schema_version": "synthetic-native-v1",
            }))
            out1, out2 = root / "a.json", root / "b.json"
            with patch.object(sys, "argv", ["sample_native", "--input", str(source), "--output", str(out1), "--records", "2"]): self.assertEqual(0, sample_native.main())
            with patch.object(sys, "argv", ["sample_native", "--input", str(source), "--output", str(out2), "--records", "2"]): self.assertEqual(0, sample_native.main())
            p1, p2 = json.loads(out1.with_name(out1.name + ".provenance.json").read_text()), json.loads(out2.with_name(out2.name + ".provenance.json").read_text())
            for key in ("source_sha256", "output_sha256", "output_bytes", "records", "transformation_lineage"):
                self.assertEqual(p1[key], p2[key])

    def test_native_sample_rejects_missing_parent_provenance(self):
        with tempfile.TemporaryDirectory() as td:
            root = Path(td); source = root / "input.json"; output = root / "sample.json"
            source.write_text('{"results":[{"id":"W1"}]}')
            with patch.object(sys, "argv", ["sample_native", "--input", str(source), "--output", str(output)]):
                with self.assertRaises(SystemExit) as error:
                    sample_native.main()
            self.assertIn("parent provenance descriptor is required", str(error.exception))
            self.assertFalse(output.exists())


if __name__ == "__main__":
    unittest.main()
