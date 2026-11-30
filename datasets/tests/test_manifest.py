import importlib.util
import copy
import json
import sys
import time
import unittest
from pathlib import Path

ROOT = Path(__file__).parents[2]
sys.path.insert(0, str(ROOT / "datasets/scripts"))


def load(name, path):
    spec = importlib.util.spec_from_file_location(name, path)
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    spec.loader.exec_module(module)
    return module


manifest_validator = load("manifest_validator", ROOT / "datasets/scripts/validate_manifest.py")
bounded_io = load("bounded_io", ROOT / "datasets/scripts/bounded_io.py")
acquirer = load("acquirer", ROOT / "datasets/scripts/acquire_samples.py")


class Response:
    def __init__(self, body, status=200, content_length=None):
        self.body = body
        self.pos = 0
        self.status = status
        self.headers = {"Content-Length": str(len(body) if content_length is None else content_length)}

    def read(self, size=-1):
        if size < 0:
            size = len(self.body) - self.pos
        value = self.body[self.pos:self.pos + size]
        self.pos += len(value)
        return value


class DatasetTests(unittest.TestCase):
    def test_manifest_is_valid_and_has_four_sources(self):
        value = manifest_validator.load(ROOT / "datasets/dataset-manifest.yaml")
        self.assertEqual([], manifest_validator.validate(value))
        self.assertEqual({"dblp", "openalex", "orcid", "crossref"}, set(value["datasets"]))

    def test_global_limits_reject_boolean_nonfinite_and_nonpositive_values(self):
        manifest = manifest_validator.load(ROOT / "datasets/dataset-manifest.yaml")
        for name in ("max_records_per_dataset", "max_request_bytes", "max_total_bytes_per_dataset", "request_timeout_seconds", "total_timeout_seconds"):
            for invalid in (True, float("nan"), float("inf"), 0, -1):
                with self.subTest(name=name, invalid=invalid):
                    candidate = copy.deepcopy(manifest)
                    candidate["global_limits"][name] = invalid
                    self.assertIn(f"global limit {name} exceeds bound", "\n".join(manifest_validator.validate(candidate)))

    def test_global_limits_accept_valid_numbers_and_huge_integer_is_bounded(self):
        manifest = manifest_validator.load(ROOT / "datasets/dataset-manifest.yaml")
        self.assertEqual([], manifest_validator.validate(manifest))
        candidate = copy.deepcopy(manifest)
        candidate["global_limits"]["max_request_bytes"] = 10 ** 10000
        self.assertIn("global limit max_request_bytes exceeds bound", "\n".join(manifest_validator.validate(candidate)))

    def test_bounded_reader_accepts_exact_response(self):
        body = b'{"id":"https://openalex.org/W1"}'
        self.assertEqual(body, bounded_io.read_bounded(Response(body), started=time.monotonic()))

    def test_bounded_reader_rejects_content_length_overflow(self):
        with self.assertRaises(bounded_io.AcquisitionError):
            bounded_io.read_bounded(Response(b"x", content_length=262145), started=time.monotonic())

    def test_bounded_reader_rejects_short_response(self):
        response = Response(b"short", content_length=10)
        with self.assertRaises(bounded_io.AcquisitionError):
            bounded_io.read_bounded(response, started=time.monotonic())

    def test_bounded_reader_rejects_status(self):
        with self.assertRaises(bounded_io.AcquisitionError):
            bounded_io.read_bounded(Response(b"challenge", status=202), started=time.monotonic())

    def test_dblp_challenge_is_not_a_sample(self):
        with self.assertRaises(bounded_io.AcquisitionError):
            acquirer.validate_payload("dblp", b"<!doctype html><title>Making sure you're not a bot!</title>", "text/html")

    def test_crossref_projection_excludes_abstract_by_request_shape(self):
        body = json.dumps({"message": {"items": [{"DOI": "10.1/x", "title": ["T"]}]}}).encode()
        payload, count = acquirer.validate_payload("crossref", body, "application/json")
        self.assertEqual(1, count)
        self.assertNotIn(b"abstract", payload.lower())

    def test_orcid_projection_removes_contact_fields(self):
        body = json.dumps({"orcid-identifier": {"uri": "https://orcid.org/0000-0000-0000-0000"}, "emails": [{"email": "x@example.org"}], "person": {"name": {"given-names": {"value": "Public"}}}}).encode()
        payload, count = acquirer.validate_payload("orcid", body, "application/json")
        self.assertEqual(1, count)
        self.assertNotIn(b"example.org", payload)

    def test_orcid_person_endpoint_preserves_top_level_public_name_and_path(self):
        body = json.dumps({
            "name": {"given-names": {"value": "Synthetic"}, "family-name": {"value": "Researcher"}},
            "biography": {"content": "must not be retained"},
            "researcher-urls": [{"url-name": {"value": "private-ish"}}],
            "emails": [{"email": "contact@example.org"}],
            "addresses": [{"address": "hidden"}],
            "path": "/0000-0003-0655-7347/person",
        }).encode()
        payload, count = acquirer.validate_payload("orcid", body, "application/vnd.orcid+json")
        projected = json.loads(payload)
        self.assertEqual(1, count)
        self.assertEqual("Synthetic", projected["person"]["name"]["given-names"]["value"])
        self.assertEqual("/0000-0003-0655-7347/person", projected["source-path"])
        for forbidden in ("biography", "researcher-urls", "emails", "addresses", "example.org"):
            self.assertNotIn(forbidden.encode(), payload)

    def test_synthetic_fixture_is_not_claimed_as_acquisition(self):
        fixture = json.loads((ROOT / "datasets/samples/synthetic/crossref.json").read_text())
        self.assertEqual("10.0000/synthetic-1", fixture["message"]["items"][0]["DOI"])


if __name__ == "__main__":
    unittest.main()
