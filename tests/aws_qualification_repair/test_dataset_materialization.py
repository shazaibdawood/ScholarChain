"""Offline adversarial tests for the bounded DBLP qualification CLI."""
import gzip
import hashlib
import importlib.util
import io
import json
from pathlib import Path
import sys
import tempfile
import unittest
from unittest import mock
import xml.etree.ElementTree as ET

ROOT = Path(__file__).resolve().parents[2]
SPEC = importlib.util.spec_from_file_location(
    "dblp_qualification", ROOT / "datasets/campaign/dblp_qualification.py"
)
dblp = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(dblp)


def synthetic_archive(count):
    rows = [b'<!DOCTYPE dblp [<!ENTITY ignored "unused">]><dblp>']
    for i in range(count):
        rows.append(
            f'<article key="synthetic/{i}"><title>Title <i>{i}</i> &amp; details</title>'
            '<author>Alice Example</author><author>Bob Example</author><year>2026</year></article>'.encode()
        )
    rows.append(b"</dblp>")
    return gzip.compress(b"".join(rows), compresslevel=1)


class FakeResponse:
    def __init__(self, body, status, headers, url):
        self.body = io.BytesIO(body)
        self.status, self.headers, self.url = status, headers, url

    def geturl(self):
        return self.url

    def read(self, size=-1):
        return self.body.read(size)

    def __enter__(self):
        return self

    def __exit__(self, *_args):
        return False


class FakeOpener:
    def __init__(self, page, archive):
        page_url = dblp.PAGE
        archive_url = "https://dblp.org/releases/dblp-2026-11-01.xml.gz"
        self.responses = [
            FakeResponse(page, 200, {"Content-Length": str(len(page)), "Content-Type": "text/html;charset=utf-8"}, page_url),
            FakeResponse(archive, 206, {
                "Content-Length": str(len(archive)),
                "Content-Range": f"bytes 0-{len(archive)-1}/{len(archive)+100}",
            }, archive_url),
        ]
        self.calls = 0

    def open(self, request, timeout=None):
        self.calls += 1
        response = self.responses.pop(0)
        if self.calls == 2:
            self.asserted_archive_url = request.full_url
            if Path(dblp.urllib.parse.urlsplit(request.full_url).path).name != "dblp-2026-11-01.xml.gz":
                raise AssertionError("archive request did not use the publisher filename")
            response.url = request.full_url
        return response


class DatasetMaterializationTests(unittest.TestCase):
    def setUp(self):
        scratch = ROOT / "target/aws-qualification-repair-20261122/owner-scratch/test10"
        self.temp = tempfile.TemporaryDirectory(dir=scratch)
        self.root = Path(self.temp.name)

    def tearDown(self):
        self.temp.cleanup()

    def test_default_record_scan_limit_remains_60000(self):
        xml = b"<dblp>" + b"<article key='x'></article>" * 60001 + b"</dblp>"
        records = list(dblp.scan_records(xml, dblp.time.monotonic()))
        self.assertEqual(len(records), 60000)

    def test_explicit_local_record_limit_accepts_80000_and_rejects_80001(self):
        xml = b"<dblp>" + b"<article key='x'></article>" * 80001 + b"</dblp>"
        records = list(dblp.scan_records(xml, dblp.time.monotonic(), record_limit=80000))
        self.assertEqual(len(records), 80000)
        with self.assertRaisesRegex(dblp.QualificationError, "record limit"):
            list(dblp.scan_records(xml, dblp.time.monotonic(), record_limit=80001))

    def test_record_limit_rejects_non_integer_values(self):
        xml = b"<dblp/>"
        for value in ("80000", 1.5, True, None):
            with self.subTest(value=value):
                with self.assertRaisesRegex(dblp.QualificationError, "record limit"):
                    list(dblp.scan_records(xml, dblp.time.monotonic(), record_limit=value))

    def test_materialization_receipt_records_effective_record_limit(self):
        archive = synthetic_archive(10000)
        page = b'<html><a href="https://dblp.org/releases/dblp-2026-11-01.xml.gz">archive</a></html>'
        opener = FakeOpener(page, archive)
        output = self.root / "capture"
        with mock.patch.object(dblp.urllib.request, "build_opener", return_value=opener):
            self.assertEqual(dblp.main(["--count", "10000", "--output", str(output), "--allowed-output-root", str(self.root)]), 0)
        limits = json.loads((output / "materialized/receipt.json").read_text(encoding="utf-8"))["limits"]
        self.assertEqual(limits["completeRecords"], dblp.RECORD_LIMIT)
        self.assertEqual(limits["defaultCaptureCompleteRecords"], 60000)

    def test_cli_materializes_nested_titles_and_both_deterministic_prefixes(self):
        archive = synthetic_archive(50000)
        page = b'<html><a href="https://dblp.org/releases/dblp-2026-11-01.xml.gz">archive</a></html>'
        opener = FakeOpener(page, archive)
        output = self.root / "capture"
        with mock.patch.object(dblp.urllib.request, "build_opener", return_value=opener):
            result = dblp.main(["--count", "10000", "--count", "50000", "--output", str(output), "--allowed-output-root", str(self.root)])
        self.assertEqual(result, 0)
        self.assertEqual(opener.calls, 2)
        small = ET.parse(output / "materialized/10000/selected.xml").getroot()
        large = ET.parse(output / "materialized/50000/selected.xml").getroot()
        self.assertEqual(len(small), 10000)
        self.assertEqual(len(large), 50000)
        for count, expected in ((10000, 20000), (50000, 100000)):
            projection = json.loads((output / f"materialized/{count}/projection.json").read_text(encoding="utf-8"))
            receipt = json.loads((output / "materialized/receipt.json").read_text(encoding="utf-8"))
            stats = receipt["outputs"][str(count)]["stats"]
            self.assertEqual(stats["authorshipRelations"], expected)
            self.assertEqual(stats["uniqueCoauthorPairs"], 1)
            self.assertEqual(stats["coauthorPairMultiplicity"], count)
            self.assertEqual(stats["abstractsPresent"], 0)
            self.assertTrue(all("abstract" not in row for row in projection))
            self.assertTrue(all("ee" not in row for row in projection))
            self.assertIn("& details", projection[0]["title"])
        keys10 = {r["key"] for r in json.loads((output / "materialized/10000/projection.json").read_text())}
        keys50 = {r["key"] for r in json.loads((output / "materialized/50000/projection.json").read_text())}
        self.assertTrue(keys10 < keys50)
        self.assertEqual(len(keys10), 10000)
        self.assertEqual(len(keys50), 50000)

    def test_receipt_inventory_is_closed_under_one_root(self):
        archive = synthetic_archive(10000)
        page = b'<html><a href="https://dblp.org/releases/dblp-2026-11-01.xml.gz">archive</a></html>'
        opener = FakeOpener(page, archive)
        output = self.root / "capture"
        with mock.patch.object(dblp.urllib.request, "build_opener", return_value=opener):
            self.assertEqual(dblp.main(["--count", "10000", "--output", str(output), "--allowed-output-root", str(self.root)]), 0)
        manifest_path = output / "capture-inventory.json"
        sidecar_path = output / "capture-inventory.sha256"
        document = json.loads(manifest_path.read_text(encoding="utf-8"))
        self.assertEqual(
            document["selfExcluded"],
            ["capture-inventory.json", "capture-inventory.sha256"],
        )
        inventory = document["files"]
        self.assertFalse(any(".." in Path(name).parts for name in inventory))
        expected = {
            "source-page.html", "source-prefix.gz", "materialized/10000/selected.xml",
            "materialized/10000/projection.json", "materialized/receipt.json",
        }
        self.assertEqual(set(inventory), expected)
        payloads = {p.relative_to(output).as_posix() for p in output.rglob("*") if p.is_file()
                    and p not in (manifest_path, sidecar_path)}
        self.assertEqual(payloads, expected)
        for rel, claim in inventory.items():
            actual = output / rel
            self.assertTrue(actual.is_file(), rel)
            self.assertEqual(claim["bytes"], actual.stat().st_size)
            self.assertEqual(claim["sha256"], hashlib.sha256(actual.read_bytes()).hexdigest())
        sidecar_fields = sidecar_path.read_text(encoding="ascii").strip().split()
        self.assertEqual(len(sidecar_fields), 2)
        self.assertEqual(sidecar_fields[0], hashlib.sha256(manifest_path.read_bytes()).hexdigest())
        self.assertEqual(sidecar_fields[1], "capture-inventory.json")

    def test_wrong_publisher_archive_basename_is_not_selected(self):
        archive = synthetic_archive(10000)
        page = b'<html><a href="https://dblp.org/releases/dblp.xml.2026-11-01.gz">wrong</a></html>'
        opener = FakeOpener(page, archive)
        output = self.root / "capture"
        with mock.patch.object(dblp.urllib.request, "build_opener", return_value=opener):
            self.assertEqual(dblp.main(["--count", "10000", "--output", str(output), "--allowed-output-root", str(self.root)]), 2)
        self.assertEqual(opener.calls, 1)
        self.assertFalse((output / "materialized").exists())

    def test_http_status_and_bad_headers_are_rejected_before_body_read(self):
        class NeverRead:
            status = 500
            headers = {"Content-Length": "5"}
            def read(self, _size=-1):
                raise AssertionError("body consumed after refused HTTP status")
        with self.assertRaisesRegex(dblp.QualificationError, "status"):
            dblp.read_response(NeverRead(), 0.0, 100, 200)

        class BadRange(NeverRead):
            status = 206
            headers = {"Content-Length": "5", "Content-Range": "bytes 5-9/100"}
        with self.assertRaisesRegex(dblp.QualificationError, "Content-Range"):
            dblp.read_response(BadRange(), 0.0, 100, 206, True)

    def test_unsafe_output_path_is_rejected_before_request(self):
        opener = mock.Mock()
        output = self.root / "outside"
        args = ["--count", "10000", "--output", str(output), "--allowed-output-root", str(self.root / "missing")]
        with mock.patch.object(dblp.urllib.request, "build_opener", return_value=opener):
            self.assertEqual(dblp.main(args), 2)
        opener.open.assert_not_called()
        self.assertFalse(output.exists())

    def test_expired_deadline_is_rejected_before_body_read(self):
        class NeverRead:
            status = 200
            headers = {"Content-Length": "1", "Content-Type": "text/html;charset=utf-8"}
            def read(self, _size=-1):
                raise AssertionError("body read after deadline")
        with mock.patch.object(dblp.time, "monotonic", side_effect=[281.0]):
            with self.assertRaisesRegex(dblp.QualificationError, "deadline"):
                dblp.read_response(NeverRead(), 100.0, 10, 200)


if __name__ == "__main__":
    unittest.main(verbosity=2)
