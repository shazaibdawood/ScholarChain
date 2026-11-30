import gzip
import hashlib
import importlib.util
import json
from pathlib import Path
import sys
import tempfile
import time
import unittest
from unittest.mock import patch
from contextlib import redirect_stdout
import io

SCRIPT = Path(__file__).parents[1] / "campaign" / "dblp_qualification.py"
spec = importlib.util.spec_from_file_location("dblp_qualification", SCRIPT)
campaign = importlib.util.module_from_spec(spec); sys.modules[spec.name] = campaign; spec.loader.exec_module(campaign)


class FakeResponse:
    def __init__(self, body=b"body", status=206, headers=None):
        self.body, self.status = body, status
        self.headers = headers or {"Content-Length": str(len(body)), "Content-Range": f"bytes 0-{len(body)-1}/999"}
        self.reads = 0
    def read(self, n=-1):
        self.reads += 1; result, self.body = self.body[:n], self.body[n:]; return result


def synthetic_xml(count):
    rows = []
    for i in range(count):
        rows.append(f'<article key="synthetic:{i}"><title>Scholarly work {i}</title><year>2026</year><author>Author {i % 997}</author><author>Collaborator {i % 313}</author></article>')
    return ('<!DOCTYPE dblp SYSTEM "dblp.dtd"><dblp>' + ''.join(rows)).encode()


class CampaignTests(unittest.TestCase):
    def test_scan_record_limit_defaults_to_capture_bound(self):
        xml = synthetic_xml(campaign.RECORD_LIMIT + 1)
        self.assertEqual(campaign.RECORD_LIMIT, sum(1 for _ in campaign.scan_records(xml, time.monotonic())))

    def test_scan_record_limit_allows_only_bounded_local_override(self):
        xml = synthetic_xml(campaign.LOCAL_RECORD_LIMIT + 1)
        self.assertEqual(campaign.LOCAL_RECORD_LIMIT, sum(1 for _ in campaign.scan_records(xml, time.monotonic(), campaign.LOCAL_RECORD_LIMIT)))
        for invalid in (campaign.LOCAL_RECORD_LIMIT + 1, 0, -1, True, 1.5):
            with self.subTest(record_limit=invalid), self.assertRaises(campaign.QualificationError):
                list(campaign.scan_records(b"", time.monotonic(), invalid))

    def run_main_capture(self, root, behavior):
        output = root / "out"
        with patch.object(sys, "argv", ["dblp_qualification.py", "--count", "10000", "--output", str(output), "--allowed-output-root", str(root)]), patch.object(campaign, "capture", side_effect=behavior), redirect_stdout(io.StringIO()):
            code = campaign.main()
        return code, output

    def test_main_preserves_partial_page_when_read_fails(self):
        def capture(start, **kw):
            kw["on_metadata"]({"kind":"page","url":campaign.PAGE,"status":200,"headers":{"Content-Length":"9"}})
            kw["on_page_chunk"](b"abcde")
            raise OSError("read failed")
        with tempfile.TemporaryDirectory() as directory:
            code, out = self.run_main_capture(Path(directory), capture)
            receipt = json.loads((out/"failure-receipt.json").read_text())
            self.assertEqual(2, code); self.assertEqual(b"abcde", (out/"source-page.html").read_bytes())
            self.assertEqual(5, receipt["pageBytes"]); self.assertEqual(hashlib.sha256(b"abcde").hexdigest(), receipt["pageSha256"])
            self.assertEqual(200, receipt["http"]["page"]["status"])

    def test_main_receipts_unexpected_status_without_body_read(self):
        reads = []
        def capture(start, **kw):
            kw["on_metadata"]({"kind":"page","url":campaign.PAGE,"status":302,"headers":{"Location":"https://elsewhere.invalid/"}})
            raise campaign.QualificationError("unexpected HTTP status 302")
        with tempfile.TemporaryDirectory() as directory:
            code, out = self.run_main_capture(Path(directory), capture)
            receipt = json.loads((out/"failure-receipt.json").read_text())
            self.assertEqual(2, code); self.assertEqual([], reads)
            self.assertEqual(302, receipt["http"]["page"]["status"])
            self.assertEqual(0, receipt["pageBytes"]); self.assertEqual(hashlib.sha256(b"").hexdigest(), receipt["pageSha256"])

    def test_main_preserves_complete_page_and_partial_archive_on_archive_failure(self):
        page = b"page complete"
        def capture(start, **kw):
            kw["on_metadata"]({"kind":"page","url":campaign.PAGE,"status":200,"headers":{"Content-Length":str(len(page))}})
            kw["on_page_chunk"](page)
            kw["on_metadata"]({"kind":"archive","url":"https://dblp.org/a.gz","status":206,"headers":{"Content-Range":"bytes 0-99/1000"}})
            kw["on_archive_chunk"](b"partial archive")
            raise OSError("archive read failed")
        with tempfile.TemporaryDirectory() as directory:
            code, out = self.run_main_capture(Path(directory), capture)
            receipt = json.loads((out/"failure-receipt.json").read_text())
            self.assertEqual(2, code)
            self.assertEqual(hashlib.sha256(page).hexdigest(), receipt["pageSha256"])
            self.assertEqual(hashlib.sha256(b"partial archive").hexdigest(), receipt["archivePrefixSha256"])
            self.assertEqual(206, receipt["http"]["archive"]["status"])

    def test_rejects_http_error_metadata_before_body_read(self):
        response = FakeResponse(status=200)
        with self.assertRaises(campaign.QualificationError): campaign.read_response(response, time.monotonic(), 1024, 206, True)
        self.assertEqual(0, response.reads)

    def test_range_requires_origin_zero_and_consistent_length(self):
        response = FakeResponse(headers={"Content-Length":"4", "Content-Range":"bytes 1-4/9"})
        with self.assertRaises(campaign.QualificationError): campaign.read_response(response, time.monotonic(), 10, 206, True)
        self.assertEqual(0, response.reads)

    def test_chunked_html_page_allows_missing_length_with_bounded_read(self):
        body = b'<html>bounded chunked page</html>'
        headers = {"Content-Type":"text/html; charset=utf-8", "Transfer-Encoding":"chunked", "Set-Cookie":"csrf=private-token"}
        response = FakeResponse(body=body, status=200, headers=headers)
        self.assertEqual(body, campaign.read_response(response, time.monotonic(), 1024, 200, False))
        self.assertGreaterEqual(response.reads, 2)

    def test_chunked_page_rejects_invalid_type_encoding_and_framing_before_read(self):
        cases = (
            {"Transfer-Encoding":"chunked"},
            {"Content-Type":"text/html", "Content-Encoding":"gzip", "Transfer-Encoding":"chunked"},
            {"Content-Type":"text/html", "Content-Length":"2048"},
            {"Content-Type":"text/html", "Transfer-Encoding":"gzip"},
        )
        for headers in cases:
            with self.subTest(headers=headers):
                response = FakeResponse(status=200, headers=headers)
                with self.assertRaises(campaign.QualificationError):
                    campaign.read_response(response, time.monotonic(), 1024, 200, False)
                self.assertEqual(0, response.reads)

    def test_fetch_receipt_metadata_excludes_cookie_and_unknown_headers(self):
        class OpenResponse(FakeResponse):
            def __enter__(self): return self
            def __exit__(self, *args): return False
            def geturl(self): return campaign.PAGE

        response = OpenResponse(body=b'<html>page</html>', status=200, headers={
            "Content-Type":"text/html", "Transfer-Encoding":"chunked",
            "Set-Cookie":"csrf=private-token", "X-Private":"hidden",
        })
        metadata, observations = [], []
        with patch.object(campaign.urllib.request, "build_opener", return_value=type("Opener", (), {"open":lambda self, *a, **k: response})()):
            body, receipt = campaign.fetch(campaign.PAGE, time.monotonic(), 1024, 200, on_headers=metadata.append, observe=observations.append)
        serialized = json.dumps({"receipt":receipt,"metadata":metadata,"observations":observations}, sort_keys=True)
        self.assertEqual(b'<html>page</html>', body)
        self.assertNotIn("Set-Cookie", serialized); self.assertNotIn("csrf=private-token", serialized)
        self.assertNotIn("X-Private", serialized)
        self.assertEqual({"Content-Type":"text/html", "Transfer-Encoding":"chunked"}, receipt["headers"])

    def test_url_policy_rejects_credentials_ports_fragments_redirect_targets(self):
        for url in ("http://dblp.org/a.gz", "https://example.org/a.gz", "https://user@dblp.org/a.gz", "https://dblp.org:444/a.gz", "https://dblp.org/a.gz#x", "https://dblp.org/a.gz?x=1"):
            with self.subTest(url=url), self.assertRaises(campaign.QualificationError): campaign.checked_url(url)

    def test_publisher_archive_filename_uses_published_snapshot_name(self):
        parser = campaign.ArchiveLinkParser(); parser.feed('<a href="https://dblp.org/dblp-2026-11-01.xml.gz">snapshot</a>')
        self.assertEqual(["https://dblp.org/dblp-2026-11-01.xml.gz"], parser.links)
        wrong = campaign.ArchiveLinkParser(); wrong.feed('<a href="https://dblp.org/dblp.xml.2026-11-01.gz">wrong</a>')
        self.assertEqual([], wrong.links)

    def test_complete_fragments_keep_original_keys_offsets_and_known_entities(self):
        source = b'<!DOCTYPE dblp [<!ENTITY ignored "x">]><dblp><article key="orig:A"><title>Alpha &amp; Beta &eacute;</title><author>A</author></article><book key="orig:B"><title>Book</title><author>B</author></book>'
        records = list(campaign.scan_records(source, time.monotonic()))
        self.assertEqual(["orig:A", "orig:B"], [r[2] for r in records])
        self.assertEqual([source.index(b"<article"), source.index(b"<book")], [r[3] for r in records])
        self.assertEqual("Alpha & Beta é", campaign.project(*records[0][:3])["title"])

    def test_incomplete_tail_preserves_only_closed_publications_and_crc_is_checked(self):
        prefix = b'<dblp><article key="a"><title>A</title><author>A</author></article><article key="b"><title>B'
        self.assertEqual(["a"], [r[2] for r in campaign.scan_records(prefix, time.monotonic())])
        data = bytearray(gzip.compress(b"<dblp/>")); data[-5] ^= 1
        with self.assertRaises(campaign.QualificationError): campaign.decompress_prefix(bytes(data), time.monotonic())

    def test_nested_and_oversized_publications_fail_closed(self):
        with self.assertRaises(campaign.QualificationError): list(campaign.scan_records(b'<dblp><article key="a"><article key="b"/></article>', time.monotonic()))
        with self.assertRaises(campaign.QualificationError): list(campaign.scan_records(b'<dblp><article key="a"><title>' + b'x' * campaign.RECORD_BYTES + b'</title>', time.monotonic()))

    def test_project_requires_title_key_and_authors_and_rejects_unknown_entity(self):
        self.assertIsNone(campaign.project(b'<article key="x"><author>A</author></article>', "article", "x"))
        self.assertIsNone(campaign.project(b'<article key="x"><title>&unknown;</title><author>A</author></article>', "article", "x"))
        fragment = ('<article key="many"><title>Title</title>' + ''.join('<author>N</author>' for _ in range(257)) + '</article>').encode()
        self.assertIsNone(campaign.project(fragment, "article", "many"))

    def test_projection_counts_only_actual_authors_and_rejects_web_or_editor_only_records(self):
        self.assertIsNone(campaign.project(b'<www key="home"><title>HomePage</title><author>A</author></www>', "www", "home"))
        self.assertIsNone(campaign.project(b'<article key="editors"><title>Volume</title><editor>E</editor></article>', "article", "editors"))
        self.assertIsNone(campaign.project(b'<article key="empty"><title>Nameless</title><author> </author></article>', "article", "empty"))
        mixed = campaign.project(b'<article key="mixed"><title>Volume</title><author> A  Author </author><editor>E Editor</editor></article>', "article", "mixed")
        self.assertEqual(["A Author"], mixed["authors"])

    def test_choose_reports_complete_record_eligibility_counts(self):
        records = [
            (b'<www key="home"><title>HomePage</title><author>A</author></www>', "www", "home", 0),
            (b'<article key="editors"><title>Volume</title><editor>E</editor></article>', "article", "editors", 1),
            (b'<article key="mixed"><title>Volume</title><author>A</author><editor>E</editor></article>', "article", "mixed", 2),
        ]
        selected, stats = campaign.choose(records, 1)
        self.assertEqual(["A"], selected[0][1]["authors"])
        self.assertEqual((3, 2, 1), (stats["observedCompleteRecords"], stats["rejectedCompleteRecords"], stats["rejectedWebRecords"]))

    def test_population_materializes_nested_10k_and_50k_with_hash_closure(self):
        xml = synthetic_xml(50000); start = time.monotonic()
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory); out = root / "capture"
            result = campaign.materialize(xml, [10000, 50000], out, root, {"fixture":True}, start, b"page", b"compressed")
            self.assertEqual(10000, result["10000"]["selectedWorks"])
            self.assertEqual(50000, result["50000"]["selectedWorks"])
            self.assertEqual(50000, result["50000"]["eligibleDistinctKeys"])
            small = json.loads((out/"10000/projection.json").read_text(encoding="utf-8"))
            large = json.loads((out/"50000/projection.json").read_text(encoding="utf-8"))
            self.assertEqual([w["key"] for w in large[:10000]], [w["key"] for w in small])
            receipt = json.loads((out/"receipt.json").read_text(encoding="utf-8"))
            for rel, entry in receipt["files"].items():
                data = (out/rel).read_bytes()
                self.assertEqual(len(data), entry["bytes"]); self.assertEqual(hashlib.sha256(data).hexdigest(), entry["sha256"])
            self.assertIn("Scholarly work", (out/"50000/selected.xml").read_text(encoding="utf-8"))
            self.assertFalse(any(k.startswith("../") for k in receipt["files"]))
            self.assertFalse(any(k.startswith("../") for k in receipt["files"]))

    def test_tiny_disk_cap_refuses_before_materialized_payload_write(self):
        xml = synthetic_xml(10000)
        with tempfile.TemporaryDirectory() as directory, patch.object(campaign, "DISK_LIMIT", 4096):
            root = Path(directory); out = root/"materialized"
            with self.assertRaises(campaign.QualificationError): campaign.materialize(xml, [10000], out, root, {}, time.monotonic())
            self.assertFalse((out/"10000/selected.xml").exists())

    def test_cli_fake_capture_writes_closed_root_inventory(self):
        xml = synthetic_xml(10000)
        page, archive = b"fake page", b"fake gzip prefix"
        def fake_capture(start, **kw):
            kw["on_metadata"]({"kind":"page","url":campaign.PAGE,"status":200,"headers":{}})
            kw["on_page_chunk"](page)
            kw["on_metadata"]({"kind":"archive","url":"https://dblp.org/dblp-2026-11-01.xml.gz","status":206,"headers":{}})
            kw["on_archive_chunk"](archive)
            return page, archive, {"page":{"url":campaign.PAGE},"archive":{"url":"https://dblp.org/dblp-2026-11-01.xml.gz"}}
        with tempfile.TemporaryDirectory() as directory:
            root=Path(directory); out=root/"out"
            with patch.object(campaign, "capture", side_effect=fake_capture), patch.object(campaign, "decompress_prefix", return_value=xml), patch.object(sys, "argv", ["dblp", "--count", "10000", "--output", str(out), "--allowed-output-root", str(root)]), redirect_stdout(io.StringIO()):
                self.assertEqual(0, campaign.main())
            doc=json.loads((out/"capture-inventory.json").read_text())
            self.assertEqual({"source-page.html","source-prefix.gz","materialized/receipt.json","materialized/10000/selected.xml","materialized/10000/projection.json"},set(doc["files"]))
            for rel, entry in doc["files"].items():
                data=(out/rel).read_bytes(); self.assertEqual((len(data),hashlib.sha256(data).hexdigest()),(entry["bytes"],entry["sha256"]))
            self.assertEqual(hashlib.sha256((out/"capture-inventory.json").read_bytes()).hexdigest(),(out/"capture-inventory.sha256").read_text().split()[0])


if __name__ == "__main__": unittest.main()
