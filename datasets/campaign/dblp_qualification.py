"""Bounded, provenance-preserving DBLP prefix capture and materialization."""
from __future__ import annotations

import argparse
import hashlib
import html
import html.parser
import json
import os
from pathlib import Path
import re
import socket
import time
import urllib.error
import urllib.parse
import urllib.request
import xml.etree.ElementTree as ET
import zlib
import stat

PAGE = "https://drops.dagstuhl.de/entities/artifact/10.4230/dblp.xml.2026-11-01"
PAGE_BASENAME = "dblp-2026-11-01.xml"
HOSTS = {"drops.dagstuhl.de", "dblp.org"}
PAGE_LIMIT, COMPRESSED_LIMIT, PLAIN_LIMIT = 256 * 1024, 16 * 1024**2, 128 * 1024**2
DISK_LIMIT, FILE_LIMIT = 256 * 1024**2, 128
RECORD_LIMIT, RECORD_BYTES, AUTHOR_LIMIT, REQUEST_LIMIT = 60000, 1024**2, 256, 3
LOCAL_RECORD_LIMIT = 80000
DEADLINE = 180
KINDS = ("article", "inproceedings", "proceedings", "book", "incollection", "phdthesis", "mastersthesis", "www", "data")
START_RE = re.compile(br"<(article|inproceedings|proceedings|book|incollection|phdthesis|mastersthesis|www|data)\b", re.I)


class QualificationError(ValueError):
    pass


def check_time(start: float) -> None:
    if time.monotonic() - start > DEADLINE:
        raise QualificationError("180-second end-to-end deadline exceeded")


def tree_size(root: Path) -> int:
    total = 0
    if not root.exists(): return 0
    for p in root.rglob("*"):
        if p.is_symlink() or (p.exists() and getattr(p.lstat(), "st_file_attributes", 0) & getattr(stat, "FILE_ATTRIBUTE_REPARSE_POINT", 0x400)):
            raise QualificationError("capture tree contains symlink/reparse point")
        if p.is_file(): total += p.stat().st_size
    return total


def write_root_inventory(root: Path) -> None:
    entries = {}
    for path in sorted(root.rglob("*")):
        if path.is_symlink() or (path.exists() and getattr(path.lstat(), "st_file_attributes", 0) & getattr(stat, "FILE_ATTRIBUTE_REPARSE_POINT", 0x400)):
            raise QualificationError("capture tree contains symlink/reparse point")
        if path.is_file() and path.name not in ("capture-inventory.json", "capture-inventory.sha256"):
            data = path.read_bytes()
            entries[path.relative_to(root).as_posix()] = {"bytes":len(data), "sha256":hashlib.sha256(data).hexdigest()}
    if len(entries) + 2 > FILE_LIMIT or sum(v["bytes"] for v in entries.values()) > DISK_LIMIT - 1024**2:
        raise QualificationError("capture tree disk/file cap exceeded")
    document = {"files":entries,"selfExcluded":["capture-inventory.json","capture-inventory.sha256"]}
    raw = (json.dumps(document,sort_keys=True,indent=2)+"\n").encode()
    with (root/"capture-inventory.json").open("xb") as stream: stream.write(raw)
    with (root/"capture-inventory.sha256").open("x",encoding="ascii",newline="\n") as stream: stream.write(hashlib.sha256(raw).hexdigest()+"  capture-inventory.json\n")


def checked_url(url: str) -> str:
    p = urllib.parse.urlsplit(url)
    if (p.scheme != "https" or (p.hostname or "").lower() not in HOSTS or p.username or p.password
            or p.port not in (None, 443) or p.fragment or p.query):
        raise QualificationError("URL is outside the fixed HTTPS allowlist")
    return url


class ArchiveLinkParser(html.parser.HTMLParser):
    def __init__(self):
        super().__init__(); self.links = []
    def handle_starttag(self, tag, attrs):
        for key, value in attrs:
            if key.lower() == "href" and value:
                p = urllib.parse.urlsplit(urllib.parse.urljoin(PAGE, html.unescape(value)))
                if p.path.rsplit("/", 1)[-1] == PAGE_BASENAME + ".gz":
                    self.links.append(urllib.parse.urlunsplit((p.scheme, p.netloc, p.path, p.query, "")))


RECEIPT_HEADERS = frozenset({"content-type", "content-length", "content-range", "content-encoding", "transfer-encoding", "etag", "last-modified", "date", "cache-control", "expires", "server"})


def _safe_headers(headers):
    return {key: value for key, value in headers.items() if key.lower() in RECEIPT_HEADERS}


def _headers(response, status, limit, byte_range):
    if response.status != status:
        raise QualificationError(f"unexpected HTTP status {response.status}")
    h = response.headers
    length = h.get("Content-Length", "")
    if length:
        if not length.isdigit() or not 0 < int(length) <= limit:
            raise QualificationError("invalid or out-of-bound Content-Length")
        declared_length = int(length)
    else:
        declared_length = None
    if byte_range:
        if declared_length is None:
            raise QualificationError("archive response requires Content-Length")
        m = re.fullmatch(r"bytes 0-(\d+)/(\d+)", h.get("Content-Range", ""))
        if not m or int(m.group(1)) + 1 != declared_length or int(m.group(2)) <= int(m.group(1)):
            raise QualificationError("invalid origin-zero Content-Range/length")
    else:
        if declared_length == 0:
            raise QualificationError("empty page response")
        if h.get("Content-Type", "").split(";", 1)[0].strip().lower() != "text/html":
            raise QualificationError("page response must have Content-Type text/html")
        encoding = h.get("Content-Encoding", "").strip().lower()
        if encoding not in ("", "identity"):
            raise QualificationError("encoded response is not accepted")
        transfer = h.get("Transfer-Encoding", "").strip().lower()
        if transfer and transfer != "chunked":
            raise QualificationError("unsupported transfer encoding")
        if transfer == "chunked" and declared_length is not None:
            raise QualificationError("ambiguous page framing")
        if declared_length is None and transfer != "chunked":
            raise QualificationError("page without Content-Length must use chunked transfer encoding")
    return declared_length


def read_response(response, start, limit, expected_status, expected_range=None, on_chunk=None, observe=None):
    if observe: observe({"status": response.status, "headers": _safe_headers(response.headers), "partialBytes": 0, "partialSha256": hashlib.sha256(b"").hexdigest()})
    length = _headers(response, expected_status, limit, expected_range)
    chunks, total = [], 0
    while True:
        check_time(start)
        block = response.read(min(65536, limit + 1 - total))
        if not block: break
        total += len(block)
        if total > limit: raise QualificationError("response byte limit exceeded")
        chunks.append(block)
        if on_chunk: on_chunk(block)
        if observe: observe({"status": response.status, "headers": _safe_headers(response.headers), "partialBytes": total, "partialSha256": hashlib.sha256(b"".join(chunks)).hexdigest()})
    if length is not None and total != length: raise QualificationError("body length differs from declared length")
    return b"".join(chunks)


def fetch(url, start, limit, status, byte_range=None, on_chunk=None, observe=None, on_headers=None):
    checked_url(url)
    check_time(start)
    req = urllib.request.Request(url, headers={"User-Agent": "ScholarChain-bounded-dataset-capture/1", **({"Range": byte_range} if byte_range else {})})
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}), _NoRedirect())
    try:
        with opener.open(req, timeout=max(.1, DEADLINE - (time.monotonic() - start))) as response:
            final = checked_url(response.geturl())
            if final != url: raise QualificationError("response URL differs from requested snapshot URL")
            safe_headers = _safe_headers(response.headers)
            if on_headers: on_headers({"url": final, "status": response.status, "headers": safe_headers})
            body = read_response(response, start, limit, status, bool(byte_range), on_chunk, observe)
            return body, {"url": final, "status": response.status, "headers": safe_headers}
    except urllib.error.HTTPError as exc:
        safe_headers = _safe_headers(exc.headers)
        if on_headers: on_headers({"url": url, "status": exc.code, "headers": safe_headers})
        if observe: observe({"status": exc.code, "headers": safe_headers, "partialBytes": 0, "partialSha256": hashlib.sha256(b"").hexdigest()})
        raise QualificationError(f"HTTP status {exc.code}; response body not consumed") from exc


class _NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        raise urllib.error.HTTPError(req.full_url, code, "redirect refused", headers, fp)


def capture(start=None, fetcher=fetch, on_page=None, on_archive_chunk=None, observe=None, on_page_chunk=None, on_metadata=None):
    start = time.monotonic() if start is None else start
    def page_meta(meta):
        if on_metadata: on_metadata({"kind": "page", **meta})
    if fetcher is fetch:
        page, page_receipt = fetcher(PAGE, start, PAGE_LIMIT, 200, on_chunk=on_page_chunk or on_page, observe=observe, on_headers=page_meta)
    else:
        page, page_receipt = fetcher(PAGE, start, PAGE_LIMIT, 200)
        if on_page_chunk: on_page_chunk(page)
        elif on_page: on_page(page)
        page_meta(page_receipt)
    parser = ArchiveLinkParser(); parser.feed(page.decode("utf-8", "strict"))
    urls = sorted({checked_url(u) for u in parser.links})
    if len(urls) != 1: raise QualificationError(f"expected exactly one fixed snapshot archive link, found {len(urls)}")
    if fetcher is fetch:
        raw, archive_receipt = fetcher(urls[0], start, COMPRESSED_LIMIT, 206, "bytes=0-16777215", on_archive_chunk, observe=observe, on_headers=lambda meta: on_metadata({"kind":"archive", **meta}) if on_metadata else None)
    else:
        raw, archive_receipt = fetcher(urls[0], start, COMPRESSED_LIMIT, 206, "bytes=0-16777215")
        if on_archive_chunk: on_archive_chunk(raw)
        if on_metadata: on_metadata({"kind":"archive", **archive_receipt})
    return page, raw, {"page": page_receipt, "archive": archive_receipt, "archiveUrl": urls[0]}


def decompress_prefix(raw: bytes, start: float) -> bytes:
    if len(raw) > COMPRESSED_LIMIT: raise QualificationError("compressed prefix exceeds limit")
    dec = zlib.decompressobj(16 + zlib.MAX_WBITS)
    out = bytearray()
    for pos in range(0, len(raw), 65536):
        check_time(start)
        try: out.extend(dec.decompress(raw[pos:pos+65536], PLAIN_LIMIT + 1 - len(out)))
        except zlib.error as exc: raise QualificationError(f"gzip prefix/CRC invalid: {exc}") from exc
        if len(out) > PLAIN_LIMIT or dec.unconsumed_tail: raise QualificationError("decompressed prefix exceeds limit")
    if dec.eof:
        out.extend(dec.flush())
    # A range may end within the gzip member; completed members validate CRC in zlib.
    if len(out) > PLAIN_LIMIT: raise QualificationError("decompressed prefix exceeds limit")
    return bytes(out)


def _projection_xml(fragment: bytes) -> bytes | None:
    # DBLP publication fragments use HTML named references. Convert known references
    # for XML projection only; unknown names make the record ineligible.
    try:
        text = fragment.decode("utf-8", "strict")
        text = re.sub(r"&([A-Za-z][A-Za-z0-9]+);", lambda m: "".join(f"&#{ord(ch)};" for ch in html.unescape(m.group(0))) if html.unescape(m.group(0)) != m.group(0) else m.group(0), text)
        if re.search(r"&[A-Za-z][A-Za-z0-9]+;", text): return None
        return text.encode("utf-8")
    except UnicodeDecodeError:
        return None


def scan_records(xml: bytes, start: float, record_limit: int = RECORD_LIMIT):
    if isinstance(record_limit, bool) or not isinstance(record_limit, int) or not 1 <= record_limit <= LOCAL_RECORD_LIMIT:
        raise QualificationError(f"record limit must be between 1 and {LOCAL_RECORD_LIMIT}")
    # Locate publication starts without repeatedly slicing the source. Ignore the
    # outer archive preamble/DTD. Each candidate is bounded before parsing.
    pos = 0; seen = 0
    while True:
        check_time(start)
        match = START_RE.search(xml, pos)
        if not match: break
        kind = match.group(1).decode("ascii").lower()
        tag_start = match.start(); quote = None; tag_end = tag_start
        while tag_end < len(xml):
            if tag_end % 4096 == 0: check_time(start)
            c = xml[tag_end]
            if quote:
                if c == quote: quote = None
            elif c in (34, 39): quote = c
            elif c == 62: break
            tag_end += 1
            if tag_end - tag_start > RECORD_BYTES: raise QualificationError("publication start tag exceeds 1 MiB")
        if tag_end >= len(xml): break
        head = xml[tag_start:tag_end+1]
        key_match = re.search(br"\bkey\s*=\s*([\"'])(.*?)\1", head, re.S)
        key = key_match.group(2).decode("utf-8", "strict") if key_match else None
        depth, cursor = 1, tag_end + 1
        token_re = re.compile(br"</?" + re.escape(kind.encode()) + br"\b[^>]*>", re.I)
        closing_end = None
        while depth and cursor < len(xml) and cursor - tag_start <= RECORD_BYTES:
            check_time(start)
            next_token = token_re.search(xml, cursor, min(len(xml), tag_start + RECORD_BYTES + 1))
            if not next_token: break
            token = next_token.group(0)
            if token.startswith(b"</"): depth -= 1
            elif not token.rstrip().endswith(b"/>"): depth += 1
            cursor = next_token.end()
            if depth == 0: closing_end = cursor; break
        if depth and (cursor - tag_start > RECORD_BYTES or len(xml) - tag_start > RECORD_BYTES): raise QualificationError("publication exceeds 1 MiB")
        if closing_end is None:
            # A trailing incomplete publication in a bounded range is expected.
            break
        fragment = xml[tag_start:closing_end]
        if re.search(br"<!\s*(?:DOCTYPE|ENTITY)\b", fragment, re.I): raise QualificationError("DTD/entity declaration inside publication")
        if START_RE.search(fragment, tag_end - tag_start + 1): raise QualificationError("nested publication record")
        if b"<" + kind.encode() in fragment[tag_end-tag_start+1:]:
            # Nested same-kind publication is malformed and must not be silently accepted.
            if re.search(br"<" + kind.encode() + br"\b", fragment[tag_end-tag_start+1:], re.I):
                raise QualificationError("nested publication record")
        seen += 1
        yield (fragment, kind, key, tag_start)
        if seen >= record_limit: break
        pos = closing_end
    return


def project(fragment, kind, key):
    if not key or kind.lower() == "www": return None
    safe = _projection_xml(fragment)
    if safe is None: return None
    try: root = ET.fromstring(safe)
    except ET.ParseError: return None
    title_node = next((n for n in root.iter() if n.tag.rsplit("}", 1)[-1] == "title"), None)
    title = " ".join("".join(title_node.itertext()).split()) if title_node is not None else ""
    authors = [" ".join((n.text or "").split()) for n in root if n.tag.rsplit("}", 1)[-1] == "author"]
    authors = [a for a in authors if a]
    if len(authors) > AUTHOR_LIMIT or not authors or not title: return None
    return {"key": key, "kind": kind, "title": title, "year": root.findtext("year"), "authors": authors}


def choose(records, count):
    bykey = {}
    duplicates = conflicts = 0
    observed = rejected = rejected_web = 0
    for frag, kind, key, offset in records:
        observed += 1
        p = project(frag, kind, key)
        if p is None:
            rejected += 1
            if kind.lower() == "www": rejected_web += 1
            continue
        if key in bykey:
            duplicates += 1
            if bykey[key][0] != frag:
                conflicts += 1
                raise QualificationError(f"conflicting duplicate original DBLP key: {key}")
            continue
        bykey[key] = (frag, p, offset)
    eligible = sorted(bykey, key=lambda k: (hashlib.sha256(k.encode()).hexdigest(), k))
    if len(eligible) < count: raise QualificationError(f"captured population has {len(eligible)} eligible distinct works; {count} required")
    return [bykey[k] for k in eligible[:count]], {"duplicateEligibleKeys": duplicates, "conflictingDuplicateKeys": conflicts, "eligibleDistinctKeys": len(eligible), "observedCompleteRecords": observed, "rejectedCompleteRecords": rejected, "rejectedWebRecords": rejected_web, "eligiblePolicy": "non-www record with original key, meaningful title, and 1-256 actual author elements; editors excluded"}


def _safe_output(output: Path, allowed_root: Path, allow_existing=False):
    if not output.is_absolute() or not allowed_root.is_absolute(): raise QualificationError("output and approved root must be absolute")
    root = allowed_root.resolve(strict=True)
    probe = output
    while probe != probe.parent:
        if probe.is_symlink() or (probe.exists() and getattr(probe.lstat(), "st_file_attributes", 0) & getattr(stat, "FILE_ATTRIBUTE_REPARSE_POINT", 0x400)):
            raise QualificationError("output path contains a symlink/reparse point")
        probe = probe.parent
    if output.exists(): raise QualificationError("output must be absent")
    parent = output.parent.resolve(strict=True)
    if root not in (parent, *parent.parents): raise QualificationError("output parent escapes approved root")
    return root


def materialize(xml: bytes, counts, output: Path, allowed_root: Path, receipts: dict, start=None, raw_page=b"", raw_prefix=b"", record_limit: int = RECORD_LIMIT):
    start = time.monotonic() if start is None else start
    root = _safe_output(output, allowed_root)
    counts = sorted(set(counts))
    if not counts or any(c not in (10000, 50000) for c in counts): raise QualificationError("counts must be 10000 and/or 50000")
    selected50, dedup = choose(scan_records(xml, start, record_limit), max(counts))
    records_count = sum(1 for _ in scan_records(xml, start, record_limit))
    products = {}
    for count in counts:
        authorships = pair_mentions = 0; pairs = set(); unique_names = set()
        rows = selected50[:count]; works = []; pair_count = 0
        for frag, p, offset in rows:
            check_time(start)
            authorships += len(p["authors"]); unique_names.update(p["authors"])
            names = sorted(set(p["authors"]))
            for i, a in enumerate(names):
                for b in names[i+1:]:
                    check_time(start); pair_count += 1; pair_mentions += 1; pairs.add((a,b))
                    if len(pairs) > 1_000_000: raise QualificationError("unique coauthor-pair cap exceeded")
            works.append({**p, "sourceOffset": offset, "sourceFragmentSha256": hashlib.sha256(frag).hexdigest(), "sourceFragmentXml": frag.decode("utf-8", "strict")})
        normalized = []
        for frag, p, _offset in rows:
            safe = _projection_xml(frag)
            normalized.append(ET.tostring(ET.fromstring(safe), encoding="unicode"))
        document = ("<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<dblp>\n" + "\n".join(normalized) + "\n</dblp>\n").encode()
        stats = {"selectedWorks":len(works),"capturedCompleteRecords":records_count,**dedup,"uniqueAuthorNames":len(unique_names),"authorshipRelations":authorships,"uniqueCoauthorPairs":len(pairs),"coauthorPairMultiplicity":pair_mentions,"abstractsPresent":0,"embeddings":"not generated","humanResolvedPeople":"unknown"}
        products[str(count)] = (document, works, stats)
    # Shared capture: selected sets must be nested and selection keys deterministic.
    output.mkdir(exist_ok=True)
    inventory = {}; total = tree_size(output.parent); file_count = sum(1 for p in output.parent.rglob("*") if p.is_file())
    try:
        for name, data in (("source-page.html",raw_page),("source-prefix.gz",raw_prefix)):
            if data:
                total += len(data); file_count += 1
                if total > DISK_LIMIT or file_count > FILE_LIMIT: raise QualificationError("output disk/file cap exceeded")
                target = output/name
                if target.exists():
                    if target.read_bytes() != data: raise QualificationError("captured source bytes changed during materialization")
                else:
                    with target.open("xb") as f: f.write(data)
                inventory[name] = {"bytes":len(data),"sha256":hashlib.sha256(data).hexdigest()}
        # This receipt inventories only payloads in its own materialized directory.
        for count, (document, works, stats) in products.items():
            for name,data in ((f"{count}/selected.xml",document),(f"{count}/projection.json",(json.dumps(works,ensure_ascii=False,sort_keys=True,indent=2)+"\n").encode())):
                total += len(data); file_count += 1
                if total > DISK_LIMIT - 1024**2 or file_count + 3 > FILE_LIMIT: raise QualificationError("output disk/file cap exceeded")
                path = output/name; path.parent.mkdir(exist_ok=True)
                with path.open("xb") as f: f.write(data)
                inventory[name] = {"bytes":len(data),"sha256":hashlib.sha256(data).hexdigest()}
        receipt = {"sourcePage":PAGE,"license":"CC0","snapshot":"DBLP 2026-11-01","publisherArchiveMd5Claim":"18ad5db59592406ec74289975c4b44cb","fullArchiveIntegrityVerified":False,"prefixSelectionBias":True,"partialCapture":True,"capture":receipts,"limits":{"pageBytes":PAGE_LIMIT,"compressedPrefixBytes":COMPRESSED_LIMIT,"decompressedBytes":PLAIN_LIMIT,"diskBytes":DISK_LIMIT,"files":FILE_LIMIT,"completeRecords":record_limit,"defaultCaptureCompleteRecords":RECORD_LIMIT,"recordBytes":RECORD_BYTES,"authorsPerRecord":AUTHOR_LIMIT,"deadlineSeconds":DEADLINE},"outputs":{k:{"stats":v[2],"selection":"sha256-original-dblp-key-v1"} for k,v in products.items()},"files":inventory}
        data=(json.dumps(receipt,sort_keys=True,indent=2)+"\n").encode(); total += len(data); file_count += 1
        if total > DISK_LIMIT - 1024**2 or file_count + 2 > FILE_LIMIT: raise QualificationError("output disk/file cap exceeded")
        with (output/"receipt.json").open("xb") as f: f.write(data)
        # Root closure binds raw inputs, child payloads, and the child receipt.
    except Exception:
        raise
    check_time(start)
    return {k:v[2] for k,v in products.items()}


def main(argv=None):
    ap=argparse.ArgumentParser(); ap.add_argument("--count",type=int,choices=(10000,50000),action="append",required=True); ap.add_argument("--output",type=Path,required=True); ap.add_argument("--allowed-output-root",type=Path,required=True)
    a=ap.parse_args(argv); start=time.monotonic()
    try:
        _safe_output(a.output,a.allowed_output_root)  # validate destination before any request
        a.output.mkdir()
        raw_archive = bytearray(); acquisition = {"status":"incomplete","startedMonotonicSeconds":0}
        def save_page(data):
            target = a.output/"source-page.html"
            existing_files = sum(1 for p in a.output.rglob("*") if p.is_file())
            if acquisition.get("pageBytes", 0) + len(data) > PAGE_LIMIT or tree_size(a.output) + len(data) > DISK_LIMIT - 1024**2 or (not target.exists() and existing_files + 3 > FILE_LIMIT): raise QualificationError("page/disk/file limit exceeded")
            with target.open("ab" if target.exists() else "xb") as stream: stream.write(data)
            acquisition["pageBytes"] = acquisition.get("pageBytes", 0) + len(data)
            acquisition["pageSha256"] = hashlib.sha256(target.read_bytes()).hexdigest()
        def save_archive(block):
            target = a.output/"source-prefix.gz"
            existing_files = sum(1 for p in a.output.rglob("*") if p.is_file())
            if len(raw_archive) + len(block) > COMPRESSED_LIMIT or tree_size(a.output) + len(block) > DISK_LIMIT - 1024**2 or (not target.exists() and existing_files + 3 > FILE_LIMIT): raise QualificationError("archive/disk/file limit exceeded")
            with target.open("ab" if target.exists() else "xb") as stream: stream.write(block)
            raw_archive.extend(block)
        def save_metadata(meta):
            kind = meta.pop("kind")
            acquisition.setdefault("http", {})[kind] = meta
        try:
            page,raw,receipt=capture(start,on_page_chunk=save_page,on_archive_chunk=save_archive,on_metadata=save_metadata)
            acquisition.update(status="captured",capture=receipt)
            plain=decompress_prefix(raw,start)
            result=materialize(plain,a.count,a.output/"materialized",a.allowed_output_root,receipt,start)
            write_root_inventory(a.output)
            acquisition.update(status="materialized")
            # materialize owns the final receipt; include acquisition status in stdout result.
            print(json.dumps(result,sort_keys=True)); return 0
        except Exception as exc:
            acquisition.update(status="failed",errorType=type(exc).__name__,error=str(exc),pageBytes=acquisition.get("pageBytes",0),pageSha256=acquisition.get("pageSha256",hashlib.sha256(b"").hexdigest()),archivePrefixBytes=len(raw_archive),archivePrefixSha256=hashlib.sha256(raw_archive).hexdigest())
            failure=(json.dumps(acquisition,sort_keys=True,indent=2)+"\n").encode()
            if not (a.output/"failure-receipt.json").exists() and tree_size(a.output) + len(failure) <= DISK_LIMIT - 1024**2:
                with (a.output/"failure-receipt.json").open("xb") as stream: stream.write(failure)
            try: write_root_inventory(a.output)
            except (OSError, QualificationError): pass
            print(f"qualification refused: {exc}"); return 2
    except Exception as exc: print(f"qualification refused: {exc}"); return 2


if __name__ == "__main__": raise SystemExit(main())
