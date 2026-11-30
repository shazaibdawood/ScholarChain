#!/usr/bin/env python3
"""Acquire strictly bounded, source-native samples; never download a full corpus."""
from __future__ import annotations
import argparse, json, re, sys, time, urllib.request, uuid, zlib
import xml.etree.ElementTree as ET
from datetime import datetime, timezone
from pathlib import Path
from bounded_io import (AcquisitionError, MAX_RECORDS, MAX_REQUEST_BYTES, MAX_TOTAL_BYTES,
                        REQUEST_TIMEOUT, TOTAL_TIMEOUT, atomic_write, current_bundle,
                        publish_bundle, read_bounded, sha256_bytes)

URLS = {
    "dblp": "https://dblp.org/xml/dblp.xml.gz",
    "openalex": "https://api.openalex.org/works?per-page=4&select=id,doi,title,publication_year,authorships,topics,primary_location",
    "orcid": "https://pub.orcid.org/v3.0/{orcid}/person",
    "crossref": "https://api.crossref.org/works?rows=4&select=DOI,title,author,published,container-title",
}
XML_RECORDS = ("article", "inproceedings", "incollection", "book", "phdthesis", "mastersthesis", "www")
ORCID_RE = re.compile(r"^\d{4}-\d{4}-\d{4}-\d{3}[0-9X]$", re.I)
DEFAULT_ORCID = "0000-0003-0655-7347"


def valid_orcid(value: str) -> bool:
    """Validate the ORCID ISO/IEC 7064 MOD 11-2 check digit."""
    if not ORCID_RE.fullmatch(value or ""):
        return False
    digits = value.replace("-", "").upper()
    total = 0
    for digit in digits[:15]:
        total = (total + int(digit)) * 2
    remainder = total % 11
    check = (12 - remainder) % 11
    return ("X" if check == 10 else str(check)) == digits[-1]


def response_orcid(value):
    """Return an explicit ORCID identifier from either ORCID response shape."""
    identifier = value.get("orcid-identifier") if isinstance(value, dict) else None
    candidates = []
    if isinstance(identifier, dict):
        candidates.extend((identifier.get("path"), identifier.get("uri")))
    # The /person endpoint is a person-shaped response: its path and name are
    # top-level fields, unlike a whole-record response.
    candidates.append(value.get("path") if isinstance(value, dict) else None)
    for candidate in candidates:
        if candidate:
            return str(candidate).rstrip("/").split("/")[-2 if str(candidate).rstrip("/").endswith("/person") else -1].upper()
    return None


def response_orcid_path(value):
    """Return the source-provided person path, when present."""
    if not isinstance(value, dict):
        return None
    identifier = value.get("orcid-identifier")
    candidates = [value.get("path")]
    if isinstance(identifier, dict):
        candidates.append(identifier.get("path"))
    for candidate in candidates:
        if candidate and str(candidate).rstrip("/").lower().endswith("/person"):
            return str(candidate)
    return None


def now(): return datetime.now(timezone.utc).isoformat()
def headers(response):
    return {k.lower(): v for k, v in response.headers.items() if k.lower() in {"etag", "last-modified", "content-range", "content-type"}}

def json_document(name, data, content_type, source_id=None):
    if "json" not in content_type.lower(): raise AcquisitionError(f"{name} content type {content_type!r} is not JSON")
    try: value = json.loads(data.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc: raise AcquisitionError(f"{name} response is not JSON: {exc}") from exc
    if name == "openalex":
        records = value.get("results") if isinstance(value, dict) else None
        if not isinstance(records, list) or not records: raise AcquisitionError("OpenAlex missing results")
        if len(records) > MAX_RECORDS: raise AcquisitionError("OpenAlex record cap exceeded")
        if any(not isinstance(x, dict) or not x.get("id") for x in records): raise AcquisitionError("OpenAlex record missing source id")
        value["results"] = records
    elif name == "crossref":
        message = value.get("message") if isinstance(value, dict) else None
        records = message.get("items") if isinstance(message, dict) else None
        if not isinstance(records, list) or not records: raise AcquisitionError("Crossref missing items")
        if len(records) > MAX_RECORDS: raise AcquisitionError("Crossref record cap exceeded")
        if any(not isinstance(x, dict) or not x.get("DOI") for x in records): raise AcquisitionError("Crossref record missing DOI")
        def strip(v):
            if isinstance(v, dict): return {k: strip(x) for k, x in v.items() if k.lower() != "abstract"}
            if isinstance(v, list): return [strip(x) for x in v]
            return v
        value["message"] = strip(message)
        value["message"]["items"] = strip(records)
        records = value["message"]["items"]
    elif name == "orcid":
        explicit = response_orcid(value)
        if explicit and source_id and explicit != source_id.upper():
            raise AcquisitionError("ORCID response identifier disagrees with requested identifier")
        ident = explicit or source_id
        if not ident or not ORCID_RE.fullmatch(ident): raise AcquisitionError("ORCID response missing or malformed source identifier")
        # A live acquisition always supplies the validated requested ID.  The
        # compatibility projection helper may be used with a redacted fixture,
        # so checksum enforcement belongs to the acquisition boundary below.
        if source_id and not valid_orcid(source_id): raise AcquisitionError("requested ORCID identifier has an invalid checksum")
        def public(v):
            denied = {"email", "emails", "address", "addresses", "private", "contact", "linked-content"}
            if isinstance(v, dict): return {k: public(x) for k, x in v.items() if k.lower() not in denied}
            if isinstance(v, list): return [public(x) for x in v]
            return v
        clean = public(value)
        source_path = response_orcid_path(value)
        if source_path:
            normalized_path = source_path.rstrip("/")
            expected_path = f"/{ident.lower()}/person"
            if normalized_path.lower() != expected_path:
                raise AcquisitionError("ORCID response person path disagrees with requested identifier")
        else:
            # A whole-record fixture may carry only an identifier object; keep
            # compatibility with that shape while giving acquired /person
            # responses the stricter path check above.
            source_path = f"/{ident.lower()}/person"
        person = clean.get("person") if isinstance(clean.get("person"), dict) else {}
        public_name = clean.get("name") if isinstance(clean.get("name"), dict) else person.get("name")
        value = {
            "orcid-identifier": clean.get("orcid-identifier", {}),
            "person": {"name": public_name} if public_name is not None else {},
            "source-path": source_path,
            "activities-summary": {
                key: clean.get("activities-summary", {}).get(key)
                for key in ("works", "employments", "educations")
                if isinstance(clean.get("activities-summary"), dict)
                and clean.get("activities-summary", {}).get(key) is not None
            },
        }
        value["orcid-identifier"] = {"path": source_id or ident}
        records = 1
    else: raise AcquisitionError(f"unsupported dataset {name}")
    if (records if name == "orcid" else len(records)) > MAX_RECORDS: raise AcquisitionError("record cap exceeded")
    return (json.dumps(value, sort_keys=True, separators=(",", ":")) + "\n").encode(), (len(records) if name != "orcid" else 1)


def validate_payload(name: str, data: bytes, content_type: str):
    """Compatibility validator used by the dataset unit tests and local probes."""
    if name == "dblp":
        if not any(x in content_type.lower() for x in ("xml", "gzip")):
            raise AcquisitionError(f"DBLP content type {content_type!r} is not XML")
        if b"making sure you're not a bot" in data.lower() or b"making sure you&#39;re not a bot" in data.lower():
            raise AcquisitionError("DBLP returned an anti-bot challenge; do not bypass it")
        try:
            root = ET.fromstring(data)
        except ET.ParseError as exc:
            raise AcquisitionError(f"invalid DBLP XML: {exc}") from exc
        count = sum(1 for e in root.iter() if e.tag.lower() in XML_RECORDS)
        if not 1 <= count <= MAX_RECORDS: raise AcquisitionError("DBLP record count outside bound")
        return data, count
    return json_document(name, data, content_type)


def _discard_doctype(data: bytes) -> bytes:
    """Remove one external DOCTYPE declaration without resolving anything."""
    start = re.search(rb"<!DOCTYPE\s+", data, re.I)
    if not start: return data
    i, quote, subset = start.start(), None, False
    j = start.end()
    while j < len(data):
        c = data[j:j+1]
        if quote:
            if c == quote: quote = None
        elif c in (b"'", b'"'): quote = c
        elif c == b"[": subset = True
        elif c == b"]": subset = False
        elif c == b">" and not subset: return data[:i] + data[j+1:]
        j += 1
    raise AcquisitionError("incomplete DBLP DOCTYPE in bounded prefix")

def dblp_prefix(raw):
    if not raw.startswith(b"\x1f\x8b"): raise AcquisitionError("DBLP range is not gzip")
    dec = zlib.decompressobj(16 + zlib.MAX_WBITS)
    try: plain = dec.decompress(raw, MAX_TOTAL_BYTES + 1)
    except zlib.error as exc: raise AcquisitionError(f"invalid DBLP gzip prefix: {exc}") from exc
    if len(plain) > MAX_TOTAL_BYTES: raise AcquisitionError("DBLP decompressed cap exceeded")
    if b"<!ENTITY" in plain.upper(): raise AcquisitionError("DBLP entity declarations are forbidden")
    plain = _discard_doctype(plain)
    found = []
    for tag in XML_RECORDS:
        found += [(m.start(), m.end(), m.group(0)) for m in re.finditer(rb"<" + tag.encode() + rb"\b[^>]*>.*?</" + tag.encode() + rb">", plain, re.I | re.S)]
    found.sort()
    if not found: raise AcquisitionError("DBLP prefix ended before a complete publication record")
    found = found[:MAX_RECORDS]
    valid, omitted = [], []
    for pos, _, fragment in found:
        try: ET.fromstring(fragment); valid.append(fragment)
        except ET.ParseError: omitted.append(pos)
    if not valid: raise AcquisitionError("no complete simple DBLP records in bounded prefix")
    output = b'<dblp>\n' + b"\n".join(valid) + b"\n</dblp>\n"
    return output, len(valid)


def acquire(name, output, *, orcid_id=None, refresh=False):
    output.mkdir(parents=True, exist_ok=True)
    requested_orcid = (orcid_id or DEFAULT_ORCID).upper()
    if name == "orcid" and not valid_orcid(requested_orcid):
        print("FAILED orcid: invalid ORCID identifier", file=sys.stderr); return 2
    url = URLS[name].format(orcid=requested_orcid)
    dest = output / f"{name}.metadata"
    desc_path = output / f"{name}.metadata.provenance.json"
    published = current_bundle(output, name)
    if published:
        dest, desc_path = published
    if not refresh and dest.exists() and desc_path.exists():
        try:
            d = json.loads(desc_path.read_text()); b = dest.read_bytes()
            if d.get("schema_version") and d.get("output_sha256") == sha256_bytes(b) and d.get("parameters", {}).get("url") == url:
                print(f"UNCHANGED {name}: {dest} sha256={d['output_sha256']}"); return 0
        except (OSError, json.JSONDecodeError): pass
    started = time.monotonic(); request = urllib.request.Request(url, headers={"User-Agent":"ScholarChain-bounded-dataset/2.0"})
    if name == "dblp": request.add_header("Range", f"bytes=0-{MAX_REQUEST_BYTES-1}")
    if name == "orcid": request.add_header("Accept", "application/vnd.orcid+json")
    if name in {"openalex", "crossref"}: request.add_header("Accept", "application/json")
    raw_bytes = None
    raw_hash = None
    try:
        if name == "dblp": time.sleep(2.0)
        with urllib.request.urlopen(request, timeout=REQUEST_TIMEOUT) as response:
            if name == "dblp":
                cr = response.headers.get("Content-Range", "")
                match = re.fullmatch(r"bytes (\d+)-(\d+)/(\d+)", cr)
                if response.status != 206 or not match: raise AcquisitionError("DBLP requires a valid HTTP 206 Content-Range")
                start, end, total = (int(x) for x in match.groups())
                expected_end = min(MAX_REQUEST_BYTES, total) - 1
                if start != 0 or total <= 0 or end != expected_end or end < start:
                    raise AcquisitionError("DBLP Content-Range does not match the requested bounded span")
                expected_span = end - start + 1
                raw = read_bounded(response, started=started, max_bytes=expected_span, expected_status=206)
                if len(raw) != expected_span: raise AcquisitionError("DBLP response span does not match Content-Range")
                content_type = response.headers.get("Content-Type", "")
                if "gzip" not in content_type.lower() or not raw.startswith(b"\x1f\x8b"):
                    raise AcquisitionError("DBLP response must have gzip content type and magic")
                raw_bytes, raw_hash = len(raw), sha256_bytes(raw)
                payload, records = dblp_prefix(raw); omitted = []
            else:
                raw = read_bounded(response, started=started, max_bytes=MAX_REQUEST_BYTES)
                payload, records = json_document(name, raw, response.headers.get("Content-Type", ""), requested_orcid if name == "orcid" else None); raw_hash = sha256_bytes(raw); raw_bytes = len(raw)
            meta = headers(response)
            if name != "dblp": omitted = []
        if time.monotonic() - started > TOTAL_TIMEOUT: raise AcquisitionError("total acquisition time limit exceeded")
        if len(payload) > MAX_TOTAL_BYTES: raise AcquisitionError("output cap exceeded")
    except Exception as exc:
        print(f"FAILED {name}: {exc}", file=sys.stderr); return 2
    source_ids = []
    if name == "dblp": source_ids = [x.decode("utf-8") for x in re.findall(rb'\bkey="([^"]+)"', payload)][:records]
    elif name == "openalex": source_ids = [x.get("id") for x in json.loads(payload).get("results", [])]
    elif name == "crossref": source_ids = [x.get("DOI") for x in json.loads(payload).get("message", {}).get("items", [])]
    else: source_ids = [requested_orcid]
    descriptor = {"dataset":name,"runId":str(uuid.uuid4()),"retrieved_at":now(),"source_url":url,"source_headers":meta,"records":records,"source_record_ids":source_ids,"omitted_record_offsets":omitted,"raw_bytes":raw_bytes,"raw_sha256":raw_hash,"output_bytes":len(payload),"output_sha256":sha256_bytes(payload),"schema_version":f"{name}-bounded-v2","parameters":{"url":url,"compressed_max_bytes":MAX_REQUEST_BYTES,"decompressed_max_bytes":MAX_TOTAL_BYTES,"record_max":MAX_RECORDS,"refresh":refresh,"rate_delay_seconds":2.0},"transformation_lineage":"official response -> bounded status/range/content/size/schema validation -> source-native projection; DBLP HTTP range gzip prefix -> complete records wrapper","source_descriptor_reason":"DBLP output consists of complete publication records found in the bounded prefix; no upstream whole-snapshot digest was available." if name == "dblp" else "Bounded validated source-native response; no upstream snapshot digest is asserted.","deliberate_prefix":name == "dblp"}
    publish_bundle(output, name, payload, descriptor, writer=atomic_write)
    print(f"ACQUIRED {name}: {dest} sha256={descriptor['output_sha256']} records={records}"); return 0


def main():
    p=argparse.ArgumentParser(); p.add_argument("--dataset", choices=sorted(URLS), required=True); p.add_argument("--output", type=Path, required=True); p.add_argument("--orcid-id", default=DEFAULT_ORCID); p.add_argument("--refresh", action="store_true"); a=p.parse_args()
    return acquire(a.dataset, a.output, orcid_id=a.orcid_id, refresh=a.refresh)
if __name__ == "__main__": raise SystemExit(main())
