#!/usr/bin/env python3
"""Synchronize observed acquisition facts into the JSON-compatible YAML manifest."""
from __future__ import annotations
import argparse, json, os, tempfile
from datetime import datetime, timezone
from pathlib import Path

def record_ids(name, value):
    if name == "dblp": return [x.attrib.get("key") for x in value.iter() if x.tag in {"article","inproceedings","incollection","book","phdthesis","mastersthesis","www"} and x.attrib.get("key")]
    if name == "openalex": return [x.get("id") for x in value.get("results", [])]
    if name == "crossref": return [x.get("DOI") for x in value.get("message", {}).get("items", [])]
    return [value.get("orcid-identifier", {}).get("path") or value.get("source_orcid")]

def inspect(name, payload):
    if name == "dblp":
        import xml.etree.ElementTree as ET
        root = ET.fromstring(payload); ids = record_ids(name, root)
        return len(ids), ids, "XML", "identity", "XML", "gzip"
    value = json.loads(payload)
    return len(record_ids(name, value)), record_ids(name, value), "JSON API metadata", "identity", "JSON", "identity"

def observed_size_explanation(name, size):
    """Describe the observed projection using the bytes just measured."""
    if name == "dblp":
        return f"Validated local uncompressed XML projection size: {size} bytes; the bounded compressed source range is recorded separately in raw_source_bytes."
    return f"Validated local source-native sample projection size: {size} bytes; raw response size is recorded separately in raw_source_bytes."


def atomic_replace_manifest(path: Path, data: bytes) -> None:
    """Replace a validated manifest without exposing a partial file."""
    fd, temporary = tempfile.mkstemp(prefix=f".{path.name}.", dir=path.parent)
    try:
        with os.fdopen(fd, "wb") as handle:
            handle.write(data); handle.flush(); os.fsync(handle.fileno())
        os.replace(temporary, path)
    except Exception:
        try: os.unlink(temporary)
        except FileNotFoundError: pass
        raise

def main():
    p=argparse.ArgumentParser(); p.add_argument("--manifest",default="datasets/dataset-manifest.yaml"); p.add_argument("--samples",default="datasets/samples/acquired"); a=p.parse_args()
    mp=Path(a.manifest); root=mp.parent.parent; m=json.loads(mp.read_text(encoding="utf-8")); samples=Path(a.samples)
    for name,item in m["datasets"].items():
        from bounded_io import current_bundle
        published = current_bundle(samples, name)
        sample, desc = published if published else (samples/f"{name}.metadata", samples/f"{name}.metadata.provenance.json")
        if not sample.is_file() or not desc.is_file():
            item.update({"acquisition_status":"failed_bounded_acquisition","local_sample_path":None,"provenance_path":None}); continue
        d=json.loads(desc.read_text(encoding="utf-8")); payload=sample.read_bytes()
        count, ids, fmt, compression, raw_format, raw_compression=inspect(name,payload)
        if count != d.get("records") or ids != d.get("source_record_ids"):
            raise SystemExit(f"{name}: descriptor does not match source-native payload")
        # Keep an upstream snapshot date distinct from this retrieval event.  A
        # sync must never erase a date supplied by the source or a prior manifest.
        item.update({"acquisition_status":"acquired","schema_version":d.get("schema_version"),"snapshot_date":item.get("snapshot_date"),"snapshot_explanation":item.get("snapshot_explanation") or "No upstream snapshot date was supplied; retrieval time is recorded separately.","retrieved_at":d.get("retrieved_at"),"retrieval_url":d.get("source_url"),"format":fmt,"compression":compression,"raw_format":raw_format,"raw_compression":raw_compression,"observed_size_bytes":len(payload),"observed_size_explanation":observed_size_explanation(name, len(payload)),"observed_actual_bytes":len(payload),"local_sha256":d.get("output_sha256"),"raw_source_bytes":d.get("raw_bytes"),"raw_source_sha256":d.get("raw_sha256"),"source_descriptor_reason":d.get("source_descriptor_reason"),"local_sample_path":str(sample.relative_to(root)).replace("\\","/"),"provenance_path":str(desc.relative_to(root)).replace("\\","/"),"observed_source_record_ids":ids,"selected_subset_rule":f"Exactly {count} complete records from bounded official response at {d.get('source_url')}; no post-acquisition truncation."})
        # A range response is the only bounded acquisition here that exposes a
        # trustworthy full-source size.  Do not infer full sizes for APIs.
        content_range=d.get("source_headers",{}).get("content-range","")
        if name == "dblp":
            import re
            match=re.fullmatch(r"bytes 0-\d+/(\d+)", content_range)
            if match: item["expected_size_bytes"]=int(match.group(1)); item["expected_size_explanation"]="Full compressed source size reported by the acquired HTTP Content-Range header; only a bounded range was retrieved."
        item["limitations"]=[x for x in item.get("limitations",[]) if "No acquisition" not in x and "no sample" not in x.lower()]
    m["generated_at"]=datetime.now(timezone.utc).isoformat(); m["generated_at_explanation"]="Manifest synchronized from stored source-native payloads and provenance descriptors."; m["portfolio_status"]="acquired_bounded_samples" if all(x.get("acquisition_status")=="acquired" for x in m["datasets"].values()) else "bounded_acquisition_with_failures"
    # Validate the prospective manifest before replacing the current bytes.
    import validate_manifest
    errors = validate_manifest.validate(m, root=root, release=True)
    if errors:
        raise SystemExit("prospective manifest is invalid:\n" + "\n".join(errors))
    data = (json.dumps(m,indent=2,sort_keys=False)+"\n").encode("utf-8")
    atomic_replace_manifest(mp, data)
    print(f"SYNCHRONIZED {mp}")
if __name__=="__main__": main()
