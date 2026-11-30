#!/usr/bin/env python3
"""Validate manifest structure and source-native acquired-sample evidence."""
from __future__ import annotations
import argparse, hashlib, json, math, re
import xml.etree.ElementTree as ET
from datetime import datetime
from pathlib import Path

REQUIRED={"purpose","owning_agent","source_url","documentation_url","license_or_terms","snapshot_date","format","compression","raw_format","raw_compression","retrieval_url","source_descriptor_reason","expected_size_bytes","observed_size_bytes","expected_max_local_bytes","raw_prefix_template","local_sha256","upstream_checksum","schema_version","selected_subset_rule","incremental_update_strategy","linkage_fields","privacy_considerations","limitations","validation_commands","acquisition_status"}
HEX=re.compile(r"^[0-9a-f]{64}$")
UUID_RE=re.compile(r"^[0-9a-f]{8}-[0-9a-f]{4}-[1-5][0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$", re.I)

def load(path):
    try: v=json.loads(path.read_text(encoding="utf-8"))
    except (OSError,json.JSONDecodeError) as e: raise ValueError(f"manifest must be JSON-syntax YAML 1.2: {e}")
    if not isinstance(v,dict) or v.get("manifest_schema_version")!="dataset-manifest-v1": raise ValueError("unsupported or missing manifest_schema_version")
    return v

def _positive(value, label, errors):
    if not isinstance(value,int) or isinstance(value,bool) or value<=0: errors.append(f"{label} must be a positive integer")

def _safe(root: Path, value, label, errors):
    try:
        candidate=(root / Path(value)).resolve(); candidate.relative_to(root.resolve())
    except (OSError, TypeError, ValueError):
        errors.append(f"{label} escapes evidence root"); return None
    return candidate

def _native(name, payload):
    if name == "dblp":
        root=ET.fromstring(payload); tags={"article","inproceedings","incollection","book","phdthesis","mastersthesis","www"}
        entries=[e for e in root.iter() if isinstance(e.tag,str) and e.tag.rsplit("}",1)[-1] in tags]
        return len(entries), [e.attrib.get("key") for e in entries]
    value=json.loads(payload.decode("utf-8"))
    if name == "openalex":
        entries=value.get("results") if isinstance(value,dict) else None; return len(entries), [x.get("id") for x in entries] if isinstance(entries,list) else []
    if name == "crossref":
        entries=value.get("message",{}).get("items") if isinstance(value,dict) else None; return len(entries), [x.get("DOI") for x in entries] if isinstance(entries,list) else []
    identifier=value.get("orcid-identifier",{}) if isinstance(value,dict) else {}; path=identifier.get("path") or identifier.get("uri")
    return 1 if path else 0, [str(path).rstrip("/").split("/")[-1]] if path else []

def _valid_time(value):
    if not isinstance(value,str): return False
    try: datetime.fromisoformat(value.replace("Z","+00:00")); return True
    except ValueError: return False

def validate(m, *, root=None, release=False):
    errors=[]; lim=m.get("global_limits",{})
    for n,maxv in (("max_records_per_dataset",4),("max_request_bytes",262144),("max_total_bytes_per_dataset",1048576),("request_timeout_seconds",20),("total_timeout_seconds",90)):
        value=lim.get(n)
        numeric=isinstance(value,(int,float)) and not isinstance(value,bool)
        finite=not isinstance(value,float) or math.isfinite(value)
        if not numeric or not finite or value<=0 or value>maxv: errors.append(f"global limit {n} exceeds bound {maxv}")
    if lim.get("full_archive_download") is not False: errors.append("full_archive_download must be false")
    ds=m.get("datasets")
    if not isinstance(ds,dict) or set(ds)!={"dblp","openalex","orcid","crossref"}: return errors+["portfolio must contain exactly dblp, openalex, orcid, crossref"]
    for name,item in ds.items():
        if not isinstance(item,dict): errors.append(f"{name}: entry must be an object"); continue
        missing=sorted(REQUIRED-set(item))
        if missing: errors.append(f"{name}: missing fields {missing}"); continue
        if item.get("expected_max_local_bytes")!=1048576: errors.append(f"{name}: expected_max_local_bytes must be 1048576")
        if "${SCHOLARCHAIN_RAW_PREFIX}" not in str(item.get("raw_prefix_template")): errors.append(f"{name}: raw prefix must be configurable and bucket-free")
        if item.get("local_sha256") is not None and (not isinstance(item["local_sha256"],str) or not HEX.fullmatch(item["local_sha256"])): errors.append(f"{name}: local_sha256 must be null or lowercase SHA-256")
        if item.get("observed_size_bytes") is not None: _positive(item["observed_size_bytes"],f"{name}: observed_size_bytes",errors)
        if not isinstance(item.get("limitations"),list) or not item["limitations"]: errors.append(f"{name}: limitations must be non-empty")
        if not isinstance(item.get("linkage_fields"),list) or not item["linkage_fields"]: errors.append(f"{name}: linkage_fields must be non-empty")
        if not release: continue
        if item.get("acquisition_status")!="acquired": errors.append(f"{name}: mandatory sample is not acquired"); continue
        sample=item.get("local_sample_path"); desc=item.get("provenance_path")
        if not sample or not desc: errors.append(f"{name}: sample and provenance paths are required"); continue
        evidence_root=(root or Path.cwd()).resolve(); sp=_safe(evidence_root,sample,f"{name}: sample",errors); dp=_safe(evidence_root,desc,f"{name}: provenance",errors)
        if not sp or not dp or not sp.is_file() or not dp.is_file(): errors.append(f"{name}: sample or provenance file is missing"); continue
        try: d=json.loads(dp.read_text(encoding="utf-8")); b=sp.read_bytes(); parsed_count,parsed_ids=_native(name,b)
        except (OSError,json.JSONDecodeError,UnicodeDecodeError,ValueError,ET.ParseError,AttributeError,TypeError) as e: errors.append(f"{name}: source-native evidence parse failed: {e}"); continue
        checks=[(d.get("dataset")==name,"descriptor dataset mismatch"),(d.get("schema_version")==item.get("schema_version"),"descriptor schema mismatch"),(d.get("source_url")==item.get("retrieval_url"),"descriptor retrieval URL mismatch"),(d.get("parameters",{}).get("url")==d.get("source_url"),"descriptor parameter URL mismatch"),(bool(d.get("source_descriptor_reason")),"missing source descriptor reason"),(d.get("output_sha256")==hashlib.sha256(b).hexdigest(),"output SHA mismatch"),(d.get("output_bytes")==len(b),"output byte count mismatch"),(d.get("records")==parsed_count,"record count differs from parsed sample"),(d.get("source_record_ids")==parsed_ids,"source record IDs differ from parsed sample"),(d.get("runId") and UUID_RE.fullmatch(str(d.get("runId"))),"invalid runId provenance"),(d.get("retrieved_at") and _valid_time(d.get("retrieved_at")),"invalid retrieval timestamp provenance"),(bool(d.get("transformation_lineage")),"missing transformation lineage"),(isinstance(d.get("raw_bytes"),int) and d.get("raw_bytes")>0,"invalid raw byte provenance"),(isinstance(d.get("raw_sha256"),str) and bool(HEX.fullmatch(d.get("raw_sha256"))),"invalid raw hash provenance"),(item.get("local_sha256")==d.get("output_sha256"),"manifest SHA differs from descriptor"),(item.get("observed_size_bytes")==len(b),"manifest observed bytes differ from sample")]
        errors.extend(f"{name}: {message}" for ok,message in checks if not ok)
        if not isinstance(d.get("records"),int) or not 1<=d.get("records",0)<=4: errors.append(f"{name}: invalid declared record count")
        if item.get("observed_source_record_ids") is not None and item.get("observed_source_record_ids")!=parsed_ids: errors.append(f"{name}: manifest source IDs differ from parsed sample")
    return errors

def main():
    p=argparse.ArgumentParser(); p.add_argument("--manifest",default="datasets/dataset-manifest.yaml"); p.add_argument("--release",action="store_true"); a=p.parse_args(); path=Path(a.manifest)
    try: m=load(path); errors=validate(m,root=path.parent.parent if path.parent.name=="datasets" else Path.cwd(),release=a.release)
    except ValueError as e: print(f"INVALID: {e}"); return 1
    if errors: print("INVALID"); print("\n".join("- "+x for x in errors)); return 1
    mode="release" if a.release else "structural"; print(f"VALID: {len(m['datasets'])} datasets; {mode} evidence checks passed"); return 0
if __name__=="__main__": raise SystemExit(main())
