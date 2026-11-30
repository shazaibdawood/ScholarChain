"""Normalize one complete, hash-bound native Phase6 Spark export to the storage fixture contract.

Offline only: consumes a materialized ``spark/`` root, its COMPLETE_LOCAL_ARCHIVE
receipt, and an explicit binding file. It never creates cloud clients or uploads data.
"""
from __future__ import annotations
import argparse, hashlib, json, os, re, sys, time
from pathlib import Path

MAX_CONTROL = 1_048_576
MAX_RECEIPT_BYTES = 16 * 1024 * 1024
MAX_ARCHIVE_FILES = 50_000
MAX_ARCHIVE_BYTES = 2_147_483_648
MAX_ROWS_HARD = 10_000_000
MAX_SECONDS_HARD = 1_800
LOADER_TOTAL_READ_CAP = 64 * 1024 * 1024
RELATIONS = {
    "authorship-observations", "authorships", "communities", "community-edges", "components",
    "coreness", "edge-evidence", "edges", "nodes", "participation", "researchers", "works",
    "maximum-team-evidence", "metrics", "paths", "source-validation", "temporal-community-overlap",
    "temporal-component-overlap", "temporal-metric-deltas", "pair-candidates", "resolution-decisions",
    "semantic-summaries", "source-integrity-violations", "work-observations", "work-year-conflicts",
    "load-manifests", "institutions", "topics", "venues",
}
MAPPING_PAIRS = {
    *(('neptune', n) for n in ('authorships','communities','community-edges','components','coreness','edge-evidence','edges','nodes','participation','researchers','works')),
    *(('dynamodb', n) for n in ('maximum-team-evidence','metrics','paths','source-validation','temporal-community-overlap','temporal-component-overlap','temporal-metric-deltas')),
    *(('s3', n) for n in ('authorship-observations','communities','components','edge-evidence','edges','metrics','nodes','pair-candidates','paths','resolution-decisions','semantic-summaries','source-integrity-violations','work-observations','work-year-conflicts')),
    ('s3vectors','semantic-summaries'),
}
RUN_RE = re.compile(r"^run-[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$")
HEX = re.compile(r"^[0-9a-f]{64}$")

class ExportError(ValueError): pass

def _json_bytes(value):
    return json.dumps(value, sort_keys=True, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
def _sha(data): return hashlib.sha256(data).hexdigest()
def _file_digest(path,deadline):
    h=hashlib.sha256(); size=0
    with Path(path).open("rb") as stream:
        while True:
            if time.monotonic()>deadline: raise ExportError("time_bound_exceeded")
            chunk=stream.read(64*1024)
            if not chunk: break
            size+=len(chunk); h.update(chunk)
    return size,h.hexdigest()
def _read_bytes_bounded(path,limit,deadline=None):
    p=Path(path)
    if p.is_symlink() or (getattr(p.lstat(),"st_file_attributes",0)&0x400) or not p.is_file() or p.stat().st_size>limit: raise ExportError("input_file_missing_unsafe_or_oversize")
    chunks=[]; total=0
    with p.open("rb") as stream:
        while True:
            if deadline is not None and time.monotonic()>deadline: raise ExportError("bind_time_bound_exceeded")
            chunk=stream.read(min(64*1024,limit+1-total))
            if not chunk: break
            chunks.append(chunk); total+=len(chunk)
            if total>limit: raise ExportError("input_file_missing_unsafe_or_oversize")
    raw=b"".join(chunks)
    if len(raw)!=p.stat().st_size: raise ExportError("input_changed_during_bounded_read")
    return raw

def _read_json(path, limit=MAX_CONTROL, deadline=None):
    p=Path(path)
    raw=_read_bytes_bounded(p,limit,deadline)
    try: value=json.loads(raw.decode("utf-8"))
    except (UnicodeError,json.JSONDecodeError): raise ExportError("input_json_invalid") from None
    if type(value) is not dict: raise ExportError("input_json_not_object")
    return value,raw

def _safe_child(root, rel):
    if type(rel) is not str or not rel or "\\" in rel: raise ExportError("path_invalid")
    q=Path(rel)
    if q.is_absolute() or any(x in ("", ".", "..") for x in q.parts): raise ExportError("path_invalid")
    root=Path(root).resolve(strict=True); candidate=root.joinpath(*q.parts)
    cur=root
    for part in q.parts:
        cur=cur/part
        if cur.is_symlink() or (getattr(cur.stat(follow_symlinks=False),"st_file_attributes",0)&0x400):
            raise ExportError("reparse_path_refused")
    resolved=candidate.resolve(strict=True)
    if not resolved.is_relative_to(root): raise ExportError("path_escape")
    return resolved

def _walk_files(root, max_files, max_bytes, deadline):
    root=Path(root).resolve(strict=True); found=[]; total=0; entries=0
    for current,dirs,names in os.walk(root, topdown=True, followlinks=False):
        if time.monotonic()>deadline: raise ExportError("time_bound_exceeded")
        base=Path(current); dirs.sort(); names.sort()
        for name in list(dirs):
            p=base/name
            if p.is_symlink() or (getattr(p.lstat(),"st_file_attributes",0)&0x400): raise ExportError("reparse_directory_refused")
            entries+=1
        for name in names:
            p=base/name
            if p.is_symlink() or (getattr(p.lstat(),"st_file_attributes",0)&0x400) or not p.is_file(): raise ExportError("nonregular_file_refused")
            entries+=1; size=p.stat().st_size; total+=size
            if entries>max_files or total>max_bytes: raise ExportError("source_inventory_bound_exceeded")
            found.append(p)
    return found,total,entries

def _source_artifact_records(files, spark_root, deadline):
    records=[]
    root=Path(spark_root)
    for file in files:
        size,digest=_file_digest(file,deadline)
        records.append({"path":Path(file).relative_to(root).as_posix(),"bytes":size,"sha256":digest})
    return records

def _verify_native_receipt(receipt, receipt_raw, expected_run_id, spark_root, files, deadline):
    if receipt.get("schema")!="scholarchain.phase6.batch-receipt.v2" or receipt.get("status")!="COMPLETE_LOCAL_ARCHIVE" or receipt.get("trust")!="IMPORTED_UNVERIFIED":
        raise ExportError("native_receipt_not_complete_local_archive")
    ident=receipt.get("identity")
    if type(ident) is not dict or ident.get("runId")!=expected_run_id or not ident.get("executionId"):
        raise ExportError("native_receipt_identity_mismatch")
    jobs=receipt.get("logicalJobs")
    if type(jobs) is not list or len(jobs)!=11 or {j.get("id") for j in jobs if type(j) is dict}!=set(range(1,12)) or any(j.get("state") not in ("SUCCEEDED","COMPLETED") for j in jobs):
        raise ExportError("native_eleven_logical_contracts_incomplete")
    inventory=receipt.get("outputInventory")
    if type(inventory) is not list or len(inventory)>MAX_ARCHIVE_FILES: raise ExportError("native_output_inventory_invalid")
    indexed={}
    for row in inventory:
        if type(row) is not dict or set(row)!={"path","bytes","sha256"} or type(row["bytes"]) is not int or row["bytes"]<0 or not HEX.fullmatch(str(row["sha256"])) or type(row["path"]) is not str:
            raise ExportError("native_output_inventory_row_invalid")
        path=row["path"]
        if not path.startswith("output/spark/"): continue
        if path in indexed: raise ExportError("native_output_inventory_duplicate_path")
        indexed[path.removeprefix("output/")]=row
    for file in files:
        rel=file.relative_to(spark_root).as_posix(); row=indexed.get("spark/"+rel)
        if row is None: raise ExportError("native_receipt_missing_phase6_source_file")
        size,digest=_file_digest(file,deadline)
        if size!=row["bytes"] or digest!=row["sha256"]: raise ExportError("native_receipt_source_hash_mismatch")
    return {"receiptSha256":_sha(receipt_raw),"executionId":ident["executionId"],"runId":ident["runId"],"nativeOutputInventorySha256":_sha(_json_bytes(inventory))}

def _arrow_type(t, pa):
    if pa.types.is_dictionary(t): return _arrow_type(t.value_type,pa)
    if pa.types.is_string(t) or pa.types.is_large_string(t): return "string"
    if pa.types.is_boolean(t): return "boolean"
    if pa.types.is_integer(t): return "integer" if t.bit_width<=32 else "long"
    if pa.types.is_floating(t): return "float" if t.bit_width<=32 else "double"
    if pa.types.is_struct(t): return {"type":"struct","fields":[_field(f,pa) for f in t]}
    if pa.types.is_list(t) or pa.types.is_large_list(t) or pa.types.is_fixed_size_list(t):
        return {"type":"array","elementType":_arrow_type(t.value_type,pa),"containsNull":t.value_field.nullable}
    if pa.types.is_map(t):
        return {"type":"map","keyType":_arrow_type(t.key_type,pa),"valueType":_arrow_type(t.item_type,pa),"valueContainsNull":t.item_field.nullable}
    raise ExportError("unsupported_parquet_arrow_type:"+str(t))
def _field(f,pa): return {"name":f.name,"type":_arrow_type(f.type,pa),"nullable":bool(f.nullable),"metadata":{}}
def _json_value(v):
    if v is None or type(v) in (str,bool,int,float): return v
    if isinstance(v,dict): return {str(k):_json_value(x) for k,x in v.items()}
    if isinstance(v,(list,tuple)): return [_json_value(x) for x in v]
    if hasattr(v,"isoformat"): return v.isoformat()
    raise ExportError("unsupported_parquet_value_type")

def _validate_combined_read(fixture_bytes, source_proof_bytes):
    total=fixture_bytes+source_proof_bytes
    if fixture_bytes<0 or source_proof_bytes<0 or total>LOADER_TOTAL_READ_CAP: raise ExportError("fixture_plus_exact_source_proof_exceeds_existing_loader_64MiB_limit")
    return total

def _verify_binding(binding_sha, binding_doc, native):
    ident=native.get("identity") if type(native.get("identity")) is dict else {}
    if binding_sha!=ident.get("sourceSha256"): raise ExportError("binding_file_not_native_receipt_source_manifest")
    native_source=native.get("source") if type(native.get("source")) is dict else {}
    if binding_doc.get("sourceCommit")!=native_source.get("sourceCommit"): raise ExportError("binding_source_commit_mismatch")

def _verify_relation_schema(name, declared, table, pa):
    if type(declared) is not dict or int(declared.get("count",-1))!=table.num_rows: raise ExportError("run_manifest_relation_count_mismatch")
    schema=declared.get("schema")
    if type(schema) is not dict or schema.get("type")!="struct" or type(schema.get("fields")) is not list: raise ExportError("run_manifest_schema_invalid")
    fields=[f.get("name") for f in schema["fields"] if type(f) is dict]
    if len(fields)!=len(schema["fields"]) or set(fields)!=set(table.column_names) or len(fields)!=len(set(fields)): raise ExportError("parquet_schema_field_mismatch")
    arrow_by_name={f.name:f for f in table.schema}
    for field in schema["fields"]:
        if _arrow_type(arrow_by_name[field["name"]].type,pa)!=field["type"]: raise ExportError("parquet_schema_type_mismatch")
    return schema,fields

def _mapping_rows(root, parquet):
    paths=sorted(Path(root,"load-manifests").rglob("*.parquet"))
    if not paths: raise ExportError("load_manifest_parquet_missing")
    table=parquet.read_table(paths); rows=[_json_value(x) for x in table.to_pylist()]
    if len(rows)!=33: raise ExportError("load_manifest_row_count_must_be_33")
    if any(type(r) is not dict or not {"destination","relation","row_count","source_location"}.issubset(r) for r in rows): raise ExportError("load_manifest_schema_invalid")
    result=[{"destination":r["destination"],"relation":r["relation"],"rowCount":int(r["row_count"]),"source":r["source_location"]} for r in rows]
    pairs={(r["destination"],r["relation"]) for r in result}
    if len(pairs)!=33 or pairs!=MAPPING_PAIRS or any(type(r["rowCount"]) is not int or r["rowCount"]<0 or type(r["source"]) is not str for r in result): raise ExportError("load_manifest_mapping_contract_mismatch")
    return sorted(result,key=lambda r:(r["destination"],r["relation"]))

def validate_bounds(expected_run_id, max_files, max_source_bytes, max_rows, max_seconds):
    if not RUN_RE.fullmatch(expected_run_id): raise ExportError("expected_run_id_must_be_lowercase_uuid4_run_prefix")
    if not (0<max_files<=MAX_ARCHIVE_FILES and 0<max_source_bytes<=MAX_ARCHIVE_BYTES and 0<max_rows<=MAX_ROWS_HARD and 0<max_seconds<=MAX_SECONDS_HARD): raise ExportError("bounds_invalid")

def export_fixture(spark_root, native_receipt_path, binding_file, expected_run_id, out_dir, *, max_files, max_source_bytes, max_rows, max_seconds):
    validate_bounds(expected_run_id,max_files,max_source_bytes,max_rows,max_seconds)
    started=time.monotonic(); deadline=started+max_seconds
    source_root=Path(spark_root)
    if source_root.is_symlink() or (getattr(source_root.lstat(),"st_file_attributes",0)&0x400): raise ExportError("spark_root_reparse_refused")
    spark_root=source_root.resolve(strict=True)
    run_path=_safe_child(spark_root,"manifests/run.json"); run_doc,run_raw=_read_json(run_path)
    if run_doc.get("runId")!=expected_run_id: raise ExportError("run_manifest_uuid_mismatch")
    native,native_raw=_read_json(native_receipt_path,MAX_RECEIPT_BYTES)
    all_files,total,entries=_walk_files(spark_root,max_files,max_source_bytes,deadline)
    if len(all_files)>max_files or total>max_source_bytes: raise ExportError("source_bound_exceeded")
    receipt_binding=_verify_native_receipt(native,native_raw,expected_run_id,spark_root,all_files,deadline)
    binding_input=Path(binding_file)
    if binding_input.is_symlink() or (getattr(binding_input.lstat(),"st_file_attributes",0)&0x400): raise ExportError("binding_file_reparse_refused")
    binding_path=binding_input.resolve(strict=True)
    if not binding_path.is_file() or binding_path.stat().st_size>MAX_CONTROL: raise ExportError("binding_file_invalid")
    binding_raw=binding_path.read_bytes(); binding_sha=_sha(binding_raw)
    binding_doc,_=_read_json(binding_path)
    _verify_binding(binding_sha,binding_doc,native)
    import pyarrow as pa
    import pyarrow.parquet as parquet
    relation_names={p.name for p in spark_root.iterdir() if p.is_dir() and p.name!="manifests"}
    manifest_names={x.get("relation") for x in run_doc.get("relations",[]) if type(x) is dict}
    if manifest_names!=RELATIONS: raise ExportError("run_manifest_relation_set_must_be_exact_29")
    if relation_names!=RELATIONS: raise ExportError("phase6_relation_set_must_be_exact_29")
    top_files=[p.name for p in spark_root.iterdir() if p.is_file()]
    top_dirs={p.name for p in spark_root.iterdir() if p.is_dir()}
    if top_files or top_dirs!={*RELATIONS,"manifests"}: raise ExportError("spark_root_has_unexpected_entries")
    rels=[]; relation_inventory=[]; artifact_files=[]; row_total=0
    for name in sorted(RELATIONS):
        rdir=_safe_child(spark_root,name); part_files=sorted(rdir.rglob("*.parquet"))
        if not part_files: raise ExportError("relation_parquet_missing")
        table=parquet.read_table(part_files); rows=[_json_value(r) for r in table.to_pylist()]
        row_total+=len(rows)
        if row_total>max_rows: raise ExportError("phase6_row_bound_exceeded")
        declared=next((r for r in run_doc.get("relations",[]) if type(r) is dict and r.get("relation")==name),None)
        schema,fields=_verify_relation_schema(name,declared,table,pa)
        schema_sha=_sha(_json_bytes(schema))
        relation_files=sorted(p for p in all_files if p.is_relative_to(rdir))
        if not relation_files: raise ExportError("relation_source_artifacts_missing")
        receipts=_source_artifact_records(relation_files,spark_root,deadline)
        artifact_files.extend(receipts)
        rels.append({"name":name,"fields":fields,"rows":rows,"schema":schema,"schemaSha256CanonicalJson":schema_sha,"sourceArtifacts":receipts})
        part_rel=[f.relative_to(spark_root).as_posix() for f in part_files]
        partition_cols=sorted({segment.split("=",1)[0] for rel in part_rel for segment in Path(rel).parts[1:-1] if "=" in segment})
        relation_inventory.append({"relation":name,"count":str(len(rows)),"observedParquetFragments":len(part_files),"location":declared.get("location"),"schema":schema,"provenance":declared.get("provenance"),"hostLocation":str(rdir),"schemaSha256CanonicalJson":schema_sha,"actualParquetFiles":part_rel,"hivePartitionColumns":partition_cols})
        if time.monotonic()>deadline: raise ExportError("time_bound_exceeded")
    manifest_rec={"path":"manifests/run.json","bytes":len(run_raw),"sha256":_sha(run_raw)}
    proof_files=sorted(artifact_files+[manifest_rec],key=lambda x:x["path"])
    if len(proof_files)>512: raise ExportError("required_source_proof_exceeds_512_objects")
    mappings=_mapping_rows(spark_root,parquet)
    hashes={k:run_doc.get("hashes",{}).get(k) for k in ("sourceHash","resolutionHash","policyHash","codeHash","buildHash")}
    if any(type(v) is not str or not HEX.fullmatch(v) for v in hashes.values()): raise ExportError("run_manifest_hash_bindings_missing")
    run={"runId":expected_run_id,"sourceSnapshot":run_doc.get("sourceSnapshot"),"policyVersion":run_doc.get("policyVersion"),"windowLabel":None,"windowStart":None,"windowEnd":None,"sourceHash":hashes["sourceHash"],"identityResolutionHash":hashes["resolutionHash"],"policyHash":hashes["policyHash"],"codeHash":hashes["codeHash"],"buildHash":hashes["buildHash"]}
    if not all(type(run[k]) is str and run[k] for k in ("sourceSnapshot","policyVersion")): raise ExportError("run_provenance_missing")
    inventory_run=dict(run_doc)
    inventory_run.update({"run":expected_run_id,"hostOutputRoot":str(spark_root),"producerManifestSha256":manifest_rec["sha256"],"relations":relation_inventory})
    relation_inv={"pathMapping":"The native archive sparkRoot maps to this exact local hostOutputRoot; this inventory is a local handoff, not a cloud URI or loaded artifact.","runs":[inventory_run]}
    artifact_rows=[]
    for f in all_files:
        rel=f.relative_to(spark_root).as_posix(); size,digest=_file_digest(f,deadline)
        artifact_rows.append({"path":rel,"bytes":size,"sha256":digest,"absolutePath":str(f),"actualSha256":digest,"matches":True})
    artifact_inv={"bindingFileSha256":binding_sha,"runs":[{"run":expected_run_id,"runId":expected_run_id,"root":str(spark_root),"exists":True,"files":artifact_rows,"matched":True,"negativeAbsence":[]}]}
    storage_run={"run":expected_run_id,"run_id":expected_run_id,"source_snapshot":run["sourceSnapshot"],"policy_version":run["policyVersion"],"relations":[{"relation":r["name"],"rows":len(r["rows"]),"schemaSha256CanonicalJson":r["schemaSha256CanonicalJson"]} for r in rels],"empty_relations":[r["name"] for r in rels if not r["rows"]],"output_hash_mismatch_count":0,"output_hash_file_entries":len(all_files),"load_manifest":{"row_count":len(mappings),"mapping_pairs_sha256":_sha(_json_bytes(mappings))},"sourceProof":{"nativeArchiveReceiptSha256":receipt_binding["receiptSha256"],"bindingFileSha256":binding_sha,"relationInventorySha256":_sha(_json_bytes(relation_inv)),"artifactInventorySha256":_sha(_json_bytes(artifact_inv))}}
    storage_audit={"overall":{"audit_method":"Exact native receipt output hashes plus full local Parquet reads; no cloud calls.","output_hash_file_entries":len(all_files),"output_hash_mismatches":[],"run_count":1},"runs":[storage_run],"tool":"PyArrow","version":pa.__version__}
    relation_raw=_json_bytes(relation_inv); artifact_raw=_json_bytes(artifact_inv); audit_raw=_json_bytes(storage_audit)
    fixture={"sourceProof":{"evidenceRun":expected_run_id,"runId":expected_run_id,"bindingFileSha256":binding_sha,"relationInventorySha256":_sha(relation_raw),"artifactInventorySha256":_sha(artifact_raw),"storageAuditSha256":_sha(audit_raw),"files":proof_files},"run":run,"maxFiles":len(proof_files),"maxRows":row_total,"relations":rels,"mappings":mappings}
    fixture_raw=json.dumps(fixture,ensure_ascii=False,separators=(",",":")).encode("utf-8")
    required_source_bytes=sum(x["bytes"] for x in proof_files)
    combined_read_bytes=_validate_combined_read(len(fixture_raw),required_source_bytes)
    within=True
    out=Path(out_dir).absolute()
    if out.exists() or out.is_symlink(): raise ExportError("output_directory_must_be_new")
    if out.resolve(strict=False).is_relative_to(spark_root): raise ExportError("output_directory_must_be_outside_source_root")
    fixture_local=str((out/"fixture.json").resolve(strict=False))
    publication={"schema":"scholarchain.phase6.local-publication-files.v1","runId":expected_run_id,"publicationAuthority":"NOT_AUTHORIZED_LOCAL_EXPORT_ONLY","objects":[{"localPath":fixture_local,"path":"fixture.json","bytes":len(fixture_raw),"sha256":_sha(fixture_raw)}]+[{"localPath":str(_safe_child(spark_root,r["path"])),"path":r["path"],"bytes":r["bytes"],"sha256":r["sha256"]} for r in proof_files],"requiredSourceProofTotalBytes":required_source_bytes,"fixtureBytes":len(fixture_raw),"combinedReadBytes":combined_read_bytes,"loader64MiBCombinedReadWithinBound":within,"s3Bucket":None,"versionIds":None}
    outputs={"fixture.json":fixture_raw,"phase7-relation-schema-inventory.json":relation_raw,"phase7-artifact-hash-inventory.json":artifact_raw,"phase7-storage-contract-audit.json":audit_raw,"publication-files.json":_json_bytes(publication)}
    out.mkdir(parents=True,exist_ok=False)
    output_receipts={}
    for name,data in outputs.items():
        dest=out/name; dest.write_bytes(data); output_receipts[name]={"localPath":str(dest.resolve()),"bytes":len(data),"sha256":_sha(data)}
    summary={"schema":"scholarchain.phase6.fixture-export-receipt.v1","status":"COMPLETE_LOCAL_FIXTURE","trust":"LOCAL_HASH_VERIFIED_NATIVE_ARCHIVE","identity":receipt_binding,"bindingFileSha256":binding_sha,"sourceFiles":len(proof_files),"sourceBytes":total,"requiredSourceProofBytes":required_source_bytes,"combinedReadBytes":combined_read_bytes,"rows":row_total,"fixtureBytes":len(fixture_raw),"loader64MiBCombinedReadWithinBound":within,"outputs":output_receipts,"claims":"No AWS publication, remote VersionId, 10K/50K campaign result, or loader acceptance is claimed."}
    (out/"export-receipt.json").write_bytes(_json_bytes(summary))
    return summary

def _validate_export_fixture(fixture):
    fixture_keys={"sourceProof","run","maxFiles","maxRows","relations","mappings"}
    proof_keys={"evidenceRun","runId","bindingFileSha256","relationInventorySha256","artifactInventorySha256","storageAuditSha256","files"}
    run_keys={"runId","sourceSnapshot","policyVersion","windowLabel","windowStart","windowEnd","sourceHash","identityResolutionHash","policyHash","codeHash","buildHash"}
    if type(fixture) is not dict or set(fixture)!=fixture_keys: raise ExportError("fixture_root_schema_invalid")
    proof=fixture["sourceProof"]
    if type(proof) is not dict or set(proof)!=proof_keys or type(proof["files"]) is not list: raise ExportError("fixture_source_proof_schema_invalid")
    if type(fixture["run"]) is not dict or set(fixture["run"])!=run_keys or not RUN_RE.fullmatch(str(fixture["run"].get("runId",""))) or proof["runId"]!=fixture["run"]["runId"]: raise ExportError("fixture_run_identity_invalid")
    if fixture["maxFiles"]!=len(proof["files"]) or type(fixture["maxRows"]) is not int or type(fixture["relations"]) is not list or type(fixture["mappings"]) is not list: raise ExportError("fixture_counts_schema_invalid")
    seen=set(); total=0
    for row in proof["files"]:
        if type(row) is not dict or set(row)!={"path","bytes","sha256"} or type(row["path"]) is not str or type(row["bytes"]) is not int or row["bytes"]<0 or type(row["sha256"]) is not str or not HEX.fullmatch(row["sha256"]): raise ExportError("fixture_proof_file_schema_invalid")
        if row["path"] in seen: raise ExportError("fixture_proof_path_duplicate")
        _safe_relative=row["path"]
        if not _safe_relative or _safe_relative.startswith("/") or "\\" in _safe_relative or any(part in ("", ".", "..") for part in Path(_safe_relative).parts): raise ExportError("fixture_proof_path_invalid")
        seen.add(row["path"]); total+=row["bytes"]
    _validate_combined_read(len(json.dumps(fixture,ensure_ascii=False,separators=(",",":")).encode("utf-8")),total)
    return proof,total

def bind_published_run(export_dir, publication_receipt_path, resource_binding_path, output_path):
    """Pure binder: requires byte-verified destination object receipts; no transport calls."""
    bind_deadline=time.monotonic()+MAX_SECONDS_HARD
    export=Path(export_dir).resolve(strict=True)
    receipt,receipt_raw=_read_json(publication_receipt_path,MAX_RECEIPT_BYTES,bind_deadline)
    resources,resources_raw=_read_json(resource_binding_path,MAX_CONTROL,bind_deadline)
    required_resource={"schema","accountId","region","bucket","bucketArn","prefix","fixtureKey","maxFixtureBytes","maxProofObjectBytes","maxProofObjects","maxTotalReadBytes","maxS3Reads","startupDeadlineMillis"}
    if type(resources) is not dict or set(resources)!=required_resource or resources.get("schema")!="scholarchain.phase6.graph-resource-binding.v1": raise ExportError("graph_resource_binding_schema_invalid")
    bucket=resources["bucket"]; prefix=resources["prefix"]
    if type(bucket) is not str or re.fullmatch(r"[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]",bucket) is None or type(prefix) is not str or not prefix.endswith("/") or prefix.startswith("/") or ".." in prefix: raise ExportError("graph_resource_scope_invalid")
    if resources["bucketArn"]!="arn:aws:s3:::"+bucket or type(resources["accountId"]) is not str or not re.fullmatch(r"[0-9]{12}",resources["accountId"]) or type(resources["region"]) is not str or re.fullmatch(r"[a-z]{2}-[a-z]+-[0-9]",resources["region"]) is None: raise ExportError("graph_resource_identity_invalid")
    receipt_fields={"schema","status","accountId","region","bucketArn","bucket","prefix","objects"}
    if type(receipt) is not dict or set(receipt)!=receipt_fields or receipt.get("schema")!="scholarchain.phase6.graph-publication-receipt.v1" or receipt.get("status")!="VERIFIED_CREATE_ONLY" or any(receipt.get(k)!=resources.get(k) for k in ("accountId","region","bucketArn","bucket","prefix")): raise ExportError("graph_publication_receipt_scope_invalid")
    fixture_path=export/"fixture.json"; files_path=export/"publication-files.json"; er_path=export/"export-receipt.json"
    fixture_raw=_read_bytes_bounded(fixture_path,LOADER_TOTAL_READ_CAP,bind_deadline)
    try: fixture=json.loads(fixture_raw.decode("utf-8"))
    except (UnicodeError,json.JSONDecodeError): raise ExportError("published_fixture_json_invalid") from None
    source_proof,local_proof_total=_validate_export_fixture(fixture)
    manifest,manifest_raw=_read_json(files_path,MAX_CONTROL,bind_deadline); export_receipt,_=_read_json(er_path,MAX_CONTROL,bind_deadline)
    if export_receipt.get("status")!="COMPLETE_LOCAL_FIXTURE" or manifest.get("schema")!="scholarchain.phase6.local-publication-files.v1" or manifest.get("publicationAuthority")!="NOT_AUTHORIZED_LOCAL_EXPORT_ONLY" or manifest.get("runId")!=fixture.get("run",{}).get("runId"): raise ExportError("local_export_binding_invalid")
    expected_doc_names={"fixture.json","phase7-relation-schema-inventory.json","phase7-artifact-hash-inventory.json","phase7-storage-contract-audit.json","publication-files.json"}
    output_rows=export_receipt.get("outputs")
    if type(output_rows) is not dict or set(output_rows)!=expected_doc_names: raise ExportError("generated_document_receipt_set_invalid")
    for name,row in output_rows.items():
        if type(row) is not dict or set(row)!={"localPath","bytes","sha256"} or type(row["localPath"]) is not str: raise ExportError("generated_document_receipt_invalid")
        docpath=Path(row["localPath"])
        if not docpath.is_absolute() or docpath.resolve(strict=True)!=docpath or docpath.name!=name: raise ExportError("generated_document_local_path_invalid")
        size,digest=_file_digest(docpath,bind_deadline)
        if size!=row["bytes"] or digest!=row["sha256"]: raise ExportError("generated_document_hash_mismatch")
    if output_rows["fixture.json"]["sha256"]!=_sha(fixture_raw) or output_rows["publication-files.json"]["sha256"]!=_sha(manifest_raw): raise ExportError("generated_publication_docs_mismatch")
    objects=manifest.get("objects")
    if type(objects) is not list or len(objects)!=len(source_proof["files"])+1 or len(objects)>513: raise ExportError("local_publication_manifest_object_set_invalid")
    if _validate_combined_read(len(fixture_raw),local_proof_total)!=manifest.get("combinedReadBytes") or manifest.get("loader64MiBCombinedReadWithinBound") is not True: raise ExportError("local_export_read_bound_invalid")
    proof={f["path"]:f for f in source_proof["files"]}
    by_local={}
    for item in objects:
        if type(item) is not dict or set(item)!={"localPath","path","bytes","sha256"} or type(item["localPath"]) is not str or type(item["path"]) is not str: raise ExportError("publication_manifest_object_invalid")
        path=Path(item["localPath"])
        if not path.is_absolute() or path.is_symlink() or not path.is_file() or path.resolve(strict=True)!=path: raise ExportError("publication_local_file_missing_or_unsafe")
        size,digest=_file_digest(path,bind_deadline)
        if size!=item["bytes"] or digest!=item["sha256"]: raise ExportError("publication_local_file_hash_mismatch")
        if item["localPath"] in by_local: raise ExportError("publication_manifest_duplicate_local_path")
        by_local[item["localPath"]]=item
    fixture_local=str(fixture_path.resolve())
    fitem=by_local.get(fixture_local)
    if fitem is None or fitem["sha256"]!=_sha(fixture_raw) or fitem["path"]!="fixture.json": raise ExportError("published_fixture_local_binding_missing")
    proof_local={}
    for path,rec in proof.items():
        item=next((x for x in objects if x["path"]==path and x["sha256"]==rec["sha256"] and x["bytes"]==rec["bytes"]),None)
        if item is None or item["localPath"]==fixture_local: raise ExportError("proof_file_local_binding_missing")
        proof_local[path]=item
    if len(objects)!=len(proof_local)+1: raise ExportError("unexpected_publication_object")
    upload_rows=receipt.get("objects")
    if type(upload_rows) is not list or len(upload_rows)!=len(objects): raise ExportError("destination_receipt_object_count_mismatch")
    uploads={}
    for row in upload_rows:
        keys={"localPath","key","versionId","bytes","sha256","createdOnly","checksumVerified"}
        if type(row) is not dict or set(row)!=keys or type(row["localPath"]) is not str or row["localPath"] in uploads or type(row["bytes"]) is not int or type(row["sha256"]) is not str or not HEX.fullmatch(row["sha256"]): raise ExportError("destination_receipt_row_invalid")
        if row["createdOnly"] is not True or row["checksumVerified"] is not True or type(row["versionId"]) is not str or not row["versionId"] or row["versionId"]=="null": raise ExportError("destination_receipt_not_create_only_exact_version")
        if type(row["key"]) is not str or not row["key"].startswith(prefix) or ".." in row["key"].split("/"): raise ExportError("destination_object_outside_prefix")
        uploads[row["localPath"]]=row
    if set(uploads)!=set(by_local): raise ExportError("destination_receipt_local_file_set_mismatch")
    for local,item in by_local.items():
        row=uploads[local]
        if row["key"]!=prefix+item["path"] or row["bytes"]!=item["bytes"] or row["sha256"]!=item["sha256"]: raise ExportError("destination_object_binding_mismatch")
    proof_refs={}
    for path,item in proof_local.items():
        row=uploads[item["localPath"]]
        proof_refs[path]={"uri":f"s3://{bucket}/{row['key']}","versionId":row["versionId"],"sha256":row["sha256"],"bytes":row["bytes"]}
    fixture_row=uploads[fixture_local]
    if fixture_row["key"]!=resources["fixtureKey"] or resources["fixtureKey"]!=prefix+"fixture.json": raise ExportError("graph_fixture_key_mismatch")
    fixture_refs=sorted(proof_refs.values(),key=lambda x:(x["uri"],x["versionId"]))
    actual_fixture={"key":fixture_row["key"],"versionId":fixture_row["versionId"],"sha256":fixture_row["sha256"],"bytes":fixture_row["bytes"],"run":fixture["run"],"sources":fixture_refs}
    limits={k:resources[k] for k in ("maxFixtureBytes","maxProofObjectBytes","maxProofObjects","maxTotalReadBytes","maxS3Reads","startupDeadlineMillis")}
    numeric={"maxFixtureBytes":(actual_fixture["bytes"],64*1024*1024),"maxProofObjectBytes":(max(r["bytes"] for r in proof_refs.values()),64*1024*1024),"maxProofObjects":(len(proof_refs),512),"maxTotalReadBytes":(actual_fixture["bytes"]+sum(r["bytes"] for r in proof_refs.values()),64*1024*1024),"maxS3Reads":(len(proof_refs)+1,513),"startupDeadlineMillis":(1,120000)}
    for key,(minimum,maximum) in numeric.items():
        val=limits[key]
        if type(val) is not int or not minimum<=val<=maximum: raise ExportError("published_loader_limit_invalid:"+key)
    total=actual_fixture["bytes"]+sum(r["bytes"] for r in proof_refs.values())
    if limits["maxFixtureBytes"]<actual_fixture["bytes"] or limits["maxProofObjectBytes"]<max(r["bytes"] for r in proof_refs.values()) or limits["maxProofObjects"]<len(proof_refs) or limits["maxTotalReadBytes"]<total or limits["maxS3Reads"]<len(proof_refs)+1: raise ExportError("published_loader_limit_below_actual_requirements")
    binding={"schema":"scholarchain.storage.PublishedPhase6RunBinding.v1","bucket":bucket,"prefix":prefix,"fixture":actual_fixture,"fixtureSha256":fixture_row["sha256"],"expectedRun":fixture["run"],"expectedProof":fixture["sourceProof"],"proofObjectsByPath":proof_refs,**limits}
    # Exact projections consumed by the two maintained strict decoders.
    loader_published={k:binding[k] for k in ("prefix","fixture","fixtureSha256","expectedRun","expectedProof","proofObjectsByPath","maxFixtureBytes","maxProofObjectBytes","maxTotalReadBytes","maxS3Reads","startupDeadlineMillis")}
    runtime_fixture={k:actual_fixture[k] for k in ("key","versionId","sha256","bytes","sources")}
    runtime_config={"bucket":bucket,"prefix":prefix,"fixture":runtime_fixture,"fixtureSha256":fixture_row["sha256"],"expectedRun":fixture["run"],"expectedProof":fixture["sourceProof"],"proofObjectsByPath":proof_refs,"maxFixtureBytes":limits["maxFixtureBytes"],"maxProofObjectBytes":limits["maxProofObjectBytes"]}
    if set(loader_published)!={"prefix","fixture","fixtureSha256","expectedRun","expectedProof","proofObjectsByPath","maxFixtureBytes","maxProofObjectBytes","maxTotalReadBytes","maxS3Reads","startupDeadlineMillis"} or set(runtime_config)!={"bucket","prefix","fixture","fixtureSha256","expectedRun","expectedProof","proofObjectsByPath","maxFixtureBytes","maxProofObjectBytes"} or set(runtime_fixture)!={"key","versionId","sha256","bytes","sources"}: raise ExportError("maintained_decoder_projection_keyset_invalid")
    if {json.dumps(v,sort_keys=True) for v in actual_fixture["sources"]}!={json.dumps(v,sort_keys=True) for v in proof_refs.values()}: raise ExportError("fixture_sources_differ_from_proof_bindings")
    output={"schema":"scholarchain.phase6.published-run-binding-receipt.v2","status":"BOUND_TO_SUPPLIED_CREATE_ONLY_VERSION_RECEIPT","resource":{"accountId":resources["accountId"],"region":resources["region"],"bucketArn":resources["bucketArn"],"bucket":bucket,"prefix":prefix},"publicationReceiptSha256":_sha(receipt_raw),"localExportManifestSha256":_sha(manifest_raw),"fixtureSha256":fixture_row["sha256"],"proofObjectCount":len(proof_refs),"combinedReadBytes":total,"binding":binding,"loaderPublishedRun":loader_published,"runtimePublishedConfig":runtime_config,"runtimeSourceRun":fixture["run"]}
    out=Path(output_path)
    if out.exists() or out.is_symlink(): raise ExportError("bind_output_must_be_new")
    output_raw=_json_bytes(output)
    if len(output_raw)>MAX_CONTROL: raise ExportError("published_run_binding_output_exceeds_control_limit")
    out.write_bytes(output_raw); return output

def main(argv=None):
    p=argparse.ArgumentParser(description="Normalize complete native Phase6 Parquet outputs and bind actual published versions")
    sub=p.add_subparsers(dest="command",required=True)
    q=sub.add_parser("export"); q.add_argument("--spark-root",required=True,type=Path); q.add_argument("--native-receipt",required=True,type=Path); q.add_argument("--binding-file",required=True,type=Path); q.add_argument("--expected-run-id",required=True); q.add_argument("--out",required=True,type=Path)
    q.add_argument("--max-files",required=True,type=int); q.add_argument("--max-source-bytes",required=True,type=int); q.add_argument("--max-rows",required=True,type=int); q.add_argument("--max-seconds",required=True,type=int)
    b=sub.add_parser("bind"); b.add_argument("--export-dir",required=True,type=Path); b.add_argument("--publication-receipt",required=True,type=Path); b.add_argument("--resource-binding",required=True,type=Path); b.add_argument("--out",required=True,type=Path)
    a=p.parse_args(argv)
    try:
        if a.command=="bind":
            r=bind_published_run(a.export_dir,a.publication_receipt,a.resource_binding,a.out)
            print(json.dumps({"status":r["status"],"runId":r["binding"]["expectedRun"]["runId"],"proofObjectCount":r["proofObjectCount"],"combinedReadBytes":r["combinedReadBytes"]})); return 0
        r=export_fixture(a.spark_root,a.native_receipt,a.binding_file,a.expected_run_id,a.out,max_files=a.max_files,max_source_bytes=a.max_source_bytes,max_rows=a.max_rows,max_seconds=a.max_seconds)
        print(json.dumps({"status":r["status"],"runId":r["identity"]["runId"],"rows":r["rows"],"fixtureBytes":r["fixtureBytes"],"loader64MiBCombinedReadWithinBound":r["loader64MiBCombinedReadWithinBound"]})); return 0
    except (ExportError,OSError) as e:
        print("ERROR: "+(str(e) if isinstance(e,ExportError) else "input_output_error"),file=sys.stderr); return 2
if __name__=="__main__": raise SystemExit(main())
