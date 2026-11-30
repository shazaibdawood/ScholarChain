"""Bounded offline receipt protocol. It never submits work or verifies AWS claims."""
from __future__ import annotations
import argparse, hashlib, json, os, re, stat, sys
from pathlib import Path

MAX_FILES, MAX_BYTES, MAX_JSON_BYTES = 10_000, 2_147_483_648, 1_048_576
CONTRACTS = {
 1: ("Canonical researcher/work/authorship, unresolved mentions and integrity", ("researchers", "works", "authorships", "authorship-observations", "resolution-decisions", "source-integrity-violations")),
 2: ("Temporal weighted coauthorship", ("edges", "edge-evidence")),
 3: ("Separate P,C,T,A,M,W and max-team work IDs", ("metrics", "maximum-team-evidence")),
 4: ("Connected components", ("components",)), 5: ("Selected-pair paths with bounded evidence", ("paths",)),
 6: ("Communities", ("communities", "community-edges")), 7: ("Bridge measures", ("participation",)),
 8: ("K-core", ("coreness",)), 9: ("Temporal comparison", ("temporal-community-overlap", "temporal-component-overlap", "temporal-metric-deltas")),
 10: ("Semantic context", ("semantic-summaries",)),
 11: ("Partitioned Parquet and load manifests", ("researchers", "works", "topics", "institutions", "venues", "nodes", "work-observations", "work-year-conflicts", "source-validation", "pair-candidates", "load-manifests", "manifests/run.json"))}
IDENTITY_KEYS = ("runId", "executionId", "inputManifestSha256", "configSha256", "sourceSha256")
class ProtocolError(ValueError): pass

def _regular(path):
 p=Path(path)
 _reject_reparse_ancestors(p)
 if p.is_symlink() or _is_reparse(p) or not p.is_file(): raise ProtocolError(f"not a regular file: {p}")
 return p
def _is_reparse(p):
 try: return bool(p.lstat().st_file_attributes & stat.FILE_ATTRIBUTE_REPARSE_POINT)
 except (AttributeError,OSError): return False
def _reject_reparse_ancestors(path):
 p=Path(path).absolute()
 for part in (p,*p.parents):
  if part.is_symlink() or _is_reparse(part): raise ProtocolError(f"reparse point in path: {part}")
def _read_json(path):
 p=_regular(path)
 try:
  if p.stat().st_size>MAX_JSON_BYTES: raise ProtocolError("JSON document exceeds 1 MiB")
  with p.open("rb") as f: raw=f.read(MAX_JSON_BYTES+1)
  if len(raw)>MAX_JSON_BYTES: raise ProtocolError("JSON document exceeds 1 MiB")
  value=json.loads(raw.decode("utf-8"))
 except (OSError, UnicodeError, json.JSONDecodeError) as e: raise ProtocolError(f"invalid JSON: {p}") from e
 if type(value) is not dict: raise ProtocolError(f"expected JSON object: {p}")
 return value
def _sha(path):
 h=hashlib.sha256()
 with _regular(path).open("rb") as f:
  for chunk in iter(lambda:f.read(1024*1024),b""): h.update(chunk)
 return h.hexdigest()
def _valid_hash(v): return isinstance(v,str) and re.fullmatch(r"[0-9a-f]{64}",v) is not None
def _safe_file(root, rel):
 if not isinstance(rel,str) or not rel or "\\" in rel: raise ProtocolError("invalid physical output path")
 p=Path(rel)
 if p.is_absolute() or any(x in ("", ".", "..") for x in p.parts): raise ProtocolError("unsafe physical output path")
 cur=root
 for part in p.parts:
  cur=cur/part
  if cur.is_symlink() or _is_reparse(cur): raise ProtocolError("reparse point in declared output path")
 if not cur.is_file(): raise ProtocolError("declared output is not a regular physical file")
 if cur.suffix==".parquet":
  with cur.open("rb") as f:
   if cur.stat().st_size<12 or f.read(4)!=b"PAR1": raise ProtocolError("invalid Parquet magic header")
   f.seek(-4,os.SEEK_END)
   if f.read(4)!=b"PAR1": raise ProtocolError("invalid Parquet magic footer")
 if cur.name=="run.json" or cur.parent.name=="load-manifests" or cur.parent.name=="manifests" and cur.suffix==".json": _read_json(cur)
 return cur
def _walk_output(root):
 base=root/"output"; rows=[]; total_bytes=0; entries=0
 if not base.exists(): return rows
 if base.is_symlink() or not base.is_dir(): raise ProtocolError("output root must be a real directory")
 # os.walk does not follow directory symlinks; reject links and special files.
 for current, dirs, files in os.walk(base, followlinks=False):
  dirs.sort(); files.sort(); here=Path(current)
  for name in list(dirs):
   q=here/name
   if q.is_symlink() or _is_reparse(q): raise ProtocolError("reparse point in output tree")
   entries+=1
   if entries>MAX_FILES: raise ProtocolError("output inventory entry bound exceeded")
  for name in files:
   q=here/name
   if q.is_symlink() or _is_reparse(q) or not q.is_file(): raise ProtocolError("non-regular file in output tree")
   size=q.stat().st_size
   if total_bytes+size>MAX_BYTES: raise ProtocolError("output inventory byte bound exceeded")
   total_bytes+=size; entries+=1
   rows.append({"path":q.relative_to(root).as_posix(),"bytes":size,"sha256":_sha(q)})
   if entries>MAX_FILES: raise ProtocolError("output inventory entry bound exceeded")
 return rows
def archive_receipt(archive, output):
 archive,output=Path(archive),Path(output)
 _reject_reparse_ancestors(archive)
 if archive.is_symlink() or _is_reparse(archive) or not archive.is_dir(): raise ProtocolError("archive must be a real directory")
 root=archive.resolve(strict=True)
 raw_index=root/"raw-native-index.json"
 if raw_index.exists():
  index=_read_json(raw_index); rows=index.get("files")
  if index.get("schema")!="scholarchain.native-raw-inventory.v1" or type(rows) is not list:
   raise ProtocolError("invalid raw native inventory")
  declared={}
  for row in rows:
   if type(row) is not dict or not isinstance(row.get("path"),str) or row["path"] in declared:
    raise ProtocolError("invalid or duplicate raw native inventory entry")
   p=_safe_file(root/"native",row["path"])
   if type(row.get("bytes")) is not int or row["bytes"]<0 or p.stat().st_size!=row["bytes"] or not _valid_hash(row.get("sha256")) or _sha(p)!=row["sha256"]:
    raise ProtocolError("raw native file hash/size mismatch")
   declared[row["path"]]=row["sha256"]
  found={}
  base=root/"native"
  if not base.is_dir() or base.is_symlink() or _is_reparse(base): raise ProtocolError("raw native archive missing")
  entries=0; total=0
  for current,dirs,files in os.walk(base,followlinks=False):
   dirs.sort(); files.sort(); here=Path(current)
   for name in dirs:
    p=here/name
    if p.is_symlink() or _is_reparse(p): raise ProtocolError("raw native reparse point")
    entries+=1
   for name in files:
    p=here/name
    if p.is_symlink() or _is_reparse(p) or not p.is_file(): raise ProtocolError("unsafe raw native file")
    entries+=1; total+=p.stat().st_size
    if entries>MAX_FILES or total>MAX_BYTES: raise ProtocolError("raw native inventory bound exceeded")
    found[p.relative_to(base).as_posix()]=_sha(p)
  if found!=declared: raise ProtocolError("raw native inventory differs from archived files")
 # Keep receipt outside archive so it can never become a declared payload.
 try: output.resolve(strict=False).relative_to(root)
 except ValueError: pass
 else: raise ProtocolError("receipt destination must be outside archive")
 raw=_read_json(root/"observations.json"); manifest=_read_json(root/"input-manifest.json")
 cp,sp=root/"config.json",root/"source-manifest.json"; config,source=_read_json(cp),_read_json(sp)
 identity={"runId":raw.get("runId"),"executionId":raw.get("executionId"),"inputManifestSha256":_sha(root/"input-manifest.json"),"configSha256":_sha(cp),"sourceSha256":_sha(sp)}
 if not isinstance(identity["runId"],str) or not identity["runId"] or not isinstance(identity["executionId"],str) or not identity["executionId"]: raise ProtocolError("run and execution IDs required")
 if not re.fullmatch(r"[0-9a-f]{40}",str(source.get("sourceCommit",""))): raise ProtocolError("sourceCommit must be a 40-hex commit")
 if not _valid_hash(source.get("candidateSha256")): raise ProtocolError("candidateSha256 must bind candidate content")
 for doc in (raw,manifest,config,source):
  for k in IDENTITY_KEYS:
   if k in doc and doc[k]!=identity[k]: raise ProtocolError(f"identity mismatch: {k}")
 for k in ("inputManifestSha256","configSha256","sourceSha256"):
  if raw.get(k)!=identity[k]: raise ProtocolError(f"observation {k} mismatch")
 jobs=raw.get("jobs")
 if type(jobs) is not list or len(jobs)>11: raise ProtocolError("zero to eleven logical job observations required")
 indexed={}
 for j in jobs:
  if type(j) is not dict or type(j.get("id")) is not int or j["id"] in indexed: raise ProtocolError("invalid or duplicate logical job")
  jid=j["id"]
  if j.get("contract")!=CONTRACTS.get(jid,(None,))[0] or j.get("executionId")!=identity["executionId"]: raise ProtocolError("logical job identity/contract mismatch")
  indexed[jid]=j
 if not set(indexed).issubset(CONTRACTS): raise ProtocolError("unknown logical job")
 actual=raw.get("actualJobs")
 if type(actual) is not list: raise ProtocolError("actual job observations must be a list")
 for j in actual:
  if type(j) is not dict or not all(isinstance(j.get(k),str) and j[k] for k in ("jobId","kind","state","executionId","runId")): raise ProtocolError("actual jobs require jobId, kind, state, executionId and runId")
  if j["executionId"]!=identity["executionId"] or j["runId"]!=identity["runId"]: raise ProtocolError("actual job lineage mismatch")
 states=[j["state"] for j in actual]
 observed_outcome="UNCERTAIN" if not states else "FAILED" if "FAILED" in states else "CANCELLED" if "CANCELLED" in states else "PARTIAL" if any(s in ("RUNNING","PENDING","SUBMITTED","PARTIAL") for s in states) else "UNCERTAIN" if any(s not in ("SUCCEEDED","COMPLETED") for s in states) else "COMPLETE"
 precedence={"COMPLETE":0,"PARTIAL":1,"UNCERTAIN":2,"CANCELLED":3,"FAILED":4}
 pipeline=raw.get("pipelineOutcome","COMPLETE")
 if pipeline not in precedence: raise ProtocolError("invalid pipeline outcome")
 outcome=max((observed_outcome,pipeline),key=precedence.__getitem__)
 if outcome=="COMPLETE" and set(indexed)!=set(CONTRACTS): raise ProtocolError("complete execution requires all eleven logical jobs")
 inventory=_walk_output(root); observed={r["path"]:r for r in inventory}; expected={}
 for jid,j in indexed.items():
  _, names=CONTRACTS[jid]
  if j.get("state") not in ("SUCCEEDED","COMPLETED"):
   logical_outcome="PARTIAL" if j.get("state")=="PARTIAL" else "UNCERTAIN" if j.get("state")=="UNCERTAIN" else "CANCELLED" if j.get("state")=="CANCELLED" else "FAILED" if j.get("state")=="FAILED" else "PARTIAL"
   outcome=max((outcome,logical_outcome),key=precedence.__getitem__)
  declared=j.get("physicalOutputs")
  if type(declared) is not list: raise ProtocolError(f"job {jid} physicalOutputs required")
  logical=set(); declared_paths=set()
  for d in declared:
   if type(d) is not dict or d.get("logical") not in names: raise ProtocolError("invalid logical to physical output mapping")
   if d.get("path") in declared_paths: raise ProtocolError("duplicate physical output path")
   declared_paths.add(d["path"])
   logical.add(d["logical"])
   p=_safe_file(root,d.get("path")); size=p.stat().st_size; digest=_sha(p)
   if d["path"] in expected:
    # One closed inventory may back multiple logical contracts only when all
    # declarations bind the exact same physical bytes.
    if expected[d["path"]]!=d["sha256"] or observed[d["path"]]["bytes"]!=size:
     raise ProtocolError("shared physical output has conflicting bytes")
    continue
   if not _valid_hash(d.get("sha256")) or d["sha256"]!=digest or type(d.get("bytes")) is not int or d["bytes"]!=size: raise ProtocolError("physical output hash/size declaration mismatch")
   if d["path"] not in observed: raise ProtocolError("declared output absent from closed inventory")
   expected[d["path"]]=d["sha256"]
  if j.get("state") in ("SUCCEEDED","COMPLETED") and logical!=set(names): raise ProtocolError(f"job {jid} missing required logical output declaration")
  if outcome=="COMPLETE" and logical!=set(names): raise ProtocolError(f"job {jid} missing required logical output declaration")
  counter=root/"counters"/f"{jid}.json"
  cd=_read_json(counter); counters=cd.get("counters")
  if type(counters) is not dict or not counters or counters!=j.get("counters") or any(type(v) is not int or v<0 for v in counters.values()): raise ProtocolError(f"job {jid} counters mismatch or invalid value")
 if set(expected)!=set(observed) or any(expected[k]!=observed[k]["sha256"] for k in expected): raise ProtocolError("closed output inventory differs from declared hashes")
 control_hashes={p.name:_sha(p) for p in (root/"observations.json",root/"input-manifest.json",cp,sp)}
 counter_hashes={str(jid):_sha(root/"counters"/f"{jid}.json") for jid in indexed if (root/"counters"/f"{jid}.json").is_file()}
 receipt={"schema":"scholarchain.phase6.batch-receipt.v2","status":"COMPLETE_LOCAL_ARCHIVE" if outcome=="COMPLETE" else outcome+"_LOCAL_ARCHIVE","trust":"IMPORTED_UNVERIFIED","identity":identity,"controlFileSha256":control_hashes,"counterFileSha256":counter_hashes,"logicalJobs":jobs,"actualExecution":{"executionId":identity["executionId"],"jobObservations":actual,"state":outcome},"inputManifest":manifest,"config":config,"source":source,"nativeEvidence":{k:raw[k] for k in ("hadoopNativeSummarySha256","hadoopNativeSummary") if k in raw},"outputInventory":inventory,"outputFileCount":len(inventory),"outputBytes":sum(x["bytes"] for x in inventory),"inventorySha256":hashlib.sha256(json.dumps(inventory,sort_keys=True,separators=(",",":" )).encode()).hexdigest(),"claimLimit":"Imported observations; not AWS success evidence."}
 _reject_reparse_ancestors(output.parent)
 output.parent.mkdir(parents=True,exist_ok=True)
 if output.exists() or output.is_symlink():
  if output.is_symlink() or _is_reparse(output): raise ProtocolError("receipt destination must not be a reparse point")
  try:
   old=json.loads(output.read_text(encoding="utf-8"))
   if old==receipt: return old
  except (OSError,UnicodeError,json.JSONDecodeError): pass
  raise ProtocolError("conflicting receipt replay; history is immutable")
 output.write_text(json.dumps(receipt,sort_keys=True,indent=2)+"\n",encoding="utf-8")
 return receipt
def refuse_submission(*_a,**_k): raise ProtocolError("submission is unconditionally refused; no job was submitted")
def main(argv=None):
 p=argparse.ArgumentParser(description="Offline receipt protocol; never submits jobs"); sub=p.add_subparsers(dest="command",required=True); sub.add_parser("submit")
 q=sub.add_parser("receipt"); q.add_argument("--archive",required=True,type=Path); q.add_argument("--output",required=True,type=Path); a=p.parse_args(argv)
 try:
  if a.command=="submit": refuse_submission()
  r=archive_receipt(a.archive,a.output); print(json.dumps({"status":r["status"],"trust":r["trust"],"receipt":str(a.output)})); return 0
 except ProtocolError as e: print(f"ERROR: {e}",file=sys.stderr); return 2
if __name__=="__main__": raise SystemExit(main())
