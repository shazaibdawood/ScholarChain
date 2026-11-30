"""Bounded official OpenAlex/Crossref acquisition for Phase 5."""
from __future__ import annotations
import hashlib, json, pathlib, time, urllib.request
from datetime import datetime, timezone

ROOT=pathlib.Path(__file__).resolve().parent; OUT=ROOT/"sources"
MAX_RECORDS=200; MAX_BYTES=2*1024*1024
UA="ScholarChain-Phase5-bounded-dataset/1.0 (educational; public metadata only)"
SOURCES={
 "openalex":"https://api.openalex.org/works?filter=has_doi:true,is_paratext:false&per-page=200&select=id,doi,title,publication_year,authorships,primary_location,ids",
 "crossref":"https://api.crossref.org/works?filter=has-references:false,from-pub-date:2020-01-01,until-pub-date:2024-12-31&rows=200&select=DOI,title,author,published,container-title,URL",
}
def fetch(name,url):
 req=urllib.request.Request(url,headers={"User-Agent":UA,"Accept":"application/json"})
 with urllib.request.urlopen(req,timeout=30) as r: raw=r.read(MAX_BYTES+1); headers={k.lower():v for k,v in r.headers.items()}
 if len(raw)>MAX_BYTES: raise RuntimeError(f"{name}: response exceeded bound")
 data=json.loads(raw); records=data.get("results") if name=="openalex" else data.get("message",{}).get("items")
 if not isinstance(records,list) or not records or len(records)>MAX_RECORDS: raise RuntimeError(f"{name}: invalid bounded response")
 payload={"dataset":name,"source_url":url,"records":records}; encoded=(json.dumps(payload,ensure_ascii=False,sort_keys=True,separators=(",",":"))+"\n").encode()
 now=datetime.now(timezone.utc).isoformat(); desc={"dataset":name,"retrieved_at":now,"source_url":url,"response_headers":headers,"records":len(records),"max_records":MAX_RECORDS,"max_bytes":MAX_BYTES,"snapshot_date":now[:10],"source_sha256":hashlib.sha256(encoded).hexdigest(),"output_bytes":len(encoded),"schema_version":f"phase5-{name}-source-v1","license_or_terms":"OpenAlex metadata CC0; Crossref metadata CC0 where supplied; see Phase 3 official-source-evidence.md.","transformation_lineage":"official public JSON -> bounded byte/count validation -> canonical JSON envelope"}
 OUT.mkdir(parents=True,exist_ok=True)
 sample,sidecar=OUT/f"{name}.json",OUT/f"{name}.provenance.json"
 if sample.exists() or sidecar.exists(): raise RuntimeError(f"{name}: frozen snapshot already exists; refuse overwrite")
 sample.write_bytes(encoded); sidecar.write_text(json.dumps(desc,indent=2)+"\n",encoding="utf-8"); return desc
if __name__=="__main__":
 out=[]
 for n,u in SOURCES.items(): out.append(fetch(n,u)); time.sleep(1)
 print(json.dumps(out,indent=2))
