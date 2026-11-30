"""Execute the predeclared bounded Crossref DOI lookup plan."""
from __future__ import annotations
import hashlib,json,pathlib,time,urllib.parse,urllib.request
from datetime import datetime,timezone
ROOT=pathlib.Path(__file__).resolve().parent; SOURCE=ROOT/"sources/openalex.json"; OUT=ROOT/"sources/crossref-doi"; MAX=24; LIMIT=2*1024*1024
def main():
 records=json.loads(SOURCE.read_text(encoding="utf-8"))["records"]; selected=[]; seen=set()
 for r in records:
  d=(r.get("doi") or "").strip()
  if d and d.lower() not in seen: selected.append((d,r)); seen.add(d.lower())
  if len(selected)>=MAX: break
 OUT.mkdir(parents=True,exist_ok=True); (OUT/"raw").mkdir(exist_ok=True)
 results=[]
 for n,(doi,oa) in enumerate(selected,1):
  token=urllib.parse.quote(doi,safe="")
  url="https://api.crossref.org/works/"+token
  req=urllib.request.Request(url,headers={"User-Agent":"ScholarChain-Phase5-bounded-dataset/1.0","Accept":"application/json"})
  start=time.monotonic()
  with urllib.request.urlopen(req,timeout=30) as resp: raw=resp.read(LIMIT+1); headers={k.lower():v for k,v in resp.headers.items()}
  if len(raw)>LIMIT: raise RuntimeError("response exceeded declared bound")
  raw_hash=hashlib.sha256(raw).hexdigest(); parsed=json.loads(raw); msg=parsed.get("message",{})
  envelope={"dataset":"crossref-doi","source_url":url,"source_doi":doi,"record":msg}; transformed=(json.dumps(envelope,ensure_ascii=False,sort_keys=True,separators=(",",":"))+"\n").encode(); transformed_hash=hashlib.sha256(transformed).hexdigest()
  stem=f"{n:02d}-{hashlib.sha256(doi.encode()).hexdigest()[:16]}"; (OUT/"raw"/f"{stem}.json").write_bytes(raw); desc={"ordinal":n,"doi":doi,"source_url":url,"retrieved_at":datetime.now(timezone.utc).isoformat(),"response_headers":headers,"raw_bytes":len(raw),"raw_sha256":raw_hash,"transformed_sha256":transformed_hash,"transformed_bytes":len(transformed),"openalex_source_id":oa.get("id"),"transformation_lineage":"raw Crossref DOI response -> message record envelope; no fields inferred","license_or_terms":"Crossref metadata terms; public bibliographic metadata only","elapsed_seconds":round(time.monotonic()-start,3)}; (OUT/f"{stem}.provenance.json").write_text(json.dumps(desc,indent=2)+"\n",encoding="utf-8"); (OUT/f"{stem}.json").write_bytes(transformed); results.append(desc); time.sleep(1)
 (OUT/"acquisition-summary.json").write_text(json.dumps({"records":len(results),"results":results},indent=2)+"\n",encoding="utf-8"); print(json.dumps({"records":len(results),"raw_files":len(list((OUT/"raw").glob("*.json")))},indent=2))
if __name__=="__main__": main()
