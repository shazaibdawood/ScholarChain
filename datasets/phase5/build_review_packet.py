"""Derive a blank, source-traceable human review packet."""
from __future__ import annotations
import csv, hashlib, html, json, pathlib, re
from collections import defaultdict
ROOT=pathlib.Path(__file__).resolve().parent; SRC=ROOT/"sources"; OUT=ROOT/"review"
def norm(x): return re.sub(r"[^a-z0-9]+","",(x or "").lower())
def doi_key(x): return re.sub(r"^https?://(dx\.)?doi\.org/|^doi:","",(x or "").strip().lower()).rstrip(".")
def pair_id(cat,a,b): return f"{cat}:{'~'.join(sorted((a,b)))}"
def load(name): return json.loads((SRC/f"{name}.json").read_text(encoding="utf-8"))["records"]
def ev(source,r,rid):
 if source=="openalex":
  authors=[]
  for a in r.get("authorships") or []:
   x=a.get("author") or {}; authors.append({"id":x.get("id"),"display_name":x.get("display_name"),"orcid":x.get("orcid"),"institutions":[i.get("display_name") for i in a.get("institutions") or []]})
  return {"source":source,"source_record_id":rid,"title":r.get("title"),"doi":r.get("doi"),"year":r.get("publication_year"),"authors":authors,"venue":((r.get("primary_location") or {}).get("source") or {}).get("display_name")}
 return {"source":source,"source_record_id":rid,"title":(r.get("title") or [None])[0],"doi":r.get("DOI"),"year":(((r.get("published") or {}).get("date-parts") or [[None]])[0][0]),"authors":[{"given":a.get("given"),"family":a.get("family"),"orcid":a.get("ORCID")} for a in r.get("author") or []],"venue":(r.get("container-title") or [None])[0]}
def main():
 oa,cr=load("openalex"),load("crossref"); extra=[]
 for p in sorted((SRC/"crossref-doi").glob("*.json")):
  if p.name=="acquisition-summary.json" or p.parent.name=="raw": continue
  try: extra.append(json.loads(p.read_text(encoding="utf-8")).get("record",{}))
  except Exception: pass
 bydoi={doi_key(r.get("doi")):r for r in oa if r.get("doi")}; rows=[]; seen=set()
 for r in extra:
  d=doi_key(r.get("DOI")); o=bydoi.get(d)
  if d and o:
   l=f"openalex:{o.get('id')}"; q=f"crossref-doi:{r.get('DOI')}"; k=pair_id("work",l,q)
   if k not in seen: rows.append({"pair_id":k,"category":"work","left_id":l,"right_id":q,"left_evidence":ev("openalex",o,l),"right_evidence":ev("crossref",r,q),"source_basis":"shared DOI across independent OpenAlex and Crossref records; inspect evidence","annotation_status":"","human_choice":"","human_rationale":""}); seen.add(k)
  for r in cr:
   d=doi_key(r.get("DOI")); o=bydoi.get(d)
   if d and o:
    l=f"openalex:{o.get('id')}"; q=f"crossref:{r.get('DOI')}"; k=pair_id("work",l,q)
    if k not in seen: rows.append({"pair_id":k,"category":"work","left_id":l,"right_id":q,"left_evidence":ev("openalex",o,l),"right_evidence":ev("crossref",r,q),"source_basis":"shared DOI field across source records; inspect evidence","annotation_status":"","human_choice":"","human_rationale":""}); seen.add(k)
 for a in oa:
  for b in cr:
   if len(rows)>=120: break
   da,db=norm(a.get("doi")),norm(b.get("DOI")); ta,tb=norm(a.get("title")),norm((b.get("title") or [""])[0])
   if da and db and da!=db and ta and tb and ta!=tb:
    l=f"openalex:{a.get('id')}"; q=f"crossref:{b.get('DOI')}"; k=pair_id("work",l,q)
    if k not in seen: rows.append({"pair_id":k,"category":"work","left_id":l,"right_id":q,"left_evidence":ev("openalex",a,l),"right_evidence":ev("crossref",b,q),"source_basis":"DOI and title fields differ; inspect evidence","annotation_status":"","human_choice":"","human_rationale":""}); seen.add(k)
  if len(rows)>=120: break
 mentions=[]; groups=defaultdict(list)
 for w in oa:
  for a in w.get("authorships") or []:
   x=a.get("author") or {}; aid=x.get("id")
   if aid:
    m={"source_record_id":w.get("id"),"author_id":aid,"display_name":x.get("display_name"),"orcid":x.get("orcid"),"institutions":[i.get("display_name") for i in a.get("institutions") or []],"work_title":w.get("title"),"doi":w.get("doi"),"year":w.get("publication_year")}; groups[aid].append(m); mentions.append(m)
 rrows=[]
 for aid,ms in sorted(groups.items()):
  for x,y in zip(ms,ms[1:]):
   l=f"openalex-author:{aid}@{x['source_record_id']}"; q=f"openalex-author:{aid}@{y['source_record_id']}"; rrows.append({"pair_id":pair_id("researcher",l,q),"category":"researcher","left_id":l,"right_id":q,"left_evidence":x,"right_evidence":y,"source_basis":"same OpenAlex author identifier; human confirmation required","annotation_status":"","human_choice":"","human_rationale":""})
 for i,x in enumerate(mentions):
  for y in mentions[i+1:]:
   if len(rrows)>=240: break
   if x["author_id"]!=y["author_id"]:
    l=f"openalex-author:{x['author_id']}@{x['source_record_id']}"; q=f"openalex-author:{y['author_id']}@{y['source_record_id']}"; rrows.append({"pair_id":pair_id("researcher",l,q),"category":"researcher","left_id":l,"right_id":q,"left_evidence":x,"right_evidence":y,"source_basis":"distinct OpenAlex author IDs; source disagreement requires human confirmation","annotation_status":"","human_choice":"","human_rationale":""})
   if len(rrows)>=240: break
 rows.extend(rrows[:240]); rows=sorted({x["pair_id"]:x for x in rows}.values(),key=lambda x:x["pair_id"])
 for r in rows: r["recommended_final"] = False
 for category in ("work","researcher"):
  for r in [x for x in rows if x["category"]==category][:120]: r["recommended_final"] = True
 OUT.mkdir(parents=True,exist_ok=True)
 # No disjoint development component is defensible in this compact source
 # pool: researcher contexts reuse work and supplied author IDs. Freeze every
 # row as final evaluation and prohibit tuning against these labels.
 for r in rows: r["split"]="final_evaluation"
 (OUT/"pairs.jsonl").write_text("\n".join(json.dumps(r,ensure_ascii=False,sort_keys=True) for r in rows)+"\n",encoding="utf-8")
 packet_hash=hashlib.sha256((OUT/"pairs.jsonl").read_bytes()).hexdigest()
 helper=(ROOT/"review_ui_helpers.js").read_text(encoding="utf-8")
 (OUT/"resolver-input").mkdir(exist_ok=True)
 mapping=[]
 for r in rows:
  mapping.append({"pair_id":r["pair_id"],"category":r["category"],"left":{"typed_source_id":r["left_id"],"source_evidence":r["left_evidence"]},"right":{"typed_source_id":r["right_id"],"source_evidence":r["right_evidence"]},"human_fields_excluded":True})
 (OUT/"resolver-input"/"pair-source-map.jsonl").write_text("\n".join(json.dumps(x,ensure_ascii=False,sort_keys=True) for x in mapping)+"\n",encoding="utf-8")
 (OUT/"resolver-input"/"SCHEMA.md").write_text("# Resolver input mapping\n\nEach JSONL row maps a frozen packet pair to typed source identifiers and complete source evidence. `typed_source_id` is a source reference, not a canonical identity and not a machine decision. The entity-resolution owner must adapt these explicit references to the accepted core AuthorMention/WorkRecord input contract; no IDs are inferred here. Annotation fields and packet labels are excluded.\n",encoding="utf-8")
 fields=["pair_id","split","category","recommended_final","left_id","right_id","source_basis","annotation_status","human_choice","human_rationale","reviewer_identity","reviewed_at","left_evidence_json","right_evidence_json"]
 with (OUT/"annotation.csv").open("w",newline="",encoding="utf-8") as f:
  w=csv.DictWriter(f,fieldnames=fields); w.writeheader()
  for r in rows: w.writerow({"pair_id":r["pair_id"],"split":r["split"],"category":r["category"],"recommended_final":r["recommended_final"],"left_id":r["left_id"],"right_id":r["right_id"],"source_basis":r["source_basis"],"annotation_status":"","human_choice":"","human_rationale":"","reviewer_identity":"","reviewed_at":"","left_evidence_json":json.dumps(r["left_evidence"],ensure_ascii=False),"right_evidence_json":json.dumps(r["right_evidence"],ensure_ascii=False)})
  out=[f"<!doctype html><meta charset='utf-8'><title>ScholarChain Phase 5 review</title><style>pre{{white-space:pre-wrap;max-width:700px}}td{{vertical-align:top}}textarea{{width:260px;height:60px}}</style><h1>Human review packet</h1><p>Packet hash: {packet_hash}. Review each pair. Choose same entity, different entity, or insufficient evidence. Save locally, then export/import CSV or JSON.</p><label>Filter <select id='filter' onchange='filterRows()'><option>all</option><option>recommended</option><option>work</option><option>researcher</option></select></label> <button onclick='persist()'>Save progress locally</button> <button onclick=\"download('csv')\">Export CSV</button> <button onclick=\"download('json')\">Export JSON</button> <input type='file' id='importer' accept='.csv,.json' onchange='importFile(event)'><button onclick='prevPage()'>Previous batch</button><span id='page'></span><button onclick='nextPage()'>Next batch</button><table border='1'><thead><tr><th>Pair</th><th>Split</th><th>Category</th><th>Evidence</th><th>Status</th><th>Choice</th><th>Rationale</th><th>Reviewer/date</th></tr></thead><tbody>"]
  for r in rows:
   evj=html.escape(json.dumps({'left':r['left_evidence'],'right':r['right_evidence']},ensure_ascii=False,indent=2)); out.append(f"<tr data-pair='{html.escape(r['pair_id'])}' data-left='{html.escape(r['left_id'])}' data-right='{html.escape(r['right_id'])}' data-kind='{r['category']} {'recommended' if r['recommended_final'] else 'reserve'}'><td>{html.escape(r['pair_id'])}</td><td>{r['split']}</td><td>{r['category']}</td><td><div>Left: {html.escape(str(r['left_evidence'].get('title') or r['left_evidence'].get('display_name') or ''))}<br>Right: {html.escape(str(r['right_evidence'].get('title') or r['right_evidence'].get('display_name') or ''))}</div><details><summary>show full evidence</summary><pre>{evj}</pre></details></td><td><select><option></option><option>in progress</option><option>reviewed</option></select></td><td><select><option></option><option>same entity</option><option>different entity</option><option>insufficient evidence</option></select></td><td><textarea></textarea></td><td><input placeholder='identity'><input placeholder='date'></td></tr>")
  out.append("</tbody></table><script>"+helper.replace("if(typeof module!=='undefined')module.exports={encodeCSV,parseCSV,validateImport,normalizeState};","")+"const key='scholarchain-phase5-labels-"+packet_hash+"';let page=0;const size=20;function visible(){return [...document.querySelectorAll('tbody tr')].filter(r=>r.dataset.show!=='0')}function filterRows(){let f=document.getElementById('filter').value;document.querySelectorAll('tbody tr').forEach(r=>r.dataset.show=(f==='all'||r.dataset.kind.includes(f))?'1':'0');page=0;paginate()}function paginate(){let v=visible();document.querySelectorAll('tbody tr').forEach(r=>r.style.display='none');v.slice(page*size,(page+1)*size).forEach(r=>r.style.display='');document.getElementById('page').textContent=' batch '+(page+1)+' / '+Math.max(1,Math.ceil(v.length/size))}function nextPage(){if((page+1)*size<visible().length){page++;paginate()}}function prevPage(){if(page){page--;paginate()}}function state(){let s={};document.querySelectorAll('tbody tr').forEach(r=>{let q=r.querySelectorAll('select,input,textarea');s[r.dataset.pair]=[...q].map(x=>x.value)});return normalizeState(s)}function restore(s){s=s||JSON.parse(localStorage.getItem(key)||'{}');document.querySelectorAll('tbody tr').forEach(r=>(s[r.dataset.pair]||[]).forEach((v,j)=>{let q=r.querySelectorAll('select,input,textarea')[j];if(q)q.value=v}))}function persist(){localStorage.setItem(key,JSON.stringify(state()));alert('Saved locally in this browser')}function csvRows(){let h=['pair_id','split','category','left_id','right_id','annotation_status','human_choice','human_rationale','reviewer_identity','reviewed_at'];return [h,...[...document.querySelectorAll('tbody tr')].map(r=>{let c=r.querySelectorAll('td'),q=r.querySelectorAll('select,input,textarea');return[c[0].innerText,c[1].innerText,c[2].innerText,r.dataset.left,r.dataset.right,q[0].value,q[1].value,q[2].value,q[3].value,q[4].value]})]}function download(kind){let data=kind==='json'?JSON.stringify({packet_hash:'"+packet_hash+"',rows:csvRows()}):encodeCSV(csvRows());let a=document.createElement('a');a.href=URL.createObjectURL(new Blob([data],{type:kind==='json'?'application/json':'text/csv'}));a.download='phase5-human-review.'+kind;a.click()}function importFile(e){let f=e.target.files[0];if(!f)return;let rd=new FileReader();rd.onload=()=>{try{let t=rd.result;let a;if(f.name.endsWith('.json')){let obj=JSON.parse(t);if(obj.packet_hash!=='"+packet_hash+"')throw Error('packet hash mismatch');a=obj.rows}else a=parseCSV(t);let ids=new Set([...document.querySelectorAll('tbody tr')].map(r=>r.dataset.pair));let s=validateImport(a,'"+packet_hash+"',ids);restore(s);persist()}catch(err){alert('Import rejected: '+err.message)}};rd.readAsText(f)}restore();filterRows();</script>")
 (OUT/"review.html").write_text("\n".join(out),encoding="utf-8")
 cut=0
 manifest={"schema_version":"phase5-review-v1","records":len(rows),"work_records":sum(r["category"]=="work" for r in rows),"researcher_records":sum(r["category"]=="researcher" for r in rows),"recommended_final_records":sum(r["recommended_final"] for r in rows),"recommended_work_records":sum(r["recommended_final"] and r["category"]=="work" for r in rows),"recommended_researcher_records":sum(r["recommended_final"] and r["category"]=="researcher" for r in rows),"development_records":0,"final_evaluation_records":len(rows),"final_work_records":sum(r["category"]=="work" for r in rows),"final_researcher_records":sum(r["category"]=="researcher" for r in rows),"human_labels_present":False,"packet_hash":packet_hash,"split_rule":"all rows frozen final evaluation; recommended balanced subset is first 120 per category; no disjoint development component claimed; tuning prohibited","source_files":{str(p.relative_to(SRC)).replace('\\\\','/'):hashlib.sha256(p.read_bytes()).hexdigest() for p in sorted(SRC.rglob('*')) if p.is_file()}}
 (OUT/"manifest.json").write_text(json.dumps(manifest,indent=2)+"\n",encoding="utf-8"); print(json.dumps(manifest,indent=2))
if __name__=="__main__": main()
