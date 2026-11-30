"""Build bounded researcher adjudication evidence from frozen local sources."""
from __future__ import annotations
import hashlib,json,pathlib,re
ROOT=pathlib.Path(__file__).resolve().parents[1]; OUT=ROOT/"adjudication-cases"; MAX=3
def key(x): return re.sub(r"[^a-z0-9]", "", (x or "").lower())
def doi(x): return re.sub(r"^https?://(dx\.)?doi\.org/|^doi:","",(x or "").strip().lower()).rstrip(".")
def main():
 oa=json.loads((ROOT/"sources/openalex.json").read_text(encoding="utf-8"))["records"]; oa_prov=json.loads((ROOT/"sources/openalex.provenance.json").read_text(encoding="utf-8")); bydoi={doi(r.get("doi")):r for r in oa if r.get("doi")}; cases=[]
 for p in sorted((ROOT/"sources/crossref-doi").glob("*.json")):
  if p.name=="acquisition-summary.json": continue
  cr=json.loads(p.read_text(encoding="utf-8")).get("record",{}); work=bydoi.get(doi(cr.get("DOI"))); provenance=json.loads((p.with_suffix('.provenance.json')).read_text(encoding='utf-8')) if p.with_suffix('.provenance.json').exists() else {}
  if not work: continue
  oa_auth=work.get("authorships") or []; cr_auth=cr.get("author") or []
  for a in oa_auth:
   an=a.get("author") or {}; name=key(an.get("display_name"));
   if not name: continue
   for b in cr_auth:
    cname=key(" ".join(x for x in (b.get("given"),b.get("family")) if x))
    if not cname or name!=cname: continue
    aid=an.get("id"); oid=an.get("orcid"); doi_value=work.get("doi") or cr.get("DOI")
    left={"source":"openalex","source_record_id":work.get("id"),"display_name":an.get("display_name"),"author_id":aid,"orcid":oid,"institutions":[i.get("display_name") for i in a.get("institutions") or []],"work_title":work.get("title"),"doi":work.get("doi"),"year":work.get("publication_year"),"sourceUri":work.get("id"),"retrieved_at":oa_prov.get("retrieved_at"),"coauthors":[(x.get("author") or {}).get("display_name") for x in oa_auth if (x.get("author") or {}).get("display_name")!=an.get("display_name")]}
    right={"source":"crossref","source_record_id":cr.get("DOI"),"display_name":" ".join(x for x in (b.get("given"),b.get("family")) if x),"author_id":None,"orcid":b.get("ORCID"),"institutions":[],"work_title":(cr.get("title") or [None])[0],"doi":cr.get("DOI"),"year":(((cr.get("published") or {}).get("date-parts") or [[None]])[0][0]),"sourceUri":cr.get("URL"),"retrieved_at":provenance.get("retrieved_at"),"coauthors":[" ".join(x for x in (z.get("given"),z.get("family")) if x) for z in cr_auth if z is not b]}
    left_id=f"openalex-author:{aid}@{work.get('id')}"; right_id=f"crossref-author:{cr.get('DOI')}@{key(right['display_name'])}"; cases.append({"pair_id":f"researcher:{'~'.join(sorted((left_id,right_id)))}","category":"researcher","left":{"typed_source_id":left_id,"source_evidence":left},"right":{"typed_source_id":right_id,"source_evidence":right},"human_fields_excluded":True,"candidate_blocked_reason":"same DOI context with matching author-name fields; year, coauthor, affiliation, and identifier evidence are preserved for bounded adjudication; missing fields remain unresolved","source_trace":{"openalex_file":"datasets/phase5/sources/openalex.json","crossref_file":str(p.relative_to(ROOT)).replace('\\\\','/')}}); break
   if len(cases)>=MAX: break
  if len(cases)>=MAX: break
 OUT.mkdir(parents=True,exist_ok=True); (OUT/"cases.jsonl").write_text("\n".join(json.dumps(x,ensure_ascii=False,sort_keys=True) for x in cases)+"\n",encoding="utf-8")
 summary={"schema_version":"phase5-adjudication-cases-v1","cases":len(cases),"human_fields_excluded":True,"source_hashes":{str(p.relative_to(ROOT)).replace('\\\\','/'):hashlib.sha256(p.read_bytes()).hexdigest() for p in [ROOT/"sources/openalex.json",*sorted((ROOT/"sources/crossref-doi").glob("*.json"))] if p.is_file()}}
 (OUT/"actual-manifest.json").write_text(json.dumps(summary,indent=2)+"\n",encoding="utf-8"); print(json.dumps(summary,indent=2))
if __name__=="__main__": main()
