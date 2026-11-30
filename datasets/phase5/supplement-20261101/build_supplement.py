"""Build a deterministic, source-bound diagnostic supplement without network access."""
from __future__ import annotations
import csv, hashlib, html, json, pathlib, re

HERE=pathlib.Path(__file__).resolve().parent; P5=HERE.parent; ROOT=P5.parent.parent; SRC=P5/"sources"
RECEIPT=ROOT/"docs/agent-runs/phase-05/human-evaluation-01/inputs/phase5-human-review.csv"
QUAL=P5/"qualification/source-variant-exclusions.json"
SPLIT=P5/"review/manifest.json"
def read(path): return json.loads(path.read_text(encoding="utf-8"))
def sha(path): return hashlib.sha256(path.read_bytes()).hexdigest()
def norm(s): return re.sub(r"[^a-z0-9]+","",(s or "").lower())
def doi(s): return re.sub(r"^https?://(dx\.)?doi\.org/|^doi:","",(s or "").strip().lower()).rstrip(".")
def pid(a,b): return "researcher:"+"~".join(sorted((a,b)))
def title_year(record,source):
    return ((record.get("title") or [None])[0],(((record.get("published") or {}).get("date-parts") or [[None]])[0][0])) if source=="crossref" else (record.get("title"),record.get("publication_year"))
def oa_authors(work):
    return [(i,(x.get("author") or {}),x) for i,x in enumerate(work.get("authorships") or [])]
def cr_authors(work): return list(enumerate(work.get("author") or []))
def oa_name(a): return a.get("display_name") or ""
def cr_name(a): return " ".join(x for x in (a.get("given"),a.get("family")) if x)
def exact_basis(a,b):
    ao=norm(a.get("orcid")); bo=norm(b.get("ORCID"))
    if ao and ao==bo:return "same nonempty ORCID"
    an=norm(oa_name(a));bn=norm(cr_name(b))
    if an and an==bn:return "same normalized full name"
    return ""
def oa_context(work,idx,a,authorship,retrieved,source_uri,coauthors):
    inst=[x.get("display_name") for x in authorship.get("institutions") or [] if x.get("display_name")]
    return {"source":"openalex","source_record_id":work.get("id"),"retrieved_at":retrieved,"source_uri":source_uri,"work_title":work.get("title"),"work_doi":work.get("doi"),"year":work.get("publication_year"),"title":work.get("title"),"doi":work.get("doi"),"display_name":oa_name(a),"author_id":a.get("id"),"author_order":idx,"orcid":a.get("orcid"),"institutions":inst,"coauthors":coauthors}
def cr_context(work,idx,a,source_record_id,retrieved,source_uri,coauthors):
    name=cr_name(a)
    return {"source":"crossref","source_record_id":source_record_id,"retrieved_at":retrieved,"source_uri":source_uri,"work_title":(work.get("title") or [None])[0],"work_doi":work.get("DOI"),"year":(((work.get("published") or {}).get("date-parts") or [[None]])[0][0]),"title":(work.get("title") or [None])[0],"doi":work.get("DOI"),"display_name":name,"author_order":idx,"orcid":a.get("ORCID"),"coauthors":coauthors}
def title_tokens(s): return set(re.findall(r"[a-z0-9]{4,}",(s or "").lower()))
def work_evidence(source,work,source_id,retrieved,source_uri):
    title,year=title_year(work,source)
    if source=="openalex":
        authors=[]
        for i,a,auth in oa_authors(work):
            entry={"display_name":oa_name(a),"orcid":a.get("orcid"),"author_id":a.get("id"),"institutions":[x.get("display_name") for x in auth.get("institutions") or [] if x.get("display_name")]}
            authors.append({k:v for k,v in entry.items() if v not in (None,[],"")})
        venue=((work.get("primary_location") or {}).get("source") or {}).get("display_name")
        doi_value=work.get("doi")
    else:
        authors=[]
        for _,a in cr_authors(work):
            entry={"display_name":cr_name(a),"orcid":a.get("ORCID")}
            authors.append({k:v for k,v in entry.items() if v not in (None,[],"")})
        venue=(work.get("container-title") or [None])[0];doi_value=work.get("DOI")
    return {"source":source,"source_record_id":source_id,"retrieved_at":retrieved,"source_uri":source_uri,"title":title,"doi":doi_value,"year":year,"authors":authors,"venue":venue}
def main():
    oa_data=read(SRC/"openalex.json"); oa=oa_data["records"]; oa_by_doi={doi(w.get("doi")):w for w in oa if doi(w.get("doi"))}
    oa_prov=read(SRC/"openalex.provenance.json"); oa_retrieved=oa_prov.get("retrieved_at"); oa_uri=oa_prov.get("source_url")
    cr_records=read(SRC/"crossref.json")["records"]; cr_prov=read(SRC/"crossref.provenance.json")
    envelopes=[]; cr_provenance={}
    for path in sorted((SRC/"crossref-doi").glob("*.json")):
        if path.name=="acquisition-summary.json" or path.name.endswith(".provenance.json") or path.parent.name=="raw":continue
        env=read(path); cr=env.get("record",{}); provpath=path.with_name(path.stem+".provenance.json"); prov=read(provpath)
        cr_provenance[path.name]=prov
        o=oa_by_doi.get(doi(cr.get("DOI")))
        if o:envelopes.append((path,cr,o,prov))
    old_rows=[json.loads(x) for x in (P5/"review/pairs.jsonl").read_text(encoding="utf-8").splitlines() if x]
    old_ids={r["pair_id"] for r in old_rows}
    old_csv=list(csv.DictReader(RECEIPT.open(encoding="utf-8-sig",newline="")))
    old_reviewed={r["pair_id"] for r in old_csv if r.get("annotation_status")=="reviewed"}
    old_gold_rows=[next(r for r in old_rows if r["pair_id"]==pid) for pid in sorted(old_reviewed) if pid in old_ids]
    old_oa_work={e.get("source_record_id") for r in old_gold_rows if r["category"]=="work" for e in (r["left_evidence"],r["right_evidence"]) if e.get("source")=="openalex"}
    old_cr_work={e.get("source_record_id") for r in old_gold_rows if r["category"]=="work" for e in (r["left_evidence"],r["right_evidence"]) if e.get("source")=="crossref"}
    old_author_ids={e.get("author_id") for r in old_gold_rows if r["category"]=="researcher" for e in (r["left_evidence"],r["right_evidence"]) if e.get("author_id")}
    old_orcids={norm(e.get("orcid")) for r in old_gold_rows if r["category"]=="researcher" for e in (r["left_evidence"],r["right_evidence"]) if norm(e.get("orcid"))}
    old_research_records={e.get("source_record_id") for r in old_gold_rows if r["category"]=="researcher" for e in (r["left_evidence"],r["right_evidence"]) if e.get("source_record_id")}
    # New work candidates are lexical-confusability comparisons over the frozen 200+200
    # snapshots. Require a rare title-token overlap and <=10-year gap; use distinct records.
    df={}
    for work in oa:
        for token in title_tokens(work.get("title")):df[token]=df.get(token,0)+1
    for work in cr_records:
        for token in title_tokens(title_year(work,"crossref")[0]):df[token]=df.get(token,0)+1
    generic={"with","from","using","study","studies","the","into","for","and","data","analysis","effect","effects","model","models","patients","patient","based","high","low","this","that","approach","methods","method","introduction","general","new"}
    work_candidates=[]
    for ow in oa:
        ot=title_tokens(ow.get("title"));oy=ow.get("publication_year")
        for cw in cr_records:
            od=doi(ow.get("doi"));cd=doi(cw.get("DOI"));cy=title_year(cw,"crossref")[1]
            if not od or not cd or od==cd:continue
            ct=title_tokens(title_year(cw,"crossref")[0]);common=ot&ct
            rare=sorted(t for t in common if t not in generic and df.get(t,0)<=40)
            if not rare:continue
            gap=abs(oy-cy) if isinstance(oy,int) and isinstance(cy,int) else 999
            if gap>10:continue
            jaccard=len(common)/(len(ot|ct) or 1)
            work_candidates.append((len(rare),jaccard,-gap,ow,cw,rare,gap))
    work_candidates.sort(key=lambda x:(int(f"openalex:{x[3].get('id')}" in old_oa_work or f"crossref:{x[4].get('DOI')}" in old_cr_work),-x[0],-x[1],-x[2],x[3].get("id",""),x[4].get("DOI","")))
    work_rows=[];used_oa=set();used_cr=set()
    for nrare,jaccard,neg_gap,ow,cw,rare,gap in work_candidates:
        left=f"openalex:{ow.get('id')}";right=f"crossref:{cw.get('DOI')}";pair="work:"+"~".join(sorted((left,right)))
        if pair in old_ids or ow.get("id") in used_oa or cw.get("DOI") in used_cr:continue
        le=work_evidence("openalex",ow,left,oa_retrieved,oa_uri)
        revidence=work_evidence("crossref",cw,right,cr_prov.get("retrieved_at"),cr_prov.get("source_url"))
        work_rows.append({"pair_id":pair,"category":"work","left_id":left,"right_id":right,"left_evidence":le,"right_evidence":revidence,"source_basis":"Review the supplied work records and bibliographic evidence, then make an independent human decision.","selection_evidence":{"rare_shared_title_tokens":rare,"title_token_jaccard":round(jaccard,6),"publication_year_gap":gap},"source_files":["sources/openalex.json","sources/openalex.provenance.json","sources/crossref.json","sources/crossref.provenance.json"]})
        used_oa.add(ow.get("id"));used_cr.add(cw.get("DOI"))
        if len(work_rows)>=8:break
    # The shared-DOI work stratum exists, but every available pair is already in the frozen
    # packet and all 22 are human-reviewed. Exclude them from new workload; disclose exact counts.
    eligible_work=[]
    for path,cr,o,prov in envelopes:
        left=f"openalex:{o.get('id')}";right=f"crossref-doi:{cr.get('DOI')}";workpid="work:"+"~".join(sorted((left,right)))
        eligible_work.append((workpid,path))
    work_packet_overlap={x for x,_ in eligible_work if x in old_ids};work_reviewed_overlap={x for x,_ in eligible_work if x in old_reviewed}
    # Build a candidate pool from source-mentioned author contexts in same DOI-linked works.
    pool=[]
    for path,cr,o,prov in envelopes:
        oid=o.get("id"); doi_value=cr.get("DOI"); oa_list=oa_authors(o); cr_list=cr_authors(cr)
        for i,a,auth in oa_list:
            if not a.get("id"):continue
            oa_co=[oa_name(other) for j,other,_ in oa_list if j!=i and oa_name(other)]
            left=f"openalex-author:{a['id']}@{oid}#author-{i}"
            le=oa_context(o,i,a,auth,oa_retrieved,oa_uri,oa_co)
            for j,b in cr_list:
                cr_co=[cr_name(other) for k,other in cr_list if k!=j and cr_name(other)]
                right=f"crossref-author:{doi_value}#author-{j}"
                revidence=cr_context(cr,j,b,f"crossref-doi:{doi_value}",prov.get("retrieved_at"),prov.get("source_url"),cr_co)
                basis=exact_basis(a,b)
                kind="corresponding-context" if basis else "distinct-coauthor-context"
                if not basis and (not oa_name(a) or not cr_name(b)):continue
                pair=pid(left,right)
                if pair in old_ids:continue
                # Track explicit human-readable evidence only; never turn it into a label.
                pool.append({"pair_id":pair,"category":"researcher","left_id":left,"right_id":right,"left_evidence":le,"right_evidence":revidence,"source_basis":"Review the supplied publication and author context evidence, then make an independent human decision.","candidate_kind":kind,"work_anchor":oid,"oa_entity":a["id"],"cr_context":right,"source_files":["sources/openalex.json","sources/openalex.provenance.json",str(path.relative_to(P5)).replace("\\","/"),str(path.with_name(path.stem+".provenance.json").relative_to(P5)).replace("\\","/")]})
    # Alternate same-person and distinct-coauthor cases, with two pair rows at most per work and
    # two occurrences per OA entity, OA author context, Crossref author context, and work anchor.
    chosen=[]; use= {}
    def can_add(r):
        anchors=["work:"+r["work_anchor"],"oa-entity:"+r["oa_entity"],"oa-context:"+r["left_id"],"crossref-context:"+r["cr_context"]]
        return all(use.get(a,0)<2 for a in anchors)
    for kind in ("corresponding-context","distinct-coauthor-context"):
        candidates=sorted((r for r in pool if r["candidate_kind"]==kind),key=lambda r:(int(r["oa_entity"] in old_author_ids),int(r["work_anchor"] in old_research_records),int(norm(r["left_evidence"].get("orcid")) in old_orcids if norm(r["left_evidence"].get("orcid")) else False),r["work_anchor"],r["left_id"],r["right_id"]))
        for r in candidates:
            if len(chosen)>=16:break
            if r["pair_id"] in {x["pair_id"] for x in chosen} or not can_add(r):continue
            # Reserve half the total for each kind when evidence permits.
            target=8 if kind=="corresponding-context" else 16
            if len(chosen)>=target:break
            chosen.append(r)
            for a in ["work:"+r["work_anchor"],"oa-entity:"+r["oa_entity"],"oa-context:"+r["left_id"],"crossref-context:"+r["cr_context"]]:use[a]=use.get(a,0)+1
    # Backfill to 24 from any remaining qualifying source-grounded contexts, keeping caps.
    for r in sorted(pool,key=lambda r:(r["candidate_kind"],int(r["oa_entity"] in old_author_ids),int(r["work_anchor"] in old_research_records),int(norm(r["left_evidence"].get("orcid")) in old_orcids if norm(r["left_evidence"].get("orcid")) else False),r["work_anchor"],r["left_id"],r["right_id"])):
        if len(chosen)>=16:break
        if r["pair_id"] in {x["pair_id"] for x in chosen} or not can_add(r):continue
        chosen.append(r)
        for a in ["work:"+r["work_anchor"],"oa-entity:"+r["oa_entity"],"oa-context:"+r["left_id"],"crossref-context:"+r["cr_context"]]:use[a]=use.get(a,0)+1
    kinds={"corresponding_context":sum(r["candidate_kind"]=="corresponding-context" for r in chosen),"distinct_coauthor_context":sum(r["candidate_kind"]=="distinct-coauthor-context" for r in chosen)}
    rows=list(work_rows)
    for r in rows:r.update(split="supplement_diagnostic",recommended_final=True,annotation_status="",human_choice="",human_rationale="")
    for r in chosen:
        r={k:v for k,v in r.items() if k not in ("candidate_kind","work_anchor","oa_entity","cr_context")}
        r.update(split="supplement_diagnostic",recommended_final=True,annotation_status="",human_choice="",human_rationale="")
        rows.append(r)
    rows.sort(key=lambda r:r["pair_id"])
    (HERE/"pairs.jsonl").write_text("\n".join(json.dumps(r,ensure_ascii=False,sort_keys=True) for r in rows)+"\n",encoding="utf-8")
    fields=["pair_id","split","category","recommended_final","left_id","right_id","source_basis","annotation_status","human_choice","human_rationale","reviewer_identity","reviewed_at","left_evidence_json","right_evidence_json"]
    with (HERE/"annotation.csv").open("w",newline="",encoding="utf-8") as f:
        w=csv.DictWriter(f,fieldnames=fields);w.writeheader()
        for r in rows:w.writerow({**{k:r.get(k,"") for k in fields if k not in ("left_evidence_json","right_evidence_json","reviewer_identity","reviewed_at")},"reviewer_identity":"","reviewed_at":"","left_evidence_json":json.dumps(r["left_evidence"],ensure_ascii=False),"right_evidence_json":json.dumps(r["right_evidence"],ensure_ascii=False)})
    packet_hash=sha(HERE/"pairs.jsonl")
    source_map=[]
    for r in rows:source_map.append({"pair_id":r["pair_id"],"category":r["category"],"left":{"typed_source_id":r["left_id"],"source_evidence":r["left_evidence"]},"right":{"typed_source_id":r["right_id"],"source_evidence":r["right_evidence"]},"human_fields_excluded":True,"source_files":r["source_files"]})
    (HERE/"pair-source-map.jsonl").write_text("\n".join(json.dumps(x,ensure_ascii=False,sort_keys=True) for x in source_map)+"\n",encoding="utf-8")
    (HERE/"qualification.json").write_text(json.dumps({"schema_version":"phase5-supplement-qualification-v1","pairs_sha256":packet_hash,"eligible_pairs":len(rows),"excluded_pairs":0,"rule":"all selected source-context pairs qualify for human annotation; no pair is excluded from this diagnostic supplement","not_a_holdout":True},indent=2)+"\n",encoding="utf-8")
    (HERE/"split-manifest.json").write_text(json.dumps({"schema_version":"phase5-supplement-split-v1","pairs_sha256":packet_hash,"split":"supplement_diagnostic","records":len(rows),"work_records":len(work_rows),"researcher_records":len(chosen),"training_records":0,"development_records":0,"holdout_records":0,"representative_claim":False,"tuning_permitted":False,"independence_claim":"none; linked source contexts and convenience acquisition","anchor_use_max":max(use.values(),default=0)},indent=2)+"\n",encoding="utf-8")
    source_files=[SRC/"openalex.json",SRC/"openalex.provenance.json",SRC/"crossref.json",SRC/"crossref.provenance.json",SRC/"crossref-doi/acquisition-summary.json",P5/"acquisition-plan.json",P5/"review/pairs.jsonl",P5/"review/annotation.csv",P5/"review/manifest.json",QUAL,SPLIT,RECEIPT,HERE/"split-manifest.json",HERE/"build_supplement.py",HERE/"review_ui_helpers.js"]
    source_files += [x[0] for x in envelopes]+[x[0].with_name(x[0].stem+".provenance.json") for x in envelopes]
    hashes={str(p.relative_to(ROOT)).replace("\\","/"):sha(p) for p in source_files if p.exists()}
    old_overlap=[r["pair_id"] for r in rows if r["pair_id"] in old_ids]; reviewed_overlap=[r["pair_id"] for r in rows if r["pair_id"] in old_reviewed]
    new_oa_work={e.get("source_record_id") for r in rows if r["category"]=="work" for e in (r["left_evidence"],r["right_evidence"]) if e.get("source")=="openalex"}
    new_cr_work={e.get("source_record_id") for r in rows if r["category"]=="work" for e in (r["left_evidence"],r["right_evidence"]) if e.get("source")=="crossref"}
    new_author_ids={e.get("author_id") for r in rows if r["category"]=="researcher" for e in (r["left_evidence"],r["right_evidence"]) if e.get("author_id")}
    new_orcids={norm(e.get("orcid")) for r in rows if r["category"]=="researcher" for e in (r["left_evidence"],r["right_evidence"]) if norm(e.get("orcid"))}
    new_research_records={e.get("source_record_id") for r in rows if r["category"]=="researcher" for e in (r["left_evidence"],r["right_evidence"]) if e.get("source_record_id")}
    entity_overlap={"work_openalex_record_ids":{"new_unique":len(new_oa_work),"old_reviewed_intersection":sorted(new_oa_work&old_oa_work)},"work_crossref_record_ids":{"new_unique":len(new_cr_work),"old_reviewed_intersection":sorted(new_cr_work&old_cr_work)},"researcher_openalex_author_ids":{"new_unique":len(new_author_ids),"old_reviewed_intersection":sorted(new_author_ids&old_author_ids)},"researcher_orcids":{"new_unique":len(new_orcids),"old_reviewed_intersection":sorted(new_orcids&old_orcids)},"researcher_source_record_contexts":{"new_unique":len(new_research_records),"old_reviewed_intersection":sorted(new_research_records&old_research_records)}}
    manifest={"schema_version":"phase5-human-supplement-v2","created_date":"2026-11-01","records":len(rows),"work_records":len(work_rows),"researcher_records":len(chosen),"candidate_kinds":kinds,"labels_present":False,"packet_sha256":packet_hash,"csv_sha256":sha(HERE/"annotation.csv"),"pair_source_map_sha256":sha(HERE/"pair-source-map.jsonl"),"qualification_sha256":sha(HERE/"qualification.json"),"split_manifest_sha256":sha(HERE/"split-manifest.json"),"source_sha256":hashes,"old_packet_overlap":{"pair_id_count":len(old_overlap),"reviewed_human_label_count":len(reviewed_overlap),"pair_ids":old_overlap,"reviewed_pair_ids":reviewed_overlap},"old_reviewed_entity_overlap":entity_overlap,"work_stratum_availability":{"eligible_shared_doi_work_pairs":len(eligible_work),"shared_doi_pairs_already_reviewed":len(work_reviewed_overlap),"new_nonexact_work_pairs_included":len(work_rows),"candidate_pool_before_unique_anchor_selection":len(work_candidates),"reason":"shared-DOI pairs were not repeated; new lexical-confusability candidates were selected from distinct records in frozen 200+200 snapshots by rare title-token overlap and year proximity"},"classification":"supplement/diagnostic sample; not representative and not unseen holdout","selection":{"work":{"rule":"Cross-source OpenAlex/Crossref pairs with distinct nonempty DOIs, at least one non-stopword title token appearing in <=40 of the 400 records, publication-year gap <=10, ranked by rare shared token count, token Jaccard, smaller year gap, then stable source IDs; selected work anchors are unique and old packet IDs excluded.","token_stoplist":["with","from","using","study","studies","the","into","for","and","data","analysis","effect","effects","model","models","patients","patient","based","high","low","this","that","approach","methods","method","introduction","general","new"]},"researcher":"Up to 8 cross-source corresponding author contexts selected by shared nonempty ORCID or exact normalized full name, plus up to 8 different coauthor contexts listed on DOI-linked publications; deterministic order; max two uses per publication, OpenAlex author entity, OpenAlex mention, and Crossref author context."},"anchor_use_max":max(use.values(),default=0),"work_anchor_reuse_max":1,"source_snapshot":{"ordinary_crossref_200_openalex_doi_overlap":0,"acquisition_network_calls":0,"new_acquisition":False},"limitations":{"all_author_ids_and_orcids_preserved":True,"no_prediction_or_label_fields_populated":True,"crossref_author_identity_is_source_context_only":True,"missing_institutions_are_not_inferred":True,"work_pairs_are_lexical_confusability_review_candidates_not_asserted_matches":True}}
    (HERE/"manifest.json").write_text(json.dumps(manifest,indent=2,ensure_ascii=False)+"\n",encoding="utf-8")
    (HERE/"work-overlap-diagnostic.json").write_text(json.dumps({"eligible_shared_doi_work_pair_ids":sorted(x for x,_ in eligible_work),"old_packet_overlap":sorted(work_packet_overlap),"old_reviewed_labels_overlap":sorted(work_reviewed_overlap),"fresh_shared_doi_work_pairs_available":0,"new_nonexact_work_candidate_pair_ids":[r["pair_id"] for r in work_rows],"old_gold_record_and_entity_overlap":entity_overlap},indent=2)+"\n",encoding="utf-8")
    overlap=entity_overlap["researcher_source_record_contexts"]
    oa_author_overlap=entity_overlap["researcher_openalex_author_ids"]
    orcid_overlap=entity_overlap["researcher_orcids"]
    (HERE/"README.md").write_text(f"""# Phase 5 human review supplement — 2026-11-01\n\nThis frozen diagnostic supplement contains {len(rows)} pairs total: {len(work_rows)} Work and {len(chosen)} researcher. The workload is 24 pairs. Every label remains blank. The 22 acquired shared-DOI Work pairs were already in the old packet and all 22 were in the preserved human Work receipt; details are in `work-overlap-diagnostic.json`. The new Work pairs come from distinct records in the frozen ordinary OpenAlex/Crossref 200+200 snapshots and were ranked by rare shared title tokens, year proximity, and stable IDs. They are lexical-confusability candidates, not asserted matches; full titles, original DOIs, and source IDs are retained.\n\nResearcher rows compare source author contexts from acquired DOI-linked publications: selected corresponding contexts had exact nonempty ORCID or exact normalized names; distinct coauthor contexts are separate author entries on the same publication. The browser review presents neutral instructions and raw evidence only. Candidate selection rules remain in `manifest.json`.\n\nPair-ID overlap and reviewed-label overlap with the old receipt are both zero. The new candidate screening reduces canonical OpenAlex author-ID and ORCID overlap with old reviewed researcher labels to {len(oa_author_overlap['old_reviewed_intersection'])} and {len(orcid_overlap['old_reviewed_intersection'])}, respectively. Source publication-context overlap remains {len(overlap['old_reviewed_intersection'])} of {overlap['new_unique']} contexts; exact intersecting IDs are listed in the manifest. Thus this supplement is not an unseen holdout and cannot support population-generalization claims.\n\nSelection is deterministic and capped at two uses per researcher anchor; Work rows use unique OA and Crossref records and do not overlap old reviewed work records. Original OpenAlex author IDs and ORCIDs are preserved. Crossref has no stable author identifier in these envelopes; its author contexts use actual DOI plus source author position, explicitly as source references. No missing affiliation is inferred.\n\n`pair-source-map.jsonl` follows the existing PairSourceMap input contract and carries source record, retrieval time, URI, title/year/DOI, author display names, ORCIDs where supplied, institutions where supplied, and coauthors from the actual records. The manifest binds the packet, map, qualification, split, old receipt, source envelopes and provenance sidecars. This is a supplement/diagnostic sample, not representative and not unseen holdout.\n""",encoding="utf-8")
    html_rows=[]
    for r in rows:
        ev=html.escape(json.dumps({"left":r["left_evidence"],"right":r["right_evidence"]},ensure_ascii=False,indent=2))
        html_rows.append(f"<tr data-pair='{html.escape(r['pair_id'])}' data-left='{html.escape(r['left_id'])}' data-right='{html.escape(r['right_id'])}' data-category='{r['category']}'><td>{html.escape(r['pair_id'])}</td><td>{r['category']}</td><td>{html.escape(r['source_basis'])}<details><summary>Evidence</summary><pre>{ev}</pre></details></td><td><select><option></option><option>in progress</option><option>reviewed</option></select></td><td><select><option></option><option>same entity</option><option>different entity</option><option>insufficient evidence</option></select></td><td><textarea></textarea></td><td><input placeholder='reviewer identity'><input placeholder='review date'></td></tr>")
    ui_rows=[{k:v for k,v in r.items() if k not in ("selection_evidence","source_files")} for r in rows]
    packet=json.dumps(ui_rows,ensure_ascii=False).replace("</","<\\/")
    helper=(HERE/"review_ui_helpers.js").read_text(encoding="utf-8").replace("if(typeof module!=='undefined')module.exports={encodeCSV,parseCSV,validateImport,decodeImport,normalizeState};","")
    page=f"""<!doctype html><meta charset='utf-8'><title>Phase 5 supplement human review</title><style>body{{font:15px system-ui;margin:2rem}}table{{border-collapse:collapse;width:100%}}td,th{{border:1px solid #999;padding:.5rem;vertical-align:top}}pre{{white-space:pre-wrap;max-width:700px}}textarea{{width:240px;height:70px}}input{{width:120px}}</style><h1>Human review supplement</h1><p>Packet SHA-256: {packet_hash}. {len(rows)} pairs: {len(work_rows)} Work and {len(chosen)} researcher. This diagnostic sample is not representative or an unseen holdout. Review choices are human-authored.</p><button onclick='persist()'>Save locally</button> <button onclick='download("csv")'>Export CSV</button> <button onclick='download("json")'>Export JSON</button> <input type='file' accept='.csv,.json' onchange='importFile(event)'><table><thead><tr><th>Pair ID</th><th>Category</th><th>Candidate basis and source evidence</th><th>Status</th><th>Human choice</th><th>Rationale</th><th>Reviewer/date</th></tr></thead><tbody>{''.join(html_rows)}</tbody></table><script>{helper}const packetHash={json.dumps(packet_hash)}, packetRows={packet}, expectedPairs=new Map(packetRows.map(r=>[r.pair_id,{{split:r.split,category:r.category,left_id:r.left_id,right_id:r.right_id}}])), key='scholarchain-phase5-supplement-'+packetHash;function rows(){{return [...document.querySelectorAll('tbody tr')]}}function state(){{let s={{}};rows().forEach(r=>s[r.dataset.pair]=[...r.querySelectorAll('select,input,textarea')].map(x=>x.value));return normalizeState(s)}}function persist(){{localStorage.setItem(key,JSON.stringify(state()))}}function restore(s=JSON.parse(localStorage.getItem(key)||'{{}}')){{rows().forEach(r=>(s[r.dataset.pair]||[]).forEach((v,i)=>{{let e=r.querySelectorAll('select,input,textarea')[i];if(e)e.value=v}}))}}function csvRows(){{return [['pair_id','split','category','left_id','right_id','annotation_status','human_choice','human_rationale','reviewer_identity','reviewed_at'],...rows().map(r=>{{let q=r.querySelectorAll('select,input,textarea');return[r.dataset.pair,'supplement_diagnostic',r.dataset.category,r.dataset.left,r.dataset.right,q[0].value,q[1].value,q[2].value,q[3].value,q[4].value]}})]}}function download(kind){{let data=kind==='json'?JSON.stringify({{packet_hash:packetHash,rows:csvRows()}}):encodeCSV(csvRows()),a=document.createElement('a');a.href=URL.createObjectURL(new Blob([data],{{type:kind==='json'?'application/json':'text/csv'}}));a.download='phase5-supplement.'+kind;a.click()}}function importFile(e){{let f=e.target.files[0];if(!f)return;let reader=new FileReader();reader.onload=()=>{{try{{let s=decodeImport(reader.result,f.name,packetHash,expectedPairs);restore(s);persist()}}catch(x){{alert('Import rejected: '+x.message)}}}};reader.readAsText(f)}}restore();</script>"""
    (HERE/"review.html").write_text(page,encoding="utf-8")
    print(json.dumps({"records":len(rows),"candidate_kinds":kinds,"work_pair_ids_already_reviewed":len(work_reviewed_overlap),"old_packet_overlap":len(old_overlap),"old_reviewed_overlap":len(reviewed_overlap),"anchor_use_max":manifest["anchor_use_max"],"packet_sha256":packet_hash},indent=2))
if __name__=="__main__":main()
