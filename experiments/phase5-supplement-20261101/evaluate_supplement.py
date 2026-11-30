#!/usr/bin/env python3
"""Auditable Phase 5 receipt validation and selective evaluation.

Two modes: --packet/--decisions/--receipt validates a future real human receipt;
--diagnostic-ledger summarizes a historical joined ledger as development evidence.
No predictions are generated here.
"""
import argparse, csv, json, math, hashlib, re
from collections import Counter, defaultdict
from datetime import date, datetime
from pathlib import Path

RECEIPT_COLUMNS = ["pair_id", "split", "category", "left_id", "right_id", "annotation_status", "human_choice", "human_rationale", "reviewer_identity", "reviewed_at"]
YES = {"same", "same entity"}; NO = {"different", "different entity"}; HUMAN_UNCERTAIN = {"insufficient", "insufficient evidence", "ambiguous"}
PATHS = ["exact-identifier", "deterministic-bibliographic", "probabilistic", "llm-adjudicated", "conflict", "abstain", "unresolved", "unresolved-missing-evidence", "unattributed"]
GRID = [(0.90,0.30),(0.85,0.30),(0.80,0.30),(0.70,0.30),(0.60,0.30)]

def sha(path):
    h=hashlib.sha256()
    with open(path,"rb") as f:
        for b in iter(lambda:f.read(1024*1024),b""): h.update(b)
    return h.hexdigest()
def read_json(path):
    with open(path,encoding="utf-8") as f:return json.load(f)
def read_jsonl(path):
    rows=[]
    with open(path,encoding="utf-8-sig") as f:
        for n,line in enumerate(f,1):
            if line.strip():
                try: rows.append(json.loads(line))
                except Exception as e: raise ValueError(f"{path}:{n}: invalid JSON: {e}")
    return rows
def records(path):
    x=read_json(path)
    if isinstance(x,list):return x
    if isinstance(x,dict):
        for k in ("decisions","predictions","records"):
            if isinstance(x.get(k),list):return x[k]
    raise ValueError(f"unsupported decision output container: {path}")
def pick(d,*keys):
    for k in keys:
        if k in d:return d[k]
    return None
def pair_id(r):return pick(r,"pair_id","pairId")
def normalize_decision(x):
    nested=x.get("decisionRecord") or x.get("decision_record") or {}
    return {**x, **nested, "prediction":pick(nested,"decision","prediction") or pick(x,"prediction","decision"), "reason_codes":pick(nested,"reasonCodes","reason_codes") or x.get("reasonCodes",x.get("reason_codes",[])), "features":pick(nested,"features") or x.get("features"), "confidence":pick(nested,"confidence") if pick(nested,"confidence") is not None else x.get("confidence"), "candidate_id":x.get("candidateId",x.get("candidate_id")), "source_id":x.get("sourceId",x.get("source_id")), "target_id":x.get("targetId",x.get("target_id")), "run_id":pick(nested,"runId","run_id") or x.get("runId",x.get("run_id")), "provenance":pick(nested,"provenance") or x.get("provenance")}

def valid_reviewed_at(value):
    """Accept a real ISO calendar date or ISO-8601 date-time, reject prefixes."""
    value=value.strip()
    if re.fullmatch(r"\d{4}-\d{2}-\d{2}",value):
        try: date.fromisoformat(value); return True
        except ValueError: return False
    if not re.fullmatch(r"\d{4}-\d{2}-\d{2}[T ]\d{2}:\d{2}:\d{2}(?:\.\d{1,6})?(?:Z|[+-]\d{2}:\d{2})?",value):
        return False
    try: datetime.fromisoformat(value.replace("Z","+00:00")); return True
    except ValueError: return False

FREEZE_KEYS=("packet","decisions","qualification","split_manifest","policy")
def verify_freeze(freeze_path, artifacts):
    """Bind pre-human artifacts to a separately frozen exact SHA-256 map."""
    freeze=read_json(freeze_path)
    if not isinstance(freeze,dict) or freeze.get("schemaVersion")!="phase5-supplement-freeze-v1":
        raise ValueError("freeze file must use schemaVersion phase5-supplement-freeze-v1")
    expected=freeze.get("sha256")
    if not isinstance(expected,dict) or set(expected)!=set(FREEZE_KEYS):
        raise ValueError("freeze file sha256 must bind exactly: "+", ".join(FREEZE_KEYS))
    actual={}
    for name in FREEZE_KEYS:
        digest=expected[name]
        if not isinstance(digest,str) or not re.fullmatch(r"[0-9a-f]{64}",digest):
            raise ValueError(f"freeze file has invalid SHA-256 for {name}")
        actual[name]=sha(artifacts[name])
        if actual[name]!=digest:
            raise ValueError(f"frozen {name} SHA-256 mismatch: expected {digest}, got {actual[name]}")
    return actual

def validate_frozen_qualification(packet_path, qualification_path, split_path):
    """Check frozen packet binding and explicit exclusion IDs before any metrics."""
    packet=read_jsonl(packet_path); q=read_json(qualification_path); split=read_json(split_path)
    packet_hash=sha(packet_path)
    if q.get("pairs_sha256")!=packet_hash or split.get("pairs_sha256")!=packet_hash:
        raise ValueError("qualification and split manifest must bind the exact frozen packet SHA-256")
    if q.get("eligible_pairs") is not None and q["eligible_pairs"]!=len(packet):
        raise ValueError("qualification eligible_pairs does not match frozen packet row count")
    if split.get("records") is not None and split["records"]!=len(packet):
        raise ValueError("split manifest records does not match frozen packet row count")
    split_name=split.get("split")
    if not isinstance(split_name,str) or any(r.get("split")!=split_name for r in packet):
        raise ValueError("split manifest split does not match every frozen packet row")
    exclusions=set(q.get("excludedPairIds",q.get("excluded_pair_ids",q.get("qualificationExcludedPairIds",[]))))
    if q.get("excluded_pair_id"): exclusions.add(q["excluded_pair_id"])
    if any(not isinstance(pid,str) or not pid for pid in exclusions):
        raise ValueError("qualification contains an invalid excluded pair ID")
    packet_ids={pair_id(r) for r in packet}
    if not exclusions.issubset(packet_ids):
        raise ValueError("qualification excludes pair IDs absent from the frozen packet")
    declared_excluded=q.get("excluded_pairs")
    if isinstance(declared_excluded,int) and declared_excluded!=len(exclusions):
        raise ValueError("qualification excluded_pairs count requires a matching explicit excluded pair ID list")
    if isinstance(declared_excluded,list):
        exclusions.update(declared_excluded)
        if not exclusions.issubset(packet_ids): raise ValueError("qualification excludes pair IDs absent from the frozen packet")
    return exclusions
def category(r):
    c=str(pick(r,"category","entityType","entity_type") or "").lower()
    return "work" if c=="work" else "researcher" if c=="researcher" else c

def validate_receipt(packet_path, decisions_path, receipt_path, excluded):
    packet=read_jsonl(packet_path); dec=records(decisions_path)
    pids=[pair_id(x) for x in packet]; dids=[pair_id(x) for x in dec]
    for label,ids in (("packet",pids),("decisions",dids)):
        if any(not x for x in ids):raise ValueError(f"{label}: missing pair ID")
        dup=[x for x,n in Counter(ids).items() if n>1]
        if dup:raise ValueError(f"{label}: duplicate pair IDs: {dup[:5]}")
    pm={pair_id(x):x for x in packet}; dm={pair_id(x):normalize_decision(x) for x in dec}
    foreign=set(dm)-set(pm)
    if foreign:raise ValueError(f"decision IDs absent from packet: {sorted(foreign)[:5]}")
    rows=[]
    with open(receipt_path,encoding="utf-8-sig",newline="") as f:
        reader=csv.DictReader(f)
        if reader.fieldnames != RECEIPT_COLUMNS:raise ValueError("receipt header must exactly match the human-reviewed schema: "+",".join(RECEIPT_COLUMNS))
        seen=set()
        for n,r in enumerate(reader,2):
            pid=(r.get("pair_id") or "").strip()
            if not pid: raise ValueError(f"receipt row {n}: blank pair_id")
            if pid in seen:raise ValueError(f"receipt row {n}: duplicate pair ID {pid}")
            seen.add(pid)
            if pid not in pm:raise ValueError(f"receipt row {n}: pair ID absent from packet: {pid}")
            q=pm[pid]
            for field in ("category","left_id","right_id","split"):
                a=(r.get(field) or "").strip(); b=category(q) if field=="category" else str(q.get(field) or "")
                if (a.lower() if field=="category" else a)!=(b.lower() if field=="category" else b):raise ValueError(f"receipt row {n}: {field} differs from frozen packet")
            vals={k:(r.get(k) or "").strip() for k in RECEIPT_COLUMNS}
            status=vals["annotation_status"].lower(); choice=vals["human_choice"].lower()
            if not status and not choice and not vals["human_rationale"] and not vals["reviewer_identity"] and not vals["reviewed_at"]:
                rows.append({"pair_id":pid,"category":category(q),"reviewed":False}); continue
            if pid in excluded:raise ValueError(f"receipt row {n}: qualification-excluded pair cannot enter metrics")
            if status not in {"reviewed","verified","accepted"}:raise ValueError(f"receipt row {n}: unsupported/non-reviewed status")
            if choice not in YES|NO|HUMAN_UNCERTAIN:raise ValueError(f"receipt row {n}: unsupported human choice")
            if not vals["human_rationale"] or not vals["reviewer_identity"] or not valid_reviewed_at(vals["reviewed_at"]):raise ValueError(f"receipt row {n}: incomplete human receipt or invalid reviewed_at date/date-time")
            if pid not in dm:raise ValueError(f"reviewed receipt lacks frozen prediction: {pid}")
            rows.append({"pair_id":pid,"category":category(q),"reviewed":True,"truth":"same" if choice in YES else "different" if choice in NO else "insufficient","prediction":dm[pid]})
    missing_reviewed=[r["pair_id"] for r in rows if r["reviewed"] and r["pair_id"] not in dm]
    if missing_reviewed:raise ValueError(f"missing predictions for reviewed pairs: {missing_reviewed[:5]}")
    return rows, {"packetCount":len(packet),"decisionCount":len(dec),"receiptRows":len(rows),"reviewedRows":sum(x["reviewed"] for x in rows),"blankUnreviewedRows":sum(not x["reviewed"] for x in rows),"qualificationExcludedPacketRows":sum(pair_id(x) in excluded for x in packet),"qualificationExcludedReceiptRows":sum(x["pair_id"] in excluded for x in rows),"missingReviewedPredictions":0,"duplicatePacketIDs":0,"duplicateDecisionIDs":0,"foreignDecisionIDs":0}

def outcome(r):
    nested=r.get("decisionRecord") or r.get("decision_record") or {}
    d=str(pick(r,"prediction","decision") or pick(nested,"decision","prediction") or "").lower().replace("_","-")
    if d in {"accepted","accept","match"}:return "accepted"
    if d in {"rejected","reject","non-match","nonmatch"}:return "rejected"
    if d in {"conflict"}:return "conflict"
    if d in {"abstain","abstained","insufficient","insufficient-evidence"}:return "abstention"
    if d in {"unresolved","unknown","pending"}:return "unresolved"
    raise ValueError(f"unsupported frozen decision outcome: {d!r}")
def path_of(r):
    nested=r.get("decisionRecord") or r.get("decision_record") or {}
    codes=pick(r,"reason_codes","reasonCodes") or pick(nested,"reasonCodes","reason_codes") or []
    for c in codes:
        if str(c).startswith("path:"):
            p=str(c).split(":",1)[1]
            return p if p in PATHS else "unattributed"
    return "unattributed"
def metric(rows):
    # TP/FP/FN/TN are defined only for binary human truth and binary decisions.
    count=Counter(); decided=0; reviewed=len(rows); positives=sum(r["truth"]=="same" for r in rows)
    accepted_binary=0; accepted_tp=0; positive_uncertainty=0; missed_uncertain=0
    for r in rows:
        y=r["truth"]; o=outcome(r["prediction"]); count[o]+=1
        if y=="insufficient": count["humanInsufficient"]+=1
        if y=="same":
            if o=="accepted":count["tp"]+=1;accepted_tp+=1;accepted_binary+=1;decided+=1
            elif o=="rejected":count["fn"]+=1;decided+=1
            else:positive_uncertainty+=1;missed_uncertain+=1
        elif y=="different":
            if o=="accepted":count["fp"]+=1;accepted_binary+=1;decided+=1
            elif o=="rejected":count["tn"]+=1;decided+=1
        if y=="insufficient" and o in {"accepted","rejected"}: count["humanInsufficientDecided"]+=1
    tp,fp,fn,tn=(count[k] for k in ("tp","fp","fn","tn"))
    def ratio(a,b):return a/b if b else None
    p=ratio(tp,tp+fp); selective_r=ratio(tp,tp+fn); f=ratio(2*tp,2*tp+fp+fn)
    return {"reviewedDenominator":reviewed,"humanSame":positives,"humanDifferent":sum(x["truth"]=="different" for x in rows),"humanInsufficient":count["humanInsufficient"],"outcomes":{k:count[k] for k in ("accepted","rejected","conflict","unresolved","abstention")},"tp":tp,"fp":fp,"decidedFn":fn,"tn":tn,"decidedBinaryDenominator":tp+fp+fn+tn,"selectivePrecision":p,"selectiveRecallAmongDecidedPositives":selective_r,"selectiveF1":f,"decidedCoverage":ratio(decided,reviewed),"acceptedMatchPrecision":ratio(accepted_tp,accepted_binary),"positiveCaptureRecall":ratio(tp,positives),"positiveCaptureDenominator":positives,"humanSameInUncertainty":positive_uncertainty,"missedPositiveInUncertainty":missed_uncertain,"humanDifferentInUncertainty":sum(x["truth"]=="different" and outcome(x["prediction"]) in {"conflict","unresolved","abstention"} for x in rows),"humanInsufficientInUncertainty":sum(x["truth"]=="insufficient" and outcome(x["prediction"]) in {"conflict","unresolved","abstention"} for x in rows),"undefinedReasons":{"selectivePrecision":None if tp+fp else "no-accepted-binary-human-labels","selectiveRecallAmongDecidedPositives":None if tp+fn else "no-decided-human-positives","selectiveF1":None if f is not None else "precision-or-recall-undefined","acceptedMatchPrecision":None if accepted_binary else "no-accepted-binary-human-labels","positiveCaptureRecall":None if positives else "no-human-same-labels"}}
def summarize(rows):
    reviewed=[r for r in rows if r.get("reviewed",True)]
    result={"reviewedHumanTotal":len(reviewed),"byCategory":{},"byCategoryAndPath":{},"uncertaintyByCategoryAndPath":{},"examples":{"falsePositives":[],"decidedFalseNegatives":[],"positiveUncertainty":[]}}
    for c in ("work","researcher"):
        cr=[r for r in reviewed if r["category"]==c]; result["byCategory"][c]=metric(cr)
        result["byCategoryAndPath"][c]={p:metric([r for r in cr if path_of(r["prediction"])==p]) for p in PATHS}
        result["uncertaintyByCategoryAndPath"][c]={p:{"total":sum(outcome(r["prediction"]) in {"conflict","unresolved","abstention"} for r in cr if path_of(r["prediction"])==p),"byHumanTruth":{t:sum(outcome(r["prediction"]) in {"conflict","unresolved","abstention"} and r["truth"]==t for r in cr if path_of(r["prediction"])==p) for t in ("same","different","insufficient")},"byOutcome":{o:sum(outcome(r["prediction"])==o for r in cr if path_of(r["prediction"])==p) for o in ("conflict","unresolved","abstention")}} for p in PATHS}
        for r in cr:
            o=outcome(r["prediction"]); pred=r["prediction"]
            ex={"pairId":r["pair_id"],"category":c,"path":path_of(pred),"humanTruth":r["truth"],"prediction":pick(pred,"prediction","decision"),"reasonCodes":pick(pred,"reason_codes","reasonCodes"),"features":pick(pred,"features"),"candidateId":pick(pred,"candidate_id","candidateId"),"sourceId":pick(pred,"internal_source_id","sourceId","source_id"),"targetId":pick(pred,"internal_target_id","targetId","target_id"),"runId":pick(pred,"run_id","runId"),"provenance":pick(pred,"provenance")}
            if r["truth"]=="different" and o=="accepted":result["examples"]["falsePositives"].append(ex)
            if r["truth"]=="same" and o=="rejected":result["examples"]["decidedFalseNegatives"].append(ex)
            if r["truth"]=="same" and o in {"conflict","unresolved","abstention"}:result["examples"]["positiveUncertainty"].append(ex)
    def threshold_eligible(r):
        d=r["prediction"]; feat=pick(d,"features") or {}; codes=pick(d,"reason_codes","reasonCodes") or []
        score=feat.get("policy_score",pick(d,"confidence"))
        source_missing=feat.get("source_context_missing",0)>0 or feat.get("unresolved_flag",0)>0 or feat.get("eligibility_flag",1)<=0 or any("source-missing" in str(x).lower() for x in codes)
        terminal=source_missing or any("abstain" in str(x).lower() for x in codes) or outcome(d)=="conflict" or path_of(d) in {"exact-identifier","deterministic-bibliographic","llm-adjudicated"}
        return path_of(d)=="probabilistic" and not terminal and isinstance(score,(int,float)) and not isinstance(score,bool)
    eligible=[r for r in reviewed if threshold_eligible(r)]
    replay=[]
    for a,b in GRID:
        rr=[]
        for r0 in reviewed:
            r=dict(r0); pred=dict(r["prediction"]); feat=dict(pick(pred,"features") or {}); conf=feat.get("policy_score",pick(pred,"confidence"))
            # Only probabilistic scored outcomes are threshold-sensitive; all terminal paths are frozen.
            if r0 in eligible:
                pred["prediction"]="Accepted" if conf>=a else "Rejected" if conf<=b else "Unresolved"
                r["prediction"]=pred
            rr.append(r)
        replay.append({"acceptedThreshold":a,"rejectedThreshold":b,"baseline":a==0.90 and b==0.30,"byCategory":{c:metric([x for x in rr if x["category"]==c]) for c in ("work","researcher")}})
    result["sensitivity"]={"grid":replay,"method":"replay only actual nonterminal probabilistic score outcomes; preserve all terminal outcomes; no parameter selection or tuning","eligibleProbabilisticRows":len(eligible),"status":"computed-fixed-grid" if eligible else "not-applicable-no-eligible-probabilistic-score-outcomes"}
    return result

def diagnostic(path):
    ledger=read_json(path)
    if not isinstance(ledger,list):raise ValueError("joined ledger must be a JSON array")
    seen=set(); rows=[]
    for x in ledger:
        pid=pick(x,"pair_id","pairId")
        if not pid or pid in seen:raise ValueError("historical ledger has missing or duplicate pair IDs")
        seen.add(pid);truth=str(x.get("truth","")).lower()
        if truth not in {"same","different","insufficient"}:raise ValueError("unsupported historical human truth")
        nested=x.get("decisionRecord") or x.get("decision_record") or {}
        pred={"prediction":pick(nested,"decision","prediction") or x.get("prediction"),"reason_codes":pick(nested,"reasonCodes","reason_codes") or x.get("reasonCodes",x.get("reason_codes",[])),"features":pick(nested,"features") or x.get("features"),"confidence":pick(nested,"confidence") if pick(nested,"confidence") is not None else x.get("confidence"),"candidate_id":pick(nested,"candidateId","candidate_id") or x.get("candidateId",x.get("candidate_id")),"internal_source_id":x.get("sourceId",x.get("source_id",x.get("internal_source_id"))),"internal_target_id":x.get("targetId",x.get("target_id",x.get("internal_target_id"))),"run_id":pick(nested,"runId","run_id") or x.get("runId",x.get("run_id")),"provenance":pick(nested,"provenance") or x.get("provenance")}
        rows.append({"pair_id":pid,"category":category(x),"truth":truth,"prediction":pred})
    result=summarize(rows)
    result.update({"schemaVersion":"phase5-supplement-diagnostic-v1","evidenceClass":"DEVELOPMENT_DIAGNOSTIC_NOT_UNSEEN_HOLDOUT","source":{"path":str(Path(path)),"sha256":sha(path),"rowCount":len(rows),"lineage":"derived from reports/experiments/phase5-human-evaluation-01/reviewed-joined-ledger.json; existing human labels reused only for continuity diagnostic"},"limitations":["The previous 240 human labels are development evidence and not unseen validation.","No production predictions were generated by this pipeline.","Convenience sample and repeated-entity dependence limit population inference."]})
    return result

def main():
    ap=argparse.ArgumentParser()
    ap.add_argument("--diagnostic-ledger"); ap.add_argument("--packet"); ap.add_argument("--decisions"); ap.add_argument("--receipt"); ap.add_argument("--qualification"); ap.add_argument("--split-manifest"); ap.add_argument("--policy"); ap.add_argument("--freeze")
    ap.add_argument("--synthetic-fixture",action="store_true",help="mark this run as a synthetic contract fixture, never human evaluation evidence")
    ap.add_argument("--output",required=True)
    a=ap.parse_args(); out=Path(a.output)
    if out.exists():raise SystemExit(f"refusing to overwrite existing output: {out}")
    if a.diagnostic_ledger:
        result=diagnostic(a.diagnostic_ledger)
    else:
        if not all((a.packet,a.decisions,a.receipt)):raise SystemExit("future receipt mode requires --packet, --decisions, and --receipt")
        if not a.synthetic_fixture and not a.freeze:raise SystemExit("future evaluation requires --freeze binding packet, decisions, qualification, split manifest, and policy before human metrics")
        if a.freeze and not all((a.qualification,a.split_manifest,a.policy)):raise SystemExit("--freeze requires --qualification, --split-manifest, and --policy")
        frozen_hashes=verify_freeze(a.freeze,{"packet":a.packet,"decisions":a.decisions,"qualification":a.qualification,"split_manifest":a.split_manifest,"policy":a.policy}) if a.freeze else None
        excluded=validate_frozen_qualification(a.packet,a.qualification,a.split_manifest) if a.freeze else set()
        rows,accounting=validate_receipt(a.packet,a.decisions,a.receipt,excluded)
        reviewed_count=sum(x["reviewed"] for x in rows)
        evidence_class=("SYNTHETIC_CONTRACT_FIXTURE" if reviewed_count else "SYNTHETIC_VALIDATION_FIXTURE_ONLY") if a.synthetic_fixture else ("FUTURE_RECEIPT_EVALUATION" if reviewed_count else "RECEIPT_VALIDATION_ONLY_NO_HUMAN_METRICS")
        input_paths=[("packet",a.packet),("decisions",a.decisions),("receipt",a.receipt)]
        if a.qualification: input_paths.append(("qualification",a.qualification))
        if a.split_manifest: input_paths.append(("split_manifest",a.split_manifest))
        if a.policy: input_paths.append(("policy",a.policy))
        result={"schemaVersion":"phase5-supplement-evaluation-v1","evidenceClass":evidence_class,"inputSha256":{k:sha(v) for k,v in input_paths},"freezeSha256":frozen_hashes,"accounting":accounting,"note":"Synthetic fixture only; never report its generated labels or metrics as human evaluation." if a.synthetic_fixture else "Human metrics are computed only for reviewed rows. Blank rows remain unreviewed; no labels are inferred."}
        if reviewed_count: result["metrics"]=summarize(rows)
    out.parent.mkdir(parents=True,exist_ok=True)
    out.write_text(json.dumps(result,indent=2,ensure_ascii=False)+"\n",encoding="utf-8")
if __name__=="__main__":main()
