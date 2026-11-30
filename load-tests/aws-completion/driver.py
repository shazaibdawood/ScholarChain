"""Deadline-contained HTTPS load driver; operational CLI is unconditionally disabled."""
from __future__ import annotations
import argparse, hashlib, json, os, re
from datetime import datetime, timezone
from urllib.parse import urlsplit

MAX_REQUESTS=10000; MAX_CONCURRENCY=100; MAX_BODY_BYTES=1024*1024; MAX_RESPONSE_BYTES=2*1024*1024
MAX_DEADLINE_SECONDS=900; MAX_TIMEOUT_SECONDS=60; RAW_LIMIT=64*1024; SHUTDOWN_TAIL_SECONDS=.5
IDENTITY_RE=re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$")
class Refused(RuntimeError): pass
def utc_now(): return datetime.now(timezone.utc).isoformat().replace("+00:00","Z")
def sha(data): return hashlib.sha256(data).hexdigest()

from contained import HttpTransport, FakeTransport, ContainmentFailure

def _json_finite(obj):
    if isinstance(obj,float) and not __import__("math").isfinite(obj): return False
    if isinstance(obj,dict): return all(isinstance(k,str) and _json_finite(v) for k,v in obj.items())
    if isinstance(obj,(list,tuple)): return all(_json_finite(v) for v in obj)
    return True

def run(plan, *, transport=None, token=None):
    required={"run_id","scenario_id","mode","base_url","request_body","requests","concurrency","concurrency_levels","deadline_seconds","response_limit_bytes","input_sha256","source_sha256","api_contract","evidence_dir"}
    if not required.issubset(plan) or set(plan)-required-{"trusted_root"}: raise ValueError("plan fields do not match closed driver contract")
    if "trusted_root" in plan and (not isinstance(plan["trusted_root"], str) or not os.path.isabs(plan["trusted_root"])): raise ValueError("absolute trusted_root required")
    for k in ("run_id","scenario_id"):
        if not isinstance(plan[k],str) or not IDENTITY_RE.fullmatch(plan[k]): raise ValueError("invalid bounded plan identity")
    if not isinstance(plan["mode"],str) or not plan["mode"].strip() or not isinstance(plan["base_url"],str): raise ValueError("required plan identity missing")
    if plan["mode"] not in ("graph-only","vector-only","fused"): raise ValueError("unsupported retrieval mode")
    parts=urlsplit(plan["base_url"])
    try: port=parts.port
    except ValueError: raise ValueError("invalid endpoint port")
    if parts.scheme!="https" or not parts.hostname or parts.username or parts.password or parts.query or parts.fragment or parts.path not in ("", "/") or (port is not None and not 1<=port<=65535): raise ValueError("HTTPS origin required")
    n,c,d,lim=plan["requests"],plan["concurrency"],plan["deadline_seconds"],plan["response_limit_bytes"]
    if isinstance(n,bool) or not isinstance(n,int) or not 1<=n<=MAX_REQUESTS: raise ValueError("request count out of bounds")
    levels=plan["concurrency_levels"]
    if (not isinstance(levels,list) or len(levels)!=4 or any(isinstance(x,bool) or not isinstance(x,int) or not 1<=x<=MAX_CONCURRENCY for x in levels)
            or levels!=sorted(set(levels))): raise ValueError("concurrency_levels must be four distinct sorted positive integers within bounds")
    if isinstance(c,bool) or not isinstance(c,int) or c not in levels or c>n: raise ValueError("selected concurrency must be a configured level no greater than requests")
    if isinstance(d,bool) or not isinstance(d,(int,float)) or not 1<=d<=MAX_DEADLINE_SECONDS or isinstance(lim,bool) or not isinstance(lim,int) or not 1<=lim<=MAX_RESPONSE_BYTES: raise ValueError("deadline/response bound invalid")
    for key in ("input_sha256","source_sha256"):
        if not isinstance(plan[key],str) or not re.fullmatch(r"[0-9a-f]{64}",plan[key]): raise ValueError("invalid source hash")
    contract=plan["api_contract"]
    if not isinstance(contract,dict) or contract.get("path") not in ("/v1/query","/v1/queries") or not isinstance(contract.get("schema"),dict): raise ValueError("ProductionRoleApplication ApiContract path/schema required")
    request_body=plan["request_body"]
    api_fields={"question","constraints","analysis","retrieval","output","mode"}
    if not isinstance(request_body,dict) or not set(request_body).issubset(api_fields) or not {"question","constraints","analysis","retrieval","output"}.issubset(request_body): raise ValueError("request body does not match ApiContract")
    payload=dict(request_body)
    if "mode" in payload and payload["mode"] not in ("synchronous","asynchronous"): raise ValueError("ApiContract mode must be synchronous or asynchronous")
    payload.setdefault("mode","synchronous")
    _validate_api_payload(payload)
    if not _json_finite(payload): raise ValueError("request contains nonfinite values")
    body=json.dumps(payload,separators=(",",":"),ensure_ascii=False,allow_nan=False).encode()
    if len(body)>MAX_BODY_BYTES or not isinstance(token,str) or not token.strip() or "\n" in token or "\r" in token: raise ValueError("body bound or secure token requirement failed")
    if sha(_canonical_input(plan))!=plan["input_sha256"]: raise ValueError("input_sha256 does not bind canonical request input")
    from contained import execute
    return execute(plan, transport or HttpTransport(), token, body, parts._replace(path=contract["path"]).geturl(), _canonical_input(plan), utc_now)

def _canonical_input(plan):
    bound={k:plan[k] for k in ("scenario_id","mode","base_url","request_body","requests","concurrency","concurrency_levels","deadline_seconds","response_limit_bytes","source_sha256","api_contract")}
    return json.dumps(bound,sort_keys=True,separators=(",",":"),ensure_ascii=False,allow_nan=False).encode()

def _validate_api_payload(p):
    def obj(v, allowed, required, label):
        if not isinstance(v,dict) or set(v)-allowed or required-set(v): raise ValueError(label+" shape invalid")
    def integer(v,lo,hi): return isinstance(v,int) and not isinstance(v,bool) and lo<=v<=hi
    if not isinstance(p["question"],str) or len(p["question"])>16384 or not p["question"].strip() or "\x00" in p["question"]: raise ValueError("question invalid")
    c=p["constraints"]; obj(c,{"yearFrom","yearTo","topics","institutions","venues"},set(),"constraints")
    if ("yearFrom" in c)!=("yearTo" in c): raise ValueError("year bounds must be paired")
    if "yearFrom" in c and (not integer(c["yearFrom"],-2147483648,3000) or not integer(c["yearTo"],-2147483648,3000) or c["yearFrom"]>c["yearTo"]): raise ValueError("year range invalid")
    for k in ("topics","institutions","venues"):
        if k in c and (not isinstance(c[k],list) or len(c[k])>16 or any(not isinstance(x,str) or not x.strip() or len(x)>256 or any(ord(ch)<32 for ch in x) for x in c[k])): raise ValueError(k+" invalid")
    a=p["analysis"]; obj(a,{"rankingMetric","includeTeamSize","includeBridgeMetrics","includeCommunities","includePaths"},{"includeTeamSize","includeBridgeMetrics","includeCommunities","includePaths"},"analysis")
    if "rankingMetric" in a and a["rankingMetric"] is not None and (not isinstance(a["rankingMetric"],str) or a["rankingMetric"] not in ("PUBLICATION_COUNT","DISTINCT_COAUTHOR_COUNT","TOTAL_COAUTHOR_OCCURRENCES","AVERAGE_COAUTHORS_PER_PAPER","MAXIMUM_COAUTHORS_ON_ONE_PAPER","MAXIMUM_TEAM_SIZE","AVERAGE_TEAM_SIZE","WEIGHTED_DEGREE","COMPONENT_SIZE","BRIDGE_SCORE","CORENESS")): raise ValueError("rankingMetric invalid")
    if any(not isinstance(a[k],bool) for k in ("includeTeamSize","includeBridgeMetrics","includeCommunities","includePaths")): raise ValueError("analysis flags invalid")
    r=p["retrieval"]; obj(r,{"graphLimit","vectorLimit","maxPathDepth"},{"graphLimit","vectorLimit","maxPathDepth"},"retrieval")
    if not integer(r["graphLimit"],1,100) or not integer(r["vectorLimit"],1,100) or not integer(r["maxPathDepth"],1,32): raise ValueError("retrieval limits exceed runtime bounds")
    o=p["output"]; obj(o,{"includeEvidence","includeScores","includeUncertainty"},{"includeEvidence","includeScores","includeUncertainty"},"output")
    if any(not isinstance(o[k],bool) for k in o): raise ValueError("output flags invalid")
    if o["includeScores"]: raise ValueError("includeScores is rejected by runtime contract")
    if a["includeTeamSize"] and a.get("rankingMetric") not in ("MAXIMUM_TEAM_SIZE","AVERAGE_TEAM_SIZE"): raise ValueError("team size output requires its ranking metric")
    if a["includeBridgeMetrics"] and a.get("rankingMetric")!="BRIDGE_SCORE": raise ValueError("bridge output requires BRIDGE_SCORE")

def operational_main(argv=None):
    parser=argparse.ArgumentParser(description="HTTP load execution is default-off"); parser.add_argument("--activate",action="store_true"); parser.parse_args(argv)
    raise Refused("HTTP load execution is unconditionally disabled in this local package")
if __name__=="__main__":
    try: operational_main()
    except Refused as exc: raise SystemExit(f"REFUSED: {exc}")
