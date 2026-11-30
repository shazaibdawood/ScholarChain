"""Bounded EMR-only lifecycle candidate; pinned Phase 15 Windows transport."""
from __future__ import annotations
import argparse, hashlib, importlib.util, json, os, re, shutil, sys, tempfile, time
from datetime import datetime, timezone
from pathlib import Path
HERE=Path(__file__).resolve().parent

def _load(name,path):
    sp=importlib.util.spec_from_file_location(name,path)
    if sp is None or sp.loader is None: raise RuntimeError("dependency unavailable")
    mod=importlib.util.module_from_spec(sp);sys.modules[sp.name]=mod;sp.loader.exec_module(mod);return mod
BASE=_load("phase15_runtime_stop_cli_emr_only",HERE/"runtime_stop_cli.py")
ACCOUNT=BASE.ACCOUNT;PROFILE=BASE.PROFILE;REGION=BASE.REGION
SCHEMA="scholarchain.phase15.runtime-stop.emr-only.v1";ADDRESS="aws_emr_cluster.main[0]"
TERM={"TERMINATED","TERMINATED_WITH_ERRORS"};STATES={"STARTING","BOOTSTRAPPING","RUNNING","WAITING","TERMINATING",*TERM}
MAX_CALLS=80;MAX_SECONDS=900;MAX_TAIL=300;MAX_PROJECTION=262144
class Refused(RuntimeError):
    def __init__(self,msg,report=None):super().__init__(msg);self.report=report

def _dups(pairs):
    o={}
    for k,v in pairs:
        if k in o:raise Refused("duplicate JSON key")
        o[k]=v
    return o

def _read(path,cap):
    p=Path(path)
    if not p.is_absolute() or p.is_symlink() or not p.is_file() or p.stat().st_size>cap:raise Refused("bounded absolute regular file required")
    for x in p.parents:
        if x.exists() and (x.is_symlink() or getattr(x,"is_junction",lambda:False)()):raise Refused("reparse path refused")
    raw=p.read_bytes()
    try:v=json.loads(raw.decode("utf-8"),object_pairs_hook=_dups)
    except (ValueError,UnicodeError):raise Refused("invalid JSON") from None
    if type(v) is not dict:raise Refused("JSON object required")
    return v,hashlib.sha256(raw).hexdigest()

def _hash(path):
    try:return BASE.sha_file(Path(path),10_000_000)
    except Exception as e:raise Refused("bound source/evidence file unavailable") from e

def _digest(p):
    body=dict(p);body.pop("approvalSha256",None)
    return hashlib.sha256(json.dumps(body,sort_keys=True,separators=(",",":")).encode()).hexdigest()

def _exact(x,keys,label):
    if type(x) is not dict or set(x)!=set(keys):raise Refused(f"{label} exact schema required")

def _safe_projection(p):
    post=p["poststate"]
    _exact(post,{"mode","projectionPath","projectionSha256","stateSha256","stateLineage","stateSerial","savedPlanSha256","resourceAddress","clusterId","verifyReceiptPath","verifyReceiptSha256"},"poststate")
    if post["resourceAddress"]!=ADDRESS or not re.fullmatch(r"j-[A-Z0-9]{8,24}",str(post["clusterId"])):raise Refused("exact approved EMR address/ID malformed")
    for k in ("projectionSha256","stateSha256","savedPlanSha256"):
        if not re.fullmatch(r"[a-f0-9]{64}",str(post[k])):raise Refused("state/plan/projection hash malformed")
    if not re.fullmatch(r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}",str(post["stateLineage"])) or type(post["stateSerial"]) is not int or post["stateSerial"]<0:raise Refused("state lineage/serial malformed")
    projection_path=Path(post["projectionPath"])
    if _hash(projection_path)!=post["projectionSha256"]:raise Refused("safe projection hash mismatch")
    projection,_=_read(projection_path,MAX_PROJECTION)
    if (projection.get("schema")!="scholarchain.terraform-state-metadata.v1" or projection.get("status")!="COMPLETE" or projection.get("resource_row_cap")!=512 or projection.get("input_sha256")!=post["stateSha256"] or projection.get("lineage")!=post["stateLineage"] or projection.get("serial")!=post["stateSerial"]):raise Refused("bounded state projection binding mismatch")
    rows=projection.get("resource_rows")
    if type(rows) is not list or len(rows)>512 or len(rows)!=projection.get("resource_rows_emitted"):raise Refused("bounded resource rows malformed")
    emr=[r for r in rows if type(r) is dict and r.get("address")==ADDRESS and r.get("type")=="aws_emr_cluster"]
    if len(emr)!=1 or emr[0].get("id_status")!="included" or emr[0].get("id")!=post["clusterId"]:raise Refused("approved EMR ID does not match safe poststate row")
    # The partial-apply mode needs only this exact owned row. A full verified receipt
    # is optional and provides whole-inventory evidence when available.
    if post["mode"] not in {"partial-owned-resource","verified-poststate"}:raise Refused("poststate mode unsupported")
    if post["mode"]=="verified-poststate":
        rp=Path(post["verifyReceiptPath"])
        if not re.fullmatch(r"[a-f0-9]{64}",str(post["verifyReceiptSha256"])) or _hash(rp)!=post["verifyReceiptSha256"]:raise Refused("verified poststate receipt hash mismatch")
        receipt,_=_read(rp,65536)
        _exact(receipt,{"status","stateSha256","stateLineage","stateSerial","expectedManagedResources","resourceRowsEmitted","projectionPath"},"verify receipt")
        if receipt.get("status")!="POSTSTATE_INVENTORY_VERIFIED" or receipt.get("stateSha256")!=post["stateSha256"] or receipt.get("stateLineage")!=post["stateLineage"] or receipt.get("stateSerial")!=post["stateSerial"] or receipt.get("projectionPath")!=str(projection_path):raise Refused("verified receipt does not bind this projection")
    elif post["verifyReceiptPath"] is not None or post["verifyReceiptSha256"] is not None:raise Refused("partial apply must not claim a whole-inventory receipt")
    return projection_path

def validate_request(p,approved_hash):
    required={"schema","approvalStatus","approvalSha256","expiresUtc","account","profile","region","principalArn","principalUserId","runtimeBindings","sourceBindings","poststate","ownershipTags","stepIds","clusterTerminationApproved","terminationProtectionChangeApproved","creationWindowUtc"}
    _exact(p,required,"request")
    if p["schema"]!=SCHEMA or p["approvalStatus"]!="HUMAN_APPROVED_EXACT_SCOPE" or p["approvalSha256"]!=approved_hash or _digest(p)!=approved_hash:raise Refused("exact human-approved request digest/status required")
    if (p["account"],p["profile"],p["region"])!=(ACCOUNT,PROFILE,REGION):raise Refused("account/profile/Ohio mismatch")
    if not isinstance(p["principalArn"],str) or not p["principalArn"].startswith(f"arn:aws:sts::{ACCOUNT}:") or not isinstance(p["principalUserId"],str) or not p["principalUserId"]:raise Refused("exact principal binding malformed")
    expiry=BASE.utc(p["expiresUtc"])
    if datetime.now(timezone.utc)>=expiry:raise Refused("approval expired")
    window=p["creationWindowUtc"]
    _exact(window,{"start","end"},"creation window")
    start=BASE.utc(window["start"]);end=BASE.utc(window["end"])
    if start>=end or (end-start).total_seconds()>86400:raise Refused("approved cluster creation window invalid")
    tags=p["ownershipTags"]
    if type(tags) is not dict or not tags or len(tags)>16 or any(not isinstance(k,str) or not k or not isinstance(v,str) or not v for k,v in tags.items()):raise Refused("exact ownership tag set required")
    ids=p["stepIds"]
    if type(ids) is not list or len(ids)>100 or len(set(ids))!=len(ids) or any(not re.fullmatch(r"s-[A-Z0-9]{8,24}",str(x)) for x in ids):raise Refused("finite approved step IDs malformed")
    if type(p["terminationProtectionChangeApproved"]) is not bool:raise Refused("termination-protection decision must be explicit")
    if p["clusterTerminationApproved"] is not True:raise Refused("exact owned-cluster termination must be separately approved")
    rb=p["runtimeBindings"]
    rk={"windowsBoundedCommandPath","windowsBoundedCommandSha256","windowsRuntimeContextPath","windowsRuntimeContextSha256","awsCliPath","awsCliSha256","phase6BoundWatchdogPath","phase6BoundWatchdogSha256","phase6WatchdogPath","phase6WatchdogSha256","phase6AccountCleanupPath","phase6AccountCleanupSha256"}
    _exact(rb,rk,"runtime bindings")
    for pk,hk in (("windowsBoundedCommandPath","windowsBoundedCommandSha256"),("windowsRuntimeContextPath","windowsRuntimeContextSha256"),("awsCliPath","awsCliSha256"),("phase6BoundWatchdogPath","phase6BoundWatchdogSha256"),("phase6WatchdogPath","phase6WatchdogSha256"),("phase6AccountCleanupPath","phase6AccountCleanupSha256")):
        if _hash(rb[pk])!=rb[hk] or not re.fullmatch(r"[a-f0-9]{64}",str(rb[hk])):raise Refused("pinned runtime helper hash mismatch")
    sb=p["sourceBindings"]
    _exact(sb,{"candidateCliPath","candidateCliSha256","baseCliPath","baseCliSha256","runtimeCorePath","runtimeCoreSha256","stateMetadataProjectorPath","stateMetadataProjectorSha256","poststateVerifierPath","poststateVerifierSha256"},"source bindings")
    expected={"candidateCliPath":Path(__file__).resolve(),"baseCliPath":HERE/"runtime_stop_cli.py","runtimeCorePath":HERE/"runtime_stop.py"}
    for pk,hk in (("candidateCliPath","candidateCliSha256"),("baseCliPath","baseCliSha256"),("runtimeCorePath","runtimeCoreSha256")):
        if Path(sb[pk]).resolve()!=expected[pk].resolve() or not re.fullmatch(r"[a-f0-9]{64}",str(sb[hk])) or _hash(sb[pk])!=sb[hk]:raise Refused("approved lifecycle source hash/path mismatch")
    for pk,hk in (("stateMetadataProjectorPath","stateMetadataProjectorSha256"),("poststateVerifierPath","poststateVerifierSha256")):
        if not Path(sb[pk]).is_absolute() or not re.fullmatch(r"[a-f0-9]{64}",str(sb[hk])) or _hash(sb[pk])!=sb[hk]:raise Refused("approved poststate producer source hash mismatch")
    projection=_safe_projection(p)
    return expiry,(BASE.utc(window["start"]),BASE.utc(window["end"])),projection

def run_cli(a,call=None,clock=time.monotonic,sleeper=time.sleep):
    request_path=Path(a.request);p,request_hash=BASE.strict_json(request_path,65536)
    expiry,window,projection=validate_request(p,a.approval_sha256)
    if not a.execute:return {"mode":"validate-only","awsCalls":0,"account":ACCOUNT,"profile":PROFILE,"region":REGION,"clusterId":p["poststate"]["clusterId"],"resourcesBound":True,"poststateMode":p["poststate"]["mode"]}
    if call is None and os.name!="nt":raise Refused("pinned native execution is Windows-only")
    started=clock();deadline=started+MAX_SECONDS;calls=0;mutation_attempts=0;ops=[];temp=None;output_bytes=0
    if call is None:
        temp=Path(tempfile.mkdtemp(prefix="phase15-emr-only-"));call=BASE.NativeRunner(temp,deadline,p["runtimeBindings"],clock)
    def summarize(op,response):
        observed_at=datetime.now(timezone.utc).isoformat().replace("+00:00","Z")
        if op=="sts get-caller-identity":
            return {"observedAtUtc":observed_at,"account":response.get("Account"),"arn":response.get("Arn"),"userId":response.get("UserId")}
        if op=="emr describe-cluster":
            c=response.get("Cluster",{});status=c.get("Status",{});timeline=status.get("Timeline",{})
            raw_tags=c.get("Tags",[]);tag_map={x.get("Key"):x.get("Value") for x in raw_tags if type(x) is dict and isinstance(x.get("Key"),str) and isinstance(x.get("Value"),str)}
            tag_keys=[x.get("Key") for x in raw_tags if type(x) is dict]
            tag_matches={k:tag_map.get(k)==v for k,v in p["ownershipTags"].items()}
            tag_shape_valid=type(raw_tags) is list and len(tag_keys)==len(raw_tags) and len(set(tag_keys))==len(tag_keys)
            return {"observedAtUtc":observed_at,"clusterId":c.get("Id"),"clusterArn":c.get("ClusterArn"),"name":c.get("Name"),"state":status.get("State"),"creationDateTime":timeline.get("CreationDateTime"),"terminationProtected":c.get("TerminationProtected"),"ownershipTagsMatch":tag_shape_valid and tag_matches=={k:True for k in p["ownershipTags"]} and len(raw_tags)==len(p["ownershipTags"]),"ownershipTagMatches":tag_matches,"observedTagCount":len(raw_tags) if isinstance(raw_tags,list) else None,"tagShapeValid":tag_shape_valid}
        if op=="emr list-steps":
            if type(response) is not dict:return {"observedAtUtc":observed_at,"responseShapeValid":False,"stepCount":None,"steps":[],"markerPresent":False,"nextTokenPresent":False}
            rows=response.get("Steps",[]);valid_rows=type(rows) is list
            safe_rows=[]
            if valid_rows:
                for r in rows[:100]:
                    if type(r) is not dict:
                        safe_rows.append({"stepId":"invalid","state":"unknown"});continue
                    sid=r.get("Id");status=r.get("Status")
                    safe_id=sid if isinstance(sid,str) and re.fullmatch(r"s-[A-Z0-9]{8,24}",sid) else "invalid"
                    state=status.get("State") if type(status) is dict else None
                    safe_state=state if state in {"PENDING","RUNNING","CANCEL_PENDING","CANCELLED","COMPLETED","FAILED","INTERRUPTED"} else "unknown"
                    safe_rows.append({"stepId":safe_id,"state":safe_state})
            return {"observedAtUtc":observed_at,"responseShapeValid":valid_rows,"steps":safe_rows,"stepCount":len(rows) if valid_rows else None,"markerPresent":bool(response.get("Marker")),"nextTokenPresent":bool(response.get("NextToken"))}
        if op=="emr cancel-steps":
            if type(response) is not dict:return {"observedAtUtc":observed_at,"responseShapeValid":False,"cancelResults":[],"resultCount":None}
            rows=response.get("CancelStepsInfoList",[]);valid=type(rows) is list
            safe_rows=[]
            if valid:
                for r in rows[:10]:
                    if type(r) is dict:safe_rows.append({"stepId":r.get("StepId") if isinstance(r.get("StepId"),str) and re.fullmatch(r"s-[A-Z0-9]{8,24}",r["StepId"]) else "invalid","status":r.get("Status") if r.get("Status") in {"SUBMITTED","IN_PROGRESS","FAILED"} else "unknown"})
                    else:safe_rows.append({"stepId":"invalid","status":"unknown"})
            return {"observedAtUtc":observed_at,"responseShapeValid":valid,"cancelResults":safe_rows,"resultCount":len(rows) if valid else None}
        if op=="emr modify-cluster-attributes":return {"observedAtUtc":observed_at,"responseShapeValid":type(response) is dict,"clusterIdMatchesApproved":type(response) is dict and response.get("ClusterId")==p["poststate"]["clusterId"],"terminationProtectionChangeRequested":True}
        if op=="emr terminate-clusters":
            if type(response) is not dict:return {"observedAtUtc":observed_at,"responseShapeValid":False,"terminationRequests":[],"emptyResponse":False}
            # TerminateJobFlows returns HTTP 200 with an empty body by contract.
            # AWS CLI may represent that as {}. Clusters is optional; if supplied,
            # validate and retain only bounded exact-ID/status summaries.
            rows=response.get("Clusters")
            valid=rows is None or type(rows) is list
            requests=[{"clusterIdMatchesApproved":x.get("Id")==p["poststate"]["clusterId"],"status":x.get("Status") if x.get("Status") in {"TERMINATING","TERMINATED","TERMINATED_WITH_ERRORS"} else "unknown"} for x in rows[:5] if type(x) is dict] if type(rows) is list else []
            return {"observedAtUtc":observed_at,"responseShapeValid":valid,"emptyResponse":not response,"terminationRequests":requests}
        return {"observedAtUtc":observed_at,"responseType":type(response).__name__}
    def recheck():
        if _hash(request_path)!=request_hash or _digest(p)!=a.approval_sha256:raise Refused("approved request changed before mutation")
        for pk,hk in (("candidateCliPath","candidateCliSha256"),("baseCliPath","baseCliSha256"),("runtimeCorePath","runtimeCoreSha256")):
            if _hash(p["sourceBindings"][pk])!=p["sourceBindings"][hk]:raise Refused("approved lifecycle source changed before mutation")
        for pk,hk in (("stateMetadataProjectorPath","stateMetadataProjectorSha256"),("poststateVerifierPath","poststateVerifierSha256")):
            if _hash(p["sourceBindings"][pk])!=p["sourceBindings"][hk]:raise Refused("approved poststate producer source changed before mutation")
        for pk,hk in (("windowsBoundedCommandPath","windowsBoundedCommandSha256"),("windowsRuntimeContextPath","windowsRuntimeContextSha256"),("awsCliPath","awsCliSha256"),("phase6BoundWatchdogPath","phase6BoundWatchdogSha256"),("phase6WatchdogPath","phase6WatchdogSha256"),("phase6AccountCleanupPath","phase6AccountCleanupSha256")):
            if _hash(p["runtimeBindings"][pk])!=p["runtimeBindings"][hk]:raise Refused("pinned runtime helper changed before mutation")
        if _hash(p["poststate"]["projectionPath"])!=p["poststate"]["projectionSha256"]:raise Refused("safe poststate projection changed before mutation")
        if p["poststate"]["verifyReceiptPath"] is not None and _hash(p["poststate"]["verifyReceiptPath"])!=p["poststate"]["verifyReceiptSha256"]:raise Refused("verified receipt changed before mutation")
    def invoke(op,*args,mutation=False,best_effort=False):
        nonlocal calls,mutation_attempts,output_bytes
        if calls>=MAX_CALLS or clock()-started>=MAX_SECONDS:raise Refused("fixed deadline/call budget exhausted",{"status":"partial-or-unknown","complete":False,"operations":ops,"calls":calls})
        if mutation:
            if datetime.now(timezone.utc)>=expiry:raise Refused("approval expired before mutation",{"status":"partial-or-unknown","complete":False,"operations":ops,"calls":calls})
            recheck()
        calls+=1
        if mutation:mutation_attempts+=1
        try:r=call(BASE.argv(op,*args,aws_path=Path(p["runtimeBindings"]["awsCliPath"])))
        except Exception as e:
            code=getattr(e,"code",None)
            failure={"sequence":calls,"observedAtUtc":datetime.now(timezone.utc).isoformat().replace("+00:00","Z"),"operation":op,"outcome":"service-rejected-no-retry" if isinstance(e,BASE.AwsCliFailure) else "unknown-no-retry","failureType":type(e).__name__}
            if isinstance(code,str) and re.fullmatch(r"[A-Za-z][A-Za-z0-9.]{0,80}",code):failure["failureCode"]=code
            if "Job Object cleanup reported uncertain" in str(e):failure["transportContainmentUncertain"]=True
            ops.append(failure)
            if best_effort:return None
            raise Refused(f"{op} failed or outcome uncertain; no retry",{"status":"partial-or-unknown","complete":False,"operations":ops,"calls":calls}) from e
        try:safe=summarize(op,r);output_bytes+=len(json.dumps(safe,separators=(",",":")).encode())
        except Exception as e:
            ops.append({"sequence":calls,"observedAtUtc":datetime.now(timezone.utc).isoformat().replace("+00:00","Z"),"operation":op,"outcome":"response-shape-unrecognized","failureType":type(e).__name__})
            raise Refused("AWS response shape cannot be safely projected",{"status":"partial-or-unknown","complete":False,"operations":ops,"calls":calls}) from None
        if output_bytes>MAX_PROJECTION:
            ops.append({"sequence":calls,"operation":op,"outcome":"safe-summary-budget-exceeded"})
            raise Refused("aggregate response budget exhausted",{"status":"partial-or-unknown","complete":False,"operations":ops,"calls":calls})
        ops.append({"sequence":calls,"operation":op,"outcome":"observed","result":safe})
        return r
    try:
        ident=invoke("sts get-caller-identity")
        if (ident.get("Account"),ident.get("Arn"),ident.get("UserId"))!=(ACCOUNT,p["principalArn"],p["principalUserId"]):raise Refused("fresh caller identity mismatch; no mutation")
        cluster_id=p["poststate"]["clusterId"]
        desc=invoke("emr describe-cluster","--cluster-id",cluster_id).get("Cluster",{})
        if desc.get("Id")!=cluster_id:raise Refused("DescribeCluster ID differs from approved safe projection")
        if desc.get("ClusterArn")!=f"arn:aws:elasticmapreduce:{REGION}:{ACCOUNT}:cluster/{cluster_id}":raise Refused("DescribeCluster account/Region ARN mismatch")
        ctime=desc.get("Status",{}).get("Timeline",{}).get("CreationDateTime")
        try:created=BASE.utc(ctime)
        except Exception:raise Refused("cluster creation timestamp missing/invalid") from None
        if not window[0]<=created<=window[1]:raise Refused("cluster creation time outside approved attempt window")
        observed_tags={row.get("Key"):row.get("Value") for row in desc.get("Tags",[]) if type(row) is dict}
        if observed_tags!=p["ownershipTags"]:raise Refused("DescribeCluster ownership tags mismatch")
        state=desc.get("Status",{}).get("State");protection=desc.get("TerminationProtected")
        if state not in STATES or type(protection) is not bool:raise Refused("cluster state/protection unrecognized")
        if protection and state not in TERM and state!="TERMINATING" and not p["terminationProtectionChangeApproved"]:raise Refused("termination protection disable not separately approved; no mutation")
        listed=invoke("emr list-steps","--cluster-id",cluster_id,"--step-states","PENDING","RUNNING","CANCEL_PENDING","CANCELLED","COMPLETED","FAILED","INTERRUPTED",best_effort=True)
        # Step enumeration is useful for best-effort cancellation but is not a
        # precondition to the separately approved exact-cluster termination.
        cancel_issues=[];observed={};listing_complete=False;cancelable_steps=[]
        if listed is None:
            cancel_issues.append("step-list-call-unconfirmed")
        elif type(listed) is not dict or listed.get("Marker") or listed.get("NextToken"):
            cancel_issues.append("step-list-continuation-or-shape-unconfirmed")
        else:
            rows=listed.get("Steps")
            if type(rows) is not list or len(rows)>100:
                cancel_issues.append("step-list-size-or-shape-unconfirmed")
            else:
                valid=True
                for row in rows:
                    if type(row) is not dict or not re.fullmatch(r"s-[A-Z0-9]{8,24}",str(row.get("Id"))) or type(row.get("Status")) is not dict or row["Status"].get("State") not in {"PENDING","RUNNING","CANCEL_PENDING","CANCELLED","COMPLETED","FAILED","INTERRUPTED"} or row["Id"] in observed:
                        valid=False;break
                    observed[row["Id"]]=row["Status"]["State"]
                if not valid:
                    observed.clear();cancel_issues.append("step-list-row-unconfirmed")
                else:
                    listing_complete=True;approved=set(p["stepIds"])
                    missing=approved-set(observed)
                    if missing:cancel_issues.append("approved-steps-not-in-list:"+str(len(missing)))
                    unapproved_active={sid for sid,s in observed.items() if s in {"PENDING","RUNNING"}}-approved
                    if unapproved_active:cancel_issues.append("unapproved-active-step-count:"+str(len(unapproved_active)))
                    cancelable_steps=sorted(sid for sid in approved if observed.get(sid) in {"PENDING","RUNNING"})
        # Ownership/hash/identity checks have completed. Only exact IDs from a
        # complete list can be cancelled; cluster termination remains approved
        # independently even when step enumeration cannot be trusted.
        for sid in cancelable_steps:
                cancellation=invoke("emr cancel-steps","--cluster-id",cluster_id,"--step-ids",sid,"--step-cancellation-option","SEND_INTERRUPT",mutation=True,best_effort=True)
                accepted=False
                if cancellation is not None:
                    rows=cancellation.get("CancelStepsInfoList",[])
                    matching=[x for x in rows if type(x) is dict and x.get("StepId")==sid] if isinstance(rows,list) else []
                    accepted=(len(matching)==1 and matching[0].get("Status") in {"SUBMITTED","IN_PROGRESS"})
                    ops[-1]["outcome"]="service-accepted" if accepted else "service-rejected-or-unconfirmed"
                    ops[-1]["result"]["approvedStepIdMatched"]=len(matching)==1
                    ops[-1]["result"]["cancelStatus"]=matching[0].get("Status") if len(matching)==1 else None
                if not accepted:cancel_issues.append("cancel-unconfirmed:"+sid)
        termination_response="not-requested"
        if state in TERM:final=state
        else:
            # One shared bounded tail covers protection readback and asynchronous
            # termination. Never issue a second Modify or Terminate request.
            tail=min(deadline,clock()+MAX_TAIL)
            if protection:
                invoke("emr modify-cluster-attributes","--cluster-id",cluster_id,"--no-termination-protected",mutation=True,best_effort=True)
                protection_cleared=False
                while clock()<tail:
                    detail=invoke("emr describe-cluster","--cluster-id",cluster_id).get("Cluster",{})
                    if detail.get("Id")!=cluster_id:raise Refused("protection readback cluster mismatch")
                    check_state=detail.get("Status",{}).get("State");check_protection=detail.get("TerminationProtected")
                    if check_state not in STATES or type(check_protection) is not bool:raise Refused("protection readback state/protection unexpected")
                    if not check_protection:
                        state=check_state;protection_cleared=True;break
                    sleeper(min(15,max(0,tail-clock())))
                if not protection_cleared:raise Refused("termination protection readback deadline expired",{"status":"partial-or-unknown","complete":False,"operations":ops,"calls":calls})
            if state!="TERMINATING":
                termination_response=invoke("emr terminate-clusters","--cluster-ids",cluster_id,mutation=True,best_effort=True)
            terminal_observed=False
            while clock()<tail:
                detail=invoke("emr describe-cluster","--cluster-id",cluster_id).get("Cluster",{})
                if detail.get("Id")!=cluster_id:raise Refused("terminal readback cluster mismatch")
                final=detail.get("Status",{}).get("State")
                if final in TERM:terminal_observed=True;break
                if final not in {"STARTING","BOOTSTRAPPING","RUNNING","WAITING","TERMINATING"}:raise Refused("terminal readback state unexpected")
                sleeper(min(15,max(0,tail-clock())))
            if not terminal_observed:raise Refused("terminal tail deadline expired",{"status":"partial-or-unknown","complete":False,"operations":ops,"calls":calls})
            if termination_response is None:
                for record in reversed(ops):
                    if record.get("operation")=="emr terminate-clusters":record["terminalReadbackConfirmed"]=True;break
        status="terminated-with-errors" if final=="TERMINATED_WITH_ERRORS" else "terminated-with-cancellation-issues" if cancel_issues else "terminated"
        return {"status":status,"complete":True,"clusterId":cluster_id,"state":final,"calls":calls,"mutationAttempts":mutation_attempts,"neptuneCalls":0,"ecsCalls":0,"operations":ops,"cancellationIssues":cancel_issues,"stepListingComplete":listing_complete,"poststateMode":p["poststate"]["mode"],"approvedScope":{"approvalSha256":p["approvalSha256"],"savedPlanSha256":p["poststate"]["savedPlanSha256"],"stateSha256":p["poststate"]["stateSha256"],"stateLineage":p["poststate"]["stateLineage"],"resourceAddress":ADDRESS,"clusterId":cluster_id,"stepIds":p["stepIds"],"clusterTerminationApproved":p["clusterTerminationApproved"],"terminationProtectionChangeApproved":p["terminationProtectionChangeApproved"],"creationWindowUtc":p["creationWindowUtc"],"ownershipTags":p["ownershipTags"]}}
    except Refused as e:
        if e.report is None:e.report={"status":"partial-or-unknown" if mutation_attempts else "refused-before-mutation","complete":False,"operations":ops,"calls":calls}
        if type(e.report) is dict:e.report.setdefault("mutationAttempts",mutation_attempts)
        raise
    except Exception as e:
        report={"status":"partial-or-unknown" if mutation_attempts else "refused-before-mutation","complete":False,"operations":ops,"calls":calls,"mutationAttempts":mutation_attempts,"failureType":type(e).__name__}
        raise Refused("bounded lifecycle execution failed",report) from None
    finally:
        if temp is not None:
            try:shutil.rmtree(temp,ignore_errors=False)
            except Exception as e:
                report={"status":"partial-or-unknown" if mutation_attempts else "refused-before-mutation","complete":False,"operations":ops,"calls":calls,"mutationAttempts":mutation_attempts,"cleanupFailureType":type(e).__name__}
                raise Refused("native transport cleanup outcome uncertain",report) from None

def _check_new_receipt(path):
    p=Path(path)
    if not p.is_absolute() or p.exists() or p.is_symlink():raise Refused("receipt must be an absolute new path")
    for parent in p.parents:
        if parent.exists() and (parent.is_symlink() or getattr(parent,"is_junction",lambda:False)()):raise Refused("receipt reparse path refused")
    return p

def main(argv=None):
    ap=argparse.ArgumentParser(description=__doc__);ap.add_argument("--request",required=True);ap.add_argument("--approval-sha256",required=True);ap.add_argument("--execute",action="store_true");ap.add_argument("--receipt",required=True);a=ap.parse_args(argv);r=Path(a.receipt)
    try:
        r=_check_new_receipt(r)
        result=run_cli(a);code=0 if result.get("mode")=="validate-only" or result.get("complete") is True else 2
    except Exception as e:
        report=getattr(e,"report",None)
        result={"status":"refused-or-partial","complete":False,"error":str(e) if isinstance(e,(Refused,BASE.Refused)) else type(e).__name__,"report":report};code=2
    raw=json.dumps(result,sort_keys=True,separators=(",",":"))+"\n"
    try:
        r=_check_new_receipt(r)
        r.parent.mkdir(parents=True,exist_ok=True)
        r=_check_new_receipt(r)
        with r.open("x",encoding="utf-8",newline="\n") as f:f.write(raw);f.flush();os.fsync(f.fileno())
    except (OSError,Refused) as e:
        report=result.get("report") or result
        operations=report.get("operations",[]) if type(report) is dict else []
        observed_mutation_count=report.get("mutationAttempts",0) if type(report) is dict and type(report.get("mutationAttempts")) is int else 0
        possible_mutation=observed_mutation_count>0 or any(type(row) is dict and row.get("operation") in {"emr cancel-steps","emr modify-cluster-attributes","emr terminate-clusters"} for row in operations)
        failed={"status":"receipt-write-failed","complete":False,"receiptPersisted":False,"controlOutcomeMayBeUncertain":possible_mutation,"mutationAttempts":observed_mutation_count,"writeFailureType":type(e).__name__,"previousResult":result}
        print(json.dumps(failed,sort_keys=True,separators=(",",":")),file=sys.stderr)
        return 3
    print(raw,end="",file=sys.stdout if code==0 else sys.stderr);return code
if __name__=="__main__":raise SystemExit(main())
