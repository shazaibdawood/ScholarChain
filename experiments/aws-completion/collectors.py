"""Bounded offline AWS document adapters. Collection entrypoints stay disabled."""
from __future__ import annotations
import argparse, hashlib, json, math, os, time
import subprocess, re
import os, selectors, signal
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path

MAX_SOURCE=8*1024*1024
MAX_COLLECTIONS=32
MAX_DEADLINE_SECONDS=120
SERVICES={"ecs","emr-fleets","emr-instances","sqs","cloudwatch"}
REGION_RE=re.compile(r"^[a-z]{2}(?:-gov)?-[a-z]+-\d+$")
RESOURCE_RE=re.compile(r"^[A-Za-z0-9:/._-]{1,512}$")

class Refused(RuntimeError): pass

class ExecutionFailure(RuntimeError):
    def __init__(self, kind, partial=b""):
        super().__init__(kind)
        self.kind=kind; self.partial=bytes(partial)

def canonical_hash(data: bytes) -> str: return hashlib.sha256(data).hexdigest()
def utc_now() -> str: return datetime.now(timezone.utc).isoformat().replace("+00:00","Z")

def _valid_utc(value):
    if not isinstance(value,str): raise ValueError("UTC timestamp must be a string")
    try: parsed=datetime.fromisoformat(value.replace("Z","+00:00"))
    except ValueError: raise ValueError("UTC timestamp malformed")
    if parsed.tzinfo is None or parsed.utcoffset().total_seconds()!=0: raise ValueError("UTC timestamp must be UTC")
    return parsed

def parse_cli_json(raw: bytes, *, max_bytes=MAX_SOURCE):
    if len(raw)>max_bytes: raise ValueError("source exceeds byte bound")
    obj=json.loads(raw.decode("utf-8"), parse_constant=lambda _: (_ for _ in ()).throw(ValueError("nonfinite JSON number")))
    if not isinstance(obj,dict): raise ValueError("AWS document must be an object")
    return obj

def _num(v, *, decimal_string=False):
    if decimal_string and isinstance(v,str) and v.isdigit(): v=int(v)
    if isinstance(v,bool) or not isinstance(v,(int,float)) or not math.isfinite(v) or v<0: raise ValueError("invalid native numeric field")
    return v

def _identity(service, resource_id):
    if service not in SERVICES or not isinstance(resource_id,str) or not RESOURCE_RE.fullmatch(resource_id): raise ValueError("unsupported or unbound resource")

@dataclass(frozen=True)
class Recipe:
    service: str
    region: str
    request_identity: dict
    expected_resource: str
    argv: tuple[str, ...]
    request_bytes: bytes | None = None

def command_recipe(service, *, region, resource_id=None, request_ids=(), cluster_arn=None, cluster_id=None, service_arn=None, queue_url=None, queue_arn=None, fleet_id=None, instance_id=None):
    """Closed read-only AWS CLI recipe; never executed by this module's CLI."""
    if not isinstance(region,str) or not REGION_RE.fullmatch(region): raise ValueError("invalid region")
    if service=="ecs":
        if not isinstance(cluster_arn,str) or not re.fullmatch(r"arn:(aws|aws-us-gov):ecs:"+re.escape(region)+r":\d{12}:cluster/[A-Za-z0-9_-]+",cluster_arn) or not isinstance(service_arn,str) or not re.fullmatch(r"arn:(aws|aws-us-gov):ecs:"+re.escape(region)+r":\d{12}:service/[A-Za-z0-9_-]+/[A-Za-z0-9_-]+",service_arn): raise ValueError("canonical ECS cluster and service ARNs required")
        parts=service_arn.split(":",5)[5].split("/"); cluster_name=cluster_arn.rsplit("/",1)[1]
        if parts[1]!=cluster_name or service_arn.split(":")[4]!=cluster_arn.split(":")[4]: raise ValueError("ECS service/cluster relationship mismatch")
        resource_id=service_arn; identity={"cluster_arn":cluster_arn,"service_arn":service_arn}; args=["ecs","describe-services","--cluster",cluster_arn,"--services",service_arn]
    elif service in ("emr-fleets","emr-instances"):
        selected=fleet_id if service=="emr-fleets" else instance_id
        if not isinstance(cluster_id,str) or not re.fullmatch(r"j-[A-Z0-9]{8,16}",cluster_id) or not isinstance(selected,str) or not re.fullmatch(r"(?:if|i)-[A-Za-z0-9-]{1,64}",selected): raise ValueError("EMR cluster and selected fleet/instance IDs required")
        resource_id=selected; identity={"cluster_id":cluster_id,"fleet_id":fleet_id} if service=="emr-fleets" else {"cluster_id":cluster_id,"instance_id":instance_id}
        args=["emr","list-instance-fleets","--cluster-id",cluster_id] if service=="emr-fleets" else ["emr","list-instances","--cluster-id",cluster_id]
        args += ["--no-paginate","--page-size","100"]
    elif service=="sqs":
        if not isinstance(queue_url,str) or not re.fullmatch(r"https://sqs\."+re.escape(region)+r"\.amazonaws\.com(?:\.cn)?/\d{12}/[A-Za-z0-9_-]{1,80}(?:\.fifo)?",queue_url): raise ValueError("canonical regional SQS queue URL required")
        url_account,url_name=queue_url.split("/")[3:5]
        if not isinstance(queue_arn,str) or not re.fullmatch(r"arn:(aws|aws-us-gov):sqs:"+re.escape(region)+r":\d{12}:[A-Za-z0-9_-]{1,80}(?:\.fifo)?",queue_arn) or queue_arn.split(":")[4]!=url_account or queue_arn.rsplit(":",1)[1]!=url_name: raise ValueError("observed queue ARN must bind requested queue name, account and region")
        resource_id=queue_arn; identity={"queue_url":queue_url,"queue_arn":queue_arn}; args=["sqs","get-queue-attributes","--queue-url",queue_url,"--attribute-names","All"]
    else:
        if not isinstance(request_ids,(list,tuple)) or not request_ids or len(request_ids)>20 or any(not isinstance(x,str) or not re.fullmatch(r"[A-Za-z0-9_-]{1,255}",x) for x in request_ids) or len(set(request_ids))!=len(request_ids): raise ValueError("closed CloudWatch query IDs required")
        raise ValueError("CloudWatch requires an exact request document; use cloudwatch_recipe")
    _identity(service,resource_id)
    return Recipe(service,region,identity,resource_id,("aws",*args,"--region",region,"--output","json","--no-cli-pager"))

def cloudwatch_recipe(*, region, resource_id, request_document):
    _identity("cloudwatch",resource_id)
    if not REGION_RE.fullmatch(region) or not isinstance(request_document,dict): raise ValueError("invalid CloudWatch request")
    raw=json.dumps(request_document,sort_keys=True,separators=(",",":"),allow_nan=False).encode()
    parsed=parse_cli_json(raw)
    queries=parsed.get("MetricDataQueries")
    if not isinstance(queries,list) or not 1<=len(queries)<=20: raise ValueError("invalid CloudWatch query shape")
    ids=[]
    for q in queries:
        if not isinstance(q,dict) or not isinstance(q.get("Id"),str) or not re.fullmatch(r"[A-Za-z0-9_-]{1,255}",q["Id"]): raise ValueError("invalid CloudWatch query ID")
        metric=q.get("MetricStat",{}).get("Metric",{}) if isinstance(q.get("MetricStat"),dict) else {}
        dims=metric.get("Dimensions") if isinstance(metric,dict) else None
        stat=q.get("MetricStat",{})
        if not isinstance(metric.get("Namespace"),str) or not re.fullmatch(r"[A-Za-z0-9_./-]{1,255}",metric["Namespace"]) or not isinstance(metric.get("MetricName"),str) or not re.fullmatch(r"[A-Za-z0-9_./-]{1,255}",metric["MetricName"]): raise ValueError("CloudWatch namespace and metric name must be bounded")
        if not isinstance(stat.get("Period"),int) or isinstance(stat.get("Period"),bool) or not 1<=stat["Period"]<=86400 or not isinstance(stat.get("Stat"),str) or not re.fullmatch(r"[A-Za-z]{1,32}",stat["Stat"]): raise ValueError("CloudWatch period/stat invalid")
        if not isinstance(dims,list) or not 1<=len(dims)<=30 or any(not isinstance(d,dict) or not isinstance(d.get("Name"),str) or not re.fullmatch(r"[A-Za-z0-9_.-]{1,255}",d["Name"]) or not isinstance(d.get("Value"),str) or not 1<=len(d["Value"])<=255 for d in dims) or len({d["Name"] for d in dims})!=len(dims) or not any(d["Value"]==resource_id for d in dims): raise ValueError("CloudWatch dimensions must be bounded and bind selected resource")
        ids.append(q["Id"])
    if len(set(ids))!=len(ids): raise ValueError("duplicate CloudWatch query ID")
    return Recipe("cloudwatch",region,{"resource_id":resource_id,"queries":queries,"request_sha256":canonical_hash(raw)},resource_id,("aws","cloudwatch","get-metric-data","--cli-input-json","file://{owned-request}","--region",region,"--output","json","--no-cli-pager"),raw)

class SubprocessExecutor:
    """Bounded shell-free subprocess adapter; caller must explicitly supply it."""
    def execute(self, argv, *, deadline, max_bytes):
        if os.name!="posix": raise Refused("process-group containment is unavailable on this platform")
        if isinstance(deadline,bool) or not isinstance(deadline,(int,float)) or not math.isfinite(deadline) or deadline<=0: raise ValueError("absolute deadline required")
        proc=subprocess.Popen(list(argv),stdin=subprocess.DEVNULL,stdout=subprocess.PIPE,stderr=subprocess.DEVNULL,shell=False,start_new_session=True)
        out=bytearray(); end=deadline
        try:
            fd=proc.stdout.fileno(); os.set_blocking(fd,False)
            with selectors.DefaultSelector() as sel:
                sel.register(fd,selectors.EVENT_READ)
                while True:
                    left=end-time.monotonic()
                    if left<=0: raise ExecutionFailure("DEADLINE",out)
                    if proc.poll() is not None:
                        try: os.killpg(proc.pid,signal.SIGKILL)
                        except ProcessLookupError: pass
                        if not sel.get_map(): break
                    for key,_ in sel.select(min(left,.1)):
                        chunk=os.read(key.fd,min(65536,max_bytes+1-len(out)))
                        if not chunk: sel.unregister(key.fd); continue
                        out.extend(chunk)
                        if len(out)>max_bytes: raise ExecutionFailure("OVERSIZE",out[:max_bytes])
                    if proc.poll() is not None and not sel.get_map(): break
            proc.wait(timeout=max(0,end-time.monotonic()))
            if proc.returncode: raise ExecutionFailure("EXECUTOR_EXIT",out)
            proc.stdout.close()
            return bytes(out)
        except BaseException as exc:
            try: os.killpg(proc.pid,signal.SIGTERM)
            except ProcessLookupError: pass
            try: proc.wait(timeout=.25)
            except subprocess.TimeoutExpired:
                try: os.killpg(proc.pid,signal.SIGKILL)
                except ProcessLookupError: pass
            try: proc.wait(timeout=1)
            except subprocess.TimeoutExpired: pass
            try: proc.stdout.close()
            except Exception: pass
            if isinstance(exc,ExecutionFailure): raise
            kind="DEADLINE" if isinstance(exc,TimeoutError) else "EXECUTOR_FAILURE"
            raise ExecutionFailure(kind,out) from None

def collect_native(recipes, *, executor, run_id, archive_dir, deadline_seconds=30, max_response_bytes=MAX_SOURCE):
    if executor is None: raise Refused("native collection requires an explicitly supplied approved executor")
    if isinstance(deadline_seconds,bool) or not isinstance(deadline_seconds,(int,float)) or not math.isfinite(deadline_seconds) or not 1<=deadline_seconds<=MAX_DEADLINE_SECONDS or isinstance(max_response_bytes,bool) or not isinstance(max_response_bytes,int) or not 1<=max_response_bytes<=MAX_SOURCE: raise ValueError("collector bounds invalid")
    start=time.monotonic(); started_utc=utc_now(); deadline=start+deadline_seconds; out=[]; dest=Path(archive_dir)
    _check_path_ancestors(dest)
    dest.mkdir(parents=True,exist_ok=True)
    if isinstance(recipes,(str,bytes)) or not isinstance(recipes,(list,tuple)) or isinstance(len(recipes),bool) or not 1<=len(recipes)<=MAX_COLLECTIONS: raise ValueError("recipe count invalid")
    if dest.exists() and (dest.is_symlink() or not dest.is_dir()): raise ValueError("archive destination must be a real directory")
    dest.mkdir(parents=True,exist_ok=True)
    failed=None; calls=0
    for recipe in recipes:
        if not isinstance(recipe,Recipe): raise ValueError("only validated Recipe objects are accepted")
        if time.monotonic()>=deadline:
            failed={"classification":"GLOBAL_DEADLINE","error_type":"TimeoutError","partial_source":None,"partial_sha256":None,"archive_failure":None,"request_binding":{"service":recipe.service,**recipe.request_identity},"request_sha256":recipe.request_identity.get("request_sha256"),"request_bytes_sha256":canonical_hash(recipe.request_bytes) if recipe.request_bytes is not None else None,"call_count":calls,"sent_status":"NOT_SENT","external_outcome":"NO_CALL","failed_utc":utc_now(),"failed_monotonic":time.monotonic()}
            break
        remaining=deadline-time.monotonic()
        argv=list(recipe.argv)
        if recipe.request_bytes is not None:
            reqname=f"request-{canonical_hash(recipe.request_bytes)}.json"; write_immutable(dest/reqname,recipe.request_bytes)
            argv=[a.replace("{owned-request}",str((dest/reqname).resolve())) for a in argv]
        call_started=time.monotonic(); call_started_utc=utc_now()
        calls+=1
        try: raw=executor.execute(argv,deadline=deadline,max_bytes=max_response_bytes)
        except BaseException as exc:
            partial=getattr(exc,"partial",b"")
            if not isinstance(partial,bytes): partial=b""
            source_name=None; source_hash=None
            if partial:
                partial=partial[:max_response_bytes]; source_hash=canonical_hash(partial); source_name=f"partial-{calls:04d}-{source_hash}.raw"
                try: write_immutable(dest/source_name,partial)
                except BaseException as archive_exc: failed_archive=f"{type(archive_exc).__name__}"
                else: failed_archive=None
            else: failed_archive=None
            failed={"classification":getattr(exc,"kind","EXECUTOR_FAILURE"),"error_type":type(exc).__name__,"partial_source":source_name,"partial_sha256":source_hash,"archive_failure":failed_archive,"request_binding":{"service":recipe.service,**recipe.request_identity},"request_sha256":recipe.request_identity.get("request_sha256"),"request_bytes_sha256":canonical_hash(recipe.request_bytes) if recipe.request_bytes is not None else None,"call_count":calls,"sent_status":"SENT","external_outcome":"UNCERTAIN","failed_utc":utc_now(),"failed_monotonic":time.monotonic()}
            break
        call_finished=time.monotonic(); call_finished_utc=utc_now()
        if not isinstance(raw,bytes) or len(raw)>max_response_bytes: raise ValueError("executor returned invalid/oversized bytes")
        try: doc=parse_cli_json(raw,max_bytes=max_response_bytes)
        except BaseException as exc:
            failed={"classification":"RESPONSE_PARSE_FAILURE","error_type":type(exc).__name__,"partial_source":None,"partial_sha256":canonical_hash(raw),"archive_failure":None,"request_binding":{"service":recipe.service,**recipe.request_identity},"request_sha256":recipe.request_identity.get("request_sha256"),"request_bytes_sha256":canonical_hash(recipe.request_bytes) if recipe.request_bytes is not None else None,"call_count":calls,"sent_status":"SENT","external_outcome":"UNCERTAIN","failed_utc":utc_now(),"failed_monotonic":time.monotonic()}
            try:
                pname=f"partial-{calls:04d}-{canonical_hash(raw)}.raw"; write_immutable(dest/pname,raw); failed["partial_source"]=pname
            except BaseException as archive_exc: failed["archive_failure"]=type(archive_exc).__name__
            break
        request={"service":recipe.service,**recipe.request_identity}
        if recipe.service.startswith("emr-") and any(k in doc for k in ("Marker","NextToken")):
            failed={"classification":"INCOMPLETE_INVENTORY_UNOBSERVED","error_type":"PaginationMarkerPresent","partial_source":None,"partial_sha256":canonical_hash(raw),"archive_failure":None,"request_binding":request,"request_sha256":None,"request_bytes_sha256":None,"call_count":calls,"sent_status":"SENT","external_outcome":"UNCERTAIN","failed_utc":utc_now(),"failed_monotonic":time.monotonic()}
            try:
                pname=f"partial-{calls:04d}-{canonical_hash(raw)}.raw"; write_immutable(dest/pname,raw); failed["partial_source"]=pname
            except BaseException as archive_exc: failed["archive_failure"]=type(archive_exc).__name__
            break
        binding={"service":recipe.service,"resource_id":recipe.expected_resource,"request_id":"validated-recipe",**recipe.request_identity}
        try:
            record=(normalize_cloudwatch(doc,request_binding=recipe.request_identity,expected_metric_ids=[q["Id"] for q in recipe.request_identity["queries"]],resource_id=recipe.expected_resource,source_bytes=raw,run_id=run_id) if recipe.service=="cloudwatch" else normalize_capacity(doc,service=recipe.service,resource_id=recipe.expected_resource,run_id=run_id,source_bytes=raw,request_binding=binding))
        except BaseException as exc:
            failed={"classification":"RESPONSE_VALIDATION_FAILURE","error_type":type(exc).__name__,"partial_source":None,"partial_sha256":canonical_hash(raw),"archive_failure":None,"request_binding":request,"request_sha256":recipe.request_identity.get("request_sha256"),"request_bytes_sha256":canonical_hash(recipe.request_bytes) if recipe.request_bytes is not None else None,"call_count":calls,"sent_status":"SENT","external_outcome":"UNCERTAIN","failed_utc":utc_now(),"failed_monotonic":time.monotonic()}
            try:
                pname=f"partial-{calls:04d}-{canonical_hash(raw)}.raw"; write_immutable(dest/pname,raw); failed["partial_source"]=pname
            except BaseException as archive_exc: failed["archive_failure"]=type(archive_exc).__name__
            break
        if recipe.service=="ecs" and record.get("resource_id")!=recipe.request_identity["service_arn"]: raise ValueError("ECS response service identity mismatch")
        name=f"{len(out):04d}-{record['source_sha256']}.raw"; write_immutable(dest/name,raw)
        out.append({"request_binding":request,"region":recipe.region,"argv":argv,"request_sha256":recipe.request_identity.get("request_sha256"),"request_bytes_sha256":canonical_hash(recipe.request_bytes) if recipe.request_bytes is not None else None,"response_sha256":canonical_hash(raw),"request_started_utc":call_started_utc,"response_received_utc":call_finished_utc,"request_started_monotonic_ms":(call_started-start)*1000,"response_received_monotonic_ms":(call_finished-start)*1000,"archive_file":name,"record":record})
    receipt={"schema":"native-collector-receipt-v1","classification":"UNVERIFIED_EXECUTOR_OUTPUT","run_id":run_id,"started_utc":started_utc,"started_monotonic":start,"results":out,"failure":failed,"call_count":calls,"finished_utc":utc_now(),"finished_monotonic":time.monotonic()}
    write_immutable(dest/"receipt.json",json.dumps(receipt,sort_keys=True,separators=(",",":"),allow_nan=False).encode())
    return receipt

def normalize_capacity(document: dict, *, service: str, resource_id: str, run_id: str,
                       source_bytes: bytes, observed_at: str|None=None, uncertainty_ms: int|None=None,
                       request_binding: dict|None=None):
    """Parse exact native response shapes; caller binds request identity explicitly."""
    _identity(service,resource_id)
    if not isinstance(run_id,str) or not run_id.strip(): raise ValueError("run identity required")
    if uncertainty_ms is not None and (isinstance(uncertainty_ms,bool) or not isinstance(uncertainty_ms,int) or uncertainty_ms<0): raise ValueError("invalid clock uncertainty")
    if observed_at is not None: _valid_utc(observed_at)
    if not isinstance(document,dict) or not isinstance(source_bytes,bytes): raise ValueError("document and raw bytes required")
    if parse_cli_json(source_bytes)!=document: raise ValueError("raw source bytes do not encode supplied document")
    rows=[]; metrics={}; state=None
    if service=="ecs":
        rows=document.get("services")
        if not isinstance(rows,list) or len(rows)!=1 or not isinstance(rows[0],dict): raise ValueError("ECS response must bind exactly one service")
        x=rows[0]
        if x.get("serviceArn")!=resource_id or not isinstance(x.get("clusterArn"),str): raise ValueError("ECS service identity/cluster missing")
        if request_binding and request_binding.get("cluster_arn") and x.get("clusterArn")!=request_binding["cluster_arn"]: raise ValueError("ECS cluster identity mismatch")
        state=x.get("status")
        metrics={"desired_tasks":_num(x["desiredCount"]),"running_tasks":_num(x["runningCount"]),"pending_tasks":_num(x["pendingCount"])}
    elif service=="emr-fleets":
        rows=document.get("InstanceFleets")
        if not isinstance(rows,list): raise ValueError("EMR fleet response shape invalid")
        rows=[x for x in rows if isinstance(x,dict) and x.get("Id")==resource_id]
        if len(rows)!=1: raise ValueError("EMR fleet identity mismatch")
        x=rows[0]; state=x.get("Status",{}).get("State") if isinstance(x.get("Status"),dict) else None
        metrics={k:_num(x[k]) for k in ("TargetOnDemandCapacity","TargetSpotCapacity","ProvisionedOnDemandCapacity","ProvisionedSpotCapacity") if k in x}
        if len(metrics)!=4: raise ValueError("EMR fleet capacity units incomplete")
        metrics["capacity_unit"]="fleet_capacity_units"
    elif service=="emr-instances":
        rows=document.get("Instances")
        if not isinstance(rows,list): raise ValueError("EMR instance response shape invalid")
        chosen=[x for x in rows if isinstance(x,dict) and x.get("Id")==resource_id]
        if len(chosen)!=1: raise ValueError("EMR instance identity mismatch")
        x=chosen[0]; status=x.get("Status")
        if not isinstance(status,dict) or not isinstance(status.get("State"),str): raise ValueError("EMR instance state missing")
        state=status["State"]; metrics={"instance_fleet_id":x.get("InstanceFleetId")}
    else:
        attrs=document.get("Attributes")
        if not isinstance(attrs,dict) or attrs.get("QueueArn")!=resource_id: raise ValueError("SQS queue identity mismatch")
        fields=("ApproximateNumberOfMessages","ApproximateNumberOfMessagesNotVisible","ApproximateNumberOfMessagesDelayed")
        metrics={k:_num(attrs[k],decimal_string=True) for k in fields if k in attrs}
        if len(metrics)!=3: raise ValueError("SQS queue metrics incomplete")
    if request_binding is not None and (not isinstance(request_binding,dict) or request_binding.get("service")!=service or request_binding.get("resource_id")!=resource_id or not request_binding.get("request_id")):
        raise ValueError("request binding mismatch")
    return {"schema":"aws-native-observation-v1","classification":"UNVERIFIED_IMPORTED_DOCUMENT","source_kind":"OFFLINE_NATIVE_SCHEMA_ADAPTER","service":service,"resource_id":resource_id,"run_id":run_id,"observed_at_utc":observed_at or utc_now(),"clock_uncertainty_ms":uncertainty_ms,"source_sha256":canonical_hash(source_bytes),"source_bytes":len(source_bytes),"state":state,"metrics":metrics,"event_status":"OBSERVED" if metrics or state else "UNOBSERVED","failures":document.get("Failures",[])}

def normalize_cloudwatch(document, *, request_binding, expected_metric_ids, resource_id, source_bytes, run_id):
    """Only bind values to an exact frozen request's metric IDs and resource."""
    if not isinstance(request_binding,dict) or request_binding.get("resource_id")!=resource_id: raise ValueError("CloudWatch request resource unbound")
    if not isinstance(source_bytes,bytes) or parse_cli_json(source_bytes)!=document: raise ValueError("raw source bytes do not encode supplied document")
    queries=request_binding.get("queries")
    if not isinstance(expected_metric_ids,(list,tuple)) or len(set(expected_metric_ids))!=len(expected_metric_ids) or not isinstance(queries,list) or len(queries)!=len(expected_metric_ids) or {q.get("Id") for q in queries if isinstance(q,dict)}!=set(expected_metric_ids): raise ValueError("CloudWatch request metric IDs mismatch")
    dims={q["Id"]:q.get("MetricStat",{}).get("Metric",{}).get("Dimensions",[]) for q in queries}
    for ident,ds in dims.items():
        if not any(d.get("Value")==resource_id for d in ds if isinstance(d,dict)): raise ValueError("CloudWatch resource dimension mismatch")
    results=document.get("MetricDataResults")
    if not isinstance(results,list): raise ValueError("CloudWatch result schema invalid")
    by={r.get("Id"):r for r in results if isinstance(r,dict)}
    if len(by)!=len(results) or not set(by).issubset(set(expected_metric_ids)): raise ValueError("CloudWatch result ID mismatch")
    out={}
    for ident in expected_metric_ids:
        r=by.get(ident)
        if not r or r.get("StatusCode")!="Complete" or r.get("Messages"): out[ident]={"status":"UNOBSERVED","values":None,"timestamps":None}; continue
        vals=r.get("Values"); stamps=r.get("Timestamps")
        if not isinstance(vals,list) or not isinstance(stamps,list) or len(vals)!=len(stamps): raise ValueError("CloudWatch values/timestamps malformed")
        for t in stamps: _valid_utc(t)
        out[ident]={"status":"OBSERVED","values":[_num(v) for v in vals],"timestamps":stamps}
    return {"schema":"aws-cloudwatch-observation-v1","classification":"UNVERIFIED_IMPORTED_DOCUMENT","resource_id":resource_id,"run_id":run_id,"source_sha256":canonical_hash(source_bytes),"metrics":out,"failures":document.get("Messages",[])}

def _read_bounded(path):
    p=Path(path)
    _check_path_ancestors(p)
    with p.open("rb") as f:
        data=f.read(MAX_SOURCE+1)
        if len(data)>MAX_SOURCE: raise ValueError("source exceeds byte bound")
        return data

def collect_from_files(paths, *, service, resource_id, run_id, archive_dir, deadline_seconds=30, max_collections=MAX_COLLECTIONS):
    _identity(service,resource_id)
    if not isinstance(paths,(list,tuple)) or isinstance(max_collections,bool) or not isinstance(max_collections,int) or not 1<=len(paths)<=MAX_COLLECTIONS or len(paths)>max_collections: raise ValueError("collection count out of bounds")
    if isinstance(deadline_seconds,bool) or not isinstance(deadline_seconds,(int,float)) or not math.isfinite(deadline_seconds) or not 1<=deadline_seconds<=MAX_DEADLINE_SECONDS: raise ValueError("deadline out of bounds")
    archive=Path(archive_dir)
    if archive.exists() and (archive.is_symlink() or not archive.is_dir()): raise ValueError("archive destination must be a real directory")
    archive.mkdir(parents=True,exist_ok=True)
    started=time.monotonic(); started_utc=utc_now(); deadline=started+deadline_seconds; records=[]; sources=[]
    for path in paths:
        if time.monotonic()>=deadline: raise TimeoutError("collection deadline elapsed")
        data=_read_bounded(path); doc=parse_cli_json(data)
        record=normalize_capacity(doc,service=service,resource_id=resource_id,run_id=run_id,source_bytes=data)
        name=f"{len(records):04d}-{record['source_sha256']}.raw"
        write_immutable(archive/name,data)
        sources.append({"archive_file":name,"sha256":record["source_sha256"],"bytes":len(data)})
        records.append(record)
    receipt={"schema":"offline-observation-receipt-v1","classification":"UNVERIFIED_IMPORT_OFFLINE","run_id":run_id,"service":service,"resource_id":resource_id,"started_utc":started_utc,"finished_utc":utc_now(),"elapsed_monotonic_ms":(time.monotonic()-started)*1000,"clock_uncertainty_ms":None,"sources":sources,"records":records}
    write_immutable(archive/"receipt.json",json.dumps(receipt,sort_keys=True,separators=(",",":"),allow_nan=False).encode())
    return receipt

def write_immutable(path, payload: bytes):
    target=Path(path); target.parent.mkdir(parents=True,exist_ok=True)
    fd=os.open(target,os.O_WRONLY|os.O_CREAT|os.O_EXCL,0o600)
    with os.fdopen(fd,"wb") as f: f.write(payload); f.flush(); os.fsync(f.fileno())

def _check_path_ancestors(path):
    p=Path(path).absolute()
    if any(part==".." for part in Path(path).parts): raise ValueError("traversal path refused")
    for candidate in (p,*p.parents):
        if candidate.exists() and candidate.is_symlink(): raise ValueError("symlink path ancestor refused")

def operational_main(argv=None):
    parser=argparse.ArgumentParser(description="Native AWS collectors are default-off"); parser.add_argument("--activate",action="store_true"); parser.parse_args(argv)
    raise Refused("AWS collection is unconditionally disabled in this local package")
if __name__=="__main__":
    try: operational_main()
    except Refused as exc: raise SystemExit(f"REFUSED: {exc}")
