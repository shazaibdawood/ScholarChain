"""Bounded Windows AWS CLI adapter for the Phase 15 runtime stop proposal.

No AWS call occurs in validate-only mode. Execution requires a hash-bound,
unexpired human request and a separately supplied endpoint confirmation hash.
All AWS command vectors are constructed here from fixed operation templates.
"""
from __future__ import annotations
import argparse, hashlib, importlib.util, json, math, os, re, sys, tempfile, time
from datetime import datetime, timedelta, timezone
from pathlib import Path

ACCOUNT="001531385091"; PROFILE="scholarchain-readiness"; REGION="us-east-2"
# Local test fixtures only. Execute mode ignores these and uses approved request bindings.
TEST_DEFAULT_AWS=Path(r"C:\Users\shaza\AppData\Local\Programs\Amazon\AWSCLIV2\aws.exe")
MAX_SECONDS=900; MAX_CALLS=400; MAX_OUTPUT=2_000_000
TERMINAL_EMR={"TERMINATED","TERMINATED_WITH_ERRORS"}

class Refused(RuntimeError):
    def __init__(self, message, report=None, uncertain_mutation=False): super().__init__(message); self.report=report; self.uncertain_mutation=uncertain_mutation

class AwsCliFailure(RuntimeError):
    def __init__(self, code): super().__init__("AWS CLI failure"); self.code=code

def sha_file(p: Path, cap=10_000_000):
    if not p.is_absolute() or p.is_symlink() or not p.is_file() or p.stat().st_size>cap: raise Refused("bounded absolute regular file required")
    for parent in p.parents:
        if parent.exists() and (parent.is_symlink() or getattr(parent,"is_junction",lambda:False)()): raise Refused("symlink/reparse file path refused")
    h=hashlib.sha256()
    with p.open("rb") as f:
        for b in iter(lambda:f.read(65536),b""): h.update(b)
    return h.hexdigest()

def strict_json(path: Path, cap=65536):
    if not path.is_absolute() or path.is_symlink(): raise Refused("request must be an absolute regular file")
    for parent in path.parents:
        if parent.exists() and (parent.is_symlink() or getattr(parent,"is_junction",lambda:False)()): raise Refused("request path reparse component refused")
    if not path.is_file(): raise Refused("request regular file missing")
    raw=path.read_bytes()
    if not raw or len(raw)>cap: raise Refused("request exceeds size bound")
    def no_duplicate_pairs(pairs):
        result={}
        for key,value in pairs:
            if key in result: raise Refused("duplicate request JSON key")
            result[key]=value
        return result
    try: value=json.loads(raw,object_pairs_hook=no_duplicate_pairs)
    except (ValueError,UnicodeError) as e: raise Refused("request JSON invalid") from e
    if type(value) is not dict: raise Refused("request must be a JSON object")
    return value,hashlib.sha256(raw).hexdigest()

def approval_digest(p):
    body=dict(p); body.pop("approvalSha256",None)
    return hashlib.sha256(json.dumps(body,sort_keys=True,separators=(",",":")).encode()).hexdigest()

def utc(s):
    try: d=datetime.fromisoformat(s.replace("Z","+00:00"))
    except Exception as e: raise Refused("approval expiry malformed") from e
    if d.tzinfo is None: raise Refused("approval expiry must include timezone")
    return d.astimezone(timezone.utc)

def _arn(v, service): return isinstance(v,str) and v.startswith(f"arn:aws:{service}:{REGION}:{ACCOUNT}:")

def validate_request(p, now=None):
    required={"schema","approvalStatus","approvalSha256","expiresUtc","account","profile","region","principalArn","principalUserId","ownershipTags","admissionServiceArn","runtimeBindings","autoscaling","services","tasks","emr","neptune","endpoints","retained"}
    if set(p)!=required or p.get("schema")!="scholarchain.phase15.runtime-stop.v1" or p.get("approvalStatus")!="HUMAN_APPROVED_EXACT_SCOPE": raise Refused("exact approved request schema/status required")
    if (p["account"],p["profile"],p["region"])!=(ACCOUNT,PROFILE,REGION): raise Refused("fixed account/profile/Ohio mismatch")
    if not re.fullmatch(r"[a-f0-9]{64}",p["approvalSha256"]) or p["approvalSha256"]!=approval_digest(p): raise Refused("trusted approval hash malformed or mismatched")
    if type(p["ownershipTags"]) is not dict or not p["ownershipTags"] or any(type(k) is not str or not k or type(v) is not str or not v for k,v in p["ownershipTags"].items()): raise Refused("exact plan-bound ownership tags required")
    if utc(p["expiresUtc"]) <= (now or datetime.now(timezone.utc)): raise Refused("human approval expired")
    if not isinstance(p["principalArn"],str) or not p["principalArn"].startswith(f"arn:aws:sts::{ACCOUNT}:assumed-role/") or not isinstance(p["principalUserId"],str) or not p["principalUserId"].startswith("AROA"): raise Refused("expected caller principal/user must be account-bound assumed role")
    rb=p["runtimeBindings"]
    rbkeys={"windowsBoundedCommandPath","windowsBoundedCommandSha256","windowsRuntimeContextPath","windowsRuntimeContextSha256","awsCliPath","awsCliSha256","phase6BoundWatchdogPath","phase6BoundWatchdogSha256","phase6WatchdogPath","phase6WatchdogSha256","phase6AccountCleanupPath","phase6AccountCleanupSha256"}
    if type(rb) is not dict or set(rb)!=rbkeys: raise Refused("bounded Phase 12 runner/context, Phase 6 EMR route and AWS CLI must be bound by trusted request")
    paths=("windowsBoundedCommandPath","windowsRuntimeContextPath","awsCliPath","phase6BoundWatchdogPath","phase6WatchdogPath","phase6AccountCleanupPath")
    hashes=("windowsBoundedCommandSha256","windowsRuntimeContextSha256","awsCliSha256","phase6BoundWatchdogSha256","phase6WatchdogSha256","phase6AccountCleanupSha256")
    if any(type(rb[k]) is not str or not Path(rb[k]).is_absolute() for k in paths) or any(not re.fullmatch(r"[a-f0-9]{64}",rb[k]) for k in hashes): raise Refused("runtime helper or AWS CLI binding malformed")
    if Path(rb["windowsBoundedCommandPath"]).with_name("windows-runtime-context.py")!=Path(rb["windowsRuntimeContextPath"]): raise Refused("bound Windows runtime context must be the bounded runner's exact neighbor")
    if Path(rb["phase6BoundWatchdogPath"]).parent/"account_bound_cleanup.py"!=Path(rb["phase6AccountCleanupPath"]): raise Refused("Phase 6 bound EMR helpers must be the exact neighboring source pair")
    if Path(rb["phase6BoundWatchdogPath"]).parent.parent/"watchdog.py"!=Path(rb["phase6WatchdogPath"]): raise Refused("Phase 6 watchdog must be the exact transitive parent dependency")
    if type(p["services"]) is not list or len(p["services"])!=7: raise Refused("exactly seven ECS services required")
    if type(p["tasks"]) is not list or len(p["tasks"])>2: raise Refused("at most two exact private operator/loader tasks permitted")
    if type(p["autoscaling"]) is not list or len(p["autoscaling"])>7: raise Refused("at most seven actual service autoscaling targets may be approved")
    if type(p["emr"]) is not dict or type(p["emr"].get("enabled")) is not bool: raise Refused("EMR enabled/disabled scope must be explicit")
    if p["emr"]["enabled"]:
        if set(p["emr"])!={"enabled","clusterId","steps","terminationProtectionChangeApproved"} or type(p["emr"].get("steps")) is not list or not p["emr"]["steps"] or type(p["emr"].get("terminationProtectionChangeApproved")) is not bool: raise Refused("exact EMR cluster/steps and separately authorized protection change required")
        if not re.fullmatch(r"j-[A-Za-z0-9]+",str(p["emr"].get("clusterId"))) or any(not re.fullmatch(r"s-[A-Za-z0-9]+",x) for x in p["emr"]["steps"]): raise Refused("EMR cluster/step identifier malformed")
    elif set(p["emr"])!={"enabled","clusterId","steps","terminationProtectionChangeApproved"} or p["emr"].get("clusterId") is not None or p["emr"].get("steps")!=[] or p["emr"].get("terminationProtectionChangeApproved") is not False:
        raise Refused("disabled EMR scope must carry no cluster/step IDs or protection authorization")
    if type(p["neptune"]) is not dict or set(p["neptune"])!={"clusterId"} or not p["neptune"].get("clusterId"): raise Refused("exact Neptune cluster required")
    if not re.fullmatch(r"[A-Za-z][A-Za-z0-9-]{0,62}",p["neptune"]["clusterId"]): raise Refused("Neptune identifier malformed")
    ep=p["endpoints"]
    if type(ep) is not dict or not {"deleteIds","deleteApproved"}.issubset(ep) or set(ep)-{"deleteIds","deleteApproved","evidencePath","evidenceSha256"} or type(ep.get("deleteIds")) is not list or len(ep["deleteIds"])>12 or type(ep.get("deleteApproved")) is not bool: raise Refused("at most twelve exact endpoint IDs and approval flag required")
    for s in p["services"]:
        if set(s)!={"clusterArn","serviceArn","clusterName","serviceName"} or not _arn(s["clusterArn"],"ecs") or not _arn(s["serviceArn"],"ecs"): raise Refused("service ARN/cluster binding malformed")
        if not re.fullmatch(r"[A-Za-z0-9_-]{1,255}",s["clusterName"]) or not re.fullmatch(r"[A-Za-z0-9_-]{1,255}",s["serviceName"]): raise Refused("ECS cluster/service name malformed")
        if s["clusterArn"]!=f"arn:aws:ecs:{REGION}:{ACCOUNT}:cluster/{s['clusterName']}" or s["serviceArn"]!=f"arn:aws:ecs:{REGION}:{ACCOUNT}:service/{s['clusterName']}/{s['serviceName']}": raise Refused("service ARN/name mismatch")
    if len({s["serviceArn"] for s in p["services"]})!=7: raise Refused("duplicate ECS service")
    if p["admissionServiceArn"] not in {s["serviceArn"] for s in p["services"]}: raise Refused("admission service must be selected from the exact approved seven")
    for a in p["autoscaling"]:
        if set(a)!={"resourceId"} or not isinstance(a["resourceId"],str) or not a["resourceId"].startswith("service/"): raise Refused("autoscaling target must be exact ECS service resource id")
        if a["resourceId"] not in {f"service/{s['clusterName']}/{s['serviceName']}" for s in p["services"]}: raise Refused("autoscaling target not exactly bound to listed service")
    if len({a["resourceId"] for a in p["autoscaling"]})!=len(p["autoscaling"]): raise Refused("duplicate autoscaling target")
    if any(type(x) is not dict or set(x)!={"taskArn","clusterArn","kind"} or x["kind"] not in {"operator","loader"} for x in p["tasks"]): raise Refused("private operator/loader task schema mismatch")
    if len({x["taskArn"] for x in p["tasks"]})!=len(p["tasks"]): raise Refused("duplicate task ARN")
    if any(not _arn(x["taskArn"],"ecs") or not _arn(x["clusterArn"],"ecs") for x in p["tasks"]): raise Refused("operator task ARN malformed")
    if len(ep["deleteIds"])!=len(set(ep["deleteIds"])) or any(not re.fullmatch(r"vpce-[0-9a-f]{8,17}",x) for x in ep["deleteIds"]): raise Refused("interface endpoint IDs invalid or duplicated")
    if ep["deleteApproved"] and not ep["deleteIds"]: raise Refused("endpoint deletion approval cannot select an empty scope")
    if ep["deleteApproved"] and (not isinstance(ep.get("evidencePath"),str) or not re.fullmatch(r"[a-f0-9]{64}",str(ep.get("evidenceSha256","")))): raise Refused("approved endpoint deletion requires exact durable-evidence file/hash")
    if not isinstance(p["retained"],dict) or p["retained"]!={"gatewayEndpoints":"preserve","s3":"preserve","dynamodb":"preserve","vectors":"preserve","ecr":"preserve","kms":"preserve","secretsManager":"preserve","evidence":"preserve","terraformState":"opaque-preserve"}: raise Refused("retention declaration must preserve all protected data/state")

def argv(op, *args, aws_path=TEST_DEFAULT_AWS):
    """Allowlisted common AWS CLI envelope. Operation args are fixed at call sites."""
    if op not in {"sts get-caller-identity","ecs describe-clusters","ecs describe-services","ecs list-tags-for-resource","ecs describe-tasks","ecs list-tasks","ecs stop-task","application-autoscaling describe-scalable-targets","application-autoscaling register-scalable-target","ecs update-service","emr describe-cluster","emr list-steps","emr describe-step","emr cancel-steps","emr modify-cluster-attributes","emr terminate-clusters","neptune describe-db-clusters","neptune list-tags-for-resource","neptune stop-db-cluster","ec2 describe-vpc-endpoints","ec2 delete-vpc-endpoints"}:
        raise Refused("AWS operation is not allowlisted")
    return [str(aws_path),"--profile",PROFILE,"--region",REGION,"--no-cli-pager","--no-cli-auto-prompt","--no-paginate","--cli-connect-timeout","10","--cli-read-timeout","30","--output","json",*op.split(),*map(str,args)]

class NativeRunner:
    def __init__(self, base: Path, deadline, bindings, clock=time.monotonic):
        if os.name!="nt": raise Refused("native process-tree capture requires Windows")
        self.aws_path=Path(bindings["awsCliPath"]); self.bounder_path=Path(bindings["windowsBoundedCommandPath"]); self.context_path=Path(bindings["windowsRuntimeContextPath"])
        if sha_file(self.aws_path)!=bindings["awsCliSha256"] or sha_file(self.bounder_path)!=bindings["windowsBoundedCommandSha256"] or sha_file(self.context_path)!=bindings["windowsRuntimeContextSha256"]: raise Refused("request-bound AWS executable or bounded Phase 12 source mismatch")
        sp=importlib.util.spec_from_file_location("phase12_bounded_command_runtime_stop",self.bounder_path)
        self.bounder=importlib.util.module_from_spec(sp); sys.modules[sp.name]=self.bounder; sp.loader.exec_module(self.bounder)
        if not callable(getattr(self.bounder,"_native_windows_run",None)): raise Refused("approved Phase 12 Job Object runner API is unavailable")
        context_spec=importlib.util.spec_from_file_location("phase12_windows_context_runtime_stop",self.context_path)
        self.context=importlib.util.module_from_spec(context_spec); sys.modules[context_spec.name]=self.context; context_spec.loader.exec_module(self.context)
        try: pinned_aws, pinned_hash=self.context.BINARIES["aws"]
        except (AttributeError,KeyError,TypeError) as e: raise Refused("approved runtime context lacks pinned AWS identity") from e
        if os.path.normcase(str(Path(pinned_aws)))!=os.path.normcase(str(self.aws_path)) or pinned_hash!=bindings["awsCliSha256"]: raise Refused("request AWS CLI does not match bound Phase 12 runtime context pin")
        watchdog=Path(bindings["phase6BoundWatchdogPath"]); account=Path(bindings["phase6AccountCleanupPath"]); original_watchdog=Path(bindings["phase6WatchdogPath"])
        if sha_file(watchdog)!=bindings["phase6BoundWatchdogSha256"] or sha_file(account)!=bindings["phase6AccountCleanupSha256"] or sha_file(original_watchdog)!=bindings["phase6WatchdogSha256"]: raise Refused("request-bound Phase 6 helper dependency changed")
        sp6=importlib.util.spec_from_file_location("phase6_bound_watchdog_runtime_stop",watchdog)
        self.phase6=importlib.util.module_from_spec(sp6); sys.modules[sp6.name]=self.phase6; sp6.loader.exec_module(self.phase6)
        bound=self.phase6.ACCOUNT_BOUND
        if (bound.ACCOUNT,bound.PROFILE,bound.REGION)!=(ACCOUNT,PROFILE,REGION): raise Refused("Phase 6 account-bound cleanup target differs")
        self.base=base; self.deadline=deadline; self.clock=clock; self.n=0
    def __call__(self, command, timeout=45):
        self.n+=1
        left=self.deadline-self.clock()
        if left<=0: raise TimeoutError("shared stop deadline expired")
        out=self.base/f"call-{self.n:03}.out"; err=self.base/f"call-{self.n:03}.err"
        bounded_command=["env","-i",f"AWS_PROFILE={PROFILE}",f"AWS_REGION={REGION}",*command]
        try: code=self.bounder._native_windows_run(bounded_command,out,err,min(self.deadline,self.clock()+min(timeout,left)),MAX_OUTPUT)
        except SystemExit as e: raise RuntimeError("Phase 12 Job Object cleanup reported uncertain; mutation outcome may be unknown") from e
        stdout=out.read_bytes() if out.exists() else b""; stderr=err.read_bytes() if err.exists() else b""
        if out.exists(): out.unlink()
        if err.exists(): err.unlink()
        if code:
            match=re.search(rb"An error occurred \(([A-Za-z0-9.]+)\)",stderr)
            if match: raise AwsCliFailure(match.group(1).decode("ascii"))
            raise RuntimeError("AWS CLI returned nonzero; mutation may be uncertain")
        try: return json.loads(stdout) if stdout else {}
        except ValueError as e: raise RuntimeError("AWS CLI JSON invalid; outcome may be uncertain") from e

class StopAdapter:
    def __init__(self, call, plan, clock=time.monotonic, budget=MAX_CALLS, deadline=None, expires=None, aws_path=TEST_DEFAULT_AWS):
        self.call=call; self.p=plan; self.clock=clock; self.budget=budget; self.deadline=deadline; self.expires=expires; self.aws_path=aws_path; self.n=0; self.log=[]; self.before=None; self.output=0
    def aws(self, op,*args,mutation=False):
        if self.n>=self.budget or (self.deadline is not None and self.clock()>=self.deadline): raise Refused("call/deadline budget exhausted",self.partial())
        if mutation and self.expires is not None and datetime.now(timezone.utc)>=self.expires: raise Refused("human approval expired before mutation",self.partial())
        if mutation and getattr(self,"pre_mutation_check",None): self.pre_mutation_check()
        self.n+=1
        try: result=self.call(argv(op,*args,aws_path=self.aws_path))
        except Exception as e:
            if op=="ec2 describe-vpc-endpoints" and isinstance(e,AwsCliFailure) and e.code=="InvalidVpcEndpointId.NotFound":
                self.log.append({"operation":op,"outcome":"exact endpoint absent"})
                return {"VpcEndpoints":[]}
            self.log.append({"operation":op,"outcome":"unknown-no-retry"})
            raise Refused(f"{op} failed or uncertain; no retry",self.partial(),uncertain_mutation=mutation) from e
        safe=project(result); self.output+=len(json.dumps(safe,separators=(",",":"),default=str).encode())
        if self.output>MAX_OUTPUT:
            self.log.append({"operation":op,"outcome":"received-but-safe-output-budget-exceeded"})
            raise Refused("aggregate safe output budget exhausted",self.partial())
        self.log.append({"operation":op,"outcome":safe})
        return result
    def partial(self): return {"status":"partial-or-unknown","complete":False,"calls":self.n,"before":self.before,"operations":self.log,"issues":getattr(self,"issues",[])}
    def mutation(self, op, *args):
        """Attempt once; only an uncertain effect is recoverable for best-effort cleanup."""
        try: return self.aws(op,*args,mutation=True)
        except Refused as e:
            if not e.uncertain_mutation: raise
            scope={}
            for flag in ("--resource-id","--service","--task","--cluster-id","--step-ids","--cluster-ids","--db-cluster-identifier","--vpc-endpoint-ids"):
                if flag in args:
                    i=args.index(flag)+1; values=[]
                    while i<len(args) and not str(args[i]).startswith("--"): values.append(args[i]); i+=1
                    scope[flag[2:].replace("-","_")]=values[0] if len(values)==1 else values
            self.issues.append({"step":op,"scope":scope,"status":"mutation-outcome-unknown-no-retry"})
            self.mutation_uncertain=True
            return None
    def tags_ok(self, tags):
        d={x.get("Key"):x.get("Value") for x in tags if isinstance(x,dict)}
        return all(d.get(k)==v for k,v in self.p["ownershipTags"].items())
    def owned(self, resource_arn):
        d=self.aws("ecs list-tags-for-resource","--resource-arn",resource_arn)
        if not self.tags_ok(d.get("tags",[])): raise Refused("ECS ownership tags mismatch before mutation",self.partial())
    def service_task_inventory(self, s):
        listed=self.aws("ecs list-tasks","--cluster",s["clusterArn"],"--service-name",s["serviceName"],"--desired-status","RUNNING","--max-results","100")
        if listed.get("nextToken"): raise Refused("service task list exceeded one bounded page",self.partial())
        arns=listed.get("taskArns",[])
        if not arns: return []
        described=self.aws("ecs describe-tasks","--cluster",s["clusterArn"],"--tasks",*arns,"--include","TAGS")
        rows=described.get("tasks",[])
        if len(rows)!=len(arns) or {x.get("taskArn") for x in rows}!=set(arns): raise Refused("service task inventory incomplete",self.partial())
        found=[]
        for row in rows:
            if row.get("clusterArn")!=s["clusterArn"] or row.get("group")!="service:"+s["serviceName"]: raise Refused("service task not owned by exact approved service",self.partial())
            found.append({"arn":row["taskArn"],"lastStatus":row.get("lastStatus"),"group":row.get("group")})
        return found
    def inventory(self, endpoints_should_be_absent=False):
        p=self.p; inv={"services":[],"tasks":[],"steps":[],"emr":None,"neptune":None,"endpoints":[],"autoscaling":[]}
        for s in p["services"]:
            c=self.aws("ecs describe-clusters","--clusters",s["clusterArn"],"--include","TAGS")
            if not c.get("clusters") or c["clusters"][0].get("clusterArn")!=s["clusterArn"] or not self.tags_ok(c["clusters"][0].get("tags",[])): raise Refused("ECS cluster identity/ownership mismatch",self.partial())
            d=self.aws("ecs describe-services","--cluster",s["clusterArn"],"--services",s["serviceArn"])
            rows=d.get("services",[])
            if len(rows)!=1 or rows[0].get("serviceArn")!=s["serviceArn"] or rows[0].get("clusterArn")!=s["clusterArn"]: raise Refused("ECS service actual identity mismatch",self.partial())
            self.owned(s["serviceArn"])
            inv["services"].append({"arn":s["serviceArn"],"desired":rows[0].get("desiredCount"),"running":rows[0].get("runningCount"),"pending":rows[0].get("pendingCount"),"status":rows[0].get("status")})
            inv.setdefault("serviceTasks",{})[s["serviceArn"]]=self.service_task_inventory(s)
        approved_scaling={a["resourceId"] for a in p["autoscaling"]}
        service_scaling={f"service/{s['clusterName']}/{s['serviceName']}" for s in p["services"]}
        for resource_id in sorted(service_scaling):
            d=self.aws("application-autoscaling describe-scalable-targets","--service-namespace","ecs","--resource-ids",resource_id,"--scalable-dimension","ecs:service:DesiredCount")
            rows=d.get("ScalableTargets",[])
            if not rows:
                if resource_id in approved_scaling: raise Refused("approved autoscaling target absent from actual inventory",self.partial())
                continue
            if len(rows)!=1 or rows[0].get("ResourceId")!=resource_id or rows[0].get("MaxCapacity")!=2: raise Refused("autoscaling target inventory mismatch or max capacity not two",self.partial())
            if resource_id not in approved_scaling: raise Refused("actual autoscaling target is outside approved scope",self.partial())
            inv["autoscaling"].append({"resourceId":resource_id,"maxCapacity":2})
        for t in p["tasks"]:
            d=self.aws("ecs describe-tasks","--cluster",t["clusterArn"],"--tasks",t["taskArn"])
            rows=d.get("tasks",[])
            if len(rows)!=1 or rows[0].get("taskArn")!=t["taskArn"] or rows[0].get("clusterArn")!=t["clusterArn"] or str(rows[0].get("group"," ")).startswith("service:"): raise Refused("private operator task inventory mismatch",self.partial())
            self.owned(t["taskArn"]); inv["tasks"].append({"arn":t["taskArn"],"lastStatus":rows[0].get("lastStatus")})
        if p["emr"]["enabled"]:
            emr=self.aws("emr describe-cluster","--cluster-id",p["emr"]["clusterId"]).get("Cluster",{})
            if emr.get("Id")!=p["emr"]["clusterId"] or not self.tags_ok(emr.get("Tags",[])): raise Refused("EMR identity/ownership mismatch",self.partial())
            inv["emr"]={"id":emr["Id"],"state":emr.get("Status",{}).get("State"),"terminationProtection":emr.get("TerminationProtected")}
            for step in p["emr"]["steps"]:
                d=self.aws("emr describe-step","--cluster-id",emr["Id"],"--step-id",step).get("Step",{})
                if d.get("Id")!=step: raise Refused("EMR step inventory mismatch",self.partial())
                inv["steps"].append({"id":step,"state":d.get("Status",{}).get("State")})
        nd=self.aws("neptune describe-db-clusters","--db-cluster-identifier",p["neptune"]["clusterId"]).get("DBClusters",[])
        if len(nd)!=1 or nd[0].get("DBClusterIdentifier")!=p["neptune"]["clusterId"] or nd[0].get("Engine")!="neptune": raise Refused("Neptune identity inventory mismatch",self.partial())
        tagdoc=self.aws("neptune list-tags-for-resource","--resource-name",nd[0]["DBClusterArn"])
        if not self.tags_ok(tagdoc.get("TagList",[])): raise Refused("Neptune ownership mismatch",self.partial())
        inv["neptune"]={"id":nd[0]["DBClusterIdentifier"],"status":nd[0].get("Status")}
        epids=p["endpoints"]["deleteIds"]
        for endpoint in epids:
            row=self.aws("ec2 describe-vpc-endpoints","--vpc-endpoint-ids",endpoint).get("VpcEndpoints",[])
            if not row:
                if endpoints_should_be_absent: inv["endpoints"].append({"id":endpoint,"state":"absent"})
                else: inv["endpoints"].append({"id":endpoint,"state":"already-absent"})
                continue
            if len(row)!=1 or row[0].get("VpcEndpointId")!=endpoint: raise Refused("interface endpoint inventory mismatch",self.partial())
            x=row[0]
            if x.get("VpcEndpointType")!="Interface" or x.get("OwnerId")!=ACCOUNT or not self.tags_ok(x.get("Tags",[])): raise Refused("endpoint type/ownership mismatch",self.partial())
            if endpoints_should_be_absent: raise Refused("deleted endpoint remains present in post-inventory",self.partial())
            inv["endpoints"].append({"id":endpoint,"state":x.get("State"),"type":x.get("VpcEndpointType")})
        return inv

    def run(self, before, endpoint_confirmation, evidence_ok):
        p=self.p
        self.before=before
        self.issues=[]; workload_errors=[]; self.mutation_uncertain=False
        emr_before=before["emr"]
        if p["emr"]["enabled"]:
            if emr_before is None or emr_before["state"] not in TERMINAL_EMR|{"STARTING","BOOTSTRAPPING","RUNNING","WAITING","TERMINATING"} or type(emr_before["terminationProtection"]) is not bool: raise Refused("unrecognized EMR state/protection; no mutations issued",self.partial())
            if any(x["state"] not in {"PENDING","RUNNING","CANCEL_PENDING","CANCELLED","COMPLETED","FAILED","INTERRUPTED"} for x in before["steps"]): raise Refused("unrecognized EMR step state; no mutations issued",self.partial())
        if before["neptune"]["status"] not in {"available","stopping","stopped"}: raise Refused("unrecognized Neptune state; no mutations issued",self.partial())
        if any(x["status"] not in {"ACTIVE","INACTIVE"} or type(x["desired"]) is not int or type(x["running"]) is not int or type(x["pending"]) is not int for x in before["services"]): raise Refused("unrecognized ECS service state; no mutations issued",self.partial())
        task_states={"PROVISIONING","PENDING","ACTIVATING","RUNNING","DEACTIVATING","STOPPING","DEPROVISIONING","STOPPED"}
        if any(x["lastStatus"] not in task_states for x in before["tasks"]): raise Refused("unrecognized private task state; no mutations issued",self.partial())
        if any(x["lastStatus"] not in task_states for rows in before.get("serviceTasks",{}).values() for x in rows): raise Refused("unrecognized service task state; no mutations issued",self.partial())
        if p["emr"]["enabled"] and emr_before["terminationProtection"] and not p["emr"]["terminationProtectionChangeApproved"]:
            raise Refused("EMR termination-protection change lacks separate approval; no mutations issued",self.partial())
        if p["endpoints"]["deleteApproved"] and (endpoint_confirmation!=p["approvalSha256"] or not evidence_ok):
            raise Refused("endpoint deletion confirmation/evidence guard missing; no mutations issued",self.partial())
        for a in p["autoscaling"]:
            self.mutation("application-autoscaling register-scalable-target","--service-namespace","ecs","--resource-id",a["resourceId"],"--scalable-dimension","ecs:service:DesiredCount","--min-capacity","0","--max-capacity","2","--suspended-state","DynamicScalingInSuspended=true,DynamicScalingOutSuspended=true,ScheduledScalingSuspended=true")
        admission=next(s for s in p["services"] if s["serviceArn"]==p["admissionServiceArn"])
        if admission in p["services"] and next(x for x in before["services"] if x["arn"]==admission["serviceArn"])["desired"]!=0:
            self.mutation("ecs update-service","--cluster",admission["clusterArn"],"--service",admission["serviceArn"],"--desired-count","0")
        for s in p["services"]:
            observed_service=next(x for x in before["services"] if x["arn"]==s["serviceArn"])
            if s["serviceArn"]!=p["admissionServiceArn"] and observed_service["desired"]!=0: self.mutation("ecs update-service","--cluster",s["clusterArn"],"--service",s["serviceArn"],"--desired-count","0")
        for t in p["tasks"]:
            observed=next(x for x in before["tasks"] if x["arn"]==t["taskArn"])
            if observed["lastStatus"] not in {"STOPPED"}:
                self.mutation("ecs stop-task","--cluster",t["clusterArn"],"--task",t["taskArn"],"--reason","approved bounded runtime shutdown")
        private_tasks_done=self.poll_private_tasks()
        service_drain_done=self.wait_service_drain()
        emr_done=not p["emr"]["enabled"]
        emr_final_state=emr_before["state"] if emr_before else "not-in-scope"
        if p["emr"]["enabled"]:
            for step in p["emr"]["steps"]:
                state=next(x["state"] for x in before["steps"] if x["id"]==step)
                if state in {"PENDING","RUNNING"}:
                    self.mutation("emr cancel-steps","--cluster-id",p["emr"]["clusterId"],"--step-ids",step,"--step-cancellation-option","SEND_INTERRUPT")
                elif state in {"FAILED","INTERRUPTED"}: workload_errors.append({"stepId":step,"state":state})
                elif state not in {"CANCEL_PENDING","CANCELLED","COMPLETED"}: raise Refused("unknown EMR step state",self.partial())
            emrstate=emr_before["state"]
            if emrstate in TERMINAL_EMR:
                emr_done=True
                if emrstate=="TERMINATED_WITH_ERRORS": workload_errors.append({"clusterId":p["emr"]["clusterId"],"state":emrstate})
            else:
                if emrstate!="TERMINATING" and emr_before["terminationProtection"]:
                    self.mutation("emr modify-cluster-attributes","--cluster-id",p["emr"]["clusterId"],"--no-termination-protected")
                if emrstate!="TERMINATING": self.mutation("emr terminate-clusters","--cluster-ids",p["emr"]["clusterId"])
                observed=self.poll_emr()
                if observed in TERMINAL_EMR:
                    emr_final_state=observed; emr_done=True
                    if observed=="TERMINATED_WITH_ERRORS": workload_errors.append({"clusterId":p["emr"]["clusterId"],"state":observed})
                else: emr_final_state="terminal-unconfirmed"
        stop_requested_at=None
        neptune_done=False
        if before["neptune"]["status"]=="stopped":
            stopped_observed=None; neptune_done=True
        elif before["neptune"]["status"]=="available":
            stop_requested_at=datetime.now(timezone.utc)
            self.mutation("neptune stop-db-cluster","--db-cluster-identifier",p["neptune"]["clusterId"])
            stopped_observed=self.poll_neptune()
            neptune_done=stopped_observed is not None
        elif before["neptune"]["status"]=="stopping":
            stopped_observed=self.poll_neptune()
            neptune_done=stopped_observed is not None
        else: raise Refused("Neptune cluster not in a bounded stop-eligible state",self.partial())
        endpoint_done=(p["endpoints"]["deleteApproved"] and not any(x["state"]!="already-absent" for x in before["endpoints"]))
        if p["endpoints"]["deleteApproved"]:
            if endpoint_confirmation!=p["approvalSha256"] or not evidence_ok: raise Refused("endpoint deletion confirmation/evidence guard missing",self.partial())
            dependencies_done=(service_drain_done and private_tasks_done and emr_done and neptune_done and evidence_ok and not self.mutation_uncertain)
            if dependencies_done:
                present=[x["id"] for x in before["endpoints"] if x["state"]!="already-absent"]
                if present: self.aws("ec2 delete-vpc-endpoints","--vpc-endpoint-ids",*present,mutation=True)
                endpoint_done=self.poll_endpoints(present)
            else:
                endpoint_done=False; self.issues.append({"step":"endpoint-deletion","status":"skipped-dependencies-or-evidence-unconfirmed"})
        after=None
        try: after=self.inventory(endpoints_should_be_absent=bool(p["endpoints"]["deleteApproved"] and endpoint_done))
        except Refused: self.issues.append({"step":"inventory-after","status":"unconfirmed"})
        emr_after_ok=(not p["emr"]["enabled"] or (after is not None and after["emr"] is not None and after["emr"]["state"] in TERMINAL_EMR))
        complete=(after is not None and not self.mutation_uncertain and emr_after_ok and all(x["desired"]==0 and x["running"]==0 and x["pending"]==0 for x in after["services"])
                  and all(not rows for rows in after.get("serviceTasks",{}).values())
                  and all(x["lastStatus"]=="STOPPED" for x in after["tasks"]) and after["neptune"]["status"]=="stopped"
                  and (not p["endpoints"]["deleteApproved"] or (endpoint_done and all(x["state"]=="absent" for x in after["endpoints"]))))
        if after is not None and after["emr"] and after["emr"]["state"]=="TERMINATED_WITH_ERRORS" and not any(x.get("state")=="TERMINATED_WITH_ERRORS" for x in workload_errors): workload_errors.append({"clusterId":p["emr"]["clusterId"],"state":"TERMINATED_WITH_ERRORS"})
        result={"status":"shutdown-complete-with-workload-errors" if complete and workload_errors else "shutdown-complete" if complete else "shutdown-incomplete-residuals-observed","complete":complete,"before":before,"after":after,"workloadErrors":workload_errors,"issues":self.issues,"emrWorkloadState":(after["emr"]["state"] if after and after["emr"] else "not-in-scope"),"neptuneStopObservedUtc":stopped_observed,"neptuneAutoRestartConservativeNotLaterThanUtc":(stop_requested_at+timedelta(days=7)).isoformat().replace("+00:00","Z") if stop_requested_at else None,"neptuneRestartDeadlineStatus":"conservative-from-stop-request" if stop_requested_at else "unknown-prior-stop-time","endpointDeletion":"terminal-absent" if p["endpoints"]["deleteApproved"] and endpoint_done else "not-deleted-by-this-route" if not p["endpoints"]["deleteApproved"] else "skipped-or-unconfirmed","calls":self.n,"operations":self.log}
        return result

    def poll_emr(self):
        if getattr(self,"phase6_wait",None):
            budget=min(300,self.deadline-self.clock()) if self.deadline is not None else 300
            try: record=self.phase6_wait(budget)
            except Refused:
                self.issues.append({"step":"emr-terminal-poll","status":"unconfirmed"}); return None
            if record.get("status") in {"terminal","terminal-with-errors"} and record.get("observedState") in TERMINAL_EMR: return record["observedState"]
            self.issues.append({"step":"emr-terminal-poll","status":"unconfirmed"}); return None
        end=min(self.deadline,self.clock()+300)
        while self.clock()<end:
            try: d=self.aws("emr describe-cluster","--cluster-id",self.p["emr"]["clusterId"]).get("Cluster",{})
            except Refused:
                self.issues.append({"step":"emr-terminal-poll","status":"unconfirmed"}); return None
            st=d.get("Status",{}).get("State")
            if st in TERMINAL_EMR: return st
            if st not in {"TERMINATING"}:
                self.issues.append({"step":"emr-terminal-poll","status":"unexpected-state"}); return None
            if self.clock()+15>=end: break
            time.sleep(15)
        self.issues.append({"step":"emr-terminal-poll","status":"timeout"}); return None
    def poll_neptune(self):
        end=min(self.deadline,self.clock()+180)
        while self.clock()<end:
            try: d=self.aws("neptune describe-db-clusters","--db-cluster-identifier",self.p["neptune"]["clusterId"]).get("DBClusters",[])
            except Refused:
                self.issues.append({"step":"neptune-stop-poll","status":"unconfirmed"}); return None
            if len(d)!=1:
                self.issues.append({"step":"neptune-stop-poll","status":"ambiguous"}); return None
            st=d[0].get("Status")
            if st=="stopped": return datetime.now(timezone.utc).isoformat().replace("+00:00","Z")
            if st not in {"stopping","available"}:
                self.issues.append({"step":"neptune-stop-poll","status":"unexpected-state"}); return None
            if self.clock()+15>=end: break
            time.sleep(15)
        self.issues.append({"step":"neptune-stop-poll","status":"timeout"}); return None

    def poll_private_tasks(self):
        if not self.p["tasks"]: return True
        end=min(self.deadline,self.clock()+120)
        pending={x["taskArn"]:x for x in self.p["tasks"]}
        while pending and self.clock()<end:
            for arn,t in list(pending.items()):
                try: d=self.aws("ecs describe-tasks","--cluster",t["clusterArn"],"--tasks",arn,"--include","TAGS")
                except Refused:
                    self.issues.append({"step":"private-task-terminal-poll","status":"unconfirmed"}); return False
                rows=d.get("tasks",[])
                if len(rows)!=1 or rows[0].get("taskArn")!=arn or rows[0].get("clusterArn")!=t["clusterArn"]:
                    self.issues.append({"step":"private-task-terminal-poll","status":"ambiguous"}); return False
                if rows[0].get("lastStatus")=="STOPPED": pending.pop(arn)
                elif rows[0].get("lastStatus") not in {"PROVISIONING","PENDING","ACTIVATING","RUNNING","DEACTIVATING","STOPPING","DEPROVISIONING"}:
                    self.issues.append({"step":"private-task-terminal-poll","status":"unknown-state"}); return False
            if not pending: return True
            if self.clock()+10>=end: break
            time.sleep(10)
        self.issues.append({"step":"private-task-terminal-poll","status":"timeout"}); return False

    def wait_service_drain(self):
        end=min(self.deadline,self.clock()+180)
        while self.clock()<end:
            active=[]
            for s in self.p["services"]:
                try: active.extend(self.service_task_inventory(s))
                except Refused:
                    self.issues.append({"step":"service-task-drain-poll","status":"unconfirmed"}); return False
            if not active: return True
            if self.clock()+10>=end: break
            time.sleep(10)
        self.issues.append({"step":"service-task-drain-poll","status":"timeout"}); return False

    def poll_endpoints(self, endpoint_ids):
        end=min(self.deadline,self.clock()+180); remaining=set(endpoint_ids)
        while remaining and self.clock()<end:
            for endpoint in list(remaining):
                try: result=self.aws("ec2 describe-vpc-endpoints","--vpc-endpoint-ids",endpoint)
                except Refused:
                    self.issues.append({"step":"endpoint-terminal-poll","status":"unconfirmed"}); return False
                rows=result.get("VpcEndpoints",[])
                if not rows or (len(rows)==1 and rows[0].get("State")=="deleted"): remaining.remove(endpoint)
                elif len(rows)!=1 or rows[0].get("VpcEndpointId")!=endpoint or rows[0].get("VpcEndpointType")!="Interface":
                    self.issues.append({"step":"endpoint-terminal-poll","status":"ambiguous"}); return False
            if not remaining: return True
            if self.clock()+30>=end: break
            time.sleep(30)
        self.issues.append({"step":"endpoint-terminal-poll","status":"timeout"}); return False

def project(v):
    """Bounded safe AWS response projection; excludes arbitrary response bodies."""
    if isinstance(v,list): return [project(x) for x in v[:100]]
    if not isinstance(v,dict): return v if isinstance(v,(str,int,float,bool)) or v is None else type(v).__name__
    safe={}
    allowed={"Account","Arn","UserId","clusterArn","serviceArn","clusterName","serviceName","desiredCount","runningCount","status","taskArn","lastStatus","Id","State","state","TerminationProtected","ResourceId","ScalableDimension","DBClusterIdentifier","DBClusterArn","Engine","VpcEndpointId","VpcEndpointType","Status"}
    for k,x in v.items():
        if k in allowed: safe[k]=project(x)
        elif k in {"clusters","services","tasks","ScalableTargets","Cluster","Status","Step","Steps","DBClusters","VpcEndpoints"}: safe[k]=project(x)
    return safe

def run_cli(a, call=None, clock=time.monotonic):
    path=Path(a.request); p,raw_hash=strict_json(path)
    if approval_digest(p)!=a.approval_sha256 or p.get("approvalSha256")!=a.approval_sha256: raise Refused("request hash does not match trusted approval hash")
    validate_request(p)
    if not a.execute:
        return {"mode":"validate-only","awsCalls":0,"account":ACCOUNT,"profile":PROFILE,"region":REGION,"resourcesBound":True}
    if os.name!="nt": raise Refused("execution adapter is Windows-only")
    if p["endpoints"]["deleteApproved"] and (not getattr(a,"confirm_endpoint_deletion",False) or a.endpoint_confirmation_sha256!=a.approval_sha256): raise Refused("explicit lifecycle-invocation confirmation required for interface endpoint deletion")
    if p["endpoints"].get("evidencePath"):
        ev=Path(p["endpoints"]["evidencePath"]); evidence_ok=sha_file(ev)==p["endpoints"].get("evidenceSha256")
    else: evidence_ok=False
    if p["endpoints"]["deleteApproved"] and not evidence_ok: raise Refused("approved durable-evidence receipt missing or mismatched")
    temp=None; start=clock(); end=start+MAX_SECONDS
    try:
        if call is None:
            temp=Path(tempfile.mkdtemp(prefix="phase15-stop-"))
            runner=NativeRunner(temp,end,p["runtimeBindings"],clock); call=runner
        adapter=StopAdapter(call,p,clock,MAX_CALLS,end,utc(p["expiresUtc"]),p["runtimeBindings"]["awsCliPath"])
        def recheck_request():
            if sha_file(path,65536)!=raw_hash or approval_digest(p)!=a.approval_sha256: raise Refused("approved request changed after validation",adapter.partial())
            rb=p["runtimeBindings"]
            for file_key,hash_key in (("windowsBoundedCommandPath","windowsBoundedCommandSha256"),("windowsRuntimeContextPath","windowsRuntimeContextSha256"),("awsCliPath","awsCliSha256"),("phase6BoundWatchdogPath","phase6BoundWatchdogSha256"),("phase6WatchdogPath","phase6WatchdogSha256"),("phase6AccountCleanupPath","phase6AccountCleanupSha256")):
                if sha_file(Path(rb[file_key]))!=rb[hash_key]: raise Refused("approved runtime helper changed after validation",adapter.partial())
            if p["endpoints"]["deleteApproved"] and sha_file(Path(p["endpoints"]["evidencePath"]))!=p["endpoints"]["evidenceSha256"]: raise Refused("durable evidence receipt changed before endpoint mutation",adapter.partial())
        adapter.pre_mutation_check=recheck_request
        if isinstance(call,NativeRunner):
            def phase6_wait(seconds):
                cluster=p["emr"]["clusterId"]
                expected=call.phase6.ACCOUNT_BOUND.aws_argv("emr","describe-cluster","--cluster-id",cluster,"--output","json")
                def phase6_runner(command,**kwargs):
                    if command!=expected: raise Refused("Phase 6 watchdog attempted a nonexact EMR read",adapter.partial())
                    response=adapter.aws("emr describe-cluster","--cluster-id",cluster)
                    return __import__("subprocess").CompletedProcess(command,0,json.dumps(response),"")
                return call.phase6.wait_for_terminal(cluster,phase6_runner,clock=clock,sleeper=time.sleep,timeout_seconds=max(1,min(300,int(seconds))))
            adapter.phase6_wait=phase6_wait
        ident=adapter.aws("sts get-caller-identity","--query","{Account:Account,Arn:Arn,UserId:UserId}")
        if (ident.get("Account"),ident.get("Arn"),ident.get("UserId"))!=(ACCOUNT,p["principalArn"],p["principalUserId"]): raise Refused("fresh STS caller/account mismatch",adapter.partial())
        before=adapter.inventory()
        adapter.before=before
        return adapter.run(before,a.endpoint_confirmation_sha256,evidence_ok)
    finally:
        if temp:
            import shutil
            shutil.rmtree(temp,ignore_errors=False)

def main(argv=None):
    ap=argparse.ArgumentParser(description=__doc__); ap.add_argument("--request",required=True); ap.add_argument("--approval-sha256",required=True); ap.add_argument("--execute",action="store_true"); ap.add_argument("--confirm-endpoint-deletion",action="store_true"); ap.add_argument("--endpoint-confirmation-sha256"); ap.add_argument("--receipt",required=True); a=ap.parse_args(argv)
    receipt=Path(a.receipt)
    try:
        if not receipt.is_absolute() or receipt.exists() or receipt.is_symlink(): raise Refused("receipt must be an absolute new path")
        for parent in receipt.parents:
            if parent.exists() and (parent.is_symlink() or getattr(parent,"is_junction",lambda:False)()): raise Refused("receipt path reparse component refused")
        result=run_cli(a); raw=json.dumps(result,sort_keys=True,separators=(",",":"))+"\n"
        receipt.parent.mkdir(parents=True,exist_ok=True)
        with receipt.open("x",encoding="utf-8",newline="\n") as f: f.write(raw); f.flush(); os.fsync(f.fileno())
        print(raw,end=""); return 0 if result.get("complete", True) else 2
    except Exception as e:
        report=e.report if isinstance(e,Refused) and e.report else {"status":"refused-or-partial","complete":False}
        payload={"error":str(e) if isinstance(e,Refused) else f"{type(e).__name__}; outcome may be uncertain","report":report}
        raw=json.dumps(payload,sort_keys=True,separators=(",",":"))+"\n"
        if receipt.is_absolute() and not receipt.exists() and not receipt.is_symlink():
            try:
                for parent in receipt.parents:
                    if parent.exists() and (parent.is_symlink() or getattr(parent,"is_junction",lambda:False)()): raise OSError("receipt reparse path")
                receipt.parent.mkdir(parents=True,exist_ok=True)
                with receipt.open("x",encoding="utf-8",newline="\n") as f: f.write(raw); f.flush(); os.fsync(f.fileno())
            except OSError: pass
        print(raw,end="",file=sys.stderr); return 2
if __name__=="__main__": raise SystemExit(main())

