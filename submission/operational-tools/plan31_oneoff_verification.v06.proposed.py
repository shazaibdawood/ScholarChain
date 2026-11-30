#!/usr/bin/env python3
"""Single bounded Plan31 synthetic verification task; task-local candidate, no effect authority by itself."""
from __future__ import annotations
import argparse, hashlib, json, os, re, subprocess, sys, time, uuid
from datetime import datetime, timezone, timedelta
from pathlib import Path

ACCOUNT="001531385091"; REGION="us-east-2"; PROFILE="scholarchain-readiness"
TASK_ADDR="aws_ecs_task_definition.verification_smoke[0]"; SG_ADDR="aws_security_group.verification_smoke[0]"
EGRESS_ADDR="aws_vpc_security_group_egress_rule.verification_smoke_https[0]"
TASK_FAMILY="scholarchain-course-verification-smoke"; EXEC_ROLE="arn:aws:iam::001531385091:role/scholarchain-course-ecs-execution"
TASK_NAME="verification-smoke"; LOG_GROUP="/scholarchain/course/verification"; LOG_PREFIX="plan31-verification-smoke"
RUN_SECONDS=600; POLL_RESERVE=60; POLL_SECONDS=10; MAX_CAPTURE=1_048_576
SHA_RE=re.compile(r"^[0-9a-f]{64}$")
class Refused(Exception): pass

def sha(raw): return hashlib.sha256(raw).hexdigest()
def canon(obj): return (json.dumps(obj,sort_keys=True,separators=(",",":"))+"\n").encode("utf-8")
def pairs_no_dupes(pairs):
    out={}
    for k,v in pairs:
        if k in out: raise Refused("duplicate_json_key")
        out[k]=v
    return out
def read_json(path,cap=2_097_152):
    raw=Path(path).read_bytes()
    if len(raw)>cap: raise Refused("input_size_limit")
    try: return json.loads(raw.decode("utf-8"),object_pairs_hook=pairs_no_dupes),raw
    except Exception: raise Refused("invalid_json_input") from None
def write_new(path,raw):
    p=Path(path); p.parent.mkdir(parents=True,exist_ok=True)
    with p.open("xb") as f: f.write(raw); f.flush(); os.fsync(f.fileno())
def need(ok,reason):
    if not ok: raise Refused(reason)
def utc(): return datetime.now(timezone.utc)
def parse_utc(v):
    if type(v) is not str: raise Refused("utc_required")
    try: d=datetime.fromisoformat(v.replace("Z","+00:00"))
    except ValueError: raise Refused("utc_invalid") from None
    if d.tzinfo is None: raise Refused("utc_timezone_required")
    return d.astimezone(timezone.utc)

def derive_plan_spec(plan):
    changes=plan.get("resource_changes"); need(type(changes) is list,"plan_resource_changes")
    by={r.get("address"):r for r in changes if type(r) is dict}
    for address in (TASK_ADDR,SG_ADDR,EGRESS_ADDR): need(address in by,"plan_resource_missing_"+address)
    task=by[TASK_ADDR]; sg=by[SG_ADDR]; eg=by[EGRESS_ADDR]
    need(task.get("change",{}).get("actions")==["create"],"task_definition_plan_action")
    need(sg.get("change",{}).get("actions")==["create"],"security_group_plan_action")
    need(eg.get("change",{}).get("actions")==["create"],"egress_plan_action")
    after=task["change"].get("after"); need(type(after) is dict,"task_definition_plan_after")
    try: containers=json.loads(after["container_definitions"],object_pairs_hook=pairs_no_dupes)
    except Exception: raise Refused("task_container_json_invalid") from None
    need(type(containers) is list and len(containers)==1,"plan_container_count")
    c=containers[0]; env={e.get("name"):e.get("value") for e in c.get("environment",[]) if type(e) is dict}
    cfg=env.get("SCHOLARCHAIN_PRODUCTION_CONFIG_JSON"); need(type(cfg) is str,"plan_synthetic_config_missing")
    need(env.get("SCHOLARCHAIN_SERVICE_ROLE")=="verification","plan_service_role")
    need(after.get("family")==TASK_FAMILY and str(after.get("cpu"))=="1024" and str(after.get("memory"))=="2048","plan_task_family_size")
    need(after.get("network_mode")=="awsvpc" and after.get("requires_compatibilities")==["FARGATE"] and after.get("task_role_arn") is None,"plan_task_platform_or_role")
    need(after.get("execution_role_arn")==EXEC_ROLE,"plan_execution_role")
    need(c.get("name")==TASK_NAME and c.get("essential") is True and c.get("readonlyRootFilesystem") is True,"plan_container_identity")
    need(c.get("mountPoints")==[{"sourceVolume":"verification-smoke-tmp","containerPath":"/tmp","readOnly":False}],"plan_container_mount")
    logs=c.get("logConfiguration",{}); options=logs.get("options",{})
    need(logs.get("logDriver")=="awslogs" and options.get("awslogs-group")==LOG_GROUP and options.get("awslogs-region")==REGION and options.get("awslogs-stream-prefix")==LOG_PREFIX,"plan_log_binding")
    image=c.get("image"); need(type(image) is str and image.endswith("@sha256:241dd6a18e90ca516de48c209bc40ad31838c264c81ab763480b676be4af580e"),"plan_image_leaf")
    outputs=plan.get("planned_values",{}).get("outputs",{})
    cluster=outputs.get("verification_smoke_cluster_arn",{}).get("value")
    subnets=outputs.get("verification_smoke_public_subnet_ids",{}).get("value")
    need(cluster=="arn:aws:ecs:us-east-2:001531385091:cluster/scholarchain-course","plan_cluster_output")
    need(subnets==["subnet-024f684801d4bfe62","subnet-0e6fc61fb6bd4df13"],"plan_subnet_output")
    sga=sg["change"].get("after",{}); ega=eg["change"].get("after",{})
    need(sga.get("name")=="scholarchain-course-verification-smoke" and sga.get("ingress")==[],"plan_security_group_ingress")
    need(sga.get("vpc_id")=="vpc-02d4116335d001350","plan_security_group_vpc")
    need(ega.get("ip_protocol")=="tcp" and ega.get("from_port")==443 and ega.get("to_port")==443 and ega.get("cidr_ipv4")=="0.0.0.0/0","plan_egress_scope")
    return {"taskDefinitionAddress":TASK_ADDR,"family":TASK_FAMILY,"cpu":"1024","memory":"2048","networkMode":"awsvpc","executionRoleArn":EXEC_ROLE,"image":image,"containerName":TASK_NAME,"configSha256":sha(cfg.encode()),"logGroup":LOG_GROUP,"logPrefix":LOG_PREFIX,"clusterArn":cluster,"subnetIds":subnets,"securityGroupVpcId":sga["vpc_id"],"securityGroupName":sga["name"]}

def verify_context(ctx,ctx_raw,recipe,recipe_raw,approval,approval_raw,approval_sha):
    need(recipe.get("schema")=="scholarchain.plan31.oneoff-task-recipe.v2" and recipe.get("status")=="PROPOSED_NOT_AUTHORIZED","recipe_status")
    need(approval.get("schema")=="scholarchain.plan31.oneoff-task-approval.v1" and approval.get("status")=="HUMAN_APPROVED_EXACT_ONE_TASK","approval_status")
    need(SHA_RE.fullmatch(approval_sha or "") and sha(approval_raw)==approval_sha,"approval_hash")
    need(ctx.get("schema")=="scholarchain.plan31.oneoff-task-context.v1" and ctx.get("status")=="POSTAPPLY_BINDINGS_VERIFIED","context_status")
    plan=ctx.get("plan",{}); source=ctx.get("source",{}); ident=ctx.get("identity",{}); applied=ctx.get("apply",{})
    need(plan.get("binarySha256")==recipe.get("plan",{}).get("binarySha256"),"plan_binary_binding")
    need(plan.get("jsonSha256")==recipe.get("plan",{}).get("jsonSha256"),"plan_json_binding")
    need(source.get("commit")==recipe.get("source",{}).get("commit") and source.get("tree")==recipe.get("source",{}).get("tree"),"source_binding")
    need(approval.get("recipeSha256")==sha(recipe_raw),"approval_recipe_hash")
    for k in ("binarySha256","jsonSha256","receiptSha256"):
        need(approval.get("plan",{}).get(k)==plan.get(k),"approval_plan_"+k)
    need(applied.get("status")=="SUCCEEDED" and applied.get("planSha256")==plan.get("binarySha256") and applied.get("planJsonSha256")==plan.get("jsonSha256"),"apply_receipt_binding")
    ar,araw=read_json(applied.get("receiptPath",""),65536)
    need(sha(araw)==applied.get("receiptSha256") and ar.get("status")=="SUCCEEDED" and ar.get("planSha256")==plan.get("binarySha256"),"apply_receipt_content")
    need(ident.get("account")==ACCOUNT and ident.get("region")==REGION and ident.get("profile")==PROFILE,"identity_context")
    need(approval.get("account")==ACCOUNT and approval.get("region")==REGION and approval.get("profile")==PROFILE,"approval_account_region")
    need(approval.get("expectedPrincipalArn")==ident.get("expectedPrincipalArn") and approval.get("expectedPrincipalUserId")==ident.get("expectedPrincipalUserId"),"approval_principal")
    need(approval.get("taskCount")==1 and approval.get("maxDurationSeconds")==RUN_SECONDS,"approval_task_bounds")
    need(approval.get("rootFinalAttemptDeadlineUtc")==ctx.get("rootFinalAttemptDeadlineUtc"),"approval_root_deadline")
    need(recipe.get("task",{}).get("rootFinalAttemptDeadlineUtc")==ctx.get("rootFinalAttemptDeadlineUtc"),"recipe_root_deadline_binding")
    root_deadline=parse_utc(ctx.get("rootFinalAttemptDeadlineUtc")); now=utc()
    need(now+timedelta(seconds=RUN_SECONDS)<=root_deadline,"root_deadline_600s_not_fit")
    need(now<parse_utc(approval.get("expiresUtc")),"approval_expired")
    paths=ctx.get("paths",{}); need(paths.get("plan") and paths.get("planJson") and paths.get("planReceipt") and applied.get("receiptPath"),"paths_missing")
    for path,key in ((paths["plan"],"binarySha256"),(paths["planJson"],"jsonSha256"),(paths["planReceipt"],"receiptSha256"),(applied["receiptPath"],"receiptSha256")):
        need(sha(Path(path).read_bytes())==(plan.get(key) if path!=applied["receiptPath"] else applied.get(key)),"artifact_hash_"+key)
    try: receipt=dict(line.split("=",1) for line in Path(paths["planReceipt"]).read_text(encoding="utf-8").splitlines() if "=" in line)
    except Exception: raise Refused("plan_receipt_parse") from None
    need(receipt.get("plan_sha256")==plan.get("binarySha256") and receipt.get("source_sha")==source.get("commit"),"plan_receipt_binding")
    plan_json,_=read_json(paths["planJson"],20_000_000); spec=derive_plan_spec(plan_json)
    need(recipe.get("derivedPlanSpec")==spec,"recipe_plan_spec_mismatch")
    # Current source/executable pins are local-only checks; no test/update is run here.
    root=Path(source["gitRoot"]); need(root.resolve()==root,"source_root_reparse")
    cp=subprocess.run([source["gitPath"],"-C",str(root),"rev-parse","HEAD"],capture_output=True,check=False,timeout=10)
    need(cp.returncode==0 and cp.stdout.decode().strip()==source["commit"],"source_head")
    cp=subprocess.run([source["gitPath"],"-C",str(root),"status","--porcelain"],capture_output=True,check=False,timeout=10)
    need(cp.returncode==0 and cp.stdout==b"","source_dirty")
    for key in ("awsCliPath","terraformPath","taskRunnerPath","gitPath"):
        need(sha(Path(source[key]).read_bytes())==source[key.replace("Path","Sha256")],"source_tool_hash_"+key)
    return spec,root_deadline

class AwsCli:
    def __init__(self,source,profile,out):
        self.source=source; self.profile=profile; self.out=Path(out); self.count=0; self.run_count=0; self.stop_count=0
        self.env={k:os.environ[k] for k in ("PATH","SYSTEMROOT","WINDIR","USERPROFILE","HOMEDRIVE","HOMEPATH","TEMP","TMP","APPDATA","LOCALAPPDATA") if k in os.environ}
        self.env.update({"AWS_PROFILE":profile,"AWS_REGION":REGION,"AWS_DEFAULT_REGION":REGION,"AWS_MAX_ATTEMPTS":"1","AWS_RETRY_MODE":"standard","AWS_PAGER":"","AWS_CLI_AUTO_PROMPT":"off","AWS_EC2_METADATA_DISABLED":"true"})
    def call(self,svc,op,args,deadline,cap=MAX_CAPTURE):
        if svc=="ecs" and op=="run-task": self.run_count+=1; need(self.run_count==1,"run_task_duplicate")
        if svc=="ecs" and op=="stop-task": self.stop_count+=1; need(self.stop_count==1,"stop_task_duplicate")
        rem=deadline-time.monotonic(); need(rem>0,"deadline_before_"+op)
        self.count+=1; label=f"{self.count:02d}-{svc}-{op}"; cli=self.source["awsCliPath"]
        argv=[cli,svc,op,"--region",REGION,*args,"--output","json","--no-cli-pager","--no-cli-auto-prompt","--no-paginate","--cli-connect-timeout","5","--cli-read-timeout",str(max(1,min(15,int(rem))))]
        start=utc().isoformat()
        try: p=subprocess.run(argv,env=self.env,stdin=subprocess.DEVNULL,stdout=subprocess.PIPE,stderr=subprocess.PIPE,timeout=min(20,rem),check=False)
        except subprocess.TimeoutExpired: raise Refused("call_timeout_"+label) from None
        need(len(p.stdout)<=cap and len(p.stderr)<=65536,"response_cap_"+label)
        write_new(self.out/(label+".stdout.private.json"),p.stdout); write_new(self.out/(label+".stderr.private.txt"),p.stderr)
        write_new(self.out/(label+".receipt.json"),canon({"operation":label,"argvSha256":sha(canon({"argv":argv})),"startedUtc":start,"finishedUtc":utc().isoformat(),"exitCode":p.returncode,"stdoutBytes":len(p.stdout),"stdoutSha256":sha(p.stdout),"stderrBytes":len(p.stderr),"stderrSha256":sha(p.stderr)}))
        need(p.returncode==0,"call_failed_"+label)
        try:return json.loads(p.stdout.decode("utf-8"),object_pairs_hook=pairs_no_dupes)
        except Exception:raise Refused("response_json_"+label) from None

class RealAdapter:
    def __init__(self,ctx,out): self.ctx=ctx; self.cli=AwsCli(ctx["source"],ctx["identity"]["profile"],out); self.out=Path(out)
    def call(self,*args,**kwargs): return self.cli.call(*args,**kwargs)
    def terraform_outputs(self,deadline):
        s=self.ctx["source"]; rem=deadline-time.monotonic(); need(rem>0,"terraform_output_deadline")
        env={k:os.environ[k] for k in ("PATH","SYSTEMROOT","WINDIR","USERPROFILE","HOMEDRIVE","HOMEPATH","TEMP","TMP") if k in os.environ}
        env.update({"TF_DATA_DIR":s["tfDataDir"],"TF_WORKSPACE":"default","TF_IN_AUTOMATION":"1","TF_CLI_CONFIG_FILE":"/dev/null"})
        p=subprocess.run([s["terraformPath"],"-chdir="+s["terraformRoot"],"output","-json"],env=env,stdin=subprocess.DEVNULL,stdout=subprocess.PIPE,stderr=subprocess.PIPE,timeout=min(20,rem),check=False)
        need(p.returncode==0 and len(p.stdout)<=MAX_CAPTURE and len(p.stderr)<=65536,"terraform_output_failed")
        write_new(self.out/"terraform-output.stdout.private.json",p.stdout);write_new(self.out/"terraform-output.stderr.private.txt",p.stderr)
        try:return json.loads(p.stdout.decode("utf-8"),object_pairs_hook=pairs_no_dupes)
        except Exception:raise Refused("terraform_output_json") from None

def task_identity(task,run_id,cluster,taskdef,require_tags,plan_sha):
    arn=task.get("taskArn"); need(type(arn) is str and re.fullmatch(r"arn:aws:ecs:us-east-2:001531385091:task/[A-Za-z0-9_-]{1,255}/[A-Za-z0-9-]{1,64}",arn),"task_arn")
    need(task.get("clusterArn")==cluster and task.get("taskDefinitionArn")==taskdef and task.get("startedBy")==run_id,"task_identity")
    if require_tags:
        tags=task.get("tags");need(type(tags) is list,"task_tags")
        values={x.get("key"):x.get("value") for x in tags if type(x) is dict}
        need(values.get("plan31-run-id")==run_id and values.get("plan-sha256")==plan_sha,"task_tags_binding")
    return arn

def actual_image_digest(task,spec,required=False):
    containers=task.get("containers")
    if type(containers) is not list or len(containers)!=1:
        if required: raise Refused("observed_container_shape")
        return None
    digest=containers[0].get("imageDigest")
    if digest is None and not required: return None
    leaf=spec["image"].rsplit("@",1)[-1]
    need(type(digest) is str and digest==leaf,"observed_image_digest_mismatch")
    return digest

def validate_task_definition(resp,arn,spec):
    td=resp.get("taskDefinition"); need(type(td) is dict and td.get("taskDefinitionArn")==arn and td.get("family")==spec["family"] and td.get("status")=="ACTIVE","taskdef_identity")
    need(str(td.get("cpu"))==spec["cpu"] and str(td.get("memory"))==spec["memory"] and td.get("networkMode")=="awsvpc","taskdef_size")
    need(td.get("requiresCompatibilities")==["FARGATE"] and td.get("runtimePlatform",{}).get("operatingSystemFamily")=="LINUX" and td.get("runtimePlatform",{}).get("cpuArchitecture")=="X86_64","taskdef_platform")
    need(td.get("taskRoleArn") in (None,"") and td.get("executionRoleArn")==spec["executionRoleArn"],"taskdef_roles")
    cs=td.get("containerDefinitions"); need(type(cs) is list and len(cs)==1,"taskdef_containers")
    c=cs[0]; need(c.get("name")==spec["containerName"] and c.get("image")==spec["image"] and c.get("essential") is True and c.get("readonlyRootFilesystem") is True,"container_binding")
    env={x.get("name"):x.get("value") for x in c.get("environment",[]) if type(x) is dict}
    need(sha(env.get("SCHOLARCHAIN_PRODUCTION_CONFIG_JSON","").encode())==spec["configSha256"] and env.get("SCHOLARCHAIN_SERVICE_ROLE")=="verification","container_config")
    need(c.get("mountPoints")==[{"sourceVolume":"verification-smoke-tmp","containerPath":"/tmp","readOnly":False}],"container_mount")
    log=c.get("logConfiguration",{}); opts=log.get("options",{})
    need(log.get("logDriver")=="awslogs" and opts.get("awslogs-group")==spec["logGroup"] and opts.get("awslogs-region")==REGION and opts.get("awslogs-stream-prefix")==spec["logPrefix"],"container_logs")

def validate_sg(resp,sgid,spec):
    rows=resp.get("SecurityGroups"); need(type(rows) is list and len(rows)==1,"sg_count")
    sg=rows[0]; need(sg.get("GroupId")==sgid and sg.get("VpcId")==spec["securityGroupVpcId"] and sg.get("GroupName")==spec["securityGroupName"],"sg_identity")
    need(sg.get("IpPermissions")==[],"sg_ingress")
    es=sg.get("IpPermissionsEgress"); need(type(es) is list and len(es)==1,"sg_egress_count")
    e=es[0];need(e.get("IpProtocol")=="tcp" and e.get("FromPort")==443 and e.get("ToPort")==443 and e.get("IpRanges")==[{"CidrIp":"0.0.0.0/0"}],"sg_egress")

def execute(ctx,recipe,approval,approval_sha,adapter,out,clock=time.monotonic,sleep=time.sleep):
    spec=recipe["derivedPlanSpec"]; root_deadline=parse_utc(ctx["rootFinalAttemptDeadlineUtc"])
    out=Path(out);need(not out.exists() and not out.is_symlink(),"evidence_directory_must_be_new");out.mkdir(parents=True,exist_ok=False)
    result={"schema":"scholarchain.plan31.oneoff-verification-result.v1","status":"PRECHECK","planSha256":ctx["plan"]["binarySha256"],"runTaskCalls":0,"taskArn":None}
    taskarn=None; hard=None; cleanup_deadline=None
    write_new(out/"execution-intent.json",canon({"schema":"scholarchain.plan31.oneoff-execution-intent.v1","planSha256":ctx["plan"]["binarySha256"],"recipeSha256":recipe["_sha256"],"approvalSha256":approval_sha,"taskCount":1,"runSeconds":RUN_SECONDS,"rootDeadlineUtc":ctx["rootFinalAttemptDeadlineUtc"]}))
    try:
        now=utc();need(now+timedelta(seconds=RUN_SECONDS)<=root_deadline,"root_deadline_before_run")
        execution_deadline=None
        def api_call(svc,op,args,deadline,cap=MAX_CAPTURE):
            effective=min(deadline,execution_deadline) if execution_deadline is not None else deadline
            need(utc()<root_deadline,"root_deadline_before_"+op)
            need(clock()<effective,"task_deadline_before_"+op)
            response=adapter.call(svc,op,args,effective,cap=cap)
            need(clock()<=effective,"task_deadline_after_"+op)
            need(utc()<=root_deadline,"root_deadline_after_"+op)
            return response
        identity=api_call("sts","get-caller-identity",["--query","{Account:Account,Arn:Arn,UserId:UserId}"],clock()+60)
        expected=ctx["identity"]
        need(identity.get("Account")==ACCOUNT and identity.get("Arn")==expected["expectedPrincipalArn"] and identity.get("UserId")==expected["expectedPrincipalUserId"],"caller_identity")
        need(utc()<root_deadline,"root_deadline_before_terraform_output"); outputs=adapter.terraform_outputs(clock()+60); need(utc()<=root_deadline and type(outputs) is dict,"terraform_outputs")
        def value(k):
            x=outputs.get(k);need(type(x) is dict and "value" in x,"output_missing_"+k);return x["value"]
        cluster=value("verification_smoke_cluster_arn");subnets=value("verification_smoke_public_subnet_ids");sg=value("verification_smoke_security_group_id");taskdef=value("verification_smoke_task_definition_arn")
        result["taskDefinitionArn"]=taskdef
        need(cluster==spec["clusterArn"] and subnets==spec["subnetIds"],"applied_network_outputs")
        need(type(sg) is str and re.fullmatch(r"sg-[0-9a-f]{8,17}",sg),"applied_sg_output")
        need(type(taskdef) is str and re.fullmatch(r"arn:aws:ecs:us-east-2:001531385091:task-definition/[A-Za-z0-9_-]{1,255}:[1-9][0-9]*",taskdef),"applied_taskdef_output")
        cr=api_call("ecs","describe-clusters",["--clusters",cluster,"--include","STATISTICS"],clock()+60)
        rows=cr.get("clusters");need(cr.get("failures")==[] and type(rows) is list and len(rows)==1 and rows[0].get("clusterArn")==cluster and rows[0].get("status")=="ACTIVE","cluster_precheck")
        td=api_call("ecs","describe-task-definition",["--task-definition",taskdef,"--include","TAGS"],clock()+60);validate_task_definition(td,taskdef,spec)
        sg_resp=api_call("ec2","describe-security-groups",["--group-ids",sg],clock()+60);validate_sg(sg_resp,sg,spec)
        need(utc()+timedelta(seconds=RUN_SECONDS)<=root_deadline,"root_deadline_now")
        run_id="plan31-verify-"+uuid.uuid4().hex; token=sha((run_id+ctx["plan"]["binarySha256"]+approval_sha).encode())
        net=json.dumps({"awsvpcConfiguration":{"subnets":subnets,"securityGroups":[sg],"assignPublicIp":"ENABLED"}},separators=(",",":"))
        args=["--cluster",cluster,"--task-definition",taskdef,"--launch-type","FARGATE","--count","1","--started-by",run_id,"--client-token",token,"--network-configuration",net,"--tags",f"key=plan31-run-id,value={run_id}",f"key=plan-sha256,value={ctx['plan']['binarySha256']}"]
        started=clock(); hard=started+RUN_SECONDS; execution_deadline=hard; work=hard-POLL_RESERVE; cleanup_deadline=hard-30
        write_new(out/"run-task-intent.json",canon({"schema":"scholarchain.plan31.run-task-intent.v1","runId":run_id,"clientTokenSha256":sha(token.encode()),"clusterArn":cluster,"taskDefinitionArn":taskdef,"count":1,"planSha256":ctx["plan"]["binarySha256"]}))
        result.update({"status":"RUN_TASK_IN_FLIGHT","runId":run_id,"runTaskCalls":1,"startedUtc":utc().isoformat()})
        try: rr=api_call("ecs","run-task",args,hard)
        except Exception:
            result["status"]="RUN_TASK_UNKNOWN_NO_RETRY";raise
        tasks=rr.get("tasks");need(rr.get("failures")==[] and type(tasks) is list and len(tasks)==1,"run_task_response")
        task=tasks[0];taskarn=task_identity(task,run_id,cluster,taskdef,False,ctx["plan"]["binarySha256"]);result["taskArn"]=taskarn
        terminal=None;last=task
        while clock()<work:
            d=api_call("ecs","describe-tasks",["--cluster",cluster,"--tasks",taskarn,"--include","TAGS"],work)
            ts=d.get("tasks");need(d.get("failures")==[] and type(ts) is list and len(ts)==1,"describe_tasks_shape")
            last=ts[0];task_identity(last,run_id,cluster,taskdef,True,ctx["plan"]["binarySha256"])
            observed_digest=actual_image_digest(last,spec,required=last.get("lastStatus")=="STOPPED")
            if observed_digest is not None: result["observedImageDigest"]=observed_digest
            status=last.get("lastStatus");need(status in ("PROVISIONING","PENDING","ACTIVATING","RUNNING","DEACTIVATING","STOPPING","STOPPED"),"task_status_unknown")
            if status=="STOPPED":terminal=last;break
            sleep(min(POLL_SECONDS,max(0,work-clock())))
        if terminal is None:
            # The stop reserve is inside the same 600-second deadline. Stop only after an ownership-verified read.
            d=api_call("ecs","describe-tasks",["--cluster",cluster,"--tasks",taskarn,"--include","TAGS"],cleanup_deadline)
            ts=d.get("tasks");need(d.get("failures")==[] and type(ts) is list and len(ts)==1,"stop_ownership_read")
            last=ts[0];task_identity(last,run_id,cluster,taskdef,True,ctx["plan"]["binarySha256"])
            if last.get("lastStatus")!="STOPPED":
                api_call("ecs","stop-task",["--cluster",cluster,"--task",taskarn,"--reason","Plan31 one-off verification deadline"],cleanup_deadline)
                result["stoppedForDeadline"]=True
                for _ in range(10):
                    if clock()>=hard:break
                    d=api_call("ecs","describe-tasks",["--cluster",cluster,"--tasks",taskarn,"--include","TAGS"],cleanup_deadline)
                    ts=d.get("tasks");need(d.get("failures")==[] and type(ts) is list and len(ts)==1,"terminal_confirmation")
                    last=ts[0];task_identity(last,run_id,cluster,taskdef,True,ctx["plan"]["binarySha256"])
                    if last.get("lastStatus")=="STOPPED":break
                    sleep(min(2,max(0,hard-clock())))
            terminal=last if last.get("lastStatus")=="STOPPED" else None
        taskid=taskarn.rsplit("/",1)[-1];stream=f"{spec['logPrefix']}/{TASK_NAME}/{taskid}"
        log=api_call("logs","get-log-events",["--log-group-name",LOG_GROUP,"--log-stream-name",stream,"--start-from-head","--limit","10"],hard,cap=MAX_CAPTURE)
        events=log.get("events");need(type(events) is list and len(events)<=10,"log_events_shape")
        expected={"health":200,"ready":200,"metricsUnauthorized":401,"metricsAuthorized":200};matched=False
        for event in events:
            msg=event.get("message") if type(event) is dict else None
            if type(msg) is str and len(msg.encode())<=4096:
                try:
                    x=json.loads(msg,object_pairs_hook=pairs_no_dupes)
                    if type(x) is dict and set(x)==set(expected) and x==expected:matched=True
                except Exception: pass
        c=(terminal or last).get("containers",[]);observed_digest=actual_image_digest(terminal or last,spec,required=True)
        ok=(terminal is not None and not result.get("stoppedForDeadline") and len(c)==1 and c[0].get("name")==TASK_NAME and c[0].get("exitCode")==0 and matched)
        result.update({"status":"PASS" if ok else "FAILED_OR_INCOMPLETE","terminalStatus":(terminal or last).get("lastStatus"),"containerExitCode":c[0].get("exitCode") if len(c)==1 else None,"observedImageDigest":observed_digest,"healthProjection":expected if matched else None,"logGroup":LOG_GROUP,"logStream":stream,"finishedUtc":utc().isoformat()})
        return result
    except Exception as exc:
        if result.get("status")!="RUN_TASK_UNKNOWN_NO_RETRY":result["status"]="REFUSED_OR_INCOMPLETE"
        if taskarn is not None and hard is not None and cleanup_deadline is not None and clock()<cleanup_deadline:
            # If an error occurs after the task ARN is identity-bound, make one ownership read
            # and one stop at most. A failed/unknown RunTask has no ARN and is never retried.
            try:
                d=api_call("ecs","describe-tasks",["--cluster",spec["clusterArn"],"--tasks",taskarn,"--include","TAGS"],cleanup_deadline)
                ts=d.get("tasks");need(d.get("failures")==[] and type(ts) is list and len(ts)==1,"failure_stop_ownership_read")
                owned=ts[0];task_identity(owned,result["runId"],spec["clusterArn"],result["taskDefinitionArn"],True,ctx["plan"]["binarySha256"])
                if owned.get("lastStatus")!="STOPPED":
                    api_call("ecs","stop-task",["--cluster",spec["clusterArn"],"--task",taskarn,"--reason","Plan31 one-off verification failure cleanup"],cleanup_deadline)
                    result["stopRequestedAfterFailure"]=True
                    for _ in range(5):
                        if clock()>=cleanup_deadline: break
                        d=api_call("ecs","describe-tasks",["--cluster",spec["clusterArn"],"--tasks",taskarn,"--include","TAGS"],cleanup_deadline)
                        ts=d.get("tasks");need(d.get("failures")==[] and type(ts) is list and len(ts)==1,"failure_stop_terminal_read")
                        owned=ts[0];task_identity(owned,result["runId"],spec["clusterArn"],result["taskDefinitionArn"],True,ctx["plan"]["binarySha256"])
                        if owned.get("lastStatus")=="STOPPED": break
                        sleep(min(2,max(0,cleanup_deadline-clock())))
                result["terminalStatusAfterFailure"]=owned.get("lastStatus")
            except Exception as cleanup_exc:
                result["ownedStopStatus"]="UNKNOWN_OR_UNCONFIRMED"
                result["cleanupReason"]=str(cleanup_exc)[:120]
        result["reason"]=str(exc)[:200];result["finishedUtc"]=utc().isoformat();return result
    finally: write_new(out/"result.json",canon(result))

def main(argv=None):
    p=argparse.ArgumentParser();p.add_argument("--context",required=True);p.add_argument("--recipe",required=True);p.add_argument("--approval",required=True);p.add_argument("--approval-sha256",required=True);p.add_argument("--output",required=True);p.add_argument("--execute-reviewed-task",action="store_true");a=p.parse_args(argv)
    if not a.execute_reviewed_task:raise SystemExit("refused: explicit --execute-reviewed-task required")
    try:
        ctx,ctxraw=read_json(a.context);recipe,reciperaw=read_json(a.recipe);approval,approvalraw=read_json(a.approval)
        recipe["_sha256"]=sha(reciperaw)
        verify_context(ctx,ctxraw,recipe,reciperaw,approval,approvalraw,a.approval_sha256)
        need(sha(approvalraw)==a.approval_sha256 and SHA_RE.fullmatch(a.approval_sha256),"approval_hash")
        need(approval.get("schema")=="scholarchain.plan31.oneoff-task-approval.v1" and approval.get("status")=="HUMAN_APPROVED_EXACT_ONE_TASK","approval_not_exact")
        need(approval.get("recipeSha256")==sha(reciperaw),"approval_recipe_hash")
        need(ctx.get("schema")=="scholarchain.plan31.oneoff-task-context.v1" and ctx.get("status")=="POSTAPPLY_BINDINGS_VERIFIED","context_not_postapply")
        plan=ctx["plan"];src=ctx["source"];apply=ctx["apply"]
        need(plan["binarySha256"]==recipe["plan"]["binarySha256"] and plan["jsonSha256"]==recipe["plan"]["jsonSha256"] and plan["receiptSha256"]==recipe["plan"]["receiptSha256"],"context_plan_mismatch")
        need(apply.get("status")=="SUCCEEDED" and apply.get("planSha256")==plan["binarySha256"] and apply.get("planJsonSha256")==plan["jsonSha256"],"apply_receipt_status")
        for key in ("binaryPath","jsonPath","receiptPath"):
            expected=plan[key.replace("Path","Sha256")]
            need(sha(Path(plan[key]).read_bytes())==expected,"plan_file_hash_"+key)
        appath=apply["receiptPath"];need(sha(Path(appath).read_bytes())==apply["receiptSha256"],"apply_receipt_hash")
        pjson,_=read_json(plan["jsonPath"],20_000_000);spec=derive_plan_spec(pjson)
        need(recipe["derivedPlanSpec"]==spec,"recipe_derived_spec_mismatch")
        need(approval.get("plan")=={"binarySha256":plan["binarySha256"],"jsonSha256":plan["jsonSha256"],"receiptSha256":plan["receiptSha256"]},"approval_plan_mismatch")
        need(approval.get("account")==ACCOUNT and approval.get("region")==REGION and approval.get("profile")==PROFILE and approval.get("taskCount")==1 and approval.get("maxDurationSeconds")==RUN_SECONDS,"approval_scope")
        need(approval.get("expectedPrincipalArn")==ctx["identity"]["expectedPrincipalArn"] and approval.get("expectedPrincipalUserId")==ctx["identity"]["expectedPrincipalUserId"],"approval_identity")
        root_deadline=parse_utc(ctx["rootFinalAttemptDeadlineUtc"]);need(approval.get("rootFinalAttemptDeadlineUtc")==ctx["rootFinalAttemptDeadlineUtc"],"approval_deadline_binding")
        now=utc();need(now+timedelta(seconds=RUN_SECONDS)<=root_deadline and now<parse_utc(approval["expiresUtc"]),"execution_window")
        # Source/tool pins are local read-only checks; no validation/tests are launched here.
        root=Path(src["gitRoot"]);git=src["gitPath"]
        need(subprocess.run([git,"-C",str(root),"rev-parse","HEAD"],capture_output=True,timeout=10).stdout.decode().strip()==src["commit"],"source_head")
        need(subprocess.run([git,"-C",str(root),"status","--porcelain"],capture_output=True,timeout=10).stdout==b"","source_dirty")
        for pathkey,hashkey in (("awsCliPath","awsCliSha256"),("terraformPath","terraformSha256"),("taskRunnerPath","taskRunnerSha256"),("gitPath","gitSha256")):
            need(sha(Path(src[pathkey]).read_bytes())==src[hashkey],"tool_hash_"+pathkey)
        adapter=RealAdapter(ctx,a.output);result=execute(ctx,recipe,approval,a.approval_sha256,adapter,a.output)
        safe={k:result[k] for k in ("status","taskArn","runId","terminalStatus","containerExitCode","healthProjection","reason") if k in result}
        print(json.dumps(safe,sort_keys=True,separators=(",",":")));return 0 if result.get("status")=="PASS" else 2
    except Exception as exc:
        print(json.dumps({"status":"REFUSED_BEFORE_EFFECT","reason":str(exc)[:200]},sort_keys=True,separators=(",",":")),file=sys.stderr);return 2
if __name__=="__main__":raise SystemExit(main())
