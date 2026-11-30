"""One-shot, exact-scope EMR prerequisite supervisor (isolated proposal)."""
from __future__ import annotations
import argparse, hashlib, importlib.util, json, os, re, subprocess, sys, time
from datetime import datetime, timedelta, timezone
from pathlib import Path

SCHEMA = "scholarchain.phase15.emr-campaign-supervisor.v4"
HEX64 = re.compile(r"^[0-9a-f]{64}$")
HEX40 = re.compile(r"^[0-9a-f]{40}$")
CLUSTER_ID = re.compile(r"^j-[A-Z0-9]{8,24}$")
MAX_CAMPAIGN_SECONDS, STOP_BY_SECONDS, STOP_BUDGET_SECONDS, STOP_TAIL_SECONDS = 8100, 7200, 900, 300
MAX_APPLY_RUNTIME_SECONDS, MAX_STABILIZATION_SECONDS, MAX_AWS_CALLS, MAX_CANDIDATES = 1800, 600, 80, 50
MAX_CAPTURE_BYTES = 262144
ACTIVE = {"STARTING", "BOOTSTRAPPING", "RUNNING", "WAITING", "TERMINATING"}
TERMINAL = {"TERMINATED", "TERMINATED_WITH_ERRORS"}

class Refused(RuntimeError): pass

def digest_doc(doc):
    body = dict(doc); body.pop("approvalSha256", None)
    return hashlib.sha256(json.dumps(body, sort_keys=True, separators=(",", ":")).encode()).hexdigest()

def utc(s):
    try:
        d = datetime.fromisoformat(s.replace("Z", "+00:00"))
        if d.tzinfo is None or d.utcoffset() is None: raise ValueError()
        return d.astimezone(timezone.utc)
    except (AttributeError, ValueError): raise Refused("invalid UTC timestamp") from None

def validate_request(d, approval_sha, *, allow_existing_evidence=False):
    exact = {"schema","approvalStatus","approvalSha256","expiresUtc","account","profile","region","principalArn","source","plan","runtime","apply","campaign","cluster","approval","evidenceRoot","runtimeBindings"}
    if type(d) is not dict or set(d) != exact: raise Refused("campaign request exact schema required")
    if d["schema"] != SCHEMA or d["approvalStatus"] != "HUMAN_APPROVED_EXACT_CAMPAIGN": raise Refused("exact human-approved campaign request required")
    if not HEX64.fullmatch(str(approval_sha)) or d["approvalSha256"] != approval_sha or digest_doc(d) != approval_sha: raise Refused("request digest mismatch")
    if utc(d["expiresUtc"]) <= datetime.now(timezone.utc): raise Refused("campaign approval expired")
    if (d["account"],d["profile"],d["region"]) != ("001531385091","scholarchain-readiness","us-east-2"): raise Refused("account/profile/region mismatch")
    if type(d["principalArn"]) is not str or not d["principalArn"].startswith("arn:aws:sts::001531385091:"): raise Refused("STS principal required")
    shapes = {
        "source":{"commit","tree","root","clean"}, "plan":{"path","sha256","receiptPath","receiptSha256","safeShowJsonPath","safeShowJsonSha256"},
        "runtime":{"terraformConfigurationSha256","tfvarsSha256","providerLockSha256","backendReceiptSha256","stateSha256","stateLineage","stateSerial","tfDataDir","workspace"},
        "apply":{"argv","workingDirectory","environment","maxRuntimeSeconds","maxStabilizationSeconds"},
        "campaign":{"originalArmStartedUtc","maxSeconds","stopByElapsedSeconds","stopBudgetSeconds","stopTailSeconds","noClockReset","creationWindowMaxSeconds","abCompletionSignalPath","abLiveRunnerPath","abLiveRunnerSha256","abRunIds","abExperimentIds","abSourceSha256","abDatasetSha256ByProfile"},
        "cluster":{"name","ownershipTags","terminationProtectionChangeApproved","clusterTerminationApproved"},
        "approval":{"sourcePersonalPlanSignoffSha256","planReviewSha256","deploymentDescriptorSha256","applyApprovalSha256"},
        "runtimeBindings":{"pythonPath","pythonSha256","bashPath","bashSha256","awsCliPath","awsCliSha256","boundedCommandPath","boundedCommandSha256","runtimeContextPath","runtimeContextSha256","stopCliPath","stopCliSha256","sourceSupervisorSha256"}}
    for k,v in shapes.items():
        if type(d.get(k)) is not dict or set(d[k]) != v: raise Refused(f"{k} exact schema required")
    for section, keys in (("source",("commit","tree")),("plan",("sha256","receiptSha256","safeShowJsonSha256")),
                          ("runtime",("terraformConfigurationSha256","tfvarsSha256","providerLockSha256","backendReceiptSha256","stateSha256")),
                          ("runtimeBindings",("pythonSha256","bashSha256","awsCliSha256","boundedCommandSha256","runtimeContextSha256","stopCliSha256","sourceSupervisorSha256"))):
        for k in keys:
            pattern = HEX40 if section == "source" else HEX64
            if type(d[section][k]) is not str or not pattern.fullmatch(d[section][k]): raise Refused(f"{section}.{k} digest malformed")
    if d["source"]["clean"] is not True or type(d["source"]["clean"]) is not bool: raise Refused("source must be clean")
    c=d["campaign"]
    arm_text=c["originalArmStartedUtc"]
    arm=utc(arm_text)
    if type(arm_text) is not str or not arm_text.endswith("Z") or arm.isoformat().replace("+00:00","Z") != arm_text:
        raise Refused("original campaign arm must be canonical UTC")
    absolute_end=arm+timedelta(seconds=8100)
    absolute_stop_by=arm+timedelta(seconds=7200)
    now=datetime.now(timezone.utc)
    if arm>now: raise Refused("original campaign arm is in the future")
    if utc(d["expiresUtc"]) != absolute_end: raise Refused("approval expiry must equal the original campaign end")
    if (c["maxSeconds"],c["stopByElapsedSeconds"],c["stopBudgetSeconds"],c["stopTailSeconds"],c["noClockReset"]) != (8100,7200,900,300,True): raise Refused("campaign finite limits differ")
    if type(c["creationWindowMaxSeconds"]) is not int or not 1 <= c["creationWindowMaxSeconds"] <= 1800: raise Refused("cluster creation window invalid")
    for k in ("abLiveRunnerSha256","abSourceSha256"):
        if type(c[k]) is not str or not HEX64.fullmatch(c[k]): raise Refused(f"campaign.{k} must be pinned")
    dataset_pins=c["abDatasetSha256ByProfile"]
    if type(dataset_pins) is not dict or set(dataset_pins)!={"A","B"} or any(type(v) is not str or not HEX64.fullmatch(v) for v in dataset_pins.values()): raise Refused("campaign.abDatasetSha256ByProfile must pin exact A/B datasets")
    if c["abLiveRunnerPath"] != str(Path(d["source"]["root"])/"experiments/phase15/live_runner.py"): raise Refused("A/B runner path must be under exact campaign source")
    if type(c["abRunIds"]) is not dict or set(c["abRunIds"])!={"A","B"} or any(type(v) is not str or not v for v in c["abRunIds"].values()) or c["abRunIds"]["A"]==c["abRunIds"]["B"]: raise Refused("exact distinct A/B run IDs required")
    if type(c["abExperimentIds"]) is not dict or set(c["abExperimentIds"])!={"A","B"} or c["abExperimentIds"]!={"A":"phase15-A","B":"phase15-B"}: raise Refused("fixed A/B experiment IDs required")
    if Path(c["abCompletionSignalPath"]).absolute()!= (Path(d["evidenceRoot"])/"ab-completion.actual.json").absolute(): raise Refused("A/B completion signal must use exact evidence-root filename")
    a=d["apply"]
    if type(a["maxRuntimeSeconds"]) is not int or not 1 <= a["maxRuntimeSeconds"] <= 1800 or type(a["maxStabilizationSeconds"]) is not int or not 1 <= a["maxStabilizationSeconds"] <= 600 or a["maxStabilizationSeconds"] >= a["maxRuntimeSeconds"]: raise Refused("apply+stabilization bound invalid")
    if a["workingDirectory"] != d["source"]["root"] or a["argv"] != [d["runtimeBindings"]["bashPath"],str(Path(d["source"]["root"])/"scripts/phase12/deploy.sh")]: raise Refused("apply command is not exact deploy.sh")
    env=a["environment"]
    keys={"PHASE12_PLAN_FILE","PHASE12_PLAN_RECEIPT","PHASE12_DEPLOY_SIGNOFF","PHASE12_TFVARS_FILE","PHASE12_BACKEND_RECEIPT","PHASE12_DEPLOYMENT_MANIFEST","PHASE12_APPLY_APPROVAL","PHASE12_PLAN_JSON","PHASE12_PLAN_REVIEW","PHASE12_DEPLOY_EVIDENCE_DIR","PHASE12_TF_DATA_DIR","AWS_PROFILE","AWS_REGION"}
    if type(env) is not dict or set(env) != keys or env["PHASE12_PLAN_FILE"] != d["plan"]["path"] or env["PHASE12_PLAN_RECEIPT"] != d["plan"]["receiptPath"] or env["PHASE12_PLAN_JSON"] != d["plan"]["safeShowJsonPath"] or env["AWS_PROFILE"] != d["profile"] or env["AWS_REGION"] != d["region"] or env["PHASE12_TF_DATA_DIR"] != d["runtime"]["tfDataDir"]: raise Refused("exact deploy environment mismatch")
    if type(d["approval"]) is not dict or any(type(x) is not str or not HEX64.fullmatch(x) for x in d["approval"].values()): raise Refused("human plan approval bindings required")
    cl=d["cluster"]
    if type(cl["name"]) is not str or not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._-]{0,254}",cl["name"]): raise Refused("exact cluster name required")
    tags=cl["ownershipTags"]
    if type(tags) is not dict or not tags or len(tags)>16 or any(type(k) is not str or not k or type(v) is not str or not v for k,v in tags.items()): raise Refused("exact ownership tags required")
    if cl["clusterTerminationApproved"] is not True or type(cl["terminationProtectionChangeApproved"]) is not bool: raise Refused("exact termination permissions required")
    if type(d["runtime"]["stateSerial"]) is not int or not re.fullmatch(r"[0-9a-fA-F-]{36}",str(d["runtime"]["stateLineage"])) or d["runtime"]["workspace"]!="default": raise Refused("state metadata malformed")
    if not Path(d["source"]["root"]).is_absolute() or Path(d["source"]["root"]).is_symlink(): raise Refused("source root invalid")
    ev=Path(d["evidenceRoot"])
    if not ev.is_absolute() or ev.is_symlink() or (ev.exists() and not allow_existing_evidence): raise Refused("new evidence root required")

class Port:
    def preflight_identity(self,d,deadline): ...
    def apply(self,d,approval_sha,deadline): ...
    def discover(self,d,after,before,deadline): ...
    def wait_for_ab(self,d,approval_sha,deadline,not_before_utc,cluster): ...
    def stop_owned(self,d,row,deadline): ...

def _approved_apply_environment(d):
    """Derive the shell's separate approval pin without widening the request schema."""
    env=dict(d["apply"]["environment"])
    env["PHASE12_APPLY_APPROVAL_SHA256"]=d["approval"]["applyApprovalSha256"]
    return env

class NativePort:
    """Native adapter: all child processes run through the pinned Job Object runner."""
    def __init__(self,d,approval_sha,request_path):
        self.d=d; self.approval_sha=approval_sha; self.request_path=Path(request_path); self.root=Path(d["source"]["root"])
        self.evidence=Path(d["evidenceRoot"]); self.seq=0; self.calls=0
        self.rb=d["runtimeBindings"]
        for pkey,hkey in (("pythonPath","pythonSha256"),("bashPath","bashSha256"),("awsCliPath","awsCliSha256"),("boundedCommandPath","boundedCommandSha256"),("runtimeContextPath","runtimeContextSha256"),("stopCliPath","stopCliSha256")):
            self._pin(Path(self.rb[pkey]),self.rb[hkey])
        self._pin(Path(__file__).resolve(),self.rb["sourceSupervisorSha256"])
        if self.request_path.is_symlink() or not self.request_path.is_file(): raise Refused("exact request file unavailable")
        rd=_readobj(self.request_path); validate_request(rd,approval_sha)
        if rd!=d: raise Refused("request file differs from validated object")
        spec=importlib.util.spec_from_file_location("pinned_phase12_bounder",self.rb["boundedCommandPath"])
        if spec is None or spec.loader is None: raise Refused("pinned Job Object runner unavailable")
        mod=importlib.util.module_from_spec(spec); sys.modules[spec.name]=mod; spec.loader.exec_module(mod)
        if not callable(getattr(mod,"_native_windows_run",None)): raise Refused("native Windows Job Object API unavailable")
        self.bounder=mod
        csp=importlib.util.spec_from_file_location("pinned_windows_runtime_context",self.rb["runtimeContextPath"])
        if csp is None or csp.loader is None: raise Refused("pinned Windows context unavailable")
        ctx=importlib.util.module_from_spec(csp); sys.modules[csp.name]=ctx; csp.loader.exec_module(ctx)
        if not callable(getattr(ctx,"windows_env",None)): raise Refused("pinned windows_env unavailable")
        self.base_env=ctx.windows_env(d["profile"],d["region"],d["runtime"]["tfDataDir"])
        required={"SystemRoot","WINDIR","USERPROFILE","HOMEDRIVE","HOMEPATH","APPDATA","LOCALAPPDATA","PATH","AWS_PROFILE","AWS_REGION","AWS_DEFAULT_REGION","TF_DATA_DIR"}
        if not required.issubset(self.base_env): raise Refused("pinned Windows user/profile environment incomplete")
        self.evidence.mkdir(parents=True,exist_ok=False)
        validate_request(rd,approval_sha,allow_existing_evidence=True)
    @staticmethod
    def _pin(path,expected):
        if path.is_symlink() or not path.is_file() or hashlib.sha256(path.read_bytes()).hexdigest()!=expected: raise Refused("request-bound tool/source pin mismatch")
    def _child(self,kind,body,deadline,label,env_extra=None):
        self.seq+=1; prefix=self.evidence/f"{self.seq:03d}-{label}"
        out=Path(str(prefix)+".stdout"); err=Path(str(prefix)+".stderr"); pp=Path(str(prefix)+".payload.json")
        if any(x.exists() for x in (out,err,pp)): raise Refused("evidence path collision")
        payload={**body,"requestPath":str(self.request_path),"approvalSha256":self.approval_sha,"evidenceRoot":str(self.evidence),"requestSourceRoot":str(self.root)}
        pp.write_text(json.dumps(payload,sort_keys=True,separators=(",",":"))+"\n",encoding="utf-8",newline="\n")
        child_env=dict(self.base_env)
        child_env.update({"AWS_EC2_METADATA_DISABLED":"true","AWS_SDK_LOAD_CONFIG":"1","AWS_MAX_ATTEMPTS":"1","AWS_RETRY_MODE":"standard","AWS_PAGER":"","PYTHONDONTWRITEBYTECODE":"1"})
        if env_extra:
            for k,v in env_extra.items():
                if k in child_env and child_env[k]!=str(v): raise Refused("approved child environment conflicts with pinned Windows context")
                child_env[k]=str(v)
        env=[k+"="+v for k,v in sorted(child_env.items())]
        command=["env","-i",*env,str(self.rb["pythonPath"]),"-B",str(Path(__file__).resolve()),"--native-child",kind,"--payload",str(pp)]
        rc=self.bounder._native_windows_run(command,out,err,deadline,MAX_CAPTURE_BYTES)
        return rc,out,err
    def _aws(self,op,params,deadline,label):
        self.calls+=1
        if self.calls>MAX_AWS_CALLS: raise Refused("campaign AWS control-call cap exceeded")
        rawout=self.evidence/f"{self.seq+1:03d}-{label}.raw.json"; rawerr=self.evidence/f"{self.seq+1:03d}-{label}.raw.stderr"
        rc,out,err=self._child("aws",{"operation":op,"params":params,"rawOut":str(rawout),"rawErr":str(rawerr)},deadline,label)
        if rc: raise Refused("bounded AWS operation failed or uncertain; no retry")
        return _readobj(out)
    def preflight_identity(self,d,deadline): return self._aws("identity",{},deadline,"identity-preflight")
    def apply(self,d,approval_sha,deadline):
        stdout=self.evidence/"deploy.stdout.log"; stderr=self.evidence/"deploy.stderr.log"
        check_out=self.evidence/"source-check.stdout.log"; check_err=self.evidence/"source-check.stderr.log"
        approved_env=_approved_apply_environment(d)
        if time.monotonic()+30 >= deadline: return {"exitCode":1,"timedOut":True,"applyNotStarted":True,"errorCategory":"insufficient-time-for-source-check"}
        co,cap,cerr=self._child("apply",{"commandMode":"check-source","argv":d["apply"]["argv"]+["--check-source"],"cwd":d["apply"]["workingDirectory"],"approvedEnvironment":approved_env,"stdoutPath":str(check_out),"stderrPath":str(check_err)},min(deadline,time.monotonic()+30),"source-check",approved_env)
        check_result=_readobj(cap) if co==0 else {}
        if co or check_result.get("exitCode")!=0: return {"exitCode":co if co else 1,"timedOut":co==124,"applyNotStarted":True,"wrapperExitCode":co,"errorCategory":"source-check-failed","stdoutPath":str(check_out),"stderrPath":str(check_err),"controllerStdoutPath":str(cap),"controllerStderrPath":str(cerr)}
        rc,out,err=self._child("apply",{"commandMode":"apply","argv":d["apply"]["argv"],"cwd":d["apply"]["workingDirectory"],"approvedEnvironment":approved_env,"stdoutPath":str(stdout),"stderrPath":str(stderr)},deadline,"deploy",approved_env)
        if rc: return {"exitCode":None,"timedOut":rc==124,"wrapperExitCode":rc,"stdoutPath":str(stdout),"stderrPath":str(stderr),"controllerStdoutPath":str(out),"controllerStderrPath":str(err)}
        r=_readobj(out); r.update({"wrapperExitCode":rc,"stdoutPath":str(stdout),"stderrPath":str(stderr),"controllerStdoutPath":str(out),"controllerStderrPath":str(err)}); return r
    def discover(self,d,after,before,deadline):
        found=[]; marker=None
        for _ in range(20):
            page=self._aws("list-clusters",{"createdAfter":after,"createdBefore":before,"marker":marker},deadline,"list-clusters")
            rows=page.get("clusters")
            if type(rows) is not list or len(rows)>MAX_CANDIDATES or len(found)+len(rows)>MAX_CANDIDATES: raise Refused("cluster discovery page exceeds fixed cap")
            for x in rows:
                if type(x) is not dict: raise Refused("cluster summary malformed")
                if x.get("name")==d["cluster"]["name"] and type(x.get("clusterId")) is str:
                    found.append(self._aws("describe-cluster",{"clusterId":x["clusterId"]},deadline,"describe-candidate"))
            marker=page.get("marker")
            if not marker: return found
            if type(marker) is not str or len(marker)>4096: raise Refused("pagination marker malformed")
        raise Refused("pagination cap exceeded")
    def wait_for_ab(self,d,approval_sha,deadline,not_before_utc,cluster):
        signal=Path(d["campaign"]["abCompletionSignalPath"])
        invalid_seen=False
        while time.monotonic()<deadline:
            if signal.exists() or signal.is_symlink():
                if signal.is_symlink() or not signal.is_file():
                    invalid_seen=True
                    time.sleep(min(1,max(0,deadline-time.monotonic())))
                    continue
                try: rec=_readobj(signal)
                except Refused:
                    invalid_seen=True
                    time.sleep(min(1,max(0,deadline-time.monotonic())))
                    continue
                if not _validate_ab_signal(rec,d,approval_sha,self.evidence,not_before_utc,cluster):
                    invalid_seen=True
                    time.sleep(min(1,max(0,deadline-time.monotonic())))
                    continue
                return {"status":rec["status"],"receiptPath":str(signal),"receiptSha256":hashlib.sha256(signal.read_bytes()).hexdigest()}
            time.sleep(min(5,max(0,deadline-time.monotonic())))
        return {"status":"AB_SIGNAL_INVALID" if invalid_seen else "AB_DEADLINE_REACHED"}
    def stop_owned(self,d,row,deadline):
        before=self.calls; mutations=0
        try:
            ident=self._aws("identity",{},deadline,"stop-identity")
            if ident.get("Account")!=d["account"] or ident.get("Arn")!=d["principalArn"]: raise Refused("caller identity changed before stop")
            c=row["clusterId"]; actual=self._aws("describe-cluster",{"clusterId":c},deadline,"stop-recheck")
            if actual.get("clusterId")!=c or actual.get("name")!=d["cluster"]["name"] or actual.get("tags")!=d["cluster"]["ownershipTags"] or actual.get("createdUtc")!=row["createdUtc"]: raise Refused("owned cluster identity changed")
            state=actual.get("state"); protected=actual.get("terminationProtected")
            if state in TERMINAL: return {"complete":True,"terminalState":state,"calls":self.calls-before,"mutationAttempts":0}
            if state not in ACTIVE or type(protected) is not bool: raise Refused("cluster state/protection unverified")
            steps=self._aws("list-steps",{"clusterId":c},deadline,"list-steps")
            if steps.get("hasContinuation") or type(steps.get("steps")) is not list: raise Refused("step inventory incomplete")
            tail=min(deadline,time.monotonic()+STOP_TAIL_SECONDS)
            if protected:
                if d["cluster"]["terminationProtectionChangeApproved"] is not True: raise Refused("protection change not approved")
                mutations+=1; self._aws("disable-termination-protection",{"clusterId":c},deadline,"disable-protection")
                while time.monotonic()<tail:
                    r=self._aws("describe-cluster",{"clusterId":c},deadline,"protection-readback")
                    if r.get("clusterId")!=c: raise Refused("protection readback mismatch")
                    if r.get("terminationProtected") is False:
                        state=r.get("state")
                        if state not in ACTIVE|TERMINAL: raise Refused("state changed after protection update")
                        if state in TERMINAL: return {"complete":True,"terminalState":state,"calls":self.calls-before,"mutationAttempts":mutations}
                        break
                    time.sleep(min(5,max(0,tail-time.monotonic())))
                else: raise Refused("protection readback uncertain")
            if state!="TERMINATING": mutations+=1; self._aws("terminate-cluster",{"clusterId":c},deadline,"terminate")
            while time.monotonic()<tail:
                r=self._aws("describe-cluster",{"clusterId":c},deadline,"terminal-readback")
                if r.get("clusterId")!=c: raise Refused("terminal readback mismatch")
                state=r.get("state")
                if state in TERMINAL: return {"complete":True,"terminalState":state,"calls":self.calls-before,"mutationAttempts":mutations}
                if state not in ACTIVE: raise Refused("unrecognized terminal status")
                time.sleep(min(5,max(0,tail-time.monotonic())))
            raise Refused("terminal state not confirmed")
        except Exception as e: return {"complete":False,"terminalState":None,"calls":self.calls-before,"mutationAttempts":mutations,"errorCategory":type(e).__name__}

def safe_apply(x):
    if type(x) is not dict: return {"resultType":type(x).__name__}
    fields=("exitCode","timedOut","startUtc","endUtc","childPid","stdoutPath","stderrPath","durationSeconds","applyNotStarted","applyUncertain","errorCategory")
    return {k:x[k] for k in fields if k in x}

def run_campaign(d, approval_sha, port, *, clock=time.monotonic, wall_clock=lambda:datetime.now(timezone.utc), sink=None):
    native_owned_root=type(port) is NativePort and Path(d["evidenceRoot"])==port.evidence and port.evidence.is_dir() and not port.evidence.is_symlink()
    validate_request(d,approval_sha,allow_existing_evidence=native_owned_root)
    start=clock(); started=wall_clock().astimezone(timezone.utc)
    original_arm=utc(d["campaign"]["originalArmStartedUtc"])
    elapsed=(started-original_arm).total_seconds()
    if elapsed<0: raise Refused("attempt start precedes original campaign arm")
    global_remaining=8100.0-elapsed; stop_remaining=7200.0-elapsed
    end=start+max(0.0,global_remaining); stop_by=start+max(0.0,stop_remaining)
    original_end=original_arm+timedelta(seconds=8100); original_stop_by=original_arm+timedelta(seconds=7200)
    arm_text=original_arm.isoformat().replace("+00:00","Z")
    end_text=original_end.isoformat().replace("+00:00","Z")
    stop_text=original_stop_by.isoformat().replace("+00:00","Z")
    attempt_text=started.isoformat().replace("+00:00","Z")
    common={"originalArmStartedUtc":arm_text,"attemptStartUtc":attempt_text,"absoluteStopByUtc":stop_text,"absoluteGlobalEndUtc":end_text,"elapsedAtAttemptStartSeconds":int(elapsed)}
    if global_remaining<=0: return {"status":"CAMPAIGN_GLOBAL_DEADLINE_REACHED","complete":False,"automaticRetry":False,**common}
    if stop_remaining<=0: return {"status":"STOP_RESERVE_CONSUMED_BEFORE_APPLY","complete":False,"automaticRetry":False,**common}
    if (stop_remaining < d["apply"]["maxRuntimeSeconds"]+300 or global_remaining < d["apply"]["maxRuntimeSeconds"]+900):
        return {"status":"INSUFFICIENT_REMAINING_ORIGINAL_CAMPAIGN_WINDOW","complete":False,"automaticRetry":False,**common}
    ident=port.preflight_identity(d,min(end,start+60))
    if type(ident) is not dict or ident.get("Account")!=d["account"] or ident.get("Arn")!=d["principalArn"]: raise Refused("caller identity mismatch before apply")
    after=attempt_text
    before=datetime.fromtimestamp(started.timestamp()+d["campaign"]["creationWindowMaxSeconds"],timezone.utc).isoformat().replace("+00:00","Z")
    if sink: sink({"event":"armed","attemptStartUtc":after,"originalArmStartedUtc":arm_text,"absoluteGlobalEndUtc":end_text,"absoluteStopByUtc":stop_text,"elapsedAtAttemptStartSeconds":int(elapsed),"maxCampaignSeconds":8100,"stopByElapsedSeconds":7200,"creationWindowEndUtc":before})
    apply_start=clock()
    if (end-apply_start < d["apply"]["maxRuntimeSeconds"]+900
            or stop_by-apply_start < d["apply"]["maxRuntimeSeconds"]+300):
        return {"status":"INSUFFICIENT_REMAINING_ORIGINAL_CAMPAIGN_WINDOW","complete":False,"automaticRetry":False,**common}
    try: ar=port.apply(d,approval_sha,min(end,apply_start+d["apply"]["maxRuntimeSeconds"]))
    except Exception as exc: ar={"exitCode":None,"timedOut":True,"applyUncertain":True,"errorCategory":type(exc).__name__}
    apply_observed_utc=wall_clock().astimezone(timezone.utc).isoformat().replace("+00:00","Z")
    if sink: sink({"event":"apply-terminal","observedUtc":apply_observed_utc,**safe_apply(ar)})
    if type(ar) is dict and ar.get("applyNotStarted") is True:
        return {"status":"APPLY_PREFLIGHT_FAILED_NOT_STARTED","complete":False,"apply":safe_apply(ar),"clusterDiscovery":"NOT_RUN","automaticRetry":False,**common}
    apply_ok=type(ar) is dict and ar.get("exitCode")==0 and ar.get("timedOut") is not True
    if clock()>=end: return {"status":"GLOBAL_DEADLINE_REACHED_AFTER_APPLY","complete":False,"apply":safe_apply(ar),"automaticRetry":False,**common}
    if clock()>=stop_by: return {"status":"STOP_DEADLINE_MISSED","complete":False,"apply":safe_apply(ar),"clusterDiscovery":"NOT_RUN","automaticRetry":False,**common}
    first=port.discover(d,after,before,min(stop_by-60.0,end-STOP_BUDGET_SECONDS,clock()+300.0))
    try: exact,unexpected=_owned_candidates(d,first,after,before)
    except Refused: return {"status":"DISCOVERY_ROW_IDENTITY_INVALID","complete":False,"apply":safe_apply(ar),"automaticRetry":False}
    if not exact:
        if unexpected: return {"status":"UNOWNED_CLUSTER_WITH_APPROVED_NAME_PRESENT","complete":False,"apply":safe_apply(ar),"automaticRetry":False}
        failed=not apply_ok
        return {"status":"APPLY_FAILED_NO_OWNED_CLUSTER_FOUND" if failed else "NO_CLUSTER_CREATED","complete":not failed,"apply":safe_apply(ar),"automaticRetry":False,**common}
    if len(exact)!=1: return {"status":"AMBIGUOUS_OWNED_CLUSTER_DISCOVERY","complete":False,"apply":safe_apply(ar),"matchingClusterIds":[r["clusterId"] for r in exact],"automaticRetry":False}
    owned=exact[0]
    if sink: sink({"event":"cluster-owned","clusterId":owned["clusterId"],"clusterName":owned["name"],"createdUtc":owned["createdUtc"],"tags":owned["tags"]})
    ab_status="NOT_RUN_APPLY_FAILED"
    if apply_ok:
        completed=utc(apply_observed_utc)
        try:
            ab=port.wait_for_ab(d,approval_sha,min(stop_by-360.0,end),completed,owned)
            ab_status=ab.get("status") if type(ab) is dict else "AB_SIGNAL_INVALID"
            if sink: sink({"event":"ab-terminal-or-deadline","status":ab_status,"receiptSha256":ab.get("receiptSha256") if type(ab) is dict else None})
        except Exception as exc:
            ab_status="AB_WAIT_FAILED_"+type(exc).__name__
            if sink: sink({"event":"ab-wait-failed","reasonCategory":type(exc).__name__})
    discovery_failure=None
    stop_row=owned
    try:
        final_deadline=min(stop_by-60.0,clock()+300.0)
        if final_deadline<=clock(): raise Refused("stop reserve reached before final discovery")
        final_rows=port.discover(d,after,before,final_deadline)
        final,final_unexpected=_owned_candidates(d,final_rows,after,before)
        if len(final)!=1 or final[0]["clusterId"]!=owned["clusterId"]:
            discovery_failure="final-discovery-owned-identity-changed"
        else: stop_row=final[0]
    except Exception as exc:
        discovery_failure=type(exc).__name__
    if discovery_failure is not None and sink: sink({"event":"final-discovery-recovery-stop","clusterId":owned["clusterId"],"reasonCategory":discovery_failure})
    stop_now=clock()
    stop_started_elapsed=elapsed+(stop_now-start)
    stop_started_before_deadline=stop_now<stop_by
    if not stop_started_before_deadline and sink: sink({"event":"stop-reserve-late-start","elapsedSeconds":int(stop_started_elapsed)})
    try: sr=port.stop_owned(d,stop_row,min(end,clock()+900.0))
    except Exception as exc: sr={"complete":False,"terminalState":None,"calls":0,"mutationAttempts":0,"errorCategory":type(exc).__name__}
    ok=type(sr) is dict and sr.get("complete") is True and sr.get("terminalState") in TERMINAL
    status="APPLY_AND_CLUSTER_TERMINATION_CONFIRMED" if ok else "STOP_PARTIAL_OR_UNCERTAIN"
    if apply_ok and ab_status!="AB_ATTEMPTS_FINISHED" and ok: status="AB_INCOMPLETE_CLUSTER_STOP_CONFIRMED"
    return {"status":status,"complete":ok,"apply":safe_apply(ar),"abStatus":ab_status,"clusterId":owned["clusterId"],"clusterCreationUtc":owned["createdUtc"],"discoveryRecoveryReason":discovery_failure,"stopStartedBeforeDeadline":stop_started_before_deadline,"stop":sr if type(sr) is dict else {"resultType":type(sr).__name__},"automaticRetry":False,**common}

def _owned_candidates(d,rows,after,before):
    if type(rows) is not list or len(rows)>MAX_CANDIDATES: raise Refused("discovery unbounded or malformed")
    exact=[]; unexpected=False
    for row in rows:
        if type(row) is not dict or set(row)!={"clusterId","name","createdUtc","state","tags","terminationProtected"}: raise Refused("discovery row schema invalid")
        created=utc(row["createdUtc"]); same=row["name"]==d["cluster"]["name"] and utc(after)<=created<=utc(before)
        if same and row["tags"]!=d["cluster"]["ownershipTags"]: unexpected=True
        if same and row["tags"]==d["cluster"]["ownershipTags"]:
            if not CLUSTER_ID.fullmatch(str(row["clusterId"])) or row["state"] not in ACTIVE|TERMINAL or type(row["terminationProtected"]) is not bool: raise Refused("discovery row identity invalid")
            exact.append(row)
    return exact,unexpected

def _inside(p,root):
    try: Path(p).resolve(strict=False).relative_to(Path(root).resolve(strict=True)); return True
    except (ValueError,OSError): return False

def _same_normalized_path(left,right):
    return os.path.normcase(os.path.abspath(os.path.normpath(os.fspath(left))))==os.path.normcase(os.path.abspath(os.path.normpath(os.fspath(right))))

def _canonical_bytes(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False, allow_nan=False).encode("utf-8")

def _safe_run_id(value):
    return type(value) is str and re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._-]{0,127}", value) is not None

def _validate_ab_pair(d, approval_sha, evidence, not_before_utc, cluster_id):
    """Read and bind the two actual phase15-live-raw.v1 attempts; no scientific PASS inference."""
    campaign=d["campaign"]; source=Path(campaign["abLiveRunnerPath"])
    if source.is_symlink() or not source.is_file() or hashlib.sha256(source.read_bytes()).hexdigest()!=campaign["abLiveRunnerSha256"]:
        raise Refused("pinned live_runner source mismatch")
    spec=importlib.util.spec_from_file_location("pinned_phase15_live_runner", source)
    if spec is None or spec.loader is None: raise Refused("pinned live_runner unavailable")
    module=importlib.util.module_from_spec(spec); sys.modules[spec.name]=module; spec.loader.exec_module(module)
    if not callable(getattr(module,"validate_experiment",None)): raise Refused("live_runner validator unavailable")
    evidence=Path(evidence); request_hashes={}; raw_hashes={}; attempts={}
    for label in ("A","B"):
        run_id=campaign["abRunIds"][label]
        if not _safe_run_id(run_id): raise Refused("approved A/B run id malformed")
        req_path=evidence/"ab"/label/"request.json"; raw_path=evidence/"ab"/label/"phase15-live-raw.json"
        if not _inside(req_path,evidence) or not _inside(raw_path,evidence): raise Refused("A/B evidence path escaped campaign root")
        req=_readobj(req_path); raw=_readobj(raw_path)
        if req.get("runId")!=run_id: raise Refused("A/B request run id mismatch")
        if "profile" in req and req["profile"]!=d["profile"]: raise Refused("A/B request profile mismatch")
        identity=req.get("identity")
        if type(identity) is not dict or identity.get("account")!=d["account"]: raise Refused("A/B request account mismatch")
        if hashlib.sha256(_canonical_bytes(req.get("source"))).hexdigest()!=campaign["abSourceSha256"]: raise Refused("A/B request source mismatch")
        if hashlib.sha256(_canonical_bytes(req.get("dataset"))).hexdigest()!=campaign["abDatasetSha256ByProfile"][label]: raise Refused("A/B request dataset mismatch")
        exp=req.get("experiment")
        if type(exp) is not dict or exp.get("experimentId")!=campaign["abExperimentIds"][label]: raise Refused("A/B experiment id mismatch")
        deployment=req.get("deployment"); resources=deployment.get("resources") if type(deployment) is dict else None
        if type(resources) is not dict or resources.get("emrClusterId")!=cluster_id: raise Refused("A/B request cluster binding mismatch")
        try: module.validate_experiment(exp, req)
        except Exception: raise Refused("A/B live request failed pinned source validation") from None
        canonical_request_hash=hashlib.sha256(_canonical_bytes(req)).hexdigest()
        if type(raw) is not dict or raw.get("schema")!="scholarchain.phase15-live-raw.v1": raise Refused("A/B raw receipt schema mismatch")
        required={"schema","designation","executionDesignation","runId","attemptId","experimentId","requestSha256","source","dataset","identity","startedAtUtc","endedAtUtc","status","result","error"}
        if not required.issubset(raw) or raw.get("runId")!=run_id or raw.get("experimentId")!="phase15-"+label or raw.get("requestSha256")!=canonical_request_hash or raw.get("source")!=req.get("source") or raw.get("dataset")!=req.get("dataset"):
            raise Refused("A/B raw request binding mismatch")
        if raw.get("designation")!="LIVE DATA" or raw.get("executionDesignation")!="LIVE_OPERATION": raise Refused("A/B raw live designation mismatch")
        raw_identity=raw.get("identity")
        if type(raw_identity) is not dict or raw_identity.get("account")!=d["account"]: raise Refused("A/B raw account mismatch")
        started=utc(raw.get("startedAtUtc")); ended=utc(raw.get("endedAtUtc"))
        if ended<started or started<not_before_utc.astimezone(timezone.utc): raise Refused("A/B attempt time invalid")
        if raw.get("status") not in {"PASS","PASS_MEASUREMENTS","INCOMPLETE_NO_SCALE_OUT_AND_IN_EVIDENCE","FAILED_OR_INCOMPLETE","INTERRUPTED","FAILED_FINALIZATION"} and not (type(raw.get("status")) is str and raw["status"].startswith("INCOMPLETE_")):
            raise Refused("A/B terminal status is not an actual runner status")
        attempts[label]={"runId":run_id,"experimentId":raw["experimentId"],"requestSha256":canonical_request_hash,"requestPath":str(req_path),"requestFileSha256":hashlib.sha256(req_path.read_bytes()).hexdigest(),"rawPath":str(raw_path),"rawSha256":hashlib.sha256(raw_path.read_bytes()).hexdigest(),"startedAtUtc":raw["startedAtUtc"],"endedAtUtc":raw["endedAtUtc"],"status":raw["status"]}
        request_hashes[label]=canonical_request_hash; raw_hashes[label]=hashlib.sha256(raw_path.read_bytes()).hexdigest()
    if utc(attempts["A"]["endedAtUtc"])>utc(attempts["B"]["startedAtUtc"]): raise Refused("A/B attempts are not sequential")
    return attempts, request_hashes, raw_hashes

def _validate_ab_signal(rec,d,approval_sha,evidence,not_before_utc,cluster):
    expected={"schema","campaignRequestSha256","planSha256","sourceCommit","sourceTree","clusterName","clusterId","clusterCreatedUtc","status","emittedAtUtc","attempts"}
    if type(rec) is not dict or set(rec)!=expected or rec.get("schema")!="scholarchain.phase15.emr-campaign-ab-completion.v2": return False
    c=d["campaign"]
    if (rec.get("campaignRequestSha256")!=approval_sha or rec.get("planSha256")!=d["plan"]["sha256"] or rec.get("sourceCommit")!=d["source"]["commit"] or rec.get("sourceTree")!=d["source"]["tree"] or rec.get("clusterName")!=d["cluster"]["name"] or rec.get("clusterId")!=cluster.get("clusterId") or rec.get("status") not in ("AB_ATTEMPTS_FINISHED","AB_ABORTED")):
        return False
    try:
        emitted=utc(rec["emittedAtUtc"]); created=utc(rec["clusterCreatedUtc"])
        attempts, request_hashes, raw_hashes=_validate_ab_pair(d,approval_sha,evidence,not_before_utc,cluster["clusterId"])
    except Exception: return False
    if emitted>datetime.now(timezone.utc) or emitted<not_before_utc.astimezone(timezone.utc) or created>emitted or cluster.get("createdUtc")!=rec["clusterCreatedUtc"]: return False
    if set(rec["attempts"])!={"A","B"}: return False
    for label in ("A","B"):
        if rec["attempts"][label]!=attempts[label]: return False
    bad={"INTERRUPTED","FAILED_FINALIZATION"}
    expected_status="AB_ABORTED" if any(attempts[k]["status"] in bad for k in ("A","B")) else "AB_ATTEMPTS_FINISHED"
    return rec["status"]==expected_status and request_hashes.keys()==raw_hashes.keys()

def emit_ab_completion(request_path,approval_sha):
    """Offline terminal-attempt notice only; it grants no authority to launch A/B work."""
    path=Path(request_path); d=_readobj(path); validate_request(d,approval_sha,allow_existing_evidence=True)
    ev=Path(d["evidenceRoot"]); signal=Path(d["campaign"]["abCompletionSignalPath"])
    if signal.exists() or signal.is_symlink(): raise Refused("A/B completion signal already exists")
    events=ev/"supervisor-events.jsonl"
    if events.is_symlink() or not events.is_file(): raise Refused("campaign event ledger unavailable")
    if events.stat().st_size>2_097_152: raise Refused("campaign event ledger exceeds cap")
    rows=[]
    for line in events.read_text(encoding="utf-8").splitlines():
        if len(rows)>=256: raise Refused("campaign event count exceeds cap")
        if len(line.encode("utf-8"))>65536: raise Refused("campaign event line exceeds cap")
        try: row=json.loads(line)
        except Exception: raise Refused("campaign event ledger invalid") from None
        if type(row) is dict: rows.append(row)
    owned=[r for r in rows if r.get("event")=="cluster-owned"]
    if len(owned)!=1: raise Refused("unique campaign-owned cluster event required")
    cluster=owned[0]
    if cluster.get("clusterName")!=d["cluster"]["name"] or not CLUSTER_ID.fullmatch(str(cluster.get("clusterId"))) or cluster.get("tags")!=d["cluster"]["ownershipTags"]: raise Refused("campaign cluster event binding mismatch")
    armed=[r for r in rows if r.get("event")=="armed"]
    if len(armed)!=1: raise Refused("unique armed campaign event required")
    applied=[(i,r) for i,r in enumerate(rows) if r.get("event")=="apply-terminal"]
    if len(applied)!=1 or applied[0][1].get("exitCode")!=0 or applied[0][1].get("timedOut") is True: raise Refused("successful apply terminal event required before A/B completion")
    try: apply_completed=utc(applied[0][1]["observedUtc"])
    except (KeyError,Refused): raise Refused("successful apply completion time missing") from None
    if rows.index(cluster)<=applied[0][0]: raise Refused("cluster ownership event must follow successful apply")
    attempts, _, _=_validate_ab_pair(d,approval_sha,ev,apply_completed,cluster["clusterId"])
    status="AB_ABORTED" if any(attempts[k]["status"] in {"INTERRUPTED","FAILED_FINALIZATION"} for k in ("A","B")) else "AB_ATTEMPTS_FINISHED"
    record={"schema":"scholarchain.phase15.emr-campaign-ab-completion.v2","campaignRequestSha256":approval_sha,"planSha256":d["plan"]["sha256"],"sourceCommit":d["source"]["commit"],"sourceTree":d["source"]["tree"],"clusterName":cluster["clusterName"],"clusterId":cluster["clusterId"],"clusterCreatedUtc":cluster["createdUtc"],"status":status,"emittedAtUtc":datetime.now(timezone.utc).isoformat().replace("+00:00","Z"),"attempts":attempts}
    if signal.parent.resolve()!=ev.resolve(): raise Refused("signal path escaped evidence root")
    temp=Path(str(signal)+".tmp")
    if temp.exists() or temp.is_symlink(): raise Refused("A/B signal temporary path collision")
    with temp.open("x",encoding="utf-8",newline="\n") as f: f.write(json.dumps(record,sort_keys=True,separators=(",",":"))+"\n"); f.flush(); os.fsync(f.fileno())
    os.rename(temp,signal)
    return {"status":status,"signalPath":str(signal),"signalSha256":hashlib.sha256(signal.read_bytes()).hexdigest()}

def _readobj(p):
    q=Path(p)
    if q.is_symlink() or not q.is_file() or q.stat().st_size>2_097_152: raise Refused("bounded regular JSON file required")
    def pairs(items):
        d={}
        for k,v in items:
            if k in d: raise ValueError("duplicate key")
            d[k]=v
        return d
    try: x=json.loads(q.read_text(encoding="utf-8"),object_pairs_hook=pairs)
    except Exception: raise Refused("bounded child JSON invalid") from None
    if type(x) is not dict: raise Refused("bounded child JSON must be object")
    return x

def _project(op,x):
    if op=="identity": return {k:x.get(k) for k in ("Account","Arn","UserId")}
    if op=="list-clusters":
        rows=x.get("Clusters");
        if type(rows) is not list: raise Refused("cluster list schema invalid")
        if any(type(r) is not dict for r in rows): raise Refused("cluster summary malformed")
        return {"clusters":[{"clusterId":r.get("Id"),"name":r.get("Name")} for r in rows],"marker":x.get("Marker")}
    if op=="describe-cluster":
        c=x.get("Cluster");
        if type(c) is not dict or type(c.get("Tags")) is not list: raise Refused("cluster description/tags invalid")
        tags={}
        for t in c["Tags"]:
            if type(t) is not dict or type(t.get("Key")) is not str or type(t.get("Value")) is not str or t["Key"] in tags: raise Refused("tag shape invalid")
            tags[t["Key"]]=t["Value"]
        status=c.get("Status") if type(c.get("Status")) is dict else {}
        tl=status.get("Timeline") if type(status.get("Timeline")) is dict else {}
        return {"clusterId":c.get("Id"),"name":c.get("Name"),"createdUtc":tl.get("CreationDateTime"),"state":status.get("State"),"terminationProtected":c.get("TerminationProtected"),"tags":tags}
    if op=="list-steps":
        rows=x.get("Steps")
        if type(rows) is not list or len(rows)>100: raise Refused("step inventory malformed")
        if any(type(r) is not dict or type(r.get("Status")) is not dict for r in rows): raise Refused("step row malformed")
        return {"steps":[{"stepId":r.get("Id"),"state":r["Status"].get("State")} for r in rows],"hasContinuation":bool(x.get("Marker") or x.get("NextToken"))}
    if op in ("disable-termination-protection","terminate-cluster"): return {"clusterId":x.get("ClusterId")}
    raise Refused("AWS operation not allowlisted")

def _child(argv):
    ap=argparse.ArgumentParser(); ap.add_argument("--native-child",choices=("aws","apply"),required=True); ap.add_argument("--payload",required=True); ns=ap.parse_args(argv)
    p=_readobj(ns.payload); req=_readobj(p.get("requestPath")); validate_request(req,p.get("approvalSha256"),allow_existing_evidence=True)
    if type(p.get("evidenceRoot")) is not str or not _same_normalized_path(p["evidenceRoot"],req["evidenceRoot"]): raise Refused("payload evidence root differs from approved request")
    root=Path(req["evidenceRoot"])
    if not root.is_dir() or root.is_symlink(): raise Refused("evidence root invalid")
    if ns.native_child=="apply":
        if set(p)!={"commandMode","argv","cwd","approvedEnvironment","stdoutPath","stderrPath","requestPath","approvalSha256","evidenceRoot","requestSourceRoot"} or p["cwd"]!=req["source"]["root"] or p["approvedEnvironment"]!=_approved_apply_environment(req) or p["requestSourceRoot"]!=req["source"]["root"]: raise Refused("apply payload mismatch")
        expected=req["apply"]["argv"] if p["commandMode"]=="apply" else req["apply"]["argv"]+["--check-source"] if p["commandMode"]=="check-source" else None
        if expected is None or p["argv"]!=expected: raise Refused("apply command mode/argv mismatch")
        if any(os.environ.get(k)!=str(v) for k,v in p["approvedEnvironment"].items()): raise Refused("child env mismatch")
        if not _inside(p["stdoutPath"],root) or not _inside(p["stderrPath"],root) or Path(p["stdoutPath"]).exists() or Path(p["stderrPath"]).exists(): raise Refused("apply capture path invalid")
        with open(p["stdoutPath"],"xb") as so,open(p["stderrPath"],"xb") as se:
            cp=subprocess.Popen(p["argv"],cwd=p["cwd"],env=os.environ.copy(),stdin=subprocess.DEVNULL,stdout=so,stderr=se,creationflags=getattr(subprocess,"CREATE_NO_WINDOW",0)); rc=cp.wait()
        print(json.dumps({"exitCode":rc,"timedOut":False,"childPid":cp.pid,"stdoutPath":p["stdoutPath"],"stderrPath":p["stderrPath"]},separators=(",",":"))); return 0
    if set(p)!={"operation","params","rawOut","rawErr","requestPath","approvalSha256","evidenceRoot","requestSourceRoot"} or p["requestSourceRoot"]!=req["source"]["root"]: raise Refused("AWS child payload/source mismatch")
    op=p.get("operation"); args=p.get("params")
    if type(args) is not dict or not _inside(p.get("rawOut",""),root) or not _inside(p.get("rawErr",""),root): raise Refused("AWS payload/path invalid")
    aws=Path(req["runtimeBindings"]["awsCliPath"])
    if hashlib.sha256(aws.read_bytes()).hexdigest()!=req["runtimeBindings"]["awsCliSha256"]: raise Refused("AWS CLI pin changed")
    common=[str(aws),"--profile",req["profile"],"--region",req["region"],"--no-cli-pager","--no-cli-auto-prompt","--no-paginate","--cli-connect-timeout","10","--cli-read-timeout","30","--output","json"]
    if op=="identity" and not args: cmd=common+["sts","get-caller-identity"]
    elif op=="list-clusters" and set(args)=={"createdAfter","createdBefore","marker"}:
        cmd=common+["emr","list-clusters","--created-after",args["createdAfter"],"--created-before",args["createdBefore"]]
        if args["marker"]: cmd += ["--marker",args["marker"]]
    elif op=="describe-cluster" and set(args)=={"clusterId"} and CLUSTER_ID.fullmatch(str(args["clusterId"])): cmd=common+["emr","describe-cluster","--cluster-id",args["clusterId"]]
    elif op=="list-steps" and set(args)=={"clusterId"} and CLUSTER_ID.fullmatch(str(args["clusterId"])): cmd=common+["emr","list-steps","--cluster-id",args["clusterId"],"--step-states","PENDING","RUNNING","CANCEL_PENDING"]
    elif op=="disable-termination-protection" and set(args)=={"clusterId"} and CLUSTER_ID.fullmatch(str(args["clusterId"])): cmd=common+["emr","modify-cluster-attributes","--cluster-id",args["clusterId"],"--no-termination-protected"]
    elif op=="terminate-cluster" and set(args)=={"clusterId"} and CLUSTER_ID.fullmatch(str(args["clusterId"])): cmd=common+["emr","terminate-clusters","--cluster-ids",args["clusterId"]]
    else: raise Refused("AWS action not allowlisted")
    for f in (p["rawOut"],p["rawErr"]):
        if Path(f).exists(): raise Refused("AWS capture collision")
    with open(p["rawOut"],"xb") as so,open(p["rawErr"],"xb") as se: r=subprocess.run(cmd,stdin=subprocess.DEVNULL,stdout=so,stderr=se,env=os.environ.copy(),creationflags=getattr(subprocess,"CREATE_NO_WINDOW",0),check=False)
    if r.returncode: return r.returncode
    safe=_project(op,_readobj(p["rawOut"])); Path(p["rawOut"]).unlink(); Path(p["rawErr"]).unlink(); print(json.dumps(safe,sort_keys=True,separators=(",",":"))); return 0

def main(argv=None):
    argv=list(sys.argv[1:] if argv is None else argv)
    if argv and argv[0]=="--native-child": return _child(argv)
    if argv and argv[0]=="--emit-ab-completion":
        ap=argparse.ArgumentParser(); ap.add_argument("--request",required=True); ap.add_argument("--approval-sha256",required=True); a=ap.parse_args(argv[1:])
        try: print(json.dumps(emit_ab_completion(a.request,a.approval_sha256),sort_keys=True,separators=(",",":"))); return 0
        except Exception as e: print(json.dumps({"status":"AB_EMIT_REFUSED","reasonCategory":type(e).__name__},sort_keys=True,separators=(",",":")),file=sys.stderr); return 2
    ap=argparse.ArgumentParser(); ap.add_argument("--request",required=True); ap.add_argument("--approval-sha256",required=True); ap.add_argument("--execute",action="store_true"); a=ap.parse_args(argv)
    p=Path(a.request)
    port=None; result_path=None; events=None
    try:
        d=_readobj(p); validate_request(d,a.approval_sha256)
        if not a.execute: print(json.dumps({"mode":"validate-only","awsCalls":0,"planSha256":d["plan"]["sha256"]},sort_keys=True)); return 0
        port=NativePort(d,a.approval_sha256,p)
        ev=port.evidence; events=ev/"supervisor-events.jsonl"; result_path=ev/"supervisor-result.actual.json"
        if events.exists() or result_path.exists(): raise Refused("campaign evidence collision")
        with events.open("x",encoding="utf-8",newline="\n") as f:
            def sink(event):
                f.write(json.dumps(event,sort_keys=True,separators=(",",":"))+"\n"); f.flush(); os.fsync(f.fileno())
            result=run_campaign(d,a.approval_sha256,port,sink=sink)
        raw=json.dumps(result,sort_keys=True,separators=(",",":"))+"\n"
        with result_path.open("x",encoding="utf-8",newline="\n") as f: f.write(raw); f.flush(); os.fsync(f.fileno())
        print(json.dumps({"status":result["status"],"complete":result["complete"],"resultPath":str(result_path),"resultSha256":hashlib.sha256(result_path.read_bytes()).hexdigest()},sort_keys=True,separators=(",",":"))); return 0
    except Exception as e:
        summary={"status":"REFUSED_OR_UNCERTAIN","complete":False,"reasonCategory":type(e).__name__,"automaticRetry":False}
        if port is not None and result_path is not None and not result_path.exists():
            if events is not None:
                with events.open("a",encoding="utf-8",newline="\n") as f:
                    f.write(json.dumps({"event":"refused-or-uncertain","reasonCategory":type(e).__name__},sort_keys=True,separators=(",",":"))+"\n"); f.flush(); os.fsync(f.fileno())
            raw=json.dumps(summary,sort_keys=True,separators=(",",":"))+"\n"
            with result_path.open("x",encoding="utf-8",newline="\n") as f: f.write(raw); f.flush(); os.fsync(f.fileno())
            summary={"status":summary["status"],"complete":False,"resultPath":str(result_path),"resultSha256":hashlib.sha256(result_path.read_bytes()).hexdigest(),"automaticRetry":False}
        print(json.dumps(summary,sort_keys=True,separators=(",",":")),file=sys.stderr); return 2

if __name__=="__main__": raise SystemExit(main())
