#!/usr/bin/env python3
"""Plan31 fresh metadata from actual packet records and bounded local Docker server metadata; no AWS/ECR/auth calls."""
from __future__ import annotations
import argparse, hashlib, json, sys, subprocess
from datetime import datetime, timedelta, timezone
from pathlib import Path

T = Path(r"C:\s6lc261114\target\phase15-plan31-ecr-metadata-infra-20261130-01").resolve()
TASK = Path(r"C:\Users\shaza\.codex\worktrees\plan31-final-cf-infra\s6lc261114\target\runtime-activation-successor-20261124-02").resolve()
OWNER = TASK / "ecr-metadata-owner-plan31"
FORECAST = OWNER / "PLAN31-FINAL-CF-COST-FORECAST.v05.proposed.json"
AUTHORITY = OWNER / "STANDING-COST-AUTHORITY.actual.json"
CACHE_PROOF = TASK / "helper-cache-proof-plan31" / "cache-disable-proof.FINAL.actual.json"
FORECAST_SHA = "5e07369621c85b38d31a0eb8bb9d74b8aa49262ee8663840ff4f83c76c40b134"
AUTHORITY_SHA = "46bc9ffafbda49a64a93ffa36257427e36daf4d43d73a0d244b08e99e1f6b3d3"
CACHE_PROOF_SHA = "b15dcb6fbe1c2ee53c501567f473c4512a41ab9bda3b3304d3f3ada53c19a4dc"
REQUEST_SHA = "d34a794e574a3f0c48a1860d38649cba82a55164533b9b05f91dc8c7e1aadce2"
DOCKER_PATH = Path(r"C:\Program Files\Docker\Docker\resources\bin\docker.exe")
DOCKER_SHA = "8985cd8ac002c3240b5aa48fe401fcb55dca5d849b537e3c835564e8e8c49a70"
DOCKER_ENDPOINT = "npipe:////./pipe/dockerDesktopLinuxEngine"
DOCKER_OBSERVATION_SCHEMA = "scholarchain.plan31.docker-endpoint-observation.v1"
DOCKER_ARGV = [str(DOCKER_PATH), "--host", DOCKER_ENDPOINT, "version", "--format", "{{json .Server}}"]
MAX_DOCKER_OUTPUT_BYTES = 65536
DOCKER_TIMEOUT_SECONDS = 10
WINDOW_RULE = {"recordField":"plan31PublicationWindow","exactFields":["durationSeconds","finalAttemptDeadlineUtc"],"humanAndRootMustMatch":True,"durationSeconds":840,"notBeforeUtcSource":"fresh helper context observedUtc","expiresAtUtcRule":"notBeforeUtc + exactly 840 seconds","mustEndBy":"actual Root GO plan31PublicationWindow.finalAttemptDeadlineUtc"}
OUTPUTS = {
    "context": OWNER / "ecr-helper-context.actual.json",
    "ledger": OWNER / "PLAN31-COST-LEDGER.actual.json",
    "authority": OWNER / "COORDINATOR-COST-BASIS.actual.json",
    "costContext": OWNER / "PLAN31-COST-CONTEXT.actual.json",
    "recipe": T / "FRESH-METADATA-DERIVATION.actual.json",
    "dockerObservation": OWNER / "DOCKER-ENDPOINT-OBSERVATION.actual.json",
}
class Refuse(Exception): pass

def sha(data: bytes) -> str: return hashlib.sha256(data).hexdigest()
def read_json(path: Path):
    if path.is_symlink() or not path.is_file(): raise Refuse("input_missing_or_symlink:" + str(path))
    raw=path.read_bytes()
    try: return raw, json.loads(raw.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as e: raise Refuse("input_json:" + str(path)) from e
def utc(value, label):
    if not isinstance(value,str): raise Refuse(label + "_missing")
    try: d=datetime.fromisoformat(value.replace("Z","+00:00"))
    except ValueError as e: raise Refuse(label + "_format") from e
    if d.tzinfo is None: raise Refuse(label + "_timezone")
    return d.astimezone(timezone.utc)
def ref(path, raw): return {"path":str(path.resolve()),"sha256":sha(raw),"bytes":len(raw)}
def write_raw_new(path: Path, raw: bytes):
    if path.exists() or path.is_symlink(): raise Refuse("create_only_output_exists:" + str(path))
    with path.open("xb") as f: f.write(raw)
    return ref(path,raw)
def write_new(path: Path, value):
    raw=(json.dumps(value,ensure_ascii=False,sort_keys=True,indent=2)+"\n").encode("utf-8")
    return write_raw_new(path,raw)
def checked_docker_observation(manifest):
    docker=manifest.get("docker")
    if not isinstance(docker,dict): raise Refuse("docker_binding_missing")
    if Path(docker.get("path", "")).resolve()!=DOCKER_PATH.resolve() or docker.get("sha256")!=DOCKER_SHA or docker.get("endpoint")!=DOCKER_ENDPOINT:
        raise Refuse("docker_endpoint_or_binary_pin")
    if DOCKER_PATH.is_symlink() or not DOCKER_PATH.is_file() or sha(DOCKER_PATH.read_bytes())!=DOCKER_SHA:
        raise Refuse("docker_binary_hash")
    started=datetime.now(timezone.utc)
    try: p=subprocess.run(DOCKER_ARGV,stdout=subprocess.PIPE,stderr=subprocess.PIPE,timeout=DOCKER_TIMEOUT_SECONDS,check=False)
    except subprocess.TimeoutExpired as exc: raise Refuse("docker_endpoint_observation_timeout") from exc
    observed=datetime.now(timezone.utc)
    if len(p.stdout)>MAX_DOCKER_OUTPUT_BYTES or len(p.stderr)>MAX_DOCKER_OUTPUT_BYTES: raise Refuse("docker_endpoint_observation_output_limit")
    if p.returncode!=0: raise Refuse("docker_endpoint_observation_exit_"+str(p.returncode))
    try: server=json.loads(p.stdout.decode("utf-8"))
    except (UnicodeDecodeError,json.JSONDecodeError) as exc: raise Refuse("docker_server_metadata_json") from exc
    if not isinstance(server,dict) or server.get("Os")!="linux" or server.get("Arch")!="amd64" or not isinstance(server.get("Version"),str):
        raise Refuse("docker_server_platform_or_metadata")
    obj={"schema":DOCKER_OBSERVATION_SCHEMA,"status":"LOCAL_DOCKER_SERVER_METADATA_OBSERVED","argv":DOCKER_ARGV,
         "dockerPath":str(DOCKER_PATH),"dockerSha256":DOCKER_SHA,"endpoint":DOCKER_ENDPOINT,
         "timeoutSeconds":DOCKER_TIMEOUT_SECONDS,"maxCapturedBytesPerStream":MAX_DOCKER_OUTPUT_BYTES,
         "startedUtc":started.isoformat().replace("+00:00","Z"),"observedUtc":observed.isoformat().replace("+00:00","Z"),
         "exitCode":p.returncode,"stdoutBytes":len(p.stdout),"stdoutSha256":sha(p.stdout),
         "stderrBytes":len(p.stderr),"stderrSha256":sha(p.stderr),"server":server,
         "providerCalls":0,"awsOrEcrCalls":0,"credentialHelperInvoked":False}
    raw=(json.dumps(obj,sort_keys=True,indent=2)+"\n").encode("utf-8")
    return raw,obj,observed

def main():
    p=argparse.ArgumentParser()
    p.add_argument("--packet",required=True,type=Path)
    p.add_argument("--human-decision",required=True,type=Path)
    p.add_argument("--root-go",required=True,type=Path)
    p.add_argument("--fixed-manifest",required=True,type=Path)
    p.add_argument("--fixed-manifest-sha256",required=True)
    a=p.parse_args()
    try:
        packet_raw,packet=read_json(a.packet); human_raw,human=read_json(a.human_decision); go_raw,go=read_json(a.root_go)
        manifest_raw,manifest=read_json(a.fixed_manifest)
        if sha(manifest_raw)!=a.fixed_manifest_sha256: raise Refuse("fixed_manifest_sha256")
        if not str(a.fixed_manifest.resolve()).startswith(str(T)+"\\"): raise Refuse("fixed_manifest_outside_reviewed_T")
        if not isinstance(packet,dict) or not isinstance(human,dict) or not isinstance(go,dict) or not isinstance(manifest,dict): raise Refuse("record_object_shape")
        packet_sha=sha(packet_raw); human_sha=sha(human_raw); go_sha=sha(go_raw)
        if human.get("approvedPacketSha256")!=packet_sha or not isinstance(human.get("decision"),str) or not human["decision"].startswith("APPROVE_EXACT_PLAN31_"): raise Refuse("human_does_not_bind_exact_packet")
        if not isinstance(human.get("approvalId"),str) or not human["approvalId"].strip() or not isinstance(human.get("approver"),str) or not human["approver"].strip(): raise Refuse("human_identity_missing")
        if go.get("approvedPacketSha256")!=packet_sha or not isinstance(go.get("status"),str) or not go["status"].startswith("ROOT_GO_") or go.get("noAdditionalScopeOrAllocation") is not True: raise Refuse("root_go_does_not_bind_packet_or_scope")
        if go.get("humanRecordSha256")!=human_sha or str(Path(go.get("humanRecordPath","")).resolve())!=str(a.human_decision.resolve()): raise Refuse("root_go_does_not_bind_human_record")
        human_window=human.get("plan31PublicationWindow"); go_window=go.get("plan31PublicationWindow")
        window_keys={"durationSeconds","finalAttemptDeadlineUtc"}
        if not isinstance(human_window,dict) or set(human_window)!=window_keys or not isinstance(go_window,dict) or set(go_window)!=window_keys or human_window!=go_window or human_window.get("durationSeconds")!=840:
            raise Refuse("human_root_window_mismatch_or_duration")
        window=human_window; deadline=utc(window["finalAttemptDeadlineUtc"],"root_deadline")
        if manifest.get("schema")!="scholarchain.ecr-publication.app-only-plan31.v1" or manifest.get("requestSha256")!=REQUEST_SHA: raise Refuse("fixed_manifest_scope_binding")
        ecr_binding=packet.get("ecr",{}).get("fixedManifest") if isinstance(packet.get("ecr"),dict) else None
        if not isinstance(ecr_binding,dict) or set(ecr_binding)!={"path","sha256","bytes"} or str(Path(ecr_binding["path"]).resolve())!=str(a.fixed_manifest.resolve()) or ecr_binding["sha256"]!=sha(manifest_raw) or type(ecr_binding["bytes"]) is not int or ecr_binding["bytes"]!=len(manifest_raw):
            raise Refuse("packet_fixed_manifest_reference_mismatch")
        cost=manifest.get("cost",{})
        if (cost.get("cumulativeCeilingCents")!=2500 or cost.get("estimatedGrossCents")!=477 or cost.get("residualCarryCents")!=1661 or cost.get("runKnownCents")!=1 or cost.get("runResidualCents")!=197 or manifest.get("maximumRunCents")!=198): raise Refuse("fixed_cost_binding")
        for path,digest,label in ((FORECAST,FORECAST_SHA,"forecast"),(AUTHORITY,AUTHORITY_SHA,"authority"),(CACHE_PROOF,CACHE_PROOF_SHA,"cache_proof")):
            raw,_=read_json(path)
            if sha(raw)!=digest: raise Refuse(label+"_sha256")
        observation_raw,observation,context_time=checked_docker_observation(manifest)
        now=datetime.now(timezone.utc)
        if context_time>now or (now-context_time).total_seconds()>300: raise Refuse("docker_observation_not_fresh_300s")
        expiry=context_time+timedelta(seconds=840); scope_expiry=now+timedelta(seconds=900)
        if expiry>=deadline: raise Refuse("fresh_840_second_window_exceeds_root_deadline")
        if scope_expiry<expiry or (scope_expiry-now).total_seconds()>900: raise Refuse("cost_scope_window_invalid")
        z=lambda d:d.isoformat().replace("+00:00","Z")
        ctx={"schema":"scholarchain.approved-ecr-helper-context.v1","status":"APPROVED_CONTEXT_READY","account":"001531385091","region":"us-east-2","registry":"001531385091.dkr.ecr.us-east-2.amazonaws.com","helperName":"ecr-login","helperSha256":"0c82c3938c644325843a7de1ac5a20b320855fdb3c403c2a7dbd854520465467","endpoint":DOCKER_ENDPOINT,"principalArn":manifest["aws"]["expectedPrincipalArn"],"observedUtc":z(context_time),"approvalId":human["approvalId"],"cacheDisableProofPath":str(CACHE_PROOF),"cacheDisableProofSha256":CACHE_PROOF_SHA,"helperVersion":"0.8.0"}
        ledger={"schema":"scholarchain.ecr-cost-ledger.v2-coordinator-estimated","status":"COORDINATOR_ESTIMATED_READONLY","account":"001531385091","currency":"USD","cumulativeCeilingCents":2500,"estimatedGrossCents":477,"residualCarryCents":1661,"billingObservedUtc":None,"billingDataCutoffUtc":None,"sourceEvidencePath":str(FORECAST),"sourceEvidenceSha256":FORECAST_SHA,"accountingPreparedUtc":z(now),"costScopeExpiresUtc":z(scope_expiry)}
        basis={"schema":"scholarchain.coordinator-cost-basis.v1","status":"COORDINATOR_ESTIMATED_COST_BASIS","account":"001531385091","currency":"USD","cumulativeCeilingCents":2500,"estimatedGrossCents":477,"residualCarryCents":1661,"billingObservedUtc":None,"billingDataCutoffUtc":None,"sourceEvidenceSha256":FORECAST_SHA,"authorityBasis":"HUMAN_STANDING_AUTHORIZATION_2026-11-25T17:50:54Z","personalHumanExactCostApproval":False,"recordedUtc":z(now)}
        # Pre-check all outputs; create-only writes occur after every input/binding check.
        if any(x.exists() or x.is_symlink() for x in OUTPUTS.values()): raise Refuse("create_only_output_exists")
        docker_ref=write_raw_new(OUTPUTS["dockerObservation"],observation_raw)
        ctx_ref=write_new(OUTPUTS["context"],ctx); ledger_ref=write_new(OUTPUTS["ledger"],ledger); basis_ref=write_new(OUTPUTS["authority"],basis)
        costctx={"schema":"scholarchain.ecr-cost-context.v2-coordinator-estimated","status":"COORDINATOR_ESTIMATED_LEDGER_CONTEXT","account":"001531385091","currency":"USD","ledgerSha256":ledger_ref["sha256"],"cumulativeCeilingCents":2500,"estimatedGrossCents":477,"residualCarryCents":1661,"billingObservedUtc":None,"billingDataCutoffUtc":None,"sourceEvidencePath":str(FORECAST),"sourceEvidenceSha256":FORECAST_SHA,"authorityRecordPath":str(OUTPUTS["authority"]),"authorityRecordSha256":basis_ref["sha256"],"accountingPreparedUtc":z(now),"costScopeExpiresUtc":z(scope_expiry)}
        costctx_ref=write_new(OUTPUTS["costContext"],costctx)
        recipe={"schema":"scholarchain.plan31.ecr-metadata-derivation-input.v2","status":"AUTHORIZED_DERIVATION_INPUTS_SUPPLIED","packet":ref(a.packet,packet_raw),"humanDecision":ref(a.human_decision,human_raw),"rootGo":ref(a.root_go,go_raw),"fixedManifest":ref(a.fixed_manifest,manifest_raw),"contextReceipt":ctx_ref,"ledger":ledger_ref,"costContext":costctx_ref,"approvalIdentity":{"approvalId":human["approvalId"],"approver":human["approver"],"authorizedPacketSha256":packet_sha,"humanRecordSha256":human_sha,"rootGoRecordSha256":go_sha},"outputRoot":str(T/"derived-candidate-output"),"publicationWindowRule":WINDOW_RULE}
        recipe_ref=write_new(OUTPUTS["recipe"],recipe)
        print(json.dumps({"status":"FRESH_NONAUTHORITY_INPUTS_MATERIALIZED_FROM_ACTUAL_DECISION_RECORDS","dockerObservation":docker_ref,"dockerObservationUtc":z(context_time),"context":ctx_ref,"ledger":ledger_ref,"costBasis":basis_ref,"costContext":costctx_ref,"recipe":recipe_ref,"notBeforeUtc":z(context_time),"expiresAtUtc":z(expiry),"costScopeExpiresUtc":z(scope_expiry),"principalArnSemantics":"DECLARED_EXPECTED_PRINCIPAL; canonical publisher still performs its existing pre-effect STS identity guard","billingObservedUtc":None,"billingDataCutoffUtc":None},sort_keys=True))
        return 0
    except (OSError,ValueError,TypeError,KeyError,Refuse) as e:
        print(json.dumps({"status":"REFUSED","reason":str(e)},sort_keys=True),file=sys.stderr); return 2
if __name__=="__main__": raise SystemExit(main())
