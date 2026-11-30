"""Pure Phase 15 A/B request constructor for offline contract proofs.

All authority-bearing future runtime fields are explicit inputs. This module
does not authorize or execute a campaign.
"""
from __future__ import annotations

import copy
import hashlib
import json
import re
from datetime import datetime
from pathlib import Path


def _canon(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=True)


def _future_ref(uri, raw, version):
    data = raw.encode("utf-8")
    return {"uri":uri, "versionId":version, "sha256":hashlib.sha256(data).hexdigest(), "bytes":len(data)}


EXPECTED_RUNTIME_ENV_PROOF_SHA256 = "11b2043ac76a9b43269b98f9f4f196562b9d7c08e573980d9905d024cee1f102"
EXPECTED_RUNTIME_ENV_SHA256 = "093d61d943960673357e7615c09c3bfbd6c3e6c0fb4b04d94d512482f8db74ae"
QUALIFIED_APPLICATION_BASE_LABEL = "qualified-application-base@sha256:dd9596a3911a34ab35caec1a71ae7d4e8be11165b5bfa3a2a66f4bc493c73bd0"

def _validate_factory_inputs(runtime_bindings, shell, *, mode, host_commit, host_tree):
    if mode not in {"synthetic-noauthority", "proposed-actual-inputs"}:
        raise ValueError("factory mode must be explicit")
    env = runtime_bindings.get("runtimeEnvExpectation")
    proof_path = runtime_bindings.get("runtimeEnvProofPath")
    proof_hash = runtime_bindings.get("runtimeEnvProofSha256")
    if (type(env) is not dict or env.get("schema") != "scholarchain.expected-bootstrap-runtime-env.v1" or
            env.get("status") != "EXPECTED_BYTES_NOT_OBSERVED_CLUSTER" or
            env.get("proofSha256") != EXPECTED_RUNTIME_ENV_PROOF_SHA256 or
            env.get("expectedRuntimeEnvSha256") != EXPECTED_RUNTIME_ENV_SHA256 or
            env.get("expectedRuntimeEnvBytes") != 2220 or type(proof_path) is not str or
            proof_hash != EXPECTED_RUNTIME_ENV_PROOF_SHA256):
        raise ValueError("expected runtime-env proof is missing or mismatched")
    try:
        proof_bytes = Path(proof_path).read_bytes()
        proof_doc = json.loads(proof_bytes.decode("utf-8"))
    except (OSError, UnicodeError, json.JSONDecodeError):
        raise ValueError("expected runtime-env proof file is unavailable or invalid") from None
    if (hashlib.sha256(proof_bytes).hexdigest() != proof_hash or
            proof_doc.get("schema") != env["schema"] or proof_doc.get("status") != env["status"] or
            proof_doc.get("expectedRuntimeEnvSha256") != env["expectedRuntimeEnvSha256"] or
            proof_doc.get("expectedRuntimeEnvBytes") != env["expectedRuntimeEnvBytes"]):
        raise ValueError("expected runtime-env proof file binding mismatch")
    if mode == "synthetic-noauthority":
        if runtime_bindings.get("authority") != "SYNTHETIC_NONAUTHORITY":
            raise ValueError("synthetic mode must be explicitly non-authoritative")
        return
    # This mode only builds proposed request data. It never creates approval.
    if runtime_bindings.get("authority") != "PROPOSED_CONTEXT_NOT_AUTHORIZED":
        raise ValueError("proposed-input mode cannot claim runtime authority")
    future = runtime_bindings.get("future")
    required_future = {"clusterId","expiresAtUtc","operationId","planSha256","phase4RequestVersionId","phase6RequestVersionId"}
    if type(future) is not dict or set(future) != required_future or any(type(future[k]) is not str or not future[k] for k in required_future):
        raise ValueError("proposed runtime fields must be complete and typed")
    if any(re.match(r"^(synthetic|test|prospective|placeholder|pending|not-approved|unknown)([-_.:]|$)",v,re.I) for v in future.values()):
        raise ValueError("proposed actual-input mode refuses synthetic runtime values")
    if (not re.fullmatch(r"j-[A-Z0-9]{8,24}",future["clusterId"]) or
            not re.fullmatch(r"[0-9a-f]{64}",future["planSha256"]) or
            not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._:-]{0,127}",future["operationId"])):
        raise ValueError("proposed runtime identity/hash shape invalid")
    try: expiry=datetime.fromisoformat(future["expiresAtUtc"].replace("Z","+00:00"))
    except ValueError: raise ValueError("proposed expiry invalid") from None
    if expiry.tzinfo is None or not future["expiresAtUtc"].endswith("Z") or any(len(future[k])>1024 for k in ("phase4RequestVersionId","phase6RequestVersionId")):
        raise ValueError("proposed expiry or VersionId invalid")
    source = runtime_bindings.get("sourceContext")
    cost = runtime_bindings.get("costContext")
    if (type(source) is not dict or set(source) != {"commit", "tree", "clean"} or
            source != {"commit":host_commit,"tree":host_tree,"clean":True} or shell.get("source") != source):
        raise ValueError("proposed source context must bind the reviewed clean operator source")
    if (type(cost) is not dict or set(cost) != {"grossCeilingCents","reconciledGrossCents","residualReserveCents",
            "maximumRunCents","ledgerSha256","cutoffUtc","status"} or cost.get("status") != "PROPOSED_CONTEXT" or
            type(cost.get("grossCeilingCents")) is not int or cost["grossCeilingCents"] != 2500 or
            any(type(cost.get(k)) is not int or cost[k] < 0 for k in
                ("reconciledGrossCents","residualReserveCents","maximumRunCents")) or
            cost["reconciledGrossCents"] + cost["residualReserveCents"] + cost["maximumRunCents"] > 2500 or
            type(cost.get("ledgerSha256")) is not str or len(cost["ledgerSha256"]) != 64 or
            not re.fullmatch(r"[0-9a-f]{64}",cost["ledgerSha256"]) or
            type(cost.get("cutoffUtc")) is not str):
        raise ValueError("proposed cost context is incomplete or exceeds the existing ceiling")
    shell_cost = shell.get("cost")
    if type(shell_cost) is not dict or any(shell_cost.get(k) != cost[k] for k in
            ("grossCeilingCents","reconciledGrossCents","residualReserveCents","maximumRunCents","ledgerSha256","cutoffUtc")):
        raise ValueError("proposed cost context does not match request shell")


def build_phase_execution_documents(static_packet, definition, runtime_bindings):
    """Build the exact node request bodies before their own VersionIds exist.

    The caller must publish these bytes create-only, then supply the returned
    VersionIds to build_requests. VersionIds are deliberately not inputs here.
    """
    future = runtime_bindings.get("future")
    required = {"clusterId", "expiresAtUtc", "operationId", "planSha256"}
    if type(future) is not dict or not required.issubset(future):
        raise ValueError("document phase requires cluster, expiry, operation and plan inputs")
    if any(type(future[k]) is not str or not future[k] for k in required):
        raise ValueError("document phase runtime inputs must be nonempty strings")
    run_id = static_packet["runId"]
    account, region = static_packet["phase4Binding"]["account"], static_packet["phase4Binding"]["region"]
    app = definition["sourceBindings"]["qualifiedApplication"]
    app_commit = app["commit"]
    host_commit = definition["sourceBindings"]["hostOperatorSource"]["commit"]
    candidate = app["candidateContentSha256"]
    input_ref = definition["dataset"]["phase4InputManifest"]
    hadoop_ref = next(x for x in static_packet["directSourceFiles"] if x["path"] == "configs/hadoop.conf")
    packet6 = static_packet["phase6RequestSkeleton"]
    spark_ref, binding_ref = packet6["phase6ConfigTemplate"], packet6["executionBindingTemplate"]
    cluster_id, expiry, opid, plan_sha = (future[k] for k in ("clusterId", "expiresAtUtc", "operationId", "planSha256"))
    p4doc = copy.deepcopy(static_packet["phase4RequestSkeleton"])
    p4doc.update({"schema":"scholarchain.phase4-stage-and-submit.v2", "account":account, "region":region,
        "clusterId":cluster_id, "runId":run_id, "operationId":opid, "sourceCommit":app_commit,
        "planSha256":plan_sha, "expiresAtUtc":expiry, "config":{
            "uri":"s3://" + hadoop_ref["bucket"] + "/" + hadoop_ref["key"], "versionId":hadoop_ref["versionId"],
            "sha256":hadoop_ref["sha256"], "bytes":hadoop_ref["bytes"]}})
    p6doc = copy.deepcopy(packet6)
    p6doc.update({"schema":"scholarchain.phase6-stage-submit-export.v10", "clusterId":cluster_id,
        "runId":run_id, "operationId":opid, "sourceCommit":host_commit,
        "applicationSourceCommit":app_commit, "candidateSha256":candidate,
        "planSha256":plan_sha, "expiresAtUtc":expiry})
    p6doc["phase4Outputs"]["snapshot"] = "dblp-prefix-2026-11-01-compatible-selection"
    p6doc["toolPins"]["runtimeEnvSha256"] = EXPECTED_RUNTIME_ENV_SHA256
    p6doc["sparkResources"] = {k:v for k,v in definition["sparkProfile"].items()
        if k in {"profile","driverCores","driverMemoryMiB","driverMemoryOverheadMiB","executorCores",
            "executorMemoryMiB","executorMemoryOverheadMiB","dynamicAllocation","executorInstances",
            "defaultParallelism","sqlShufflePartitions"}}
    return {"phase4Request":p4doc, "phase6Request":p6doc}


def build_requests(static_packet, definition, runtime_bindings, ops, *, mode="synthetic-noauthority"):
    """Return full outer request + Phase 4/6 documents from frozen inputs.

    runtime_bindings must include an explicit `outerRequestShell`; its common
    identity, ledger, source, and deployment-context fields are test/operator
    inputs. Future cluster/request Version/operation/expiry values must be
    labeled non-authority by the caller.
    """
    request = copy.deepcopy(runtime_bindings["outerRequestShell"])
    # Remove an unrelated placeholder from the explicitly synthetic shell.
    request["deployment"]["resources"].pop("alarm", None)
    profile = definition["sparkProfile"]["profile"]
    if profile not in ("A", "B") or static_packet["rowId"] != profile + "3":
        raise ValueError("profile/packet mismatch")
    account, region = static_packet["phase4Binding"]["account"], static_packet["phase4Binding"]["region"]
    run_id = static_packet["runId"]
    app_commit = definition["sourceBindings"]["qualifiedApplication"]["commit"]
    host_commit = definition["sourceBindings"]["hostOperatorSource"]["commit"]
    host_tree = definition["sourceBindings"]["hostOperatorSource"]["tree"]
    _validate_factory_inputs(runtime_bindings, request, mode=mode, host_commit=host_commit, host_tree=host_tree)
    node_documents = build_phase_execution_documents(static_packet, definition, runtime_bindings)
    candidate = definition["sourceBindings"]["qualifiedApplication"]["candidateContentSha256"]
    input_ref = definition["dataset"]["phase4InputManifest"]
    hadoop_ref = next(x for x in static_packet["directSourceFiles"] if x["path"] == "configs/hadoop.conf")
    packet6 = static_packet["phase6RequestSkeleton"]
    spark_ref, binding_ref = packet6["phase6ConfigTemplate"], packet6["executionBindingTemplate"]
    future = runtime_bindings["future"]
    cluster_id, expiry, opid = future["clusterId"], future["expiresAtUtc"], future["operationId"]
    plan_sha = future["planSha256"]

    request["runId"] = opid
    request["source"] = {"commit": host_commit, "tree": definition["sourceBindings"]["hostOperatorSource"]["tree"], "clean": True}
    request["identity"].update({"account": account, "region": region})
    request["deployment"].update({"environment": "phase15", "planSha256": plan_sha})
    request["deployment"]["images"] = {"qualifiedApplicationBase": QUALIFIED_APPLICATION_BASE_LABEL}
    # Do not carry unrelated placeholder/legacy resource aliases from the
    # reusable shell.  The Phase 15 A/B request is built from the exact
    # verified static references below.
    request["deployment"]["resources"] = {}
    resources = request["deployment"]["resources"]
    art_bucket = input_ref["uri"].split("/")[2]
    log_bucket = static_packet["nativeBatch"]["roots"]["hadoop"]["bucket"]
    app = definition["sourceBindings"]["qualifiedApplication"]
    shared = definition["sharedRuntimeReferences"]
    runtime_manifest = shared["runtimeManifest"]
    yarn = next(x for x in shared["runtimeArchives"] if x["role"] == "runtime-yarn-jars")
    spark = next(x for x in shared["runtimeArchives"] if x["role"] == "runtime-spark-yarn")
    jdk = next(x for x in shared["runtimeArchives"] if x["role"] == "runtime-jdk")
    resources.update({
        "emrClusterId": cluster_id, "batchBucket": log_bucket, "artifactBucket": art_bucket,
        "applicationSourceRevision": app_commit, "applicationCandidateContentSha256": candidate,
        "hadoopBundleUri": static_packet["phase4RequestSkeleton"]["phase4Jar"]["uri"],
        "hadoopBundleSha256": static_packet["phase4RequestSkeleton"]["phase4Jar"]["sha256"],
        "hadoopConfigUri": "s3://" + hadoop_ref["bucket"] + "/" + hadoop_ref["key"], "hadoopConfigSha256": hadoop_ref["sha256"],
        "hadoopConfigBytes": str(hadoop_ref["bytes"]),
        "sparkBundleUri": packet6["sparkBundle"]["uri"], "sparkBundleSha256": packet6["sparkBundle"]["sha256"],
        "phase6LogBucket": log_bucket,
        "sparkRuntimeManifestUri": runtime_manifest["uri"], "sparkRuntimeManifestVersionId": runtime_manifest["versionId"],
        "sparkRuntimeManifestSha256": runtime_manifest["sha256"],
        "sparkRuntimeEnvSha256": EXPECTED_RUNTIME_ENV_SHA256,
        "sparkRuntimeArchiveUri": spark["uri"], "sparkRuntimeArchiveVersionId": spark["versionId"], "sparkRuntimeArchiveSha256": spark["sha256"],
        "sparkJdkArchiveUri": jdk["uri"], "sparkJdkArchiveVersionId": jdk["versionId"], "sparkJdkArchiveSha256": jdk["sha256"],
        "sparkYarnArchiveUri": yarn["uri"], "sparkYarnArchiveVersionId": yarn["versionId"],
        "sparkYarnArchiveSha256": yarn["sha256"], "sparkYarnArchiveBytes": str(yarn["bytes"]),
        "sparkYarnArchiveHdfsUri": static_packet["phase4Binding"]["runtimeArchive"]["hdfsUri"],
        "sparkJavaRelease": "17.0.20.1+1", "sparkVersion": "3.5.7", "sparkScalaBinaryVersion": "2.13",
        "sparkApplicationArtifactSha256": packet6["sparkBundle"]["sha256"],
    })
    resources.pop("sparkRuntimePreflightJson", None)
    resources.pop("sparkRuntimePreflightSha256", None)
    resources["sparkYarnArchiveHdfsUri"] = resources["sparkYarnArchiveHdfsUri"]
    resources["phase4ExecutionRequestsJson"] = "{}"
    resources["phase6ExecutionRequestsJson"] = "{}"
    resources["phase6TemplateDocumentsJson"] = "{}"
    snapshot_id = "dblp-prefix-2026-11-01-compatible-selection"
    request["dataset"] = {"manifestSha256":input_ref["sha256"], "snapshotIds":[snapshot_id]}
    request["actions"] = sorted(ops.PHASE15_AB_HOST_ACTIONS)
    for recipe in request["recipes"]:
        if recipe.get("action") == "collect_emr" and recipe.get("service") == "emr" and recipe.get("operation") == "DescribeStep":
            recipe["parameters"] = {"clusterId":cluster_id}
            recipe["maxCalls"] = 384
    request["bounds"].update({"deadlineUtc":future["expiresAtUtc"], "maxDurationSeconds":7200,
        "maxCalls":4096, "maxPages":64, "maxBytes":50_000_000, "maxRetries":0,
        "timeoutSeconds":1200, "maxConcurrency":1, "maxPolls":64, "maxRows":10000})
    request["evidence"]["requiredArtifacts"] = ["cost-inputs.json", "interruption.json", "phase15-live-raw.json"]

    row = copy.deepcopy(request["experiment"]["plan"]["jobRuns"][0])
    rootdefs = static_packet["nativeBatch"]["roots"]
    row.update({"runId":run_id, "snapshotId":snapshot_id,
        "outputBucket":log_bucket, "hadoopOutputPrefix":rootdefs["hadoop"]["prefix"].rstrip("/"),
        "sparkOutputPrefix":rootdefs["spark"]["prefix"].rstrip("/"),
        "hadoopConfigUri":"s3://" + hadoop_ref["bucket"] + "/" + hadoop_ref["key"], "hadoopConfigSha256":hadoop_ref["sha256"], "hadoopConfigBytes":hadoop_ref["bytes"],
        "sparkConfigUri":spark_ref["uri"], "sparkConfigSha256":spark_ref["sha256"],
        "sparkBindingUri":binding_ref["uri"], "sparkBindingSha256":binding_ref["sha256"],
        "executionId":static_packet["executionId"], "sourceCommit":app_commit, "candidateSha256":candidate,
        "inputManifestSha256":input_ref["sha256"], "eventLogBucket":log_bucket,
        "eventLogPrefix":rootdefs["spark"]["prefix"].rstrip("/").rsplit("/output", 1)[0] + "/events"})
    rows = [row]

    # Build complete source-shaped Phase 4 request, outer binding and argv.
    runtime_prefix = runtime_manifest["uri"].split("/sha256/",1)[0]
    p4doc = node_documents["phase4Request"]
    p4doc["config"] = {"uri":row["hadoopConfigUri"], "versionId":hadoop_ref["versionId"],
        "sha256":row["hadoopConfigSha256"], "bytes":row["hadoopConfigBytes"]}
    p4raw = _canon(p4doc)
    p4sha = hashlib.sha256(p4raw.encode("utf-8")).hexdigest()
    p4req = _future_ref(runtime_prefix + "/sha256/" + p4sha + "/phase4-execution-request.json", p4raw, future["phase4RequestVersionId"])
    p4binding = copy.deepcopy(static_packet["phase4Binding"])
    p4binding.update({"clusterId":cluster_id, "runId":run_id, "operationId":opid,
        "sourceCommit":app_commit, "planSha256":plan_sha, "expiresAtUtc":expiry, "request":p4req})
    p4binding_raw = _canon(p4binding)
    p4args = ["python3", "-c", ops._phase4_packed_bootstrap_literal(ops._phase4_bootstrap_source()), p4binding_raw]
    request["recipes"][row["hadoopSubmitRecipeIndex"]]["parameters"].update({
        "clusterId":cluster_id, "steps":[{"Name":"phase4-"+run_id, "ActionOnFailure":"CANCEL_AND_WAIT",
            "HadoopJarStep":{"Jar":"command-runner.jar", "Args":p4args}}]})
    resources["phase4ExecutionRequestsJson"] = _canon({run_id:p4raw})

    # Build full Phase 6 document and source-shaped launcher binding.
    p6doc = node_documents["phase6Request"]
    p6raw = _canon(p6doc)
    p6sha = hashlib.sha256(p6raw.encode("utf-8")).hexdigest()
    p6req = _future_ref(runtime_prefix + "/sha256/" + p6sha + "/phase6-execution-request.json", p6raw, future["phase6RequestVersionId"])
    p6binding = copy.deepcopy(static_packet["phase6Binding"])
    p6binding.update({"clusterId":cluster_id, "runId":run_id, "operationId":opid,
        "sourceCommit":host_commit, "applicationSourceCommit":app_commit,
        "candidateSha256":candidate, "planSha256":plan_sha, "expiresAtUtc":expiry, "requestRef":p6req})
    p6binding_raw = _canon(p6binding)
    p6args = ["python3", "-c", ops._phase6_packed_bootstrap_literal(ops._phase6_step_bootstrap_source()),
        "--binding-json", p6binding_raw]
    request["recipes"][row["sparkSubmitRecipeIndex"]]["parameters"].update({
        "clusterId":cluster_id, "steps":[{"Name":"phase6-"+run_id, "ActionOnFailure":"CANCEL_AND_WAIT",
            "HadoopJarStep":{"Jar":"command-runner.jar", "Args":p6args}}]})
    resources["phase6ExecutionRequestsJson"] = _canon({run_id:p6raw})
    config_raw = runtime_bindings["sparkConfigTemplateRawByRun"][run_id]
    binding_raw = runtime_bindings["executionBindingTemplateRawByRun"][run_id]
    if (hashlib.sha256(config_raw.encode()).hexdigest() != row["sparkConfigSha256"] or
            hashlib.sha256(binding_raw.encode()).hexdigest() != row["sparkBindingSha256"]):
        raise ValueError("template raw bytes do not match the published A/B refs")
    resources["phase6TemplateDocumentsJson"] = _canon({run_id:{"config":config_raw, "executionBinding":binding_raw}})
    expected_node_hashes = runtime_bindings.get("publishedNodeBodySha256ByRun", {}).get(run_id)
    if expected_node_hashes is not None and expected_node_hashes != {"phase4":p4sha, "phase6":p6sha}:
        raise ValueError("published node body hashes differ from final outer request bodies")

    # Replace only host-bound pieces of the existing operator shell; all static
    # data rows, recipes and nested request docs are derived below.
    request["experiment"]["experimentId"] = "phase15-" + profile
    request["experiment"]["plan"].update({"repetitions":1,
        "warmupSeconds":0, "measurementSeconds":60, "concurrency":1,
        "maxLogicalOperations":1, "jobRuns":rows,
        "nativeBatchMode":"required"})
    request["experiment"]["plan"]["minimumCapacity"] = 1
    # The native-paired A/B route obtains workload, capacity, counter and event
    # log metrics from its native receipts; it has no CloudWatch projection IDs.
    request["experiment"]["plan"]["metricProjection"] = {}
    request["experiment"]["bindings"] = {"datasetSnapshotSha256":input_ref["sha256"]}
    if profile == "B":
        scaling_sha = definition["largerInputAndScalingPolicy"]["scalingPolicySha256"]
        request["experiment"]["bindings"].update({"largerInputSha256":input_ref["sha256"],
            "scalingPolicySha256":scaling_sha})
        request["experiment"]["plan"].update({"largerInputSha256":input_ref["sha256"],
            "scalingPolicySha256":scaling_sha})
    ordered = [request["recipes"][row[k]]["parameters"] for k in ("hadoopSubmitRecipeIndex", "sparkSubmitRecipeIndex")]
    job_config = hashlib.sha256(_canon({"jobRuns":rows,"submitRecipes":ordered}).encode()).hexdigest()
    request["experiment"]["plan"]["jobConfigSha256"] = job_config
    request["experiment"]["bindings"]["jobConfigSha256"] = job_config
    # The archive plan is a local, template-mode input. Provider-assigned step
    # IDs remain null until a real AddJobFlowSteps response exists.
    native = static_packet["nativeBatch"]
    config_hashes = {"hadoop": row["hadoopConfigSha256"], "spark": row["sparkConfigSha256"]}
    native_plan = {"schema":"scholarchain.native-batch-plan.v1", "runId":run_id,
        "executionId":row["executionId"], "source":{"commit":app_commit,"candidateSha256":candidate},
        "inputRawManifestSha256":input_ref["sha256"], "selectedRecordCount":static_packet["selectedRecordCount"],
        "stageConfigSha256":config_hashes,
        "configGlobalSha256":hashlib.sha256(_canon({"schema":"scholarchain.native-config-capsule.v1",
            "stageConfigSha256":config_hashes}).encode()).hexdigest(),
        "expectedStepIDs":{"hadoop":None,"spark":None}}
    plan_path = runtime_bindings["nativePlanPathByRun"][run_id]
    native_plan_raw = _canon(native_plan).encode("utf-8")
    request["recipes"] = [r for r in request["recipes"]
        if not (r.get("action") == "collect_metrics" and r.get("service") == "cloudwatch" and r.get("operation") == "GetMetricData")]
    for recipe in request["recipes"]:
        params = recipe.get("parameters", {})
        if recipe.get("service") == "emr" and "clusterId" in params:
            params["clusterId"] = cluster_id
        if recipe.get("service") == "s3" and recipe.get("operation") == "GetBucketLocation":
            params["bucket"] = log_bucket
    native_roots=[]; direct_files=[]
    roots = native["roots"]
    source_root = copy.deepcopy(roots["source"])
    for root_name, role in (("source","source"),("hadoop","hadoop"),("spark","spark"),("steps","steps")):
        if role == "steps":
            base_prefix = roots["spark"]["prefix"].rstrip("/").rsplit("/output",1)[0]
            r = {"bucket":roots["spark"]["bucket"],"prefix":base_prefix+"/steps/",
                 "maxObjects":128,"maxBytes":2_000_000,"maxPages":4,"maxSeconds":120,"pageSize":128}
        else: r = roots[root_name]
        rid = role
        list_index=len(request["recipes"])
        request["recipes"].append({"action":"collect_emr","service":"s3","operation":"ListObjectVersions",
            "parameters":{"bucket":r["bucket"],"prefix":r["prefix"],"maxKeys":r["pageSize"]},
            "allowPageToken":True,"maxCalls":r["maxPages"],"maxPages":r["maxPages"]})
        get_index=len(request["recipes"])
        request["recipes"].append({"action":"collect_emr","service":"s3","operation":"GetObject",
            "parameters":{"bucket":r["bucket"],"key":"$nativeBatch:"+rid},
            "allowPageToken":False,"maxCalls":r["maxObjects"],"maxPages":1})
        native_roots.append({"rootId":rid,"bucket":r["bucket"],"prefix":r["prefix"],"pathPrefix":role,
            "maxObjects":r["maxObjects"],"maxBytes":r["maxBytes"],"maxPages":r["maxPages"],
            "pageSize":r["pageSize"],"maxSeconds":r["maxSeconds"],
            "listRecipeIndex":list_index,"getRecipeIndex":get_index})
    for ref in roots["source"]["directFiles"]:
        direct_files.append({"rootId":"source","path":ref["destination"],"key":ref["key"],
            "versionId":ref["versionId"],"bytes":ref["bytes"],"sha256":ref["sha256"]})
    for operation in ("ListInstanceFleets", "ListInstances"):
        request["recipes"].append({"action":"collect_metrics","service":"emr","operation":operation,
            "parameters":{"clusterId":cluster_id},"allowPageToken":False,"maxCalls":384,"maxPages":1})
    total=native["aggregate"]
    request["experiment"]["plan"]["nativeBatches"]=[{"schema":"scholarchain.native-roots-collection.v1",
        "runId":run_id,"executionId":row["executionId"],"sourceCommit":app_commit,
        "candidateSha256":candidate,"inputManifestSha256":input_ref["sha256"],
        "selectedRecordCount":static_packet["selectedRecordCount"],"roots":native_roots,
        "directFiles":direct_files,"bounds":{"maxObjects":total["maxObjects"],"maxBytes":total["maxBytes"],
            "maxPages":total["maxPages"],"maxSeconds":total["maxSeconds"],"pageSize":total["pageSize"]},
        "planPath":plan_path,"planSha256":hashlib.sha256(native_plan_raw).hexdigest()}]
    return {"request":request, "phase4Request":p4doc,
        "phase6Request":p6doc, "nativePlan":native_plan,
        "futureAuthorityLabel":"SYNTHETIC_NONAUTHORITY" if mode == "synthetic-noauthority" else "PROPOSED_CONTEXT_NOT_AUTHORIZED"}

