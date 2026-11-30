"""Materialize a synthetic/proposed A/B request from explicit public inputs.

This CLI only serializes request data and the native batch plan. It never
opens a Session, contacts a cloud service, creates approvals, or runs Terraform.
"""
from __future__ import annotations

import argparse
import hashlib
import importlib
import json
import sys
from pathlib import Path


def canon(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=True)


def read_json(path):
    return json.loads(Path(path).read_text(encoding="utf-8-sig"))


def main():
    parser = argparse.ArgumentParser()
    for arg in ("packet", "definition", "shell", "runtime-bindings", "config-template",
                "binding-template", "factory", "ops-root", "output"):
        parser.add_argument("--" + arg, required=True, type=Path)
    parser.add_argument("--mode", required=True, choices=("synthetic-noauthority", "proposed-actual-inputs"))
    parser.add_argument("--documents-only", action="store_true",
                        help="emit Phase 4/6 node bodies before their own VersionIds exist")
    parser.add_argument("--documents-result", type=Path,
                        help="bind final outer serialization to a prior node-document result after publication VersionIds are supplied")
    args = parser.parse_args()

    ops_root = args.ops_root.resolve()
    sys.path.insert(0, str(ops_root))
    ops = importlib.import_module("scripts.phase14.operations")
    sys.path.insert(0, str(args.factory.resolve().parent))
    factory = importlib.import_module(args.factory.stem)
    packet, definition = read_json(args.packet), read_json(args.definition)
    bindings = read_json(args.runtime_bindings)
    run_id = packet["runId"]
    if args.mode == "synthetic-noauthority":
        bindings["future"]["operationId"] = "phase15-test-" + definition["sparkProfile"]["profile"]
    bindings["outerRequestShell"] = read_json(args.shell)
    bindings["nativePlanPathByRun"] = {run_id: str((args.output.parent / (packet["rowId"] + "-native-plan.json")).resolve())}
    bindings["sparkConfigTemplateRawByRun"] = {run_id: args.config_template.read_bytes().decode("utf-8")}
    bindings["executionBindingTemplateRawByRun"] = {run_id: args.binding_template.read_bytes().decode("utf-8")}
    if args.documents_result:
        prior = read_json(args.documents_result)
        docs = prior.get("documents") if prior.get("schema") == "scholarchain.phase15.ab-node-document-result.v1" else None
        if prior.get("profile") != definition["sparkProfile"]["profile"] or type(docs) is not dict or set(docs) != {"phase4", "phase6"}:
            raise SystemExit("prior node-document result profile/schema mismatch")
        bindings["publishedNodeBodySha256ByRun"] = {run_id: {k: docs[k]["sha256"] for k in ("phase4", "phase6")}}
    args.output.parent.mkdir(parents=True, exist_ok=True)
    if args.documents_only:
        docs = factory.build_phase_execution_documents(packet, definition, bindings)
        runtime_manifest = definition["sharedRuntimeReferences"]["runtimeManifest"]["uri"]
        runtime_prefix = runtime_manifest.split("/sha256/", 1)[0]
        records = {}
        for name, doc, filename in (("phase4", docs["phase4Request"], "phase4-execution-request.json"),
                                     ("phase6", docs["phase6Request"], "phase6-execution-request.json")):
            raw = canon(doc).encode("utf-8")
            digest = hashlib.sha256(raw).hexdigest()
            node_path = args.output.parent / filename
            node_path.write_bytes(raw)
            records[name] = {"path": str(node_path.resolve()), "sha256": digest, "bytes": len(raw),
                "prospectivePublishedUri": runtime_prefix + "/sha256/" + digest + "/" + filename}
        summary = {"schema": "scholarchain.phase15.ab-node-document-result.v1",
            "status": "NODE_DOCUMENTS_ONLY_NOAUTHORITY", "profile": definition["sparkProfile"]["profile"],
            "authority": "NO_PUBLICATION_NO_SESSION_NO_AWS_NO_TERRAFORM", "documents": records,
            "limitations": ["No request VersionIds are required while generating these bodies.",
                "Publish these exact bytes create-only, capture returned VersionIds, then pass those refs to final outer serialization.",
                "This invocation neither publishes nor claims VersionIds."]}
        result_path = args.output.with_suffix(".documents-result.json")
        result_path.write_text(json.dumps(summary, sort_keys=True, indent=2) + "\n", encoding="utf-8")
        print(json.dumps(summary, sort_keys=True))
        return 0

    result = factory.build_requests(packet, definition, bindings, ops, mode=args.mode)
    plan_path = Path(bindings["nativePlanPathByRun"][run_id])
    plan_bytes = canon(result["nativePlan"]).encode("utf-8")
    request_bytes = canon(result["request"]).encode("utf-8")
    plan_path.write_bytes(plan_bytes)
    args.output.write_bytes(request_bytes)
    node_bodies = {}
    resource_docs = result["request"]["deployment"]["resources"]
    for name, resource_key, filename in (("phase4", "phase4ExecutionRequestsJson", "phase4-execution-request.json"),
                                         ("phase6", "phase6ExecutionRequestsJson", "phase6-execution-request.json")):
        mapping = json.loads(resource_docs[resource_key])
        if set(mapping) != {run_id} or mapping[run_id] != canon(result[name + "Request"]):
            raise SystemExit("final outer node body differs from request map")
        node_raw = mapping[run_id].encode("utf-8")
        node_path = args.output.parent / filename
        node_path.write_bytes(node_raw)
        node_bodies[name] = {"path": str(node_path.resolve()), "sha256": hashlib.sha256(node_raw).hexdigest(),
            "bytes": len(node_raw), "bodyMatchesOuterMap": True}
    summary = {
        "schema": "scholarchain.phase15.ab-request-builder-result.v1",
        "status": "SERIALIZED_NOAUTHORITY" if args.mode == "synthetic-noauthority" else "SERIALIZED_PROPOSED_NOT_AUTHORIZED",
        "authority": result["futureAuthorityLabel"],
        "profile": definition["sparkProfile"]["profile"],
        "requestPath": str(args.output.resolve()),
        "requestSha256": hashlib.sha256(request_bytes).hexdigest(),
        "requestBytes": len(request_bytes),
        "nativePlanPath": str(plan_path),
        "nativePlanSha256": hashlib.sha256(plan_bytes).hexdigest(),
        "nativePlanBytes": len(plan_bytes),
        "phaseExecutionRequestBodies": node_bodies,
        "operationsSourcePath": str((ops_root / "scripts/phase14/operations.py").resolve()),
        "operationsSourceSha256": hashlib.sha256((ops_root / "scripts/phase14/operations.py").read_bytes()).hexdigest(),
        "limitations": ["No Root live_runner validator invoked.", "No Session/AWS/Terraform calls.", "No approval or execution authority created."],
    }
    result_path = args.output.with_suffix(".result.json")
    result_path.write_text(json.dumps(summary, sort_keys=True, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(summary, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
