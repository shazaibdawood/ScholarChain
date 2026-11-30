"""Isolated guard draft for the reviewed Phase 15 known-state plan only."""
from __future__ import annotations
import hashlib
import json
import math
from pathlib import Path

PLAN_SHA = "c2d9592561fa14e7c54d87f1105dc8de06c5f82d53fff85f51d480082117b937"
PLAN_JSON_SHA = "4574037a4c69ad885fd68552555872ef65d1b81c8d5b69b239ab2c4c67ae2cc6"
SAFE_PROJECTION_SHA = "ded69703d495954f04109564e5c91ec5bc828da60ebc5cbf5b3838c9fe2a620d"
STATE_SHA = "9a96da4c38b4eaf37a0d812b3fa572e8d746983107d81ce7963e36608b4b6c7d"
LINEAGE = "c420e3f2-41f5-b3d5-12f0-01bb6c4e8943"
SERIAL = 69
ACCOUNT = "001531385091"
REGION = "us-east-2"
ADDRESS = 'aws_dynamodb_table.records["EvidenceBundle"]'
IMPORT_ID = "scholarchain-course-EvidenceBundle"
EXPECTED_TAGS = {"CostCenter":"course-project","Course":"CS441","Environment":"course",
                "Expires":"human-managed","GitSHA":"8780c115d5ac27563ab692809d8c61dc77ed337c",
                "Owner":"scholarchain","Project":"scholarchain"}


class Refused(ValueError):
    pass


def sha(path: Path, cap: int = 1_073_741_824) -> str:
    if path.is_symlink() or not path.is_file() or path.stat().st_size > cap:
        raise Refused("bounded regular artifact required")
    h = hashlib.sha256()
    with path.open("rb") as f:
        for block in iter(lambda: f.read(1024 * 1024), b""):
            h.update(block)
    return h.hexdigest()


def strict_json(path: Path, cap: int = 50_000_000) -> dict:
    raw = path.read_bytes()
    if not raw or len(raw) > cap:
        raise Refused("JSON size bound violated")
    def unique(pairs):
        result = {}
        for key, value in pairs:
            if key in result:
                raise Refused("duplicate JSON key")
            result[key] = value
        return result
    try:
        obj = json.loads(raw.decode("utf-8", "strict"), object_pairs_hook=unique,
                         parse_constant=lambda _: (_ for _ in ()).throw(Refused("invalid JSON constant")))
    except (UnicodeError, json.JSONDecodeError, RecursionError) as exc:
        raise Refused("invalid bounded JSON") from exc
    if type(obj) is not dict:
        raise Refused("top-level JSON object required")
    return obj


def validate_plan_document(plan: dict) -> dict:
    """Require the exact reviewed create/no-op/import-update action envelope."""
    if (plan.get("format_version") != "1.2" or plan.get("terraform_version") != "1.17.0"
            or plan.get("applyable") is not True or plan.get("complete") is not True
            or plan.get("errored") is not False):
        raise Refused("saved plan is incomplete, errored, non-applyable or an unexpected format")
    rows = plan.get("resource_changes")
    if type(rows) is not list or len(rows) != 168:
        raise Refused("resource-change inventory must contain all 168 actions")
    seen, counts, imports, update_rows, inventory = set(), {"create": 0, "no-op": 0, "update": 0}, [], [], []
    for row in rows:
        if type(row) is not dict or type(row.get("address")) is not str or type(row.get("change")) is not dict:
            raise Refused("malformed resource-change row")
        address, change = row["address"], row["change"]
        if address in seen:
            raise Refused("duplicate resource address")
        seen.add(address)
        actions = change.get("actions")
        if actions not in (["create"], ["no-op"], ["update"]):
            raise Refused("unexpected delete, replacement or other action")
        action = actions[0]
        counts[action] += 1
        inventory.append({"address": address, "actions": actions})
        importing = change.get("importing")
        if importing is not None:
            if type(importing) is not dict or set(importing) != {"id"}:
                raise Refused("import metadata schema is unexpected")
            imports.append({"address": address, "id": importing["id"]})
        if action == "update":
            update_rows.append(row)
    if counts != {"create": 98, "no-op": 69, "update": 1}:
        raise Refused("action counts differ from reviewed actual-plan summary")
    if imports != [{"address": ADDRESS, "id": IMPORT_ID}] or len(update_rows) != 1:
        raise Refused("exactly one EvidenceBundle import/update is required")
    update = update_rows[0]
    if (update["address"] != ADDRESS or update.get("type")!="aws_dynamodb_table"
            or update.get("mode")!="managed" or update["change"].get("importing") != {"id": IMPORT_ID}):
        raise Refused("EvidenceBundle is not the sole imported update")
    before, after = update["change"].get("before"), update["change"].get("after")
    if type(before) is not dict or type(after) is not dict:
        raise Refused("import/update before and after objects required for exact diff review")
    changed = {key for key in set(before) | set(after) if before.get(key) != after.get(key)}
    if changed != {"point_in_time_recovery", "tags"}:
        raise Refused("EvidenceBundle update includes an unreviewed attribute change")
    before_pitr, after_pitr = before.get("point_in_time_recovery"), after.get("point_in_time_recovery")
    if (before_pitr != [{"enabled":False,"recovery_period_in_days":0}]
            or after_pitr != [{"enabled":True,"recovery_period_in_days":0}]
            or before.get("tags") != {} or after.get("tags") != EXPECTED_TAGS):
        raise Refused("EvidenceBundle PITR or seven-tag change differs from reviewed plan")
    inventory.sort(key=lambda row: (row["address"], row["actions"][0]))
    return {"resourceChanges": len(rows), "actionCounts": counts, "resourceActions": inventory, "imports": imports,
            "updateAddress": ADDRESS, "changedAttributes": sorted(changed),
            "evidenceBundleTags": len(after["tags"]), "expectedTags": EXPECTED_TAGS,
            "deletes": 0, "replacements": 0}


def validate_sanitized_projection(path: Path) -> dict:
    """Check the independently whitelisted plan projection without raw plan access."""
    if sha(path, 2_000_000) != SAFE_PROJECTION_SHA:
        raise Refused("sanitized plan projection digest mismatch")
    doc = strict_json(path, 2_000_000)
    if (doc.get("schema") != "scholarchain.phase15.actual-plan-safe-projection.v1"
            or doc.get("planSourceCommit") != "9347c5965cbc1e469770008f679ea8cb3bcd023b"
            or doc.get("planSourceTree") != "bbc2378624b33ecf123888239c52d43953ff5d41"
            or doc.get("rawPlanJsonSha256") != PLAN_JSON_SHA or doc.get("planSha256") != PLAN_SHA
            or doc.get("rawPlanJsonRestrictedLocal") is not True or doc.get("priorStateBodyIncluded") is not False
            or doc.get("formatVersion") != "1.2" or doc.get("terraformVersion") != "1.17.0"
            or doc.get("applyable") is not True or doc.get("complete") is not True or doc.get("errored") is not False
            or doc.get("sevenEcsServicesDesiredZero") is not True):
        raise Refused("sanitized projection source/plan/completeness binding mismatch")
    rows=doc.get("resources"); counts={"create":0,"no-op":0,"update":0}; inventory=[]; imports=[]; target=None
    if type(rows) is not list or len(rows)!=168: raise Refused("sanitized complete address inventory required")
    seen=set()
    for row in rows:
        if type(row) is not dict or type(row.get("address")) is not str: raise Refused("projection address row malformed")
        address=row["address"]
        if address in seen: raise Refused("duplicate projected address")
        seen.add(address)
        actions=row.get("actions")
        if actions not in (["create"],["no-op"],["update"]): raise Refused("unsafe projected action")
        counts[actions[0]]+=1; inventory.append({"address":address,"actions":actions})
        importing=row.get("importing")
        if importing is not None: imports.append({"address":address,"id":importing.get("id"),"actions":actions})
        if address==ADDRESS: target=row
    if counts!={"create":98,"no-op":69,"update":1} or len(imports)!=1:
        raise Refused("sanitized action/import inventory mismatch")
    if (imports[0]!={"address":ADDRESS,"id":IMPORT_ID,"actions":["update"]}
            or target is None or target.get("type")!="aws_dynamodb_table"):
        raise Refused("sanitized projection import target/ID mismatch")
    diff=target.get("exactImportedTableChanges")
    if (type(diff) is not dict or set(diff)!={"point_in_time_recovery","tags"}
            or diff["point_in_time_recovery"]!={"before":[{"enabled":False,"recovery_period_in_days":0}],
                "after":[{"enabled":True,"recovery_period_in_days":0}],"afterUnknown":None}
            or diff["tags"]!={"before":{},"after":EXPECTED_TAGS,"afterUnknown":None}
            or target.get("afterConfiguration",{}).get("tags")!=EXPECTED_TAGS):
        raise Refused("sanitized EvidenceBundle before/after diff mismatch")
    inventory.sort(key=lambda item:(item["address"],item["actions"][0]))
    return {"resourceChanges":168,"actionCounts":counts,"resourceActions":inventory,
            "imports":[{"address":ADDRESS,"id":IMPORT_ID}],"changedAttributes":["point_in_time_recovery","tags"],
            "expectedTags":EXPECTED_TAGS,"sevenEcsServicesDesiredZero":True}


def validate_state_binding(backend: dict, state_path: Path) -> dict:
    expected = {"schema", "backend_type", "backend_key", "state_path", "tf_data_dir", "backend_metadata_sha256",
                "workspace", "account", "region", "state_lineage", "serial", "state_sha256",
                "backend_configuration_sha256", "observed_at"}
    if set(backend) != expected or backend.get("schema") != "scholarchain.phase12.backend-state.v1":
        raise Refused("existing-state backend receipt schema mismatch")
    if (backend.get("backend_type"), backend.get("workspace"), backend.get("account"), backend.get("region"),
            backend.get("state_lineage"), backend.get("serial"), backend.get("state_sha256")) != (
            "local", "default", ACCOUNT, REGION, LINEAGE, SERIAL, STATE_SHA):
        raise Refused("state preimage/account/backend binding differs from approved plan")
    if backend.get("backend_key") != str(state_path) or backend.get("state_path") != str(state_path):
        raise Refused("backend state path mismatch")
    actual = sha(state_path, 200_000_000)
    if actual != STATE_SHA:
        raise Refused("opaque state whole-file preimage changed")
    return {"stateSha256": actual, "lineage": LINEAGE, "serial": SERIAL}


def validate_review_binding(summary: dict, review: dict, plan_sha: str, plan_json_sha: str) -> None:
    if (review.get("schema") != "scholarchain.phase15.known-state-plan-review.v1"
            or review.get("planSha256") != plan_sha or review.get("planJsonSha256") != plan_json_sha
            or review.get("resourceChanges") != summary["resourceChanges"]
            or review.get("actionCounts") != summary["actionCounts"]
            or review.get("resourceActions") != summary["resourceActions"]
            or review.get("imports") != summary["imports"]
            or review.get("updateAddress") != ADDRESS
            or review.get("changedAttributes") != summary["changedAttributes"]
            or review.get("expectedTags") != EXPECTED_TAGS
            or type(review.get("reviewedGrossCostUsd")) not in (int, float)
            or type(review.get("reviewedGrossCostUsd")) is bool
            or not math.isfinite(review["reviewedGrossCostUsd"])
            or review["reviewedGrossCostUsd"] < 0):
        raise Refused("independent human plan review does not bind this exact action inventory")



# Reusable KMS recovery policy gate. It deliberately does not authorize execution.
KMS_UPDATE_ADDRESS = "aws_kms_key.data"
ALLOWED_KMS_CREATES = {
    'aws_s3vectors_index.semantic["collaboration-community-v1"]',
    'aws_s3vectors_index.semantic["collaboration-path-v1"]',
    'aws_s3vectors_index.semantic["paper-abstract-v1"]',
    'aws_s3vectors_index.semantic["researcher-profile-v1"]',
    'aws_s3vectors_index.semantic["topic-institution-summary-v1"]',
    "aws_iam_role_policy.vector_reader", "aws_iam_role_policy.vector_writer"}
EXPECTED_ADDRESS_SET_SHA256 = "efd53c275b2a15334f136d1e363d43dfc52d3b7caf718eef5f88db3f70c9f8ad"
KMS_SID = "S3VectorsIndexingDecrypt"

def _canonical_json(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode("utf-8")

def validate_kms_recovery_plan(plan: dict, reviewed: dict, authority: dict, expected_addresses: set[str]) -> dict:
    """Validate a later actual plan against exact reviewer and human records.

    Hashes are supplied only as bindings; semantic checks below independently
    constrain the address/action envelope and KMS policy transition.
    """
    required = {"schema", "status", "planSha256", "planJsonSha256", "stateSha256",
                "stateLineage", "stateSerial", "reviewedProjectionSha256",
                "operatorCommit", "operatorTree", "planSourceCommit", "planSourceTree",
                "configurationSha256", "tfvarsSha256", "providerLockSha256", "expiresUtc",
                "grossCeilingBeforeCreditsUsd", "newAllocationUsd", "maxGrossCostUsd",
                "maxRuntimeSeconds", "reserveSeconds", "humanDecisionSha256", "kmsPolicyBeforeSha256",
                "kmsPolicyAfterSha256", "addedPolicySid", "vectorIndexDimension", "vectorProfileId", "vectorModelId", "embeddingDescriptorSha256", "embeddingModelVersionSha256"}
    if type(authority) is not dict or not required.issubset(authority) or authority.get("schema") != "scholarchain.phase15.kms-known-state-apply.v1" or authority.get("status") != "HUMAN_APPROVED_EXACT_REVIEWED_PLAN":
        raise Refused("exact future human KMS apply authority required")
    if authority.get("planSourceCommit") != authority.get("operatorCommit") or authority.get("planSourceTree") != authority.get("operatorTree"):
        raise Refused("plan and reviewed operator must use the exact same source commit/tree")
    if (authority.get("grossCeilingBeforeCreditsUsd") != 25 or type(authority.get("newAllocationUsd")) is not int or authority.get("newAllocationUsd") != 0
            or type(authority.get("maxGrossCostUsd")) not in (int,float) or type(authority.get("maxGrossCostUsd")) is bool or not math.isfinite(authority["maxGrossCostUsd"])
            or authority["maxGrossCostUsd"] < 0 or authority["maxGrossCostUsd"] > 2
            or authority.get("vectorIndexDimension") != 512 or authority.get("vectorProfileId") != "bedrock-titan-v2-512"
            or authority.get("vectorModelId") != "amazon.titan-embed-text-v2:0"
            or authority.get("embeddingDescriptorSha256") != "32b4614118e3cde71ee68b9bbf4f77e6f6ef9f5ab6a1d9a3df00f8a3ecbc427f"
            or authority.get("embeddingModelVersionSha256") != "c40e707737663e4456f6ee04473076665dc7a52d9363f3733d5a89cd9bd6f3e6"
            or authority.get("maxRuntimeSeconds") != 900 or authority.get("reserveSeconds") != 60 or authority.get("maxOverallSeconds") != 960
            or authority.get("chargesAndHeadroomUnknown") is not True or authority.get("reserve10Approved") is not False
            or authority.get("retentionClockReset") is not False):
        raise Refused("cost ceiling, allowance, or one-attempt runtime scope mismatch")
    if (reviewed.get("schema") != "scholarchain.phase15.kms-known-state-plan-review.v1"
            or reviewed.get("planSha256") != authority.get("planSha256")
            or reviewed.get("planJsonSha256") != authority.get("planJsonSha256")
            or reviewed.get("stateSha256") != authority.get("stateSha256")
            or reviewed.get("stateLineage") != authority.get("stateLineage")
            or reviewed.get("stateSerial") != authority.get("stateSerial")
            or reviewed.get("operatorCommit") != authority.get("operatorCommit")
            or reviewed.get("operatorTree") != authority.get("operatorTree")
            or reviewed.get("reviewedProjectionSha256") != authority.get("reviewedProjectionSha256")
            or reviewed.get("planSourceCommit") != authority.get("planSourceCommit")
            or reviewed.get("planSourceTree") != authority.get("planSourceTree")
            or reviewed.get("configurationSha256") != authority.get("configurationSha256")
            or reviewed.get("tfvarsSha256") != authority.get("tfvarsSha256")
            or reviewed.get("providerLockSha256") != authority.get("providerLockSha256")
            or reviewed.get("reviewedGrossCostUsd") != authority.get("reviewedGrossCostUsd")
            or reviewed.get("kmsPolicyBeforeSha256") != authority.get("kmsPolicyBeforeSha256")
            or reviewed.get("kmsPolicyAfterSha256") != authority.get("kmsPolicyAfterSha256")
            or reviewed.get("addedPolicySid") != authority.get("addedPolicySid")
            or reviewed.get("vectorIndexDimension") != 512 or authority.get("vectorIndexDimension") != 512
            or reviewed.get("vectorProfileId") != authority.get("vectorProfileId")
            or reviewed.get("vectorModelId") != authority.get("vectorModelId")
            or reviewed.get("embeddingDescriptorSha256") != authority.get("embeddingDescriptorSha256")
            or reviewed.get("embeddingModelVersionSha256") != authority.get("embeddingModelVersionSha256")):
        raise Refused("review does not bind the exact human-authorized plan/state/source inputs")
    if hashlib.sha256(_canonical_json(sorted(expected_addresses))).hexdigest() != EXPECTED_ADDRESS_SET_SHA256:
        raise Refused("independent original 168-address inventory digest mismatch")
    if (plan.get("format_version") != "1.2" or plan.get("terraform_version") != "1.17.0"
            or plan.get("applyable") is not True or plan.get("complete") is not True
            or plan.get("errored") is not False or plan.get("deferred_changes") not in (None, [])):
        raise Refused("saved plan format/completeness/deferred action gate failed")
    rows=plan.get("resource_changes")
    if type(rows) is not list or len(rows) != len(expected_addresses) or len(expected_addresses) != 168:
        raise Refused("complete known 168-address inventory required")
    seen=set(); counts={"create":0,"no-op":0,"update":0}; creates=[]; update=None; inventory=[]
    for row in rows:
        if type(row) is not dict or type(row.get("address")) is not str or type(row.get("change")) is not dict:
            raise Refused("malformed resource action")
        address=row["address"]; change=row["change"]; actions=change.get("actions")
        if address in seen or address not in expected_addresses: raise Refused("duplicate or unreviewed resource address")
        if address.split(".",1)[0] != row.get("type"): raise Refused("resource address/type mismatch")
        seen.add(address)
        if actions not in (["create"],["no-op"],["update"]): raise Refused("delete/replace/import/move/deferred action refused")
        action=actions[0]; counts[action]+=1; inventory.append({"address":address,"actions":actions})
        if change.get("importing") is not None or row.get("previous_address") is not None:
            raise Refused("import or move is outside authority")
        if action == "create": creates.append(row)
        elif action == "update":
            if update is not None: raise Refused("only the exact KMS update is permitted")
            update=row
    if seen != expected_addresses or update is None or update.get("address") != KMS_UPDATE_ADDRESS:
        raise Refused("inventory incomplete or sole update is not aws_kms_key.data")
    if counts["create"] > 7 or counts["update"] != 1 or counts["no-op"] != 167-counts["create"]:
        raise Refused("only one KMS update and at most seven creates are permitted")
    if any(r["address"] not in ALLOWED_KMS_CREATES for r in creates):
        raise Refused("create address outside exact five-index/two-policy pending set")
    expected_create_types={**{a:"aws_s3vectors_index" for a in ALLOWED_KMS_CREATES if a.startswith("aws_s3vectors_index.")},
                           **{a:"aws_iam_role_policy" for a in ALLOWED_KMS_CREATES if a.startswith("aws_iam_role_policy.")}}
    if any(r.get("type") != expected_create_types[r["address"]] for r in creates):
        raise Refused("pending create resource type differs from exact address")
    for row in creates:
        if row["type"]=="aws_s3vectors_index" and (type(row.get("change",{}).get("after")) is not dict or row["change"]["after"].get("dimension")!=512):
            raise Refused("every recreated S3 Vectors index must use the reviewed 512 dimension")
    if update.get("type")!="aws_kms_key" or update.get("mode")!="managed":
        raise Refused("sole update must be managed aws_kms_key.data")
    ecs=[r for r in rows if r["address"].startswith("aws_ecs_service.service[")]
    if len(ecs)!=7 or any(r.get("change",{}).get("actions")!=["no-op"] or type(r.get("change",{}).get("after")) is not dict or r["change"]["after"].get("desired_count")!=0 for r in ecs):
        raise Refused("all seven ECS services must remain no-op with desired_count zero")
    if reviewed.get("sevenEcsServicesDesiredZero") is not True:
        raise Refused("review must affirm ECS desired count remains zero")
    change=update["change"]; before=change.get("before"); after=change.get("after")
    if type(before) is not dict or type(after) is not dict or {k for k in set(before)|set(after) if before.get(k)!=after.get(k)} != {"policy"}:
        raise Refused("aws_kms_key.data may change only its policy attribute")
    if type(before) is not dict or type(after) is not dict or change.get("after_unknown") not in ({},None):
        raise Refused("KMS policy before/after values must be known and reviewable")
    before_policy=before.get("policy"); after_policy=after.get("policy")
    def parse_policy(value):
        if type(value) is not str: raise Refused("KMS policy must be represented as JSON text")
        def unique(pairs):
            d={}
            for k,v in pairs:
                if k in d: raise Refused("duplicate policy JSON key")
                d[k]=v
            return d
        try: return json.loads(value, object_pairs_hook=unique, parse_constant=lambda _: (_ for _ in ()).throw(Refused("invalid policy constant")))
        except (ValueError,TypeError,RecursionError) as exc: raise Refused("invalid KMS policy JSON") from exc
    old=parse_policy(before_policy); new=parse_policy(after_policy)
    if (type(old) is not dict or type(new) is not dict or type(old.get("Statement")) is not list
            or type(new.get("Statement")) is not list): raise Refused("KMS policy statement arrays required")
    old_statements=old["Statement"]; new_statements=new["Statement"]
    if ({k:v for k,v in old.items() if k!="Statement"} != {k:v for k,v in new.items() if k!="Statement"}
            or set(old) != set(new)):
        raise Refused("KMS policy top-level fields other than Statement must be preserved exactly")
    old_sids=[s.get("Sid") for s in old_statements if type(s) is dict and type(s.get("Sid")) is str]
    new_sids=[s.get("Sid") for s in new_statements if type(s) is dict and type(s.get("Sid")) is str]
    if len(old_sids)!=len(set(old_sids)) or len(new_sids)!=len(set(new_sids)):
        raise Refused("duplicate KMS policy SID")
    if len(new_statements)!=len(old_statements)+1 or any(s not in new_statements for s in old_statements):
        raise Refused("all prior KMS policy statements must be preserved with exactly one addition")
    added=[s for s in new_statements if s not in old_statements]
    if len(added)!=1 or type(added[0].get("Sid")) is not str:
        raise Refused("exactly one newly added KMS policy SID required")
    if added[0]["Sid"] != KMS_SID or reviewed.get("addedPolicySid") != KMS_SID or authority.get("addedPolicySid") != KMS_SID:
        raise Refused("new KMS statement SID differs from independent review and human authority")
    expected_arns={
        "arn:aws:s3vectors:us-east-2:001531385091:bucket/scholarchain-course-semantic-001531385091/index/"+name
        for name in ("collaboration-community-v1","collaboration-path-v1","paper-abstract-v1",
                     "researcher-profile-v1","topic-institution-summary-v1")}
    statement=added[0]
    if (statement.get("Effect") != "Allow"
            or statement.get("Principal") != {"Service":"indexing.s3vectors.amazonaws.com"}
            or statement.get("Action") not in ("kms:Decrypt",["kms:Decrypt"])
            or statement.get("Resource") != "*"
            or statement.get("Condition") != {
                "StringEquals":{"aws:SourceAccount":"001531385091"},
                "ArnLike":{"aws:SourceArn":["arn:aws:s3vectors:us-east-2:001531385091:bucket/scholarchain-course-semantic-001531385091",*sorted(expected_arns)]},
                "ForAnyValue:StringEquals":{"kms:EncryptionContextKeys":["aws:s3vectors:arn","aws:s3vectors:resource-id"]}}):
        raise Refused("new KMS SID must be exact S3Vectors indexing Decrypt statement with account, five index ARNs, and encryption-context keys")
    if any("*" in str(v) for v in (statement.get("Principal"),statement.get("Action"),statement.get("Condition"))):
        raise Refused("wildcards are forbidden in new KMS principal, action, or conditions")
    if (hashlib.sha256(_canonical_json(old)).hexdigest()!=reviewed.get("kmsPolicyBeforeSha256")
            or hashlib.sha256(_canonical_json(new)).hexdigest()!=reviewed.get("kmsPolicyAfterSha256")
            or authority.get("kmsPolicyBeforeSha256")!=reviewed.get("kmsPolicyBeforeSha256")
            or authority.get("kmsPolicyAfterSha256")!=reviewed.get("kmsPolicyAfterSha256")):
        raise Refused("KMS policy before/after hashes differ from reviewed values")
    inventory.sort(key=lambda x:x["address"])
    if reviewed.get("resourceActions") != inventory or reviewed.get("actionCounts") != counts:
        raise Refused("reviewed full inventory/actions differ from saved plan")
    return {"resourceChanges":len(rows),"actionCounts":counts,"resourceActions":inventory,
            "kmsPolicyBeforeSha256":hashlib.sha256(_canonical_json(old)).hexdigest(),
            "kmsPolicyAfterSha256":hashlib.sha256(_canonical_json(new)).hexdigest(),
            "addedPolicySid":added[0]["Sid"],"deletes":0,"replacements":0,"imports":0,"moves":0}

