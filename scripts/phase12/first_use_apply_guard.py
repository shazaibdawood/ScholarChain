"""Candidate first-use saved-plan apply contract guard.

Preparation only: this module validates local artifacts and builds no command
unless explicitly invoked by a future independently approved Windows entrypoint.
It has no AWS, Terraform, filesystem mutation, or source checkout side effects.
"""
from __future__ import annotations
import hashlib
import json
import re
from urllib.parse import urlparse
from pathlib import Path
from datetime import datetime, timezone
from datetime import timedelta

PLAN_SOURCE_SHA = "bfb2eca07b9476e9fdf44319f9fe9403aa35ef4a"
PLAN_TREE_SHA = "95fa28c8db68931bedc935e0567ce9b0f440d57f"
PLAN_SHA256 = "65cdcc1ad2bc8c24e509021ef1b791f280e1f4f6219c8bd2d57ee1425e9ce697"
PLAN_JSON_SHA256 = "c581f043f04102e2b2ef60721b7b5bf7a39aae870f4428448bea7cd912e19365"
BACKEND_SHA256 = "20c374753b5569345a946c940d76689c3107192df39a5eb538b381ed2c7bf3df"
CONFIG_SHA256 = "73eecb36b77d19ee50cdc64efeb62ea7185c4305f157474ab18831ee0adb52ec"
FOUNDATION_MANIFEST_SHA256 = "ae02b2df7a5caa0ac85385da7b4a996ef3ca32709564ea5d2a55bef0c8facc9c"
NAMECHECK_REQUEST_SHA256 = "0b47454cb8b657dbbcd32790134e01508b3a20da0585249f6dc27b7b39dd398c"
EXPECTED_CREATE_ACTIONS = 168
EXPECTED_NAMES = {
    "cloudwatch_alarm_names": sorted([
        "scholarchain-course-dlq-visible", "scholarchain-course-ArtifactRegistry-read-throttles",
        "scholarchain-course-EntityLinkCache-read-throttles", "scholarchain-course-EvidenceBundle-read-throttles",
        "scholarchain-course-QuerySession-read-throttles", "scholarchain-course-RunLedger-read-throttles",
        "scholarchain-course-ArtifactRegistry-write-throttles", "scholarchain-course-EntityLinkCache-write-throttles",
        "scholarchain-course-EvidenceBundle-write-throttles", "scholarchain-course-QuerySession-write-throttles",
        "scholarchain-course-RunLedger-write-throttles", "scholarchain-course-ecs-cpu-high",
        "scholarchain-course-ecs-memory-high", "scholarchain-course-jobs-oldest-message"]),
    "cloudwatch_dashboard_names": ["scholarchain-course"],
    "sqs_queue_names": ["scholarchain-course-jobs-dlq.fifo", "scholarchain-course-jobs.fifo"],
    "ecs_cluster_names": ["scholarchain-course"]}
FOUNDATION_FLAGS = {"enable_nat": False, "enable_emr": False, "enable_neptune": False,
    "enable_runtime_services": False, "enable_interface_endpoints": False,
    "enable_bedrock_endpoint": False, "enable_bedrock_runtime_endpoint": False,
    "enable_states_endpoint": False}
HEX = re.compile(r"^[0-9a-f]{64}$")
GIT = re.compile(r"^[0-9a-f]{40}$")

class Refused(ValueError):
    pass

def sha(path: str | Path, cap: int = 1_073_741_824) -> str:
    p = Path(path)
    if p.is_symlink() or not p.is_file() or p.stat().st_size > cap:
        raise Refused("required bounded regular artifact missing or unsafe")
    for parent in p.parents:
        if parent.is_symlink() or (hasattr(parent,"is_junction") and parent.is_junction()):
            raise Refused("artifact path cannot traverse symlink or junction")
    h = hashlib.sha256()
    with p.open("rb") as f:
        for b in iter(lambda: f.read(1024 * 1024), b""):
            h.update(b)
    return h.hexdigest()

def strict_json(path: str | Path, cap: int = 50_000_000) -> dict:
    p = Path(path)
    if p.is_symlink() or not p.is_file() or p.stat().st_size > cap:
        raise Refused("required bounded JSON file missing or unsafe")
    for parent in p.parents:
        if parent.is_symlink() or (hasattr(parent,"is_junction") and parent.is_junction()):
            raise Refused("JSON path cannot traverse symlink or junction")
    def unique(pairs):
        d = {}
        for k,v in pairs:
            if k in d: raise Refused("duplicate JSON key")
            d[k] = v
        return d
    try:
        obj = json.loads(p.read_text(encoding="utf-8"), object_pairs_hook=unique,
                         parse_constant=lambda _: (_ for _ in ()).throw(Refused("invalid JSON number")))
    except (UnicodeError, json.JSONDecodeError) as e:
        raise Refused("invalid JSON") from e
    if type(obj) is not dict: raise Refused("expected JSON object")
    return obj

def receipt_fields(path: str | Path) -> dict[str,str]:
    p = Path(path)
    if p.is_symlink() or not p.is_file() or p.stat().st_size > 4096: raise Refused("plan receipt unsafe")
    values = {}
    for line in p.read_text(encoding="ascii").splitlines():
        if not line or line.count("=") != 1: raise Refused("malformed plan receipt")
        k,v = line.split("=",1)
        if k in values: raise Refused("duplicate receipt field")
        values[k] = v
    required = {"source_sha","provider_lock_sha256","tfvars_sha256","backend_receipt_sha256","plan_sha256","terraform_detailed_exit"}
    if set(values) != required: raise Refused("plan receipt schema mismatch")
    return values

def verify_create_inventory(plan: dict, review: dict, account: str, region: str, expected_count: int = EXPECTED_CREATE_ACTIONS) -> list[dict]:
    changes = plan.get("resource_changes")
    if type(changes) is not list or len(changes) != expected_count:
        raise Refused(f"expected {expected_count} plan actions")
    inventory=[]
    for row in changes:
        if type(row) is not dict or type(row.get("address")) is not str or type(row.get("change")) is not dict \
                or row["change"].get("actions") != ["create"]:
            raise Refused("first-use plan permits create-only actions; replacement/update/delete/import denied")
        inventory.append({"address":row["address"],"actions":["create"]})
    inventory.sort(key=lambda r:r["address"])
    if (review.get("kind") != "SCHOLARCHAIN_PHASE12_PLAN_REVIEW_V1"
            or review.get("source_sha") != PLAN_SOURCE_SHA
            or review.get("account") != account or review.get("region") != region
            or review.get("reviewed_controls") != ["iam", "network", "encryption"]
            or review.get("plan_sha256") != PLAN_SHA256 or review.get("plan_json_sha256") != PLAN_JSON_SHA256
            or review.get("resource_actions") != inventory
            or review.get("stateful_action_addresses") != [r["address"] for r in inventory]):
        raise Refused("independent review does not bind the complete create-only plan inventory")
    return inventory

def verify_collision_receipt(path: str | Path, account: str, region: str, principal_arn: str,
                             expected_names: dict, now=None) -> dict:
    receipt = strict_json(path, 1_000_000)
    fields = {"schema","plan_sha256","account","region","principal_arn","observed_at","expected_names",
              "existing_names","source_request_sha256","response_sha256s"}
    try:
        observed = datetime.fromisoformat(receipt.get("observed_at", "").replace("Z", "+00:00"))
    except (AttributeError, ValueError) as exc:
        raise Refused("collision receipt observation timestamp invalid") from exc
    current = now or datetime.now(timezone.utc)
    hashes = receipt.get("response_sha256s")
    if (set(receipt) != fields or receipt.get("schema") != "scholarchain.phase12.name-absence.v1"
            or receipt.get("plan_sha256") != PLAN_SHA256 or receipt.get("account") != account
            or receipt.get("region") != region or receipt.get("principal_arn") != principal_arn
            or receipt.get("expected_names") != expected_names or receipt.get("existing_names") != []
            or receipt.get("source_request_sha256") != NAMECHECK_REQUEST_SHA256
            or type(hashes) is not dict or set(hashes) != {"N01","N02","N03","N04"}
            or any(type(v) is not str or not HEX.fullmatch(v) for v in hashes.values())
            or observed.tzinfo is None or observed > current or current-observed > timedelta(seconds=300)):
        raise Refused("fresh exact-name collision evidence missing, stale, or inconsistent")
    folder = Path(path).parent
    observations = {}
    for name in ("N01","N02","N03","N04"):
        evidence = folder / (name + ".json")
        if sha(evidence, 131072) != hashes[name]:
            raise Refused("collision raw-response digest mismatch")
        observations[name] = strict_json(evidence,131072)
    def no_token(obj):
        return obj.get("NextToken") in (None, "")
    alarm = observations["N01"]
    if (not no_token(alarm) or alarm.get("Names") != []): raise Refused("alarm name collision or incomplete read")
    dashboards = observations["N02"]
    if (not no_token(dashboards) or type(dashboards.get("Names")) is not list
            or any(type(v) is not str for v in dashboards["Names"])):
        raise Refused("dashboard read is incomplete or malformed")
    if set(dashboards["Names"]) & set(expected_names["cloudwatch_dashboard_names"]):
        raise Refused("planned dashboard name already exists")
    queues = observations["N03"]
    urls = queues.get("Urls")
    if (set(queues) != {"Urls", "NextToken"} or not no_token(queues)
            or (urls is not None and (type(urls) is not list or any(type(v) is not str for v in urls)))):
        raise Refused("queue read is incomplete or malformed")
    existing_queue_names = set()
    for url in urls or []:
        parsed=urlparse(url)
        if parsed.scheme != "https" or parsed.netloc != f"sqs.{region}.amazonaws.com":
            raise Refused("queue response URL is not in the approved account region")
        parts=parsed.path.strip("/").split("/")
        if len(parts) != 2 or parts[0] != account or not parts[1]:
            raise Refused("queue response URL account/path is malformed")
        existing_queue_names.add(parts[1])
    if existing_queue_names & set(expected_names["sqs_queue_names"]): raise Refused("planned SQS queue name already exists")
    cluster = observations["N04"]
    failures = cluster.get("Failures")
    cluster_name=expected_names["ecs_cluster_names"][0]
    cluster_arn=f"arn:aws:ecs:{region}:{account}:cluster/{cluster_name}"
    if (set(cluster) != {"Clusters","Failures"} or cluster.get("Clusters") != []
            or type(failures) is not list or len(failures) != 1
            or type(failures[0]) is not dict or set(failures[0]) != {"Arn","Reason"}
            or failures[0].get("Reason") != "MISSING"
            or failures[0].get("Arn") not in (cluster_name,cluster_arn)):
        raise Refused("ECS cluster read did not prove explicit MISSING result")
    return receipt

def verify_absent_state_path(backend: dict, state_path: str | Path, tf_data_dir: str | Path, tf_root: str | Path, plan_path: str | Path) -> Path:
    state = Path(state_path)
    data = Path(tf_data_dir)
    root = Path(tf_root)
    plan = Path(plan_path)
    if not state.is_absolute() or ".." in state.parts or backend.get("state_path") != str(state):
        raise Refused("approved state path mismatch")
    if (not data.is_absolute() or backend.get("tf_data_dir") != str(data)
            or backend.get("backend_key") != str(state)
            or backend.get("campaign_id") not in state.parts
            or state.parent.name != "state" or state.parent.parent != plan.parent):
        raise Refused("state, data directory, and plan must share the approved campaign binding")
    for p in (state, *state.parents, data, *data.parents, root, *root.parents, plan, *plan.parents):
        if p.is_symlink() or (hasattr(p,"is_junction") and p.is_junction()):
            raise Refused("state path cannot traverse symlink or junction")
    if any(backend.get(k) is not None for k in ("state_lineage","serial","state_sha256")):
        raise Refused("absent-state receipt must not invent lineage, serial, or digest")
    forbidden = [state,Path(str(state)+".backup"),Path(str(state)+".lock.info"),Path(str(state)+".tflock"),
        state.parent / f".{state.name}.lock.info", data/"terraform.tfstate", data/"terraform.tfstate.backup",
        data/"terraform.tfstate.lock.info", data/"environment", data/"workspaces", data/".terraform.tfstate.lock.info",
        root/".terraform"/"terraform.tfstate", root/".terraform"/"environment", root/".terraform"/"terraform.tfstate.backup",
        root/".terraform"/"terraform.tfstate.lock.info", root/".terraform"/".terraform.tfstate.lock.info",
        root/"terraform.tfstate.d", root/".terraform"/"workspace", root/".terraform"/"workspaces",
        root/"terraform.tfstate", root/"terraform.tfstate.backup", root/"terraform.tfstate.lock.info",
        root/".terraform.tfstate.lock.info"]
    if any(p.exists() or p.is_symlink() for p in forbidden): raise Refused("first-use state appeared before apply")
    return state

def validate(*, approval_path, backend_path, plan_path, receipt_path, plan_json_path,
             review_path, manifest_path, namecheck_manifest_path, collision_path, state_path, tf_data_dir, tf_root, account, region, profile,
             operator_source_sha, operator_tree_sha, operator_helper_sha256,
             lock_path, tfvars_path, config_sha256, terraform_path, aws_cli_path,
             now=None) -> dict:
    """Validate a new exact-apply approval and return a bounded argv description.

    This is intentionally a guard-only candidate; a future Windows runner must
    perform preflight, one fresh STS check, revalidation, pending marker, bounded
    exact-plan apply, and bounded post-apply state verification.
    """
    a = strict_json(approval_path, 65536)
    expected = {"schema","kind","status","expires_at","plan_source_sha","plan_tree_sha",
        "operator_source_sha","operator_tree_sha","operator_helper_sha256","account","region",
        "principal_arn","aws_profile","plan_sha256","plan_json_sha256","plan_receipt_sha256",
        "plan_review_sha256","foundation_action_manifest_sha256","backend_receipt_sha256",
        "configuration_sha256","provider_lock_sha256","tfvars_sha256","terraform_binary_sha256",
        "aws_cli_binary_sha256","state_path","apply_evidence_path","collision_receipt_sha256","namecheck_request_sha256","max_runtime_seconds",
        "max_stabilization_seconds","max_gross_cost_usd","reviewed_gross_cost_usd","acknowledged_collision_race_risk",
        "acknowledged_ecs_service_linked_role_effect","acknowledged_persistent_cost_and_future_cleanup_gate"}
    if set(a) != expected or a.get("schema") != "scholarchain.phase12.first-use-apply.v1" \
            or a.get("kind") != "PHASE12_FIRST_USE_APPLY" \
            or a.get("status") != "HUMAN_APPROVED_EXACT_FIRST_USE_SAVED_PLAN_APPLY":
        raise Refused("new exact first-use apply approval schema/status required")
    if (a["plan_source_sha"],a["plan_tree_sha"],a["plan_sha256"],a["plan_json_sha256"],
        a["backend_receipt_sha256"],a["configuration_sha256"]) != (
        PLAN_SOURCE_SHA,PLAN_TREE_SHA,PLAN_SHA256,PLAN_JSON_SHA256,BACKEND_SHA256,CONFIG_SHA256):
        raise Refused("approval does not preserve the reviewed plan/source/backend/configuration baseline")
    if a["operator_source_sha"] != operator_source_sha or a["operator_tree_sha"] != operator_tree_sha \
            or a["operator_helper_sha256"] != operator_helper_sha256:
        raise Refused("operator source identity must be bound separately from plan source identity")
    if not GIT.fullmatch(operator_source_sha) or not GIT.fullmatch(operator_tree_sha) or not HEX.fullmatch(operator_helper_sha256):
        raise Refused("operator source identity malformed")
    if (a["account"],a["region"],a["aws_profile"]) != (account,region,profile):
        raise Refused("live account, region, or profile differs from approval")
    if (a["acknowledged_collision_race_risk"] is not True
            or a["acknowledged_ecs_service_linked_role_effect"] is not True
            or a["acknowledged_persistent_cost_and_future_cleanup_gate"] is not True):
        raise Refused("human approval must acknowledge collision race, conditional service role, and continuing cost/cleanup gates")
    if not isinstance(a["principal_arn"],str) or not a["principal_arn"].startswith(f"arn:aws:sts::{account}:assumed-role/"):
        raise Refused("approval principal does not bind the expected account")
    expiry = datetime.fromisoformat(a["expires_at"].replace("Z","+00:00"))
    current = now or datetime.now(timezone.utc)
    if expiry.tzinfo is None or expiry <= current: raise Refused("approval expired or lacks timezone")
    backend = strict_json(backend_path,65536)
    if sha(backend_path) != BACKEND_SHA256: raise Refused("first-use backend receipt digest mismatch")
    if (backend.get("schema"),backend.get("backend_type"),backend.get("state_status"),backend.get("workspace"),
        backend.get("backend_metadata_sha256"),backend.get("account"),backend.get("region")) != (
        "scholarchain.phase12.backend-state.v2","local","ABSENT_FIRST_USE","default","ABSENT",account,region):
        raise Refused("backend receipt is not the approved absent-state local v2 context")
    if backend.get("backend_configuration_sha256") != CONFIG_SHA256:
        raise Refused("backend receipt configuration identity differs from original plan")
    state = verify_absent_state_path(backend, state_path, tf_data_dir, tf_root, plan_path)
    if sha(plan_path) != PLAN_SHA256 or sha(plan_json_path) != PLAN_JSON_SHA256:
        raise Refused("exact saved plan or plan JSON digest mismatch")
    if sha(receipt_path) != a["plan_receipt_sha256"] or sha(review_path) != a["plan_review_sha256"]:
        raise Refused("plan receipt or independent review digest mismatch")
    if sha(manifest_path) != FOUNDATION_MANIFEST_SHA256 or sha(manifest_path) != a["foundation_action_manifest_sha256"]:
        raise Refused("foundation action manifest digest mismatch")
    name_manifest = strict_json(namecheck_manifest_path, 1_000_000)
    if (sha(namecheck_manifest_path) != NAMECHECK_REQUEST_SHA256 or a["namecheck_request_sha256"] != NAMECHECK_REQUEST_SHA256
            or name_manifest.get("schema") != "scholarchain.proposed-first-use-name-check.v1"
            or name_manifest.get("plan_sha256") != PLAN_SHA256 or name_manifest.get("account") != account
            or name_manifest.get("region") != region or name_manifest.get("expected_names") != EXPECTED_NAMES
            or name_manifest.get("aggregateSecondsIncludingFinalization") != 110
            or name_manifest.get("aggregateResponseBytes") != 131072):
        raise Refused("exact-name read request manifest digest mismatch")
    if sha(collision_path) != a["collision_receipt_sha256"]: raise Refused("fresh collision receipt digest mismatch")
    manifest = strict_json(manifest_path, 1_000_000)
    if (manifest.get("schema") != "scholarchain.phase12.foundation-action-manifest.v1"
            or manifest.get("plan_source_sha") != PLAN_SOURCE_SHA or manifest.get("plan_tree_sha") != PLAN_TREE_SHA
            or manifest.get("plan_sha256") != PLAN_SHA256 or manifest.get("plan_json_sha256") != PLAN_JSON_SHA256
            or manifest.get("account") != account or manifest.get("region") != region
            or type(manifest.get("application_source_sha")) is not str or not GIT.fullmatch(manifest["application_source_sha"])
            or manifest.get("flags") != FOUNDATION_FLAGS or manifest.get("expected_name_checks") != EXPECTED_NAMES):
        raise Refused("foundation action manifest plan, target, flags, or collision-name inventory mismatch")
    receipt = receipt_fields(receipt_path)
    if (receipt["source_sha"],receipt["plan_sha256"],receipt["backend_receipt_sha256"]) != (PLAN_SOURCE_SHA,PLAN_SHA256,BACKEND_SHA256):
        raise Refused("plan receipt source/plan/backend binding mismatch")
    for label,path,key in (("lock",lock_path,"provider_lock_sha256"),("tfvars",tfvars_path,"tfvars_sha256"),
                           ("terraform",terraform_path,"terraform_binary_sha256"),("aws cli",aws_cli_path,"aws_cli_binary_sha256")):
        if sha(path) != a[key]: raise Refused(f"{label} digest mismatch")
        if label in ("lock", "tfvars") and receipt[key] != a[key]: raise Refused(f"plan receipt {label} digest mismatch")
    if config_sha256 != CONFIG_SHA256 or a["configuration_sha256"] != CONFIG_SHA256:
        raise Refused("configuration digest differs from original plan baseline")
    plan = strict_json(plan_json_path)
    review = strict_json(review_path,50_000_000)
    inventory = verify_create_inventory(plan, review, account, region)
    if manifest.get("resource_actions") != inventory:
        raise Refused("foundation manifest action list differs from saved-plan JSON")
    verify_collision_receipt(collision_path,account,region,a["principal_arn"],EXPECTED_NAMES,now=now)
    if type(a["max_runtime_seconds"]) is not int or not 1 <= a["max_runtime_seconds"] <= 570: raise Refused("apply runtime bound invalid")
    if type(a["max_stabilization_seconds"]) is not int or not 1 <= a["max_stabilization_seconds"] <= 30: raise Refused("stabilization reserve must fit the 600-second outer limit")
    if a["max_runtime_seconds"] + a["max_stabilization_seconds"] > 600: raise Refused("apply plus stabilization exceeds 600-second outer limit")
    if type(a["max_gross_cost_usd"]) not in (int,float) or type(a["reviewed_gross_cost_usd"]) not in (int,float) \
            or not 0 <= a["reviewed_gross_cost_usd"] <= a["max_gross_cost_usd"] <= 25:
        raise Refused("gross cost approval bound invalid")
    if a["reviewed_gross_cost_usd"] != review.get("reviewed_gross_cost_usd"):
        raise Refused("approved reviewed cost differs from independent plan review")
    return {"state_path":str(state),"plan_sha256":PLAN_SHA256,"apply_evidence_path":a["apply_evidence_path"],
            "max_runtime_seconds":a["max_runtime_seconds"],"max_stabilization_seconds":a["max_stabilization_seconds"],
            "argv_suffix":["apply",f"-state={state}","-input=false","-no-color",str(Path(plan_path).resolve())]}






