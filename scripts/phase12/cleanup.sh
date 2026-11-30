#!/usr/bin/env bash
set -Eeuo pipefail
source "$(dirname -- "${BASH_SOURCE[0]}")/common.sh"
if safe_info "$@"; then exit 0; fi
[[ $# -eq 0 || $# -eq 1 && "$1" == --execute ]] || die 'Usage: cleanup.sh [--help|--offline-check|--list|--execute]'
step INVENTORY ephemeral-and-retained-scope
safe_info --list
if [[ ${1:-} != --execute ]]; then die 'Cleanup is never implicit. Review the finite ephemeral list above; use --execute only under a separate approved work order and authorization.'; fi
require_cloud_authorization

# Intentionally unreachable while LOCAL_ONLY is active. No general destroy command or dynamic target is accepted.
cleanup_candidate() {
  local phase="${PHASE12_CLEANUP_PHASE:-prepare}" signoff="${PHASE12_CLEANUP_SIGNOFF:-}" inventory="${PHASE12_CLEANUP_INVENTORY:-}"
  local plan="${PHASE12_CLEANUP_PLAN_FILE:-}" plan_sha="${PHASE12_CLEANUP_PLAN_SHA256:-}"
  local evidence="${PHASE12_CLEANUP_EVIDENCE_DIR:-}"
  local -a targets=(
    'aws_ecs_service.service["query"]' 'aws_ecs_service.service["graph"]'
    'aws_ecs_service.service["vector"]' 'aws_ecs_service.service["ranking"]'
    'aws_ecs_service.service["synthesis"]' 'aws_ecs_service.service["verification"]'
    'aws_ecs_service.service["worker"]' 'aws_sqs_queue.jobs' 'aws_sqs_queue.dlq'
  )
  [[ "$phase" == prepare || "$phase" == apply ]] || die 'Cleanup phase must be prepare or apply.'
  [[ -n "$inventory" && -n "$evidence" ]] || die 'Fresh quiescence inventory and new evidence directory required.'
  safe_file "$inventory" quiescence-inventory
  [[ ! -e "$evidence" && ! -L "$evidence" ]] || die 'Evidence directory must be new.'
  python3 - "$inventory" <<'PY'
import json,sys
from pathlib import Path
q=Path(sys.argv[1])
if q.is_symlink() or not q.is_file() or q.stat().st_size>1048576: raise SystemExit("invalid bounded inventory")
i=json.loads(q.read_text(encoding="utf-8"))
if type(i) is not dict or i.get("quiescent") is not True or i.get("retained_resources_preserved") is not True: raise SystemExit("fresh quiescence/preservation inventory required")
PY
  mkdir -m 700 -- "$evidence"
  if [[ "$phase" == prepare ]]; then
    plan="$evidence/cleanup.tfplan"
    terraform -chdir="$TF_ROOT" plan -destroy -input=false -no-color -target='aws_ecs_service.service["query"]' -target='aws_ecs_service.service["graph"]' -target='aws_ecs_service.service["vector"]' -target='aws_ecs_service.service["ranking"]' -target='aws_ecs_service.service["synthesis"]' -target='aws_ecs_service.service["verification"]' -target='aws_ecs_service.service["worker"]' -target=aws_sqs_queue.jobs -target=aws_sqs_queue.dlq -out="$plan" 2>&1 | tee "$evidence/terraform-plan.log"
    terraform -chdir="$TF_ROOT" show -json "$plan" >"$evidence/cleanup-plan.json"
    python3 - "$evidence/cleanup-plan.json" "${targets[@]}" >"$evidence/cleanup-plan-review.json" <<'PY'
import json,sys
d=json.load(open(sys.argv[1],encoding="utf-8")); allowed=set(sys.argv[2:]); changes=d.get("resource_changes")
if not isinstance(changes,list): raise SystemExit("missing resource_changes")
seen=set()
for c in changes:
 if type(c) is not dict or c.get("address") not in allowed or c.get("change",{}).get("actions")!=["delete"]: raise SystemExit("plan contains an unapproved address or action")
 seen.add(c["address"])
if not seen: raise SystemExit("plan contains no deletions")
print(json.dumps({"delete_addresses":sorted(seen)},separators=(",",":")))
PY
    printf 'Cleanup plan prepared for review only: %s SHA256=%s\n' "$plan" "$(hash_file "$plan")"
    die 'No apply occurs in prepare phase. Obtain separate human approval binding this exact plan digest and inventory, then use apply phase with the same plan.'
  fi
  [[ -n "$signoff" && -n "$plan" && -n "$plan_sha" ]] || die 'Apply phase requires exact saved plan, SHA-256, and separate signoff.'
  safe_file "$signoff" cleanup-signoff; safe_file "$plan" saved-cleanup-plan; hex64 "$plan_sha" cleanup-plan
  [[ "$(hash_file "$plan")" == "$plan_sha" ]] || die 'Saved cleanup plan digest mismatch.'
  terraform -chdir="$TF_ROOT" show -json "$plan" >"$evidence/cleanup-plan.json"
  python3 - "$evidence/cleanup-plan.json" "${targets[@]}" >"$evidence/cleanup-plan-review.json" <<'PY'
import json,sys
d=json.load(open(sys.argv[1],encoding="utf-8")); allowed=set(sys.argv[2:]); changes=d.get("resource_changes")
if not isinstance(changes,list): raise SystemExit("missing resource_changes")
seen=set()
for c in changes:
 if type(c) is not dict or c.get("address") not in allowed or c.get("change",{}).get("actions")!=["delete"]: raise SystemExit("plan contains an unapproved address or action")
 seen.add(c["address"])
if not seen: raise SystemExit("plan contains no deletions")
print(json.dumps({"delete_addresses":sorted(seen)},separators=(",",":")))
PY
  python3 - "$signoff" "$inventory" "$plan_sha" <<'PY'
import hashlib,json,sys
from pathlib import Path
def read(p):
 q=Path(p)
 if q.is_symlink() or not q.is_file() or q.stat().st_size>1048576: raise SystemExit("invalid bounded evidence")
 return q.read_bytes()
s=json.loads(read(sys.argv[1]))
if type(s) is not dict or set(s)!={"status","plan_sha256","inventory_sha256"} or s["status"]!="HUMAN_APPROVED_EXACT_EPHEMERAL_CLEANUP": raise SystemExit("cleanup signoff schema invalid")
if s["plan_sha256"]!=sys.argv[3] or s["inventory_sha256"]!=hashlib.sha256(read(sys.argv[2])).hexdigest(): raise SystemExit("cleanup signoff binding mismatch")
PY
  [[ "${PHASE12_CLEANUP_APPROVED_PLAN_SHA256:-}" == "$plan_sha" ]] || die 'Explicit approved plan digest mismatch.'
  terraform -chdir="$TF_ROOT" apply -input=false -no-color "$plan" 2>&1 | tee "$evidence/terraform-apply.log"
}

cleanup_candidate
