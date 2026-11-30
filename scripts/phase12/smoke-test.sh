#!/usr/bin/env bash
set -Eeuo pipefail
source "$(dirname -- "${BASH_SOURCE[0]}")/common.sh"
if safe_info "$@"; then exit 0; fi
[[ $# -eq 0 ]] || die 'Usage: smoke-test.sh [--help|--offline-check]'

smoke_candidate() {
  local endpoint="${PHASE12_SMOKE_ENDPOINT:-}" sha="${PHASE12_EXPECTED_GIT_SHA:-}"
  local smoke_role="${PHASE12_SMOKE_ROLE:-}" ready="${PHASE12_EXPECTED_READY_VALUE:-}"
  local attempts="${PHASE12_SMOKE_ATTEMPTS:-3}" timeout="${PHASE12_SMOKE_TIMEOUT_SECONDS:-20}"
  local manifest="${PHASE12_DEPLOYMENT_MANIFEST:-}" evidence="${PHASE12_SMOKE_EVIDENCE_DIR:-}"
  local helper="$ROOT/scripts/phase12/receipts.py" bounded="$ROOT/scripts/phase12/bounded-command.py"
  local role fields cluster service taskdef repository digest expected task_arns attempt path code body stdout_file label
  local -a roles=(query graph vector ranking synthesis verification worker) row
  [[ "$endpoint" =~ ^https://[A-Za-z0-9.-]+(:[0-9]{1,5})?$ ]] || die 'Set an explicit HTTPS origin only, without credentials, paths, query, or fragment.'
  full_sha "$sha"
  [[ "$smoke_role" == query && "$ready" == ready ]] || die 'Explicit query role and expected readiness value ready are required.'
  [[ "$attempts" =~ ^[1-3]$ && "$timeout" =~ ^([1-9]|[12][0-9]|30)$ ]] || die 'Attempts must be 1..3 and timeout 1..30 seconds.'
  [[ -n "$manifest" && -n "$evidence" ]] || die 'Deployment manifest and new evidence directory are required.'
  safe_file "$manifest" deployment-manifest
  [[ ! -e "$evidence" && ! -L "$evidence" ]] || die 'Evidence directory must be new.'
  [[ -f "$helper" && ! -L "$helper" && -f "$bounded" && ! -L "$bounded" ]] || die 'Bounded command runner or receipt validator is missing or symlinked.'
  command -v python3 >/dev/null || die 'python3 unavailable.'
  command -v aws >/dev/null || die 'aws unavailable.'
  command -v curl >/dev/null || die 'curl unavailable.'
  mkdir -m 700 -- "$evidence"
  local deadline
  deadline="$(python3 -c 'import time; print("%.9f" % (time.monotonic()+90))')"

  bounded_local() {
    local name="$1" limit="$2"; shift 2
    python3 "$bounded" --timeout "$limit" --deadline "$deadline" \
      --stdout "$evidence/$name.stdout" --stderr "$evidence/$name.stderr" -- "$@"
  }
  bounded_aws() {
    local name="$1"; shift
    bounded_local "$name" 15 env AWS_MAX_ATTEMPTS=1 AWS_RETRY_MODE=standard AWS_PAGER= \
      aws --cli-connect-timeout 5 --cli-read-timeout 10 "$@"
  }

  bounded_local manifest-verification 10 python3 "$helper" verify-manifest --manifest "$manifest" --source-sha "$sha" >/dev/null || die 'Deployment manifest is invalid or has a different Git revision.'
  bounded_local manifest-sha256 5 python3 -c 'import hashlib,sys; h=hashlib.sha256(); f=open(sys.argv[1],"rb"); [h.update(b) for b in iter(lambda:f.read(1048576),b"")]; print(h.hexdigest())' "$manifest" || die 'Could not bind deployment manifest digest.'
  local manifest_digest
  manifest_digest="$(<"$evidence/manifest-sha256.stdout")"
  [[ "$manifest_digest" =~ ^[0-9a-f]{64}$ ]] || die 'Malformed deployment manifest digest.'
  printf '{"expected_git_sha":"%s","manifest_sha256":"%s","health_paths":["/healthz","/readyz"],"child_command_budget_seconds":90}\n' "$sha" "$manifest_digest" >"$evidence/smoke.json"

  for role in "${roles[@]}"; do
    bounded_local "manifest-role-$role" 10 python3 "$helper" role-fields --manifest "$manifest" --source-sha "$sha" --role "$role" || die "Invalid manifest role: $role"
    fields="$(<"$evidence/manifest-role-$role.stdout")"
    IFS=$'\t' read -r cluster service taskdef repository digest expected <<<"$fields"
    [[ -n "$cluster" && -n "$service" && -n "$taskdef" && -n "$repository" && -n "$digest" && "$expected" =~ ^[1-9][0-9]*$ ]] || die "Malformed validated role: $role"

    bounded_aws "$role-services" ecs describe-services --cluster "$cluster" --services "$service" --output json || die "DescribeServices failed or exceeded the shared deadline for $role."
    bounded_aws "$role-task-arns" ecs list-tasks --cluster "$cluster" --service-name "$service" --desired-status RUNNING --output json || die "ListTasks failed or exceeded the shared deadline for $role."
    bounded_local "$role-task-arns-parse" 5 python3 -c 'import json,sys; d=json.load(open(sys.argv[1],encoding="utf-8")); a=d.get("taskArns") if isinstance(d,dict) else None; assert isinstance(a,list) and a and len(a)<=100 and d.get("failures") in (None,[]) and all(isinstance(x,str) and x.startswith("arn:") for x in a); print("\n".join(a))' "$evidence/$role-task-arns.stdout" || die "Invalid running task ARN response for $role."
    task_arns="$(<"$evidence/$role-task-arns-parse.stdout")"
    mapfile -t row <<<"$task_arns"
    ((${#row[@]} > 0 && ${#row[@]} <= 100)) || die "Invalid bounded task inventory for $role."
    bounded_aws "$role-tasks" ecs describe-tasks --cluster "$cluster" --tasks "${row[@]}" --output json || die "DescribeTasks failed or exceeded the shared deadline for $role."
    bounded_aws "$role-task-definition" ecs describe-task-definition --task-definition "$taskdef" --output json || die "DescribeTaskDefinition failed or exceeded the shared deadline for $role."
    bounded_local "$role-verification" 10 python3 "$helper" verify-role --manifest "$manifest" --source-sha "$sha" --role "$role" --services "$evidence/$role-services.stdout" --tasks "$evidence/$role-tasks.stdout" --task-definition "$evidence/$role-task-definition.stdout" || die "Deployed revision/image verification failed for $role."
  done

  for path in /healthz /readyz; do
    label="${path#/}"
    for ((attempt=1; attempt<=attempts; attempt++)); do
      step HTTP "$label-attempt-$attempt"
      body="$evidence/$label-attempt-$attempt.body"
      if bounded_local "$label-attempt-$attempt-curl" "$timeout" curl --fail --silent --show-error \
        --connect-timeout 5 --max-time "$timeout" --max-filesize 1048576 --output "$body" \
        --write-out '%{http_code}' "$endpoint$path" && [[ "$(<"$evidence/$label-attempt-$attempt-curl.stdout")" == 200 ]] &&
        bounded_local "$label-attempt-$attempt-response-check" 5 python3 -c 'import json,sys; d=json.load(open(sys.argv[1],encoding="utf-8")); expected="alive" if sys.argv[2]=="/healthz" else "ready"; assert type(d) is dict and d.get("status")==expected and d.get("role")==sys.argv[3] and d.get("mode") not in ("local-fixture","unconfigured")' "$body" "$path" "$smoke_role"
      then break; fi
      (( attempt < attempts )) || die "Health/readiness probe failed or exceeded the shared deadline; bounded evidence retained at $evidence."
      bounded_local "$label-attempt-$attempt-retry-wait" 3 python3 -c 'import sys,time; remaining=float(sys.argv[1])-time.monotonic(); raise SystemExit(124) if remaining<=0 else time.sleep(min(2,remaining))' "$deadline" || die 'Shared smoke deadline expired during retry wait.'
    done
  done
  bounded_local final-deadline-check 5 python3 -c 'import sys,time; raise SystemExit(0 if time.monotonic()<float(sys.argv[1]) else 124)' "$deadline" || die 'Shared smoke deadline expired or could not be verified.'
  printf 'Deployed revision and unauthenticated health/readiness verified. This does not verify query generation quality; evidence: %s\n' "$evidence"
}

require_cloud_authorization
smoke_candidate
