#!/usr/bin/env bash
set -Eeuo pipefail
source "$(dirname -- "${BASH_SOURCE[0]}")/common.sh"
if safe_info "$@"; then exit 0; fi
[[ $# -eq 0 ]] || die 'Usage: rollback.sh [--help|--offline-check]'

rollback_candidate() {
  local current_manifest="${PHASE12_CURRENT_DEPLOYMENT_MANIFEST:-}" previous_manifest="${PHASE12_PREVIOUS_DEPLOYMENT_MANIFEST:-}"
  local drain_set="${PHASE12_ROLLBACK_DRAIN_SET:-}" compatibility="${PHASE12_STATE_COMPATIBILITY_RECEIPT:-}"
  local signoff="${PHASE12_ROLLBACK_SIGNOFF:-}" current="${PHASE12_CURRENT_GIT_SHA:-}" previous="${PHASE12_PREVIOUS_GIT_SHA:-}"
  local evidence="${PHASE12_ROLLBACK_EVIDENCE_DIR:-}" gate="$ROOT/scripts/phase12/rollback-gate.py"
  local bounded="$ROOT/scripts/phase12/bounded-command.py" helper="$ROOT/scripts/phase12/receipts.py" deadline role fields cluster service taskdef repository digest expected attempt remaining rc arnfile tasksfile definitionfile
  local -a roles=(query graph vector ranking synthesis verification worker) row
  [[ -n "$current_manifest" && -n "$previous_manifest" && -n "$drain_set" && -n "$compatibility" && -n "$signoff" && -n "$evidence" ]] || die 'Current/previous manifests, drain observations, compatibility receipt, signoff, and new evidence directory are required.'
  full_sha "$current"; full_sha "$previous"; [[ "$previous" != "$current" ]] || die 'Current and previous revisions must differ.'
  for role in "$current_manifest" "$previous_manifest" "$drain_set" "$compatibility" "$signoff"; do safe_file "$role" rollback-input; done
  [[ ! -e "$evidence" && ! -L "$evidence" ]] || die 'Evidence directory must be new.'
  python3 "$gate" validate --current-manifest "$current_manifest" --previous-manifest "$previous_manifest" --drain-set "$drain_set" --compatibility "$compatibility" --signoff "$signoff" --current-sha "$current" --previous-sha "$previous" --evidence "$evidence" || die 'Rollback prerequisites did not pass the local gate.'
  mkdir -m 700 -- "$evidence"
  deadline="$(python3 -c 'import time; print("%.9f" % (time.monotonic()+600))')"
  bounded_aws() {
    local timeout="$1" stdout="$2" stderr="$3"; shift 3
    AWS_MAX_ATTEMPTS=1 AWS_RETRY_MODE=standard AWS_PAGER= \
      python3 "$bounded" --timeout "$timeout" --deadline "$deadline" --stdout "$stdout" --stderr "$stderr" -- \
      aws --cli-connect-timeout 5 --cli-read-timeout 20 "$@"
  }
  bounded_local() {
    local label="$1" stdout="$2" stderr="$3"; shift 3
    python3 "$bounded" --timeout 15 --deadline "$deadline" --stdout "$stdout" --stderr "$stderr" -- "$@"
  }
  for role in "${roles[@]}"; do
    fields="$(python3 "$ROOT/scripts/phase12/receipts.py" role-fields --manifest "$previous_manifest" --source-sha "$previous" --role "$role")" || die "Invalid previous role: $role"
    IFS=$'\t' read -r cluster service taskdef repository digest expected <<<"$fields"
    printf '%s\n' 'DISPATCH_PENDING' >"$evidence/$role-attempt-001.pending"
    step ROLLBACK "$role-exact-task-definition"
    if ! bounded_aws 30 "$evidence/$role-attempt-001-update.stdout" "$evidence/$role-attempt-001-update.stderr" ecs update-service --cluster "$cluster" --service "$service" --task-definition "$taskdef" --output json; then
      printf '%s\n' 'OUTCOME_UNCERTAIN_STOP' >"$evidence/$role-attempt-001-update.result"
      die "Update outcome for $role is failed or uncertain; stopping without retry or reversal."
    fi
    printf '%s\n' 'UPDATE_RETURNED_SUCCESS' >"$evidence/$role-attempt-001-update.result"
    for ((attempt=1; attempt<=20; attempt++)); do
      remaining="$(python3 -c 'import sys,time; print(max(0,int(float(sys.argv[1])-time.monotonic())))' "$deadline")"
      (( remaining > 0 )) || die 'Shared rollback deadline exceeded.'
      printf -v fields '%s/attempt-%03d' "$evidence/$role" "$attempt"
      mkdir -m 700 -- "$fields"
      printf '%s\n' 'OBSERVATION_PENDING' >"$fields/pending"
      bounded_aws 20 "$fields/services.json" "$fields/services.stderr" ecs describe-services --cluster "$cluster" --services "$service" --output json || die "Describe services failed or is uncertain for $role attempt $attempt."
      bounded_aws 20 "$fields/task-arns.json" "$fields/list-tasks.stderr" ecs list-tasks --cluster "$cluster" --service-name "$service" --desired-status RUNNING --output json || die "List tasks failed or is uncertain for $role attempt $attempt."
      arnfile="$fields/task-arns.txt"
      bounded_local "${role}-${attempt}-task-arns" "$arnfile" "$fields/task-arns-parse.stderr" python3 -c 'import json,sys; d=json.load(open(sys.argv[1],encoding="utf-8")); a=d.get("taskArns") if isinstance(d,dict) else None; assert d.get("failures") in (None,[]) and isinstance(a,list) and len(a)<=100 and all(isinstance(x,str) and x.startswith("arn:aws:ecs:") for x in a); print("\n".join(a))' "$fields/task-arns.json" || die "Invalid ListTasks response for $role attempt $attempt."
      row=(); while IFS= read -r line; do [[ -n "$line" ]] && row+=("$line"); done <"$arnfile"
      tasksfile="$fields/tasks.json"
      if ((${#row[@]})); then
        bounded_aws 20 "$tasksfile" "$fields/describe-tasks.stderr" ecs describe-tasks --cluster "$cluster" --tasks "${row[@]}" --output json || die "DescribeTasks failed or is uncertain for $role attempt $attempt."
      else
        printf '{"evidence_kind":"derived_empty_inventory","source":"task-arns.json","source_sha256":"%s","api_called":false,"tasks":[],"failures":[]}' "$(hash_file "$fields/task-arns.json")" >"$fields/derived-empty-tasks.json"
        tasksfile="$fields/derived-empty-tasks.json"
      fi
      definitionfile="$fields/task-definition.json"
      bounded_aws 20 "$definitionfile" "$fields/task-definition.stderr" ecs describe-task-definition --task-definition "$taskdef" --output json || die "DescribeTaskDefinition failed or is uncertain for $role attempt $attempt."
      rc=0
      bounded_local "${role}-${attempt}-verification" "$fields/verification.json" "$fields/verification.stderr" python3 "$helper" verify-role --manifest "$previous_manifest" --source-sha "$previous" --role "$role" --services "$fields/services.json" --tasks "$tasksfile" --task-definition "$definitionfile" || rc=$?
      (( rc == 0 )) && { printf '%s\n' 'VERIFIED' >"$fields/result"; break; }
      (( rc == 3 )) || die "Previous role identity/image verification failed or was uncertain for $role (exit $rc)."
      printf '%s\n' 'VERIFICATION_PENDING' >"$fields/pending"
      (( attempt < 20 )) || die "Previous role did not stabilize within 20 attempts: $role."
      bounded_local "${role}-${attempt}-wait" "$fields/wait.stdout" "$fields/wait.stderr" python3 -c 'import sys,time; left=float(sys.argv[1])-time.monotonic(); sys.exit(124) if left<=0 else time.sleep(min(14,left))' "$deadline" || die 'Shared rollback deadline expired during polling wait.'
    done
    [[ -f "$evidence/$role/attempt-$(printf '%03d' "$attempt")/result" ]] || die "Role verification did not complete: $role."
  done
  bounded_local final-deadline "$evidence/final-deadline.stdout" "$evidence/final-deadline.stderr" python3 -c 'import sys,time; raise SystemExit(0 if time.monotonic()<float(sys.argv[1]) else 124)' "$deadline" || die 'Shared rollback deadline expired.'
  printf '%s\n' 'PREVIOUS_REVISIONS_VERIFIED_APPLICATION_SMOKE_PENDING' >"$evidence/status"
}

# This refusal is unconditional and precedes every operational effect.
require_cloud_authorization
rollback_candidate
