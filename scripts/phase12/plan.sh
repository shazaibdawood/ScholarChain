#!/usr/bin/env bash
set -Eeuo pipefail
source "$(dirname -- "${BASH_SOURCE[0]}")/common.sh"
if safe_info "$@"; then exit 0; fi
[[ $# -eq 0 ]] || die 'Unexpected arguments.'
plan_candidate_windows() {
  local tfvars="${PHASE12_TFVARS_FILE:-}" backend="${PHASE12_BACKEND_RECEIPT:-}" out="${PHASE12_PLAN_FILE:-}"
  local receipt="${PHASE12_PLAN_RECEIPT:-}" approval="${PHASE12_PLAN_APPROVAL:-}"
  local approval_hash="${PHASE12_PLAN_APPROVAL_SHA256:-}" bounded="$ROOT/scripts/phase12/bounded-command.py"
  local controller="$ROOT/scripts/phase12/windows-plan.py" py deadline stdout stderr
  [[ -n "$tfvars" && -n "$backend" && -n "$out" && -n "$approval" ]] || die 'Explicit tfvars, existing-state backend receipt, plan path, and separate plan approval are required.'
  [[ "$approval_hash" =~ ^[0-9a-f]{64}$ ]] || die 'Exact independent plan-approval SHA-256 is required.'
  [[ -n ${AWS_PROFILE:-} && -n ${AWS_REGION:-} && -n ${PHASE12_TF_DATA_DIR:-} ]] || die 'Explicit profile, region, and preinitialized Terraform data directory are required.'
  safe_file "$bounded" bounded-command-runner; safe_file "$controller" native-Windows-plan-controller
  safe_file "$tfvars" tfvars; safe_file "$backend" backend-receipt; safe_file "$approval" plan-approval
  receipt="${receipt:-$out.receipt}"
  stdout="$out.windows-plan.stdout.log"; stderr="$out.windows-plan.stderr.log"
  for path in "$out" "$receipt" "$stdout" "$stderr" "$out.identity.json" "$out.identity.stderr" "$out.log" "$out.stderr" "$out.json" "$out.show.stderr"; do
    [[ ! -e "$path" && ! -L "$path" ]] || die "Refusing to overwrite plan or controller evidence: $path"
  done
  py="$(phase12_python)" || die 'Pinned native Windows Python 3.14 is unavailable.'
  deadline="$(python3 -c 'import time; print("%.9f" % (time.monotonic()+900))')" || die 'Could not establish fixed native plan deadline.'
  step PLAN bounded-native-known-state-controller
  python3 "$bounded" --timeout 900 --deadline "$deadline" --max-output-bytes 1048576 \
    --stdout "$stdout" --stderr "$stderr" -- env -i "PATH=$PATH" "HOME=$HOME" \
    "AWS_PROFILE=$AWS_PROFILE" "AWS_REGION=$AWS_REGION" "TF_DATA_DIR=$PHASE12_TF_DATA_DIR" \
    TF_WORKSPACE=default TF_IN_AUTOMATION=1 TF_CLI_CONFIG_FILE=/dev/null \
    "$py" "$controller" --source-root "$ROOT" --approval "$approval" --approval-sha256 "$approval_hash" \
    --profile "$AWS_PROFILE" --region "$AWS_REGION" --tf-data-dir "$PHASE12_TF_DATA_DIR" \
    --tfvars "$tfvars" --backend "$backend" --output "$out" --receipt "$receipt" \
    || die 'Bounded Windows plan controller failed or is uncertain; preserve evidence and do not retry automatically.'
  printf 'Native Windows plan controller evidence: %s %s\n' "$stdout" "$stderr"
}
if [[ ${OSTYPE:-} == cygwin* || ${OSTYPE:-} == msys* ]]; then
  plan_candidate_windows
  exit 0
fi
plan_candidate() {
  local tfvars="${PHASE12_TFVARS_FILE:-}" lock="$TF_ROOT/.terraform.lock.hcl" backend_receipt="${PHASE12_BACKEND_RECEIPT:-}" out="${PHASE12_PLAN_FILE:-}" receipt approval="${PHASE12_PLAN_APPROVAL:-}"
  local sha tree_sha state_path tfvars_hash lock_hash backend_hash rc plan_hash terraform_bin identity aws_bin timeout overall_deadline remaining plan_json="$out.json"
  sha="$(require_clean_source)"
  [[ -n "$tfvars" ]] || die 'Explicit reviewed nonsecret tfvars file required.'; safe_file "$tfvars" tfvars
  safe_file "$lock" provider-lock; [[ -n "$backend_receipt" ]] || die 'Approved initialized backend/state receipt required; initialization is never automatic.'; safe_file "$backend_receipt" backend-receipt
  [[ -n "$approval" ]] || die 'Separate exact PHASE12_PLAN_APPROVAL is required.'
  [[ -n ${AWS_PROFILE:-} && -n ${AWS_REGION:-} ]] || die 'Explicit AWS_PROFILE and AWS_REGION are required.'
  [[ -n "$out" && ! -e "$out" && ! -L "$out" ]] || die 'New explicit protected plan path required; refusing overwrite.'
  receipt="${PHASE12_PLAN_RECEIPT:-$out.receipt}"; [[ ! -e "$receipt" && ! -L "$receipt" ]] || die 'Refusing to overwrite plan receipt.'
  [[ ! -e "$out.log" && ! -L "$out.log" && ! -e "$out.stderr" && ! -L "$out.stderr" && ! -e "$out.identity.json" && ! -L "$out.identity.json" && ! -e "$out.identity.stderr" && ! -L "$out.identity.stderr" && ! -e "$plan_json" && ! -L "$plan_json" && ! -e "$out.show.stderr" && ! -L "$out.show.stderr" ]] || die 'Refusing to overwrite plan evidence.'
  tfvars_hash="$(hash_file "$tfvars")"; lock_hash="$(hash_file "$lock")"; backend_hash="$(hash_file "$backend_receipt")"
  terraform_bin="$(readlink -f -- "$(command -v terraform)")" || die 'terraform unavailable.'
  safe_file "$terraform_bin" terraform-binary
  tree_sha="$(git -C "$ROOT" rev-parse --verify 'HEAD^{tree}')"
  state_path="$(python3 -c 'import json,sys; print(json.load(open(sys.argv[1],encoding="utf-8"))["state_path"])' "$backend_receipt")"
  timeout="$(verify_live_approval preflight plan "$approval" "" "$sha" "$tree_sha" "$tfvars" "$backend_receipt" "$terraform_bin")"
  [[ "$timeout" =~ ^[1-9][0-9]{0,2}$ && "$timeout" -le 600 ]] || die 'Approval runtime bound is invalid.'
  (( timeout > 30 )) || die 'Approval runtime leaves no time for identity, planning, and saved-plan export.'
  overall_deadline="$(python3 -c 'import sys,time; print("%.9f" % (time.monotonic()+int(sys.argv[1])))' "$timeout")"
  aws_bin="$(require_live_identity "$out.identity.json" "$out.identity.stderr" "$overall_deadline")"
  verify_live_approval live plan "$approval" "$out.identity.json" "$sha" "$tree_sha" "$tfvars" "$backend_receipt" "$terraform_bin" >/dev/null
  remaining="$(python3 -c 'import sys,time; print(max(0,int(float(sys.argv[1])-time.monotonic())))' "$overall_deadline")"
  (( remaining > 10 )) || die 'Approved deadline leaves no time for Terraform plan.'
  step PLAN reviewed-account-plan
  set +e
  python3 "$ROOT/scripts/phase12/bounded-command.py" --timeout "$remaining" --deadline "$overall_deadline" --max-output-bytes 10000000 --stdout "$out.log" --stderr "$out.stderr" -- env -i "PATH=$PATH" "HOME=$HOME" "TF_DATA_DIR=$PHASE12_TF_DATA_DIR" TF_WORKSPACE=default "AWS_PROFILE=$AWS_PROFILE" "AWS_REGION=$AWS_REGION" "AWS_DEFAULT_REGION=$AWS_REGION" AWS_EC2_METADATA_DISABLED=true AWS_SDK_LOAD_CONFIG=1 AWS_MAX_ATTEMPTS=1 AWS_RETRY_MODE=standard AWS_PAGER= TF_IN_AUTOMATION=1 TF_CLI_CONFIG_FILE=/dev/null "$terraform_bin" -chdir="$TF_ROOT" plan -state="$state_path" -input=false -no-color -refresh=false -detailed-exitcode -lock=true -var-file="$tfvars" -out="$out"
  rc=$?; set -e
  [[ $rc -eq 0 || $rc -eq 2 ]] || die "Terraform plan failed with exit $rc; preserve plan output."
  remaining="$(python3 -c 'import sys,time; print(max(0,int(float(sys.argv[1])-time.monotonic())))' "$overall_deadline")"
  (( remaining > 0 )) || die 'Approved deadline expired before saved-plan JSON export.'
  python3 "$ROOT/scripts/phase12/bounded-command.py" --timeout "$remaining" --deadline "$overall_deadline" --max-output-bytes 50000000 --stdout "$plan_json" --stderr "$out.show.stderr" -- env -i "PATH=$PATH" "HOME=$HOME" "TF_DATA_DIR=$PHASE12_TF_DATA_DIR" TF_WORKSPACE=default TF_IN_AUTOMATION=1 TF_CLI_CONFIG_FILE=/dev/null "$terraform_bin" -chdir="$TF_ROOT" show -json "$out" || die 'Saved-plan JSON export failed or is uncertain.'
  [[ "$(stat -c %s -- "$out")" -le 50000000 ]] || die 'Saved plan exceeds the approved local artifact size bound.'
  plan_hash="$(hash_file "$out")"
  { printf 'source_sha=%s\nprovider_lock_sha256=%s\ntfvars_sha256=%s\nbackend_receipt_sha256=%s\nplan_sha256=%s\nterraform_detailed_exit=%s\n' "$sha" "$lock_hash" "$tfvars_hash" "$backend_hash" "$plan_hash" "$rc"; } >"$receipt"
  printf 'Plan review artifact: %s\nBinding receipt: %s\n' "$out" "$receipt"
}
plan_candidate_windows() {
  local tfvars="${PHASE12_TFVARS_FILE:-}" backend="${PHASE12_BACKEND_RECEIPT:-}" out="${PHASE12_PLAN_FILE:-}"
  local receipt="${PHASE12_PLAN_RECEIPT:-}" approval="${PHASE12_PLAN_APPROVAL:-}"
  local approval_hash="${PHASE12_PLAN_APPROVAL_SHA256:-}" bounded="$ROOT/scripts/phase12/bounded-command.py"
  local controller="$ROOT/scripts/phase12/windows-plan.py" py deadline stdout stderr path
  [[ -n "$tfvars" && -n "$backend" && -n "$out" && -n "$approval" ]] || die 'Explicit tfvars, existing-state backend receipt, plan path, and separate plan approval are required.'
  [[ "$approval_hash" =~ ^[0-9a-f]{64}$ ]] || die 'Exact independent plan-approval SHA-256 is required.'
  [[ -n ${AWS_PROFILE:-} && -n ${AWS_REGION:-} && -n ${PHASE12_TF_DATA_DIR:-} ]] || die 'Explicit profile, region, and preinitialized Terraform data directory are required.'
  safe_file "$bounded" bounded-command-runner; safe_file "$controller" native-Windows-plan-controller
  safe_file "$tfvars" tfvars; safe_file "$backend" backend-receipt; safe_file "$approval" plan-approval
  receipt="${receipt:-$out.receipt}"
  stdout="$out.windows-plan.stdout.log"; stderr="$out.windows-plan.stderr.log"
  for path in "$out" "$receipt" "$stdout" "$stderr" "$out.identity.json" "$out.identity.stderr" "$out.log" "$out.stderr" "$out.json" "$out.show.stderr"; do
    [[ ! -e "$path" && ! -L "$path" ]] || die "Refusing to overwrite plan or controller evidence: $path"
  done
  py="$(phase12_python)" || die 'Pinned native Windows Python 3.14 is unavailable.'
  deadline="$(python3 -c 'import time; print("%.9f" % (time.monotonic()+900))')" || die 'Could not establish fixed native plan deadline.'
  step PLAN bounded-native-known-state-controller
  python3 "$bounded" --timeout 900 --deadline "$deadline" --max-output-bytes 1048576 \
    --stdout "$stdout" --stderr "$stderr" -- env -i "PATH=$PATH" "HOME=$HOME" \
    "AWS_PROFILE=$AWS_PROFILE" "AWS_REGION=$AWS_REGION" "TF_DATA_DIR=$PHASE12_TF_DATA_DIR" \
    TF_WORKSPACE=default TF_IN_AUTOMATION=1 TF_CLI_CONFIG_FILE=/dev/null \
    "$py" "$controller" --source-root "$ROOT" --approval "$approval" --approval-sha256 "$approval_hash" \
    --profile "$AWS_PROFILE" --region "$AWS_REGION" --tf-data-dir "$PHASE12_TF_DATA_DIR" \
    --tfvars "$tfvars" --backend "$backend" --output "$out" --receipt "$receipt" \
    || die 'Bounded Windows plan controller failed or is uncertain; preserve evidence and do not retry automatically.'
  printf 'Native Windows plan controller evidence: %s %s\n' "$stdout" "$stderr"
}
if [[ ${OSTYPE:-} == cygwin* || ${OSTYPE:-} == msys* ]]; then
  plan_candidate_windows
  exit 0
fi
plan_candidate
