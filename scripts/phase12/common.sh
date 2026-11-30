#!/usr/bin/env bash
set -Eeuo pipefail
umask 077
IFS=$'\n\t'
ROOT="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/../.." && pwd -P)"
TF_ROOT="$ROOT/infra/terraform/phase12-local-20261118"
step() { printf 'STEP %s %s\n' "$1" "$2" >&2; }
die() { printf 'ERROR: %s\n' "$*" >&2; exit 2; }
phase12_python() {
  if [[ ${OSTYPE:-} == cygwin* || ${OSTYPE:-} == msys* ]]; then
    local pinned='/c/Program Files/Python314/python.exe' expected='03168c01b7b7491423350e82c26fee71f35b43694d1319d3c668bda6903a0c38' observed
    [[ -f "$pinned" ]] || die 'Pinned native Windows Python 3.14 is unavailable.'
    observed="$(sha256sum -- "$pinned" | cut -d' ' -f1)" || die 'Pinned Python hash could not be checked.'
    [[ "$observed" == "$expected" ]] || die 'Pinned native Windows Python identity mismatch.'
    printf '%s\n' "$pinned"
  else
    command -v python3 || return 1
  fi
}
python3() {
  if [[ ${OSTYPE:-} == cygwin* || ${OSTYPE:-} == msys* ]]; then
    local pinned
    pinned="$(phase12_python)" || return
    "$pinned" "$@"
  else
    command python3 "$@"
  fi
}
resolve_phase12_executable() {
  local result
  result="$(readlink -f -- "$1")" || return 1
  if [[ ${OSTYPE:-} == cygwin* || ${OSTYPE:-} == msys* ]]; then
    if [[ "$result" != *.exe && -f "$result.exe" ]]; then result="$result.exe"; fi
  fi
  [[ -f "$result" ]] || return 1
  printf '%s\n' "$result"
}
safe_info() {
  [[ $# -eq 1 ]] || return 1
  case "$1" in
    --help|-h) printf '%s\n' 'Phase 12 plan/deploy require separate exact human approvals and bound AWS identity; other operational commands remain disabled.'; return 0 ;;
    --offline-check) printf '%s\n' 'Static mode only: no Git, Terraform, credentials, network, or cloud commands.'; return 0 ;;
    --list) printf '%s\n' 'Ephemeral intended addresses: aws_ecs_service.service["query"], ["graph"], ["vector"], ["ranking"], ["synthesis"], ["verification"], ["worker"]; aws_sqs_queue.jobs and aws_sqs_queue.dlq. EMR aws_emr_cluster.main[0] is excluded from executable cleanup because prevent_destroy requires a separately reviewed human exception. Retained exclusions: all S3 buckets/objects/versions, DynamoDB, Neptune, KMS, S3 Vectors, ECR, Terraform state, logs, artifacts and evidence.'; return 0 ;;
  esac
  return 1
}
require_cloud_authorization() {
  step REFUSE LOCAL_ONLY
  die 'LOCAL_ONLY hard guard: cloud execution is unavailable regardless of environment variables or gate files. Production interfaces, readiness, review, plan signoff and separate authorization remain unresolved. No cloud command was invoked.'
}
require_live_identity() {
  local outfile="$1" errfile="$2" deadline="${3:-}" bounded="$ROOT/scripts/phase12/bounded-command.py" aws_bin
  [[ -n ${AWS_PROFILE:-} && -n ${AWS_REGION:-} ]] || die 'Explicit AWS_PROFILE and AWS_REGION are required.'
  aws_bin="$(resolve_phase12_executable "$(command -v aws)")" || die 'aws CLI unavailable.'
  command -v python3 >/dev/null 2>&1 || die 'python3 unavailable.'
  safe_file "$bounded" bounded-command-runner
  local -a bounds=(--timeout 20 --max-output-bytes 65536)
  [[ -z "$deadline" ]] || bounds+=(--deadline "$deadline")
  python3 "$bounded" "${bounds[@]}" --stdout "$outfile" --stderr "$errfile" -- env -i "PATH=$PATH" "HOME=$HOME" "AWS_PROFILE=$AWS_PROFILE" "AWS_REGION=$AWS_REGION" "AWS_DEFAULT_REGION=$AWS_REGION" AWS_EC2_METADATA_DISABLED=true AWS_SDK_LOAD_CONFIG=1 AWS_MAX_ATTEMPTS=1 AWS_RETRY_MODE=standard AWS_PAGER= "${aws_bin}" sts get-caller-identity --query '{Account:Account,Arn:Arn}' --output json --no-cli-pager --no-cli-auto-prompt --no-paginate || die 'AWS identity check failed or is uncertain; no operation was started.'
  printf '%s\n' "$aws_bin"
}
verify_live_approval() {
  local stage="$1" mode="$2" approval="$3" identity="${4:-}" source_sha="$5" tree_sha="$6" tfvars="$7" backend="$8" terraform_bin="$9" plan="${10:-}" receipt="${11:-}" plan_json="${12:-}" plan_review="${13:-}" manifest="${14:-}" helper="$ROOT/scripts/phase12/approval.py"
  safe_file "$approval" "$mode-approval"; safe_file "$tfvars" tfvars; safe_file "$backend" backend-receipt
  if [[ "$stage" == live ]]; then safe_file "$identity" aws-identity-evidence; fi
  safe_file "$TF_ROOT/.terraform.lock.hcl" provider-lock; safe_file "$helper" approval-validator; safe_file "$terraform_bin" terraform-binary
  local aws_bin; aws_bin="$(resolve_phase12_executable "$(command -v aws)")" || die 'aws CLI unavailable.'; safe_file "$aws_bin" aws-cli-binary
  local approval_hash="${PHASE12_PLAN_APPROVAL_SHA256:-}"
  [[ "$mode" == apply ]] && approval_hash="${PHASE12_APPLY_APPROVAL_SHA256:-}"
  [[ "$approval_hash" =~ ^[0-9a-f]{64}$ ]] || die "Independent SHA-256 confirmation for $mode approval is required."
  [[ -n ${PHASE12_TF_DATA_DIR:-} ]] || die 'Explicit preinitialized PHASE12_TF_DATA_DIR is required; init is never automatic.'
  local args=(--mode "$mode" --approval "$approval" --approval-sha256 "$approval_hash" --source-sha "$source_sha" --source-tree-sha "$tree_sha" --region "$AWS_REGION" --profile "$AWS_PROFILE" --tf-data-dir "$PHASE12_TF_DATA_DIR" --tf-root "$TF_ROOT" --lock "$TF_ROOT/.terraform.lock.hcl" --tfvars "$tfvars" --backend "$backend" --terraform "$terraform_bin" --aws-cli "$aws_bin")
  if [[ "$mode" == plan ]]; then args+=(--output-path "${PHASE12_PLAN_FILE:-}"); else args+=(--evidence-path "${PHASE12_DEPLOY_EVIDENCE_DIR:-}"); fi
  if [[ "$stage" == live ]]; then args+=(--identity "$identity"); else args+=(--preflight); fi
  if [[ "$mode" == apply ]]; then safe_file "$plan_json" plan-json; safe_file "$plan_review" plan-action-review; safe_file "$manifest" deployment-manifest; args+=(--plan "$plan" --plan-receipt "$receipt" --plan-json "$plan_json" --plan-review "$plan_review" --manifest "$manifest"); fi
  python3 "$helper" "${args[@]}" || die "$mode approval binding validation failed."
}
trap 'rc=$?; printf "ERROR: phase12 operation failed (exit %s); preserve stdout, stderr, and evidence\n" "$rc" >&2' ERR
full_sha() { [[ ${1:-} =~ ^[0-9a-f]{40}$ ]] || die 'Expected a full lowercase 40-character Git SHA.'; }
hex64() { [[ ${1:-} =~ ^[0-9a-f]{64}$ ]] || die "Malformed SHA-256 binding: $2"; }
safe_file() { [[ -f "$1" && ! -L "$1" ]] || die "Required regular file missing or symlinked: $2"; }
hash_file() { sha256sum -- "$1" | cut -d' ' -f1; }
require_clean_source() {
  step CHECK source-cleanliness
  command -v git >/dev/null 2>&1 || die 'git unavailable.'
  local status
  status="$(git -C "$ROOT" status --porcelain --untracked-files=normal)" || die 'git status failed; refusing operation.'
  [[ -z "$status" ]] || die 'Refusing operation from a dirty source tree.'
  local sha; sha="$(git -C "$ROOT" rev-parse --verify HEAD)"; full_sha "$sha"; printf '%s\n' "$sha"
}
