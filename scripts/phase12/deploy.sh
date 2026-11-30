#!/usr/bin/env bash
set -Eeuo pipefail
source "$(dirname -- "${BASH_SOURCE[0]}")/common.sh"
if safe_info "$@"; then exit 0; fi
[[ $# -eq 0 || $# -eq 1 && "$1" == --check-source ]] || die 'Usage: deploy.sh [--check-source]'
step CHECK deadline-limits
step CHECK source-revision
sha="$(require_clean_source)"
if [[ ${1:-} == --check-source ]]; then printf '%s\n' "$sha"; exit 0; fi

deploy_candidate() {
  local plan="${PHASE12_PLAN_FILE:-}" receipt="${PHASE12_PLAN_RECEIPT:-}" signoff="${PHASE12_DEPLOY_SIGNOFF:-}"
  local tfvars="${PHASE12_TFVARS_FILE:-}" backend="${PHASE12_BACKEND_RECEIPT:-}" manifest="${PHASE12_DEPLOYMENT_MANIFEST:-}"
  local approval="${PHASE12_APPLY_APPROVAL:-}" identity aws_bin terraform_bin tree_sha
  local plan_json="${PHASE12_PLAN_JSON:-}" plan_review="${PHASE12_PLAN_REVIEW:-}" state_path
  local out="${PHASE12_DEPLOY_EVIDENCE_DIR:-}" helper="$ROOT/scripts/phase12/receipts.py" bounded="$ROOT/scripts/phase12/bounded-command.py"
  local runtime_poststate="$ROOT/scripts/phase12/runtime_poststate.py" state_projector="$ROOT/scripts/phase12/state-metadata.py"
  local fields role cluster service taskdef repository image_digest expected attempt observation services_file tasks_file definition_file read_limit rc deadline rolefile arnfile
  local apply_limit stabilization_limit apply_rc remaining runner_limit emr_id emr_state
  local -a roles=(query graph vector ranking synthesis verification worker) row
  [[ -n "$plan" && -n "$receipt" && -n "$signoff" && -n "$tfvars" && -n "$backend" && -n "$manifest" && -n "$out" && -n "$approval" && -n "$plan_json" && -n "$plan_review" ]] || die 'Explicit plan, receipt, plan JSON, action review, signoff, separate apply approval, tfvars, backend receipt, deployment manifest, and new evidence directory are required.'
  [[ -n ${AWS_PROFILE:-} && -n ${AWS_REGION:-} ]] || die 'Explicit AWS_PROFILE and AWS_REGION are required.'
  safe_file "$plan" plan; safe_file "$receipt" plan-receipt; safe_file "$signoff" signoff-record
  safe_file "$tfvars" tfvars; safe_file "$backend" backend-receipt; safe_file "$TF_ROOT/.terraform.lock.hcl" provider-lock; safe_file "$helper" local-receipt-validator; safe_file "$bounded" bounded-command-runner
  [[ ! -e "$out" && ! -L "$out" ]] || die 'Evidence directory must be new.'
  command -v python3 >/dev/null || die 'python3 unavailable.'
  terraform_bin="$(resolve_phase12_executable "$(command -v terraform)")" || die 'terraform unavailable.'; safe_file "$terraform_bin" terraform-binary
  aws_bin="$(resolve_phase12_executable "$(command -v aws)")" || die 'aws CLI unavailable.'; safe_file "$aws_bin" aws-cli-binary
  fields="$(python3 "$helper" verify-plan --receipt "$receipt" --plan "$plan" --lock "$TF_ROOT/.terraform.lock.hcl" --tfvars "$tfvars" --backend-receipt "$backend" --signoff "$signoff" --source-sha "$sha")" || die 'Plan/signoff digest validation failed.'
  tree_sha="$(git -C "$ROOT" rev-parse --verify 'HEAD^{tree}')"
  local bounds
  bounds="$(verify_live_approval preflight apply "$approval" "" "$sha" "$tree_sha" "$tfvars" "$backend" "$terraform_bin" "$plan" "$receipt" "$plan_json" "$plan_review" "$manifest")"
  IFS=$'\t' read -r apply_limit stabilization_limit <<<"$bounds"
  [[ "$apply_limit" =~ ^[1-9][0-9]{0,3}$ && "$apply_limit" -le 1800 && "$stabilization_limit" =~ ^[1-9][0-9]{0,2}$ && "$stabilization_limit" -le 600 ]] || die 'Approval runtime/stabilization bounds are invalid.'
  runner_limit=900
  if (( apply_limit > 900 )); then runner_limit=1800; fi
  deadline="$(python3 -c 'import sys,time; print("%.9f" % (time.monotonic()+int(sys.argv[1])))' "$apply_limit")"
  state_path="$(python3 -c 'import json,sys; print(json.load(open(sys.argv[1],encoding="utf-8"))["state_path"])' "$backend")"
  mkdir -m 700 -- "$out"
  python3 "$bounded" --timeout 20 --deadline "$deadline" --max-output-bytes 50000000 --stdout "$out/fresh-plan.json" --stderr "$out/terraform-show.stderr" -- env -i "PATH=$PATH" "HOME=$HOME" "TF_DATA_DIR=$PHASE12_TF_DATA_DIR" TF_WORKSPACE=default TF_IN_AUTOMATION=1 TF_CLI_CONFIG_FILE=/dev/null "$terraform_bin" -chdir="$TF_ROOT" show -json "$plan" || die 'Could not regenerate plan JSON from the saved plan; no AWS call or apply attempted.'
  [[ "$(hash_file "$out/fresh-plan.json")" == "$(hash_file "$plan_json")" ]] || die 'Reviewed plan JSON does not originate from the saved plan; no AWS call or apply attempted.'
  runtime_gate_status="$(python3 "$ROOT/scripts/phase12/runtime_activation_gate.py" --mode detect --plan-json "$out/fresh-plan.json" --stage-descriptor "$manifest")" || die 'Saved-plan runtime activation detection failed.'
  case "$runtime_gate_status" in
    '{"status":"NO_TASK_ACTIVATION"}') printf '%s\n' NO_TASK_ACTIVATION >"$out/runtime-activation-preflight-status.txt" ;;
    '{"status":"METADATA_CREATE_ZERO_TASKS"}') printf '%s\n' METADATA_CREATE_ZERO_TASKS >"$out/runtime-activation-preflight-status.txt" ;;
    '{"status":"EMR_ONLY_PREREQUISITE"}') printf '%s\n' EMR_ONLY_PREREQUISITE >"$out/runtime-activation-preflight-status.txt" ;;
    '{"status":"BUDGET_MONITOR_ONLY"}') printf '%s\n' BUDGET_MONITOR_ONLY >"$out/runtime-activation-preflight-status.txt" ;;
    '{"status":"GRAPH_SOURCE_POLICY_SEAL"}') printf '%s\n' GRAPH_SOURCE_POLICY_SEAL >"$out/runtime-activation-preflight-status.txt" ;;
    '{"status":"ONEOFF_VERIFICATION_PREREQUISITE_ZERO_TASKS"}') printf '%s\n' ONEOFF_VERIFICATION_PREREQUISITE_ZERO_TASKS >"$out/runtime-activation-preflight-status.txt" ;;
    '{"status":"ACTIVATION_REQUIRED"}')
      safe_file "$PHASE12_RUNTIME_SECRET_SCOPE" runtime-secret-scope
      safe_file "$PHASE12_RUNTIME_SECRET_RECEIPT" runtime-secret-readback-receipt
      safe_file "$PHASE12_PRIVATE_OPERATOR_REQUEST" private-operator-request
      safe_file "$PHASE12_RUNTIME_ACTIVATION_APPROVAL" runtime-activation-human-approval
      safe_file "$ROOT/scripts/phase12/runtime_activation_gate.py" runtime-activation-gate
      safe_file "$ROOT/scripts/phase12/runtime_secret_preflight.py" runtime-secret-preflight
      safe_file "$ROOT/scripts/phase12/validate_secret_readiness.py" runtime-readiness-validator
      safe_file "$ROOT/scripts/phase12/secret_bootstrap.py" runtime-secret-scope-contract
      python3 "$ROOT/scripts/phase12/runtime_activation_gate.py" --mode activate --plan-bin "$plan" --plan-json "$out/fresh-plan.json" \
        --scope "${PHASE12_RUNTIME_SECRET_SCOPE:?required for activation}" --receipt "${PHASE12_RUNTIME_SECRET_RECEIPT:?required for activation}" \
        --request "${PHASE12_PRIVATE_OPERATOR_REQUEST:?required for activation}" --approval "${PHASE12_RUNTIME_ACTIVATION_APPROVAL:?required for activation}" \
        --approval-sha256 "${PHASE12_RUNTIME_ACTIVATION_APPROVAL_SHA256:?independent human hash required}" --source-commit "$sha" --source-tree "$tree_sha" \
        --account-id "${PHASE12_RUNTIME_ACCOUNT_ID:?explicit account id required}" --region "$AWS_REGION" \
        --validator "$ROOT/scripts/phase12/runtime_secret_preflight.py" >"$out/runtime-activation-preflight.json" 2>"$out/runtime-activation-preflight.stderr" || die 'Runtime secret/readiness preflight failed before STS and apply.'
      printf '%s\n' ACTIVATION_PREFLIGHT_PASSED >"$out/runtime-activation-preflight-status.txt" ;;
    *) die 'Runtime activation detector returned an unexpected status.' ;;
  esac
  if [[ "$runtime_gate_status" != '{"status":"METADATA_CREATE_ZERO_TASKS"}' && "$runtime_gate_status" != '{"status":"EMR_ONLY_PREREQUISITE"}' && "$runtime_gate_status" != '{"status":"BUDGET_MONITOR_ONLY"}' && "$runtime_gate_status" != '{"status":"GRAPH_SOURCE_POLICY_SEAL"}' && "$runtime_gate_status" != '{"status":"ONEOFF_VERIFICATION_PREREQUISITE_ZERO_TASKS"}' ]]; then
    python3 "$helper" verify-manifest --manifest "$manifest" --source-sha "$sha" >/dev/null || die 'Deployment image manifest validation failed.'
  fi
  safe_file "$runtime_poststate" runtime-poststate-inventory-check
  safe_file "$state_projector" state-metadata-projector
  python3 "$runtime_poststate" --mode preflight --plan-json "$out/fresh-plan.json" --terraform-root "$TF_ROOT" --max-rows 512 >"$out/poststate-capacity-preflight.json" 2>"$out/poststate-capacity-preflight.stderr" || die 'Saved-plan resource inventory exceeds the bounded post-state projection contract; no STS or apply attempted.'
  aws_bin="$(require_live_identity "$out/aws-identity.json" "$out/aws-identity.stderr" "$deadline")"
  verify_live_approval live apply "$approval" "$out/aws-identity.json" "$sha" "$tree_sha" "$tfvars" "$backend" "$terraform_bin" "$plan" "$receipt" "$plan_json" "$plan_review" "$manifest" >/dev/null
  if [[ "$runtime_gate_status" == '{"status":"ACTIVATION_REQUIRED"}' ]]; then
    python3 "$ROOT/scripts/phase12/runtime_activation_gate.py" --mode activate --plan-bin "$plan" --plan-json "$out/fresh-plan.json" \
      --scope "$PHASE12_RUNTIME_SECRET_SCOPE" --receipt "$PHASE12_RUNTIME_SECRET_RECEIPT" \
      --request "$PHASE12_PRIVATE_OPERATOR_REQUEST" --approval "$PHASE12_RUNTIME_ACTIVATION_APPROVAL" \
      --approval-sha256 "$PHASE12_RUNTIME_ACTIVATION_APPROVAL_SHA256" --source-commit "$sha" --source-tree "$tree_sha" \
      --account-id "$PHASE12_RUNTIME_ACCOUNT_ID" --region "$AWS_REGION" \
      --validator "$ROOT/scripts/phase12/runtime_secret_preflight.py" \
      >"$out/runtime-activation-preflight-final.json" 2>"$out/runtime-activation-preflight-final.stderr" || die 'Final runtime activation revalidation failed; apply not started.'
  fi
  printf 'PENDING_OR_UNCERTAIN\n' >"$out/apply-status-00-pending.txt"
  step APPLY approved-saved-plan-only
  remaining="$(python3 -c 'import sys,time; print(max(0,int(float(sys.argv[1])-time.monotonic()-int(sys.argv[2]))))' "$deadline" "$stabilization_limit")"
  (( remaining > 0 )) || die 'No approved time remains for apply plus stabilization.'
  if python3 "$bounded" --timeout "$remaining" --max-timeout "$runner_limit" --deadline "$deadline" --max-output-bytes 10000000 --stdout "$out/terraform-apply.stdout.log" --stderr "$out/terraform-apply.stderr.log" -- env -i "PATH=$PATH" "HOME=$HOME" "TF_DATA_DIR=$PHASE12_TF_DATA_DIR" TF_WORKSPACE=default "AWS_PROFILE=$AWS_PROFILE" "AWS_REGION=$AWS_REGION" "AWS_DEFAULT_REGION=$AWS_REGION" AWS_EC2_METADATA_DISABLED=true AWS_SDK_LOAD_CONFIG=1 AWS_MAX_ATTEMPTS=1 AWS_RETRY_MODE=standard AWS_PAGER= TF_IN_AUTOMATION=1 TF_CLI_CONFIG_FILE=/dev/null "$terraform_bin" -chdir="$TF_ROOT" apply -state="$state_path" -input=false -no-color "$plan"; then
    printf 'SUCCEEDED\n' >"$out/apply-status-01-result.txt"
  else
    apply_rc=$?; printf 'FAILED_OR_UNCERTAIN exit=%s\n' "$apply_rc" >"$out/apply-status-01-result.txt"
    die "Terraform apply failed or timed out (exit $apply_rc); outcome may be uncertain. Preserve evidence; do not retry mutation."
  fi
  python3 "$runtime_poststate" --mode verify --plan-json "$out/fresh-plan.json" --backend "$backend" --state "$state_path" --output "$out/post-state-metadata.json" --projector "$state_projector" --terraform-root "$TF_ROOT" --max-rows 512 >"$out/post-state-inventory-verification.json" 2>"$out/post-state-inventory-verification.stderr" || die 'Post-apply state lineage, serial, or managed-resource inventory did not match the exact reviewed plan; preserve evidence and do not retry.'
  if [[ "$runtime_gate_status" == '{"status":"ONEOFF_VERIFICATION_PREREQUISITE_ZERO_TASKS"}' ]]; then
    printf 'ONEOFF_VERIFICATION_PREREQUISITE_APPLIED_ZERO_TASKS_RUN_TASK_NOT_SUBMITTED\n' >"$out/runtime-stage-result.txt"
    printf 'One-off verification prerequisite resources verified; no task was submitted or runtime service rolled out. Evidence preserved at %s\n' "$out"
    return 0
  fi
  if [[ "$runtime_gate_status" == '{"status":"METADATA_CREATE_ZERO_TASKS"}' ]]; then
    printf 'METADATA_STAGE_COMPLETE_ZERO_TASKS\n' >"$out/runtime-stage-result.txt"
    printf 'Zero-task prerequisite stage verified; exact public outputs remain bound to Terraform state and no runtime task rollout was attempted. Evidence preserved at %s\n' "$out"
    return 0
  fi
  if [[ "$runtime_gate_status" == '{"status":"BUDGET_MONITOR_ONLY"}' ]]; then
    printf 'BUDGET_MONITOR_CREATED_NO_RUNTIME_ROLLOUT\n' >"$out/runtime-stage-result.txt"
    printf 'Monthly cost-monitor stage verified; no runtime task rollout was attempted. Evidence preserved at %s\n' "$out"
    return 0
  fi
  if [[ "$runtime_gate_status" == '{"status":"GRAPH_SOURCE_POLICY_SEAL"}' ]]; then
    printf 'GRAPH_SOURCE_POLICY_SEAL_COMPLETE_NO_RUNTIME_ROLLOUT\n' >"$out/runtime-stage-result.txt"
    printf 'Graph-source policy seal stage verified; no loader or runtime task was executed. Evidence preserved at %s\n' "$out"
    return 0
  fi
  if [[ "$runtime_gate_status" == '{"status":"EMR_ONLY_PREREQUISITE"}' ]]; then
    emr_id="$(python3 -c 'import json,sys; d=json.load(open(sys.argv[1],encoding="utf-8")); rows=d.get("resource_rows",[]); r=[x for x in rows if x.get("address")=="aws_emr_cluster.main[0]"]; assert len(r)==1 and r[0].get("id_status")=="included" and isinstance(r[0].get("id"),str); print(r[0]["id"])' "$out/post-state-metadata.json")" || die 'Verified state projection did not expose the exact EMR cluster ID.'
    for ((attempt=1; attempt<=20; attempt++)); do
      observation="$out/emr-readiness-attempt-$attempt"; mkdir -m 700 -- "$observation"
      python3 "$bounded" --timeout 20 --deadline "$deadline" --max-output-bytes 1000000 --stdout "$observation/describe-cluster.json" --stderr "$observation/describe-cluster.stderr" -- env -i "PATH=$PATH" "HOME=$HOME" "AWS_PROFILE=$AWS_PROFILE" "AWS_REGION=$AWS_REGION" "AWS_DEFAULT_REGION=$AWS_REGION" AWS_EC2_METADATA_DISABLED=true AWS_SDK_LOAD_CONFIG=1 AWS_MAX_ATTEMPTS=1 AWS_RETRY_MODE=standard AWS_PAGER= "$aws_bin" emr describe-cluster --cluster-id "$emr_id" --output json --no-cli-auto-prompt --no-cli-pager --cli-connect-timeout 5 --cli-read-timeout 10 || die 'EMR readiness observation failed or is uncertain; preserve evidence and do not retry apply.'
      emr_state="$(python3 -c 'import json,sys; d=json.load(open(sys.argv[1],encoding="utf-8")); c=d.get("Cluster",{}); assert c.get("Id")==sys.argv[2]; print(c.get("Status",{}).get("State","UNKNOWN"))' "$observation/describe-cluster.json" "$emr_id")" || die 'EMR readiness response was malformed or mismatched.'
      printf '%s\n' "$emr_state" >"$observation/state.txt"
      [[ "$emr_state" == WAITING ]] && break
      [[ "$emr_state" != TERMINATING && "$emr_state" != TERMINATED && "$emr_state" != TERMINATED_WITH_ERRORS ]] || die "EMR cluster reached terminal state $emr_state; preserve evidence."
      (( attempt < 20 )) || die 'EMR cluster did not reach WAITING within the approved stabilization bound.'
      python3 "$bounded" --timeout 30 --deadline "$deadline" --stdout "$observation/retry-sleep.stdout" --stderr "$observation/retry-sleep.stderr" -- python3 -c 'import sys,time; remaining=float(sys.argv[1])-time.monotonic(); sys.exit(124) if remaining<=0 else time.sleep(min(29,remaining))' "$deadline" || die 'EMR stabilization deadline expired.'
    done
    python3 "$bounded" --timeout 15 --deadline "$deadline" --max-output-bytes 100000 --stdout "$out/emr-final-deadline.stdout" --stderr "$out/emr-final-deadline.stderr" -- python3 -c 'import sys,time; raise SystemExit(0 if time.monotonic()<float(sys.argv[1]) else 124)' "$deadline" || die 'EMR readiness deadline expired.'
    printf 'EMR prerequisite resource ready (cluster %s, state WAITING); no Phase 6 jobs or application runtime were executed. Evidence preserved at %s\n' "$emr_id" "$out"
    return 0
  fi
  step VERIFY all-seven-service-revisions-and-images
  bounded_local() {
    local label="$1"; shift
    local stdout="$out/local-$label.stdout" stderr="$out/local-$label.stderr"
    python3 "$bounded" --timeout 15 --deadline "$deadline" --max-output-bytes 2000000 --stdout "$stdout" --stderr "$stderr" -- "$@"
  }
  for role in "${roles[@]}"; do
    rolefile="$out/local-role-$role.stdout"
    bounded_local "role-$role" python3 "$helper" role-fields --manifest "$manifest" --source-sha "$sha" --role "$role" || die "Invalid/expired manifest role evidence: $role"
    IFS=$'\t' read -r cluster service taskdef repository image_digest expected <"$rolefile"
    [[ -n "$cluster" && -n "$service" && -n "$taskdef" && -n "$repository" && -n "$image_digest" && "$expected" =~ ^[1-9][0-9]*$ ]] || die "Malformed validated role fields: $role"
    for ((attempt=1; attempt<=20; attempt++)); do
      observation="$out/observations-$role-attempt-$attempt"; mkdir -m 700 -- "$observation"
      step "VERIFY-$role" "attempt-$attempt-of-20"
      services_file="$observation/services.json"; tasks_file="$observation/tasks.json"; definition_file="$observation/task-definition.json"
      read_limit=15
      python3 "$bounded" --timeout "$read_limit" --deadline "$deadline" --max-output-bytes 2000000 --stdout "$services_file" --stderr "$observation/services.stderr.log" -- env -i "PATH=$PATH" "HOME=$HOME" "AWS_PROFILE=$AWS_PROFILE" "AWS_REGION=$AWS_REGION" "AWS_DEFAULT_REGION=$AWS_REGION" AWS_EC2_METADATA_DISABLED=true AWS_SDK_LOAD_CONFIG=1 AWS_MAX_ATTEMPTS=1 AWS_RETRY_MODE=standard AWS_PAGER= "$aws_bin" ecs describe-services --cluster "$cluster" --services "$service" --output json --no-cli-auto-prompt --no-cli-pager --no-paginate --cli-connect-timeout 5 --cli-read-timeout 10 || die "describe-services failed/uncertain for $role attempt $attempt"
      python3 "$bounded" --timeout "$read_limit" --deadline "$deadline" --max-output-bytes 2000000 --stdout "$observation/task-arns.json" --stderr "$observation/list-tasks.stderr.log" -- env -i "PATH=$PATH" "HOME=$HOME" "AWS_PROFILE=$AWS_PROFILE" "AWS_REGION=$AWS_REGION" "AWS_DEFAULT_REGION=$AWS_REGION" AWS_EC2_METADATA_DISABLED=true AWS_SDK_LOAD_CONFIG=1 AWS_MAX_ATTEMPTS=1 AWS_RETRY_MODE=standard AWS_PAGER= "$aws_bin" ecs list-tasks --cluster "$cluster" --service-name "$service" --desired-status RUNNING --output json --no-cli-auto-prompt --no-cli-pager --no-paginate --cli-connect-timeout 5 --cli-read-timeout 10 || die "list-tasks failed/uncertain for $role attempt $attempt"
      arnfile="$out/local-$role-$attempt-task-arns.stdout"
      bounded_local "$role-$attempt-task-arns" python3 -c 'import json,sys; d=json.load(open(sys.argv[1],encoding="utf-8")); a=d.get("taskArns"); assert isinstance(d,dict) and d.get("failures") in (None,[]) and isinstance(a,list) and all(isinstance(x,str) and x.startswith("arn:") for x in a); print("\n".join(a))' "$observation/task-arns.json" || die "Invalid task ARN response or deadline expired for $role"
      row=(); while IFS= read -r line; do [[ -n "$line" ]] && row+=("$line"); done <"$arnfile"
      if ((${#row[@]} > 0)); then
        python3 "$bounded" --timeout "$read_limit" --deadline "$deadline" --max-output-bytes 2000000 --stdout "$tasks_file" --stderr "$observation/tasks.stderr.log" -- env -i "PATH=$PATH" "HOME=$HOME" "AWS_PROFILE=$AWS_PROFILE" "AWS_REGION=$AWS_REGION" "AWS_DEFAULT_REGION=$AWS_REGION" AWS_EC2_METADATA_DISABLED=true AWS_SDK_LOAD_CONFIG=1 AWS_MAX_ATTEMPTS=1 AWS_RETRY_MODE=standard AWS_PAGER= "$aws_bin" ecs describe-tasks --cluster "$cluster" --tasks "${row[@]}" --output json --no-cli-auto-prompt --no-cli-pager --no-paginate --cli-connect-timeout 5 --cli-read-timeout 10 || die "describe-tasks failed/uncertain for $role attempt $attempt"
      else
        printf '{"evidence_kind":"derived_empty_inventory","source":"list-tasks.json","source_sha256":"%s","api_called":false,"tasks":[],"failures":[]}' "$(hash_file "$observation/task-arns.json")" >"$observation/derived-empty-tasks.json"
        tasks_file="$observation/derived-empty-tasks.json"
      fi
      python3 "$bounded" --timeout "$read_limit" --deadline "$deadline" --max-output-bytes 2000000 --stdout "$definition_file" --stderr "$observation/task-definition.stderr.log" -- env -i "PATH=$PATH" "HOME=$HOME" "AWS_PROFILE=$AWS_PROFILE" "AWS_REGION=$AWS_REGION" "AWS_DEFAULT_REGION=$AWS_REGION" AWS_EC2_METADATA_DISABLED=true AWS_SDK_LOAD_CONFIG=1 AWS_MAX_ATTEMPTS=1 AWS_RETRY_MODE=standard AWS_PAGER= "$aws_bin" ecs describe-task-definition --task-definition "$taskdef" --output json --no-cli-auto-prompt --no-cli-pager --no-paginate --cli-connect-timeout 5 --cli-read-timeout 10 || die "describe-task-definition failed/uncertain for $role attempt $attempt"
      rc=0
      python3 "$bounded" --timeout 15 --deadline "$deadline" --stdout "$observation/verification.json" --stderr "$observation/verification-error.log" -- python3 "$helper" verify-role --manifest "$manifest" --source-sha "$sha" --role "$role" --services "$services_file" --tasks "$tasks_file" --task-definition "$definition_file" || rc=$?
      (( rc == 0 )) && break
      (( rc == 3 )) || die "Verification timed out, identity failed, or evidence runner failed (exit $rc): $role attempt $attempt"
      (( attempt < 20 )) || die "Service revision/image verification failed after 20 bounded attempts: $role"
      python3 "$bounded" --timeout 15 --deadline "$deadline" --stdout "$observation/retry-sleep.stdout" --stderr "$observation/retry-sleep.stderr" -- python3 -c 'import sys,time; remaining=float(sys.argv[1])-time.monotonic(); sys.exit(124) if remaining<=0 else time.sleep(min(14,remaining))' "$deadline" || die 'Whole-release stabilization deadline expired during retry wait.'
    done
  done
  bounded_local final-deadline-check python3 -c 'import sys,time; raise SystemExit(0 if time.monotonic()<float(sys.argv[1]) else 124)' "$deadline" || die 'Whole-release deadline expired or could not be verified; release cannot be reported successful.'
  printf 'Verified seven service roles; evidence preserved at %s\n' "$out"
}

deploy_candidate

