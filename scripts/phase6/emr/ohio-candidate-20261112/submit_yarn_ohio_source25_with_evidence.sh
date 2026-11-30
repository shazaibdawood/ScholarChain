#!/usr/bin/env bash
# Candidate only. Called inside the approved EMR step after candidate HDFS staging.
set -euo pipefail
: "${PHASE6_ROOT:=/opt/scholarchain-phase6}"
source "$PHASE6_ROOT/runtime-env.sh"
source "$PHASE6_ROOT/ohio-operational-env.sh"
: "${PHASE6_REGION:?must be bound from approved Ohio plan}"
: "${PHASE6_EXPECTED_ACCOUNT:?must be bound from approved publication}"
: "${PHASE6_BUCKET:?must be bound from approved Terraform output}"
: "${PHASE6_RUN_ID:?must be bound from approved run manifest}"
: "${PHASE6_HDFS_ROOT:?must match sealed Phase6 config}"
: "${PHASE6_EVENT_LOG_URI:?must match sealed Spark submit plan}"
: "${PHASE6_YARN_ARCHIVE_URI:?must match sealed staging manifest}"
: "${PHASE6_CONFIG_SHA256:?must match sealed config}"
: "${PHASE6_JAVA_MODULE_OPTIONS:?sealed Java module flags are required}"
export JDK_JAVA_OPTIONS="${JDK_JAVA_OPTIONS:-$PHASE6_JAVA_MODULE_OPTIONS}"
submit_log="$PHASE6_ROOT/evidence/spark-submit.log"
# Exact immutable deployment bindings; keys are frozen after complete readback.
PHASE6_SUBMIT_FILES='hdfs:///tmp/scholarchain-phase6/p6s25-ohio-1112/input/phase6-config-hdfs.json#phase6-config-hdfs.json,hdfs:///tmp/scholarchain-phase6/p6s25-ohio-1112/input/runtime-config/source-decisions.json#source-decisions.json,hdfs:///tmp/scholarchain-phase6/p6s25-ohio-1112/input/runtime-config/phase5-policy.conf#phase5-policy.conf,hdfs:///tmp/scholarchain-phase6/p6s25-ohio-1112/runtime/source-hash-inventory-after.json#source-hash-inventory-after.json'
PHASE6_CODE_ARCHIVE_URI='hdfs:///tmp/scholarchain-phase6/p6s25-ohio-1112/runtime/code-root.zip#code'
# `bundle_uri` is fetched by the reviewed bootstrap as phase6-bundle.jar with version/hash checks.
yarn_log="$PHASE6_ROOT/evidence/yarn-application.log"
stage_log="$PHASE6_ROOT/evidence/hdfs-stage.log"
mkdir -p "$PHASE6_ROOT/evidence"
test -x "$PHASE6_ROOT/runtime/spark/bin/spark-submit"
test -d "${HADOOP_CONF_DIR:?approved runtime must bind Hadoop configuration}"
test -f "$PHASE6_ROOT/phase6-config.json"
test "$(sha256sum "$PHASE6_ROOT/phase6-config.json" | awk '{print $1}')" = "$PHASE6_CONFIG_SHA256"
set +e
python3 "$PHASE6_ROOT/bin/stage_hdfs_bundle.py" \
  --manifest "$PHASE6_ROOT/phase6-stage-manifest.json" \
  --receipt "$PHASE6_ROOT/evidence/hdfs-stage-receipt.json" \
  --execute-stage >"$stage_log" 2>&1
stage_status=$?
set -e
if [[ $stage_status -eq 0 ]]; then
  IFS=',' read -r -a localized_files <<< "$PHASE6_SUBMIT_FILES"
  for localized in "${localized_files[@]}"; do
    hdfs_path="${localized%%#*}"
    if ! hdfs dfs -test -e "$hdfs_path"; then
      stage_status=91
      echo "localized Spark input missing after exact-version HDFS staging: $hdfs_path" >>"$stage_log"
      break
    fi
  done
  if [[ $stage_status -eq 0 ]] && { ! hdfs dfs -test -e "$PHASE6_YARN_ARCHIVE_URI" || ! hdfs dfs -test -e "${PHASE6_CODE_ARCHIVE_URI%%#*}"; }; then
    stage_status=91
    echo "Spark/YARN archive missing after exact-version HDFS staging" >>"$stage_log"
  fi
fi
if [[ $stage_status -ne 0 ]]; then
  printf '%s\n' 'HDFS stage failed; Spark was not submitted' >"$submit_log"
  printf 'stage failed with exit %s; YARN application unavailable\n' "$stage_status" >"$yarn_log"
  submit_status=90
  yarn_status=0
else
set +e
"$PHASE6_ROOT/runtime/spark/bin/spark-submit" \
  --master yarn --deploy-mode cluster \
  --class edu.uic.scholarchain.spark.Phase6Main \
  --files "$PHASE6_SUBMIT_FILES" \
  --archives "$PHASE6_CODE_ARCHIVE_URI" \
  --conf spark.dynamicAllocation.enabled=false \
  --conf spark.executor.instances=2 --conf spark.executor.cores=1 \
  --conf spark.executor.memory=2g --conf spark.executor.memoryOverhead=512m \
  --conf spark.yarn.am.cores=1 --conf spark.yarn.am.memory=2g \
  --conf spark.yarn.am.memoryOverhead=512m \
  --conf "spark.yarn.am.extraJavaOptions=${PHASE6_JAVA_MODULE_OPTIONS:?runtime module flags required}" \
  --conf spark.driver.cores=1 --conf spark.driver.memory=2g \
  --conf spark.driver.memoryOverhead=512m \
  --conf "spark.driver.extraJavaOptions=$PHASE6_JAVA_MODULE_OPTIONS" \
  --conf "spark.executor.extraJavaOptions=$PHASE6_JAVA_MODULE_OPTIONS" \
  --conf "spark.yarn.appMasterEnv.JAVA_HOME=$JAVA_HOME" \
  --conf "spark.executorEnv.JAVA_HOME=$JAVA_HOME" \
  --conf "spark.yarn.appMasterEnv.HADOOP_CONF_DIR=$HADOOP_CONF_DIR" \
  --conf "spark.executorEnv.HADOOP_CONF_DIR=$HADOOP_CONF_DIR" \
  --conf "spark.yarn.appMasterEnv.PATH=$PATH" \
  --conf "spark.executorEnv.PATH=$PATH" \
  --conf spark.yarn.populateHadoopClasspath=false \
  --conf "spark.yarn.archive=$PHASE6_YARN_ARCHIVE_URI" \
  --conf spark.yarn.submit.waitAppCompletion=true \
  --conf spark.eventLog.enabled=true \
  --conf "spark.eventLog.dir=$PHASE6_EVENT_LOG_URI" \
  "$PHASE6_ROOT/phase6-bundle.jar" --config phase6-config-hdfs.json >"$submit_log" 2>&1
submit_status=$?
set -e
application_id="$(grep -Eo 'application_[0-9]+_[0-9]+' "$submit_log" | tail -n 1 || true)"
if test -n "$application_id"; then
  set +e
  yarn logs -applicationId "$application_id" >"$yarn_log" 2>&1
  yarn_status=$?
  set -e
else
  printf '%s\n' 'YARN application id unavailable in spark-submit output' >"$yarn_log"
  yarn_status=1
fi
fi
export_args=(
  --region "$PHASE6_REGION" --expected-account "$PHASE6_EXPECTED_ACCOUNT"
  --bucket "$PHASE6_BUCKET" --run-id "$PHASE6_RUN_ID"
  --hdfs-root "$PHASE6_HDFS_ROOT"
  --local-log "$PHASE6_ROOT/runtime-manifest.json"
  --local-log "$PHASE6_ROOT/phase6-stage-manifest.json"
  --local-log "$PHASE6_ROOT/runtime-env.sh"
  --local-log "$PHASE6_ROOT/ohio-operational-env.sh"
  --local-log "$PHASE6_ROOT/evidence/bootstrap-input-sha256.txt"
  --local-log "$PHASE6_ROOT/evidence/hdfs-stage-receipt.json"
  --local-log "$stage_log" --local-log "$submit_log" --local-log "$yarn_log"
  --execute-upload
)
set +e
python3 "$PHASE6_ROOT/bin/export_hdfs_evidence.py" "${export_args[@]}"
export_status=$?
set -e
if [[ $export_status -ne 0 ]]; then
  echo "pre-termination evidence export failed (exit $export_status); cluster step must fail closed" >&2
  exit 88
fi
if [[ $submit_status -ne 0 ]]; then
  echo "Stage or Spark/YARN application failed with exit $submit_status; partial evidence was exported" >&2
  exit "$submit_status"
fi
if [[ $yarn_status -ne 0 ]]; then
  echo "Spark application succeeded but yarn logs were unavailable; exported HDFS closure plus local logs" >&2
  exit 89
fi
exit 0
