# CONDITIONAL Ohio Phase 6 candidate — planning only
# STS verified intended account; candidate is unapproved and unsealed.
# This single-module candidate preserves the us-east-1 proposal and hashes.
# Corrected region-aware IAM simulation allowed sampled creates; no actual create attempted.

region            = "us-east-2"
name_prefix       = "scholarchain-p6-ohio"
run_id            = "p6s25-ohio-1112"
release_label     = "emr-7.14.0"
enable_cluster    = false
availability_zone = "us-east-2a"

runtime_prefix = "runs/p6s25-ohio-1112/runtime"
input_prefix   = "runs/p6s25-ohio-1112/input"
output_prefix  = "runs/p6s25-ohio-1112/output"
log_prefix     = "runs/p6s25-ohio-1112/logs"

input_mode      = "acquired"
max_input_bytes = 1000000
max_records     = 1000

event_log_uri    = "hdfs:///tmp/scholarchain-phase6/p6s25-ohio-1112/events"
yarn_archive_uri = "hdfs:///tmp/scholarchain-phase6/p6s25-ohio-1112/spark-yarn-archive.zip"

master_instance_type = "m5.xlarge"
core_instance_type   = "m5.xlarge"
core_count           = 1
root_volume_size_gb  = 30
ebs_volume_size_gb   = 32
idle_timeout_seconds = 300
max_runtime_minutes  = 60

# Intentionally omitted: bucket, object URIs/version IDs, manifest/policy hashes,
# publication account/profile seals, freeze-policy hash, cluster ID, and output seal.

