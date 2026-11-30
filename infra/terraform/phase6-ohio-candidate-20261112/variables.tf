variable "region" {
  type        = string
  description = "Approved AWS region for the bounded plan."
  default     = "us-east-2"
  validation {
    condition     = var.region == "us-east-2"
    error_message = "This conditional Ohio candidate is intentionally limited to us-east-2."
  }
}

variable "name_prefix" {
  type        = string
  description = "Lowercase run prefix used for IAM, security group, bucket, and EMR names."
  default     = "scholarchain-p6"
}

variable "run_id" {
  type        = string
  description = "Lowercase run identifier used to isolate names and prefixes for one bounded attempt."
  validation {
    condition     = can(regex("^[a-z0-9][a-z0-9-]{0,31}$", var.run_id))
    error_message = "run_id must be 1-32 characters of lowercase letters, digits, or hyphens and must start with a letter or digit."
  }
}

variable "enable_cluster" {
  type        = bool
  description = "When false, plan only the foundation resources. Set true only after the exact publication is verified and cluster execution is separately authorized."
  default     = false
}

variable "publication_manifest_path" {
  type        = string
  description = "Absolute or workspace-relative local exact publication JSON consumed by the pre-cluster verifier."
  default     = ""
}

variable "publication_receipt_path" {
  type        = string
  description = "Local path to the already accepted, immutable full-byte publication receipt; no AWS readback is repeated by this gate."
  default     = ""
}

variable "publication_receipt_sha256" {
  type        = string
  description = "Exact SHA-256 of the accepted publication/readback receipt."
  default     = ""
  validation {
    condition     = !var.enable_cluster || can(regex("^[0-9a-fA-F]{64}$", var.publication_receipt_sha256))
    error_message = "cluster phase requires the exact accepted publication receipt SHA-256."
  }
}

variable "approved_publication_sha256" {
  type        = string
  description = "SHA-256 of the exact publication_manifest_path bytes approved for this cluster attempt."
  default     = ""
}

variable "publication_account" {
  type        = string
  description = "Expected AWS account binding recorded in the exact publication JSON."
  default     = ""
  validation {
    condition     = !var.enable_cluster || can(regex("^[0-9]{12}$", var.publication_account))
    error_message = "cluster phase requires a 12-digit publication account."
  }
}

variable "publication_profile" {
  type        = string
  description = "Expected AWS profile binding recorded in the exact publication JSON."
  default     = ""
  validation {
    condition     = !var.enable_cluster || trimspace(var.publication_profile) != ""
    error_message = "cluster phase requires a concrete publication profile."
  }
}

variable "publication_bucket" {
  type        = string
  description = "Expected bucket binding recorded in the exact publication JSON."
  default     = ""
  validation {
    condition     = !var.enable_cluster || can(regex("^[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]$", var.publication_bucket))
    error_message = "cluster phase requires a concrete S3 bucket binding."
  }
}

variable "publication_expected_bucket_owner" {
  type        = string
  description = "Expected 12-digit AWS account ID passed to S3 readback as --expected-bucket-owner."
  default     = ""
  validation {
    condition     = !var.enable_cluster || can(regex("^[0-9]{12}$", var.publication_expected_bucket_owner))
    error_message = "cluster phase requires a 12-digit expected bucket owner."
  }
}

variable "vpc_cidr" {
  type        = string
  description = "CIDR for the fresh, non-peered VPC created for this run."
  default     = "10.246.0.0/16"
}

variable "public_subnet_cidr" {
  type        = string
  description = "CIDR for the single public EMR subnet."
  default     = "10.246.1.0/24"
}

variable "availability_zone" {
  type        = string
  description = "Optional us-east-2 availability zone override; blank selects the first currently available AZ during planning."
  default     = null
  nullable    = true
  validation {
    condition     = var.availability_zone == null || var.availability_zone == "" || can(regex("^us-east-2[a-z]$", var.availability_zone))
    error_message = "availability_zone must be blank or a us-east-2 AZ such as us-east-2a."
  }
}

variable "runtime_prefix" {
  type        = string
  description = "Run-scoped S3 prefix containing the verified custom runtime."
}

variable "input_prefix" {
  type        = string
  description = "Run-scoped read-only S3 input prefix."
}

variable "output_prefix" {
  type        = string
  description = "Run-scoped S3 output prefix."
}

variable "input_mode" {
  type        = string
  description = "Bounded input selection: synthetic first, acquired only after explicit approval."
  default     = "synthetic"
  validation {
    condition     = contains(["synthetic", "acquired"], var.input_mode)
    error_message = "input_mode must be synthetic or acquired."
  }
}

variable "max_input_bytes" {
  type        = number
  description = "Offline staging guard: reject selected input files whose declared/verified bytes exceed this value."
  default     = 1000000
}

variable "max_records" {
  type        = number
  description = "Offline staging guard: reject selected input files whose declared rows exceed this value."
  default     = 1000
}

variable "log_prefix" {
  type        = string
  description = "Run-scoped S3 log prefix."
}

variable "runtime_manifest_sha256" {
  type        = string
  description = "SHA-256 of the immutable sealed deployment manifest; required only when enable_cluster is true."
  default     = ""
  validation {
    condition     = !var.enable_cluster || can(regex("^[0-9a-fA-F]{64}$", var.runtime_manifest_sha256))
    error_message = "runtime_manifest_sha256 must be a 64-character hexadecimal SHA-256 digest when enable_cluster is true."
  }
}

variable "python_executable" {
  type        = string
  description = "Absolute pinned local Python executable used for offline launch-binding checks."
  default     = "C:/Program Files/Python314/python.exe"
  validation {
    condition     = var.python_executable == "C:/Program Files/Python314/python.exe"
    error_message = "python_executable must match the committed toolchain-bindings.json path."
  }
}

variable "python_sha256" {
  type        = string
  description = "SHA-256 from the committed toolchain-bindings.json."
  default     = "03168c01b7b7491423350e82c26fee71f35b43694d1319d3c668bda6903a0c38"
  validation {
    condition     = var.python_sha256 == "03168c01b7b7491423350e82c26fee71f35b43694d1319d3c668bda6903a0c38"
    error_message = "python_sha256 must match the committed toolchain-bindings.json digest."
  }
}

variable "bundle_sha256" {
  type        = string
  description = "SHA-256 of the final Source24 application bundle; the sealed manifest must carry the same value."
  default     = ""
  validation {
    condition     = !var.enable_cluster || can(regex("^[0-9a-fA-F]{64}$", var.bundle_sha256))
    error_message = "bundle_sha256 must be a 64-character hexadecimal SHA-256 digest."
  }
}

variable "runtime_manifest_uri" {
  type        = string
  description = "s3:// URI for the immutable sealed deployment manifest; required only when enable_cluster is true."
  default     = ""
}

variable "bundle_uri" {
  type        = string
  description = "s3:// URI for the hash-bound application bundle; required only when enable_cluster is true."
  default     = ""
}

variable "config_uri" {
  type        = string
  description = "s3:// URI for the bounded smoke configuration; required only when enable_cluster is true."
  default     = ""
}

variable "runtime_bootstrap_uri" {
  type        = string
  description = "s3:// URI for the reviewed runtime bootstrap script; required only when enable_cluster is true."
  default     = ""
}

variable "repair_bootstrap_sha256" {
  type        = string
  description = "Optional SHA-256 binding for a one-off repair bootstrap at runs/<run_id>/repairs/bootstrap-<sha256>.sh; when empty, the existing runtime-prefix route remains in force."
  default     = ""
  validation {
    condition     = var.repair_bootstrap_sha256 == "" || can(regex("^[0-9a-f]{64}$", var.repair_bootstrap_sha256))
    error_message = "repair_bootstrap_sha256 must be empty or exactly 64 lowercase hexadecimal characters."
  }
}

variable "bootstrap_repair_proposal_path" {
  type        = string
  description = "Source-controlled path to the exact bootstrap repair publication proposal; required when repair_bootstrap_sha256 is set."
  default     = ""
}

variable "bootstrap_repair_proposal_sha256" {
  type        = string
  description = "SHA-256 of the exact bootstrap repair publication proposal bytes."
  default     = ""
  validation {
    condition     = var.bootstrap_repair_proposal_sha256 == "" || can(regex("^[0-9a-f]{64}$", var.bootstrap_repair_proposal_sha256))
    error_message = "bootstrap_repair_proposal_sha256 must be empty or exactly 64 lowercase hexadecimal characters."
  }
}

variable "bootstrap_repair_binding_path" {
  type        = string
  description = "Path to the exact external bootstrap repair binding file; required when repair_bootstrap_sha256 is set."
  default     = ""
}

variable "bootstrap_repair_binding_sha256" {
  type        = string
  description = "SHA-256 of the exact bootstrap repair binding file bytes."
  default     = ""
  validation {
    condition     = var.bootstrap_repair_binding_sha256 == "" || can(regex("^[0-9a-f]{64}$", var.bootstrap_repair_binding_sha256))
    error_message = "bootstrap_repair_binding_sha256 must be empty or exactly 64 lowercase hexadecimal characters."
  }
}

variable "bootstrap_repair_source_commit" {
  type        = string
  description = "Exact approved 40-character source commit bound by the external bootstrap repair binding; required when repair_bootstrap_sha256 is set."
  default     = ""
  validation {
    condition     = var.bootstrap_repair_source_commit == "" || can(regex("^[0-9a-f]{40}$", var.bootstrap_repair_source_commit))
    error_message = "bootstrap_repair_source_commit must be empty or exactly 40 lowercase hexadecimal characters."
  }
}

variable "event_log_uri" {
  type        = string
  description = "HDFS event-log URI for the bounded smoke; avoids introducing an unapproved S3A connector."
  default     = "hdfs:///tmp/scholarchain-phase6-events"
}

variable "yarn_archive_uri" {
  type        = string
  description = "HDFS or ViewFS URI for the sanitized custom Spark YARN archive; S3A is forbidden."
  default     = "hdfs:///tmp/scholarchain-phase6/spark-yarn-archive.zip"
  validation {
    condition     = startswith(var.yarn_archive_uri, "hdfs://") || startswith(var.yarn_archive_uri, "viewfs://")
    error_message = "yarn_archive_uri must use hdfs:// or viewfs://."
  }
}

variable "release_label" {
  type        = string
  description = "EMR release used only for cluster lifecycle/YARN services; managed Spark is not used."
  default     = "emr-7.14.0"
}

variable "master_instance_type" {
  type        = string
  description = "Primary node type for the bounded plan; deliberately fixed to the approved supported m5.xlarge class."
  default     = "m5.xlarge"
  validation {
    condition     = var.master_instance_type == "m5.xlarge"
    error_message = "The bounded validation cluster must use m5.xlarge for the primary node."
  }
}

variable "core_instance_type" {
  type        = string
  description = "Core node type for the bounded plan; deliberately fixed to the approved supported m5.xlarge class."
  default     = "m5.xlarge"
  validation {
    condition     = var.core_instance_type == "m5.xlarge"
    error_message = "The bounded validation cluster must use m5.xlarge for the core node."
  }
}

variable "core_count" {
  type    = number
  default = 1
  validation {
    condition     = var.core_count == 1
    error_message = "The bounded validation cluster must use exactly one core node."
  }
}

variable "root_volume_size_gb" {
  type        = number
  description = "EMR root EBS volume size per node."
  default     = 30
  validation {
    condition     = var.root_volume_size_gb >= 20 && var.root_volume_size_gb <= 100
    error_message = "root_volume_size_gb must be between 20 and 100 GiB."
  }
}

variable "ebs_volume_size_gb" {
  type        = number
  description = "One bounded gp3 data EBS volume size per node."
  default     = 32
  validation {
    condition     = var.ebs_volume_size_gb >= 20 && var.ebs_volume_size_gb <= 200
    error_message = "ebs_volume_size_gb must be between 20 and 200 GiB."
  }
}

variable "idle_timeout_seconds" {
  type        = number
  description = "EMR auto-termination idle timeout after the step is no longer active."
  default     = 300
  validation {
    condition     = var.idle_timeout_seconds >= 60 && var.idle_timeout_seconds <= 900
    error_message = "idle_timeout_seconds must be between 60 and 900 seconds."
  }
}

variable "max_runtime_minutes" {
  type        = number
  description = "External watchdog wall-clock bound for one attempt; Terraform records this bound but does not implement the watchdog."
  default     = 60
  validation {
    condition     = var.max_runtime_minutes >= 1 && var.max_runtime_minutes <= 60
    error_message = "The validation run is bounded to at most 60 minutes."
  }
}

variable "approved_cost_cap_usd" {
  type        = number
  description = "Human approval cap; not an AWS-enforced billing limit."
  default     = 5
  validation {
    condition     = var.approved_cost_cap_usd > 0 && var.approved_cost_cap_usd <= 5
    error_message = "The planning-only approval cap must be greater than zero and no more than 5 USD."
  }
}
