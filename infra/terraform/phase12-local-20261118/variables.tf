variable "region" {
  type    = string
  default = "us-east-2"
  validation {
    condition     = var.region == "us-east-2"
    error_message = "This environment is pinned to Ohio (us-east-2)."
  }
}

variable "emr_raw_input_object_arns" {
  type        = list(string)
  default     = []
  description = "Optional exact raw-input object ARNs staged by the bounded Phase4 route; empty preserves the existing node policy. Four supports one selected run; five supports the selected 10K/50K pair with shared auxiliary inputs."
  validation {
    condition = (
      contains([0, 4, 5], length(var.emr_raw_input_object_arns)) &&
      length(toset(var.emr_raw_input_object_arns)) == length(var.emr_raw_input_object_arns) &&
      alltrue([for arn in var.emr_raw_input_object_arns :
        startswith(arn, "arn:aws:s3:::${var.project}-${var.environment}-raw-${var.account_id}/") &&
        length(arn) > length("arn:aws:s3:::${var.project}-${var.environment}-raw-${var.account_id}/") &&
        !strcontains(arn, "*") && !strcontains(arn, "?") && !strcontains(arn, "%") &&
        !strcontains(arn, "//") && !strcontains(arn, "/../") && !strcontains(arn, "/./") &&
        !endswith(arn, "/") && !endswith(arn, "/.") && !endswith(arn, "/..")
      ])
    )
    error_message = "Raw input reads must be empty or exactly four/five distinct concrete object ARNs under this environment's owned raw bucket."
  }
}
variable "account_id" {
  type        = string
  description = "Nonsecret account-number input used only for globally unique names; no identity lookup occurs."
  validation {
    condition     = can(regex("^[0-9]{12}$", var.account_id))
    error_message = "Supply a 12 digit nonsecret account context."
  }
}
variable "environment" {
  type    = string
  default = "local"
  validation {
    condition     = contains(["local", "course", "persistent"], var.environment)
    error_message = "environment must be local, course, or persistent."
  }
}
variable "git_sha" {
  type = string
  validation {
    condition     = can(regex("^[0-9a-f]{40}$", var.git_sha))
    error_message = "git_sha must be a full immutable Git SHA."
  }
}
variable "runtime_image_digest" {
  type        = string
  default     = ""
  description = "Optional only while runtime services stay disabled; when set, the exact sha256 OCI manifest digest is shared by all seven role images."
  validation {
    condition     = var.runtime_image_digest == "" || can(regex("^sha256:[0-9a-f]{64}$", var.runtime_image_digest))
    error_message = "runtime_image_digest must be empty only for default-off services or an exact sha256 OCI image manifest digest."
  }
}
variable "runtime_application_revision" {
  type        = string
  default     = ""
  description = "Application source revision identified in runtime role configurations; separate from the Terraform/operator source and required only for activation."
  validation {
    condition     = var.runtime_application_revision == "" || can(regex("^[0-9a-f]{40}$", var.runtime_application_revision))
    error_message = "runtime_application_revision must be empty while disabled or a full lowercase application commit SHA."
  }
}
variable "project" {
  type    = string
  default = "scholarchain"
}
variable "vpc_cidr" {
  type    = string
  default = "10.72.0.0/16"
}
variable "azs" {
  type    = list(string)
  default = ["us-east-2a", "us-east-2b"]
  validation {
    condition     = length(var.azs) == 2 && length(toset(var.azs)) == 2 && alltrue([for z in var.azs : can(regex("^us-east-2[a-z]$", z))])
    error_message = "Provide exactly two distinct us-east-2 Availability Zones."
  }
}
variable "enable_nat" {
  type    = bool
  default = false
}
variable "enable_emr" {
  type    = bool
  default = false
}
variable "emr_subnet_az" {
  type    = string
  default = "us-east-2a"
}
variable "emr_max_capacity_units" {
  type        = number
  default     = 3
  description = "Bounded EMR managed-scaling ceiling in Instance units for Phase 15 burst work."
  validation {
    condition     = var.emr_max_capacity_units >= 2 && var.emr_max_capacity_units <= 3 && floor(var.emr_max_capacity_units) == var.emr_max_capacity_units
    error_message = "EMR managed-scaling ceiling must be an integer from 2 through 3 instances."
  }
}
variable "emr_bootstrap_uri" {
  type    = string
  default = ""
}
variable "emr_bootstrap_sha256" {
  type    = string
  default = ""
}
variable "emr_bootstrap_publication_receipt" {
  type    = string
  default = ""
}
variable "emr_tls_certificate_s3_uri" {
  type    = string
  default = ""
}
variable "seal_graph_source_prefix" {
  type    = bool
  default = false
}
variable "accepted_publication_receipt" {
  type    = string
  default = ""
}
variable "enable_neptune" {
  type    = bool
  default = false
}
variable "neptune_instance_class" {
  type    = string
  default = "db.t4g.medium"
}
variable "enable_runtime_services" {
  type    = bool
  default = false
}

variable "enable_verification_smoke_task" {
  type        = bool
  default     = false
  description = "Register a separate bounded synthetic loopback verification task; no service, application task role, dataset, model, or AWS client is enabled."
}

variable "verification_smoke_platform_digest" {
  type        = string
  default     = ""
  description = "Exact Linux/amd64 OCI platform-manifest digest for the reviewed application image."
  validation {
    condition     = var.verification_smoke_platform_digest == "" || can(regex("^sha256:[0-9a-f]{64}$", var.verification_smoke_platform_digest))
    error_message = "verification_smoke_platform_digest must be empty or an exact sha256 platform-manifest digest."
  }
}

variable "verification_smoke_config_json" {
  type        = string
  default     = ""
  description = "Exact source-generated synthetic verification fixture JSON; never a production seven-role configuration."
  validation {
    condition     = var.verification_smoke_config_json == "" || (length(var.verification_smoke_config_json) <= 32768 && can(jsondecode(var.verification_smoke_config_json)) && try(jsondecode(var.verification_smoke_config_json).scholarchain.production.role == "verification" && jsondecode(var.verification_smoke_config_json).scholarchain.production.bindHost == "127.0.0.1" && jsondecode(var.verification_smoke_config_json).scholarchain.production.allowNonLoopback == false, false))
    error_message = "verification_smoke_config_json must be empty or bounded strict loopback-only verification config JSON."
  }
}
variable "runtime_embedding_profile" {
  type        = string
  default     = "local-minilm-v1"
  description = "Closed embedding profile selector. Native Bedrock is accepted only for runtime activation; the default-off foundation remains on its existing local 384 profile."
  validation {
    condition     = contains(["local-minilm-v1", "bedrock-titan-v2-512"], var.runtime_embedding_profile)
    error_message = "Choose the closed local-minilm-v1 or bedrock-titan-v2-512 profile."
  }
}
variable "foundation_vector_profile" {
  type        = string
  default     = "local-minilm-384"
  description = "Foundation S3 Vectors index schema only; independent of task/runtime activation."
  validation {
    condition     = contains(["local-minilm-384", "bedrock-titan-v2-512"], var.foundation_vector_profile)
    error_message = "foundation_vector_profile must be local-minilm-384 or bedrock-titan-v2-512."
  }
}
variable "runtime_desired_count" {
  type        = number
  default     = 1
  description = "Per-role desired ECS tasks when the explicit runtime activation path is enabled; ignored while disabled."
  validation {
    condition     = var.runtime_desired_count >= 1 && var.runtime_desired_count <= 2 && floor(var.runtime_desired_count) == var.runtime_desired_count
    error_message = "Runtime desired count must be an integer from 1 through 2."
  }
}
variable "runtime_min_capacity" {
  type        = number
  default     = 1
  description = "Per-role Application Auto Scaling minimum, bounded for the initial runtime candidate."
  validation {
    condition     = var.runtime_min_capacity >= 1 && var.runtime_min_capacity <= 2 && floor(var.runtime_min_capacity) == var.runtime_min_capacity
    error_message = "Runtime minimum capacity must be 1 or 2."
  }
}
variable "runtime_max_capacity" {
  type        = number
  default     = 2
  description = "Per-role Application Auto Scaling maximum, bounded for the initial runtime candidate."
  validation {
    condition     = var.runtime_max_capacity >= 1 && var.runtime_max_capacity <= 2 && floor(var.runtime_max_capacity) == var.runtime_max_capacity
    error_message = "Runtime maximum capacity must be 1 or 2."
  }
}
variable "secret_arns" {
  type = map(string)
  default = {
  }
  description = "Role-scoped secret references keyed as role/SCHOLARCHAIN_ENV_NAME; values must be Secrets Manager ARNs only."
  validation {
    condition = alltrue([for key, arn in var.secret_arns :
      can(regex("^(query|graph|vector|ranking|synthesis|verification|worker)/SCHOLARCHAIN_[A-Z0-9_]{1,64}$", key)) &&
      !contains(["SCHOLARCHAIN_SERVICE_ROLE", "SCHOLARCHAIN_PRODUCTION_CONFIG_JSON"], try(split("/", key)[1], "")) &&
      can(regex("^arn:[^:]+:secretsmanager:[^:]+:[0-9]{12}:secret:[A-Za-z0-9/_+=.@-]+$", arn))
    ])
    error_message = "secret_arns keys must be role-scoped SCHOLARCHAIN environment names and values must be Secrets Manager ARNs, never secret values."
  }
}
variable "runtime_secret_version_ids_by_role_env" {
  type        = map(string)
  default     = {}
  description = "Immutable Secrets Manager VersionId keyed identically to secret_arns; mutable stage labels are forbidden."
  validation {
    condition = alltrue([for version in values(var.runtime_secret_version_ids_by_role_env) :
      can(regex("^[A-Za-z0-9-]{8,128}$", version)) && !contains(["AWSCURRENT", "AWSPREVIOUS", "AWSPENDING"], version)
    ])
    error_message = "Runtime task secrets require exact immutable VersionIds, never stage labels."
  }
}
variable "runtime_secret_scope_json" {
  type    = string
  default = ""
}
variable "runtime_secret_scope_sha256" {
  type    = string
  default = ""
  validation {
    condition     = var.runtime_secret_scope_sha256 == "" || can(regex("^[0-9a-f]{64}$", var.runtime_secret_scope_sha256))
    error_message = "Secret scope digest must be lowercase SHA-256."
  }
}
variable "approved_runtime_secret_scope_sha256" {
  type        = string
  default     = ""
  description = "Exact human-reviewed nonsecret scope digest bound to the plan inputs."
  validation {
    condition     = var.approved_runtime_secret_scope_sha256 == "" || can(regex("^[0-9a-f]{64}$", var.approved_runtime_secret_scope_sha256))
    error_message = "Approved scope digest must be lowercase SHA-256."
  }
}
variable "runtime_secret_readiness_receipt_json" {
  type    = string
  default = ""
}
variable "runtime_secret_readiness_receipt_sha256" {
  type    = string
  default = ""
  validation {
    condition     = var.runtime_secret_readiness_receipt_sha256 == "" || can(regex("^[0-9a-f]{64}$", var.runtime_secret_readiness_receipt_sha256))
    error_message = "Receipt digest must be lowercase SHA-256."
  }
}
variable "approved_runtime_secret_readiness_receipt_sha256" {
  type        = string
  default     = ""
  description = "Exact human-reviewed digest of sanitized receipt bytes; this is a content binding, not a readiness boolean."
  validation {
    condition     = var.approved_runtime_secret_readiness_receipt_sha256 == "" || can(regex("^[0-9a-f]{64}$", var.approved_runtime_secret_readiness_receipt_sha256))
    error_message = "Approved receipt digest must be lowercase SHA-256."
  }
}
variable "private_operator_source_sha256" {
  type    = string
  default = ""
  validation {
    condition     = var.private_operator_source_sha256 == "" || can(regex("^[0-9a-f]{64}$", var.private_operator_source_sha256))
    error_message = "Private operator source identity must be a lowercase SHA-256 manifest digest."
  }
}
variable "runtime_source_sha256" {
  type    = string
  default = ""
}
variable "runtime_application_source_sha256" {
  type    = string
  default = ""
}
variable "runtime_application_artifact_sha256" {
  type    = string
  default = ""
}
variable "runtime_configuration_sha256_by_role" {
  type        = map(string)
  default     = {}
  description = "SHA-256 for each exact nonsecret role configuration JSON included in the reviewed activation inputs."
  validation {
    condition     = alltrue([for digest in values(var.runtime_configuration_sha256_by_role) : can(regex("^[0-9a-f]{64}$", digest))])
    error_message = "Role configuration digests must be lowercase SHA-256."
  }
}
variable "private_operator_secret_version_id" {
  type    = string
  default = ""
  validation {
    condition     = var.private_operator_secret_version_id == "" || (can(regex("^[A-Za-z0-9-]{8,128}$", var.private_operator_secret_version_id)) && !contains(["AWSCURRENT", "AWSPREVIOUS", "AWSPENDING"], var.private_operator_secret_version_id))
    error_message = "Private operator auth requires an exact immutable VersionId."
  }
}

variable "production_config_json_by_role" {
  type        = map(string)
  default     = {}
  description = "Nonsecret strict ProductionServiceMain JSON by role. Credential values remain role-scoped secret_arns references."
  validation {
    condition = alltrue([for role, payload in var.production_config_json_by_role :
      contains(["query", "graph", "vector", "ranking", "synthesis", "verification", "worker"], role) &&
      (3 * (length(base64encode(payload)) / 4) - length(regexall("=", base64encode(payload)))) <= 65536 &&
      can(jsondecode(payload))
    ])
    error_message = "production_config_json_by_role accepts only the seven service roles and valid JSON bounded to 64 KiB UTF-8."
  }
}
variable "command_by_role" {
  type = map(list(string))
  default = {
  }
  description = "Legacy optional ECS command override. Phase 13 role and configuration source are selected by the fixed image entrypoint from SCHOLARCHAIN_SERVICE_ROLE and its config variables."
}
variable "deletion_protection" {
  type    = bool
  default = true
}
variable "intermediate_retention_days" {
  type    = number
  default = 30
  validation {
    condition     = var.intermediate_retention_days >= 1 && var.intermediate_retention_days <= 365
    error_message = "Intermediate retention must be bounded to 1..365 days."
  }
}
variable "log_retention_days" {
  type    = number
  default = 30
  validation {
    condition     = contains([7, 14, 30, 60, 90], var.log_retention_days)
    error_message = "Choose an approved bounded log retention period."
  }
}

variable "enable_interface_endpoints" {
  type    = bool
  default = false
}
variable "emr_sts_only_interface_endpoints" {
  description = "For the EMR-first STS bootstrap stage only, create the exact STS interface endpoint instead of the default seven-endpoint set."
  type        = bool
  default     = false
  validation {
    condition = !var.emr_sts_only_interface_endpoints || (
      var.enable_interface_endpoints && var.enable_emr && !var.enable_nat && !var.enable_neptune &&
      !var.enable_runtime_services && !var.enable_private_operator && !var.enable_published_storage_loader &&
      !var.enable_bedrock_endpoint && !var.enable_bedrock_runtime_endpoint && !var.enable_states_endpoint
    )
    error_message = "STS-only interface endpoints require the EMR-first prerequisite stage with runtime, Neptune, NAT, operator, loader, Bedrock, and workflow services disabled."
  }
}
variable "enable_bedrock_endpoint" {
  type    = bool
  default = false
}
variable "enable_bedrock_runtime_endpoint" {
  type    = bool
  default = false
}
variable "enable_states_endpoint" {
  type    = bool
  default = false
}
variable "approved_bedrock_model_arns_by_role" {
  type    = object({ synthesis = list(string) })
  default = { synthesis = [] }
  validation {
    condition     = alltrue([for arn in var.approved_bedrock_model_arns_by_role.synthesis : can(regex("^arn:${data.aws_partition.current.partition}:bedrock:${var.region}::foundation-model/[A-Za-z0-9._:-]+$", arn)) && !strcontains(arn, "*")])
    error_message = "Bedrock model permissions require exact regional foundation-model ARNs; wildcards are prohibited."
  }
}
variable "approved_embedding_model_arns_by_role" {
  type        = object({ vector = list(string), worker = list(string) })
  default     = { vector = [], worker = [] }
  description = "Exact regional Titan embedding foundation-model ARN bindings for the vector query role and, only when semantic worker ingestion is enabled, the worker role."
  validation {
    condition = alltrue(flatten([
      for role, arns in var.approved_embedding_model_arns_by_role : [
        for arn in arns : can(regex("^arn:${data.aws_partition.current.partition}:bedrock:${var.region}::foundation-model/amazon[.]titan-embed-text-v2:0$", arn)) && !strcontains(arn, "*")
      ]
    ])) && length(var.approved_embedding_model_arns_by_role.vector) <= 1 && length(var.approved_embedding_model_arns_by_role.worker) <= 1
    error_message = "Embedding InvokeModel bindings accept at most one exact regional Titan Text Embeddings V2 foundation-model ARN per authorized role."
  }
}
variable "worker_state_machine_arn" {
  type    = string
  default = ""
  validation {
    condition     = var.worker_state_machine_arn == "" || can(regex("^arn:[^:]+:states:${var.region}:[0-9]{12}:stateMachine:[A-Za-z0-9_-]+$", var.worker_state_machine_arn))
    error_message = "Worker state machine must be an exact regional stateMachine ARN."
  }
}
variable "worker_execution_name_prefix" {
  type    = string
  default = ""
  validation {
    condition     = var.worker_execution_name_prefix == "" || var.worker_execution_name_prefix == "job-"
    error_message = "Worker execution name prefix must be empty (disabled) or the exact production job- namespace."
  }
}
variable "published_object_arns_by_role" {
  type    = object({ graph = list(string), vector = list(string), ranking = list(string), worker = list(string) })
  default = { graph = [], vector = [], ranking = [], worker = [] }
  validation {
    condition     = alltrue(flatten([for role, arns in var.published_object_arns_by_role : [for arn in arns : can(regex("^arn:[^:]+:s3:::[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]/(reports|semantic-context|graph)/[A-Za-z0-9_=./-]+$", arn)) && !strcontains(arn, "*")]]))
    error_message = "Published object scopes must be explicit object ARNs within approved reports, graph, or semantic-context prefixes."
  }
}
variable "runtime_text_object_arns" {
  description = "Exact reports-bucket S3 object ARNs for a future published vector-text run; empty keeps the new binding disabled."
  type        = list(string)
  default     = []
  validation {
    condition = alltrue([for arn in var.runtime_text_object_arns :
      can(regex("^arn:[^:]+:s3:::[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]/semantic-context/text/run_id=[A-Za-z0-9_-]+/content=[0-9a-f]{64}/chunk=[A-Za-z0-9_-]+(?:\\.[A-Za-z0-9_-]+)?$", arn)) &&
      !strcontains(arn, "..") && !strcontains(arn, "*") && !strcontains(arn, "?")
    ]) && length(var.runtime_text_object_arns) == length(toset(var.runtime_text_object_arns))
    error_message = "Runtime text scopes must be unique exact reports-bucket objects under semantic-context/text/run_id=<id>/content=<sha256>/chunk=<id>, without wildcards or traversal."
  }
}
variable "worker_semantic_text_prefix_arns" {
  description = "Exact reports-bucket semantic-context/<documentType>/run_id=<runId>/ prefixes for the worker authoritative-text store; empty disables worker text and vector ingestion permissions."
  type        = list(string)
  default     = []
  validation {
    condition = alltrue([for arn in var.worker_semantic_text_prefix_arns :
      can(regex("^arn:[^:]+:s3:::[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]/semantic-context/[A-Za-z0-9_-]{1,64}/run_id=[A-Za-z0-9_-]{1,128}/$", arn)) &&
      !strcontains(arn, "..") && !strcontains(arn, "*") && !strcontains(arn, "?")
    ]) && length(var.worker_semantic_text_prefix_arns) <= 8 && length(var.worker_semantic_text_prefix_arns) == length(toset(var.worker_semantic_text_prefix_arns))
    error_message = "Worker semantic text scopes must be at most eight unique exact reports-bucket semantic-context/<documentType>/run_id=<runId>/ prefixes with no wildcard or traversal."
  }
}



variable "enable_private_operator" {
  type        = bool
  default     = false
  description = "Create the default-off private one-shot Phase 15 D/E operator task and its bounded IAM/network path. Launch still requires the unchanged Phase 14 exact human-approved request and approval."
}
variable "private_operator_image_index_digest" {
  type        = string
  default     = ""
  description = "Future published dedicated operator image index digest; never the qualified seven-role service image."
  validation {
    condition     = var.private_operator_image_index_digest == "" || can(regex("^[0-9a-f]{64}$", var.private_operator_image_index_digest))
    error_message = "The private operator image must be pinned by a SHA-256 OCI index digest."
  }
}
variable "private_operator_input_object_arns" {
  type        = list(string)
  default     = []
  description = "Exactly three account-owned S3 object ARNs for the outer launch manifest, exact child Phase15 request and approval; GET VERSION only."
  validation {
    condition     = length(var.private_operator_input_object_arns) == 0 || (length(var.private_operator_input_object_arns) == 3 && length(toset(var.private_operator_input_object_arns)) == 3 && alltrue([for arn in var.private_operator_input_object_arns : can(regex("^arn:aws:s3:::[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]/phase15/operator-input/[A-Za-z0-9._=-]{1,128}/[A-Za-z0-9._=-]{1,128}$", arn))]))
    error_message = "Input object bindings must be exactly three distinct versioned, run-scoped S3 object ARNs, with no wildcard."
  }
}
variable "private_operator_evidence_prefix_arn" {
  type        = string
  default     = ""
  description = "Exact run-scoped S3 evidence prefix ARN ending in slash."
  validation {
    condition     = var.private_operator_evidence_prefix_arn == "" || can(regex("^arn:aws:s3:::[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]/phase15/operator-evidence/[A-Za-z0-9._=-]{1,128}/$", var.private_operator_evidence_prefix_arn))
    error_message = "Evidence prefix must be one exact run folder; wildcards and broader prefixes are not accepted."
  }
}
variable "private_operator_evidence_bucket_arn" {
  type        = string
  default     = ""
  description = "Exact output bucket ARN used to constrain the S3 Bucket Key KMS encryption context."
  validation {
    condition     = var.private_operator_evidence_bucket_arn == "" || can(regex("^arn:aws:s3:::[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]$", var.private_operator_evidence_bucket_arn))
    error_message = "Evidence bucket ARN must be exact and contain no path or wildcard."
  }
}
variable "private_operator_evidence_kms_key_arn" {
  type        = string
  default     = ""
  description = "Same-account, same-region KMS key used for the task's SSE-KMS output and readback."
  validation {
    condition     = var.private_operator_evidence_kms_key_arn == "" || can(regex("^arn:aws:kms:${var.region}:${var.account_id}:key/[0-9a-fA-F-]{36}$", var.private_operator_evidence_kms_key_arn))
    error_message = "Evidence KMS key ARN must be a full key ARN."
  }
}
variable "private_operator_input_kms_key_arn" {
  type        = string
  default     = ""
  description = "Optional same-account, same-region CMK for version-pinned launch input objects; empty only when those objects use SSE-S3 or AWS managed S3 encryption."
  validation {
    condition     = var.private_operator_input_kms_key_arn == "" || can(regex("^arn:aws:kms:${var.region}:${var.account_id}:key/[0-9a-fA-F-]{36}$", var.private_operator_input_kms_key_arn))
    error_message = "Input KMS key ARN must be in the configured account and region."
  }
}
variable "private_operator_auth_secret_arn" {
  type        = string
  default     = ""
  description = "Secret ARN injected by ECS into the fixed token environment name; secret value is never Terraform input."
  validation {
    condition     = var.private_operator_auth_secret_arn == "" || can(regex("^arn:aws:secretsmanager:${var.region}:${var.account_id}:secret:[A-Za-z0-9/_+=.@-]{1,256}$", var.private_operator_auth_secret_arn))
    error_message = "Operator auth binding must be an ARN in the configured account and region, not a secret value."
  }
}
variable "private_operator_secret_kms_key_arn" {
  type        = string
  default     = ""
  description = "Optional same-account, same-region customer-managed KMS key for the task execution role to decrypt the secret."
  validation {
    condition     = var.private_operator_secret_kms_key_arn == "" || can(regex("^arn:aws:kms:${var.region}:${var.account_id}:key/[0-9a-fA-F-]{36}$", var.private_operator_secret_kms_key_arn))
    error_message = "Secret KMS key ARN must be in the configured account and region."
  }
}
variable "private_operator_token_environment_name" {
  type        = string
  default     = "SCHOLARCHAIN_METRICS_TOKEN"
  description = "Exact approved token environment variable name; only the ECS secret ARN is configured here."
  validation {
    condition     = can(regex("^[A-Za-z_][A-Za-z0-9_]{0,127}$", var.private_operator_token_environment_name))
    error_message = "Token environment name is invalid."
  }
}

variable "private_operator_image_platform_digest" {
  type        = string
  default     = ""
  description = "Future platform-specific digest proven by accepted publication receipt for the dedicated operator image."
  validation {
    condition     = var.private_operator_image_platform_digest == "" || can(regex("^[0-9a-f]{64}$", var.private_operator_image_platform_digest))
    error_message = "The operator platform digest must be a SHA-256 digest."
  }
}

variable "private_operator_run_id" {
  type        = string
  default     = ""
  description = "Exact request run ID used to constrain launch inputs and output evidence paths."
  validation {
    condition     = var.private_operator_run_id == "" || can(regex("^[A-Za-z0-9._=-]{1,128}$", var.private_operator_run_id))
    error_message = "Operator run ID must be a bounded path-safe identifier."
  }
}
variable "private_operator_input_bucket" {
  type        = string
  default     = ""
  description = "Bucket containing the root launch manifest; the request manifest key is bound to this run."
  validation {
    condition     = var.private_operator_input_bucket == "" || can(regex("^[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]$", var.private_operator_input_bucket))
    error_message = "Input bucket name is invalid."
  }
}
variable "private_operator_input_key" {
  type        = string
  default     = ""
  description = "Exact version-pinned outer manifest object key."
  validation {
    condition     = var.private_operator_input_key == "" || var.private_operator_input_key == "phase15/operator-input/${var.private_operator_run_id}/manifest.json"
    error_message = "Input manifest key must be the exact manifest path for the configured run ID."
  }
}

variable "private_operator_evidence_bucket" {
  type        = string
  default     = ""
  description = "Output bucket name used to bind the exact run prefix and KMS Bucket Key context."
  validation {
    condition     = var.private_operator_evidence_bucket == "" || can(regex("^[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]$", var.private_operator_evidence_bucket))
    error_message = "Evidence bucket name is invalid."
  }
}

variable "runtime_secret_physical_bindings" {
  description = "Nonsecret physical-name inventory; source-derived names and kinds only."
  type        = map(object({ env_name = string, kind = string, name = string }))
  default     = {}
}
variable "enable_secret_metadata" {
  type    = bool
  default = false
  validation {
    condition     = !var.enable_secret_metadata || (length(var.runtime_secret_physical_bindings) >= 29 && length(var.runtime_secret_physical_bindings) <= 40)
    error_message = "Secret metadata requires a complete bounded physical inventory and remains enabled after creation to retain Terraform ownership."
  }
}
variable "runtime_secret_kms_key_arn" {
  description = "Optional exact CMK for runtime secret metadata and values; empty uses managed encryption."
  type        = string
  default     = ""
  validation {
    condition     = var.runtime_secret_kms_key_arn == "" || can(regex("^arn:aws:kms:${var.region}:${var.account_id}:key/[0-9a-fA-F-]{36}$", var.runtime_secret_kms_key_arn))
    error_message = "Runtime secret CMK must be an exact same-account, same-region key ARN."
  }
}
variable "enable_secret_publisher_policy" {
  type    = bool
  default = false
}
variable "enable_execution_secret_kms_policy" {
  type    = bool
  default = false
}
