terraform {
  required_version = ">= 1.17.0, < 2.0.0"
  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 6.73.0"
    }
  }
}

variable "account_id" {
  type        = string
  description = "Exact account binding from the reviewed infrastructure plan."
  validation {
    condition     = can(regex("^[0-9]{12}$", var.account_id))
    error_message = "Account ID must be 12 digits."
  }
}

variable "region" {
  type        = string
  description = "Exact region binding from the reviewed infrastructure plan."
  validation {
    condition     = can(regex("^[a-z]{2}-[a-z]+-[0-9]$", var.region))
    error_message = "Region must be an explicit commercial AWS region."
  }
}

variable "environment" {
  type = string
  validation {
    condition     = can(regex("^[a-z0-9][a-z0-9-]{0,31}$", var.environment))
    error_message = "Environment must be a short lowercase label."
  }
}

variable "project" {
  type    = string
  default = "scholarchain"
  validation {
    condition     = var.project == "scholarchain"
    error_message = "This candidate is restricted to the ScholarChain project prefix."
  }
}

variable "deployment_role_arn" {
  type        = string
  default     = ""
  description = "The exact existing deployment_role_arn output from the reviewed composed runtime source."
  validation {
    condition     = var.deployment_role_arn == "" || var.deployment_role_arn == "arn:aws:iam::${var.account_id}:role/${var.project}-${var.environment}-deployment"
    error_message = "Deployment role must be the exact deterministic role output in this account."
  }
}

variable "deployment_principal_arn" {
  type        = string
  default     = ""
  description = "Canonical IAM user/role principal that the existing deployment role trust policy permits. Never an STS session ARN."
  validation {
    condition     = var.deployment_principal_arn == "" || (can(regex("^arn:aws:iam::${var.account_id}:(user|role)/[A-Za-z0-9+=,.@_/-]+$", var.deployment_principal_arn)) && !strcontains(var.deployment_principal_arn, "*"))
    error_message = "Principal must be a same-account canonical IAM user/role ARN with no wildcard."
  }
}

variable "execution_role_arn" {
  type        = string
  default     = ""
  description = "The exact ecs_execution_role_arn output from the reviewed composed runtime source."
  validation {
    condition     = var.execution_role_arn == "" || var.execution_role_arn == "arn:aws:iam::${var.account_id}:role/${var.project}-${var.environment}-ecs-execution"
    error_message = "Execution role must be the exact deterministic role output in this account."
  }
}

variable "enable_metadata_create_policy" {
  type        = bool
  default     = false
  description = "Default off. Allows creating and tagging only the exact declared 29–40 planned metadata names; no secret value writes."
}

variable "enable_secret_publisher_policy" {
  type        = bool
  default     = false
  description = "Default off. Allows Describe/PutSecretValue/GetSecretValue only on exact returned metadata ARNs."
}

variable "enable_execution_secret_kms_policy" {
  type        = bool
  default     = false
  description = "Default off. Adds only Secrets Manager-mediated KMS Decrypt to the existing ECS execution role when a CMK is configured."
}

variable "secret_kms_key_arn" {
  type        = string
  default     = ""
  description = "Optional exact same-account, same-region customer managed key ARN. Empty means AWS-managed Secrets Manager encryption."
  validation {
    condition     = var.secret_kms_key_arn == "" || can(regex("^arn:aws:kms:${var.region}:${var.account_id}:key/[0-9a-fA-F-]{36}$", var.secret_kms_key_arn))
    error_message = "CMK ARN must be an exact same-account, same-region key ARN."
  }
}

variable "secret_bindings" {
  type = map(object({
    env_name = string
    kind     = string
    name     = string
  }))
  default     = {}
  description = "Nonsecret physical inventory copied from the metadata-only candidate; no payloads or secret values."
  validation {
    condition = alltrue([for key, item in var.secret_bindings :
      startswith(key, "tls/") ? (
        length(split("/", key)) == 3 && contains(["query", "graph", "vector", "ranking", "synthesis", "verification", "worker"], split("/", key)[1]) &&
        split("/", key)[2] == item.env_name && contains(["tls_server_pkcs12_b64", "tls_server_password", "tls_peer_pkcs12_b64", "tls_peer_password"], item.kind) &&
        item.name == "scholarchain/${var.environment}/${split("/", key)[1]}/${item.env_name}"
        ) : startswith(key, "credential/") ? (
        length(split("/", key)) == 2 && split("/", key)[1] == item.env_name && item.kind == "bearer" &&
        item.name == "scholarchain/${var.environment}/credentials/${item.env_name}"
      ) : false
    ]) && (length(var.secret_bindings) == 0 || (length(var.secret_bindings) >= 29 && length(var.secret_bindings) <= 40 && length(toset([for item in values(var.secret_bindings) : item.name])) == length(var.secret_bindings) && length([for key in keys(var.secret_bindings) : key if startswith(key, "tls/")]) == 28))
    error_message = "Expected 28 exact role TLS names plus 1–12 distinct logical bearer names in the bounded inventory."
  }
}

variable "secret_arns_by_physical_id" {
  type        = map(string)
  default     = {}
  description = "Exact ARN outputs returned by the approved metadata-only apply, keyed by the same physical IDs. Never ARN patterns."
  validation {
    condition = alltrue([for key, arn in var.secret_arns_by_physical_id :
      contains(keys(var.secret_bindings), key) && can(regex("^arn:aws:secretsmanager:${var.region}:${var.account_id}:secret:.+-[A-Za-z0-9]{6}$", arn))
    ]) && (length(var.secret_arns_by_physical_id) == 0 || toset(keys(var.secret_arns_by_physical_id)) == toset(keys(var.secret_bindings)))
    error_message = "Publisher ARNs must be complete returned same-account, same-region secret ARNs with exactly the reviewed physical-ID key set."
  }
}

variable "execution_secret_arns" {
  type        = map(string)
  default     = {}
  description = "Exact role/env ARN aliases injected into the seven application services; each alias must exist in the exact scope consumer matrix."
  validation {
    condition = alltrue([for key, arn in var.execution_secret_arns :
      can(regex("^(query|graph|vector|ranking|synthesis|verification|worker)/SCHOLARCHAIN_[A-Z0-9_]{1,64}$", key)) &&
      contains(values(var.secret_arns_by_physical_id), arn)
    ])
    error_message = "Execution secret aliases must be role-scoped and resolve to exact returned physical ARNs."
  }
}

variable "runtime_scope_json" {
  type        = string
  default     = ""
  description = "Exact canonical V4 scope JSON bytes from the same source/approval binding as the metadata and publication receipts."
}

variable "runtime_scope_sha256" {
  type        = string
  default     = ""
  description = "SHA-256 of the exact UTF-8 runtime_scope_json bytes; binds execution aliases to their declared consumer matrix."
  validation {
    condition     = (var.runtime_scope_json == "" && var.runtime_scope_sha256 == "") || (var.runtime_scope_json != "" && can(regex("^[0-9a-f]{64}$", var.runtime_scope_sha256)) && sha256(var.runtime_scope_json) == var.runtime_scope_sha256)
    error_message = "Scope bytes and their exact SHA-256 must be supplied together and match."
  }
}

locals {
  roles         = toset(["query", "graph", "vector", "ranking", "synthesis", "verification", "worker"])
  runtime_scope = try(jsondecode(var.runtime_scope_json), {})
  scope_logical_alias_rows = flatten([
    for credential in try(local.runtime_scope.logicalCredentials, []) : [
      for consumer in try(credential.consumers, []) : {
        alias     = "${consumer.role}/${consumer.envName}"
        physical  = "credential/${credential.id}"
        secretArn = credential.secretArn
        role      = consumer.role
      } if contains(local.roles, consumer.role)
    ]
  ])
  scope_tls_alias_rows = flatten([
    for role, role_config in try(local.runtime_scope.roles, {}) : [
      for secret in try(role_config.secrets, []) : {
        alias     = "${role}/${secret.envName}"
        physical  = "tls/${role}/${secret.envName}"
        secretArn = secret.secretArn
        role      = role
      }
    ]
  ])
  scope_alias_rows     = concat(local.scope_logical_alias_rows, local.scope_tls_alias_rows)
  scope_alias_arn      = { for row in local.scope_alias_rows : row.alias => row.secretArn }
  scope_alias_physical = { for row in local.scope_alias_rows : row.alias => row.physical }
  execution_scope_matches = (
    var.runtime_scope_json != "" &&
    try(local.runtime_scope.schema, "") == "scholarchain.runtime-secret-scope.v3" &&
    sha256(var.runtime_scope_json) == var.runtime_scope_sha256 &&
    toset(keys(var.execution_secret_arns)) == toset(keys(local.scope_alias_arn)) &&
    alltrue([for alias, arn in var.execution_secret_arns :
      try(local.scope_alias_arn[alias], "") == arn && try(var.secret_arns_by_physical_id[local.scope_alias_physical[alias]], "") == arn
    ])
  )
  role_tls_kinds = {
    for role in local.roles : role => toset([for key, item in var.secret_bindings : item.kind if startswith(key, "tls/") && split("/", key)[1] == role])
  }
  credential_ids = toset([for key in keys(var.secret_bindings) : split("/", key)[1] if startswith(key, "credential/")])
  bindings_complete = (
    toset([for key in keys(var.secret_bindings) : split("/", key)[1] if startswith(key, "tls/")]) == local.roles &&
    length(local.credential_ids) >= 1 && length(local.credential_ids) <= 12 &&
    alltrue([for credential_id in local.credential_ids : can(regex("^[a-z][a-z0-9-]{1,63}$", credential_id))]) &&
    alltrue([for role in local.roles : local.role_tls_kinds[role] == toset(["tls_server_pkcs12_b64", "tls_server_password", "tls_peer_pkcs12_b64", "tls_peer_password"])])
  )
  secret_arn_prefixes = {
    for key, item in var.secret_bindings : key => "arn:aws:secretsmanager:${var.region}:${var.account_id}:secret:${item.name}-"
  }
  planned_name_arn_patterns = [for item in values(var.secret_bindings) : "arn:aws:secretsmanager:${var.region}:${var.account_id}:secret:${item.name}-??????"]
  publisher_ready = (
    var.deployment_role_arn != "" && var.deployment_principal_arn != "" && local.bindings_complete &&
    toset(keys(var.secret_arns_by_physical_id)) == toset(keys(var.secret_bindings)) &&
    alltrue([for key, arn in var.secret_arns_by_physical_id :
      startswith(arn, local.secret_arn_prefixes[key]) && can(regex("^[A-Za-z0-9]{6}$", trimprefix(arn, local.secret_arn_prefixes[key])))
    ])
  )
  execution_secret_roles = toset([for key in keys(var.execution_secret_arns) : split("/", key)[0]])
  execution_secret_bindings_ready = (
    length(var.secret_arns_by_physical_id) == length(var.secret_bindings) &&
    toset(keys(var.secret_arns_by_physical_id)) == toset(keys(var.secret_bindings)) &&
    local.execution_secret_roles == local.roles && length(var.execution_secret_arns) > 0 &&
    local.execution_scope_matches
  )
}

locals {
  metadata_creator_policy_json = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Sid      = "CreateTagAndDescribeOnlyPlannedNames"
      Effect   = "Allow"
      Action   = ["secretsmanager:CreateSecret", "secretsmanager:TagResource", "secretsmanager:DescribeSecret"]
      Resource = local.planned_name_arn_patterns
    }]
  })
  metadata_creator_kms_policy_json = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Sid      = "UseConfiguredKeyOnlyViaSecretsManagerForPlannedNames"
      Effect   = "Allow"
      Action   = ["kms:DescribeKey", "kms:GenerateDataKey", "kms:Decrypt"]
      Resource = [var.secret_kms_key_arn]
      Condition = {
        StringEquals = {
          "kms:ViaService"    = "secretsmanager.${var.region}.amazonaws.com"
          "kms:CallerAccount" = var.account_id
        }
        StringLike = { "kms:EncryptionContext:SecretARN" = local.planned_name_arn_patterns }
      }
    }]
  })
  secret_publisher_policy_json = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Sid      = "DescribePublishAndReadBackExactReturnedArns"
      Effect   = "Allow"
      Action   = ["secretsmanager:DescribeSecret", "secretsmanager:PutSecretValue", "secretsmanager:GetSecretValue"]
      Resource = values(var.secret_arns_by_physical_id)
    }]
  })
  publisher_kms_policy_json = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Sid      = "UseConfiguredKeyOnlyViaSecretsManagerForReturnedArns"
      Effect   = "Allow"
      Action   = ["kms:DescribeKey", "kms:GenerateDataKey", "kms:Decrypt"]
      Resource = [var.secret_kms_key_arn]
      Condition = {
        StringEquals = {
          "kms:ViaService"                  = "secretsmanager.${var.region}.amazonaws.com"
          "kms:CallerAccount"               = var.account_id
          "kms:EncryptionContext:SecretARN" = values(var.secret_arns_by_physical_id)
        }
      }
    }]
  })
  execution_secret_kms_policy_json = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Sid      = "DecryptOnlyConfiguredSecretVersionsViaSecretsManager"
      Effect   = "Allow"
      Action   = ["kms:Decrypt"]
      Resource = [var.secret_kms_key_arn]
      Condition = {
        StringEquals = {
          "kms:ViaService"                  = "secretsmanager.${var.region}.amazonaws.com"
          "kms:CallerAccount"               = var.account_id
          "kms:EncryptionContext:SecretARN" = values(var.execution_secret_arns)
        }
      }
    }]
  })
}

resource "aws_iam_role_policy" "metadata_creator" {
  count  = var.enable_metadata_create_policy ? 1 : 0
  name   = "scholarchain-${var.environment}-secret-metadata-create"
  role   = "${var.project}-${var.environment}-deployment"
  policy = local.metadata_creator_policy_json
  lifecycle {
    precondition {
      condition     = local.bindings_complete && var.deployment_role_arn != "" && var.deployment_principal_arn != ""
      error_message = "Metadata creator policy requires the exact reviewed physical inventory and existing scoped deployment role/principal bindings."
    }
  }
}

resource "aws_iam_role_policy" "metadata_creator_kms" {
  count  = var.enable_metadata_create_policy && var.secret_kms_key_arn != "" ? 1 : 0
  name   = "scholarchain-${var.environment}-metadata-cmk-use"
  role   = "${var.project}-${var.environment}-deployment"
  policy = local.metadata_creator_kms_policy_json
  lifecycle {
    precondition {
      condition     = local.bindings_complete && var.deployment_role_arn != "" && var.deployment_principal_arn != ""
      error_message = "Metadata CMK policy requires the exact reviewed physical inventory and existing scoped deployment role/principal bindings."
    }
  }
}

resource "aws_iam_role_policy" "secret_publisher" {
  count  = var.enable_secret_publisher_policy ? 1 : 0
  name   = "scholarchain-${var.environment}-secret-publish-readback"
  role   = "${var.project}-${var.environment}-deployment"
  policy = local.secret_publisher_policy_json
  lifecycle {
    precondition {
      condition     = local.publisher_ready
      error_message = "Secret publisher policy requires the exact metadata output ARNs and existing reviewed deployment role/canonical principal; name patterns are not accepted here."
    }
  }
}

resource "aws_iam_role_policy" "publisher_kms" {
  count  = var.enable_secret_publisher_policy && var.secret_kms_key_arn != "" ? 1 : 0
  name   = "scholarchain-${var.environment}-publisher-cmk-use"
  role   = "${var.project}-${var.environment}-deployment"
  policy = local.publisher_kms_policy_json
  lifecycle {
    precondition {
      condition     = local.publisher_ready
      error_message = "Publisher CMK policy requires exact returned secret ARNs and the reviewed scoped deployment role/principal."
    }
  }
}

resource "aws_iam_role_policy" "execution_secret_cmk" {
  count  = var.enable_execution_secret_kms_policy && var.secret_kms_key_arn != "" ? 1 : 0
  name   = "scholarchain-${var.environment}-execution-secret-cmk-read"
  role   = "${var.project}-${var.environment}-ecs-execution"
  policy = local.execution_secret_kms_policy_json
  lifecycle {
    precondition {
      condition     = local.execution_secret_bindings_ready
      error_message = "Execution-role CMK decrypt requires exact returned ARNs whose role/env aliases exactly match application consumers in the bound runtime scope."
    }
  }
}

output "candidate_policy_role_arns" {
  value = {
    deployment = var.deployment_role_arn == "" ? null : var.deployment_role_arn
    execution  = var.execution_role_arn == "" ? null : var.execution_role_arn
  }
}
