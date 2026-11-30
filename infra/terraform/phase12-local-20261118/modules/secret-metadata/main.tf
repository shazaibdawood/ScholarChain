terraform {
  required_version = ">= 1.17.0, < 2.0.0"
  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 6.73.0"
    }
  }
}

variable "enable_secret_metadata" {
  description = "Default-off metadata-only Secret Manager creation. No secret version/value is created here."
  type        = bool
  default     = false
}

variable "environment" {
  type    = string
  default = ""
  validation {
    condition     = var.environment == "" || can(regex("^[a-z0-9][a-z0-9-]{0,31}$", var.environment))
    error_message = "Environment must be a short lowercase deployment label."
  }
}

variable "account_id" {
  type    = string
  default = ""
  validation {
    condition     = var.account_id == "" || can(regex("^[0-9]{12}$", var.account_id))
    error_message = "Account binding must be a 12 digit account ID."
  }
}

variable "region" {
  type    = string
  default = ""
  validation {
    condition     = var.region == "" || can(regex("^[a-z]{2}(?:-gov)?-[a-z]+-[0-9]$", var.region))
    error_message = "Region binding must be an explicit AWS region."
  }
}

variable "secret_kms_key_arn" {
  description = "Optional exact customer managed key ARN; empty selects AWS managed Secrets Manager encryption."
  type        = string
  default     = ""
  validation {
    condition     = var.secret_kms_key_arn == "" || can(regex("^arn:aws:kms:${var.region}:${var.account_id}:key/[0-9a-fA-F-]{36}$", var.secret_kms_key_arn))
    error_message = "Secret KMS binding must be an exact same-account, same-region key ARN."
  }
}

variable "secret_bindings" {
  description = "Nonsecret physical secret inventory keyed by tls/<role>/<env> or credential/<logical-id>; aliases are represented by credential consumers in the separate approved scope, never duplicate metadata resources."
  type = map(object({
    env_name = string
    kind     = string
    name     = string
  }))
  default = {}
  validation {
    condition = alltrue([for key, item in var.secret_bindings :
      contains(["tls_server_pkcs12_b64", "tls_server_password", "tls_peer_pkcs12_b64", "tls_peer_password", "bearer"], item.kind) &&
      (startswith(key, "tls/") ? (
        length(split("/", key)) == 3 && contains(["query", "graph", "vector", "ranking", "synthesis", "verification", "worker"], split("/", key)[1]) &&
        split("/", key)[2] == item.env_name && can(regex("^SCHOLARCHAIN_[A-Z0-9_]{1,64}$", item.env_name)) && item.kind != "bearer" &&
        item.name == "scholarchain/${var.environment}/${split("/", key)[1]}/${item.env_name}"
        ) : startswith(key, "credential/") ? (
        length(split("/", key)) == 2 && split("/", key)[1] == item.env_name && can(regex("^[a-z][a-z0-9-]{1,63}$", item.env_name)) && item.kind == "bearer" &&
        item.name == "scholarchain/${var.environment}/credentials/${item.env_name}"
      ) : false)
    ]) && length(var.secret_bindings) <= 40
    error_message = "Metadata bindings must be unique physical TLS role/env objects or logical credential objects with exact derived names; no values or aliases become duplicate resources."
  }
}

locals {
  bootstrap_roles = toset(["query", "graph", "vector", "ranking", "synthesis", "verification", "worker"])
  binding_roles   = toset([for key in keys(var.secret_bindings) : split("/", key)[1] if startswith(key, "tls/")])
  role_kinds = {
    for role in local.bootstrap_roles : role => toset([for key, item in var.secret_bindings : item.kind if startswith(key, "tls/") && split("/", key)[1] == role])
  }
  tls_kinds      = toset(["tls_server_pkcs12_b64", "tls_server_password", "tls_peer_pkcs12_b64", "tls_peer_password"])
  credential_ids = toset([for key in keys(var.secret_bindings) : split("/", key)[1] if startswith(key, "credential/")])
}

resource "aws_secretsmanager_secret" "metadata" {
  for_each                = var.enable_secret_metadata ? var.secret_bindings : {}
  name                    = each.value.name
  kms_key_id              = var.secret_kms_key_arn == "" ? null : var.secret_kms_key_arn
  recovery_window_in_days = 30
  tags = {
    Application = "scholarchain"
    Environment = var.environment
    Role        = startswith(each.key, "tls/") ? split("/", each.key)[1] : "credentials"
    Material    = each.value.kind
    ManagedBy   = "terraform"
  }
  lifecycle {
    prevent_destroy = true
    precondition {
      condition = (
        var.enable_secret_metadata && var.environment != "" && var.account_id != "" && var.region != "" &&
        local.binding_roles == local.bootstrap_roles && contains(local.credential_ids, "private-operator") &&
        alltrue([for role in local.bootstrap_roles :
          length(setsubtract(local.tls_kinds, local.role_kinds[role])) == 0 &&
          length([for key, item in var.secret_bindings : item if startswith(key, "tls/") && split("/", key)[1] == role]) == 4
        ])
      )
      error_message = "Metadata creation requires exact account/region/environment, all seven TLS binding sets, and a distinct private-operator credential. Bearer credential cardinality is the unique logical-principal count, not the role/env alias count."
    }
  }
}

output "secret_arns_by_physical_id" {
  description = "Metadata-only physical ARN map. Consumers alias one logical credential ARN from the approved scope; no values or versions are produced."
  value       = { for key, secret in aws_secretsmanager_secret.metadata : key => secret.arn }
}
