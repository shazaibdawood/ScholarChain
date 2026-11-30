locals {
  name = "${var.project}-${var.environment}"
  tags = {
    Project     = var.project
    Course      = "CS441"
    Environment = var.environment
    Owner       = "scholarchain"
    GitSHA      = var.git_sha
    CostCenter  = "course-project"
    Expires     = "human-managed"
  }
  azs   = toset(var.azs)
  zones = toset(["raw", "curated", "graph", "semantic-context", "reports", "logs", "artifacts"])
  vector_indexes = toset([
    "researcher-profile-v1", "collaboration-community-v1", "paper-abstract-v1",
    "collaboration-path-v1", "topic-institution-summary-v1"
  ])
  dynamo = {
    RunLedger        = { hash = "run_id", range = "record_type#record_id", ttl = false }
    EntityLinkCache  = { hash = "source_id", range = "policy_version#target_id", ttl = false }
    QuerySession     = { hash = "session_id", range = "event_time#event_id", ttl = true }
    EvidenceBundle   = { hash = "bundle_id", range = "version#evidence_id", ttl = false }
    ArtifactRegistry = { hash = "artifact_id", range = "version#run_id", ttl = false }
  }
  persistent               = contains(["course", "persistent"], var.environment)
  native_bedrock_embedding = var.enable_runtime_services && var.runtime_embedding_profile == "bedrock-titan-v2-512"
  legacy_model_identity = {
    artifactSha256   = "6fd5d72fe4589f189f8ebc006442dbb529bb7ce38f8082112682524616046452"
    chunkerVersion   = "unicode-utf8-codepoint-v1"
    dimension        = 384
    inputLimitTokens = 256
    licenseId        = "Apache-2.0"
    modelId          = "sentence-transformers/all-MiniLM-L6-v2"
    normalization    = "l2"
    pooling          = "attention-mask-mean"
    provider         = "onnxruntime-cpu"
    revision         = "1110a243fdf4706b3f48f1d95db1a4f5529b4d41"
    settingsHash     = "1f6e0b43457af0de62578e61de51d87cb7cee0a98d47ed074e5b7f375691ab7e"
    templateVersion  = "phase8-template-v1"
  }
  native_model_identity = {
    artifactKind     = "descriptor"
    artifactSha256   = "32b4614118e3cde71ee68b9bbf4f77e6f6ef9f5ab6a1d9a3df00f8a3ecbc427f"
    chunkerVersion   = "unicode-utf8-codepoint-v1"
    dimension        = 512
    inputLimitTokens = 8192
    licenseId        = "aws-bedrock-provider-managed"
    modelId          = "amazon.titan-embed-text-v2:0"
    normalization    = "l2"
    pooling          = "provider-titan-v2"
    provider         = "amazon-bedrock"
    revision         = "provider-managed"
    settingsHash     = "32b4614118e3cde71ee68b9bbf4f77e6f6ef9f5ab6a1d9a3df00f8a3ecbc427f"
    templateVersion  = "phase8-template-v1"
  }
  model_identity         = jsondecode(local.native_bedrock_embedding ? jsonencode(local.native_model_identity) : jsonencode(local.legacy_model_identity))
  model_version          = local.native_bedrock_embedding ? sha256(jsonencode(local.native_model_identity)) : sha256(jsonencode(local.legacy_model_identity))
  expected_model_version = local.native_bedrock_embedding ? "c40e707737663e4456f6ee04473076665dc7a52d9363f3733d5a89cd9bd6f3e6" : "f56dae01210b8de3a6b78bd2e0e645635c5c2ab8f2728aceb57dc81ba6da6712"

  model_identity_tag = local.native_bedrock_embedding ? "amazon-bedrock:amazon.titan-embed-text-v2:0@provider-managed:descriptor" : "onnxruntime-cpu:sentence-transformers/all-MiniLM-L6-v2@1110a243fdf4706b3f48f1d95db1a4f5529b4d41"

  # Foundation index schema is explicitly selectable independently of runtime activation.
  # Its legacy branch is pinned to the legacy model identity even when runtime locals differ.
  foundation_vector_identity = var.foundation_vector_profile == "bedrock-titan-v2-512" ? {
    artifactKind     = "descriptor"
    artifactSha256   = "32b4614118e3cde71ee68b9bbf4f77e6f6ef9f5ab6a1d9a3df00f8a3ecbc427f"
    chunkerVersion   = "unicode-utf8-codepoint-v1"
    dimension        = 512
    inputLimitTokens = 8192
    licenseId        = "aws-bedrock-provider-managed"
    modelId          = "amazon.titan-embed-text-v2:0"
    normalization    = "l2"
    pooling          = "provider-titan-v2"
    provider         = "amazon-bedrock"
    region           = var.region
    revision         = "provider-managed"
    settingsHash     = "32b4614118e3cde71ee68b9bbf4f77e6f6ef9f5ab6a1d9a3df00f8a3ecbc427f"
    templateVersion  = "phase8-template-v1"
    modelVersion = sha256(jsonencode({
      artifactKind     = "descriptor"
      artifactSha256   = "32b4614118e3cde71ee68b9bbf4f77e6f6ef9f5ab6a1d9a3df00f8a3ecbc427f"
      chunkerVersion   = "unicode-utf8-codepoint-v1"
      dimension        = 512
      inputLimitTokens = 8192
      licenseId        = "aws-bedrock-provider-managed"
      modelId          = "amazon.titan-embed-text-v2:0"
      normalization    = "l2"
      pooling          = "provider-titan-v2"
      provider         = "amazon-bedrock"
      revision         = "provider-managed"
      settingsHash     = "32b4614118e3cde71ee68b9bbf4f77e6f6ef9f5ab6a1d9a3df00f8a3ecbc427f"
      templateVersion  = "phase8-template-v1"
    }))
    modelIdentity = "amazon-bedrock:amazon.titan-embed-text-v2:0@provider-managed:descriptor"
    } : {
    artifactKind     = "weights"
    artifactSha256   = local.legacy_model_identity.artifactSha256
    chunkerVersion   = local.legacy_model_identity.chunkerVersion
    dimension        = local.legacy_model_identity.dimension
    inputLimitTokens = local.legacy_model_identity.inputLimitTokens
    licenseId        = local.legacy_model_identity.licenseId
    modelId          = local.legacy_model_identity.modelId
    normalization    = local.legacy_model_identity.normalization
    pooling          = local.legacy_model_identity.pooling
    provider         = local.legacy_model_identity.provider
    region           = "local"
    revision         = local.legacy_model_identity.revision
    settingsHash     = local.legacy_model_identity.settingsHash
    templateVersion  = local.legacy_model_identity.templateVersion
    modelVersion     = "f56dae01210b8de3a6b78bd2e0e645635c5c2ab8f2728aceb57dc81ba6da6712"
    modelIdentity    = "onnxruntime-cpu:sentence-transformers/all-MiniLM-L6-v2@1110a243fdf4706b3f48f1d95db1a4f5529b4d41"
  }
  foundation_vector_dimension              = local.foundation_vector_identity.dimension
  expected_foundation_vector_model_version = var.foundation_vector_profile == "bedrock-titan-v2-512" ? "c40e707737663e4456f6ee04473076665dc7a52d9363f3733d5a89cd9bd6f3e6" : "f56dae01210b8de3a6b78bd2e0e645635c5c2ab8f2728aceb57dc81ba6da6712"

  lake_prefixes = {
    raw              = ["raw/source-snapshots/", "raw/manifests/"]
    curated          = ["curated/normalized/", "curated/rejected/", "curated/manifests/"]
    graph            = ["graph/neptune-load/", "graph/neptune-load-manifests/", "graph/exports/"]
    semantic-context = ["semantic-context/text/", "semantic-context/manifests/"]
    reports          = ["reports/"]
    logs             = ["logs/"]
    artifacts        = ["artifacts/", "intermediate/"]
  }
  readiness = [
    "No accepted production service executable or non-loopback service configuration exists.",
    "Cloud graph/vector composition, authenticated ingress, and production health endpoints are not implemented.",
    "No accepted production generation provider or worker/idempotency adapter exists."
  ]
}

output "logical_table_names" {
  value = { for k, t in aws_dynamodb_table.records : k => t.name }
}

output "logical_table_arns" {
  value = { for k, t in aws_dynamodb_table.records : k => t.arn }
}

output "bucket_zone_names" {
  value = { for k, b in aws_s3_bucket.lake : k => b.bucket }
}

output "lake_prefix_contract" {
  value = { for zone, prefixes in local.lake_prefixes : zone => {
    bucket   = aws_s3_bucket.lake[zone].bucket
    prefixes = prefixes
  } }
}

output "vector_index_arns" {
  value = { for k, index in aws_s3vectors_index.semantic : k => index.index_arn }
}

output "semantic_model_version" {
  value = local.foundation_vector_identity.modelVersion
}

output "vector_index_names" {
  value = sort(tolist(local.vector_indexes))
}

output "readiness_blockers" {
  value = local.readiness
}
module "runtime_secret_metadata" {
  source = "./modules/secret-metadata"

  enable_secret_metadata = var.enable_secret_metadata
  environment            = var.environment
  account_id             = var.account_id
  region                 = var.region
  secret_kms_key_arn     = var.runtime_secret_kms_key_arn
  secret_bindings        = var.runtime_secret_physical_bindings
}

output "runtime_secret_arns_by_physical_id" {
  description = "Real returned metadata ARNs only; no secret values or VersionIds."
  value       = module.runtime_secret_metadata.secret_arns_by_physical_id
}

module "runtime_secret_bootstrap_iam" {
  source = "./modules/secret-bootstrap-iam"

  account_id                         = var.account_id
  region                             = var.region
  environment                        = var.environment
  project                            = var.project
  deployment_role_arn                = var.deployment_principal_arn == "" ? "" : aws_iam_role.deployment[0].arn
  deployment_principal_arn           = var.deployment_principal_arn
  execution_role_arn                 = aws_iam_role.execution.arn
  enable_metadata_create_policy      = var.enable_secret_metadata
  enable_secret_publisher_policy     = var.enable_secret_publisher_policy
  enable_execution_secret_kms_policy = var.enable_execution_secret_kms_policy
  secret_kms_key_arn                 = var.runtime_secret_kms_key_arn
  secret_bindings                    = var.runtime_secret_physical_bindings
  secret_arns_by_physical_id         = module.runtime_secret_metadata.secret_arns_by_physical_id
  execution_secret_arns              = var.enable_execution_secret_kms_policy ? var.secret_arns : {}
  runtime_scope_json                 = var.runtime_secret_scope_json
  runtime_scope_sha256               = var.runtime_secret_scope_sha256
}


