locals {
  runtime_roles                = toset(["query", "graph", "vector", "ranking", "synthesis", "verification", "worker"])
  runtime_services             = toset(["query", "graph", "vector", "ranking", "synthesis", "verification", "worker"])
  expected_embedding_model_arn = "arn:${data.aws_partition.current.partition}:bedrock:${var.region}::foundation-model/amazon.titan-embed-text-v2:0"
  native_embedding_policy_roles = var.enable_runtime_services && local.native_bedrock_embedding ? toset(concat(
    ["vector"],
    try(jsondecode(var.production_config_json_by_role["worker"]).scholarchain.production.runtime.enableSemanticChunkIngestion, false) ? ["worker"] : []
  )) : toset([])
  runtime_secret_scope   = try(jsondecode(var.runtime_secret_scope_json), {})
  runtime_secret_receipt = try(jsondecode(var.runtime_secret_readiness_receipt_json), {})
  runtime_secret_records = try(local.runtime_secret_receipt.records, [])
  runtime_expected_sans  = { for role in local.runtime_roles : role => "${role}.scholarchain.internal" }
  runtime_secret_receipt_ready = (
    var.runtime_secret_scope_json != "" && var.runtime_secret_readiness_receipt_json != "" &&
    var.runtime_secret_scope_sha256 != "" && var.runtime_secret_scope_sha256 == var.approved_runtime_secret_scope_sha256 &&
    sha256(var.runtime_secret_scope_json) == var.runtime_secret_scope_sha256 &&
    var.runtime_secret_readiness_receipt_sha256 != "" &&
    var.runtime_secret_readiness_receipt_sha256 == var.approved_runtime_secret_readiness_receipt_sha256 &&
    sha256(var.runtime_secret_readiness_receipt_json) == var.runtime_secret_readiness_receipt_sha256 &&
    try(local.runtime_secret_scope.schema == "scholarchain.runtime-secret-scope.v3" &&
      local.runtime_secret_scope.accountId == var.account_id && local.runtime_secret_scope.region == var.region &&
      local.runtime_secret_scope.cloudMapNamespace == "scholarchain.internal" &&
      local.runtime_secret_scope.applicationGitSha == var.runtime_application_revision &&
      local.runtime_secret_scope.applicationSourceSha256 == var.runtime_application_source_sha256 &&
      local.runtime_secret_scope.applicationArtifactSha256 == var.runtime_application_artifact_sha256 &&
      local.runtime_secret_scope.runtimeSourceSha256 == var.runtime_source_sha256 &&
      local.runtime_secret_scope.runtimeImageDigest == var.runtime_image_digest &&
      local.runtime_secret_scope.privateOperatorSourceSha256 == var.private_operator_source_sha256 &&
      local.runtime_secret_scope.privateOperatorImageDigest == "sha256:${var.private_operator_image_index_digest}" &&
      toset(keys(local.runtime_secret_scope.roles)) == local.runtime_roles &&
      toset(keys(local.runtime_secret_scope.roleConfigBindings)) == local.runtime_roles &&
      alltrue([for role in local.runtime_roles : try(
        local.runtime_secret_scope.roleConfigBindings[role].tlsConfigCanonicalJson == jsonencode({ for field in ["serverKeyStoreBase64EnvironmentName", "serverPasswordEnvironmentName", "peerTrustStoreBase64EnvironmentName", "peerTrustPasswordEnvironmentName"] : field => jsondecode(var.production_config_json_by_role[role]).scholarchain.production.runtime.tls[field] }) &&
        local.runtime_secret_scope.roleConfigBindings[role].tlsConfigSha256 == sha256(jsonencode({ for field in ["serverKeyStoreBase64EnvironmentName", "serverPasswordEnvironmentName", "peerTrustStoreBase64EnvironmentName", "peerTrustPasswordEnvironmentName"] : field => jsondecode(var.production_config_json_by_role[role]).scholarchain.production.runtime.tls[field] })),
        false
      )]) &&
      alltrue([for role in local.runtime_roles : local.runtime_secret_scope.roles[role].cloudMapHost == local.runtime_expected_sans[role]]) &&
      local.runtime_secret_receipt.schema == "scholarchain.runtime-secret-readback-receipt.v2" &&
      local.runtime_secret_receipt.status == "PUBLISHED_READBACK_VERIFIED" &&
      local.runtime_secret_receipt.accountId == var.account_id && local.runtime_secret_receipt.region == var.region &&
      local.runtime_secret_receipt.scopeSha256 == var.runtime_secret_scope_sha256 &&
      local.runtime_secret_receipt.applicationSourceSha256 == var.runtime_application_source_sha256 &&
      local.runtime_secret_receipt.runtimeSourceSha256 == var.runtime_source_sha256 &&
      local.runtime_secret_receipt.applicationGitSha == var.runtime_application_revision &&
      local.runtime_secret_receipt.applicationArtifactSha256 == var.runtime_application_artifact_sha256 &&
      local.runtime_secret_receipt.runtimeImageDigest == var.runtime_image_digest &&
      local.runtime_secret_receipt.privateOperatorSourceSha256 == var.private_operator_source_sha256 &&
      local.runtime_secret_receipt.privateOperatorImageDigest == "sha256:${var.private_operator_image_index_digest}" &&
      local.runtime_secret_receipt.cloudMapNamespace == "scholarchain.internal" &&
      local.runtime_secret_receipt.certificateSans == local.runtime_expected_sans &&
      local.runtime_secret_receipt.publisherIdentity.canonicalRoleArn == "arn:aws:iam::${var.account_id}:role/scholarchain-${var.environment}-deployment" &&
      local.runtime_secret_receipt.publisherIdentity.callerArnPattern == "arn:aws:sts::${var.account_id}:assumed-role/scholarchain-${var.environment}-deployment/<session-redacted>" &&
      can(regex("^[0-9a-f]{64}$", local.runtime_secret_receipt.publisherIdentity.callerArnSha256)) &&
    true, false) &&
    (length(var.runtime_configuration_sha256_by_role) == 0 || toset(keys(var.runtime_configuration_sha256_by_role)) == local.runtime_roles) &&
    toset(keys(var.production_config_json_by_role)) == local.runtime_roles &&
    length(toset(concat(values(var.secret_arns), [var.private_operator_auth_secret_arn]))) <= 40 &&
    alltrue([for role in local.runtime_roles : try(
      (length(var.runtime_configuration_sha256_by_role) == 0 || sha256(var.production_config_json_by_role[role]) == var.runtime_configuration_sha256_by_role[role]) &&
      jsondecode(var.production_config_json_by_role[role]).scholarchain.production.runtime.applicationSourceRevision == local.runtime_secret_scope.applicationGitSha &&
      jsondecode(var.production_config_json_by_role[role]).scholarchain.production.runtime.applicationCandidateContentSha256 == local.runtime_secret_scope.applicationSourceSha256 &&
      jsondecode(var.production_config_json_by_role[role]).scholarchain.production.runtime.applicationArtifactSha256 == local.runtime_secret_scope.applicationArtifactSha256 &&
      alltrue([for binding in [
        { kind = "tls_server_pkcs12_b64", envName = jsondecode(var.production_config_json_by_role[role]).scholarchain.production.runtime.tls.serverKeyStoreBase64EnvironmentName },
        { kind = "tls_server_password", envName = jsondecode(var.production_config_json_by_role[role]).scholarchain.production.runtime.tls.serverPasswordEnvironmentName },
        { kind = "tls_peer_pkcs12_b64", envName = jsondecode(var.production_config_json_by_role[role]).scholarchain.production.runtime.tls.peerTrustStoreBase64EnvironmentName },
        { kind = "tls_peer_password", envName = jsondecode(var.production_config_json_by_role[role]).scholarchain.production.runtime.tls.peerTrustPasswordEnvironmentName }
      ] : anytrue([for scoped in local.runtime_secret_scope.roles[role].secrets : scoped.kind == binding.kind && scoped.envName == binding.envName && scoped.secretArn == var.secret_arns["${role}/${binding.envName}"]])]),
      false
    )]) &&
    toset(keys(var.runtime_secret_version_ids_by_role_env)) == toset(keys(var.secret_arns)) &&
    alltrue([for key, arn in var.secret_arns : try(
      (anytrue([for binding in local.runtime_secret_scope.roles[split("/", key)[0]].secrets : binding.envName == split("/", key)[1] && binding.secretArn == arn]) ||
      anytrue(flatten([for credential in local.runtime_secret_scope.logicalCredentials : [for consumer in credential.consumers : consumer.role == split("/", key)[0] && consumer.envName == split("/", key)[1] && credential.secretArn == arn]]))) &&
      anytrue([for row in local.runtime_secret_records : row.secretArn == arn &&
        row.versionId == var.runtime_secret_version_ids_by_role_env[key] &&
        row.ecsValueFrom == "${arn}:::${var.runtime_secret_version_ids_by_role_env[key]}" &&
        row.versionStages == ["AWSCURRENT"] &&
      anytrue([for consumer in row.consumerRefs : "${consumer.role}/${consumer.envName}" == key])]), false
    )]) &&
    var.private_operator_auth_secret_arn != "" && var.private_operator_secret_version_id != "" &&
    anytrue([for row in local.runtime_secret_records : row.secretArn == var.private_operator_auth_secret_arn &&
      row.versionId == var.private_operator_secret_version_id &&
      row.ecsValueFrom == "${var.private_operator_auth_secret_arn}:::${var.private_operator_secret_version_id}" &&
      row.versionStages == ["AWSCURRENT"] && row.logicalCredentialId == "private-operator" &&
    anytrue([for consumer in row.consumerRefs : consumer.role == "private_operator" && consumer.envName == var.private_operator_token_environment_name])])
  )
  runtime_task_arns     = [for role in local.runtime_roles : aws_iam_role.task[role].arn]
  execution_source_arn  = "arn:${data.aws_partition.current.partition}:ecs:${var.region}:${var.account_id}:*"
  neptune_dataplane_arn = var.enable_neptune ? "arn:${data.aws_partition.current.partition}:neptune-db:${var.region}:${var.account_id}:${aws_neptune_cluster.main[0].cluster_resource_id}/*" : ""
  runtime_activation_configuration_ready = (
    var.enable_runtime_services &&
    local.native_bedrock_embedding && var.runtime_embedding_profile == "bedrock-titan-v2-512" &&
    var.region == "us-east-2" &&
    length(var.approved_embedding_model_arns_by_role.vector) == 1 && contains(var.approved_embedding_model_arns_by_role.vector, local.expected_embedding_model_arn) &&
    (!try(jsondecode(var.production_config_json_by_role["worker"]).scholarchain.production.runtime.enableSemanticChunkIngestion, false) || length(var.approved_embedding_model_arns_by_role.worker) == 1 && contains(var.approved_embedding_model_arns_by_role.worker, local.expected_embedding_model_arn)) &&
    var.runtime_image_digest != "" && var.runtime_application_revision != "" &&
    var.runtime_min_capacity <= var.runtime_desired_count && var.runtime_desired_count <= var.runtime_max_capacity &&
    var.runtime_min_capacity <= var.runtime_max_capacity &&
    var.enable_interface_endpoints && var.enable_bedrock_endpoint && var.enable_bedrock_runtime_endpoint &&
    var.enable_states_endpoint && !var.enable_nat && var.enable_neptune &&
    length(var.command_by_role) == 0 &&
    toset(keys(var.production_config_json_by_role)) == local.runtime_roles &&
    alltrue([for config in values(var.production_config_json_by_role) : try(
      jsondecode(config).scholarchain.production.runtime.applicationSourceKind == "COMMITTED" &&
      jsondecode(config).scholarchain.production.runtime.applicationSourceRevision == var.runtime_application_revision,
      false
    )]) && var.worker_state_machine_arn != "" && var.worker_execution_name_prefix == "job-"
  )
}

data "aws_partition" "current" {}

resource "aws_cloudwatch_log_group" "app" {
  for_each          = toset(["query", "graph", "vector", "ranking", "synthesis", "verification", "worker", "workflow", "emr"])
  name              = "/scholarchain/${var.environment}/${each.key}"
  retention_in_days = var.log_retention_days
  kms_key_id        = aws_kms_key.data.arn
  tags              = local.tags
}

# The workflow service principal has its own role. Seven ECS algorithms retain
# independent task roles even though production entrypoints are not yet available.
resource "aws_iam_role" "task" {
  # workflow.tf already consumes task["workflow"] for the Step Functions role.
  # It is a distinct service-trust role, not an eighth ECS task role.
  for_each = setunion(local.runtime_roles, toset(["workflow"]))
  name     = "${local.name}-${each.key}"
  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Principal = { Service = each.key == "workflow" ? "states.amazonaws.com" : "ecs-tasks.amazonaws.com" }
      Action    = "sts:AssumeRole"
      Condition = { StringEquals = { "aws:SourceAccount" = var.account_id }, ArnLike = { "aws:SourceArn" = each.key == "workflow" ? "arn:${data.aws_partition.current.partition}:states:${var.region}:${var.account_id}:stateMachine:${local.name}-*" : local.execution_source_arn } }
    }]
  })
  tags = local.tags
}

resource "aws_iam_role" "execution" {
  name = "${local.name}-ecs-execution"
  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Principal = { Service = "ecs-tasks.amazonaws.com" }
      Action    = "sts:AssumeRole"
      Condition = { StringEquals = { "aws:SourceAccount" = var.account_id }, ArnLike = { "aws:SourceArn" = local.execution_source_arn } }
    }]
  })
  tags = local.tags
}

resource "aws_iam_role_policy" "execution" {
  name = "${local.name}-pull-log-secrets"
  role = aws_iam_role.execution.id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = concat([
      { Effect = "Allow", Action = ["ecr:GetAuthorizationToken"], Resource = "*" },
      { Effect = "Allow", Action = ["ecr:BatchCheckLayerAvailability", "ecr:GetDownloadUrlForLayer", "ecr:BatchGetImage"], Resource = [for r in aws_ecr_repository.app : r.arn] },
      { Effect = "Allow", Action = ["logs:CreateLogStream", "logs:PutLogEvents"], Resource = [for name in local.runtime_services : "${aws_cloudwatch_log_group.app[name].arn}:*"] },
      { Effect = "Allow", Action = ["kms:Decrypt"], Resource = [aws_kms_key.data.arn] }
    ], !var.enable_runtime_services || length(values(var.secret_arns)) == 0 ? [] : [{ Effect = "Allow", Action = ["secretsmanager:GetSecretValue"], Resource = values(var.secret_arns) }])
  })
  lifecycle {
    precondition {
      condition     = alltrue([for arn in values(var.secret_arns) : can(regex("^arn:[^:]+:secretsmanager:${var.region}:${var.account_id}:secret:[A-Za-z0-9/_+=.@-]+$", arn))])
      error_message = "secret_arns values must be complete Secrets Manager ARNs in this account and region, never secret values."
    }
  }
}

resource "aws_iam_role_policy" "graph_reader" {
  count  = var.enable_neptune ? 1 : 0
  name   = "${local.name}-neptune-query-read"
  role   = aws_iam_role.task["graph"].id
  policy = jsonencode({ Version = "2012-10-17", Statement = [{ Effect = "Allow", Action = ["neptune-db:ReadDataViaQuery"], Resource = [local.neptune_dataplane_arn] }, { Effect = "Allow", Action = ["dynamodb:GetItem"], Resource = [aws_dynamodb_table.records["QuerySession"].arn] }] })
}

resource "aws_iam_role_policy" "vector_reader" {
  name = "${local.name}-vector-read"
  role = aws_iam_role.task["vector"].id
  policy = length(var.runtime_text_object_arns) == 0 ? jsonencode({ Version = "2012-10-17", Statement = [
    { Effect = "Allow", Action = ["s3vectors:QueryVectors", "s3vectors:GetVectors"], Resource = [for i in aws_s3vectors_index.semantic : i.index_arn] },
    { Effect = "Allow", Action = ["dynamodb:GetItem", "dynamodb:PutItem"], Resource = [aws_dynamodb_table.records["ArtifactRegistry"].arn] },
    { Effect = "Allow", Action = ["dynamodb:GetItem"], Resource = [aws_dynamodb_table.records["QuerySession"].arn] }
    ] }) : jsonencode({ Version = "2012-10-17", Statement = [
    { Effect = "Allow", Action = ["s3vectors:QueryVectors", "s3vectors:GetVectors"], Resource = [for i in aws_s3vectors_index.semantic : i.index_arn] },
    { Effect = "Allow", Action = ["s3:GetObjectVersion"], Resource = var.runtime_text_object_arns },
    { Effect = "Allow", Action = ["kms:Decrypt"], Resource = [aws_kms_key.data.arn], Condition = { StringEquals = { "kms:ViaService" = "s3.${var.region}.amazonaws.com", "kms:CallerAccount" = var.account_id, "kms:EncryptionContext:aws:s3:arn" = aws_s3_bucket.lake["reports"].arn } } },
    { Effect = "Allow", Action = ["dynamodb:GetItem", "dynamodb:PutItem"], Resource = [aws_dynamodb_table.records["ArtifactRegistry"].arn] },
    { Effect = "Allow", Action = ["dynamodb:GetItem"], Resource = [aws_dynamodb_table.records["QuerySession"].arn] }
  ] })
}

resource "aws_iam_role" "neptune_s3_loader" {
  name = "${local.name}-neptune-s3-loader"
  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Principal = { Service = "rds.amazonaws.com" }
      Action    = "sts:AssumeRole"
      Condition = { StringEquals = { "aws:SourceAccount" = var.account_id } }
    }]
  })
  tags = local.tags
}

resource "aws_iam_role_policy" "neptune_s3_loader" {
  name = "${local.name}-source-read"
  role = aws_iam_role.neptune_s3_loader.id
  policy = jsonencode({ Version = "2012-10-17", Statement = concat([
    { Effect = "Allow", Action = ["s3:ListBucket"], Resource = [aws_s3_bucket.lake["graph"].arn], Condition = { StringLike = { "s3:prefix" = concat(["graph/neptune-load/"], [for prefix in var.sealed_graph_source_prefixes : "${prefix}*"]) } } },
    { Effect = "Allow", Action = ["kms:Decrypt"], Resource = [aws_kms_key.data.arn] }
  ], length(var.sealed_graph_source_prefixes) == 0 ? [] : [{ Effect = "Allow", Action = ["s3:GetObject", "s3:GetObjectVersion"], Resource = [for prefix in var.sealed_graph_source_prefixes : "${aws_s3_bucket.lake["graph"].arn}/${prefix}*"] }]) })
}

resource "aws_iam_role" "neptune_loader_caller" {
  name = "${local.name}-neptune-loader-caller"
  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Principal = { Service = "ecs-tasks.amazonaws.com" }
      Action    = "sts:AssumeRole"
      Condition = { StringEquals = { "aws:SourceAccount" = var.account_id }, ArnLike = { "aws:SourceArn" = local.execution_source_arn } }
    }]
  })
  tags = local.tags
}

resource "aws_iam_role_policy" "neptune_loader_caller" {
  count = var.enable_neptune ? 1 : 0
  name  = "${local.name}-loader-submit"
  role  = aws_iam_role.neptune_loader_caller.id
  policy = jsonencode({ Version = "2012-10-17", Statement = concat([
    { Effect = "Allow", Action = ["neptune-db:StartLoaderJob", "neptune-db:GetLoaderJobStatus", "neptune-db:GetLoaderJobsStatus"], Resource = [local.neptune_dataplane_arn] },
    { Effect = "Allow", Action = ["iam:PassRole"], Resource = [aws_iam_role.neptune_s3_loader.arn], Condition = { StringEquals = { "iam:PassedToService" = "rds.amazonaws.com" } } },
    { Effect = "Allow", Action = ["s3:GetBucketPolicy", "s3:GetLifecycleConfiguration", "s3:GetBucketVersioning"], Resource = [aws_s3_bucket.lake["graph"].arn] },
    { Effect = "Allow", Action = ["s3:ListBucket"], Resource = [aws_s3_bucket.lake["graph"].arn], Condition = { StringLike = { "s3:prefix" = concat(["graph/neptune-load-manifests/*"], [for prefix in var.sealed_graph_source_prefixes : "${prefix}*"]) } } },
    { Effect = "Allow", Action = ["s3:GetObjectVersion"], Resource = ["${aws_s3_bucket.lake["graph"].arn}/graph/neptune-load-manifests/run_id=*/*.json"] },
    { Effect = "Allow", Action = ["kms:Decrypt"], Resource = [aws_kms_key.data.arn] }
    ], length(var.sealed_graph_source_prefixes) == 0 ? [] : [
    { Effect = "Allow", Action = ["s3:GetObject", "s3:GetObjectVersion"], Resource = [for prefix in var.sealed_graph_source_prefixes : "${aws_s3_bucket.lake["graph"].arn}/${prefix}*"] },
    { Effect = "Allow", Action = ["s3:GetObjectRetention"], Resource = [for prefix in var.sealed_graph_source_prefixes : "${aws_s3_bucket.lake["graph"].arn}/${prefix}*"] }
  ]) })
}

resource "aws_iam_role_policy" "vector_writer" {
  name = "${local.name}-vector-ingestion"
  role = aws_iam_role.vector_ingestion_writer.id
  policy = length(var.runtime_text_object_arns) == 0 ? jsonencode({ Version = "2012-10-17", Statement = [
    { Effect = "Allow", Action = ["s3vectors:PutVectors", "s3vectors:GetVectors"], Resource = [for i in aws_s3vectors_index.semantic : i.index_arn] },
    { Effect = "Allow", Action = ["dynamodb:GetItem", "dynamodb:PutItem"], Resource = [aws_dynamodb_table.records["ArtifactRegistry"].arn] },
    { Effect = "Allow", Action = ["s3:GetObject", "s3:GetObjectVersion", "s3:PutObject"], Resource = ["${aws_s3_bucket.lake["semantic-context"].arn}/semantic-context/*", "${aws_s3_bucket.lake["artifacts"].arn}/artifacts/*"] },
    { Effect = "Allow", Action = ["kms:Decrypt", "kms:Encrypt", "kms:GenerateDataKey"], Resource = [aws_kms_key.data.arn] }
    ] }) : jsonencode({ Version = "2012-10-17", Statement = [
    { Effect = "Allow", Action = ["s3vectors:PutVectors", "s3vectors:GetVectors"], Resource = [for i in aws_s3vectors_index.semantic : i.index_arn] },
    { Effect = "Allow", Action = ["dynamodb:GetItem", "dynamodb:PutItem"], Resource = [aws_dynamodb_table.records["ArtifactRegistry"].arn] },
    { Effect = "Allow", Action = ["s3:GetObject", "s3:GetObjectVersion", "s3:PutObject"], Resource = ["${aws_s3_bucket.lake["semantic-context"].arn}/semantic-context/*", "${aws_s3_bucket.lake["artifacts"].arn}/artifacts/*"] },
    { Effect = "Allow", Action = ["kms:Decrypt", "kms:Encrypt", "kms:GenerateDataKey"], Resource = [aws_kms_key.data.arn] },
    { Effect = "Allow", Action = ["s3:GetObject", "s3:GetObjectVersion", "s3:PutObject"], Resource = var.runtime_text_object_arns },
    { Effect = "Allow", Action = ["kms:Decrypt", "kms:GenerateDataKey"], Resource = [aws_kms_key.data.arn], Condition = { StringEquals = { "kms:ViaService" = "s3.${var.region}.amazonaws.com", "kms:CallerAccount" = var.account_id, "kms:EncryptionContext:aws:s3:arn" = aws_s3_bucket.lake["reports"].arn } } }
  ] })
  lifecycle {
    precondition {
      condition = length(var.runtime_text_object_arns) == 0 || (
        jsondecode(var.production_config_json_by_role["vector"]).scholarchain.production.runtime.publishedRun.bucket == aws_s3_bucket.lake["reports"].bucket &&
        alltrue([for arn in var.runtime_text_object_arns : startswith(arn, "${aws_s3_bucket.lake["reports"].arn}/semantic-context/text/")])
      )
      error_message = "Runtime text object grants require a vector publishedRun bound to the reports bucket and exact text objects in that same bucket."
    }
  }
}

resource "aws_iam_role_policy" "worker_semantic_text_and_vectors" {
  count = var.enable_runtime_services && length(var.worker_semantic_text_prefix_arns) > 0 && try(
    jsondecode(var.production_config_json_by_role["worker"]).scholarchain.production.runtime.enableSemanticChunkIngestion,
    false
  ) ? 1 : 0
  name = "${local.name}-worker-semantic-ingestion"
  role = aws_iam_role.task["worker"].id
  policy = jsonencode({ Version = "2012-10-17", Statement = [
    { Effect = "Allow", Action = ["s3vectors:PutVectors", "s3vectors:GetVectors"], Resource = [for index in aws_s3vectors_index.semantic : index.index_arn] },
    { Effect = "Allow", Action = ["s3:GetObject", "s3:GetObjectVersion", "s3:PutObject"], Resource = [for prefix in var.worker_semantic_text_prefix_arns : "${prefix}*"] },
    { Effect = "Allow", Action = ["kms:Decrypt", "kms:Encrypt", "kms:GenerateDataKey"], Resource = [aws_kms_key.data.arn], Condition = { StringEquals = { "kms:ViaService" = "s3.${var.region}.amazonaws.com", "kms:CallerAccount" = var.account_id, "kms:EncryptionContext:aws:s3:arn" = aws_s3_bucket.lake["reports"].arn } } }
  ] })
  lifecycle {
    precondition {
      condition = try(
        jsondecode(var.production_config_json_by_role["worker"]).scholarchain.production.runtime.enableSemanticChunkIngestion == true &&
        jsondecode(var.production_config_json_by_role["worker"]).scholarchain.production.runtime.publishedRun.bucket == aws_s3_bucket.lake["reports"].bucket &&
        alltrue([for prefix in var.worker_semantic_text_prefix_arns :
          startswith(prefix, "${aws_s3_bucket.lake["reports"].arn}/semantic-context/") &&
          strcontains(prefix, "/run_id=${jsondecode(var.production_config_json_by_role["worker"]).scholarchain.production.runtime.publishedRun.expectedRun.runId}/")
        ]),
        false
      )
      error_message = "Worker semantic ingestion grants require the worker ingestion flag, exact reports-bucket run-bound text prefixes, and matching publishedRun binding."
    }
  }
}

resource "aws_iam_role" "vector_ingestion_writer" {
  name = "${local.name}-vector-ingestion-writer"
  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Principal = { Service = "ecs-tasks.amazonaws.com" }
      Action    = "sts:AssumeRole"
      Condition = { StringEquals = { "aws:SourceAccount" = var.account_id }, ArnLike = { "aws:SourceArn" = local.execution_source_arn } }
    }]
  })
  tags = local.tags
}

resource "aws_iam_role_policy" "worker_contract" {
  name = "${local.name}-worker-queue-and-state"
  role = aws_iam_role.task["worker"].id
  policy = jsonencode({ Version = "2012-10-17", Statement = [
    { Effect = "Allow", Action = ["sqs:ReceiveMessage", "sqs:DeleteMessage", "sqs:ChangeMessageVisibility", "sqs:GetQueueAttributes"], Resource = [aws_sqs_queue.jobs.arn] },
    { Effect = "Allow", Action = ["dynamodb:GetItem", "dynamodb:PutItem", "dynamodb:Query"], Resource = [aws_dynamodb_table.records["RunLedger"].arn, aws_dynamodb_table.records["QuerySession"].arn, aws_dynamodb_table.records["EvidenceBundle"].arn, aws_dynamodb_table.records["ArtifactRegistry"].arn] },
    { Effect = "Allow", Action = ["states:DescribeStateMachine", "states:StartExecution"], Resource = length(var.worker_state_machine_arn) == 0 ? "arn:${data.aws_partition.current.partition}:states:${var.region}:${var.account_id}:stateMachine:__disabled__" : var.worker_state_machine_arn },
    { Effect = "Allow", Action = ["states:DescribeExecution"], Resource = length(var.worker_state_machine_arn) == 0 ? "arn:${data.aws_partition.current.partition}:states:${var.region}:${var.account_id}:execution:__disabled__:job-*" : "${replace(var.worker_state_machine_arn, ":stateMachine:", ":execution:")}:job-*" }
  ] })
  lifecycle {
    precondition {
      condition     = var.worker_state_machine_arn == "" || var.worker_state_machine_arn == aws_sfn_state_machine.bounded.arn
      error_message = "Worker Step Functions permissions must bind to the Terraform managed workflow ARN."
    }
    precondition {
      condition     = (var.worker_state_machine_arn == "" && var.worker_execution_name_prefix == "") || (var.worker_state_machine_arn != "" && var.worker_execution_name_prefix == "job-")
      error_message = "Worker state-machine activation requires the exact job- execution namespace used by DescribeExecution permissions."
    }
  }
}

resource "aws_iam_role_policy" "query_contract" {
  name = "${local.name}-query-evidence-read"
  role = aws_iam_role.task["query"].id
  policy = jsonencode({ Version = "2012-10-17", Statement = [
    { Effect = "Allow", Action = ["dynamodb:Query"], Resource = [aws_dynamodb_table.records["EvidenceBundle"].arn] }
  ] })
}

resource "aws_iam_role_policy" "ranking_query_session_read" {
  name   = "${local.name}-ranking-session-read"
  role   = aws_iam_role.task["ranking"].id
  policy = jsonencode({ Version = "2012-10-17", Statement = [{ Effect = "Allow", Action = ["dynamodb:GetItem"], Resource = [aws_dynamodb_table.records["QuerySession"].arn] }] })
}

resource "aws_iam_role_policy" "bedrock_runtime" {
  for_each = {
    synthesis = var.approved_bedrock_model_arns_by_role.synthesis
  }
  name = "${local.name}-${each.key}-approved-models"
  role = aws_iam_role.task[each.key].id
  policy = jsonencode({ Version = "2012-10-17", Statement = concat(
    [{ Effect = "Allow", Action = ["bedrock:GetFoundationModelAvailability"], Resource = "*", Condition = { StringEquals = { "aws:RequestedRegion" = var.region } } }],
    length(each.value) == 0 ? [] : [{ Effect = "Allow", Action = ["bedrock:InvokeModel"], Resource = each.value, Condition = { StringEquals = { "aws:RequestedRegion" = var.region } } }]
  ) })
}

resource "aws_iam_role_policy" "bedrock_embedding" {
  for_each = local.native_embedding_policy_roles
  name     = "${local.name}-${each.key}-titan-embedding"
  role     = aws_iam_role.task[each.key].id
  policy = jsonencode({ Version = "2012-10-17", Statement = [{
    Effect    = "Allow"
    Action    = ["bedrock:InvokeModel"]
    Resource  = var.approved_embedding_model_arns_by_role[each.key]
    Condition = { StringEquals = { "aws:RequestedRegion" = var.region } }
  }] })
  lifecycle {
    precondition {
      condition     = length(var.approved_embedding_model_arns_by_role[each.key]) == 1 && contains(var.approved_embedding_model_arns_by_role[each.key], local.expected_embedding_model_arn)
      error_message = "Only the exact regional Titan V2 embedding model may be invoked by the vector query role or enabled semantic-ingestion worker."
    }
  }
}

resource "aws_iam_role_policy" "published_object_reads" {
  for_each = var.published_object_arns_by_role
  name     = "${local.name}-${each.key}-published-objects"
  role     = aws_iam_role.task[each.key].id
  policy = length(each.value) == 0 ? jsonencode({ Version = "2012-10-17", Statement = [{ Effect = "Deny", Action = "s3:GetObjectVersion", Resource = "*" }] }) : jsonencode({ Version = "2012-10-17", Statement = [
    { Effect = "Allow", Action = ["s3:GetObjectVersion"], Resource = each.value },
    { Effect = "Allow", Action = ["kms:Decrypt"], Resource = [aws_kms_key.data.arn], Condition = { StringEquals = { "kms:ViaService" = "s3.${var.region}.amazonaws.com", "kms:CallerAccount" = var.account_id, "kms:EncryptionContext:aws:s3:arn" = aws_s3_bucket.lake["reports"].arn } } }
  ] })
  lifecycle {
    precondition {
      condition = length(each.value) == 0 ? true : (contains(keys(var.production_config_json_by_role), each.key) && try(
        jsondecode(var.production_config_json_by_role[each.key]).scholarchain.production.runtime.storage.evidenceBucket == aws_s3_bucket.lake["reports"].bucket &&
        jsondecode(var.production_config_json_by_role[each.key]).scholarchain.production.runtime.publishedRun.bucket == aws_s3_bucket.lake["reports"].bucket &&
        alltrue([for arn in each.value : anytrue([
          startswith(arn, "${aws_s3_bucket.lake["reports"].arn}/${trimsuffix(jsondecode(var.production_config_json_by_role[each.key]).scholarchain.production.runtime.publishedRun.prefix, "/")}/"),
          startswith(arn, "${aws_s3_bucket.lake["reports"].arn}/${trimsuffix(jsondecode(var.production_config_json_by_role[each.key]).scholarchain.production.runtime.storage.evidencePrefix, "/")}/"),
          startswith(arn, "${aws_s3_bucket.lake["reports"].arn}/semantic-context/")
      ])]), false))
      error_message = "Published object ARNs must be exact objects under the configured factory evidence bucket and immutable published/evidence or semantic-context prefixes."
    }
  }
}

resource "aws_iam_role_policy" "workflow_dispatch" {
  name   = "${local.name}-workflow-send-job"
  role   = aws_iam_role.task["workflow"].id
  policy = jsonencode({ Version = "2012-10-17", Statement = [{ Effect = "Allow", Action = ["sqs:SendMessage"], Resource = [aws_sqs_queue.jobs.arn] }] })
}

resource "aws_iam_role" "deployment" {
  count = var.deployment_principal_arn == "" ? 0 : 1
  name  = "${local.name}-deployment"
  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Principal = { AWS = var.deployment_principal_arn }
      Action    = "sts:AssumeRole"
      Condition = { StringEquals = { "aws:PrincipalAccount" = var.account_id } }
    }]
  })
  tags = local.tags
  lifecycle {
    precondition {
      condition     = var.deployment_principal_arn == "" || (can(regex("^arn:${data.aws_partition.current.partition}:iam::${var.account_id}:(user|role)/[A-Za-z0-9+=,.@_/-]+$", var.deployment_principal_arn)) && !strcontains(var.deployment_principal_arn, "*"))
      error_message = "Deployment principal must be an explicit IAM user or role ARN in this account, never a wildcard."
    }
  }
}

resource "aws_iam_role_policy" "deployment" {
  count = var.deployment_principal_arn == "" ? 0 : 1
  name  = "${local.name}-deploy-services"
  role  = aws_iam_role.deployment[0].id
  policy = jsonencode({ Version = "2012-10-17", Statement = [
    { Effect = "Allow", Action = ["ecr:GetAuthorizationToken"], Resource = "*" },
    { Effect = "Allow", Action = ["ecr:InitiateLayerUpload", "ecr:UploadLayerPart", "ecr:CompleteLayerUpload", "ecr:PutImage", "ecr:BatchCheckLayerAvailability", "ecr:DescribeRepositories", "ecr:BatchGetImage"], Resource = [for r in aws_ecr_repository.app : r.arn] },
    { Effect = "Allow", Action = ["ecs:UpdateService", "ecs:DescribeServices"], Resource = [for s in aws_ecs_service.service : s.id] },
    { Effect = "Allow", Action = ["ecs:DescribeTasks"], Resource = ["arn:${data.aws_partition.current.partition}:ecs:${var.region}:${var.account_id}:task/${aws_ecs_cluster.main.name}/*"], Condition = { ArnEquals = { "ecs:cluster" = aws_ecs_cluster.main.arn } } },
    { Effect = "Allow", Action = ["ecs:ListTasks"], Resource = "*", Condition = { ArnEquals = { "ecs:cluster" = aws_ecs_cluster.main.arn }, StringEquals = { "aws:RequestedRegion" = var.region } } },
    { Effect = "Allow", Action = ["ecs:DescribeTaskDefinition"], Resource = "*", Condition = { StringEquals = { "aws:RequestedRegion" = var.region } } },
    { Effect = "Allow", Action = ["ecs:RegisterTaskDefinition"], Resource = "*" },
    { Effect = "Allow", Action = ["iam:PassRole"], Resource = concat([aws_iam_role.execution.arn], local.runtime_task_arns), Condition = { StringEquals = { "iam:PassedToService" = "ecs-tasks.amazonaws.com" } } }
  ] })
}

resource "aws_ecr_repository" "app" {
  for_each             = local.runtime_services
  name                 = "${local.name}/${each.key}"
  image_tag_mutability = "IMMUTABLE"
  image_scanning_configuration { scan_on_push = true }
  encryption_configuration {
    encryption_type = "KMS"
    kms_key         = aws_kms_key.data.arn
  }
  tags = local.tags
  lifecycle { prevent_destroy = true }
}

resource "aws_ecs_cluster" "main" {
  name = local.name
  setting {
    name  = "containerInsights"
    value = "enabled"
  }
  tags = local.tags
}

resource "aws_service_discovery_private_dns_namespace" "runtime" {
  name = "scholarchain.internal"
  vpc  = aws_vpc.main.id
  tags = local.tags
}

resource "aws_service_discovery_service" "runtime" {
  for_each = local.runtime_services
  name     = each.key
  dns_config {
    namespace_id = aws_service_discovery_private_dns_namespace.runtime.id
    dns_records {
      ttl  = 10
      type = "A"
    }
    routing_policy = "MULTIVALUE"
  }
  tags = local.tags
}

resource "aws_ecs_task_definition" "service" {
  for_each                 = local.runtime_services
  family                   = "${local.name}-${each.key}"
  requires_compatibilities = ["FARGATE"]
  network_mode             = "awsvpc"
  cpu                      = "512"
  memory                   = "1024"
  execution_role_arn       = aws_iam_role.execution.arn
  task_role_arn            = aws_iam_role.task[each.key].arn
  volume { name = "runtime-tmp" }
  container_definitions = jsonencode([merge({
    name      = each.key
    image     = var.runtime_image_digest == "" ? "${aws_ecr_repository.app[each.key].repository_url}:${var.git_sha}" : "${aws_ecr_repository.app[each.key].repository_url}@${var.runtime_image_digest}"
    essential = true
    # Match Fargate's 30-second stop grace. Production HTTP drain is limited to
    # 5 seconds and must leave bounded time for dependency/worker closure.
    stopTimeout            = 30
    portMappings           = [{ containerPort = 8080, protocol = "tcp" }]
    readonlyRootFilesystem = true
    user                   = "10001"
    mountPoints            = [{ sourceVolume = "runtime-tmp", containerPath = "/tmp", readOnly = false }]
    environment = concat(
      [{ name = "SCHOLARCHAIN_SERVICE_ROLE", value = each.key }],
      contains(keys(var.production_config_json_by_role), each.key) ? [
        { name = "SCHOLARCHAIN_PRODUCTION_CONFIG_JSON", value = var.production_config_json_by_role[each.key] }
      ] : []
    )
    secrets = var.enable_runtime_services ? [
      for key, arn in var.secret_arns : {
        name      = split("/", key)[1]
        valueFrom = "${arn}:::${var.runtime_secret_version_ids_by_role_env[key]}"
      }
      if startswith(key, "${each.key}/")
    ] : []
    logConfiguration = { logDriver = "awslogs", options = { "awslogs-group" = aws_cloudwatch_log_group.app[each.key].name, "awslogs-region" = var.region, "awslogs-stream-prefix" = each.key } }
  }, length(lookup(var.command_by_role, each.key, [])) == 0 ? {} : { command = var.command_by_role[each.key] })])
  lifecycle {
    precondition {
      condition     = !var.enable_runtime_services || (local.runtime_secret_receipt_ready && var.enable_private_operator)
      error_message = "Runtime task activation requires the exact human-approved sanitized secret receipt, scope/config/source/image/SAN bindings, pinned VersionIds, and the approved private-operator task binding."
    }
    precondition {
      condition     = !var.enable_runtime_services || (local.native_bedrock_embedding && var.runtime_embedding_profile == "bedrock-titan-v2-512" && var.foundation_vector_profile == "bedrock-titan-v2-512")
      error_message = "AWS runtime activation requires matching native Titan V2 512 runtime and foundation index profiles; vector indexes retain prevent_destroy."
    }
    precondition {
      condition     = var.runtime_image_digest != "" || !var.enable_runtime_services
      error_message = "runtime_image_digest is required before requesting runtime services."
    }
    precondition {
      condition = !var.enable_runtime_services || (contains(keys(var.production_config_json_by_role), each.key) && try(
        alltrue([for model_id in jsondecode(var.production_config_json_by_role[each.key]).scholarchain.production.runtime.models.allowedModelIds : contains(var.approved_bedrock_model_arns_by_role.synthesis, "arn:${data.aws_partition.current.partition}:bedrock:${var.region}::foundation-model/${model_id}")]) &&
        contains(jsondecode(var.production_config_json_by_role[each.key]).scholarchain.production.runtime.models.allowedModelIds, jsondecode(var.production_config_json_by_role[each.key]).scholarchain.production.runtime.models.plannerModelId) &&
      contains(jsondecode(var.production_config_json_by_role[each.key]).scholarchain.production.runtime.models.allowedModelIds, jsondecode(var.production_config_json_by_role[each.key]).scholarchain.production.runtime.models.synthesisModelId), false))
      error_message = "Configured planner, synthesis, and allowed model IDs must each bind to an exact approved regional foundation-model ARN before runtime activation."
    }
    precondition {
      condition = contains(keys(var.production_config_json_by_role), each.key) ? try(
        jsondecode(var.production_config_json_by_role[each.key]).scholarchain.production.role == each.key &&
        jsondecode(var.production_config_json_by_role[each.key]).scholarchain.production.bindHost == "0.0.0.0" &&
        jsondecode(var.production_config_json_by_role[each.key]).scholarchain.production.allowNonLoopback == true &&
        jsondecode(var.production_config_json_by_role[each.key]).scholarchain.production.port == 8080 &&
        jsondecode(var.production_config_json_by_role[each.key]).scholarchain.production.region == var.region &&
        jsondecode(var.production_config_json_by_role[each.key]).scholarchain.production.physicalTables == {
          RunLedger        = aws_dynamodb_table.records["RunLedger"].name
          EntityLinkCache  = aws_dynamodb_table.records["EntityLinkCache"].name
          QuerySession     = aws_dynamodb_table.records["QuerySession"].name
          EvidenceBundle   = aws_dynamodb_table.records["EvidenceBundle"].name
          ArtifactRegistry = aws_dynamodb_table.records["ArtifactRegistry"].name
        } &&
        jsondecode(var.production_config_json_by_role[each.key]).scholarchain.production.indexes == {
          for index_name in local.vector_indexes : index_name => index_name
        } &&
        jsondecode(var.production_config_json_by_role[each.key]).scholarchain.production.embeddingModelId == local.model_identity.modelId &&
        jsondecode(var.production_config_json_by_role[each.key]).scholarchain.production.embeddingModelRevision == local.model_identity.revision &&
        jsondecode(var.production_config_json_by_role[each.key]).scholarchain.production.embeddingArtifactSha256 == local.model_identity.artifactSha256 &&
        jsondecode(var.production_config_json_by_role[each.key]).scholarchain.production.embeddingDimension == local.model_identity.dimension &&
        jsondecode(var.production_config_json_by_role[each.key]).scholarchain.production.embeddingSettings.settingsHash == local.model_identity.settingsHash &&
        try(jsondecode(var.production_config_json_by_role[each.key]).scholarchain.production.embeddingProfile, "local-minilm-v1") == (local.native_bedrock_embedding ? "bedrock-titan-v2-512" : "local-minilm-v1") &&
        try(jsondecode(var.production_config_json_by_role[each.key]).scholarchain.production.embeddingArtifactKind, "weights") == (local.native_bedrock_embedding ? "descriptor" : "weights") &&
        jsondecode(var.production_config_json_by_role[each.key]).scholarchain.production.embeddingLicenseId == local.model_identity.licenseId &&
        jsondecode(var.production_config_json_by_role[each.key]).scholarchain.production.embeddingSettings.normalization == local.model_identity.normalization &&
        jsondecode(var.production_config_json_by_role[each.key]).scholarchain.production.embeddingSettings.pooling == local.model_identity.pooling &&
        tostring(jsondecode(var.production_config_json_by_role[each.key]).scholarchain.production.embeddingSettings.inputLimitTokens) == tostring(local.model_identity.inputLimitTokens) &&
        jsondecode(var.production_config_json_by_role[each.key]).scholarchain.production.embeddingSettings.chunkerVersion == local.model_identity.chunkerVersion &&
        jsondecode(var.production_config_json_by_role[each.key]).scholarchain.production.embeddingSettings.templateVersion == local.model_identity.templateVersion &&
        (!local.native_bedrock_embedding || try(jsondecode(var.production_config_json_by_role[each.key]).scholarchain.production.runtime.miniLm, null) == null) &&
        jsondecode(var.production_config_json_by_role[each.key]).scholarchain.production.runtime.accountId == var.account_id &&
        jsondecode(var.production_config_json_by_role[each.key]).scholarchain.production.runtime.taskRoleArn == aws_iam_role.task[each.key].arn &&
        jsondecode(var.production_config_json_by_role[each.key]).scholarchain.production.runtime.credentialMode == "ecs-task-role" &&
        jsondecode(var.production_config_json_by_role[each.key]).scholarchain.production.runtime.ecsCredentialsRelativeUriEnvironmentName == "AWS_CONTAINER_CREDENTIALS_RELATIVE_URI" &&
        length(jsondecode(var.production_config_json_by_role[each.key]).scholarchain.production.runtime.awsCredentialEnvironmentNames) == 0 &&
        jsondecode(var.production_config_json_by_role[each.key]).scholarchain.production.runtime.storage.evidenceBucket == aws_s3_bucket.lake["reports"].bucket &&
        jsondecode(var.production_config_json_by_role[each.key]).scholarchain.production.runtime.publishedRun.bucket == aws_s3_bucket.lake["reports"].bucket &&
        jsondecode(var.production_config_json_by_role[each.key]).scholarchain.production.runtime.storage.evidencePrefix == jsondecode(var.production_config_json_by_role[each.key]).scholarchain.production.runtime.publishedRun.prefix &&
        startswith(jsondecode(var.production_config_json_by_role[each.key]).scholarchain.production.runtime.storage.evidencePrefix, "reports/") &&
        jsondecode(var.production_config_json_by_role[each.key]).scholarchain.production.runtime.vectorBucketName == aws_s3vectors_vector_bucket.semantic.vector_bucket_name &&
        toset([for index in jsondecode(var.production_config_json_by_role[each.key]).scholarchain.production.runtime.vectorIndexes : index.name]) == local.vector_indexes &&
        alltrue([for index in jsondecode(var.production_config_json_by_role[each.key]).scholarchain.production.runtime.vectorIndexes :
          index.dimension == local.model_identity.dimension && index.modelVersion == local.expected_model_version && index.distanceMetric == "cosine"
        ]) &&
        toset(values(jsondecode(var.production_config_json_by_role[each.key]).scholarchain.production.runtime.storage.metricIndexBindings)) == local.vector_indexes &&
        (contains(["graph", "vector", "ranking", "worker"], each.key) ?
        (var.enable_neptune ? jsondecode(var.production_config_json_by_role[each.key]).scholarchain.production.runtime.neptuneEndpoint == "https://${aws_neptune_cluster.main[0].endpoint}:8182" : false) : true) &&
        (each.key == "worker" ?
          (jsondecode(var.production_config_json_by_role[each.key]).scholarchain.production.runtime.queue.queueName == aws_sqs_queue.jobs.name &&
            jsondecode(var.production_config_json_by_role[each.key]).scholarchain.production.runtime.queue.queueUrl == aws_sqs_queue.jobs.url &&
        jsondecode(var.production_config_json_by_role[each.key]).scholarchain.production.runtime.stateMachineArn == aws_sfn_state_machine.bounded.arn) : true) &&
        jsondecode(var.production_config_json_by_role[each.key]).scholarchain.production.runtime.applicationSourceRevision == (var.enable_runtime_services ? var.runtime_application_revision : var.git_sha) &&
        (var.enable_runtime_services ? jsondecode(var.production_config_json_by_role[each.key]).scholarchain.production.runtime.applicationSourceKind == "COMMITTED" : contains(["COMMITTED", "UNCOMMITTED_CANDIDATE"], jsondecode(var.production_config_json_by_role[each.key]).scholarchain.production.runtime.applicationSourceKind)) &&
        can(regex("^[0-9a-f]{64}$", jsondecode(var.production_config_json_by_role[each.key]).scholarchain.production.runtime.applicationCandidateContentSha256)) &&
        can(regex("^[0-9a-f]{64}$", jsondecode(var.production_config_json_by_role[each.key]).scholarchain.production.runtime.applicationArtifactSha256)) &&
        jsondecode(var.production_config_json_by_role[each.key]).scholarchain.production.runtime.storage.semanticModelId == local.expected_model_version &&
        jsondecode(var.production_config_json_by_role[each.key]).scholarchain.production.runtime.storage.semanticDimension == local.model_identity.dimension &&
        jsondecode(var.production_config_json_by_role[each.key]).scholarchain.production.runtime.tls.serverKeyStore == null &&
        jsondecode(var.production_config_json_by_role[each.key]).scholarchain.production.runtime.tls.peerTrustStore == null &&
        can(regex("^SCHOLARCHAIN_[A-Z0-9_]{1,64}$", jsondecode(var.production_config_json_by_role[each.key]).scholarchain.production.runtime.tls.serverKeyStoreBase64EnvironmentName)) &&
        can(regex("^SCHOLARCHAIN_[A-Z0-9_]{1,64}$", jsondecode(var.production_config_json_by_role[each.key]).scholarchain.production.runtime.tls.peerTrustStoreBase64EnvironmentName)) &&
        can(regex("^SCHOLARCHAIN_[A-Z0-9_]{1,64}$", jsondecode(var.production_config_json_by_role[each.key]).scholarchain.production.runtime.tls.serverPasswordEnvironmentName)) &&
        can(regex("^SCHOLARCHAIN_[A-Z0-9_]{1,64}$", jsondecode(var.production_config_json_by_role[each.key]).scholarchain.production.runtime.tls.peerTrustPasswordEnvironmentName)) &&
        length(jsondecode(var.production_config_json_by_role[each.key]).scholarchain.production.credentialBindings) + 4 == length(toset(concat(
          [for binding in jsondecode(var.production_config_json_by_role[each.key]).scholarchain.production.credentialBindings : binding.envName],
          [
            jsondecode(var.production_config_json_by_role[each.key]).scholarchain.production.runtime.tls.serverKeyStoreBase64EnvironmentName,
            jsondecode(var.production_config_json_by_role[each.key]).scholarchain.production.runtime.tls.peerTrustStoreBase64EnvironmentName,
            jsondecode(var.production_config_json_by_role[each.key]).scholarchain.production.runtime.tls.serverPasswordEnvironmentName,
            jsondecode(var.production_config_json_by_role[each.key]).scholarchain.production.runtime.tls.peerTrustPasswordEnvironmentName
          ]
        ))) &&
        toset(concat(
          [for binding in jsondecode(var.production_config_json_by_role[each.key]).scholarchain.production.credentialBindings : binding.envName],
          [for name in [
            jsondecode(var.production_config_json_by_role[each.key]).scholarchain.production.runtime.tls.serverKeyStoreBase64EnvironmentName,
            jsondecode(var.production_config_json_by_role[each.key]).scholarchain.production.runtime.tls.peerTrustStoreBase64EnvironmentName,
            jsondecode(var.production_config_json_by_role[each.key]).scholarchain.production.runtime.tls.serverPasswordEnvironmentName,
            jsondecode(var.production_config_json_by_role[each.key]).scholarchain.production.runtime.tls.peerTrustPasswordEnvironmentName
          ] : name if name != null]
          )) == toset([
          for key in keys(var.secret_arns) : split("/", key)[1]
          if startswith(key, "${each.key}/")
        ]),
        false
      ) : true
      error_message = "Role JSON must match the selected embedding profile and pinned application/runtime identity, exact ECS task role; all injected bearer/TLS passwords must resolve only from this role's secret_arns references."
    }
    precondition {
      condition = !var.enable_runtime_services || each.key != "worker" || try(
        !jsondecode(var.production_config_json_by_role["worker"]).scholarchain.production.runtime.enableSemanticChunkIngestion || (
          length(var.worker_semantic_text_prefix_arns) > 0 &&
          jsondecode(var.production_config_json_by_role["worker"]).scholarchain.production.runtime.publishedRun.bucket == aws_s3_bucket.lake["reports"].bucket &&
          alltrue([for prefix in var.worker_semantic_text_prefix_arns :
            startswith(prefix, "${aws_s3_bucket.lake["reports"].arn}/semantic-context/") &&
            strcontains(prefix, "/run_id=${jsondecode(var.production_config_json_by_role["worker"]).scholarchain.production.runtime.publishedRun.expectedRun.runId}/")
          ])
        ),
        false
      )
      error_message = "Worker semantic ingestion cannot activate without exact reports-bucket text prefixes bound to its published run."
    }
  }
  tags = local.tags
}

# A single synthetic verification task. It intentionally has no application
# task role and is registered only when explicitly included in a reviewed plan.
resource "aws_security_group" "verification_smoke" {
  count       = var.enable_verification_smoke_task ? 1 : 0
  name        = "${local.name}-verification-smoke"
  description = "No-ingress, HTTPS-egress-only group for one synthetic verification task"
  vpc_id      = aws_vpc.main.id
  ingress     = []
  egress      = []
  tags        = merge(local.tags, { Purpose = "synthetic-verification-smoke" })
}

resource "aws_vpc_security_group_egress_rule" "verification_smoke_https" {
  count             = var.enable_verification_smoke_task ? 1 : 0
  security_group_id = aws_security_group.verification_smoke[0].id
  ip_protocol       = "tcp"
  from_port         = 443
  to_port           = 443
  cidr_ipv4         = "0.0.0.0/0"
}

resource "aws_ecs_task_definition" "verification_smoke" {
  count                    = var.enable_verification_smoke_task ? 1 : 0
  family                   = "${local.name}-verification-smoke"
  requires_compatibilities = ["FARGATE"]
  network_mode             = "awsvpc"
  cpu                      = "1024"
  memory                   = "2048"
  execution_role_arn       = aws_iam_role.execution.arn
  enable_fault_injection   = false
  runtime_platform {
    operating_system_family = "LINUX"
    cpu_architecture        = "X86_64"
  }
  volume {
    name                = "verification-smoke-tmp"
    configure_at_launch = false
  }
  container_definitions = jsonencode([{
    name                   = "verification-smoke"
    image                  = "${aws_ecr_repository.app["verification"].repository_url}@${var.verification_smoke_platform_digest}"
    essential              = true
    entryPoint             = ["/usr/bin/python3.12", "-c"]
    command                = [file("${path.module}/../../../scripts/phase13/ecs_verification_smoke.py")]
    readonlyRootFilesystem = true
    user                   = "10001:10001"
    stopTimeout            = 30
    mountPoints            = [{ sourceVolume = "verification-smoke-tmp", containerPath = "/tmp", readOnly = false }]
    environment = [
      { name = "SCHOLARCHAIN_SERVICE_ROLE", value = "verification" },
      { name = "SCHOLARCHAIN_PRODUCTION_CONFIG_JSON", value = var.verification_smoke_config_json }
    ]
    logConfiguration = {
      logDriver = "awslogs"
      options = {
        "awslogs-group"         = aws_cloudwatch_log_group.app["verification"].name
        "awslogs-region"        = var.region
        "awslogs-stream-prefix" = "plan31-verification-smoke"
        "mode"                  = "non-blocking"
        "max-buffer-size"       = "1m"
      }
    }
    linuxParameters = { initProcessEnabled = true }
  }])
  lifecycle {
    precondition {
      condition = var.verification_smoke_platform_digest != "" && var.verification_smoke_config_json != "" && try(
        jsondecode(var.verification_smoke_config_json).scholarchain.production.role == "verification" &&
        jsondecode(var.verification_smoke_config_json).scholarchain.production.bindHost == "127.0.0.1" &&
        jsondecode(var.verification_smoke_config_json).scholarchain.production.allowNonLoopback == false &&
        jsondecode(var.verification_smoke_config_json).scholarchain.production.runtime.storage.evidenceBucket == "phase13-test-bucket" &&
        jsondecode(var.verification_smoke_config_json).scholarchain.production.runtime.neptuneEndpoint == "https://synthetic.invalid:8182" &&
        jsondecode(var.verification_smoke_config_json).scholarchain.production.runtime.queue == null &&
        jsondecode(var.verification_smoke_config_json).scholarchain.production.runtime.miniLm == null,
        false
      )
      error_message = "The smoke task accepts only the exact synthetic loopback verification fixture and a pinned platform digest."
    }
  }
  tags = merge(local.tags, { Purpose = "synthetic-verification-smoke" })
}

output "verification_smoke_task_definition_arn" {
  value = try(aws_ecs_task_definition.verification_smoke[0].arn, null)
}

output "verification_smoke_security_group_id" {
  value = try(aws_security_group.verification_smoke[0].id, null)
}

output "verification_smoke_public_subnet_ids" {
  value = var.enable_verification_smoke_task ? [for subnet in aws_subnet.public : subnet.id] : []
}

output "verification_smoke_cluster_arn" {
  value = try(aws_ecs_cluster.main.arn, null)
}

resource "aws_ecs_service" "service" {
  depends_on      = [aws_vpc_endpoint.interface, aws_vpc_endpoint.s3, aws_vpc_endpoint.dynamodb]
  for_each        = aws_ecs_task_definition.service
  name            = each.key
  cluster         = aws_ecs_cluster.main.id
  task_definition = each.value.arn
  desired_count   = var.enable_runtime_services ? var.runtime_desired_count : 0
  launch_type     = "FARGATE"
  network_configuration {
    subnets          = [for s in aws_subnet.app : s.id]
    security_groups  = [aws_security_group.tasks.id]
    assign_public_ip = false
  }
  service_registries { registry_arn = aws_service_discovery_service.runtime[each.key].arn }
  tags = local.tags
  lifecycle {
    precondition {
      condition = !var.enable_runtime_services || (
        var.runtime_min_capacity <= var.runtime_desired_count &&
        var.runtime_desired_count <= var.runtime_max_capacity &&
        var.enable_interface_endpoints && var.enable_bedrock_endpoint &&
        var.enable_bedrock_runtime_endpoint && var.enable_states_endpoint &&
        !var.enable_nat && var.enable_neptune &&
        var.runtime_image_digest != "" &&
        var.runtime_application_revision != "" &&
        length(var.command_by_role) == 0 &&
        alltrue([for config in values(var.production_config_json_by_role) : try(
          jsondecode(config).scholarchain.production.runtime.applicationSourceKind == "COMMITTED" &&
          jsondecode(config).scholarchain.production.runtime.applicationSourceRevision == var.runtime_application_revision,
          false
        )]) &&
        toset(keys(var.production_config_json_by_role)) == toset(local.runtime_roles) &&
        jsonencode(jsondecode(var.production_config_json_by_role[each.key]).scholarchain.production.credentialBindings) == jsonencode(local.runtime_secret_scope.roles[each.key].credentialBindings) &&
        var.worker_state_machine_arn != "" && var.worker_execution_name_prefix == "job-"
      )
      error_message = "Runtime activation requires an exact registry image digest, all seven validated role configurations, bounded capacity, private ECR/logs/Secrets Manager/SQS/S3 Vectors and Bedrock/States endpoints, Neptune, the exact worker workflow binding, and no NAT egress path."
    }
    precondition {
      condition     = var.runtime_min_capacity <= var.runtime_max_capacity
      error_message = "Runtime Application Auto Scaling minimum must not exceed its maximum."
    }
  }
}

resource "aws_appautoscaling_target" "runtime" {
  for_each           = var.enable_runtime_services ? aws_ecs_service.service : {}
  max_capacity       = var.runtime_max_capacity
  min_capacity       = var.runtime_min_capacity
  resource_id        = "service/${aws_ecs_cluster.main.name}/${each.value.name}"
  scalable_dimension = "ecs:service:DesiredCount"
  service_namespace  = "ecs"
}

resource "aws_appautoscaling_policy" "runtime_cpu" {
  for_each           = { for role, target in aws_appautoscaling_target.runtime : role => target if role != "worker" }
  name               = "${local.name}-${each.key}-cpu-target"
  policy_type        = "TargetTrackingScaling"
  resource_id        = each.value.resource_id
  scalable_dimension = each.value.scalable_dimension
  service_namespace  = each.value.service_namespace
  target_tracking_scaling_policy_configuration {
    target_value       = 60
    scale_in_cooldown  = 300
    scale_out_cooldown = 60
    predefined_metric_specification {
      predefined_metric_type = "ECSServiceAverageCPUUtilization"
    }
  }
}

resource "aws_cloudwatch_metric_alarm" "runtime_worker_backlog_high" {
  count               = var.enable_runtime_services ? 1 : 0
  alarm_name          = "${local.name}-worker-backlog-per-task-high"
  comparison_operator = "GreaterThanOrEqualToThreshold"
  evaluation_periods  = 2
  threshold           = 10
  treat_missing_data  = "notBreaching"
  metric_query {
    id          = "visible"
    return_data = false
    metric {
      metric_name = "ApproximateNumberOfMessagesVisible"
      namespace   = "AWS/SQS"
      period      = 60
      stat        = "Average"
      dimensions  = { QueueName = aws_sqs_queue.jobs.name }
    }
  }
  metric_query {
    id          = "running"
    return_data = false
    metric {
      metric_name = "RunningTaskCount"
      namespace   = "ECS/ContainerInsights"
      period      = 60
      stat        = "Average"
      dimensions  = { ClusterName = aws_ecs_cluster.main.name, ServiceName = aws_ecs_service.service["worker"].name }
    }
  }
  metric_query {
    id          = "backlog_per_task"
    expression  = "IF(running > 0, visible / running, visible)"
    label       = "Visible SQS messages per worker task"
    return_data = true
  }
  alarm_actions = [aws_appautoscaling_policy.runtime_worker_out[0].arn]
  tags          = local.tags
}

resource "aws_appautoscaling_policy" "runtime_worker_out" {
  count              = var.enable_runtime_services ? 1 : 0
  name               = "${local.name}-worker-backlog-scale-out"
  policy_type        = "StepScaling"
  resource_id        = aws_appautoscaling_target.runtime["worker"].resource_id
  scalable_dimension = aws_appautoscaling_target.runtime["worker"].scalable_dimension
  service_namespace  = aws_appautoscaling_target.runtime["worker"].service_namespace
  step_scaling_policy_configuration {
    adjustment_type         = "ChangeInCapacity"
    cooldown                = 60
    metric_aggregation_type = "Average"
    step_adjustment {
      metric_interval_lower_bound = 0
      scaling_adjustment          = 1
    }
  }
}

resource "aws_cloudwatch_metric_alarm" "runtime_worker_backlog_low" {
  count               = var.enable_runtime_services ? 1 : 0
  alarm_name          = "${local.name}-worker-backlog-per-task-low"
  comparison_operator = "LessThanThreshold"
  evaluation_periods  = 5
  threshold           = 1
  treat_missing_data  = "notBreaching"
  metric_query {
    id          = "visible"
    return_data = false
    metric {
      metric_name = "ApproximateNumberOfMessagesVisible"
      namespace   = "AWS/SQS"
      period      = 60
      stat        = "Average"
      dimensions  = { QueueName = aws_sqs_queue.jobs.name }
    }
  }
  metric_query {
    id          = "running"
    return_data = false
    metric {
      metric_name = "RunningTaskCount"
      namespace   = "ECS/ContainerInsights"
      period      = 60
      stat        = "Average"
      dimensions  = { ClusterName = aws_ecs_cluster.main.name, ServiceName = aws_ecs_service.service["worker"].name }
    }
  }
  metric_query {
    id          = "backlog_per_task"
    expression  = "IF(running > 0, visible / running, visible)"
    label       = "Visible SQS messages per worker task"
    return_data = true
  }
  alarm_actions = [aws_appautoscaling_policy.runtime_worker_in[0].arn]
  tags          = local.tags
}

resource "aws_appautoscaling_policy" "runtime_worker_in" {
  count              = var.enable_runtime_services ? 1 : 0
  name               = "${local.name}-worker-backlog-scale-in"
  policy_type        = "StepScaling"
  resource_id        = aws_appautoscaling_target.runtime["worker"].resource_id
  scalable_dimension = aws_appautoscaling_target.runtime["worker"].scalable_dimension
  service_namespace  = aws_appautoscaling_target.runtime["worker"].service_namespace
  step_scaling_policy_configuration {
    adjustment_type         = "ChangeInCapacity"
    cooldown                = 300
    metric_aggregation_type = "Average"
    step_adjustment {
      metric_interval_upper_bound = 0
      scaling_adjustment          = -1
    }
  }
}

resource "aws_vpc_security_group_egress_rule" "runtime_peer" {
  security_group_id            = aws_security_group.tasks.id
  referenced_security_group_id = aws_security_group.tasks.id
  ip_protocol                  = "tcp"
  from_port                    = 8080
  to_port                      = 8080
  description                  = "Private task-to-task traffic matching runtime_peer ingress"
}

resource "aws_vpc_security_group_ingress_rule" "runtime_peer" {
  security_group_id            = aws_security_group.tasks.id
  referenced_security_group_id = aws_security_group.tasks.id
  ip_protocol                  = "tcp"
  from_port                    = 8080
  to_port                      = 8080
  description                  = "Private service-to-service traffic; shared task SG limits role-level segmentation"
}

output "runtime_role_arns" {
  value = { for name in local.runtime_roles : name => aws_iam_role.task[name].arn }
}

output "ecs_execution_role_arn" {
  value = aws_iam_role.execution.arn
}

output "neptune_loader_role_arn" {
  value = aws_iam_role.neptune_s3_loader.arn
}

output "neptune_loader_caller_role_arn" {
  value = aws_iam_role.neptune_loader_caller.arn
}

output "vector_ingestion_writer_role_arn" {
  value = aws_iam_role.vector_ingestion_writer.arn
}

output "deployment_role_arn" {
  value = try(aws_iam_role.deployment[0].arn, null)
}

variable "deployment_principal_arn" {
  type        = string
  default     = ""
  description = "Optional explicit existing same-account IAM user or role ARN permitted to assume the narrowly scoped deployment role."
}


# The private operator is a one-shot task definition, not an ECS service or autoscaler.
resource "aws_cloudwatch_log_group" "private_operator" {
  count             = var.enable_private_operator ? 1 : 0
  name              = "/scholarchain/${var.environment}/private-operator"
  retention_in_days = var.log_retention_days
  kms_key_id        = aws_kms_key.data.arn
  tags              = local.tags
}
resource "aws_iam_role" "private_operator_task" {
  count = var.enable_private_operator ? 1 : 0
  name  = "${local.name}-private-operator-task"
  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{ Effect = "Allow", Principal = { Service = "ecs-tasks.amazonaws.com" }, Action = "sts:AssumeRole",
    Condition = { StringEquals = { "aws:SourceAccount" = var.account_id }, ArnLike = { "aws:SourceArn" = local.execution_source_arn } } }]
  })
  tags = merge(local.tags, { Role = "private-operator-task" })
}
resource "aws_iam_role_policy" "private_operator_task" {
  count = var.enable_private_operator ? 1 : 0
  name  = "${local.name}-private-operator-read-export"
  role  = aws_iam_role.private_operator_task[0].id
  policy = jsonencode({ Version = "2012-10-17", Statement = concat([
    { Sid = "SevenRoleRuntimeMetadata", Effect = "Allow", Action = ["ecs:DescribeServices"], Resource = [for role in local.runtime_roles : "arn:${data.aws_partition.current.partition}:ecs:${var.region}:${var.account_id}:service/${local.name}/${role}"], Condition = { StringEquals = { "aws:RequestedRegion" = var.region } } },
    { Sid = "ListTasksInRuntimeCluster", Effect = "Allow", Action = ["ecs:ListTasks"], Resource = "*", Condition = { StringEquals = { "ecs:cluster" = aws_ecs_cluster.main.arn, "aws:RequestedRegion" = var.region } } },
    { Sid = "DescribeRuntimeTasks", Effect = "Allow", Action = ["ecs:DescribeTasks"], Resource = ["arn:${data.aws_partition.current.partition}:ecs:${var.region}:${var.account_id}:task/${local.name}/*"], Condition = { ArnEquals = { "ecs:cluster" = aws_ecs_cluster.main.arn }, StringEquals = { "aws:RequestedRegion" = var.region } } },
    { Sid = "DescribeTaskDefinitionsInRegion", Effect = "Allow", Action = ["ecs:DescribeTaskDefinition"], Resource = "*", Condition = { StringEquals = { "aws:RequestedRegion" = var.region } } },
    { Sid = "ApprovedCloudWatchMetricReads", Effect = "Allow", Action = ["cloudwatch:GetMetricData"], Resource = "*", Condition = { StringEquals = { "aws:RequestedRegion" = var.region } } },
    { Sid = "TaskRoleIdentityCheck", Effect = "Allow", Action = ["sts:GetCallerIdentity"], Resource = "*", Condition = { StringEquals = { "aws:RequestedRegion" = var.region } } },
    { Sid = "ExactVersionedLaunchInputs", Effect = "Allow", Action = ["s3:GetObjectVersion"], Resource = var.private_operator_input_object_arns },
    { Sid = "CreateAndReadBackOnlyRunEvidence", Effect = "Allow", Action = ["s3:PutObject", "s3:GetObjectVersion"], Resource = ["${var.private_operator_evidence_prefix_arn}*"] },
    { Sid = "OutputSseKmsViaExactBucket", Effect = "Allow", Action = ["kms:Encrypt", "kms:GenerateDataKey", "kms:Decrypt"], Resource = [var.private_operator_evidence_kms_key_arn], Condition = { StringEquals = { "kms:ViaService" = "s3.${var.region}.amazonaws.com", "kms:CallerAccount" = var.account_id, "kms:EncryptionContext:aws:s3:arn" = var.private_operator_evidence_bucket_arn } } }
  ], var.private_operator_input_kms_key_arn == "" ? [] : [{ Sid = "DecryptVersionedLaunchInputs", Effect = "Allow", Action = ["kms:Decrypt"], Resource = [var.private_operator_input_kms_key_arn], Condition = { StringEquals = { "kms:ViaService" = "s3.${var.region}.amazonaws.com", "kms:CallerAccount" = var.account_id } } }]) })
  lifecycle {
    precondition {
      condition     = var.enable_interface_endpoints && !var.enable_nat && var.enable_runtime_services && var.enable_neptune
      error_message = "Private operator requires the approved private runtime, endpoint-only egress, and Neptune prerequisites."
    }
    precondition {
      condition     = length(var.private_operator_input_object_arns) == 3 && var.private_operator_run_id != "" && var.private_operator_input_bucket != "" && var.private_operator_input_key == "phase15/operator-input/${var.private_operator_run_id}/manifest.json" && contains(var.private_operator_input_object_arns, "arn:aws:s3:::${var.private_operator_input_bucket}/${var.private_operator_input_key}") && alltrue([for arn in var.private_operator_input_object_arns : startswith(arn, "arn:aws:s3:::") && strcontains(arn, "/phase15/operator-input/${var.private_operator_run_id}/")]) && var.private_operator_evidence_prefix_arn == "arn:aws:s3:::${var.private_operator_evidence_bucket}/phase15/operator-evidence/${var.private_operator_run_id}/" && var.private_operator_evidence_bucket_arn == "arn:aws:s3:::${var.private_operator_evidence_bucket}" && var.private_operator_evidence_kms_key_arn != "" && var.private_operator_auth_secret_arn != "" && var.private_operator_image_index_digest != "" && var.private_operator_image_platform_digest != ""
      error_message = "Enable the operator only with three exact versioned input object ARNs, run-scoped output/KMS bindings, a secret ARN, and a dedicated published image digest."
    }
  }
}
resource "aws_iam_role" "private_operator_execution" {
  count              = var.enable_private_operator ? 1 : 0
  name               = "${local.name}-private-operator-execution"
  assume_role_policy = jsonencode({ Version = "2012-10-17", Statement = [{ Effect = "Allow", Principal = { Service = "ecs-tasks.amazonaws.com" }, Action = "sts:AssumeRole", Condition = { StringEquals = { "aws:SourceAccount" = var.account_id }, ArnLike = { "aws:SourceArn" = local.execution_source_arn } } }] })
  tags               = merge(local.tags, { Role = "private-operator-execution" })
}
resource "aws_iam_role_policy" "private_operator_execution" {
  count = var.enable_private_operator ? 1 : 0
  name  = "${local.name}-private-operator-bootstrap"
  role  = aws_iam_role.private_operator_execution[0].id
  policy = jsonencode({ Version = "2012-10-17", Statement = concat([
    { Effect = "Allow", Action = ["ecr:GetAuthorizationToken"], Resource = "*" },
    { Effect = "Allow", Action = ["ecr:BatchCheckLayerAvailability", "ecr:GetDownloadUrlForLayer", "ecr:BatchGetImage"], Resource = [aws_ecr_repository.app["worker"].arn] },
    { Effect = "Allow", Action = ["logs:CreateLogStream", "logs:PutLogEvents"], Resource = ["${aws_cloudwatch_log_group.private_operator[0].arn}:*"] },
    { Effect = "Allow", Action = ["secretsmanager:GetSecretValue"], Resource = [var.private_operator_auth_secret_arn] }
  ], var.private_operator_secret_kms_key_arn == "" ? [] : [{ Effect = "Allow", Action = ["kms:Decrypt"], Resource = [var.private_operator_secret_kms_key_arn] }]) })
}
resource "aws_security_group" "private_operator_tasks" {
  count       = var.enable_private_operator ? 1 : 0
  name        = "${local.name}-private-operator"
  description = "Private one-shot Phase15 operator; endpoint and runtime service peers only"
  vpc_id      = aws_vpc.main.id
  tags        = merge(local.tags, { Role = "private-operator" })
}
resource "aws_ecs_task_definition" "private_operator" {
  count                    = var.enable_private_operator ? 1 : 0
  family                   = "${local.name}-private-operator"
  requires_compatibilities = ["FARGATE"]
  network_mode             = "awsvpc"
  cpu                      = "1024"
  memory                   = "2048"
  task_role_arn            = aws_iam_role.private_operator_task[0].arn
  execution_role_arn       = aws_iam_role.private_operator_execution[0].arn
  runtime_platform {
    operating_system_family = "LINUX"
    cpu_architecture        = "X86_64"
  }
  container_definitions = jsonencode([{
    name                   = "private-operator", image = "${aws_ecr_repository.app["worker"].repository_url}@sha256:${var.private_operator_image_index_digest}", essential = true,
    entryPoint             = ["/usr/bin/python3.12", "-m"], command = ["scripts.phase14.private_operator_worker"], user = "10001:10001",
    readonlyRootFilesystem = false,
    environment            = [{ name = "SC_OPERATOR_TOKEN_ENV_NAME", value = var.private_operator_token_environment_name }],
    secrets                = [{ name = var.private_operator_token_environment_name, valueFrom = "${var.private_operator_auth_secret_arn}:::${var.private_operator_secret_version_id}" }],
    logConfiguration       = { logDriver = "awslogs", options = { "awslogs-group" = aws_cloudwatch_log_group.private_operator[0].name, "awslogs-region" = var.region, "awslogs-stream-prefix" = "phase15" } }
  }])
  lifecycle {
    precondition {
      condition     = !var.enable_private_operator || local.runtime_secret_receipt_ready
      error_message = "Private operator task registration requires an exact human-approved sanitized receipt and pinned private-operator secret VersionId/source/image binding."
    }
    precondition {
      condition     = var.enable_runtime_services && var.enable_neptune && !var.enable_nat && var.enable_interface_endpoints
      error_message = "The private operator is a runtime-dependent private task; NAT/public execution is forbidden."
    }
  }
  tags = merge(local.tags, { Role = "private-operator" })
}
output "private_operator_task_role_arn" { value = try(aws_iam_role.private_operator_task[0].arn, null) }
output "private_operator_execution_role_arn" { value = try(aws_iam_role.private_operator_execution[0].arn, null) }
output "private_operator_task_definition_arn" { value = try(aws_ecs_task_definition.private_operator[0].arn, null) }
output "private_operator_security_group_id" { value = try(aws_security_group.private_operator_tasks[0].id, null) }
output "private_operator_subnet_ids" { value = var.enable_private_operator ? [for subnet in aws_subnet.app : subnet.id] : [] }
# Separate policy addition; do not widen or replace the existing deployment policy.
# The parent operator still validates request/plan/source hashes before every call.

resource "aws_iam_role_policy" "deployment_private_operator" {
  count = var.deployment_principal_arn != "" && var.enable_private_operator ? 1 : 0
  name  = "${local.name}-deploy-private-operator-one-shot"
  role  = aws_iam_role.deployment[0].id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Sid      = "LaunchOnlyApprovedPrivateOperatorTask"
        Effect   = "Allow"
        Action   = ["ecs:RunTask"]
        Resource = [aws_ecs_task_definition.private_operator[0].arn, aws_ecs_cluster.main.arn]
        Condition = {
          StringEquals = {
            "ecs:cluster"                        = aws_ecs_cluster.main.arn
            "aws:RequestedRegion"                = var.region
            "aws:RequestTag/scholarchain:run-id" = var.private_operator_run_id
          }
          "ForAllValues:StringEquals" = {
            "aws:TagKeys" = ["scholarchain:run-id", "scholarchain:plan-sha256"]
          }
          StringLike = {
            "aws:RequestTag/scholarchain:plan-sha256" = "????????????????????????????????????????????????????????????????"
          }
        }
      },
      {
        Sid      = "StopOnlyTaggedTasksInRuntimeCluster"
        Effect   = "Allow"
        Action   = ["ecs:StopTask"]
        Resource = ["arn:${data.aws_partition.current.partition}:ecs:${var.region}:${var.account_id}:task/${aws_ecs_cluster.main.name}/*"]
        Condition = {
          StringEquals = {
            "ecs:cluster"                         = aws_ecs_cluster.main.arn
            "aws:RequestedRegion"                 = var.region
            "aws:ResourceTag/scholarchain:run-id" = var.private_operator_run_id
          }
          StringLike = {
            "aws:ResourceTag/scholarchain:plan-sha256" = "????????????????????????????????????????????????????????????????"
          }
        }
      },
      {
        Sid      = "DescribeTasksOnlyInRuntimeCluster"
        Effect   = "Allow"
        Action   = ["ecs:DescribeTasks"]
        Resource = ["arn:${data.aws_partition.current.partition}:ecs:${var.region}:${var.account_id}:task/${aws_ecs_cluster.main.name}/*"]
        Condition = {
          StringEquals = {
            "ecs:cluster"         = aws_ecs_cluster.main.arn
            "aws:RequestedRegion" = var.region
          }
        }
      },
      {
        Sid      = "TagOnlyOnOperatorRunTask"
        Effect   = "Allow"
        Action   = ["ecs:TagResource"]
        Resource = ["arn:${data.aws_partition.current.partition}:ecs:${var.region}:${var.account_id}:task/${aws_ecs_cluster.main.name}/*"]
        Condition = {
          StringEquals = {
            "ecs:CreateAction"                   = "RunTask"
            "aws:RequestedRegion"                = var.region
            "aws:RequestTag/scholarchain:run-id" = var.private_operator_run_id
          }
          "ForAllValues:StringEquals" = {
            "aws:TagKeys" = ["scholarchain:run-id", "scholarchain:plan-sha256"]
          }
          StringLike = {
            "aws:RequestTag/scholarchain:plan-sha256" = "????????????????????????????????????????????????????????????????"
          }
        }
      },
      {
        Sid      = "PassOnlyPrivateOperatorRolesToEcsTasks"
        Effect   = "Allow"
        Action   = ["iam:PassRole"]
        Resource = [aws_iam_role.private_operator_task[0].arn, aws_iam_role.private_operator_execution[0].arn]
        Condition = {
          StringEquals = {
            "iam:PassedToService" = "ecs-tasks.amazonaws.com"
            "aws:RequestedRegion" = var.region
          }
        }
      }
    ]
  })
  lifecycle {
    precondition {
      condition = (var.deployment_principal_arn != "" && var.enable_private_operator &&
        var.private_operator_run_id != "" && var.enable_runtime_services &&
      var.enable_interface_endpoints && !var.enable_nat)
      error_message = "One-shot launch requires the dedicated private operator, bounded run id, private runtime, and endpoint-only network."
    }
  }
}



