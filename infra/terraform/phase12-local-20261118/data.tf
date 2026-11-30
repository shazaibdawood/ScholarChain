resource "aws_kms_key" "data" {
  description             = "${local.name} data and log encryption"
  deletion_window_in_days = 30
  enable_key_rotation     = true
  policy = jsonencode({ Version = "2012-10-17", Statement = [
    { Sid = "AccountRootAdministration", Effect = "Allow", Principal = { AWS = "arn:aws:iam::${var.account_id}:root" }, Action = "kms:*", Resource = "*" },
    { Sid = "CloudWatchLogsUseForEncryption", Effect = "Allow", Principal = { Service = "logs.${var.region}.amazonaws.com" }, Action = ["kms:Encrypt", "kms:Decrypt", "kms:ReEncrypt*", "kms:GenerateDataKey*", "kms:DescribeKey"], Resource = "*", Condition = { StringEquals = { "aws:SourceAccount" = var.account_id }, ArnLike = { "kms:EncryptionContext:aws:logs:arn" = "arn:aws:logs:${var.region}:${var.account_id}:log-group:/scholarchain/${var.environment}/*" } } },
    {
      Sid       = "S3VectorsIndexingDecrypt"
      Effect    = "Allow"
      Principal = { Service = "indexing.s3vectors.amazonaws.com" }
      Action    = ["kms:Decrypt"]
      Resource  = "*"
      Condition = {
        StringEquals = { "aws:SourceAccount" = var.account_id }
        ArnLike = {
          "aws:SourceArn" = concat(
            ["arn:aws:s3vectors:${var.region}:${var.account_id}:bucket/${local.name}-semantic-${var.account_id}"],
            [for index_name in sort(tolist(local.vector_indexes)) : "arn:aws:s3vectors:${var.region}:${var.account_id}:bucket/${local.name}-semantic-${var.account_id}/index/${index_name}"]
          )
        }
        "ForAnyValue:StringEquals" = {
          "kms:EncryptionContextKeys" = ["aws:s3vectors:arn", "aws:s3vectors:resource-id"]
        }
      }
    }
  ] })
  tags = local.tags
  lifecycle {
    prevent_destroy = true
  }
}
resource "aws_kms_alias" "data" {
  name          = "alias/${local.name}-data"
  target_key_id = aws_kms_key.data.key_id
}
resource "aws_s3_bucket" "lake" {
  for_each            = local.zones
  bucket              = "${local.name}-${each.key}-${var.account_id}"
  object_lock_enabled = each.key == "graph"
  force_destroy       = false
  tags                = merge(local.tags, { DataZone = each.key })
  lifecycle {
    prevent_destroy = true
  }
}
resource "aws_s3_bucket_public_access_block" "lake" {
  for_each                = aws_s3_bucket.lake
  bucket                  = each.value.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}
resource "aws_s3_bucket_versioning" "lake" {
  for_each = aws_s3_bucket.lake
  bucket   = each.value.id
  versioning_configuration {
    status = "Enabled"
  }
}
resource "aws_s3_bucket_object_lock_configuration" "published_loader_graph" {
  count  = var.enable_published_loader_graph_object_lock ? 1 : 0
  bucket = aws_s3_bucket.lake["graph"].id

  rule {
    default_retention {
      mode = "COMPLIANCE"
      days = 7
    }
  }

  depends_on = [aws_s3_bucket_versioning.lake["graph"]]
}
resource "aws_s3_bucket_server_side_encryption_configuration" "lake" {
  for_each = aws_s3_bucket.lake
  bucket   = each.value.id
  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm     = "aws:kms"
      kms_master_key_id = aws_kms_key.data.arn
    }
    bucket_key_enabled = true
  }
}
resource "aws_s3_bucket_policy" "tls" {
  for_each = aws_s3_bucket.lake
  bucket   = each.value.id
  policy = jsonencode({ Version = "2012-10-17", Statement = concat(
    [{ Sid = "DenyInsecureTransport", Effect = "Deny", Principal = "*", Action = "s3:*", Resource = [each.value.arn, "${each.value.arn}/*"], Condition = { Bool = { "aws:SecureTransport" = "false" } } }],
    each.key == "graph" && var.seal_graph_source_prefix ? [{ Sid = "DenyMutationOfAcceptedNeptuneSource", Effect = "Deny", Principal = "*", Action = ["s3:PutObject", "s3:DeleteObject", "s3:DeleteObjectVersion"], Resource = [for prefix in var.sealed_graph_source_prefixes : "${each.value.arn}/${prefix}*"] }] : []
  ) })
  lifecycle {
    precondition {
      condition     = each.key != "graph" || !var.seal_graph_source_prefix || (can(regex("^[0-9a-f]{64}$", var.accepted_publication_receipt)) && length(var.sealed_graph_source_prefixes) > 0 && alltrue([for prefix in var.sealed_graph_source_prefixes : can(regex("^graph/neptune-load/run_id=[^/]+/content=[0-9a-f]{64}/$", prefix))]))
      error_message = "Graph-source seal requires an accepted publication receipt digest and concrete run/content-hash CSV prefixes."
    }
  }
}

variable "sealed_graph_source_prefixes" {
  type        = list(string)
  default     = []
  description = "Concrete accepted Neptune CSV prefixes, each graph/neptune-load/run_id=<runId>/content=<sha256>/. Supplied only after publication review."
  validation {
    condition = alltrue([for prefix in var.sealed_graph_source_prefixes :
      can(regex("^graph/neptune-load/run_id=[^/*?]+/content=[0-9a-f]{64}/$", prefix)) &&
      !strcontains(prefix, "..") && !strcontains(prefix, "\\")
    ])
    error_message = "Each sealed prefix must be a concrete graph/neptune-load run/content-hash prefix without wildcards or traversal."
  }
}
resource "aws_s3_bucket_lifecycle_configuration" "intermediate" {
  for_each = { for k, b in aws_s3_bucket.lake : k => b if k != "graph"
  }
  bucket = each.value.id
  rule {
    id     = "expire-disposable-intermediate-only"
    status = "Enabled"
    filter {
      prefix = "intermediate/"
    }
    expiration {
      days = var.intermediate_retention_days
    }
    noncurrent_version_expiration {
      noncurrent_days = var.intermediate_retention_days
    }
  }
}
resource "aws_neptune_subnet_group" "main" {
  count      = var.enable_neptune ? 1 : 0
  name       = "${local.name}-graph"
  subnet_ids = [for subnet in aws_subnet.data : subnet.id]
  tags       = local.tags
}
resource "aws_neptune_cluster_parameter_group" "main" {
  count       = var.enable_neptune ? 1 : 0
  name        = "${local.name}-graph"
  family      = "neptune1.4"
  description = "Neptune 1.4 cluster parameter family"
  parameter {
    name         = "neptune_query_timeout"
    value        = "120000"
    apply_method = "pending-reboot"
  }
  tags = local.tags
}
resource "aws_neptune_parameter_group" "main" {
  count       = var.enable_neptune ? 1 : 0
  name        = "${local.name}-graph-instance"
  family      = "neptune1.4"
  description = "Neptune 1.4 instance parameter family"
  tags        = local.tags
}
resource "aws_neptune_cluster" "main" {
  count                                = var.enable_neptune ? 1 : 0
  cluster_identifier                   = "${local.name}-graph"
  engine                               = "neptune"
  engine_version                       = "1.4.5.0"
  neptune_subnet_group_name            = aws_neptune_subnet_group.main[0].name
  vpc_security_group_ids               = [aws_security_group.neptune.id]
  storage_encrypted                    = true
  kms_key_arn                          = aws_kms_key.data.arn
  backup_retention_period              = 7
  iam_database_authentication_enabled  = true
  iam_roles                            = [aws_iam_role.neptune_s3_loader.arn]
  neptune_cluster_parameter_group_name = aws_neptune_cluster_parameter_group.main[0].name
  deletion_protection                  = var.deletion_protection
  skip_final_snapshot                  = false
  final_snapshot_identifier            = "${local.name}-graph-final-${substr(var.git_sha, 0, 12)}"
  tags                                 = local.tags
  lifecycle {
    prevent_destroy = true
    precondition {
      condition     = !var.enable_neptune || var.neptune_instance_class != ""
      error_message = "Enabled Neptune needs a selected supported instance class."
    }
    precondition {
      condition     = !local.persistent || var.deletion_protection
      error_message = "Persistent environments require Neptune deletion protection."
    }
    precondition {
      condition     = var.deletion_protection
      error_message = "Neptune deletion protection cannot be disabled by this configuration."
    }
  }
}
resource "aws_neptune_cluster_instance" "main" {
  count                        = var.enable_neptune ? 1 : 0
  identifier                   = "${local.name}-graph-1"
  cluster_identifier           = aws_neptune_cluster.main[0].id
  instance_class               = var.neptune_instance_class
  engine                       = "neptune"
  neptune_parameter_group_name = aws_neptune_parameter_group.main[0].name
  publicly_accessible          = false
  tags                         = local.tags
  lifecycle {
    prevent_destroy = true
  }
}
resource "aws_dynamodb_table" "records" {
  for_each     = local.dynamo
  name         = "${local.name}-${each.key}"
  billing_mode = "PAY_PER_REQUEST"
  hash_key     = each.value.hash
  range_key    = each.value.range
  attribute {
    name = each.value.hash
    type = "S"
  }
  attribute {
    name = each.value.range
    type = "S"
  }
  point_in_time_recovery {
    enabled = true
  }
  server_side_encryption {
    enabled     = true
    kms_key_arn = aws_kms_key.data.arn
  }
  dynamic "ttl" {
    for_each = each.value.ttl ? [1] : []
    content {
      attribute_name = "expires_at"
      enabled        = true
    }
  }
  deletion_protection_enabled = var.deletion_protection
  tags                        = local.tags
  lifecycle {
    prevent_destroy = true
    precondition {
      condition     = var.deletion_protection
      error_message = "DynamoDB deletion protection cannot be disabled by this configuration."
    }
  }
}
resource "aws_s3vectors_vector_bucket" "semantic" {
  vector_bucket_name = "${local.name}-semantic-${var.account_id}"
  force_destroy      = false
  encryption_configuration {
    sse_type    = "aws:kms"
    kms_key_arn = aws_kms_key.data.arn
  }
  tags = local.tags
  lifecycle {
    prevent_destroy = true
  }
}
resource "aws_s3vectors_index" "semantic" {
  for_each           = local.vector_indexes
  vector_bucket_name = aws_s3vectors_vector_bucket.semantic.vector_bucket_name
  index_name         = each.key
  data_type          = "float32"
  dimension          = local.foundation_vector_dimension
  distance_metric    = "cosine"
  metadata_configuration {
    non_filterable_metadata_keys = ["textS3Uri", "textVersionId", "textHash", "textBytes", "sourceSnapshot", "policyVersion", "identityResolutionHash", "sourceHash", "policyHash", "codeHash"]
  }
  tags = merge(local.tags, { ModelVersion = local.foundation_vector_identity.modelVersion, ModelIdentity = local.foundation_vector_identity.modelIdentity }, var.foundation_vector_profile == "bedrock-titan-v2-512" ? { ModelArtifactKind = "descriptor" } : {})
  lifecycle {
    prevent_destroy = true
    precondition {
      condition     = local.foundation_vector_identity.modelVersion == local.expected_foundation_vector_model_version
      error_message = "The selected foundation vector profile must match its accepted model identity receipt."
    }
  }
}
