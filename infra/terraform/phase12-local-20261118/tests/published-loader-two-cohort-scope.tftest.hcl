mock_provider "aws" {}

variables {
  account_id                                   = "001531385091"
  git_sha                                      = "d68194b694961cc2d278c928c822d9d0236a789d"
  enable_published_storage_loader              = true
  enable_published_loader_graph_object_lock    = true
  enable_neptune                               = true
  enable_interface_endpoints                   = true
  published_loader_run_id                      = "run-fc029aea-097d-49e0-8dc0-abaf12f8b78f"
  published_loader_request_bucket              = "scholarchain-local-graph-001531385091"
  published_loader_request_bucket_arn          = "arn:aws:s3:::scholarchain-local-graph-001531385091"
  published_loader_request_key                 = "phase15/loader-input/run-fc029aea-097d-49e0-8dc0-abaf12f8b78f/request.json"
  published_loader_artifact_prefix             = "graph/campaign/two-cohort-fixture/"
  published_loader_output_prefix               = "graph/neptune-load/run_id=run-fc029aea-097d-49e0-8dc0-abaf12f8b78f/"
  published_loader_application_manifest_prefix = "graph/neptune-load-manifests/run_id=run-fc029aea-097d-49e0-8dc0-abaf12f8b78f/"
  published_loader_table_arns = [
    "arn:aws:dynamodb:us-east-2:001531385091:table/scholarchain-local-RunLedger",
    "arn:aws:dynamodb:us-east-2:001531385091:table/scholarchain-local-EntityLinkCache",
    "arn:aws:dynamodb:us-east-2:001531385091:table/scholarchain-local-QuerySession",
    "arn:aws:dynamodb:us-east-2:001531385091:table/scholarchain-local-EvidenceBundle",
    "arn:aws:dynamodb:us-east-2:001531385091:table/scholarchain-local-ArtifactRegistry",
  ]
  published_loader_operator_image_platform_digest = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
  published_loader_operator_image_uri             = "001531385091.dkr.ecr.us-east-2.amazonaws.com/scholarchain-local/worker@sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
  published_loader_operator_image_source_commit   = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
  published_loader_operator_image_source_tree     = "cccccccccccccccccccccccccccccccccccccccc"
  published_loader_operator_source_content_sha256 = "dddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddd"
  published_loader_app_base_source_commit         = "8edcd46c5dde47e29226bbf38a9de9515f5ffea1"
  published_loader_image_platform_digest          = "eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee"
  published_loader_image_uri                      = "001531385091.dkr.ecr.us-east-2.amazonaws.com/scholarchain-local/worker@sha256:eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee"
  published_loader_aws_cli_path                   = "/usr/local/bin/aws"
  published_loader_aws_cli_sha256                 = "ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff"
}

run "legacy_primary_scope_and_csv_retention" {
  command = plan
  override_resource {
    override_during = plan
    target          = aws_s3_bucket.lake["graph"]
    values = {
      id     = "scholarchain-local-graph-001531385091"
      bucket = "scholarchain-local-graph-001531385091"
      arn    = "arn:aws:s3:::scholarchain-local-graph-001531385091"
    }
  }
  override_resource {
    override_during = plan
    target          = aws_ecr_repository.app["worker"]
    values = {
      repository_url = "001531385091.dkr.ecr.us-east-2.amazonaws.com/scholarchain-local/worker"
      arn            = "arn:aws:ecr:us-east-2:001531385091:repository/scholarchain-local/worker"
    }
  }
  override_resource {
    override_during = plan
    target          = aws_dynamodb_table.records["RunLedger"]
    values          = { arn = "arn:aws:dynamodb:us-east-2:001531385091:table/scholarchain-local-RunLedger" }
  }
  override_resource {
    override_during = plan
    target          = aws_dynamodb_table.records["EntityLinkCache"]
    values          = { arn = "arn:aws:dynamodb:us-east-2:001531385091:table/scholarchain-local-EntityLinkCache" }
  }
  override_resource {
    override_during = plan
    target          = aws_dynamodb_table.records["QuerySession"]
    values          = { arn = "arn:aws:dynamodb:us-east-2:001531385091:table/scholarchain-local-QuerySession" }
  }
  override_resource {
    override_during = plan
    target          = aws_dynamodb_table.records["EvidenceBundle"]
    values          = { arn = "arn:aws:dynamodb:us-east-2:001531385091:table/scholarchain-local-EvidenceBundle" }
  }
  override_resource {
    override_during = plan
    target          = aws_dynamodb_table.records["ArtifactRegistry"]
    values          = { arn = "arn:aws:dynamodb:us-east-2:001531385091:table/scholarchain-local-ArtifactRegistry" }
  }

  assert {
    condition = jsondecode(jsonencode(one([for statement in local.published_loader_task_policy.Statement : statement if statement.Sid == "InspectRetentionForExactSealedInputs"]))).Resource == [
      "arn:aws:s3:::scholarchain-local-graph-001531385091/graph/campaign/two-cohort-fixture/*",
      "arn:aws:s3:::scholarchain-local-graph-001531385091/graph/neptune-load/run_id=run-fc029aea-097d-49e0-8dc0-abaf12f8b78f/*"
    ]
    error_message = "Legacy grants must retain artifact and only the primary CSV scope."
  }
  assert {
    condition = jsondecode(jsonencode(one([for statement in local.published_loader_task_policy.Statement : statement if statement.Sid == "ReadPublishedRunAndWriteExactPrefixes"]))).Resource == [
      "arn:aws:s3:::scholarchain-local-graph-001531385091/graph/campaign/two-cohort-fixture/*",
      "arn:aws:s3:::scholarchain-local-graph-001531385091/graph/neptune-load/run_id=run-fc029aea-097d-49e0-8dc0-abaf12f8b78f/*",
      "arn:aws:s3:::scholarchain-local-graph-001531385091/graph/neptune-load-manifests/run_id=run-fc029aea-097d-49e0-8dc0-abaf12f8b78f/*"
    ]
    error_message = "Legacy object access must preserve only the exact artifact, CSV, and manifest paths."
  }
  assert {
    condition     = jsondecode(jsonencode(one([for statement in local.published_loader_task_policy.Statement : statement if statement.Sid == "ReadOneExactLoaderRequestVersion"]))).Resource == ["arn:aws:s3:::scholarchain-local-graph-001531385091/phase15/loader-input/run-fc029aea-097d-49e0-8dc0-abaf12f8b78f/request.json"]
    error_message = "The exact request-key grant must remain unchanged."
  }
}

run "two_exact_csv_retention_scopes" {
  command = plan
  variables { published_loader_additional_run_id = "run-1fe01083-fb80-4cdd-b2f2-a247ddd2bf3c" }
  override_resource {
    override_during = plan
    target          = aws_s3_bucket.lake["graph"]
    values = {
      id     = "scholarchain-local-graph-001531385091"
      bucket = "scholarchain-local-graph-001531385091"
      arn    = "arn:aws:s3:::scholarchain-local-graph-001531385091"
    }
  }
  override_resource {
    override_during = plan
    target          = aws_ecr_repository.app["worker"]
    values = {
      repository_url = "001531385091.dkr.ecr.us-east-2.amazonaws.com/scholarchain-local/worker"
      arn            = "arn:aws:ecr:us-east-2:001531385091:repository/scholarchain-local/worker"
    }
  }
  override_resource {
    override_during = plan
    target          = aws_dynamodb_table.records["RunLedger"]
    values          = { arn = "arn:aws:dynamodb:us-east-2:001531385091:table/scholarchain-local-RunLedger" }
  }
  override_resource {
    override_during = plan
    target          = aws_dynamodb_table.records["EntityLinkCache"]
    values          = { arn = "arn:aws:dynamodb:us-east-2:001531385091:table/scholarchain-local-EntityLinkCache" }
  }
  override_resource {
    override_during = plan
    target          = aws_dynamodb_table.records["QuerySession"]
    values          = { arn = "arn:aws:dynamodb:us-east-2:001531385091:table/scholarchain-local-QuerySession" }
  }
  override_resource {
    override_during = plan
    target          = aws_dynamodb_table.records["EvidenceBundle"]
    values          = { arn = "arn:aws:dynamodb:us-east-2:001531385091:table/scholarchain-local-EvidenceBundle" }
  }
  override_resource {
    override_during = plan
    target          = aws_dynamodb_table.records["ArtifactRegistry"]
    values          = { arn = "arn:aws:dynamodb:us-east-2:001531385091:table/scholarchain-local-ArtifactRegistry" }
  }

  assert {
    condition = jsondecode(jsonencode(one([for statement in local.published_loader_task_policy.Statement : statement if statement.Sid == "InspectRetentionForExactSealedInputs"]))).Resource == [
      "arn:aws:s3:::scholarchain-local-graph-001531385091/graph/campaign/two-cohort-fixture/*",
      "arn:aws:s3:::scholarchain-local-graph-001531385091/graph/neptune-load/run_id=run-fc029aea-097d-49e0-8dc0-abaf12f8b78f/*",
      "arn:aws:s3:::scholarchain-local-graph-001531385091/graph/neptune-load/run_id=run-1fe01083-fb80-4cdd-b2f2-a247ddd2bf3c/*"
    ]
    error_message = "Retention inspection must cover both exact CSV run folders and keep the bounded artifact scope."
  }
  assert {
    condition = jsondecode(jsonencode(one([for statement in local.published_loader_task_policy.Statement : statement if statement.Sid == "ReadPublishedRunAndWriteExactPrefixes"]))).Resource == [
      "arn:aws:s3:::scholarchain-local-graph-001531385091/graph/campaign/two-cohort-fixture/*",
      "arn:aws:s3:::scholarchain-local-graph-001531385091/graph/neptune-load/run_id=run-fc029aea-097d-49e0-8dc0-abaf12f8b78f/*",
      "arn:aws:s3:::scholarchain-local-graph-001531385091/graph/neptune-load/run_id=run-1fe01083-fb80-4cdd-b2f2-a247ddd2bf3c/*",
      "arn:aws:s3:::scholarchain-local-graph-001531385091/graph/neptune-load-manifests/run_id=run-fc029aea-097d-49e0-8dc0-abaf12f8b78f/*",
      "arn:aws:s3:::scholarchain-local-graph-001531385091/graph/neptune-load-manifests/run_id=run-1fe01083-fb80-4cdd-b2f2-a247ddd2bf3c/*"
    ]
    error_message = "Object access must enumerate exactly two CSV and manifest folders."
  }
  assert {
    condition = jsondecode(jsonencode(one([for statement in local.published_loader_task_policy.Statement : statement if statement.Sid == "ListOnlyExactGraphPrefixes"]))).Condition.StringLike["s3:prefix"] == [
      "graph/campaign/two-cohort-fixture/*",
      "graph/neptune-load/run_id=run-fc029aea-097d-49e0-8dc0-abaf12f8b78f/*",
      "graph/neptune-load/run_id=run-1fe01083-fb80-4cdd-b2f2-a247ddd2bf3c/*",
      "graph/neptune-load-manifests/run_id=run-fc029aea-097d-49e0-8dc0-abaf12f8b78f/*",
      "graph/neptune-load-manifests/run_id=run-1fe01083-fb80-4cdd-b2f2-a247ddd2bf3c/*"
    ]
    error_message = "ListBucket must enumerate only fixture plus the two CSV and manifest folders."
  }
  assert {
    condition     = !contains(jsondecode(jsonencode(one([for statement in local.published_loader_task_policy.Statement : statement if statement.Sid == "InspectRetentionForExactSealedInputs"]))).Resource, "arn:aws:s3:::scholarchain-local-graph-001531385091/graph/neptune-load/run_id=*/*") && !contains(jsondecode(jsonencode(one([for statement in local.published_loader_task_policy.Statement : statement if statement.Sid == "InspectRetentionForExactSealedInputs"]))).Resource, "arn:aws:s3:::scholarchain-local-graph-001531385091/graph/unrelated/*")
    error_message = "No all-runs or unrelated retention scope may be granted."
  }
}

run "duplicate_additional_run_rejected" {
  command = plan
  variables { published_loader_additional_run_id = "run-fc029aea-097d-49e0-8dc0-abaf12f8b78f" }
  override_resource {
    override_during = plan
    target          = aws_s3_bucket.lake["graph"]
    values = {
      id     = "scholarchain-local-graph-001531385091"
      bucket = "scholarchain-local-graph-001531385091"
      arn    = "arn:aws:s3:::scholarchain-local-graph-001531385091"
    }
  }
  override_resource {
    override_during = plan
    target          = aws_ecr_repository.app["worker"]
    values = {
      repository_url = "001531385091.dkr.ecr.us-east-2.amazonaws.com/scholarchain-local/worker"
      arn            = "arn:aws:ecr:us-east-2:001531385091:repository/scholarchain-local/worker"
    }
  }
  override_resource {
    override_during = plan
    target          = aws_dynamodb_table.records["RunLedger"]
    values          = { arn = "arn:aws:dynamodb:us-east-2:001531385091:table/scholarchain-local-RunLedger" }
  }
  override_resource {
    override_during = plan
    target          = aws_dynamodb_table.records["EntityLinkCache"]
    values          = { arn = "arn:aws:dynamodb:us-east-2:001531385091:table/scholarchain-local-EntityLinkCache" }
  }
  override_resource {
    override_during = plan
    target          = aws_dynamodb_table.records["QuerySession"]
    values          = { arn = "arn:aws:dynamodb:us-east-2:001531385091:table/scholarchain-local-QuerySession" }
  }
  override_resource {
    override_during = plan
    target          = aws_dynamodb_table.records["EvidenceBundle"]
    values          = { arn = "arn:aws:dynamodb:us-east-2:001531385091:table/scholarchain-local-EvidenceBundle" }
  }
  override_resource {
    override_during = plan
    target          = aws_dynamodb_table.records["ArtifactRegistry"]
    values          = { arn = "arn:aws:dynamodb:us-east-2:001531385091:table/scholarchain-local-ArtifactRegistry" }
  }

  expect_failures = [aws_ecs_task_definition.published_storage_loader]
}

run "invalid_additional_run_rejected" {
  command = plan
  variables { published_loader_additional_run_id = "../all-runs" }
  override_resource {
    override_during = plan
    target          = aws_s3_bucket.lake["graph"]
    values = {
      id     = "scholarchain-local-graph-001531385091"
      bucket = "scholarchain-local-graph-001531385091"
      arn    = "arn:aws:s3:::scholarchain-local-graph-001531385091"
    }
  }
  override_resource {
    override_during = plan
    target          = aws_ecr_repository.app["worker"]
    values = {
      repository_url = "001531385091.dkr.ecr.us-east-2.amazonaws.com/scholarchain-local/worker"
      arn            = "arn:aws:ecr:us-east-2:001531385091:repository/scholarchain-local/worker"
    }
  }
  override_resource {
    override_during = plan
    target          = aws_dynamodb_table.records["RunLedger"]
    values          = { arn = "arn:aws:dynamodb:us-east-2:001531385091:table/scholarchain-local-RunLedger" }
  }
  override_resource {
    override_during = plan
    target          = aws_dynamodb_table.records["EntityLinkCache"]
    values          = { arn = "arn:aws:dynamodb:us-east-2:001531385091:table/scholarchain-local-EntityLinkCache" }
  }
  override_resource {
    override_during = plan
    target          = aws_dynamodb_table.records["QuerySession"]
    values          = { arn = "arn:aws:dynamodb:us-east-2:001531385091:table/scholarchain-local-QuerySession" }
  }
  override_resource {
    override_during = plan
    target          = aws_dynamodb_table.records["EvidenceBundle"]
    values          = { arn = "arn:aws:dynamodb:us-east-2:001531385091:table/scholarchain-local-EvidenceBundle" }
  }
  override_resource {
    override_during = plan
    target          = aws_dynamodb_table.records["ArtifactRegistry"]
    values          = { arn = "arn:aws:dynamodb:us-east-2:001531385091:table/scholarchain-local-ArtifactRegistry" }
  }

  expect_failures = [aws_ecs_task_definition.published_storage_loader]
}
