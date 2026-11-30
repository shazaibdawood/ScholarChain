# Mock-provider policy regressions for infra/terraform/phase12-local-20261118.
# The orchestrator copies this file into `tests/terraform_policy_branches/` in
# an isolated copy of that module, then runs Terraform 1.17.0 from that module
# root with `terraform test -test-directory=tests/terraform_policy_branches`.
# All account IDs, bucket names, object keys, ARNs, and role identities below
# are synthetic fixtures. Every run uses command=plan and mock_provider only.

mock_provider "aws" {
  mock_data "aws_partition" {
    defaults = { partition = "aws", dns_suffix = "amazonaws.com" }
  }
}

variables {
  account_id = "001234567890"
  git_sha    = "b34cbb37496a2c2d0d1b7b79296ef93c05267f95"
}

override_resource {
  target          = aws_dynamodb_table.records["ArtifactRegistry"]
  override_during = plan
  values          = { arn = "arn:aws:dynamodb:us-east-2:001234567890:table/scholarchain-local-ArtifactRegistry" }
}

override_resource {
  target          = aws_dynamodb_table.records["QuerySession"]
  override_during = plan
  values          = { arn = "arn:aws:dynamodb:us-east-2:001234567890:table/scholarchain-local-QuerySession" }
}

override_resource {
  target          = aws_s3_bucket.lake["semantic-context"]
  override_during = plan
  values          = { arn = "arn:aws:s3:::scholarchain-local-semantic-context-001234567890" }
}

override_resource {
  target          = aws_s3_bucket.lake["artifacts"]
  override_during = plan
  values          = { arn = "arn:aws:s3:::scholarchain-local-artifacts-001234567890" }
}

override_resource {
  target          = aws_s3_bucket.lake["reports"]
  override_during = plan
  values          = { arn = "arn:aws:s3:::scholarchain-local-reports-001234567890", bucket = "scholarchain-local-reports-001234567890", id = "scholarchain-local-reports-001234567890" }
}

override_resource {
  target          = aws_kms_key.data
  override_during = plan
  values          = { arn = "arn:aws:kms:us-east-2:001234567890:key/00000000-0000-4000-8000-000000000001", id = "00000000-0000-4000-8000-000000000001" }
}

override_resource {
  target          = aws_sfn_state_machine.bounded
  override_during = plan
  values          = { arn = "arn:aws:states:us-east-2:001234567890:stateMachine:scholarchain-local-bounded-workflow" }
}

override_resource {
  target          = aws_iam_role.task["synthesis"]
  override_during = plan
  values          = { arn = "arn:aws:iam::001234567890:role/synthetic-synthesis-policy-test" }
}
override_resource {
  target          = aws_iam_role.task["vector"]
  override_during = plan
  values          = { arn = "arn:aws:iam::001234567890:role/synthetic-vector" }
}

override_resource {
  target          = aws_iam_role.task["worker"]
  override_during = plan
  values          = { arn = "arn:aws:iam::001234567890:role/synthetic-worker-policy-test" }
}

override_resource {
  target          = aws_neptune_cluster.main[0]
  override_during = plan
  values          = { endpoint = "synthetic.invalid", cluster_resource_id = "synthetic-neptune-resource" }
}

override_resource {
  target          = aws_s3vectors_index.semantic["researcher-profile-v1"]
  override_during = plan
  values          = { index_arn = "arn:aws:s3vectors:us-east-2:001234567890:bucket/synthetic-vectors/index/researcher-profile-v1" }
}

override_resource {
  target          = aws_s3vectors_index.semantic["collaboration-community-v1"]
  override_during = plan
  values          = { index_arn = "arn:aws:s3vectors:us-east-2:001234567890:bucket/synthetic-vectors/index/collaboration-community-v1" }
}

override_resource {
  target          = aws_s3vectors_index.semantic["paper-abstract-v1"]
  override_during = plan
  values          = { index_arn = "arn:aws:s3vectors:us-east-2:001234567890:bucket/synthetic-vectors/index/paper-abstract-v1" }
}

override_resource {
  target          = aws_s3vectors_index.semantic["collaboration-path-v1"]
  override_during = plan
  values          = { index_arn = "arn:aws:s3vectors:us-east-2:001234567890:bucket/synthetic-vectors/index/collaboration-path-v1" }
}

override_resource {
  target          = aws_s3vectors_index.semantic["topic-institution-summary-v1"]
  override_during = plan
  values          = { index_arn = "arn:aws:s3vectors:us-east-2:001234567890:bucket/synthetic-vectors/index/topic-institution-summary-v1" }
}

run "optional_endpoints_off_keep_default_off_and_refuse_unconfigured" {
  command = plan

  assert {
    condition     = var.enable_interface_endpoints == false && var.enable_runtime_services == false
    error_message = "Policy evaluation must keep optional interface endpoints and ECS runtime services disabled by default."
  }
  assert {
    condition     = length(aws_vpc_endpoint.interface) == 0
    error_message = "Disabled optional endpoints must not create interface endpoints."
  }
  assert {
    condition     = jsondecode(local.bedrock_runtime_endpoint_policy).Statement == [{ Sid = "DenyUnconfiguredModels", Effect = "Deny", Action = "*", Resource = "*", Principal = "*" }]
    error_message = "An empty approved-model list must retain the exact deny-all Bedrock runtime endpoint policy."
  }
  assert {
    condition     = jsondecode(local.states_endpoint_policy).Statement == [{ Sid = "DenyUnconfiguredWorkflow", Effect = "Deny", Action = "*", Resource = "*", Principal = "*" }]
    error_message = "An unconfigured workflow must retain the exact deny-all Step Functions endpoint policy."
  }
}

run "enabled_endpoints_bind_policy_to_correct_services_without_runtime_activation" {
  command = plan
  variables {
    enable_interface_endpoints      = true
    enable_bedrock_endpoint         = true
    enable_bedrock_runtime_endpoint = true
    enable_states_endpoint          = true
  }

  assert {
    condition = (aws_vpc_endpoint.interface["bedrock"].service_name == "com.amazonaws.us-east-2.bedrock" &&
      aws_vpc_endpoint.interface["bedrock"].policy == local.bedrock_endpoint_policy &&
      aws_vpc_endpoint.interface["bedrock-runtime"].service_name == "com.amazonaws.us-east-2.bedrock-runtime" &&
      aws_vpc_endpoint.interface["states"].service_name == "com.amazonaws.us-east-2.states"
    )
    error_message = "Bedrock Runtime and Step Functions policies must attach to their corresponding regional service endpoints."
  }
  assert {
    condition     = var.enable_runtime_services == false
    error_message = "Enabling optional endpoint flags must not activate ECS runtime services."
  }
  assert {
    condition     = toset(keys(aws_ecs_service.service)) == toset(["graph", "vector", "query", "ranking", "synthesis", "verification", "worker"]) && alltrue([for service in aws_ecs_service.service : service.desired_count == 0])
    error_message = "Endpoint configuration alone must keep all seven default ECS service blocks at desired_count zero."
  }
  assert {
    condition = (jsondecode(aws_vpc_endpoint.interface["bedrock-runtime"].policy).Statement[0] == {
      Sid = "DenyUnconfiguredModels", Effect = "Deny", Action = "*", Resource = "*", Principal = "*"
      } && jsondecode(aws_vpc_endpoint.interface["states"].policy).Statement[0] == {
      Sid = "DenyUnconfiguredWorkflow", Effect = "Deny", Action = "*", Resource = "*", Principal = "*"
    })
    error_message = "Enabling endpoints with empty model/workflow bindings must preserve both deny policies."
  }
}

run "disabled_interface_endpoints_ignore_optional_service_flags" {
  command = plan
  variables {
    enable_interface_endpoints      = false
    enable_bedrock_endpoint         = true
    enable_bedrock_runtime_endpoint = true
    enable_states_endpoint          = true
  }

  assert {
    condition     = length(aws_vpc_endpoint.interface) == 0 && !var.enable_runtime_services
    error_message = "Optional endpoint flags must create no endpoints while interface endpoints and runtime services remain disabled."
  }
}

run "configured_model_and_workflow_policies_are_exact" {
  command = plan
  variables {
    enable_interface_endpoints          = true
    enable_bedrock_runtime_endpoint     = true
    enable_states_endpoint              = true
    approved_bedrock_model_arns_by_role = { synthesis = ["arn:aws:bedrock:us-east-2::foundation-model/synthetic-model-v1"] }
    worker_state_machine_arn            = "arn:aws:states:us-east-2:001234567890:stateMachine:scholarchain-local-bounded-workflow"
    worker_execution_name_prefix        = "job-"
  }

  assert {
    condition = jsondecode(aws_vpc_endpoint.interface["bedrock-runtime"].policy).Statement == [{
      Sid       = "ApprovedSynthesisModels", Effect = "Allow", Action = ["bedrock:InvokeModel"],
      Resource  = ["arn:aws:bedrock:us-east-2::foundation-model/synthetic-model-v1"],
      Principal = { AWS = aws_iam_role.task["synthesis"].arn },
      Condition = { StringEquals = { "aws:PrincipalArn" = aws_iam_role.task["synthesis"].arn, "aws:RequestedRegion" = "us-east-2" } }
    }]
    error_message = "Configured Bedrock endpoint access must name only the exact model, synthesis role, and Ohio region."
  }
  assert {
    condition = jsondecode(aws_vpc_endpoint.interface["states"].policy).Statement == [
      {
        Sid       = "WorkerExactWorkflow", Effect = "Allow", Action = ["states:DescribeStateMachine", "states:StartExecution"],
        Resource  = "arn:aws:states:us-east-2:001234567890:stateMachine:scholarchain-local-bounded-workflow",
        Principal = { AWS = aws_iam_role.task["worker"].arn },
        Condition = { StringEquals = { "aws:PrincipalArn" = aws_iam_role.task["worker"].arn, "aws:RequestedRegion" = "us-east-2" } }
      },
      {
        Sid       = "WorkerExecutionNamespace", Effect = "Allow", Action = ["states:DescribeExecution"],
        Resource  = "arn:aws:states:us-east-2:001234567890:execution:scholarchain-local-bounded-workflow:job-*",
        Principal = { AWS = aws_iam_role.task["worker"].arn },
        Condition = { StringEquals = { "aws:PrincipalArn" = aws_iam_role.task["worker"].arn, "aws:RequestedRegion" = "us-east-2" } }
      }
    ]
    error_message = "Configured workflow access must contain exactly the two worker actions and job-* execution namespace."
  }
}

run "vector_reader_keeps_base_scope_and_gates_text_and_kms" {
  command = plan
  variables {
    enable_neptune           = true
    runtime_text_object_arns = ["arn:aws:s3:::scholarchain-local-reports-001234567890/semantic-context/text/run_id=synthetic-run/content=aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa/chunk=chunk-0001.json"]
    production_config_json_by_role = {
      vector = file("test-fixtures/verification-base.json")
    }
    secret_arns = {
      "vector/SCHOLARCHAIN_VECTOR_TOKEN"            = "arn:aws:secretsmanager:us-east-2:001234567890:secret:synthetic-vector-token"
      "vector/SCHOLARCHAIN_TLS_SERVER_KEYSTORE_B64" = "arn:aws:secretsmanager:us-east-2:001234567890:secret:synthetic-vector-server-keystore-b64"
      "vector/SCHOLARCHAIN_TLS_SERVER_PASSWORD"     = "arn:aws:secretsmanager:us-east-2:001234567890:secret:synthetic-vector-server-password"
      "vector/SCHOLARCHAIN_TLS_PEER_TRUST_B64"      = "arn:aws:secretsmanager:us-east-2:001234567890:secret:synthetic-vector-peer-trust-b64"
      "vector/SCHOLARCHAIN_TLS_PEER_PASSWORD"       = "arn:aws:secretsmanager:us-east-2:001234567890:secret:synthetic-vector-peer-password"
    }
  }

  assert {
    condition = jsondecode(aws_iam_role_policy.vector_reader.policy).Statement[0] == {
      Effect   = "Allow", Action = ["s3vectors:QueryVectors", "s3vectors:GetVectors"],
      Resource = [for i in aws_s3vectors_index.semantic : i.index_arn]
    }
    error_message = "Vector reader base S3 Vectors actions and exact index resources must remain unchanged."
  }
  assert {
    condition = jsonencode(jsondecode(aws_iam_role_policy.vector_reader.policy).Statement[1]) == jsonencode({
      Effect   = "Allow", Action = ["s3:GetObjectVersion"],
      Resource = var.runtime_text_object_arns
      }) && jsonencode(jsondecode(aws_iam_role_policy.vector_reader.policy).Statement[2]) == jsonencode({
      Effect   = "Allow", Action = ["kms:Decrypt"],
      Resource = [aws_kms_key.data.arn],
      Condition = { StringEquals = {
        "kms:ViaService"                   = "s3.us-east-2.amazonaws.com",
        "kms:CallerAccount"                = "001234567890",
        "kms:EncryptionContext:aws:s3:arn" = "arn:aws:s3:::scholarchain-local-reports-001234567890"
      } }
    })
    error_message = "Configured vector text must grant only exact version reads and reports-context KMS decrypt."
  }
  assert {
    condition = jsonencode(jsondecode(aws_iam_role_policy.vector_writer.policy).Statement[4]) == jsonencode({
      Effect   = "Allow", Action = ["s3:GetObject", "s3:GetObjectVersion", "s3:PutObject"],
      Resource = var.runtime_text_object_arns
      }) && jsonencode(jsondecode(aws_iam_role_policy.vector_writer.policy).Statement[5]) == jsonencode({
      Effect   = "Allow", Action = ["kms:Decrypt", "kms:GenerateDataKey"],
      Resource = [aws_kms_key.data.arn],
      Condition = { StringEquals = {
        "kms:ViaService"                   = "s3.us-east-2.amazonaws.com",
        "kms:CallerAccount"                = "001234567890",
        "kms:EncryptionContext:aws:s3:arn" = "arn:aws:s3:::scholarchain-local-reports-001234567890"
      } }
    })
    error_message = "Configured vector ingestion text grants must preserve the exact read/version/write actions and constrained KMS use."
  }
}

run "empty_runtime_text_binding_adds_no_vector_text_or_kms_statement" {
  command = plan

  assert {
    condition = (length(jsondecode(aws_iam_role_policy.vector_reader.policy).Statement) == 3 &&
      length(jsondecode(aws_iam_role_policy.vector_writer.policy).Statement) == 4
    )
    error_message = "Empty optional runtime text bindings must omit both added S3 and KMS statements while keeping existing policy statements."
  }
}

run "published_reads_deny_empty_and_scope_configured_objects" {
  command = plan
  variables {
    enable_neptune = true
    published_object_arns_by_role = {
      graph   = [],
      vector  = ["arn:aws:s3:::scholarchain-local-reports-001234567890/reports/published/run_id=synthetic-run/manifest.json"],
      ranking = [],
      worker  = []
    }
    production_config_json_by_role = {
      vector = file("test-fixtures/verification-base.json")
    }
    secret_arns = {
      "vector/SCHOLARCHAIN_VECTOR_TOKEN"            = "arn:aws:secretsmanager:us-east-2:001234567890:secret:synthetic-vector-token"
      "vector/SCHOLARCHAIN_TLS_SERVER_KEYSTORE_B64" = "arn:aws:secretsmanager:us-east-2:001234567890:secret:synthetic-vector-server-keystore-b64"
      "vector/SCHOLARCHAIN_TLS_SERVER_PASSWORD"     = "arn:aws:secretsmanager:us-east-2:001234567890:secret:synthetic-vector-server-password"
      "vector/SCHOLARCHAIN_TLS_PEER_TRUST_B64"      = "arn:aws:secretsmanager:us-east-2:001234567890:secret:synthetic-vector-peer-trust-b64"
      "vector/SCHOLARCHAIN_TLS_PEER_PASSWORD"       = "arn:aws:secretsmanager:us-east-2:001234567890:secret:synthetic-vector-peer-password"
    }
  }

  assert {
    condition     = jsondecode(aws_iam_role_policy.published_object_reads["graph"].policy).Statement == [{ Effect = "Deny", Action = "s3:GetObjectVersion", Resource = "*" }]
    error_message = "An empty published-object binding must remain an exact deny for graph."
  }
  assert {
    condition = jsondecode(aws_iam_role_policy.published_object_reads["vector"].policy).Statement == [
      { Effect = "Allow", Action = ["s3:GetObjectVersion"], Resource = ["arn:aws:s3:::scholarchain-local-reports-001234567890/reports/published/run_id=synthetic-run/manifest.json"] },
      {
        Effect = "Allow", Action = ["kms:Decrypt"], Resource = [aws_kms_key.data.arn],
        Condition = { StringEquals = {
          "kms:ViaService"                   = "s3.us-east-2.amazonaws.com",
          "kms:CallerAccount"                = "001234567890",
          "kms:EncryptionContext:aws:s3:arn" = "arn:aws:s3:::scholarchain-local-reports-001234567890"
        } }
      }
    ]
    error_message = "Configured published reads must use exact versioned object ARNs and reports-bucket S3-context KMS decrypt."
  }
}
