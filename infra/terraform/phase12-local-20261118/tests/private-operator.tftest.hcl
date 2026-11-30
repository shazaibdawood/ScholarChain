variables {
  account_id = "001531385091"
  git_sha    = "d68194b694961cc2d278c928c822d9d0236a789d"
  secret_arns = {
    "verification/SCHOLARCHAIN_VERIFICATION_TOKEN"      = "arn:aws:secretsmanager:us-east-2:001531385091:secret:synthetic-verification-token"
    "verification/SCHOLARCHAIN_TLS_SERVER_KEYSTORE_B64" = "arn:aws:secretsmanager:us-east-2:001531385091:secret:synthetic-server-keystore-b64"
    "verification/SCHOLARCHAIN_TLS_SERVER_PASSWORD"     = "arn:aws:secretsmanager:us-east-2:001531385091:secret:synthetic-server-keystore-password"
    "verification/SCHOLARCHAIN_TLS_PEER_TRUST_B64"      = "arn:aws:secretsmanager:us-east-2:001531385091:secret:synthetic-peer-trust-b64"
    "verification/SCHOLARCHAIN_TLS_PEER_PASSWORD"       = "arn:aws:secretsmanager:us-east-2:001531385091:secret:synthetic-peer-trust-password"
  }
  production_config_json_by_role = {
    verification = jsonencode({
      scholarchain = {
        production = {
          role             = "verification"
          bindHost         = "0.0.0.0"
          port             = 8080
          allowNonLoopback = true
          rpcTargets       = {}
          rpcTargetHosts   = []
          credentialBindings = [{
            envName     = "SCHOLARCHAIN_VERIFICATION_TOKEN"
            principalId = "service:verification"
            scopes      = ["internal:verification"]
          }]
          region = "us-east-2"
          physicalTables = {
            RunLedger        = "scholarchain-local-RunLedger"
            EntityLinkCache  = "scholarchain-local-EntityLinkCache"
            QuerySession     = "scholarchain-local-QuerySession"
            EvidenceBundle   = "scholarchain-local-EvidenceBundle"
            ArtifactRegistry = "scholarchain-local-ArtifactRegistry"
          }
          indexes = {
            "researcher-profile-v1"        = "researcher-profile-v1"
            "collaboration-community-v1"   = "collaboration-community-v1"
            "paper-abstract-v1"            = "paper-abstract-v1"
            "collaboration-path-v1"        = "collaboration-path-v1"
            "topic-institution-summary-v1" = "topic-institution-summary-v1"
          }
          embeddingModelId        = "sentence-transformers/all-MiniLM-L6-v2"
          embeddingModelRevision  = "1110a243fdf4706b3f48f1d95db1a4f5529b4d41"
          embeddingArtifactSha256 = "6fd5d72fe4589f189f8ebc006442dbb529bb7ce38f8082112682524616046452"
          embeddingLicenseId      = "Apache-2.0"
          embeddingDimension      = 384
          embeddingSettings = {
            normalization    = "l2"
            pooling          = "attention-mask-mean"
            inputLimitTokens = "256"
            chunkerVersion   = "unicode-utf8-codepoint-v1"
            templateVersion  = "phase8-template-v1"
            settingsHash     = "1f6e0b43457af0de62578e61de51d87cb7cee0a98d47ed074e5b7f375691ab7e"
          }
          runtime = {
            credentialMode                           = "ecs-task-role"
            awsCredentialEnvironmentNames            = {}
            ecsCredentialsRelativeUriEnvironmentName = "AWS_CONTAINER_CREDENTIALS_RELATIVE_URI"
            accountId                                = "001531385091"
            taskRoleArn                              = "arn:aws:iam::001531385091:role/synthetic-verification"
            storage = {
              evidenceBucket = "scholarchain-local-reports-001531385091"
              evidencePrefix = "reports/phase6/"
              metricIndexBindings = {
                "researcher-profile-v1"        = "researcher-profile-v1"
                "collaboration-community-v1"   = "collaboration-community-v1"
                "paper-abstract-v1"            = "paper-abstract-v1"
                "collaboration-path-v1"        = "collaboration-path-v1"
                "topic-institution-summary-v1" = "topic-institution-summary-v1"
              }
              semanticModelId         = "f56dae01210b8de3a6b78bd2e0e645635c5c2ab8f2728aceb57dc81ba6da6712"
              semanticDimension       = 384
              maximumRequestBytes     = 65536
              maximumResponseBytes    = 65536
              maximumRequests         = 4
              maxScopeBytes           = 1048576
              scopeTimeoutMillis      = 10000
              perRequestTimeoutMillis = 3000
            }
            publishedRun = {
              bucket = "scholarchain-local-reports-001531385091"
              prefix = "reports/phase6/"
              fixture = {
                key       = "reports/phase6/synthetic-fixture.json"
                versionId = "synthetic-fixture-version"
                sha256    = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
                bytes     = 1
                sources = [{
                  uri       = "s3://scholarchain-local-reports-001531385091/reports/phase6/synthetic-source.json"
                  versionId = "synthetic-source-version"
                  sha256    = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
                  bytes     = 1
                }]
              }
              fixtureSha256 = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
              expectedRun = {
                runId                  = "run-role-config-synthetic"
                sourceSnapshot         = "synthetic-role-config-source"
                policyVersion          = "synthetic-policy-v1"
                windowLabel            = null
                windowStart            = null
                windowEnd              = null
                sourceHash             = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
                identityResolutionHash = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
                policyHash             = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
                codeHash               = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
                buildHash              = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
              }
              expectedProof = {
                evidenceRun             = "synthetic-role-config-proof"
                runId                   = "run-role-config-synthetic"
                bindingFileSha256       = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
                relationInventorySha256 = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
                artifactInventorySha256 = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
                storageAuditSha256      = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
                files                   = [{ path = "synthetic-proof.json", bytes = 1, sha256 = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa" }]
              }
              proofObjectsByPath = {
                "synthetic-proof.json" = {
                  uri       = "s3://scholarchain-local-reports-001531385091/reports/phase6/synthetic-proof.json"
                  versionId = "synthetic-proof-version"
                  sha256    = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
                  bytes     = 1
                }
              }
              maxFixtureBytes     = 1024
              maxProofObjectBytes = 1024
            }
            neptuneEndpoint  = "https://synthetic.invalid:8182"
            vectorBucketName = "scholarchain-local-semantic-001531385091"
            vectorIndexes = [
              { name = "researcher-profile-v1", dimension = 384, modelVersion = "f56dae01210b8de3a6b78bd2e0e645635c5c2ab8f2728aceb57dc81ba6da6712", distanceMetric = "cosine" },
              { name = "collaboration-community-v1", dimension = 384, modelVersion = "f56dae01210b8de3a6b78bd2e0e645635c5c2ab8f2728aceb57dc81ba6da6712", distanceMetric = "cosine" },
              { name = "paper-abstract-v1", dimension = 384, modelVersion = "f56dae01210b8de3a6b78bd2e0e645635c5c2ab8f2728aceb57dc81ba6da6712",
              distanceMetric = "cosine" },
              { name = "collaboration-path-v1", dimension = 384, modelVersion = "f56dae01210b8de3a6b78bd2e0e645635c5c2ab8f2728aceb57dc81ba6da6712", distanceMetric = "cosine" },
              { name = "topic-institution-summary-v1", dimension = 384, modelVersion = "f56dae01210b8de3a6b78bd2e0e645635c5c2ab8f2728aceb57dc81ba6da6712", distanceMetric = "cosine" }
            ]
            models = { plannerModelId = "synthetic-planner-v1", synthesisModelId = "synthetic-synthesis-v1",
            allowedModelIds = ["synthetic-planner-v1", "synthetic-synthesis-v1"] }
            workflow = {
              graphRunId          = "run-role-config-synthetic"
              identityRunId       = "run-role-config-synthetic"
              maxResults          = 10
              maxExpandedNodes    = 20
              maxPathDepth        = 2
              stageDeadlineMillis = 10000
              defaultWindow       = null
              auditProvenance = {
                sourceType      = "ScholarChain"
                sourceName      = "synthetic-role-config-source"
                sourceRecordId  = "synthetic-record"
                snapshotVersion = "synthetic-snapshot-v1"
                sourceUri       = null
                schemaVersion   = 1
                runId           = "run-role-config-synthetic"
                derivation      = "synthetic-validation-only"
                policyVersion   = "synthetic-policy-v1"
                parentIds       = []
                observedAt      = "2026-11-20T00:00:00Z"
              }
              maxEvidenceItems       = 10
              maxEvidenceBytes       = 65536
              maxModelCalls          = 2
              maxModelInputUtf8Bytes = 65536
              maxModelOutputTokens   = 1024
            }
            stateMachineArn                   = null
            stateMachineDefinitionSha256      = null
            applicationSourceRevision         = "d68194b694961cc2d278c928c822d9d0236a789d"
            applicationSourceKind             = "UNCOMMITTED_CANDIDATE"
            applicationCandidateContentSha256 = "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc"
            applicationArtifactSha256         = "dddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddd"
            workerBusinessId                  = "synthetic-role-config-business"
            sourceId                          = "synthetic-role-config-source"
            runId                             = "run-role-config-synthetic"
            queue                             = null
            miniLm                            = null
            tls = {
              serverKeyStore                      = null
              serverPasswordEnvironmentName       = "SCHOLARCHAIN_TLS_SERVER_PASSWORD"
              peerTrustStore                      = null
              peerTrustPasswordEnvironmentName    = "SCHOLARCHAIN_TLS_PEER_PASSWORD"
              serverKeyStoreBase64EnvironmentName = "SCHOLARCHAIN_TLS_SERVER_KEYSTORE_B64"
              peerTrustStoreBase64EnvironmentName = "SCHOLARCHAIN_TLS_PEER_TRUST_B64"
            }
          }
        }
      }
    })
  }
}

mock_provider "aws" {
  mock_data "aws_partition" {
    defaults = { partition = "aws", dns_suffix = "amazonaws.com" }
  }
}

override_resource {
  target          = aws_iam_role.task["verification"]
  override_during = plan
  values          = { arn = "arn:aws:iam::001531385091:role/synthetic-verification", id = "synthetic-verification" }
}
override_resource {
  target          = aws_iam_role.task["graph"]
  override_during = plan
  values          = { arn = "arn:aws:iam::001531385091:role/synthetic-graph", id = "synthetic-graph" }
}
override_resource {
  target          = aws_iam_role.task["vector"]
  override_during = plan
  values          = { arn = "arn:aws:iam::001531385091:role/synthetic-vector", id = "synthetic-vector" }
}
override_resource {
  target          = aws_iam_role.task["query"]
  override_during = plan
  values          = { arn = "arn:aws:iam::001531385091:role/synthetic-query", id = "synthetic-query" }
}
override_resource {
  target          = aws_iam_role.task["ranking"]
  override_during = plan
  values          = { arn = "arn:aws:iam::001531385091:role/synthetic-ranking", id = "synthetic-ranking" }
}
override_resource {
  target          = aws_iam_role.task["synthesis"]
  override_during = plan
  values          = { arn = "arn:aws:iam::001531385091:role/synthetic-synthesis", id = "synthetic-synthesis" }
}
override_resource {
  target          = aws_iam_role.task["worker"]
  override_during = plan
  values          = { arn = "arn:aws:iam::001531385091:role/synthetic-worker", id = "synthetic-worker" }
}
override_resource {
  target          = aws_iam_role.vector_ingestion_writer
  override_during = plan
  values          = { arn = "arn:aws:iam::001531385091:role/synthetic-vector-ingestion-writer", id = "synthetic-vector-ingestion-writer" }
}
override_resource {
  target          = aws_s3_bucket.lake["reports"]
  override_during = plan
  values          = { bucket = "scholarchain-local-reports-001531385091", arn = "arn:aws:s3:::scholarchain-local-reports-001531385091", id = "scholarchain-local-reports-001531385091" }
}
override_resource {
  target          = aws_s3vectors_vector_bucket.semantic
  override_during = plan
  values          = { vector_bucket_name = "scholarchain-local-semantic-001531385091", vector_bucket_arn = "arn:aws:s3vectors:us-east-2:001531385091:bucket/scholarchain-local-semantic-001531385091" }
}
override_resource {
  target          = aws_kms_key.data
  override_during = plan
  values          = { arn = "arn:aws:kms:us-east-2:001531385091:key/00000000-0000-0000-0000-000000000001" }
}
override_resource {
  target          = aws_s3vectors_index.semantic["researcher-profile-v1"]
  override_during = plan
  values          = { index_arn = "arn:aws:s3vectors:us-east-2:001531385091:bucket/scholarchain-local-semantic-001531385091/index/researcher-profile-v1" }
}
override_resource {
  target          = aws_s3vectors_index.semantic["collaboration-community-v1"]
  override_during = plan
  values          = { index_arn = "arn:aws:s3vectors:us-east-2:001531385091:bucket/scholarchain-local-semantic-001531385091/index/collaboration-community-v1" }
}
override_resource {
  target          = aws_s3vectors_index.semantic["paper-abstract-v1"]
  override_during = plan
  values          = { index_arn = "arn:aws:s3vectors:us-east-2:001531385091:bucket/scholarchain-local-semantic-001531385091/index/paper-abstract-v1" }
}
override_resource {
  target          = aws_s3vectors_index.semantic["collaboration-path-v1"]
  override_during = plan
  values          = { index_arn = "arn:aws:s3vectors:us-east-2:001531385091:bucket/scholarchain-local-semantic-001531385091/index/collaboration-path-v1" }
}
override_resource {
  target          = aws_s3vectors_index.semantic["topic-institution-summary-v1"]
  override_during = plan
  values          = { index_arn = "arn:aws:s3vectors:us-east-2:001531385091:bucket/scholarchain-local-semantic-001531385091/index/topic-institution-summary-v1" }
}
override_resource {
  target          = aws_ecr_repository.app["graph"]
  override_during = plan
  values          = { repository_url = "001531385091.dkr.ecr.us-east-2.amazonaws.com/scholarchain-local-graph" }
}
override_resource {
  target          = aws_ecr_repository.app["vector"]
  override_during = plan
  values          = { repository_url = "001531385091.dkr.ecr.us-east-2.amazonaws.com/scholarchain-local-vector" }
}
override_resource {
  target          = aws_ecr_repository.app["query"]
  override_during = plan
  values          = { repository_url = "001531385091.dkr.ecr.us-east-2.amazonaws.com/scholarchain-local-query" }
}
override_resource {
  target          = aws_ecr_repository.app["ranking"]
  override_during = plan
  values          = { repository_url = "001531385091.dkr.ecr.us-east-2.amazonaws.com/scholarchain-local-ranking" }
}
override_resource {
  target          = aws_ecr_repository.app["synthesis"]
  override_during = plan
  values          = { repository_url = "001531385091.dkr.ecr.us-east-2.amazonaws.com/scholarchain-local-synthesis" }
}
override_resource {
  target          = aws_ecr_repository.app["verification"]
  override_during = plan
  values          = { repository_url = "001531385091.dkr.ecr.us-east-2.amazonaws.com/scholarchain-local-verification" }
}
override_resource {
  target          = aws_ecr_repository.app["worker"]
  override_during = plan
  values          = { repository_url = "001531385091.dkr.ecr.us-east-2.amazonaws.com/scholarchain-local-worker" }
}

run "role_services_default_to_seven_unconfigured_tasks" {
  command = plan
  variables {
    secret_arns                    = {}
    production_config_json_by_role = {}
  }
  assert {
    condition = length(aws_ecs_task_definition.service) == 7 && alltrue([
      for role, task in aws_ecs_task_definition.service :
      jsondecode(task.container_definitions)[0].image == "${aws_ecr_repository.app[role].repository_url}:${var.git_sha}" &&
      length([for item in jsondecode(task.container_definitions)[0].environment : item if item.name == "SCHOLARCHAIN_SERVICE_ROLE" && item.value == role]) == 1 &&
      length([for item in jsondecode(task.container_definitions)[0].environment : item if item.name == "SCHOLARCHAIN_PRODUCTION_CONFIG_JSON"]) == 0 &&
      length(try(jsondecode(task.container_definitions)[0].secrets, [])) == 0
    ])
    error_message = "Default-off role tasks use the source tag and have role metadata only, with no config payload or secrets."
  }
  assert {
    condition = (
      alltrue([for service in aws_ecs_service.service : service.desired_count == 0]) &&
      !var.enable_runtime_services && length(var.production_config_json_by_role) == 0 && length(var.secret_arns) == 0 &&
      length(aws_appautoscaling_target.runtime) == 0 && length(aws_appautoscaling_policy.runtime_cpu) == 0 &&
      length(aws_appautoscaling_policy.runtime_worker_out) == 0 && length(aws_appautoscaling_policy.runtime_worker_in) == 0 &&
      length(aws_cloudwatch_metric_alarm.runtime_worker_backlog_high) == 0 && length(aws_cloudwatch_metric_alarm.runtime_worker_backlog_low) == 0 &&
      length(aws_emr_managed_scaling_policy.main) == 0 &&
      local.runtime_activation_configuration_ready == false
    )
    error_message = "Seven disabled role tasks must remain unconfigured and secret-free by default."
  }
  assert {
    condition     = local.runtime_activation_configuration_ready == false
    error_message = "Foundation default-off plan must retain a closed worker workflow gate."
  }
}

run "all_role_images_share_explicit_digest_when_configured" {
  command = plan
  variables {
    runtime_image_digest = "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
  }
  assert {
    condition = length(aws_ecs_task_definition.service) == 7 && alltrue([
      for role, task in aws_ecs_task_definition.service :
      jsondecode(task.container_definitions)[0].image == "${aws_ecr_repository.app[role].repository_url}@${var.runtime_image_digest}"
    ]) && alltrue([for service in aws_ecs_service.service : service.desired_count == 0]) && !var.enable_runtime_services
    error_message = "All seven disabled role tasks must use the same explicit OCI manifest digest when supplied."
  }
}

run "role_scoped_secret_references_remain_absent_while_disabled" {
  command = plan
  variables {
    production_config_json_by_role = {}
    secret_arns = {
      "query/SCHOLARCHAIN_QUERY_TOKEN"               = "arn:aws:secretsmanager:us-east-2:001531385091:secret:synthetic-query-token"
      "verification/SCHOLARCHAIN_VERIFICATION_TOKEN" = "arn:aws:secretsmanager:us-east-2:001531385091:secret:synthetic-verification-token"
    }
  }
  assert {
    condition = alltrue([for task in values(aws_ecs_task_definition.service) :
      length(jsondecode(task.container_definitions)[0].secrets) == 0
    ]) && true
    error_message = "Each ECS task receives only names explicitly scoped to its own role."
  }
  assert {
    condition = alltrue([for role, task in aws_ecs_task_definition.service :
      alltrue([for item in jsondecode(task.container_definitions)[0].secrets :
        contains([for key, arn in var.secret_arns : arn if split("/", key)[0] == role], item.valueFrom)
      ])
    ])
    error_message = "Injected secret references remain role-matched Secrets Manager ARNs."
  }
}

run "reject_unscoped_secret_name" {
  command = plan
  variables {
    secret_arns                    = { "SCHOLARCHAIN_GLOBAL_TOKEN" = "arn:aws:secretsmanager:us-east-2:001531385091:secret:synthetic-global" }
    production_config_json_by_role = {}
  }
  expect_failures = [var.secret_arns]
}
run "reject_reserved_service_role_secret_name" {
  command = plan
  variables {
    secret_arns                    = { "verification/SCHOLARCHAIN_SERVICE_ROLE" = "arn:aws:secretsmanager:us-east-2:001531385091:secret:synthetic-control" }
    production_config_json_by_role = {}
  }
  expect_failures = [var.secret_arns]
}
run "reject_reserved_production_config_secret_name" {
  command = plan
  variables {
    secret_arns                    = { "verification/SCHOLARCHAIN_PRODUCTION_CONFIG_JSON" = "arn:aws:secretsmanager:us-east-2:001531385091:secret:synthetic-control" }
    production_config_json_by_role = {}
  }
  expect_failures = [var.secret_arns]
}
run "reject_literal_secret_value_instead_of_arn" {
  command = plan
  variables {
    secret_arns                    = { "verification/SCHOLARCHAIN_VERIFICATION_TOKEN" = "synthetic-token-value-never-a-secret-input" }
    production_config_json_by_role = {}
  }
  expect_failures = [var.secret_arns]
}
run "reject_unknown_production_role_key" {
  command = plan
  variables {
    secret_arns                    = {}
    production_config_json_by_role = { api = "{\"scholarchain\":{}}" }
  }
  expect_failures = [var.production_config_json_by_role]
}
run "reject_malformed_production_json" {
  command = plan
  variables {
    secret_arns                    = {}
    production_config_json_by_role = { verification = "{\"scholarchain\":" }
  }
  expect_failures = [var.production_config_json_by_role]
}

run "reject_malformed_runtime_image_digest" {
  command = plan
  variables {
    runtime_image_digest = "latest"
  }
  expect_failures = [var.runtime_image_digest]
}

run "accept_full_verification_role_binding_and_tls_secret_refs" {
  command = plan
  variables {
    runtime_image_digest = "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
  }
  assert {
    condition = (
      jsondecode(aws_ecs_task_definition.service["verification"].container_definitions)[0].image == "${aws_ecr_repository.app["verification"].repository_url}@${var.runtime_image_digest}" &&
      jsondecode(one([for item in jsondecode(aws_ecs_task_definition.service["verification"].container_definitions)[0].environment : item if item.name == "SCHOLARCHAIN_PRODUCTION_CONFIG_JSON"]).value).scholarchain.production.role == "verification" &&
      jsondecode(one([for item in jsondecode(aws_ecs_task_definition.service["verification"].container_definitions)[0].environment : item if item.name == "SCHOLARCHAIN_PRODUCTION_CONFIG_JSON"]).value).scholarchain.production.port == 8080 &&
      jsondecode(one([for item in jsondecode(aws_ecs_task_definition.service["verification"].container_definitions)[0].environment : item if item.name == "SCHOLARCHAIN_PRODUCTION_CONFIG_JSON"]).value).scholarchain.production.runtime.accountId == var.account_id &&
      length(jsondecode(aws_ecs_task_definition.service["verification"].container_definitions)[0].secrets) == 0
    )
    error_message = "A complete nonsecret role config and only its declared token/TLS secret references are accepted."
  }
}

run "reject_role_identity_mismatch" {
  command = plan
  variables {
    production_config_json_by_role = {
      verification = replace(var.production_config_json_by_role["verification"], "\"role\":\"verification\"", "\"role\":\"graph\"")
    }
  }
  expect_failures = [aws_ecs_task_definition.service]
}
run "reject_port_identity_mismatch" {
  command = plan
  variables {
    production_config_json_by_role = {
      verification = replace(var.production_config_json_by_role["verification"], "\"port\":8080", "\"port\":8081")
    }
  }
  expect_failures = [aws_ecs_task_definition.service]
}
run "reject_region_identity_mismatch" {
  command = plan
  variables {
    production_config_json_by_role = {
      verification = replace(var.production_config_json_by_role["verification"], "\"region\":\"us-east-2\"", "\"region\":\"us-west-2\"")
    }
  }
  expect_failures = [aws_ecs_task_definition.service]
}
run "reject_account_identity_mismatch" {
  command = plan
  variables {
    production_config_json_by_role = {
      verification = replace(var.production_config_json_by_role["verification"], "\"accountId\":\"001531385091\"", "\"accountId\":\"123456789012\"")
    }
  }
  expect_failures = [aws_ecs_task_definition.service]
}
run "reject_task_role_identity_mismatch" {
  command = plan
  variables {
    production_config_json_by_role = {
      verification = replace(var.production_config_json_by_role["verification"], "\"taskRoleArn\":\"arn:aws:iam::001531385091:role/synthetic-verification\"", "\"taskRoleArn\":\"arn:aws:iam::001531385091:role/synthetic-other\"")
    }
  }
  expect_failures = [aws_ecs_task_definition.service]
}
run "reject_table_binding_mismatch" {
  command = plan
  variables {
    production_config_json_by_role = {
      verification = replace(var.production_config_json_by_role["verification"], "\"RunLedger\":\"scholarchain-local-RunLedger\"", "\"RunLedger\":\"synthetic-wrong-table\"")
    }
  }
  expect_failures = [aws_ecs_task_definition.service]
}
run "reject_index_binding_mismatch" {
  command = plan
  variables {
    production_config_json_by_role = {
      verification = replace(var.production_config_json_by_role["verification"], "\"researcher-profile-v1\":\"researcher-profile-v1\"", "\"researcher-profile-v1\":\"synthetic-wrong-index\"")
    }
  }
  expect_failures = [aws_ecs_task_definition.service]
}
run "reject_model_binding_mismatch" {
  command = plan
  variables {
    production_config_json_by_role = {
      verification = replace(var.production_config_json_by_role["verification"], "\"embeddingModelId\":\"sentence-transformers/all-MiniLM-L6-v2\"", "\"embeddingModelId\":\"synthetic-unpinned-model\"")
    }
  }
  expect_failures = [aws_ecs_task_definition.service]
}
run "reject_source_revision_binding_mismatch" {
  command = plan
  variables {
    production_config_json_by_role = {
      verification = replace(var.production_config_json_by_role["verification"], "\"applicationSourceRevision\":\"d68194b694961cc2d278c928c822d9d0236a789d\"", "\"applicationSourceRevision\":\"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa\"")
    }
  }
  expect_failures = [aws_ecs_task_definition.service]
}
run "reject_legacy_profile_runtime_activation" {
  command = plan
  variables {
    enable_runtime_services         = true
    enable_neptune                  = true
    enable_interface_endpoints      = true
    enable_bedrock_endpoint         = true
    enable_bedrock_runtime_endpoint = true
    enable_states_endpoint          = true
    runtime_application_revision    = "8780c115d5ac27563ab692809d8c61dc77ed337c"
    worker_state_machine_arn        = "arn:aws:states:us-east-2:001531385091:stateMachine:scholarchain-local-bounded-workflow"
    worker_execution_name_prefix    = "job-"
    runtime_image_digest            = "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
    approved_bedrock_model_arns_by_role = {
      synthesis = [for model_id in jsondecode(var.production_config_json_by_role["verification"]).scholarchain.production.runtime.models.allowedModelIds : "arn:aws:bedrock:us-east-2::foundation-model/${model_id}"]
    }
  }
  expect_failures = [aws_ecs_task_definition.service]
}


run "native_runtime_and_private_operator_accept_synthetic_exact_receipt" {
  command = plan
  variables {
    runtime_secret_scope_json                        = "{\"accountId\":\"001531385091\",\"applicationArtifactSha256\":\"dddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddd\",\"applicationGitSha\":\"8780c115d5ac27563ab692809d8c61dc77ed337c\",\"applicationSourceSha256\":\"cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc\",\"cloudMapNamespace\":\"scholarchain.internal\",\"environment\":\"local\",\"logicalCredentials\":[{\"consumers\":[{\"envName\":\"SCHOLARCHAIN_SERVICE_QUERY_TOKEN\",\"role\":\"query\"},{\"envName\":\"SCHOLARCHAIN_SERVICE_QUERY_TOKEN\",\"role\":\"worker\"}],\"expectedKmsKeyId\":null,\"expectedSecretName\":\"scholarchain/local/credentials/service-query\",\"id\":\"service-query\",\"principalId\":\"service:query\",\"secretArn\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/credentials/service-query\"},{\"consumers\":[{\"envName\":\"SCHOLARCHAIN_SERVICE_WORKER_TOKEN\",\"role\":\"worker\"},{\"envName\":\"SCHOLARCHAIN_SERVICE_WORKER_TOKEN\",\"role\":\"graph\"},{\"envName\":\"SCHOLARCHAIN_SERVICE_WORKER_TOKEN\",\"role\":\"vector\"},{\"envName\":\"SCHOLARCHAIN_SERVICE_WORKER_TOKEN\",\"role\":\"ranking\"},{\"envName\":\"SCHOLARCHAIN_SERVICE_WORKER_TOKEN\",\"role\":\"synthesis\"},{\"envName\":\"SCHOLARCHAIN_SERVICE_WORKER_TOKEN\",\"role\":\"verification\"}],\"expectedKmsKeyId\":null,\"expectedSecretName\":\"scholarchain/local/credentials/service-worker\",\"id\":\"service-worker\",\"principalId\":\"service:worker\",\"secretArn\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/credentials/service-worker\"},{\"consumers\":[{\"envName\":\"SCHOLARCHAIN_OPERATOR_TOKEN\",\"role\":\"query\"},{\"envName\":\"SCHOLARCHAIN_OPERATOR_TOKEN\",\"role\":\"graph\"},{\"envName\":\"SCHOLARCHAIN_OPERATOR_TOKEN\",\"role\":\"vector\"},{\"envName\":\"SCHOLARCHAIN_OPERATOR_TOKEN\",\"role\":\"ranking\"},{\"envName\":\"SCHOLARCHAIN_OPERATOR_TOKEN\",\"role\":\"synthesis\"},{\"envName\":\"SCHOLARCHAIN_OPERATOR_TOKEN\",\"role\":\"verification\"},{\"envName\":\"SCHOLARCHAIN_OPERATOR_TOKEN\",\"role\":\"worker\"},{\"envName\":\"SCHOLARCHAIN_METRICS_TOKEN\",\"role\":\"private_operator\"}],\"expectedKmsKeyId\":null,\"expectedSecretName\":\"scholarchain/local/credentials/private-operator\",\"id\":\"private-operator\",\"principalId\":\"phase15:operator\",\"secretArn\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/credentials/private-operator\"}],\"privateOperatorImageDigest\":\"sha256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb\",\"privateOperatorSourceSha256\":\"2ee24d72105db9cb0dce98eb776dbd220702ef118348b4ede3397a1442a24017\",\"region\":\"us-east-2\",\"roleConfigBindings\":{\"graph\":{\"tlsConfigCanonicalJson\":\"{\\\"peerTrustPasswordEnvironmentName\\\":\\\"SCHOLARCHAIN_TLS_PEER_PASSWORD\\\",\\\"peerTrustStoreBase64EnvironmentName\\\":\\\"SCHOLARCHAIN_TLS_PEER_TRUST_B64\\\",\\\"serverKeyStoreBase64EnvironmentName\\\":\\\"SCHOLARCHAIN_TLS_SERVER_KEYSTORE_B64\\\",\\\"serverPasswordEnvironmentName\\\":\\\"SCHOLARCHAIN_TLS_SERVER_PASSWORD\\\"}\",\"tlsConfigSha256\":\"028cc6918ff1740ebd10d90e88829b4259956533fd55c16bf2e40fdd4d233e80\"},\"query\":{\"tlsConfigCanonicalJson\":\"{\\\"peerTrustPasswordEnvironmentName\\\":\\\"SCHOLARCHAIN_TLS_PEER_PASSWORD\\\",\\\"peerTrustStoreBase64EnvironmentName\\\":\\\"SCHOLARCHAIN_TLS_PEER_TRUST_B64\\\",\\\"serverKeyStoreBase64EnvironmentName\\\":\\\"SCHOLARCHAIN_TLS_SERVER_KEYSTORE_B64\\\",\\\"serverPasswordEnvironmentName\\\":\\\"SCHOLARCHAIN_TLS_SERVER_PASSWORD\\\"}\",\"tlsConfigSha256\":\"028cc6918ff1740ebd10d90e88829b4259956533fd55c16bf2e40fdd4d233e80\"},\"ranking\":{\"tlsConfigCanonicalJson\":\"{\\\"peerTrustPasswordEnvironmentName\\\":\\\"SCHOLARCHAIN_TLS_PEER_PASSWORD\\\",\\\"peerTrustStoreBase64EnvironmentName\\\":\\\"SCHOLARCHAIN_TLS_PEER_TRUST_B64\\\",\\\"serverKeyStoreBase64EnvironmentName\\\":\\\"SCHOLARCHAIN_TLS_SERVER_KEYSTORE_B64\\\",\\\"serverPasswordEnvironmentName\\\":\\\"SCHOLARCHAIN_TLS_SERVER_PASSWORD\\\"}\",\"tlsConfigSha256\":\"028cc6918ff1740ebd10d90e88829b4259956533fd55c16bf2e40fdd4d233e80\"},\"synthesis\":{\"tlsConfigCanonicalJson\":\"{\\\"peerTrustPasswordEnvironmentName\\\":\\\"SCHOLARCHAIN_TLS_PEER_PASSWORD\\\",\\\"peerTrustStoreBase64EnvironmentName\\\":\\\"SCHOLARCHAIN_TLS_PEER_TRUST_B64\\\",\\\"serverKeyStoreBase64EnvironmentName\\\":\\\"SCHOLARCHAIN_TLS_SERVER_KEYSTORE_B64\\\",\\\"serverPasswordEnvironmentName\\\":\\\"SCHOLARCHAIN_TLS_SERVER_PASSWORD\\\"}\",\"tlsConfigSha256\":\"028cc6918ff1740ebd10d90e88829b4259956533fd55c16bf2e40fdd4d233e80\"},\"vector\":{\"tlsConfigCanonicalJson\":\"{\\\"peerTrustPasswordEnvironmentName\\\":\\\"SCHOLARCHAIN_TLS_PEER_PASSWORD\\\",\\\"peerTrustStoreBase64EnvironmentName\\\":\\\"SCHOLARCHAIN_TLS_PEER_TRUST_B64\\\",\\\"serverKeyStoreBase64EnvironmentName\\\":\\\"SCHOLARCHAIN_TLS_SERVER_KEYSTORE_B64\\\",\\\"serverPasswordEnvironmentName\\\":\\\"SCHOLARCHAIN_TLS_SERVER_PASSWORD\\\"}\",\"tlsConfigSha256\":\"028cc6918ff1740ebd10d90e88829b4259956533fd55c16bf2e40fdd4d233e80\"},\"verification\":{\"tlsConfigCanonicalJson\":\"{\\\"peerTrustPasswordEnvironmentName\\\":\\\"SCHOLARCHAIN_TLS_PEER_PASSWORD\\\",\\\"peerTrustStoreBase64EnvironmentName\\\":\\\"SCHOLARCHAIN_TLS_PEER_TRUST_B64\\\",\\\"serverKeyStoreBase64EnvironmentName\\\":\\\"SCHOLARCHAIN_TLS_SERVER_KEYSTORE_B64\\\",\\\"serverPasswordEnvironmentName\\\":\\\"SCHOLARCHAIN_TLS_SERVER_PASSWORD\\\"}\",\"tlsConfigSha256\":\"028cc6918ff1740ebd10d90e88829b4259956533fd55c16bf2e40fdd4d233e80\"},\"worker\":{\"tlsConfigCanonicalJson\":\"{\\\"peerTrustPasswordEnvironmentName\\\":\\\"SCHOLARCHAIN_TLS_PEER_PASSWORD\\\",\\\"peerTrustStoreBase64EnvironmentName\\\":\\\"SCHOLARCHAIN_TLS_PEER_TRUST_B64\\\",\\\"serverKeyStoreBase64EnvironmentName\\\":\\\"SCHOLARCHAIN_TLS_SERVER_KEYSTORE_B64\\\",\\\"serverPasswordEnvironmentName\\\":\\\"SCHOLARCHAIN_TLS_SERVER_PASSWORD\\\"}\",\"tlsConfigSha256\":\"028cc6918ff1740ebd10d90e88829b4259956533fd55c16bf2e40fdd4d233e80\"}},\"roles\":{\"graph\":{\"cloudMapHost\":\"graph.scholarchain.internal\",\"credentialBindings\":[{\"envName\":\"SCHOLARCHAIN_SERVICE_WORKER_TOKEN\",\"principalId\":\"service:worker\",\"scopes\":[\"internal:graph\",\"rpc:delegate:worker\"]},{\"envName\":\"SCHOLARCHAIN_OPERATOR_TOKEN\",\"principalId\":\"phase15:operator\",\"scopes\":[\"metrics:read\"]}],\"secrets\":[{\"envName\":\"SCHOLARCHAIN_TLS_SERVER_KEYSTORE_B64\",\"expectedKmsKeyId\":null,\"expectedSecretName\":\"scholarchain/local/graph/SCHOLARCHAIN_TLS_SERVER_KEYSTORE_B64\",\"kind\":\"tls_server_pkcs12_b64\",\"secretArn\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/graph/SCHOLARCHAIN_TLS_SERVER_KEYSTORE_B64\"},{\"envName\":\"SCHOLARCHAIN_TLS_SERVER_PASSWORD\",\"expectedKmsKeyId\":null,\"expectedSecretName\":\"scholarchain/local/graph/SCHOLARCHAIN_TLS_SERVER_PASSWORD\",\"kind\":\"tls_server_password\",\"secretArn\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/graph/SCHOLARCHAIN_TLS_SERVER_PASSWORD\"},{\"envName\":\"SCHOLARCHAIN_TLS_PEER_TRUST_B64\",\"expectedKmsKeyId\":null,\"expectedSecretName\":\"scholarchain/local/graph/SCHOLARCHAIN_TLS_PEER_TRUST_B64\",\"kind\":\"tls_peer_pkcs12_b64\",\"secretArn\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/graph/SCHOLARCHAIN_TLS_PEER_TRUST_B64\"},{\"envName\":\"SCHOLARCHAIN_TLS_PEER_PASSWORD\",\"expectedKmsKeyId\":null,\"expectedSecretName\":\"scholarchain/local/graph/SCHOLARCHAIN_TLS_PEER_PASSWORD\",\"kind\":\"tls_peer_password\",\"secretArn\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/graph/SCHOLARCHAIN_TLS_PEER_PASSWORD\"}]},\"query\":{\"cloudMapHost\":\"query.scholarchain.internal\",\"credentialBindings\":[{\"envName\":\"SCHOLARCHAIN_SERVICE_QUERY_TOKEN\",\"principalId\":\"service:query\",\"scopes\":[\"internal:worker\",\"rpc:delegate:query\"]},{\"envName\":\"SCHOLARCHAIN_OPERATOR_TOKEN\",\"principalId\":\"phase15:operator\",\"scopes\":[\"metrics:read\",\"query:read\",\"query:write\"]}],\"secrets\":[{\"envName\":\"SCHOLARCHAIN_TLS_SERVER_KEYSTORE_B64\",\"expectedKmsKeyId\":null,\"expectedSecretName\":\"scholarchain/local/query/SCHOLARCHAIN_TLS_SERVER_KEYSTORE_B64\",\"kind\":\"tls_server_pkcs12_b64\",\"secretArn\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/query/SCHOLARCHAIN_TLS_SERVER_KEYSTORE_B64\"},{\"envName\":\"SCHOLARCHAIN_TLS_SERVER_PASSWORD\",\"expectedKmsKeyId\":null,\"expectedSecretName\":\"scholarchain/local/query/SCHOLARCHAIN_TLS_SERVER_PASSWORD\",\"kind\":\"tls_server_password\",\"secretArn\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/query/SCHOLARCHAIN_TLS_SERVER_PASSWORD\"},{\"envName\":\"SCHOLARCHAIN_TLS_PEER_TRUST_B64\",\"expectedKmsKeyId\":null,\"expectedSecretName\":\"scholarchain/local/query/SCHOLARCHAIN_TLS_PEER_TRUST_B64\",\"kind\":\"tls_peer_pkcs12_b64\",\"secretArn\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/query/SCHOLARCHAIN_TLS_PEER_TRUST_B64\"},{\"envName\":\"SCHOLARCHAIN_TLS_PEER_PASSWORD\",\"expectedKmsKeyId\":null,\"expectedSecretName\":\"scholarchain/local/query/SCHOLARCHAIN_TLS_PEER_PASSWORD\",\"kind\":\"tls_peer_password\",\"secretArn\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/query/SCHOLARCHAIN_TLS_PEER_PASSWORD\"}]},\"ranking\":{\"cloudMapHost\":\"ranking.scholarchain.internal\",\"credentialBindings\":[{\"envName\":\"SCHOLARCHAIN_SERVICE_WORKER_TOKEN\",\"principalId\":\"service:worker\",\"scopes\":[\"internal:ranking\",\"rpc:delegate:worker\"]},{\"envName\":\"SCHOLARCHAIN_OPERATOR_TOKEN\",\"principalId\":\"phase15:operator\",\"scopes\":[\"metrics:read\"]}],\"secrets\":[{\"envName\":\"SCHOLARCHAIN_TLS_SERVER_KEYSTORE_B64\",\"expectedKmsKeyId\":null,\"expectedSecretName\":\"scholarchain/local/ranking/SCHOLARCHAIN_TLS_SERVER_KEYSTORE_B64\",\"kind\":\"tls_server_pkcs12_b64\",\"secretArn\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/ranking/SCHOLARCHAIN_TLS_SERVER_KEYSTORE_B64\"},{\"envName\":\"SCHOLARCHAIN_TLS_SERVER_PASSWORD\",\"expectedKmsKeyId\":null,\"expectedSecretName\":\"scholarchain/local/ranking/SCHOLARCHAIN_TLS_SERVER_PASSWORD\",\"kind\":\"tls_server_password\",\"secretArn\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/ranking/SCHOLARCHAIN_TLS_SERVER_PASSWORD\"},{\"envName\":\"SCHOLARCHAIN_TLS_PEER_TRUST_B64\",\"expectedKmsKeyId\":null,\"expectedSecretName\":\"scholarchain/local/ranking/SCHOLARCHAIN_TLS_PEER_TRUST_B64\",\"kind\":\"tls_peer_pkcs12_b64\",\"secretArn\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/ranking/SCHOLARCHAIN_TLS_PEER_TRUST_B64\"},{\"envName\":\"SCHOLARCHAIN_TLS_PEER_PASSWORD\",\"expectedKmsKeyId\":null,\"expectedSecretName\":\"scholarchain/local/ranking/SCHOLARCHAIN_TLS_PEER_PASSWORD\",\"kind\":\"tls_peer_password\",\"secretArn\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/ranking/SCHOLARCHAIN_TLS_PEER_PASSWORD\"}]},\"synthesis\":{\"cloudMapHost\":\"synthesis.scholarchain.internal\",\"credentialBindings\":[{\"envName\":\"SCHOLARCHAIN_SERVICE_WORKER_TOKEN\",\"principalId\":\"service:worker\",\"scopes\":[\"internal:synthesis\",\"rpc:delegate:worker\"]},{\"envName\":\"SCHOLARCHAIN_OPERATOR_TOKEN\",\"principalId\":\"phase15:operator\",\"scopes\":[\"metrics:read\"]}],\"secrets\":[{\"envName\":\"SCHOLARCHAIN_TLS_SERVER_KEYSTORE_B64\",\"expectedKmsKeyId\":null,\"expectedSecretName\":\"scholarchain/local/synthesis/SCHOLARCHAIN_TLS_SERVER_KEYSTORE_B64\",\"kind\":\"tls_server_pkcs12_b64\",\"secretArn\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/synthesis/SCHOLARCHAIN_TLS_SERVER_KEYSTORE_B64\"},{\"envName\":\"SCHOLARCHAIN_TLS_SERVER_PASSWORD\",\"expectedKmsKeyId\":null,\"expectedSecretName\":\"scholarchain/local/synthesis/SCHOLARCHAIN_TLS_SERVER_PASSWORD\",\"kind\":\"tls_server_password\",\"secretArn\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/synthesis/SCHOLARCHAIN_TLS_SERVER_PASSWORD\"},{\"envName\":\"SCHOLARCHAIN_TLS_PEER_TRUST_B64\",\"expectedKmsKeyId\":null,\"expectedSecretName\":\"scholarchain/local/synthesis/SCHOLARCHAIN_TLS_PEER_TRUST_B64\",\"kind\":\"tls_peer_pkcs12_b64\",\"secretArn\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/synthesis/SCHOLARCHAIN_TLS_PEER_TRUST_B64\"},{\"envName\":\"SCHOLARCHAIN_TLS_PEER_PASSWORD\",\"expectedKmsKeyId\":null,\"expectedSecretName\":\"scholarchain/local/synthesis/SCHOLARCHAIN_TLS_PEER_PASSWORD\",\"kind\":\"tls_peer_password\",\"secretArn\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/synthesis/SCHOLARCHAIN_TLS_PEER_PASSWORD\"}]},\"vector\":{\"cloudMapHost\":\"vector.scholarchain.internal\",\"credentialBindings\":[{\"envName\":\"SCHOLARCHAIN_SERVICE_WORKER_TOKEN\",\"principalId\":\"service:worker\",\"scopes\":[\"internal:vector\",\"rpc:delegate:worker\"]},{\"envName\":\"SCHOLARCHAIN_OPERATOR_TOKEN\",\"principalId\":\"phase15:operator\",\"scopes\":[\"metrics:read\"]}],\"secrets\":[{\"envName\":\"SCHOLARCHAIN_TLS_SERVER_KEYSTORE_B64\",\"expectedKmsKeyId\":null,\"expectedSecretName\":\"scholarchain/local/vector/SCHOLARCHAIN_TLS_SERVER_KEYSTORE_B64\",\"kind\":\"tls_server_pkcs12_b64\",\"secretArn\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/vector/SCHOLARCHAIN_TLS_SERVER_KEYSTORE_B64\"},{\"envName\":\"SCHOLARCHAIN_TLS_SERVER_PASSWORD\",\"expectedKmsKeyId\":null,\"expectedSecretName\":\"scholarchain/local/vector/SCHOLARCHAIN_TLS_SERVER_PASSWORD\",\"kind\":\"tls_server_password\",\"secretArn\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/vector/SCHOLARCHAIN_TLS_SERVER_PASSWORD\"},{\"envName\":\"SCHOLARCHAIN_TLS_PEER_TRUST_B64\",\"expectedKmsKeyId\":null,\"expectedSecretName\":\"scholarchain/local/vector/SCHOLARCHAIN_TLS_PEER_TRUST_B64\",\"kind\":\"tls_peer_pkcs12_b64\",\"secretArn\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/vector/SCHOLARCHAIN_TLS_PEER_TRUST_B64\"},{\"envName\":\"SCHOLARCHAIN_TLS_PEER_PASSWORD\",\"expectedKmsKeyId\":null,\"expectedSecretName\":\"scholarchain/local/vector/SCHOLARCHAIN_TLS_PEER_PASSWORD\",\"kind\":\"tls_peer_password\",\"secretArn\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/vector/SCHOLARCHAIN_TLS_PEER_PASSWORD\"}]},\"verification\":{\"cloudMapHost\":\"verification.scholarchain.internal\",\"credentialBindings\":[{\"envName\":\"SCHOLARCHAIN_SERVICE_WORKER_TOKEN\",\"principalId\":\"service:worker\",\"scopes\":[\"internal:verification\",\"rpc:delegate:worker\"]},{\"envName\":\"SCHOLARCHAIN_OPERATOR_TOKEN\",\"principalId\":\"phase15:operator\",\"scopes\":[\"metrics:read\"]}],\"secrets\":[{\"envName\":\"SCHOLARCHAIN_TLS_SERVER_KEYSTORE_B64\",\"expectedKmsKeyId\":null,\"expectedSecretName\":\"scholarchain/local/verification/SCHOLARCHAIN_TLS_SERVER_KEYSTORE_B64\",\"kind\":\"tls_server_pkcs12_b64\",\"secretArn\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/verification/SCHOLARCHAIN_TLS_SERVER_KEYSTORE_B64\"},{\"envName\":\"SCHOLARCHAIN_TLS_SERVER_PASSWORD\",\"expectedKmsKeyId\":null,\"expectedSecretName\":\"scholarchain/local/verification/SCHOLARCHAIN_TLS_SERVER_PASSWORD\",\"kind\":\"tls_server_password\",\"secretArn\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/verification/SCHOLARCHAIN_TLS_SERVER_PASSWORD\"},{\"envName\":\"SCHOLARCHAIN_TLS_PEER_TRUST_B64\",\"expectedKmsKeyId\":null,\"expectedSecretName\":\"scholarchain/local/verification/SCHOLARCHAIN_TLS_PEER_TRUST_B64\",\"kind\":\"tls_peer_pkcs12_b64\",\"secretArn\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/verification/SCHOLARCHAIN_TLS_PEER_TRUST_B64\"},{\"envName\":\"SCHOLARCHAIN_TLS_PEER_PASSWORD\",\"expectedKmsKeyId\":null,\"expectedSecretName\":\"scholarchain/local/verification/SCHOLARCHAIN_TLS_PEER_PASSWORD\",\"kind\":\"tls_peer_password\",\"secretArn\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/verification/SCHOLARCHAIN_TLS_PEER_PASSWORD\"}]},\"worker\":{\"cloudMapHost\":\"worker.scholarchain.internal\",\"credentialBindings\":[{\"envName\":\"SCHOLARCHAIN_SERVICE_QUERY_TOKEN\",\"principalId\":\"service:query\",\"scopes\":[\"internal:worker\",\"rpc:delegate:query\"]},{\"envName\":\"SCHOLARCHAIN_SERVICE_WORKER_TOKEN\",\"principalId\":\"service:worker\",\"scopes\":[\"internal:graph\",\"internal:vector\",\"internal:ranking\",\"internal:synthesis\",\"internal:verification\",\"rpc:delegate:worker\"]},{\"envName\":\"SCHOLARCHAIN_OPERATOR_TOKEN\",\"principalId\":\"phase15:operator\",\"scopes\":[\"metrics:read\"]}],\"secrets\":[{\"envName\":\"SCHOLARCHAIN_TLS_SERVER_KEYSTORE_B64\",\"expectedKmsKeyId\":null,\"expectedSecretName\":\"scholarchain/local/worker/SCHOLARCHAIN_TLS_SERVER_KEYSTORE_B64\",\"kind\":\"tls_server_pkcs12_b64\",\"secretArn\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/worker/SCHOLARCHAIN_TLS_SERVER_KEYSTORE_B64\"},{\"envName\":\"SCHOLARCHAIN_TLS_SERVER_PASSWORD\",\"expectedKmsKeyId\":null,\"expectedSecretName\":\"scholarchain/local/worker/SCHOLARCHAIN_TLS_SERVER_PASSWORD\",\"kind\":\"tls_server_password\",\"secretArn\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/worker/SCHOLARCHAIN_TLS_SERVER_PASSWORD\"},{\"envName\":\"SCHOLARCHAIN_TLS_PEER_TRUST_B64\",\"expectedKmsKeyId\":null,\"expectedSecretName\":\"scholarchain/local/worker/SCHOLARCHAIN_TLS_PEER_TRUST_B64\",\"kind\":\"tls_peer_pkcs12_b64\",\"secretArn\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/worker/SCHOLARCHAIN_TLS_PEER_TRUST_B64\"},{\"envName\":\"SCHOLARCHAIN_TLS_PEER_PASSWORD\",\"expectedKmsKeyId\":null,\"expectedSecretName\":\"scholarchain/local/worker/SCHOLARCHAIN_TLS_PEER_PASSWORD\",\"kind\":\"tls_peer_password\",\"secretArn\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/worker/SCHOLARCHAIN_TLS_PEER_PASSWORD\"}]}},\"runtimeImageDigest\":\"sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa\",\"runtimeSourceSha256\":\"eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee\",\"schema\":\"scholarchain.runtime-secret-scope.v3\"}"
    runtime_secret_scope_sha256                      = sha256("{\"accountId\":\"001531385091\",\"applicationArtifactSha256\":\"dddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddd\",\"applicationGitSha\":\"8780c115d5ac27563ab692809d8c61dc77ed337c\",\"applicationSourceSha256\":\"cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc\",\"cloudMapNamespace\":\"scholarchain.internal\",\"environment\":\"local\",\"logicalCredentials\":[{\"consumers\":[{\"envName\":\"SCHOLARCHAIN_SERVICE_QUERY_TOKEN\",\"role\":\"query\"},{\"envName\":\"SCHOLARCHAIN_SERVICE_QUERY_TOKEN\",\"role\":\"worker\"}],\"expectedKmsKeyId\":null,\"expectedSecretName\":\"scholarchain/local/credentials/service-query\",\"id\":\"service-query\",\"principalId\":\"service:query\",\"secretArn\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/credentials/service-query\"},{\"consumers\":[{\"envName\":\"SCHOLARCHAIN_SERVICE_WORKER_TOKEN\",\"role\":\"worker\"},{\"envName\":\"SCHOLARCHAIN_SERVICE_WORKER_TOKEN\",\"role\":\"graph\"},{\"envName\":\"SCHOLARCHAIN_SERVICE_WORKER_TOKEN\",\"role\":\"vector\"},{\"envName\":\"SCHOLARCHAIN_SERVICE_WORKER_TOKEN\",\"role\":\"ranking\"},{\"envName\":\"SCHOLARCHAIN_SERVICE_WORKER_TOKEN\",\"role\":\"synthesis\"},{\"envName\":\"SCHOLARCHAIN_SERVICE_WORKER_TOKEN\",\"role\":\"verification\"}],\"expectedKmsKeyId\":null,\"expectedSecretName\":\"scholarchain/local/credentials/service-worker\",\"id\":\"service-worker\",\"principalId\":\"service:worker\",\"secretArn\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/credentials/service-worker\"},{\"consumers\":[{\"envName\":\"SCHOLARCHAIN_OPERATOR_TOKEN\",\"role\":\"query\"},{\"envName\":\"SCHOLARCHAIN_OPERATOR_TOKEN\",\"role\":\"graph\"},{\"envName\":\"SCHOLARCHAIN_OPERATOR_TOKEN\",\"role\":\"vector\"},{\"envName\":\"SCHOLARCHAIN_OPERATOR_TOKEN\",\"role\":\"ranking\"},{\"envName\":\"SCHOLARCHAIN_OPERATOR_TOKEN\",\"role\":\"synthesis\"},{\"envName\":\"SCHOLARCHAIN_OPERATOR_TOKEN\",\"role\":\"verification\"},{\"envName\":\"SCHOLARCHAIN_OPERATOR_TOKEN\",\"role\":\"worker\"},{\"envName\":\"SCHOLARCHAIN_METRICS_TOKEN\",\"role\":\"private_operator\"}],\"expectedKmsKeyId\":null,\"expectedSecretName\":\"scholarchain/local/credentials/private-operator\",\"id\":\"private-operator\",\"principalId\":\"phase15:operator\",\"secretArn\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/credentials/private-operator\"}],\"privateOperatorImageDigest\":\"sha256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb\",\"privateOperatorSourceSha256\":\"2ee24d72105db9cb0dce98eb776dbd220702ef118348b4ede3397a1442a24017\",\"region\":\"us-east-2\",\"roleConfigBindings\":{\"graph\":{\"tlsConfigCanonicalJson\":\"{\\\"peerTrustPasswordEnvironmentName\\\":\\\"SCHOLARCHAIN_TLS_PEER_PASSWORD\\\",\\\"peerTrustStoreBase64EnvironmentName\\\":\\\"SCHOLARCHAIN_TLS_PEER_TRUST_B64\\\",\\\"serverKeyStoreBase64EnvironmentName\\\":\\\"SCHOLARCHAIN_TLS_SERVER_KEYSTORE_B64\\\",\\\"serverPasswordEnvironmentName\\\":\\\"SCHOLARCHAIN_TLS_SERVER_PASSWORD\\\"}\",\"tlsConfigSha256\":\"028cc6918ff1740ebd10d90e88829b4259956533fd55c16bf2e40fdd4d233e80\"},\"query\":{\"tlsConfigCanonicalJson\":\"{\\\"peerTrustPasswordEnvironmentName\\\":\\\"SCHOLARCHAIN_TLS_PEER_PASSWORD\\\",\\\"peerTrustStoreBase64EnvironmentName\\\":\\\"SCHOLARCHAIN_TLS_PEER_TRUST_B64\\\",\\\"serverKeyStoreBase64EnvironmentName\\\":\\\"SCHOLARCHAIN_TLS_SERVER_KEYSTORE_B64\\\",\\\"serverPasswordEnvironmentName\\\":\\\"SCHOLARCHAIN_TLS_SERVER_PASSWORD\\\"}\",\"tlsConfigSha256\":\"028cc6918ff1740ebd10d90e88829b4259956533fd55c16bf2e40fdd4d233e80\"},\"ranking\":{\"tlsConfigCanonicalJson\":\"{\\\"peerTrustPasswordEnvironmentName\\\":\\\"SCHOLARCHAIN_TLS_PEER_PASSWORD\\\",\\\"peerTrustStoreBase64EnvironmentName\\\":\\\"SCHOLARCHAIN_TLS_PEER_TRUST_B64\\\",\\\"serverKeyStoreBase64EnvironmentName\\\":\\\"SCHOLARCHAIN_TLS_SERVER_KEYSTORE_B64\\\",\\\"serverPasswordEnvironmentName\\\":\\\"SCHOLARCHAIN_TLS_SERVER_PASSWORD\\\"}\",\"tlsConfigSha256\":\"028cc6918ff1740ebd10d90e88829b4259956533fd55c16bf2e40fdd4d233e80\"},\"synthesis\":{\"tlsConfigCanonicalJson\":\"{\\\"peerTrustPasswordEnvironmentName\\\":\\\"SCHOLARCHAIN_TLS_PEER_PASSWORD\\\",\\\"peerTrustStoreBase64EnvironmentName\\\":\\\"SCHOLARCHAIN_TLS_PEER_TRUST_B64\\\",\\\"serverKeyStoreBase64EnvironmentName\\\":\\\"SCHOLARCHAIN_TLS_SERVER_KEYSTORE_B64\\\",\\\"serverPasswordEnvironmentName\\\":\\\"SCHOLARCHAIN_TLS_SERVER_PASSWORD\\\"}\",\"tlsConfigSha256\":\"028cc6918ff1740ebd10d90e88829b4259956533fd55c16bf2e40fdd4d233e80\"},\"vector\":{\"tlsConfigCanonicalJson\":\"{\\\"peerTrustPasswordEnvironmentName\\\":\\\"SCHOLARCHAIN_TLS_PEER_PASSWORD\\\",\\\"peerTrustStoreBase64EnvironmentName\\\":\\\"SCHOLARCHAIN_TLS_PEER_TRUST_B64\\\",\\\"serverKeyStoreBase64EnvironmentName\\\":\\\"SCHOLARCHAIN_TLS_SERVER_KEYSTORE_B64\\\",\\\"serverPasswordEnvironmentName\\\":\\\"SCHOLARCHAIN_TLS_SERVER_PASSWORD\\\"}\",\"tlsConfigSha256\":\"028cc6918ff1740ebd10d90e88829b4259956533fd55c16bf2e40fdd4d233e80\"},\"verification\":{\"tlsConfigCanonicalJson\":\"{\\\"peerTrustPasswordEnvironmentName\\\":\\\"SCHOLARCHAIN_TLS_PEER_PASSWORD\\\",\\\"peerTrustStoreBase64EnvironmentName\\\":\\\"SCHOLARCHAIN_TLS_PEER_TRUST_B64\\\",\\\"serverKeyStoreBase64EnvironmentName\\\":\\\"SCHOLARCHAIN_TLS_SERVER_KEYSTORE_B64\\\",\\\"serverPasswordEnvironmentName\\\":\\\"SCHOLARCHAIN_TLS_SERVER_PASSWORD\\\"}\",\"tlsConfigSha256\":\"028cc6918ff1740ebd10d90e88829b4259956533fd55c16bf2e40fdd4d233e80\"},\"worker\":{\"tlsConfigCanonicalJson\":\"{\\\"peerTrustPasswordEnvironmentName\\\":\\\"SCHOLARCHAIN_TLS_PEER_PASSWORD\\\",\\\"peerTrustStoreBase64EnvironmentName\\\":\\\"SCHOLARCHAIN_TLS_PEER_TRUST_B64\\\",\\\"serverKeyStoreBase64EnvironmentName\\\":\\\"SCHOLARCHAIN_TLS_SERVER_KEYSTORE_B64\\\",\\\"serverPasswordEnvironmentName\\\":\\\"SCHOLARCHAIN_TLS_SERVER_PASSWORD\\\"}\",\"tlsConfigSha256\":\"028cc6918ff1740ebd10d90e88829b4259956533fd55c16bf2e40fdd4d233e80\"}},\"roles\":{\"graph\":{\"cloudMapHost\":\"graph.scholarchain.internal\",\"credentialBindings\":[{\"envName\":\"SCHOLARCHAIN_SERVICE_WORKER_TOKEN\",\"principalId\":\"service:worker\",\"scopes\":[\"internal:graph\",\"rpc:delegate:worker\"]},{\"envName\":\"SCHOLARCHAIN_OPERATOR_TOKEN\",\"principalId\":\"phase15:operator\",\"scopes\":[\"metrics:read\"]}],\"secrets\":[{\"envName\":\"SCHOLARCHAIN_TLS_SERVER_KEYSTORE_B64\",\"expectedKmsKeyId\":null,\"expectedSecretName\":\"scholarchain/local/graph/SCHOLARCHAIN_TLS_SERVER_KEYSTORE_B64\",\"kind\":\"tls_server_pkcs12_b64\",\"secretArn\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/graph/SCHOLARCHAIN_TLS_SERVER_KEYSTORE_B64\"},{\"envName\":\"SCHOLARCHAIN_TLS_SERVER_PASSWORD\",\"expectedKmsKeyId\":null,\"expectedSecretName\":\"scholarchain/local/graph/SCHOLARCHAIN_TLS_SERVER_PASSWORD\",\"kind\":\"tls_server_password\",\"secretArn\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/graph/SCHOLARCHAIN_TLS_SERVER_PASSWORD\"},{\"envName\":\"SCHOLARCHAIN_TLS_PEER_TRUST_B64\",\"expectedKmsKeyId\":null,\"expectedSecretName\":\"scholarchain/local/graph/SCHOLARCHAIN_TLS_PEER_TRUST_B64\",\"kind\":\"tls_peer_pkcs12_b64\",\"secretArn\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/graph/SCHOLARCHAIN_TLS_PEER_TRUST_B64\"},{\"envName\":\"SCHOLARCHAIN_TLS_PEER_PASSWORD\",\"expectedKmsKeyId\":null,\"expectedSecretName\":\"scholarchain/local/graph/SCHOLARCHAIN_TLS_PEER_PASSWORD\",\"kind\":\"tls_peer_password\",\"secretArn\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/graph/SCHOLARCHAIN_TLS_PEER_PASSWORD\"}]},\"query\":{\"cloudMapHost\":\"query.scholarchain.internal\",\"credentialBindings\":[{\"envName\":\"SCHOLARCHAIN_SERVICE_QUERY_TOKEN\",\"principalId\":\"service:query\",\"scopes\":[\"internal:worker\",\"rpc:delegate:query\"]},{\"envName\":\"SCHOLARCHAIN_OPERATOR_TOKEN\",\"principalId\":\"phase15:operator\",\"scopes\":[\"metrics:read\",\"query:read\",\"query:write\"]}],\"secrets\":[{\"envName\":\"SCHOLARCHAIN_TLS_SERVER_KEYSTORE_B64\",\"expectedKmsKeyId\":null,\"expectedSecretName\":\"scholarchain/local/query/SCHOLARCHAIN_TLS_SERVER_KEYSTORE_B64\",\"kind\":\"tls_server_pkcs12_b64\",\"secretArn\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/query/SCHOLARCHAIN_TLS_SERVER_KEYSTORE_B64\"},{\"envName\":\"SCHOLARCHAIN_TLS_SERVER_PASSWORD\",\"expectedKmsKeyId\":null,\"expectedSecretName\":\"scholarchain/local/query/SCHOLARCHAIN_TLS_SERVER_PASSWORD\",\"kind\":\"tls_server_password\",\"secretArn\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/query/SCHOLARCHAIN_TLS_SERVER_PASSWORD\"},{\"envName\":\"SCHOLARCHAIN_TLS_PEER_TRUST_B64\",\"expectedKmsKeyId\":null,\"expectedSecretName\":\"scholarchain/local/query/SCHOLARCHAIN_TLS_PEER_TRUST_B64\",\"kind\":\"tls_peer_pkcs12_b64\",\"secretArn\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/query/SCHOLARCHAIN_TLS_PEER_TRUST_B64\"},{\"envName\":\"SCHOLARCHAIN_TLS_PEER_PASSWORD\",\"expectedKmsKeyId\":null,\"expectedSecretName\":\"scholarchain/local/query/SCHOLARCHAIN_TLS_PEER_PASSWORD\",\"kind\":\"tls_peer_password\",\"secretArn\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/query/SCHOLARCHAIN_TLS_PEER_PASSWORD\"}]},\"ranking\":{\"cloudMapHost\":\"ranking.scholarchain.internal\",\"credentialBindings\":[{\"envName\":\"SCHOLARCHAIN_SERVICE_WORKER_TOKEN\",\"principalId\":\"service:worker\",\"scopes\":[\"internal:ranking\",\"rpc:delegate:worker\"]},{\"envName\":\"SCHOLARCHAIN_OPERATOR_TOKEN\",\"principalId\":\"phase15:operator\",\"scopes\":[\"metrics:read\"]}],\"secrets\":[{\"envName\":\"SCHOLARCHAIN_TLS_SERVER_KEYSTORE_B64\",\"expectedKmsKeyId\":null,\"expectedSecretName\":\"scholarchain/local/ranking/SCHOLARCHAIN_TLS_SERVER_KEYSTORE_B64\",\"kind\":\"tls_server_pkcs12_b64\",\"secretArn\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/ranking/SCHOLARCHAIN_TLS_SERVER_KEYSTORE_B64\"},{\"envName\":\"SCHOLARCHAIN_TLS_SERVER_PASSWORD\",\"expectedKmsKeyId\":null,\"expectedSecretName\":\"scholarchain/local/ranking/SCHOLARCHAIN_TLS_SERVER_PASSWORD\",\"kind\":\"tls_server_password\",\"secretArn\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/ranking/SCHOLARCHAIN_TLS_SERVER_PASSWORD\"},{\"envName\":\"SCHOLARCHAIN_TLS_PEER_TRUST_B64\",\"expectedKmsKeyId\":null,\"expectedSecretName\":\"scholarchain/local/ranking/SCHOLARCHAIN_TLS_PEER_TRUST_B64\",\"kind\":\"tls_peer_pkcs12_b64\",\"secretArn\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/ranking/SCHOLARCHAIN_TLS_PEER_TRUST_B64\"},{\"envName\":\"SCHOLARCHAIN_TLS_PEER_PASSWORD\",\"expectedKmsKeyId\":null,\"expectedSecretName\":\"scholarchain/local/ranking/SCHOLARCHAIN_TLS_PEER_PASSWORD\",\"kind\":\"tls_peer_password\",\"secretArn\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/ranking/SCHOLARCHAIN_TLS_PEER_PASSWORD\"}]},\"synthesis\":{\"cloudMapHost\":\"synthesis.scholarchain.internal\",\"credentialBindings\":[{\"envName\":\"SCHOLARCHAIN_SERVICE_WORKER_TOKEN\",\"principalId\":\"service:worker\",\"scopes\":[\"internal:synthesis\",\"rpc:delegate:worker\"]},{\"envName\":\"SCHOLARCHAIN_OPERATOR_TOKEN\",\"principalId\":\"phase15:operator\",\"scopes\":[\"metrics:read\"]}],\"secrets\":[{\"envName\":\"SCHOLARCHAIN_TLS_SERVER_KEYSTORE_B64\",\"expectedKmsKeyId\":null,\"expectedSecretName\":\"scholarchain/local/synthesis/SCHOLARCHAIN_TLS_SERVER_KEYSTORE_B64\",\"kind\":\"tls_server_pkcs12_b64\",\"secretArn\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/synthesis/SCHOLARCHAIN_TLS_SERVER_KEYSTORE_B64\"},{\"envName\":\"SCHOLARCHAIN_TLS_SERVER_PASSWORD\",\"expectedKmsKeyId\":null,\"expectedSecretName\":\"scholarchain/local/synthesis/SCHOLARCHAIN_TLS_SERVER_PASSWORD\",\"kind\":\"tls_server_password\",\"secretArn\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/synthesis/SCHOLARCHAIN_TLS_SERVER_PASSWORD\"},{\"envName\":\"SCHOLARCHAIN_TLS_PEER_TRUST_B64\",\"expectedKmsKeyId\":null,\"expectedSecretName\":\"scholarchain/local/synthesis/SCHOLARCHAIN_TLS_PEER_TRUST_B64\",\"kind\":\"tls_peer_pkcs12_b64\",\"secretArn\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/synthesis/SCHOLARCHAIN_TLS_PEER_TRUST_B64\"},{\"envName\":\"SCHOLARCHAIN_TLS_PEER_PASSWORD\",\"expectedKmsKeyId\":null,\"expectedSecretName\":\"scholarchain/local/synthesis/SCHOLARCHAIN_TLS_PEER_PASSWORD\",\"kind\":\"tls_peer_password\",\"secretArn\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/synthesis/SCHOLARCHAIN_TLS_PEER_PASSWORD\"}]},\"vector\":{\"cloudMapHost\":\"vector.scholarchain.internal\",\"credentialBindings\":[{\"envName\":\"SCHOLARCHAIN_SERVICE_WORKER_TOKEN\",\"principalId\":\"service:worker\",\"scopes\":[\"internal:vector\",\"rpc:delegate:worker\"]},{\"envName\":\"SCHOLARCHAIN_OPERATOR_TOKEN\",\"principalId\":\"phase15:operator\",\"scopes\":[\"metrics:read\"]}],\"secrets\":[{\"envName\":\"SCHOLARCHAIN_TLS_SERVER_KEYSTORE_B64\",\"expectedKmsKeyId\":null,\"expectedSecretName\":\"scholarchain/local/vector/SCHOLARCHAIN_TLS_SERVER_KEYSTORE_B64\",\"kind\":\"tls_server_pkcs12_b64\",\"secretArn\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/vector/SCHOLARCHAIN_TLS_SERVER_KEYSTORE_B64\"},{\"envName\":\"SCHOLARCHAIN_TLS_SERVER_PASSWORD\",\"expectedKmsKeyId\":null,\"expectedSecretName\":\"scholarchain/local/vector/SCHOLARCHAIN_TLS_SERVER_PASSWORD\",\"kind\":\"tls_server_password\",\"secretArn\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/vector/SCHOLARCHAIN_TLS_SERVER_PASSWORD\"},{\"envName\":\"SCHOLARCHAIN_TLS_PEER_TRUST_B64\",\"expectedKmsKeyId\":null,\"expectedSecretName\":\"scholarchain/local/vector/SCHOLARCHAIN_TLS_PEER_TRUST_B64\",\"kind\":\"tls_peer_pkcs12_b64\",\"secretArn\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/vector/SCHOLARCHAIN_TLS_PEER_TRUST_B64\"},{\"envName\":\"SCHOLARCHAIN_TLS_PEER_PASSWORD\",\"expectedKmsKeyId\":null,\"expectedSecretName\":\"scholarchain/local/vector/SCHOLARCHAIN_TLS_PEER_PASSWORD\",\"kind\":\"tls_peer_password\",\"secretArn\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/vector/SCHOLARCHAIN_TLS_PEER_PASSWORD\"}]},\"verification\":{\"cloudMapHost\":\"verification.scholarchain.internal\",\"credentialBindings\":[{\"envName\":\"SCHOLARCHAIN_SERVICE_WORKER_TOKEN\",\"principalId\":\"service:worker\",\"scopes\":[\"internal:verification\",\"rpc:delegate:worker\"]},{\"envName\":\"SCHOLARCHAIN_OPERATOR_TOKEN\",\"principalId\":\"phase15:operator\",\"scopes\":[\"metrics:read\"]}],\"secrets\":[{\"envName\":\"SCHOLARCHAIN_TLS_SERVER_KEYSTORE_B64\",\"expectedKmsKeyId\":null,\"expectedSecretName\":\"scholarchain/local/verification/SCHOLARCHAIN_TLS_SERVER_KEYSTORE_B64\",\"kind\":\"tls_server_pkcs12_b64\",\"secretArn\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/verification/SCHOLARCHAIN_TLS_SERVER_KEYSTORE_B64\"},{\"envName\":\"SCHOLARCHAIN_TLS_SERVER_PASSWORD\",\"expectedKmsKeyId\":null,\"expectedSecretName\":\"scholarchain/local/verification/SCHOLARCHAIN_TLS_SERVER_PASSWORD\",\"kind\":\"tls_server_password\",\"secretArn\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/verification/SCHOLARCHAIN_TLS_SERVER_PASSWORD\"},{\"envName\":\"SCHOLARCHAIN_TLS_PEER_TRUST_B64\",\"expectedKmsKeyId\":null,\"expectedSecretName\":\"scholarchain/local/verification/SCHOLARCHAIN_TLS_PEER_TRUST_B64\",\"kind\":\"tls_peer_pkcs12_b64\",\"secretArn\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/verification/SCHOLARCHAIN_TLS_PEER_TRUST_B64\"},{\"envName\":\"SCHOLARCHAIN_TLS_PEER_PASSWORD\",\"expectedKmsKeyId\":null,\"expectedSecretName\":\"scholarchain/local/verification/SCHOLARCHAIN_TLS_PEER_PASSWORD\",\"kind\":\"tls_peer_password\",\"secretArn\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/verification/SCHOLARCHAIN_TLS_PEER_PASSWORD\"}]},\"worker\":{\"cloudMapHost\":\"worker.scholarchain.internal\",\"credentialBindings\":[{\"envName\":\"SCHOLARCHAIN_SERVICE_QUERY_TOKEN\",\"principalId\":\"service:query\",\"scopes\":[\"internal:worker\",\"rpc:delegate:query\"]},{\"envName\":\"SCHOLARCHAIN_SERVICE_WORKER_TOKEN\",\"principalId\":\"service:worker\",\"scopes\":[\"internal:graph\",\"internal:vector\",\"internal:ranking\",\"internal:synthesis\",\"internal:verification\",\"rpc:delegate:worker\"]},{\"envName\":\"SCHOLARCHAIN_OPERATOR_TOKEN\",\"principalId\":\"phase15:operator\",\"scopes\":[\"metrics:read\"]}],\"secrets\":[{\"envName\":\"SCHOLARCHAIN_TLS_SERVER_KEYSTORE_B64\",\"expectedKmsKeyId\":null,\"expectedSecretName\":\"scholarchain/local/worker/SCHOLARCHAIN_TLS_SERVER_KEYSTORE_B64\",\"kind\":\"tls_server_pkcs12_b64\",\"secretArn\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/worker/SCHOLARCHAIN_TLS_SERVER_KEYSTORE_B64\"},{\"envName\":\"SCHOLARCHAIN_TLS_SERVER_PASSWORD\",\"expectedKmsKeyId\":null,\"expectedSecretName\":\"scholarchain/local/worker/SCHOLARCHAIN_TLS_SERVER_PASSWORD\",\"kind\":\"tls_server_password\",\"secretArn\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/worker/SCHOLARCHAIN_TLS_SERVER_PASSWORD\"},{\"envName\":\"SCHOLARCHAIN_TLS_PEER_TRUST_B64\",\"expectedKmsKeyId\":null,\"expectedSecretName\":\"scholarchain/local/worker/SCHOLARCHAIN_TLS_PEER_TRUST_B64\",\"kind\":\"tls_peer_pkcs12_b64\",\"secretArn\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/worker/SCHOLARCHAIN_TLS_PEER_TRUST_B64\"},{\"envName\":\"SCHOLARCHAIN_TLS_PEER_PASSWORD\",\"expectedKmsKeyId\":null,\"expectedSecretName\":\"scholarchain/local/worker/SCHOLARCHAIN_TLS_PEER_PASSWORD\",\"kind\":\"tls_peer_password\",\"secretArn\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/worker/SCHOLARCHAIN_TLS_PEER_PASSWORD\"}]}},\"runtimeImageDigest\":\"sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa\",\"runtimeSourceSha256\":\"eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee\",\"schema\":\"scholarchain.runtime-secret-scope.v3\"}")
    approved_runtime_secret_scope_sha256             = sha256("{\"accountId\":\"001531385091\",\"applicationArtifactSha256\":\"dddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddd\",\"applicationGitSha\":\"8780c115d5ac27563ab692809d8c61dc77ed337c\",\"applicationSourceSha256\":\"cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc\",\"cloudMapNamespace\":\"scholarchain.internal\",\"environment\":\"local\",\"logicalCredentials\":[{\"consumers\":[{\"envName\":\"SCHOLARCHAIN_SERVICE_QUERY_TOKEN\",\"role\":\"query\"},{\"envName\":\"SCHOLARCHAIN_SERVICE_QUERY_TOKEN\",\"role\":\"worker\"}],\"expectedKmsKeyId\":null,\"expectedSecretName\":\"scholarchain/local/credentials/service-query\",\"id\":\"service-query\",\"principalId\":\"service:query\",\"secretArn\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/credentials/service-query\"},{\"consumers\":[{\"envName\":\"SCHOLARCHAIN_SERVICE_WORKER_TOKEN\",\"role\":\"worker\"},{\"envName\":\"SCHOLARCHAIN_SERVICE_WORKER_TOKEN\",\"role\":\"graph\"},{\"envName\":\"SCHOLARCHAIN_SERVICE_WORKER_TOKEN\",\"role\":\"vector\"},{\"envName\":\"SCHOLARCHAIN_SERVICE_WORKER_TOKEN\",\"role\":\"ranking\"},{\"envName\":\"SCHOLARCHAIN_SERVICE_WORKER_TOKEN\",\"role\":\"synthesis\"},{\"envName\":\"SCHOLARCHAIN_SERVICE_WORKER_TOKEN\",\"role\":\"verification\"}],\"expectedKmsKeyId\":null,\"expectedSecretName\":\"scholarchain/local/credentials/service-worker\",\"id\":\"service-worker\",\"principalId\":\"service:worker\",\"secretArn\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/credentials/service-worker\"},{\"consumers\":[{\"envName\":\"SCHOLARCHAIN_OPERATOR_TOKEN\",\"role\":\"query\"},{\"envName\":\"SCHOLARCHAIN_OPERATOR_TOKEN\",\"role\":\"graph\"},{\"envName\":\"SCHOLARCHAIN_OPERATOR_TOKEN\",\"role\":\"vector\"},{\"envName\":\"SCHOLARCHAIN_OPERATOR_TOKEN\",\"role\":\"ranking\"},{\"envName\":\"SCHOLARCHAIN_OPERATOR_TOKEN\",\"role\":\"synthesis\"},{\"envName\":\"SCHOLARCHAIN_OPERATOR_TOKEN\",\"role\":\"verification\"},{\"envName\":\"SCHOLARCHAIN_OPERATOR_TOKEN\",\"role\":\"worker\"},{\"envName\":\"SCHOLARCHAIN_METRICS_TOKEN\",\"role\":\"private_operator\"}],\"expectedKmsKeyId\":null,\"expectedSecretName\":\"scholarchain/local/credentials/private-operator\",\"id\":\"private-operator\",\"principalId\":\"phase15:operator\",\"secretArn\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/credentials/private-operator\"}],\"privateOperatorImageDigest\":\"sha256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb\",\"privateOperatorSourceSha256\":\"2ee24d72105db9cb0dce98eb776dbd220702ef118348b4ede3397a1442a24017\",\"region\":\"us-east-2\",\"roleConfigBindings\":{\"graph\":{\"tlsConfigCanonicalJson\":\"{\\\"peerTrustPasswordEnvironmentName\\\":\\\"SCHOLARCHAIN_TLS_PEER_PASSWORD\\\",\\\"peerTrustStoreBase64EnvironmentName\\\":\\\"SCHOLARCHAIN_TLS_PEER_TRUST_B64\\\",\\\"serverKeyStoreBase64EnvironmentName\\\":\\\"SCHOLARCHAIN_TLS_SERVER_KEYSTORE_B64\\\",\\\"serverPasswordEnvironmentName\\\":\\\"SCHOLARCHAIN_TLS_SERVER_PASSWORD\\\"}\",\"tlsConfigSha256\":\"028cc6918ff1740ebd10d90e88829b4259956533fd55c16bf2e40fdd4d233e80\"},\"query\":{\"tlsConfigCanonicalJson\":\"{\\\"peerTrustPasswordEnvironmentName\\\":\\\"SCHOLARCHAIN_TLS_PEER_PASSWORD\\\",\\\"peerTrustStoreBase64EnvironmentName\\\":\\\"SCHOLARCHAIN_TLS_PEER_TRUST_B64\\\",\\\"serverKeyStoreBase64EnvironmentName\\\":\\\"SCHOLARCHAIN_TLS_SERVER_KEYSTORE_B64\\\",\\\"serverPasswordEnvironmentName\\\":\\\"SCHOLARCHAIN_TLS_SERVER_PASSWORD\\\"}\",\"tlsConfigSha256\":\"028cc6918ff1740ebd10d90e88829b4259956533fd55c16bf2e40fdd4d233e80\"},\"ranking\":{\"tlsConfigCanonicalJson\":\"{\\\"peerTrustPasswordEnvironmentName\\\":\\\"SCHOLARCHAIN_TLS_PEER_PASSWORD\\\",\\\"peerTrustStoreBase64EnvironmentName\\\":\\\"SCHOLARCHAIN_TLS_PEER_TRUST_B64\\\",\\\"serverKeyStoreBase64EnvironmentName\\\":\\\"SCHOLARCHAIN_TLS_SERVER_KEYSTORE_B64\\\",\\\"serverPasswordEnvironmentName\\\":\\\"SCHOLARCHAIN_TLS_SERVER_PASSWORD\\\"}\",\"tlsConfigSha256\":\"028cc6918ff1740ebd10d90e88829b4259956533fd55c16bf2e40fdd4d233e80\"},\"synthesis\":{\"tlsConfigCanonicalJson\":\"{\\\"peerTrustPasswordEnvironmentName\\\":\\\"SCHOLARCHAIN_TLS_PEER_PASSWORD\\\",\\\"peerTrustStoreBase64EnvironmentName\\\":\\\"SCHOLARCHAIN_TLS_PEER_TRUST_B64\\\",\\\"serverKeyStoreBase64EnvironmentName\\\":\\\"SCHOLARCHAIN_TLS_SERVER_KEYSTORE_B64\\\",\\\"serverPasswordEnvironmentName\\\":\\\"SCHOLARCHAIN_TLS_SERVER_PASSWORD\\\"}\",\"tlsConfigSha256\":\"028cc6918ff1740ebd10d90e88829b4259956533fd55c16bf2e40fdd4d233e80\"},\"vector\":{\"tlsConfigCanonicalJson\":\"{\\\"peerTrustPasswordEnvironmentName\\\":\\\"SCHOLARCHAIN_TLS_PEER_PASSWORD\\\",\\\"peerTrustStoreBase64EnvironmentName\\\":\\\"SCHOLARCHAIN_TLS_PEER_TRUST_B64\\\",\\\"serverKeyStoreBase64EnvironmentName\\\":\\\"SCHOLARCHAIN_TLS_SERVER_KEYSTORE_B64\\\",\\\"serverPasswordEnvironmentName\\\":\\\"SCHOLARCHAIN_TLS_SERVER_PASSWORD\\\"}\",\"tlsConfigSha256\":\"028cc6918ff1740ebd10d90e88829b4259956533fd55c16bf2e40fdd4d233e80\"},\"verification\":{\"tlsConfigCanonicalJson\":\"{\\\"peerTrustPasswordEnvironmentName\\\":\\\"SCHOLARCHAIN_TLS_PEER_PASSWORD\\\",\\\"peerTrustStoreBase64EnvironmentName\\\":\\\"SCHOLARCHAIN_TLS_PEER_TRUST_B64\\\",\\\"serverKeyStoreBase64EnvironmentName\\\":\\\"SCHOLARCHAIN_TLS_SERVER_KEYSTORE_B64\\\",\\\"serverPasswordEnvironmentName\\\":\\\"SCHOLARCHAIN_TLS_SERVER_PASSWORD\\\"}\",\"tlsConfigSha256\":\"028cc6918ff1740ebd10d90e88829b4259956533fd55c16bf2e40fdd4d233e80\"},\"worker\":{\"tlsConfigCanonicalJson\":\"{\\\"peerTrustPasswordEnvironmentName\\\":\\\"SCHOLARCHAIN_TLS_PEER_PASSWORD\\\",\\\"peerTrustStoreBase64EnvironmentName\\\":\\\"SCHOLARCHAIN_TLS_PEER_TRUST_B64\\\",\\\"serverKeyStoreBase64EnvironmentName\\\":\\\"SCHOLARCHAIN_TLS_SERVER_KEYSTORE_B64\\\",\\\"serverPasswordEnvironmentName\\\":\\\"SCHOLARCHAIN_TLS_SERVER_PASSWORD\\\"}\",\"tlsConfigSha256\":\"028cc6918ff1740ebd10d90e88829b4259956533fd55c16bf2e40fdd4d233e80\"}},\"roles\":{\"graph\":{\"cloudMapHost\":\"graph.scholarchain.internal\",\"credentialBindings\":[{\"envName\":\"SCHOLARCHAIN_SERVICE_WORKER_TOKEN\",\"principalId\":\"service:worker\",\"scopes\":[\"internal:graph\",\"rpc:delegate:worker\"]},{\"envName\":\"SCHOLARCHAIN_OPERATOR_TOKEN\",\"principalId\":\"phase15:operator\",\"scopes\":[\"metrics:read\"]}],\"secrets\":[{\"envName\":\"SCHOLARCHAIN_TLS_SERVER_KEYSTORE_B64\",\"expectedKmsKeyId\":null,\"expectedSecretName\":\"scholarchain/local/graph/SCHOLARCHAIN_TLS_SERVER_KEYSTORE_B64\",\"kind\":\"tls_server_pkcs12_b64\",\"secretArn\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/graph/SCHOLARCHAIN_TLS_SERVER_KEYSTORE_B64\"},{\"envName\":\"SCHOLARCHAIN_TLS_SERVER_PASSWORD\",\"expectedKmsKeyId\":null,\"expectedSecretName\":\"scholarchain/local/graph/SCHOLARCHAIN_TLS_SERVER_PASSWORD\",\"kind\":\"tls_server_password\",\"secretArn\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/graph/SCHOLARCHAIN_TLS_SERVER_PASSWORD\"},{\"envName\":\"SCHOLARCHAIN_TLS_PEER_TRUST_B64\",\"expectedKmsKeyId\":null,\"expectedSecretName\":\"scholarchain/local/graph/SCHOLARCHAIN_TLS_PEER_TRUST_B64\",\"kind\":\"tls_peer_pkcs12_b64\",\"secretArn\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/graph/SCHOLARCHAIN_TLS_PEER_TRUST_B64\"},{\"envName\":\"SCHOLARCHAIN_TLS_PEER_PASSWORD\",\"expectedKmsKeyId\":null,\"expectedSecretName\":\"scholarchain/local/graph/SCHOLARCHAIN_TLS_PEER_PASSWORD\",\"kind\":\"tls_peer_password\",\"secretArn\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/graph/SCHOLARCHAIN_TLS_PEER_PASSWORD\"}]},\"query\":{\"cloudMapHost\":\"query.scholarchain.internal\",\"credentialBindings\":[{\"envName\":\"SCHOLARCHAIN_SERVICE_QUERY_TOKEN\",\"principalId\":\"service:query\",\"scopes\":[\"internal:worker\",\"rpc:delegate:query\"]},{\"envName\":\"SCHOLARCHAIN_OPERATOR_TOKEN\",\"principalId\":\"phase15:operator\",\"scopes\":[\"metrics:read\",\"query:read\",\"query:write\"]}],\"secrets\":[{\"envName\":\"SCHOLARCHAIN_TLS_SERVER_KEYSTORE_B64\",\"expectedKmsKeyId\":null,\"expectedSecretName\":\"scholarchain/local/query/SCHOLARCHAIN_TLS_SERVER_KEYSTORE_B64\",\"kind\":\"tls_server_pkcs12_b64\",\"secretArn\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/query/SCHOLARCHAIN_TLS_SERVER_KEYSTORE_B64\"},{\"envName\":\"SCHOLARCHAIN_TLS_SERVER_PASSWORD\",\"expectedKmsKeyId\":null,\"expectedSecretName\":\"scholarchain/local/query/SCHOLARCHAIN_TLS_SERVER_PASSWORD\",\"kind\":\"tls_server_password\",\"secretArn\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/query/SCHOLARCHAIN_TLS_SERVER_PASSWORD\"},{\"envName\":\"SCHOLARCHAIN_TLS_PEER_TRUST_B64\",\"expectedKmsKeyId\":null,\"expectedSecretName\":\"scholarchain/local/query/SCHOLARCHAIN_TLS_PEER_TRUST_B64\",\"kind\":\"tls_peer_pkcs12_b64\",\"secretArn\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/query/SCHOLARCHAIN_TLS_PEER_TRUST_B64\"},{\"envName\":\"SCHOLARCHAIN_TLS_PEER_PASSWORD\",\"expectedKmsKeyId\":null,\"expectedSecretName\":\"scholarchain/local/query/SCHOLARCHAIN_TLS_PEER_PASSWORD\",\"kind\":\"tls_peer_password\",\"secretArn\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/query/SCHOLARCHAIN_TLS_PEER_PASSWORD\"}]},\"ranking\":{\"cloudMapHost\":\"ranking.scholarchain.internal\",\"credentialBindings\":[{\"envName\":\"SCHOLARCHAIN_SERVICE_WORKER_TOKEN\",\"principalId\":\"service:worker\",\"scopes\":[\"internal:ranking\",\"rpc:delegate:worker\"]},{\"envName\":\"SCHOLARCHAIN_OPERATOR_TOKEN\",\"principalId\":\"phase15:operator\",\"scopes\":[\"metrics:read\"]}],\"secrets\":[{\"envName\":\"SCHOLARCHAIN_TLS_SERVER_KEYSTORE_B64\",\"expectedKmsKeyId\":null,\"expectedSecretName\":\"scholarchain/local/ranking/SCHOLARCHAIN_TLS_SERVER_KEYSTORE_B64\",\"kind\":\"tls_server_pkcs12_b64\",\"secretArn\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/ranking/SCHOLARCHAIN_TLS_SERVER_KEYSTORE_B64\"},{\"envName\":\"SCHOLARCHAIN_TLS_SERVER_PASSWORD\",\"expectedKmsKeyId\":null,\"expectedSecretName\":\"scholarchain/local/ranking/SCHOLARCHAIN_TLS_SERVER_PASSWORD\",\"kind\":\"tls_server_password\",\"secretArn\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/ranking/SCHOLARCHAIN_TLS_SERVER_PASSWORD\"},{\"envName\":\"SCHOLARCHAIN_TLS_PEER_TRUST_B64\",\"expectedKmsKeyId\":null,\"expectedSecretName\":\"scholarchain/local/ranking/SCHOLARCHAIN_TLS_PEER_TRUST_B64\",\"kind\":\"tls_peer_pkcs12_b64\",\"secretArn\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/ranking/SCHOLARCHAIN_TLS_PEER_TRUST_B64\"},{\"envName\":\"SCHOLARCHAIN_TLS_PEER_PASSWORD\",\"expectedKmsKeyId\":null,\"expectedSecretName\":\"scholarchain/local/ranking/SCHOLARCHAIN_TLS_PEER_PASSWORD\",\"kind\":\"tls_peer_password\",\"secretArn\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/ranking/SCHOLARCHAIN_TLS_PEER_PASSWORD\"}]},\"synthesis\":{\"cloudMapHost\":\"synthesis.scholarchain.internal\",\"credentialBindings\":[{\"envName\":\"SCHOLARCHAIN_SERVICE_WORKER_TOKEN\",\"principalId\":\"service:worker\",\"scopes\":[\"internal:synthesis\",\"rpc:delegate:worker\"]},{\"envName\":\"SCHOLARCHAIN_OPERATOR_TOKEN\",\"principalId\":\"phase15:operator\",\"scopes\":[\"metrics:read\"]}],\"secrets\":[{\"envName\":\"SCHOLARCHAIN_TLS_SERVER_KEYSTORE_B64\",\"expectedKmsKeyId\":null,\"expectedSecretName\":\"scholarchain/local/synthesis/SCHOLARCHAIN_TLS_SERVER_KEYSTORE_B64\",\"kind\":\"tls_server_pkcs12_b64\",\"secretArn\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/synthesis/SCHOLARCHAIN_TLS_SERVER_KEYSTORE_B64\"},{\"envName\":\"SCHOLARCHAIN_TLS_SERVER_PASSWORD\",\"expectedKmsKeyId\":null,\"expectedSecretName\":\"scholarchain/local/synthesis/SCHOLARCHAIN_TLS_SERVER_PASSWORD\",\"kind\":\"tls_server_password\",\"secretArn\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/synthesis/SCHOLARCHAIN_TLS_SERVER_PASSWORD\"},{\"envName\":\"SCHOLARCHAIN_TLS_PEER_TRUST_B64\",\"expectedKmsKeyId\":null,\"expectedSecretName\":\"scholarchain/local/synthesis/SCHOLARCHAIN_TLS_PEER_TRUST_B64\",\"kind\":\"tls_peer_pkcs12_b64\",\"secretArn\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/synthesis/SCHOLARCHAIN_TLS_PEER_TRUST_B64\"},{\"envName\":\"SCHOLARCHAIN_TLS_PEER_PASSWORD\",\"expectedKmsKeyId\":null,\"expectedSecretName\":\"scholarchain/local/synthesis/SCHOLARCHAIN_TLS_PEER_PASSWORD\",\"kind\":\"tls_peer_password\",\"secretArn\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/synthesis/SCHOLARCHAIN_TLS_PEER_PASSWORD\"}]},\"vector\":{\"cloudMapHost\":\"vector.scholarchain.internal\",\"credentialBindings\":[{\"envName\":\"SCHOLARCHAIN_SERVICE_WORKER_TOKEN\",\"principalId\":\"service:worker\",\"scopes\":[\"internal:vector\",\"rpc:delegate:worker\"]},{\"envName\":\"SCHOLARCHAIN_OPERATOR_TOKEN\",\"principalId\":\"phase15:operator\",\"scopes\":[\"metrics:read\"]}],\"secrets\":[{\"envName\":\"SCHOLARCHAIN_TLS_SERVER_KEYSTORE_B64\",\"expectedKmsKeyId\":null,\"expectedSecretName\":\"scholarchain/local/vector/SCHOLARCHAIN_TLS_SERVER_KEYSTORE_B64\",\"kind\":\"tls_server_pkcs12_b64\",\"secretArn\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/vector/SCHOLARCHAIN_TLS_SERVER_KEYSTORE_B64\"},{\"envName\":\"SCHOLARCHAIN_TLS_SERVER_PASSWORD\",\"expectedKmsKeyId\":null,\"expectedSecretName\":\"scholarchain/local/vector/SCHOLARCHAIN_TLS_SERVER_PASSWORD\",\"kind\":\"tls_server_password\",\"secretArn\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/vector/SCHOLARCHAIN_TLS_SERVER_PASSWORD\"},{\"envName\":\"SCHOLARCHAIN_TLS_PEER_TRUST_B64\",\"expectedKmsKeyId\":null,\"expectedSecretName\":\"scholarchain/local/vector/SCHOLARCHAIN_TLS_PEER_TRUST_B64\",\"kind\":\"tls_peer_pkcs12_b64\",\"secretArn\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/vector/SCHOLARCHAIN_TLS_PEER_TRUST_B64\"},{\"envName\":\"SCHOLARCHAIN_TLS_PEER_PASSWORD\",\"expectedKmsKeyId\":null,\"expectedSecretName\":\"scholarchain/local/vector/SCHOLARCHAIN_TLS_PEER_PASSWORD\",\"kind\":\"tls_peer_password\",\"secretArn\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/vector/SCHOLARCHAIN_TLS_PEER_PASSWORD\"}]},\"verification\":{\"cloudMapHost\":\"verification.scholarchain.internal\",\"credentialBindings\":[{\"envName\":\"SCHOLARCHAIN_SERVICE_WORKER_TOKEN\",\"principalId\":\"service:worker\",\"scopes\":[\"internal:verification\",\"rpc:delegate:worker\"]},{\"envName\":\"SCHOLARCHAIN_OPERATOR_TOKEN\",\"principalId\":\"phase15:operator\",\"scopes\":[\"metrics:read\"]}],\"secrets\":[{\"envName\":\"SCHOLARCHAIN_TLS_SERVER_KEYSTORE_B64\",\"expectedKmsKeyId\":null,\"expectedSecretName\":\"scholarchain/local/verification/SCHOLARCHAIN_TLS_SERVER_KEYSTORE_B64\",\"kind\":\"tls_server_pkcs12_b64\",\"secretArn\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/verification/SCHOLARCHAIN_TLS_SERVER_KEYSTORE_B64\"},{\"envName\":\"SCHOLARCHAIN_TLS_SERVER_PASSWORD\",\"expectedKmsKeyId\":null,\"expectedSecretName\":\"scholarchain/local/verification/SCHOLARCHAIN_TLS_SERVER_PASSWORD\",\"kind\":\"tls_server_password\",\"secretArn\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/verification/SCHOLARCHAIN_TLS_SERVER_PASSWORD\"},{\"envName\":\"SCHOLARCHAIN_TLS_PEER_TRUST_B64\",\"expectedKmsKeyId\":null,\"expectedSecretName\":\"scholarchain/local/verification/SCHOLARCHAIN_TLS_PEER_TRUST_B64\",\"kind\":\"tls_peer_pkcs12_b64\",\"secretArn\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/verification/SCHOLARCHAIN_TLS_PEER_TRUST_B64\"},{\"envName\":\"SCHOLARCHAIN_TLS_PEER_PASSWORD\",\"expectedKmsKeyId\":null,\"expectedSecretName\":\"scholarchain/local/verification/SCHOLARCHAIN_TLS_PEER_PASSWORD\",\"kind\":\"tls_peer_password\",\"secretArn\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/verification/SCHOLARCHAIN_TLS_PEER_PASSWORD\"}]},\"worker\":{\"cloudMapHost\":\"worker.scholarchain.internal\",\"credentialBindings\":[{\"envName\":\"SCHOLARCHAIN_SERVICE_QUERY_TOKEN\",\"principalId\":\"service:query\",\"scopes\":[\"internal:worker\",\"rpc:delegate:query\"]},{\"envName\":\"SCHOLARCHAIN_SERVICE_WORKER_TOKEN\",\"principalId\":\"service:worker\",\"scopes\":[\"internal:graph\",\"internal:vector\",\"internal:ranking\",\"internal:synthesis\",\"internal:verification\",\"rpc:delegate:worker\"]},{\"envName\":\"SCHOLARCHAIN_OPERATOR_TOKEN\",\"principalId\":\"phase15:operator\",\"scopes\":[\"metrics:read\"]}],\"secrets\":[{\"envName\":\"SCHOLARCHAIN_TLS_SERVER_KEYSTORE_B64\",\"expectedKmsKeyId\":null,\"expectedSecretName\":\"scholarchain/local/worker/SCHOLARCHAIN_TLS_SERVER_KEYSTORE_B64\",\"kind\":\"tls_server_pkcs12_b64\",\"secretArn\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/worker/SCHOLARCHAIN_TLS_SERVER_KEYSTORE_B64\"},{\"envName\":\"SCHOLARCHAIN_TLS_SERVER_PASSWORD\",\"expectedKmsKeyId\":null,\"expectedSecretName\":\"scholarchain/local/worker/SCHOLARCHAIN_TLS_SERVER_PASSWORD\",\"kind\":\"tls_server_password\",\"secretArn\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/worker/SCHOLARCHAIN_TLS_SERVER_PASSWORD\"},{\"envName\":\"SCHOLARCHAIN_TLS_PEER_TRUST_B64\",\"expectedKmsKeyId\":null,\"expectedSecretName\":\"scholarchain/local/worker/SCHOLARCHAIN_TLS_PEER_TRUST_B64\",\"kind\":\"tls_peer_pkcs12_b64\",\"secretArn\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/worker/SCHOLARCHAIN_TLS_PEER_TRUST_B64\"},{\"envName\":\"SCHOLARCHAIN_TLS_PEER_PASSWORD\",\"expectedKmsKeyId\":null,\"expectedSecretName\":\"scholarchain/local/worker/SCHOLARCHAIN_TLS_PEER_PASSWORD\",\"kind\":\"tls_peer_password\",\"secretArn\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/worker/SCHOLARCHAIN_TLS_PEER_PASSWORD\"}]}},\"runtimeImageDigest\":\"sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa\",\"runtimeSourceSha256\":\"eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee\",\"schema\":\"scholarchain.runtime-secret-scope.v3\"}")
    runtime_secret_readiness_receipt_json            = "{\"accountId\":\"001531385091\",\"apiCalls\":125,\"applicationArtifactSha256\":\"dddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddd\",\"applicationGitSha\":\"8780c115d5ac27563ab692809d8c61dc77ed337c\",\"applicationSourceSha256\":\"cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc\",\"certificateExpiresAt\":\"2026-12-15T13:56:12.130808+00:00\",\"certificateSans\":{\"graph\":\"graph.scholarchain.internal\",\"query\":\"query.scholarchain.internal\",\"ranking\":\"ranking.scholarchain.internal\",\"synthesis\":\"synthesis.scholarchain.internal\",\"vector\":\"vector.scholarchain.internal\",\"verification\":\"verification.scholarchain.internal\",\"worker\":\"worker.scholarchain.internal\"},\"certificateValidityDays\":30,\"cloudMapNamespace\":\"scholarchain.internal\",\"completedAt\":\"2026-11-25T13:56:12.130789Z\",\"privateOperatorImageDigest\":\"sha256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb\",\"privateOperatorSourceSha256\":\"2ee24d72105db9cb0dce98eb776dbd220702ef118348b4ede3397a1442a24017\",\"publicCaArtifact\":{\"bytes\":63,\"format\":\"PEM_CERTIFICATE_ONLY\",\"sha256\":\"4e9eccb5c55d6cb12eb75b91fb0524c4fe53283298aa1e45332d0024e6c920a9\",\"uploadPending\":true},\"publisherIdentity\":{\"callerArnPattern\":\"arn:aws:sts::001531385091:assumed-role/scholarchain-local-deployment/<session-redacted>\",\"callerArnSha256\":\"c213ae898171d91dd3b4b99222dad40d03f10a4e16157e1b22df9de381b1ba22\",\"canonicalRoleArn\":\"arn:aws:iam::001531385091:role/scholarchain-local-deployment\"},\"records\":[{\"bytes\":26,\"consumerRefs\":[{\"envName\":\"SCHOLARCHAIN_TLS_SERVER_KEYSTORE_B64\",\"role\":\"query\"}],\"ecsValueFrom\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/query/SCHOLARCHAIN_TLS_SERVER_KEYSTORE_B64:::version0001\",\"envName\":\"SCHOLARCHAIN_TLS_SERVER_KEYSTORE_B64\",\"kind\":\"tls_server_pkcs12_b64\",\"kmsKeyId\":null,\"logicalCredentialId\":null,\"principalId\":null,\"role\":\"query\",\"secretArn\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/query/SCHOLARCHAIN_TLS_SERVER_KEYSTORE_B64\",\"secretName\":\"scholarchain/local/query/SCHOLARCHAIN_TLS_SERVER_KEYSTORE_B64\",\"valueSha256\":\"d0d27d331559070a9c21646e4eeab742e216786cb3575dbdf427bdfdb0e82380\",\"versionId\":\"version0001\",\"versionStages\":[\"AWSCURRENT\"]},{\"bytes\":26,\"consumerRefs\":[{\"envName\":\"SCHOLARCHAIN_TLS_SERVER_PASSWORD\",\"role\":\"query\"}],\"ecsValueFrom\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/query/SCHOLARCHAIN_TLS_SERVER_PASSWORD:::version0001\",\"envName\":\"SCHOLARCHAIN_TLS_SERVER_PASSWORD\",\"kind\":\"tls_server_password\",\"kmsKeyId\":null,\"logicalCredentialId\":null,\"principalId\":null,\"role\":\"query\",\"secretArn\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/query/SCHOLARCHAIN_TLS_SERVER_PASSWORD\",\"secretName\":\"scholarchain/local/query/SCHOLARCHAIN_TLS_SERVER_PASSWORD\",\"valueSha256\":\"68a71b58dc148919feddbe32c483fd4ebd483e744cbb0bfb52f36a3a2590f3a5\",\"versionId\":\"version0001\",\"versionStages\":[\"AWSCURRENT\"]},{\"bytes\":26,\"consumerRefs\":[{\"envName\":\"SCHOLARCHAIN_TLS_PEER_TRUST_B64\",\"role\":\"query\"}],\"ecsValueFrom\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/query/SCHOLARCHAIN_TLS_PEER_TRUST_B64:::version0001\",\"envName\":\"SCHOLARCHAIN_TLS_PEER_TRUST_B64\",\"kind\":\"tls_peer_pkcs12_b64\",\"kmsKeyId\":null,\"logicalCredentialId\":null,\"principalId\":null,\"role\":\"query\",\"secretArn\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/query/SCHOLARCHAIN_TLS_PEER_TRUST_B64\",\"secretName\":\"scholarchain/local/query/SCHOLARCHAIN_TLS_PEER_TRUST_B64\",\"valueSha256\":\"f756fe4a1799d47a592b7843cf1809af16132d9c516919bda1d2864db020a195\",\"versionId\":\"version0001\",\"versionStages\":[\"AWSCURRENT\"]},{\"bytes\":26,\"consumerRefs\":[{\"envName\":\"SCHOLARCHAIN_TLS_PEER_PASSWORD\",\"role\":\"query\"}],\"ecsValueFrom\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/query/SCHOLARCHAIN_TLS_PEER_PASSWORD:::version0001\",\"envName\":\"SCHOLARCHAIN_TLS_PEER_PASSWORD\",\"kind\":\"tls_peer_password\",\"kmsKeyId\":null,\"logicalCredentialId\":null,\"principalId\":null,\"role\":\"query\",\"secretArn\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/query/SCHOLARCHAIN_TLS_PEER_PASSWORD\",\"secretName\":\"scholarchain/local/query/SCHOLARCHAIN_TLS_PEER_PASSWORD\",\"valueSha256\":\"91dcac0b1bb87f232ff0022ab70933468f7522b392441801b0638f67213c2e22\",\"versionId\":\"version0001\",\"versionStages\":[\"AWSCURRENT\"]},{\"bytes\":26,\"consumerRefs\":[{\"envName\":\"SCHOLARCHAIN_TLS_SERVER_KEYSTORE_B64\",\"role\":\"graph\"}],\"ecsValueFrom\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/graph/SCHOLARCHAIN_TLS_SERVER_KEYSTORE_B64:::version0001\",\"envName\":\"SCHOLARCHAIN_TLS_SERVER_KEYSTORE_B64\",\"kind\":\"tls_server_pkcs12_b64\",\"kmsKeyId\":null,\"logicalCredentialId\":null,\"principalId\":null,\"role\":\"graph\",\"secretArn\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/graph/SCHOLARCHAIN_TLS_SERVER_KEYSTORE_B64\",\"secretName\":\"scholarchain/local/graph/SCHOLARCHAIN_TLS_SERVER_KEYSTORE_B64\",\"valueSha256\":\"a4d4401d52f269033d5d2bae2c39630f783647f2acd02c0735c98015091664d5\",\"versionId\":\"version0001\",\"versionStages\":[\"AWSCURRENT\"]},{\"bytes\":26,\"consumerRefs\":[{\"envName\":\"SCHOLARCHAIN_TLS_SERVER_PASSWORD\",\"role\":\"graph\"}],\"ecsValueFrom\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/graph/SCHOLARCHAIN_TLS_SERVER_PASSWORD:::version0001\",\"envName\":\"SCHOLARCHAIN_TLS_SERVER_PASSWORD\",\"kind\":\"tls_server_password\",\"kmsKeyId\":null,\"logicalCredentialId\":null,\"principalId\":null,\"role\":\"graph\",\"secretArn\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/graph/SCHOLARCHAIN_TLS_SERVER_PASSWORD\",\"secretName\":\"scholarchain/local/graph/SCHOLARCHAIN_TLS_SERVER_PASSWORD\",\"valueSha256\":\"364aac832131cd31e80fa2917fa3dc2de6716a382286683835841205093706e3\",\"versionId\":\"version0001\",\"versionStages\":[\"AWSCURRENT\"]},{\"bytes\":26,\"consumerRefs\":[{\"envName\":\"SCHOLARCHAIN_TLS_PEER_TRUST_B64\",\"role\":\"graph\"}],\"ecsValueFrom\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/graph/SCHOLARCHAIN_TLS_PEER_TRUST_B64:::version0001\",\"envName\":\"SCHOLARCHAIN_TLS_PEER_TRUST_B64\",\"kind\":\"tls_peer_pkcs12_b64\",\"kmsKeyId\":null,\"logicalCredentialId\":null,\"principalId\":null,\"role\":\"graph\",\"secretArn\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/graph/SCHOLARCHAIN_TLS_PEER_TRUST_B64\",\"secretName\":\"scholarchain/local/graph/SCHOLARCHAIN_TLS_PEER_TRUST_B64\",\"valueSha256\":\"bf155a48d256eb5bd7e650599fbb4383e90984e077533af846a07d70bc9eaee4\",\"versionId\":\"version0001\",\"versionStages\":[\"AWSCURRENT\"]},{\"bytes\":26,\"consumerRefs\":[{\"envName\":\"SCHOLARCHAIN_TLS_PEER_PASSWORD\",\"role\":\"graph\"}],\"ecsValueFrom\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/graph/SCHOLARCHAIN_TLS_PEER_PASSWORD:::version0001\",\"envName\":\"SCHOLARCHAIN_TLS_PEER_PASSWORD\",\"kind\":\"tls_peer_password\",\"kmsKeyId\":null,\"logicalCredentialId\":null,\"principalId\":null,\"role\":\"graph\",\"secretArn\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/graph/SCHOLARCHAIN_TLS_PEER_PASSWORD\",\"secretName\":\"scholarchain/local/graph/SCHOLARCHAIN_TLS_PEER_PASSWORD\",\"valueSha256\":\"0ae896f8fa92182f329282ad21f5ed759666702cb8a07ed90b27a7add5127b5a\",\"versionId\":\"version0001\",\"versionStages\":[\"AWSCURRENT\"]},{\"bytes\":26,\"consumerRefs\":[{\"envName\":\"SCHOLARCHAIN_TLS_SERVER_KEYSTORE_B64\",\"role\":\"vector\"}],\"ecsValueFrom\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/vector/SCHOLARCHAIN_TLS_SERVER_KEYSTORE_B64:::version0001\",\"envName\":\"SCHOLARCHAIN_TLS_SERVER_KEYSTORE_B64\",\"kind\":\"tls_server_pkcs12_b64\",\"kmsKeyId\":null,\"logicalCredentialId\":null,\"principalId\":null,\"role\":\"vector\",\"secretArn\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/vector/SCHOLARCHAIN_TLS_SERVER_KEYSTORE_B64\",\"secretName\":\"scholarchain/local/vector/SCHOLARCHAIN_TLS_SERVER_KEYSTORE_B64\",\"valueSha256\":\"174ec00e9f1be8a0f5c39b4ac5f7c51edd9967bbcf9e5cbbe004753fc1b5681f\",\"versionId\":\"version0001\",\"versionStages\":[\"AWSCURRENT\"]},{\"bytes\":26,\"consumerRefs\":[{\"envName\":\"SCHOLARCHAIN_TLS_SERVER_PASSWORD\",\"role\":\"vector\"}],\"ecsValueFrom\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/vector/SCHOLARCHAIN_TLS_SERVER_PASSWORD:::version0001\",\"envName\":\"SCHOLARCHAIN_TLS_SERVER_PASSWORD\",\"kind\":\"tls_server_password\",\"kmsKeyId\":null,\"logicalCredentialId\":null,\"principalId\":null,\"role\":\"vector\",\"secretArn\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/vector/SCHOLARCHAIN_TLS_SERVER_PASSWORD\",\"secretName\":\"scholarchain/local/vector/SCHOLARCHAIN_TLS_SERVER_PASSWORD\",\"valueSha256\":\"31c50d0fbaf72dabbf1537ed241d8386431134586be6ff29dfebce4ea31a0353\",\"versionId\":\"version0001\",\"versionStages\":[\"AWSCURRENT\"]},{\"bytes\":27,\"consumerRefs\":[{\"envName\":\"SCHOLARCHAIN_TLS_PEER_TRUST_B64\",\"role\":\"vector\"}],\"ecsValueFrom\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/vector/SCHOLARCHAIN_TLS_PEER_TRUST_B64:::version0001\",\"envName\":\"SCHOLARCHAIN_TLS_PEER_TRUST_B64\",\"kind\":\"tls_peer_pkcs12_b64\",\"kmsKeyId\":null,\"logicalCredentialId\":null,\"principalId\":null,\"role\":\"vector\",\"secretArn\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/vector/SCHOLARCHAIN_TLS_PEER_TRUST_B64\",\"secretName\":\"scholarchain/local/vector/SCHOLARCHAIN_TLS_PEER_TRUST_B64\",\"valueSha256\":\"5c7ebd9d612779001d530e979980974f49e09b406f44877d2d2e213837d8cade\",\"versionId\":\"version0001\",\"versionStages\":[\"AWSCURRENT\"]},{\"bytes\":27,\"consumerRefs\":[{\"envName\":\"SCHOLARCHAIN_TLS_PEER_PASSWORD\",\"role\":\"vector\"}],\"ecsValueFrom\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/vector/SCHOLARCHAIN_TLS_PEER_PASSWORD:::version0001\",\"envName\":\"SCHOLARCHAIN_TLS_PEER_PASSWORD\",\"kind\":\"tls_peer_password\",\"kmsKeyId\":null,\"logicalCredentialId\":null,\"principalId\":null,\"role\":\"vector\",\"secretArn\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/vector/SCHOLARCHAIN_TLS_PEER_PASSWORD\",\"secretName\":\"scholarchain/local/vector/SCHOLARCHAIN_TLS_PEER_PASSWORD\",\"valueSha256\":\"9cdb10f0ca352b910a1ee21b5fa25b853ea71a4c4e788c0c160c8aa9fd4cf71a\",\"versionId\":\"version0001\",\"versionStages\":[\"AWSCURRENT\"]},{\"bytes\":27,\"consumerRefs\":[{\"envName\":\"SCHOLARCHAIN_TLS_SERVER_KEYSTORE_B64\",\"role\":\"ranking\"}],\"ecsValueFrom\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/ranking/SCHOLARCHAIN_TLS_SERVER_KEYSTORE_B64:::version0001\",\"envName\":\"SCHOLARCHAIN_TLS_SERVER_KEYSTORE_B64\",\"kind\":\"tls_server_pkcs12_b64\",\"kmsKeyId\":null,\"logicalCredentialId\":null,\"principalId\":null,\"role\":\"ranking\",\"secretArn\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/ranking/SCHOLARCHAIN_TLS_SERVER_KEYSTORE_B64\",\"secretName\":\"scholarchain/local/ranking/SCHOLARCHAIN_TLS_SERVER_KEYSTORE_B64\",\"valueSha256\":\"204bbe0499f9689c335c338e82f8393f1c2f20346532862fd4c9b3de2919f58b\",\"versionId\":\"version0001\",\"versionStages\":[\"AWSCURRENT\"]},{\"bytes\":27,\"consumerRefs\":[{\"envName\":\"SCHOLARCHAIN_TLS_SERVER_PASSWORD\",\"role\":\"ranking\"}],\"ecsValueFrom\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/ranking/SCHOLARCHAIN_TLS_SERVER_PASSWORD:::version0001\",\"envName\":\"SCHOLARCHAIN_TLS_SERVER_PASSWORD\",\"kind\":\"tls_server_password\",\"kmsKeyId\":null,\"logicalCredentialId\":null,\"principalId\":null,\"role\":\"ranking\",\"secretArn\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/ranking/SCHOLARCHAIN_TLS_SERVER_PASSWORD\",\"secretName\":\"scholarchain/local/ranking/SCHOLARCHAIN_TLS_SERVER_PASSWORD\",\"valueSha256\":\"4594034f9fe2c806ab9a81f61eb10b949a10bd5992cf2db5db75629ff79e642a\",\"versionId\":\"version0001\",\"versionStages\":[\"AWSCURRENT\"]},{\"bytes\":27,\"consumerRefs\":[{\"envName\":\"SCHOLARCHAIN_TLS_PEER_TRUST_B64\",\"role\":\"ranking\"}],\"ecsValueFrom\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/ranking/SCHOLARCHAIN_TLS_PEER_TRUST_B64:::version0001\",\"envName\":\"SCHOLARCHAIN_TLS_PEER_TRUST_B64\",\"kind\":\"tls_peer_pkcs12_b64\",\"kmsKeyId\":null,\"logicalCredentialId\":null,\"principalId\":null,\"role\":\"ranking\",\"secretArn\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/ranking/SCHOLARCHAIN_TLS_PEER_TRUST_B64\",\"secretName\":\"scholarchain/local/ranking/SCHOLARCHAIN_TLS_PEER_TRUST_B64\",\"valueSha256\":\"14d37771c0068842cf92c11b7951f52fc5e42503c0c49694a81506037c2c06f3\",\"versionId\":\"version0001\",\"versionStages\":[\"AWSCURRENT\"]},{\"bytes\":27,\"consumerRefs\":[{\"envName\":\"SCHOLARCHAIN_TLS_PEER_PASSWORD\",\"role\":\"ranking\"}],\"ecsValueFrom\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/ranking/SCHOLARCHAIN_TLS_PEER_PASSWORD:::version0001\",\"envName\":\"SCHOLARCHAIN_TLS_PEER_PASSWORD\",\"kind\":\"tls_peer_password\",\"kmsKeyId\":null,\"logicalCredentialId\":null,\"principalId\":null,\"role\":\"ranking\",\"secretArn\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/ranking/SCHOLARCHAIN_TLS_PEER_PASSWORD\",\"secretName\":\"scholarchain/local/ranking/SCHOLARCHAIN_TLS_PEER_PASSWORD\",\"valueSha256\":\"f16b8450bcd548e7c0f7243bb3d38a96cdc84a171d25c7b62314c9af6e936aa6\",\"versionId\":\"version0001\",\"versionStages\":[\"AWSCURRENT\"]},{\"bytes\":27,\"consumerRefs\":[{\"envName\":\"SCHOLARCHAIN_TLS_SERVER_KEYSTORE_B64\",\"role\":\"synthesis\"}],\"ecsValueFrom\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/synthesis/SCHOLARCHAIN_TLS_SERVER_KEYSTORE_B64:::version0001\",\"envName\":\"SCHOLARCHAIN_TLS_SERVER_KEYSTORE_B64\",\"kind\":\"tls_server_pkcs12_b64\",\"kmsKeyId\":null,\"logicalCredentialId\":null,\"principalId\":null,\"role\":\"synthesis\",\"secretArn\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/synthesis/SCHOLARCHAIN_TLS_SERVER_KEYSTORE_B64\",\"secretName\":\"scholarchain/local/synthesis/SCHOLARCHAIN_TLS_SERVER_KEYSTORE_B64\",\"valueSha256\":\"763a2d0df1e2ce3aba783c1ba800a99ae1c95fb874572b3892206d3fdafdc6db\",\"versionId\":\"version0001\",\"versionStages\":[\"AWSCURRENT\"]},{\"bytes\":27,\"consumerRefs\":[{\"envName\":\"SCHOLARCHAIN_TLS_SERVER_PASSWORD\",\"role\":\"synthesis\"}],\"ecsValueFrom\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/synthesis/SCHOLARCHAIN_TLS_SERVER_PASSWORD:::version0001\",\"envName\":\"SCHOLARCHAIN_TLS_SERVER_PASSWORD\",\"kind\":\"tls_server_password\",\"kmsKeyId\":null,\"logicalCredentialId\":null,\"principalId\":null,\"role\":\"synthesis\",\"secretArn\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/synthesis/SCHOLARCHAIN_TLS_SERVER_PASSWORD\",\"secretName\":\"scholarchain/local/synthesis/SCHOLARCHAIN_TLS_SERVER_PASSWORD\",\"valueSha256\":\"67315c9fd81dee1b4634a1e89c7f08d99b145669db848f471ad8a53c9cdde665\",\"versionId\":\"version0001\",\"versionStages\":[\"AWSCURRENT\"]},{\"bytes\":27,\"consumerRefs\":[{\"envName\":\"SCHOLARCHAIN_TLS_PEER_TRUST_B64\",\"role\":\"synthesis\"}],\"ecsValueFrom\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/synthesis/SCHOLARCHAIN_TLS_PEER_TRUST_B64:::version0001\",\"envName\":\"SCHOLARCHAIN_TLS_PEER_TRUST_B64\",\"kind\":\"tls_peer_pkcs12_b64\",\"kmsKeyId\":null,\"logicalCredentialId\":null,\"principalId\":null,\"role\":\"synthesis\",\"secretArn\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/synthesis/SCHOLARCHAIN_TLS_PEER_TRUST_B64\",\"secretName\":\"scholarchain/local/synthesis/SCHOLARCHAIN_TLS_PEER_TRUST_B64\",\"valueSha256\":\"dd8abd1c7a47d8c47da781188e337a799cca0a85c2a300bbd4cbbc791bfd01d2\",\"versionId\":\"version0001\",\"versionStages\":[\"AWSCURRENT\"]},{\"bytes\":27,\"consumerRefs\":[{\"envName\":\"SCHOLARCHAIN_TLS_PEER_PASSWORD\",\"role\":\"synthesis\"}],\"ecsValueFrom\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/synthesis/SCHOLARCHAIN_TLS_PEER_PASSWORD:::version0001\",\"envName\":\"SCHOLARCHAIN_TLS_PEER_PASSWORD\",\"kind\":\"tls_peer_password\",\"kmsKeyId\":null,\"logicalCredentialId\":null,\"principalId\":null,\"role\":\"synthesis\",\"secretArn\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/synthesis/SCHOLARCHAIN_TLS_PEER_PASSWORD\",\"secretName\":\"scholarchain/local/synthesis/SCHOLARCHAIN_TLS_PEER_PASSWORD\",\"valueSha256\":\"6ec6cc4dc0c6da8710a7fedc877bda438872256a956d534dbc4bad35b6840917\",\"versionId\":\"version0001\",\"versionStages\":[\"AWSCURRENT\"]},{\"bytes\":27,\"consumerRefs\":[{\"envName\":\"SCHOLARCHAIN_TLS_SERVER_KEYSTORE_B64\",\"role\":\"verification\"}],\"ecsValueFrom\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/verification/SCHOLARCHAIN_TLS_SERVER_KEYSTORE_B64:::version0001\",\"envName\":\"SCHOLARCHAIN_TLS_SERVER_KEYSTORE_B64\",\"kind\":\"tls_server_pkcs12_b64\",\"kmsKeyId\":null,\"logicalCredentialId\":null,\"principalId\":null,\"role\":\"verification\",\"secretArn\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/verification/SCHOLARCHAIN_TLS_SERVER_KEYSTORE_B64\",\"secretName\":\"scholarchain/local/verification/SCHOLARCHAIN_TLS_SERVER_KEYSTORE_B64\",\"valueSha256\":\"172a8e8657129d54d711f52a72c32f98cbbf2eda134e492b72756383279175e1\",\"versionId\":\"version0001\",\"versionStages\":[\"AWSCURRENT\"]},{\"bytes\":27,\"consumerRefs\":[{\"envName\":\"SCHOLARCHAIN_TLS_SERVER_PASSWORD\",\"role\":\"verification\"}],\"ecsValueFrom\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/verification/SCHOLARCHAIN_TLS_SERVER_PASSWORD:::version0001\",\"envName\":\"SCHOLARCHAIN_TLS_SERVER_PASSWORD\",\"kind\":\"tls_server_password\",\"kmsKeyId\":null,\"logicalCredentialId\":null,\"principalId\":null,\"role\":\"verification\",\"secretArn\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/verification/SCHOLARCHAIN_TLS_SERVER_PASSWORD\",\"secretName\":\"scholarchain/local/verification/SCHOLARCHAIN_TLS_SERVER_PASSWORD\",\"valueSha256\":\"a7589e5c45ba3e6977b31bffda44aecf9c1b7886ac9975db1c4f1f4fde424b03\",\"versionId\":\"version0001\",\"versionStages\":[\"AWSCURRENT\"]},{\"bytes\":27,\"consumerRefs\":[{\"envName\":\"SCHOLARCHAIN_TLS_PEER_TRUST_B64\",\"role\":\"verification\"}],\"ecsValueFrom\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/verification/SCHOLARCHAIN_TLS_PEER_TRUST_B64:::version0001\",\"envName\":\"SCHOLARCHAIN_TLS_PEER_TRUST_B64\",\"kind\":\"tls_peer_pkcs12_b64\",\"kmsKeyId\":null,\"logicalCredentialId\":null,\"principalId\":null,\"role\":\"verification\",\"secretArn\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/verification/SCHOLARCHAIN_TLS_PEER_TRUST_B64\",\"secretName\":\"scholarchain/local/verification/SCHOLARCHAIN_TLS_PEER_TRUST_B64\",\"valueSha256\":\"b0efcd2e5dd8f16572956f95266a4fc3b411710185b05242f0cb7c5580bd2d63\",\"versionId\":\"version0001\",\"versionStages\":[\"AWSCURRENT\"]},{\"bytes\":27,\"consumerRefs\":[{\"envName\":\"SCHOLARCHAIN_TLS_PEER_PASSWORD\",\"role\":\"verification\"}],\"ecsValueFrom\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/verification/SCHOLARCHAIN_TLS_PEER_PASSWORD:::version0001\",\"envName\":\"SCHOLARCHAIN_TLS_PEER_PASSWORD\",\"kind\":\"tls_peer_password\",\"kmsKeyId\":null,\"logicalCredentialId\":null,\"principalId\":null,\"role\":\"verification\",\"secretArn\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/verification/SCHOLARCHAIN_TLS_PEER_PASSWORD\",\"secretName\":\"scholarchain/local/verification/SCHOLARCHAIN_TLS_PEER_PASSWORD\",\"valueSha256\":\"36aa7ca1afacbcc14fef009e6fb2c57d14ccce2b3aeadc757b967c7a6447d3f8\",\"versionId\":\"version0001\",\"versionStages\":[\"AWSCURRENT\"]},{\"bytes\":27,\"consumerRefs\":[{\"envName\":\"SCHOLARCHAIN_TLS_SERVER_KEYSTORE_B64\",\"role\":\"worker\"}],\"ecsValueFrom\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/worker/SCHOLARCHAIN_TLS_SERVER_KEYSTORE_B64:::version0001\",\"envName\":\"SCHOLARCHAIN_TLS_SERVER_KEYSTORE_B64\",\"kind\":\"tls_server_pkcs12_b64\",\"kmsKeyId\":null,\"logicalCredentialId\":null,\"principalId\":null,\"role\":\"worker\",\"secretArn\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/worker/SCHOLARCHAIN_TLS_SERVER_KEYSTORE_B64\",\"secretName\":\"scholarchain/local/worker/SCHOLARCHAIN_TLS_SERVER_KEYSTORE_B64\",\"valueSha256\":\"752811146db26b17b7c949b688027958f8f48e74901017dcbf717cfc273dfe45\",\"versionId\":\"version0001\",\"versionStages\":[\"AWSCURRENT\"]},{\"bytes\":27,\"consumerRefs\":[{\"envName\":\"SCHOLARCHAIN_TLS_SERVER_PASSWORD\",\"role\":\"worker\"}],\"ecsValueFrom\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/worker/SCHOLARCHAIN_TLS_SERVER_PASSWORD:::version0001\",\"envName\":\"SCHOLARCHAIN_TLS_SERVER_PASSWORD\",\"kind\":\"tls_server_password\",\"kmsKeyId\":null,\"logicalCredentialId\":null,\"principalId\":null,\"role\":\"worker\",\"secretArn\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/worker/SCHOLARCHAIN_TLS_SERVER_PASSWORD\",\"secretName\":\"scholarchain/local/worker/SCHOLARCHAIN_TLS_SERVER_PASSWORD\",\"valueSha256\":\"4f1ef774abfcd8892605938a475bc218a4b23a0259f2852c30c8d2a0bff87b90\",\"versionId\":\"version0001\",\"versionStages\":[\"AWSCURRENT\"]},{\"bytes\":27,\"consumerRefs\":[{\"envName\":\"SCHOLARCHAIN_TLS_PEER_TRUST_B64\",\"role\":\"worker\"}],\"ecsValueFrom\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/worker/SCHOLARCHAIN_TLS_PEER_TRUST_B64:::version0001\",\"envName\":\"SCHOLARCHAIN_TLS_PEER_TRUST_B64\",\"kind\":\"tls_peer_pkcs12_b64\",\"kmsKeyId\":null,\"logicalCredentialId\":null,\"principalId\":null,\"role\":\"worker\",\"secretArn\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/worker/SCHOLARCHAIN_TLS_PEER_TRUST_B64\",\"secretName\":\"scholarchain/local/worker/SCHOLARCHAIN_TLS_PEER_TRUST_B64\",\"valueSha256\":\"b9103d18c539684d99c21490f19a5269d5ab27a30476e66e6e777af6845ebcb9\",\"versionId\":\"version0001\",\"versionStages\":[\"AWSCURRENT\"]},{\"bytes\":27,\"consumerRefs\":[{\"envName\":\"SCHOLARCHAIN_TLS_PEER_PASSWORD\",\"role\":\"worker\"}],\"ecsValueFrom\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/worker/SCHOLARCHAIN_TLS_PEER_PASSWORD:::version0001\",\"envName\":\"SCHOLARCHAIN_TLS_PEER_PASSWORD\",\"kind\":\"tls_peer_password\",\"kmsKeyId\":null,\"logicalCredentialId\":null,\"principalId\":null,\"role\":\"worker\",\"secretArn\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/worker/SCHOLARCHAIN_TLS_PEER_PASSWORD\",\"secretName\":\"scholarchain/local/worker/SCHOLARCHAIN_TLS_PEER_PASSWORD\",\"valueSha256\":\"1e6acdf9182abc6bd148b4817735290a1965c8c2a28ee291d0849d0892ae5263\",\"versionId\":\"version0001\",\"versionStages\":[\"AWSCURRENT\"]},{\"bytes\":27,\"consumerRefs\":[{\"envName\":\"SCHOLARCHAIN_SERVICE_QUERY_TOKEN\",\"role\":\"query\"},{\"envName\":\"SCHOLARCHAIN_SERVICE_QUERY_TOKEN\",\"role\":\"worker\"}],\"ecsValueFrom\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/credentials/service-query:::version0001\",\"envName\":\"service-query\",\"kind\":\"bearer\",\"kmsKeyId\":null,\"logicalCredentialId\":\"service-query\",\"principalId\":\"service:query\",\"role\":\"credentials\",\"secretArn\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/credentials/service-query\",\"secretName\":\"scholarchain/local/credentials/service-query\",\"valueSha256\":\"92e0cc8344c975f08a3e3e2022ce368f06434945cabf168788d1a68a9886a744\",\"versionId\":\"version0001\",\"versionStages\":[\"AWSCURRENT\"]},{\"bytes\":27,\"consumerRefs\":[{\"envName\":\"SCHOLARCHAIN_SERVICE_WORKER_TOKEN\",\"role\":\"worker\"},{\"envName\":\"SCHOLARCHAIN_SERVICE_WORKER_TOKEN\",\"role\":\"graph\"},{\"envName\":\"SCHOLARCHAIN_SERVICE_WORKER_TOKEN\",\"role\":\"vector\"},{\"envName\":\"SCHOLARCHAIN_SERVICE_WORKER_TOKEN\",\"role\":\"ranking\"},{\"envName\":\"SCHOLARCHAIN_SERVICE_WORKER_TOKEN\",\"role\":\"synthesis\"},{\"envName\":\"SCHOLARCHAIN_SERVICE_WORKER_TOKEN\",\"role\":\"verification\"}],\"ecsValueFrom\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/credentials/service-worker:::version0001\",\"envName\":\"service-worker\",\"kind\":\"bearer\",\"kmsKeyId\":null,\"logicalCredentialId\":\"service-worker\",\"principalId\":\"service:worker\",\"role\":\"credentials\",\"secretArn\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/credentials/service-worker\",\"secretName\":\"scholarchain/local/credentials/service-worker\",\"valueSha256\":\"12d1d66fb559b4c1522ea2c92e3c0b3609279f0a52cca2b7403ebd10a3b3ca91\",\"versionId\":\"version0001\",\"versionStages\":[\"AWSCURRENT\"]},{\"bytes\":27,\"consumerRefs\":[{\"envName\":\"SCHOLARCHAIN_OPERATOR_TOKEN\",\"role\":\"query\"},{\"envName\":\"SCHOLARCHAIN_OPERATOR_TOKEN\",\"role\":\"graph\"},{\"envName\":\"SCHOLARCHAIN_OPERATOR_TOKEN\",\"role\":\"vector\"},{\"envName\":\"SCHOLARCHAIN_OPERATOR_TOKEN\",\"role\":\"ranking\"},{\"envName\":\"SCHOLARCHAIN_OPERATOR_TOKEN\",\"role\":\"synthesis\"},{\"envName\":\"SCHOLARCHAIN_OPERATOR_TOKEN\",\"role\":\"verification\"},{\"envName\":\"SCHOLARCHAIN_OPERATOR_TOKEN\",\"role\":\"worker\"},{\"envName\":\"SCHOLARCHAIN_METRICS_TOKEN\",\"role\":\"private_operator\"}],\"ecsValueFrom\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/credentials/private-operator:::version0001\",\"envName\":\"private-operator\",\"kind\":\"bearer\",\"kmsKeyId\":null,\"logicalCredentialId\":\"private-operator\",\"principalId\":\"phase15:operator\",\"role\":\"credentials\",\"secretArn\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/credentials/private-operator\",\"secretName\":\"scholarchain/local/credentials/private-operator\",\"valueSha256\":\"94f0957089cf5d6b3b3da8b959d16e0e716196957edf4594a45a58973403d11f\",\"versionId\":\"version0001\",\"versionStages\":[\"AWSCURRENT\"]}],\"region\":\"us-east-2\",\"runtimeImageDigest\":\"sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa\",\"runtimeSourceSha256\":\"eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee\",\"schema\":\"scholarchain.runtime-secret-readback-receipt.v2\",\"scopeSha256\":\"13b5e99ced931d633e4458ffd032d2faa94bbd7127fa6f161f6f83cdc5bf6b3d\",\"status\":\"PUBLISHED_READBACK_VERIFIED\",\"totalBytes\":827,\"totalSecrets\":31}"
    runtime_secret_readiness_receipt_sha256          = "77745f3dfbc5adaec3f3e1d771b8a4a64b06122dfd009a4490e07283216453f1"
    approved_runtime_secret_readiness_receipt_sha256 = "77745f3dfbc5adaec3f3e1d771b8a4a64b06122dfd009a4490e07283216453f1"
    runtime_source_sha256                            = "eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee"
    runtime_application_source_sha256                = "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc"
    runtime_application_artifact_sha256              = "dddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddd"
    private_operator_source_sha256                   = "2ee24d72105db9cb0dce98eb776dbd220702ef118348b4ede3397a1442a24017"
    runtime_secret_version_ids_by_role_env           = jsondecode("{\"graph/SCHOLARCHAIN_OPERATOR_TOKEN\":\"version0001\",\"graph/SCHOLARCHAIN_SERVICE_WORKER_TOKEN\":\"version0001\",\"graph/SCHOLARCHAIN_TLS_PEER_PASSWORD\":\"version0001\",\"graph/SCHOLARCHAIN_TLS_PEER_TRUST_B64\":\"version0001\",\"graph/SCHOLARCHAIN_TLS_SERVER_KEYSTORE_B64\":\"version0001\",\"graph/SCHOLARCHAIN_TLS_SERVER_PASSWORD\":\"version0001\",\"query/SCHOLARCHAIN_OPERATOR_TOKEN\":\"version0001\",\"query/SCHOLARCHAIN_SERVICE_QUERY_TOKEN\":\"version0001\",\"query/SCHOLARCHAIN_TLS_PEER_PASSWORD\":\"version0001\",\"query/SCHOLARCHAIN_TLS_PEER_TRUST_B64\":\"version0001\",\"query/SCHOLARCHAIN_TLS_SERVER_KEYSTORE_B64\":\"version0001\",\"query/SCHOLARCHAIN_TLS_SERVER_PASSWORD\":\"version0001\",\"ranking/SCHOLARCHAIN_OPERATOR_TOKEN\":\"version0001\",\"ranking/SCHOLARCHAIN_SERVICE_WORKER_TOKEN\":\"version0001\",\"ranking/SCHOLARCHAIN_TLS_PEER_PASSWORD\":\"version0001\",\"ranking/SCHOLARCHAIN_TLS_PEER_TRUST_B64\":\"version0001\",\"ranking/SCHOLARCHAIN_TLS_SERVER_KEYSTORE_B64\":\"version0001\",\"ranking/SCHOLARCHAIN_TLS_SERVER_PASSWORD\":\"version0001\",\"synthesis/SCHOLARCHAIN_OPERATOR_TOKEN\":\"version0001\",\"synthesis/SCHOLARCHAIN_SERVICE_WORKER_TOKEN\":\"version0001\",\"synthesis/SCHOLARCHAIN_TLS_PEER_PASSWORD\":\"version0001\",\"synthesis/SCHOLARCHAIN_TLS_PEER_TRUST_B64\":\"version0001\",\"synthesis/SCHOLARCHAIN_TLS_SERVER_KEYSTORE_B64\":\"version0001\",\"synthesis/SCHOLARCHAIN_TLS_SERVER_PASSWORD\":\"version0001\",\"vector/SCHOLARCHAIN_OPERATOR_TOKEN\":\"version0001\",\"vector/SCHOLARCHAIN_SERVICE_WORKER_TOKEN\":\"version0001\",\"vector/SCHOLARCHAIN_TLS_PEER_PASSWORD\":\"version0001\",\"vector/SCHOLARCHAIN_TLS_PEER_TRUST_B64\":\"version0001\",\"vector/SCHOLARCHAIN_TLS_SERVER_KEYSTORE_B64\":\"version0001\",\"vector/SCHOLARCHAIN_TLS_SERVER_PASSWORD\":\"version0001\",\"verification/SCHOLARCHAIN_OPERATOR_TOKEN\":\"version0001\",\"verification/SCHOLARCHAIN_SERVICE_WORKER_TOKEN\":\"version0001\",\"verification/SCHOLARCHAIN_TLS_PEER_PASSWORD\":\"version0001\",\"verification/SCHOLARCHAIN_TLS_PEER_TRUST_B64\":\"version0001\",\"verification/SCHOLARCHAIN_TLS_SERVER_KEYSTORE_B64\":\"version0001\",\"verification/SCHOLARCHAIN_TLS_SERVER_PASSWORD\":\"version0001\",\"worker/SCHOLARCHAIN_OPERATOR_TOKEN\":\"version0001\",\"worker/SCHOLARCHAIN_SERVICE_QUERY_TOKEN\":\"version0001\",\"worker/SCHOLARCHAIN_SERVICE_WORKER_TOKEN\":\"version0001\",\"worker/SCHOLARCHAIN_TLS_PEER_PASSWORD\":\"version0001\",\"worker/SCHOLARCHAIN_TLS_PEER_TRUST_B64\":\"version0001\",\"worker/SCHOLARCHAIN_TLS_SERVER_KEYSTORE_B64\":\"version0001\",\"worker/SCHOLARCHAIN_TLS_SERVER_PASSWORD\":\"version0001\"}")
    private_operator_secret_version_id               = "version0001"
    runtime_configuration_sha256_by_role             = {}
    private_operator_auth_secret_arn                 = "arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/credentials/private-operator"
    private_operator_image_index_digest              = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
    enable_runtime_services                          = true
    enable_neptune                                   = true
    enable_interface_endpoints                       = true
    enable_bedrock_endpoint                          = true
    enable_bedrock_runtime_endpoint                  = true
    enable_states_endpoint                           = true
    runtime_application_revision                     = "8780c115d5ac27563ab692809d8c61dc77ed337c"
    worker_state_machine_arn                         = "arn:aws:states:us-east-2:001531385091:stateMachine:scholarchain-local-bounded-workflow"
    worker_execution_name_prefix                     = "job-"
    runtime_image_digest                             = "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
    runtime_embedding_profile                        = "bedrock-titan-v2-512"
    foundation_vector_profile                        = "bedrock-titan-v2-512"
    approved_embedding_model_arns_by_role = {
      vector = ["arn:aws:bedrock:us-east-2::foundation-model/amazon.titan-embed-text-v2:0"]
      worker = ["arn:aws:bedrock:us-east-2::foundation-model/amazon.titan-embed-text-v2:0"]
    }
    enable_private_operator       = true
    private_operator_run_id       = "synthetic-native-private-operator"
    private_operator_input_bucket = "scholarchain-local-reports-001531385091"
    private_operator_input_key    = "phase15/operator-input/synthetic-native-private-operator/manifest.json"
    private_operator_input_object_arns = [
      "arn:aws:s3:::scholarchain-local-reports-001531385091/phase15/operator-input/synthetic-native-private-operator/manifest.json",
      "arn:aws:s3:::scholarchain-local-reports-001531385091/phase15/operator-input/synthetic-native-private-operator/request.json",
      "arn:aws:s3:::scholarchain-local-reports-001531385091/phase15/operator-input/synthetic-native-private-operator/approval.json"
    ]
    private_operator_evidence_bucket       = "scholarchain-local-reports-001531385091"
    private_operator_evidence_bucket_arn   = "arn:aws:s3:::scholarchain-local-reports-001531385091"
    private_operator_evidence_prefix_arn   = "arn:aws:s3:::scholarchain-local-reports-001531385091/phase15/operator-evidence/synthetic-native-private-operator/"
    private_operator_evidence_kms_key_arn  = "arn:aws:kms:us-east-2:001531385091:key/00000000-0000-0000-0000-000000000001"
    private_operator_image_platform_digest = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
    worker_semantic_text_prefix_arns       = ["arn:aws:s3:::scholarchain-local-reports-001531385091/semantic-context/researcher/run_id=run-role-config-synthetic/"]
    approved_bedrock_model_arns_by_role = {
      synthesis = [for model_id in jsondecode(var.production_config_json_by_role["verification"]).scholarchain.production.runtime.models.allowedModelIds : "arn:aws:bedrock:us-east-2::foundation-model/${model_id}"]
    }
    production_config_json_by_role = {
      for role, raw in {
        for role in ["graph", "vector", "query", "ranking", "synthesis", "verification", "worker"] : role => replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(jsonencode(merge(
          jsondecode(replace(replace(replace(var.production_config_json_by_role["verification"], "verification", role), "VERIFICATION", upper(role)), "synthetic-verification", "synthetic-${role}")),
          role == "worker" ? {
            scholarchain = merge(
              jsondecode(replace(replace(replace(var.production_config_json_by_role["verification"], "verification", role), "VERIFICATION", upper(role)), "synthetic-verification", "synthetic-${role}")).scholarchain,
              { production = merge(
                jsondecode(replace(replace(replace(var.production_config_json_by_role["verification"], "verification", role), "VERIFICATION", upper(role)), "synthetic-verification", "synthetic-${role}")).scholarchain.production,
                { runtime = merge(
                  jsondecode(replace(replace(replace(var.production_config_json_by_role["verification"], "verification", role), "VERIFICATION", upper(role)), "synthetic-verification", "synthetic-${role}")).scholarchain.production.runtime,
                  {
                    queue                        = { queueName = "scholarchain-local-jobs.fifo", queueUrl = "https://sqs.us-east-2.amazonaws.com/001531385091/scholarchain-local-jobs.fifo" }
                    stateMachineArn              = "arn:aws:states:us-east-2:001531385091:stateMachine:scholarchain-local-bounded-workflow"
                    enableSemanticChunkIngestion = true
                  }
                ) }
              ) }
            )
          } : {}
        )), "UNCOMMITTED_CANDIDATE", "COMMITTED"), "d68194b694961cc2d278c928c822d9d0236a789d", "8780c115d5ac27563ab692809d8c61dc77ed337c"), "\"embeddingModelId\":\"sentence-transformers/all-MiniLM-L6-v2\"", "\"embeddingProfile\":\"bedrock-titan-v2-512\",\"embeddingArtifactKind\":\"descriptor\",\"embeddingModelId\":\"amazon.titan-embed-text-v2:0\""), "\"embeddingModelRevision\":\"1110a243fdf4706b3f48f1d95db1a4f5529b4d41\"", "\"embeddingModelRevision\":\"provider-managed\""), "\"embeddingArtifactSha256\":\"6fd5d72fe4589f189f8ebc006442dbb529bb7ce38f8082112682524616046452\"", "\"embeddingArtifactSha256\":\"32b4614118e3cde71ee68b9bbf4f77e6f6ef9f5ab6a1d9a3df00f8a3ecbc427f\""), "\"embeddingLicenseId\":\"Apache-2.0\"", "\"embeddingLicenseId\":\"aws-bedrock-provider-managed\""), "\"embeddingDimension\":384", "\"embeddingDimension\":512"), "\"pooling\":\"attention-mask-mean\"", "\"pooling\":\"provider-titan-v2\""), "\"inputLimitTokens\":\"256\"", "\"inputLimitTokens\":\"8192\""), "\"settingsHash\":\"1f6e0b43457af0de62578e61de51d87cb7cee0a98d47ed074e5b7f375691ab7e\"", "\"settingsHash\":\"32b4614118e3cde71ee68b9bbf4f77e6f6ef9f5ab6a1d9a3df00f8a3ecbc427f\""), "\"semanticModelId\":\"f56dae01210b8de3a6b78bd2e0e645635c5c2ab8f2728aceb57dc81ba6da6712\"", "\"semanticModelId\":\"c40e707737663e4456f6ee04473076665dc7a52d9363f3733d5a89cd9bd6f3e6\""), "\"semanticDimension\":384", "\"semanticDimension\":512"), "\"dimension\":384", "\"dimension\":512"), "\"modelVersion\":\"f56dae01210b8de3a6b78bd2e0e645635c5c2ab8f2728aceb57dc81ba6da6712\"", "\"modelVersion\":\"c40e707737663e4456f6ee04473076665dc7a52d9363f3733d5a89cd9bd6f3e6\"")
        } : role => jsonencode(merge(jsondecode(raw), {
          scholarchain = merge(jsondecode(raw).scholarchain, {
            production = merge(jsondecode(raw).scholarchain.production, {
              credentialBindings = jsondecode("{\"accountId\":\"001531385091\",\"applicationArtifactSha256\":\"dddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddd\",\"applicationGitSha\":\"8780c115d5ac27563ab692809d8c61dc77ed337c\",\"applicationSourceSha256\":\"cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc\",\"cloudMapNamespace\":\"scholarchain.internal\",\"environment\":\"local\",\"logicalCredentials\":[{\"consumers\":[{\"envName\":\"SCHOLARCHAIN_SERVICE_QUERY_TOKEN\",\"role\":\"query\"},{\"envName\":\"SCHOLARCHAIN_SERVICE_QUERY_TOKEN\",\"role\":\"worker\"}],\"expectedKmsKeyId\":null,\"expectedSecretName\":\"scholarchain/local/credentials/service-query\",\"id\":\"service-query\",\"principalId\":\"service:query\",\"secretArn\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/credentials/service-query\"},{\"consumers\":[{\"envName\":\"SCHOLARCHAIN_SERVICE_WORKER_TOKEN\",\"role\":\"worker\"},{\"envName\":\"SCHOLARCHAIN_SERVICE_WORKER_TOKEN\",\"role\":\"graph\"},{\"envName\":\"SCHOLARCHAIN_SERVICE_WORKER_TOKEN\",\"role\":\"vector\"},{\"envName\":\"SCHOLARCHAIN_SERVICE_WORKER_TOKEN\",\"role\":\"ranking\"},{\"envName\":\"SCHOLARCHAIN_SERVICE_WORKER_TOKEN\",\"role\":\"synthesis\"},{\"envName\":\"SCHOLARCHAIN_SERVICE_WORKER_TOKEN\",\"role\":\"verification\"}],\"expectedKmsKeyId\":null,\"expectedSecretName\":\"scholarchain/local/credentials/service-worker\",\"id\":\"service-worker\",\"principalId\":\"service:worker\",\"secretArn\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/credentials/service-worker\"},{\"consumers\":[{\"envName\":\"SCHOLARCHAIN_OPERATOR_TOKEN\",\"role\":\"query\"},{\"envName\":\"SCHOLARCHAIN_OPERATOR_TOKEN\",\"role\":\"graph\"},{\"envName\":\"SCHOLARCHAIN_OPERATOR_TOKEN\",\"role\":\"vector\"},{\"envName\":\"SCHOLARCHAIN_OPERATOR_TOKEN\",\"role\":\"ranking\"},{\"envName\":\"SCHOLARCHAIN_OPERATOR_TOKEN\",\"role\":\"synthesis\"},{\"envName\":\"SCHOLARCHAIN_OPERATOR_TOKEN\",\"role\":\"verification\"},{\"envName\":\"SCHOLARCHAIN_OPERATOR_TOKEN\",\"role\":\"worker\"},{\"envName\":\"SCHOLARCHAIN_METRICS_TOKEN\",\"role\":\"private_operator\"}],\"expectedKmsKeyId\":null,\"expectedSecretName\":\"scholarchain/local/credentials/private-operator\",\"id\":\"private-operator\",\"principalId\":\"phase15:operator\",\"secretArn\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/credentials/private-operator\"}],\"privateOperatorImageDigest\":\"sha256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb\",\"privateOperatorSourceSha256\":\"2ee24d72105db9cb0dce98eb776dbd220702ef118348b4ede3397a1442a24017\",\"region\":\"us-east-2\",\"roleConfigBindings\":{\"graph\":{\"tlsConfigCanonicalJson\":\"{\\\"peerTrustPasswordEnvironmentName\\\":\\\"SCHOLARCHAIN_TLS_PEER_PASSWORD\\\",\\\"peerTrustStoreBase64EnvironmentName\\\":\\\"SCHOLARCHAIN_TLS_PEER_TRUST_B64\\\",\\\"serverKeyStoreBase64EnvironmentName\\\":\\\"SCHOLARCHAIN_TLS_SERVER_KEYSTORE_B64\\\",\\\"serverPasswordEnvironmentName\\\":\\\"SCHOLARCHAIN_TLS_SERVER_PASSWORD\\\"}\",\"tlsConfigSha256\":\"028cc6918ff1740ebd10d90e88829b4259956533fd55c16bf2e40fdd4d233e80\"},\"query\":{\"tlsConfigCanonicalJson\":\"{\\\"peerTrustPasswordEnvironmentName\\\":\\\"SCHOLARCHAIN_TLS_PEER_PASSWORD\\\",\\\"peerTrustStoreBase64EnvironmentName\\\":\\\"SCHOLARCHAIN_TLS_PEER_TRUST_B64\\\",\\\"serverKeyStoreBase64EnvironmentName\\\":\\\"SCHOLARCHAIN_TLS_SERVER_KEYSTORE_B64\\\",\\\"serverPasswordEnvironmentName\\\":\\\"SCHOLARCHAIN_TLS_SERVER_PASSWORD\\\"}\",\"tlsConfigSha256\":\"028cc6918ff1740ebd10d90e88829b4259956533fd55c16bf2e40fdd4d233e80\"},\"ranking\":{\"tlsConfigCanonicalJson\":\"{\\\"peerTrustPasswordEnvironmentName\\\":\\\"SCHOLARCHAIN_TLS_PEER_PASSWORD\\\",\\\"peerTrustStoreBase64EnvironmentName\\\":\\\"SCHOLARCHAIN_TLS_PEER_TRUST_B64\\\",\\\"serverKeyStoreBase64EnvironmentName\\\":\\\"SCHOLARCHAIN_TLS_SERVER_KEYSTORE_B64\\\",\\\"serverPasswordEnvironmentName\\\":\\\"SCHOLARCHAIN_TLS_SERVER_PASSWORD\\\"}\",\"tlsConfigSha256\":\"028cc6918ff1740ebd10d90e88829b4259956533fd55c16bf2e40fdd4d233e80\"},\"synthesis\":{\"tlsConfigCanonicalJson\":\"{\\\"peerTrustPasswordEnvironmentName\\\":\\\"SCHOLARCHAIN_TLS_PEER_PASSWORD\\\",\\\"peerTrustStoreBase64EnvironmentName\\\":\\\"SCHOLARCHAIN_TLS_PEER_TRUST_B64\\\",\\\"serverKeyStoreBase64EnvironmentName\\\":\\\"SCHOLARCHAIN_TLS_SERVER_KEYSTORE_B64\\\",\\\"serverPasswordEnvironmentName\\\":\\\"SCHOLARCHAIN_TLS_SERVER_PASSWORD\\\"}\",\"tlsConfigSha256\":\"028cc6918ff1740ebd10d90e88829b4259956533fd55c16bf2e40fdd4d233e80\"},\"vector\":{\"tlsConfigCanonicalJson\":\"{\\\"peerTrustPasswordEnvironmentName\\\":\\\"SCHOLARCHAIN_TLS_PEER_PASSWORD\\\",\\\"peerTrustStoreBase64EnvironmentName\\\":\\\"SCHOLARCHAIN_TLS_PEER_TRUST_B64\\\",\\\"serverKeyStoreBase64EnvironmentName\\\":\\\"SCHOLARCHAIN_TLS_SERVER_KEYSTORE_B64\\\",\\\"serverPasswordEnvironmentName\\\":\\\"SCHOLARCHAIN_TLS_SERVER_PASSWORD\\\"}\",\"tlsConfigSha256\":\"028cc6918ff1740ebd10d90e88829b4259956533fd55c16bf2e40fdd4d233e80\"},\"verification\":{\"tlsConfigCanonicalJson\":\"{\\\"peerTrustPasswordEnvironmentName\\\":\\\"SCHOLARCHAIN_TLS_PEER_PASSWORD\\\",\\\"peerTrustStoreBase64EnvironmentName\\\":\\\"SCHOLARCHAIN_TLS_PEER_TRUST_B64\\\",\\\"serverKeyStoreBase64EnvironmentName\\\":\\\"SCHOLARCHAIN_TLS_SERVER_KEYSTORE_B64\\\",\\\"serverPasswordEnvironmentName\\\":\\\"SCHOLARCHAIN_TLS_SERVER_PASSWORD\\\"}\",\"tlsConfigSha256\":\"028cc6918ff1740ebd10d90e88829b4259956533fd55c16bf2e40fdd4d233e80\"},\"worker\":{\"tlsConfigCanonicalJson\":\"{\\\"peerTrustPasswordEnvironmentName\\\":\\\"SCHOLARCHAIN_TLS_PEER_PASSWORD\\\",\\\"peerTrustStoreBase64EnvironmentName\\\":\\\"SCHOLARCHAIN_TLS_PEER_TRUST_B64\\\",\\\"serverKeyStoreBase64EnvironmentName\\\":\\\"SCHOLARCHAIN_TLS_SERVER_KEYSTORE_B64\\\",\\\"serverPasswordEnvironmentName\\\":\\\"SCHOLARCHAIN_TLS_SERVER_PASSWORD\\\"}\",\"tlsConfigSha256\":\"028cc6918ff1740ebd10d90e88829b4259956533fd55c16bf2e40fdd4d233e80\"}},\"roles\":{\"graph\":{\"cloudMapHost\":\"graph.scholarchain.internal\",\"credentialBindings\":[{\"envName\":\"SCHOLARCHAIN_SERVICE_WORKER_TOKEN\",\"principalId\":\"service:worker\",\"scopes\":[\"internal:graph\",\"rpc:delegate:worker\"]},{\"envName\":\"SCHOLARCHAIN_OPERATOR_TOKEN\",\"principalId\":\"phase15:operator\",\"scopes\":[\"metrics:read\"]}],\"secrets\":[{\"envName\":\"SCHOLARCHAIN_TLS_SERVER_KEYSTORE_B64\",\"expectedKmsKeyId\":null,\"expectedSecretName\":\"scholarchain/local/graph/SCHOLARCHAIN_TLS_SERVER_KEYSTORE_B64\",\"kind\":\"tls_server_pkcs12_b64\",\"secretArn\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/graph/SCHOLARCHAIN_TLS_SERVER_KEYSTORE_B64\"},{\"envName\":\"SCHOLARCHAIN_TLS_SERVER_PASSWORD\",\"expectedKmsKeyId\":null,\"expectedSecretName\":\"scholarchain/local/graph/SCHOLARCHAIN_TLS_SERVER_PASSWORD\",\"kind\":\"tls_server_password\",\"secretArn\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/graph/SCHOLARCHAIN_TLS_SERVER_PASSWORD\"},{\"envName\":\"SCHOLARCHAIN_TLS_PEER_TRUST_B64\",\"expectedKmsKeyId\":null,\"expectedSecretName\":\"scholarchain/local/graph/SCHOLARCHAIN_TLS_PEER_TRUST_B64\",\"kind\":\"tls_peer_pkcs12_b64\",\"secretArn\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/graph/SCHOLARCHAIN_TLS_PEER_TRUST_B64\"},{\"envName\":\"SCHOLARCHAIN_TLS_PEER_PASSWORD\",\"expectedKmsKeyId\":null,\"expectedSecretName\":\"scholarchain/local/graph/SCHOLARCHAIN_TLS_PEER_PASSWORD\",\"kind\":\"tls_peer_password\",\"secretArn\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/graph/SCHOLARCHAIN_TLS_PEER_PASSWORD\"}]},\"query\":{\"cloudMapHost\":\"query.scholarchain.internal\",\"credentialBindings\":[{\"envName\":\"SCHOLARCHAIN_SERVICE_QUERY_TOKEN\",\"principalId\":\"service:query\",\"scopes\":[\"internal:worker\",\"rpc:delegate:query\"]},{\"envName\":\"SCHOLARCHAIN_OPERATOR_TOKEN\",\"principalId\":\"phase15:operator\",\"scopes\":[\"metrics:read\",\"query:read\",\"query:write\"]}],\"secrets\":[{\"envName\":\"SCHOLARCHAIN_TLS_SERVER_KEYSTORE_B64\",\"expectedKmsKeyId\":null,\"expectedSecretName\":\"scholarchain/local/query/SCHOLARCHAIN_TLS_SERVER_KEYSTORE_B64\",\"kind\":\"tls_server_pkcs12_b64\",\"secretArn\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/query/SCHOLARCHAIN_TLS_SERVER_KEYSTORE_B64\"},{\"envName\":\"SCHOLARCHAIN_TLS_SERVER_PASSWORD\",\"expectedKmsKeyId\":null,\"expectedSecretName\":\"scholarchain/local/query/SCHOLARCHAIN_TLS_SERVER_PASSWORD\",\"kind\":\"tls_server_password\",\"secretArn\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/query/SCHOLARCHAIN_TLS_SERVER_PASSWORD\"},{\"envName\":\"SCHOLARCHAIN_TLS_PEER_TRUST_B64\",\"expectedKmsKeyId\":null,\"expectedSecretName\":\"scholarchain/local/query/SCHOLARCHAIN_TLS_PEER_TRUST_B64\",\"kind\":\"tls_peer_pkcs12_b64\",\"secretArn\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/query/SCHOLARCHAIN_TLS_PEER_TRUST_B64\"},{\"envName\":\"SCHOLARCHAIN_TLS_PEER_PASSWORD\",\"expectedKmsKeyId\":null,\"expectedSecretName\":\"scholarchain/local/query/SCHOLARCHAIN_TLS_PEER_PASSWORD\",\"kind\":\"tls_peer_password\",\"secretArn\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/query/SCHOLARCHAIN_TLS_PEER_PASSWORD\"}]},\"ranking\":{\"cloudMapHost\":\"ranking.scholarchain.internal\",\"credentialBindings\":[{\"envName\":\"SCHOLARCHAIN_SERVICE_WORKER_TOKEN\",\"principalId\":\"service:worker\",\"scopes\":[\"internal:ranking\",\"rpc:delegate:worker\"]},{\"envName\":\"SCHOLARCHAIN_OPERATOR_TOKEN\",\"principalId\":\"phase15:operator\",\"scopes\":[\"metrics:read\"]}],\"secrets\":[{\"envName\":\"SCHOLARCHAIN_TLS_SERVER_KEYSTORE_B64\",\"expectedKmsKeyId\":null,\"expectedSecretName\":\"scholarchain/local/ranking/SCHOLARCHAIN_TLS_SERVER_KEYSTORE_B64\",\"kind\":\"tls_server_pkcs12_b64\",\"secretArn\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/ranking/SCHOLARCHAIN_TLS_SERVER_KEYSTORE_B64\"},{\"envName\":\"SCHOLARCHAIN_TLS_SERVER_PASSWORD\",\"expectedKmsKeyId\":null,\"expectedSecretName\":\"scholarchain/local/ranking/SCHOLARCHAIN_TLS_SERVER_PASSWORD\",\"kind\":\"tls_server_password\",\"secretArn\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/ranking/SCHOLARCHAIN_TLS_SERVER_PASSWORD\"},{\"envName\":\"SCHOLARCHAIN_TLS_PEER_TRUST_B64\",\"expectedKmsKeyId\":null,\"expectedSecretName\":\"scholarchain/local/ranking/SCHOLARCHAIN_TLS_PEER_TRUST_B64\",\"kind\":\"tls_peer_pkcs12_b64\",\"secretArn\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/ranking/SCHOLARCHAIN_TLS_PEER_TRUST_B64\"},{\"envName\":\"SCHOLARCHAIN_TLS_PEER_PASSWORD\",\"expectedKmsKeyId\":null,\"expectedSecretName\":\"scholarchain/local/ranking/SCHOLARCHAIN_TLS_PEER_PASSWORD\",\"kind\":\"tls_peer_password\",\"secretArn\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/ranking/SCHOLARCHAIN_TLS_PEER_PASSWORD\"}]},\"synthesis\":{\"cloudMapHost\":\"synthesis.scholarchain.internal\",\"credentialBindings\":[{\"envName\":\"SCHOLARCHAIN_SERVICE_WORKER_TOKEN\",\"principalId\":\"service:worker\",\"scopes\":[\"internal:synthesis\",\"rpc:delegate:worker\"]},{\"envName\":\"SCHOLARCHAIN_OPERATOR_TOKEN\",\"principalId\":\"phase15:operator\",\"scopes\":[\"metrics:read\"]}],\"secrets\":[{\"envName\":\"SCHOLARCHAIN_TLS_SERVER_KEYSTORE_B64\",\"expectedKmsKeyId\":null,\"expectedSecretName\":\"scholarchain/local/synthesis/SCHOLARCHAIN_TLS_SERVER_KEYSTORE_B64\",\"kind\":\"tls_server_pkcs12_b64\",\"secretArn\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/synthesis/SCHOLARCHAIN_TLS_SERVER_KEYSTORE_B64\"},{\"envName\":\"SCHOLARCHAIN_TLS_SERVER_PASSWORD\",\"expectedKmsKeyId\":null,\"expectedSecretName\":\"scholarchain/local/synthesis/SCHOLARCHAIN_TLS_SERVER_PASSWORD\",\"kind\":\"tls_server_password\",\"secretArn\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/synthesis/SCHOLARCHAIN_TLS_SERVER_PASSWORD\"},{\"envName\":\"SCHOLARCHAIN_TLS_PEER_TRUST_B64\",\"expectedKmsKeyId\":null,\"expectedSecretName\":\"scholarchain/local/synthesis/SCHOLARCHAIN_TLS_PEER_TRUST_B64\",\"kind\":\"tls_peer_pkcs12_b64\",\"secretArn\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/synthesis/SCHOLARCHAIN_TLS_PEER_TRUST_B64\"},{\"envName\":\"SCHOLARCHAIN_TLS_PEER_PASSWORD\",\"expectedKmsKeyId\":null,\"expectedSecretName\":\"scholarchain/local/synthesis/SCHOLARCHAIN_TLS_PEER_PASSWORD\",\"kind\":\"tls_peer_password\",\"secretArn\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/synthesis/SCHOLARCHAIN_TLS_PEER_PASSWORD\"}]},\"vector\":{\"cloudMapHost\":\"vector.scholarchain.internal\",\"credentialBindings\":[{\"envName\":\"SCHOLARCHAIN_SERVICE_WORKER_TOKEN\",\"principalId\":\"service:worker\",\"scopes\":[\"internal:vector\",\"rpc:delegate:worker\"]},{\"envName\":\"SCHOLARCHAIN_OPERATOR_TOKEN\",\"principalId\":\"phase15:operator\",\"scopes\":[\"metrics:read\"]}],\"secrets\":[{\"envName\":\"SCHOLARCHAIN_TLS_SERVER_KEYSTORE_B64\",\"expectedKmsKeyId\":null,\"expectedSecretName\":\"scholarchain/local/vector/SCHOLARCHAIN_TLS_SERVER_KEYSTORE_B64\",\"kind\":\"tls_server_pkcs12_b64\",\"secretArn\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/vector/SCHOLARCHAIN_TLS_SERVER_KEYSTORE_B64\"},{\"envName\":\"SCHOLARCHAIN_TLS_SERVER_PASSWORD\",\"expectedKmsKeyId\":null,\"expectedSecretName\":\"scholarchain/local/vector/SCHOLARCHAIN_TLS_SERVER_PASSWORD\",\"kind\":\"tls_server_password\",\"secretArn\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/vector/SCHOLARCHAIN_TLS_SERVER_PASSWORD\"},{\"envName\":\"SCHOLARCHAIN_TLS_PEER_TRUST_B64\",\"expectedKmsKeyId\":null,\"expectedSecretName\":\"scholarchain/local/vector/SCHOLARCHAIN_TLS_PEER_TRUST_B64\",\"kind\":\"tls_peer_pkcs12_b64\",\"secretArn\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/vector/SCHOLARCHAIN_TLS_PEER_TRUST_B64\"},{\"envName\":\"SCHOLARCHAIN_TLS_PEER_PASSWORD\",\"expectedKmsKeyId\":null,\"expectedSecretName\":\"scholarchain/local/vector/SCHOLARCHAIN_TLS_PEER_PASSWORD\",\"kind\":\"tls_peer_password\",\"secretArn\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/vector/SCHOLARCHAIN_TLS_PEER_PASSWORD\"}]},\"verification\":{\"cloudMapHost\":\"verification.scholarchain.internal\",\"credentialBindings\":[{\"envName\":\"SCHOLARCHAIN_SERVICE_WORKER_TOKEN\",\"principalId\":\"service:worker\",\"scopes\":[\"internal:verification\",\"rpc:delegate:worker\"]},{\"envName\":\"SCHOLARCHAIN_OPERATOR_TOKEN\",\"principalId\":\"phase15:operator\",\"scopes\":[\"metrics:read\"]}],\"secrets\":[{\"envName\":\"SCHOLARCHAIN_TLS_SERVER_KEYSTORE_B64\",\"expectedKmsKeyId\":null,\"expectedSecretName\":\"scholarchain/local/verification/SCHOLARCHAIN_TLS_SERVER_KEYSTORE_B64\",\"kind\":\"tls_server_pkcs12_b64\",\"secretArn\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/verification/SCHOLARCHAIN_TLS_SERVER_KEYSTORE_B64\"},{\"envName\":\"SCHOLARCHAIN_TLS_SERVER_PASSWORD\",\"expectedKmsKeyId\":null,\"expectedSecretName\":\"scholarchain/local/verification/SCHOLARCHAIN_TLS_SERVER_PASSWORD\",\"kind\":\"tls_server_password\",\"secretArn\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/verification/SCHOLARCHAIN_TLS_SERVER_PASSWORD\"},{\"envName\":\"SCHOLARCHAIN_TLS_PEER_TRUST_B64\",\"expectedKmsKeyId\":null,\"expectedSecretName\":\"scholarchain/local/verification/SCHOLARCHAIN_TLS_PEER_TRUST_B64\",\"kind\":\"tls_peer_pkcs12_b64\",\"secretArn\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/verification/SCHOLARCHAIN_TLS_PEER_TRUST_B64\"},{\"envName\":\"SCHOLARCHAIN_TLS_PEER_PASSWORD\",\"expectedKmsKeyId\":null,\"expectedSecretName\":\"scholarchain/local/verification/SCHOLARCHAIN_TLS_PEER_PASSWORD\",\"kind\":\"tls_peer_password\",\"secretArn\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/verification/SCHOLARCHAIN_TLS_PEER_PASSWORD\"}]},\"worker\":{\"cloudMapHost\":\"worker.scholarchain.internal\",\"credentialBindings\":[{\"envName\":\"SCHOLARCHAIN_SERVICE_QUERY_TOKEN\",\"principalId\":\"service:query\",\"scopes\":[\"internal:worker\",\"rpc:delegate:query\"]},{\"envName\":\"SCHOLARCHAIN_SERVICE_WORKER_TOKEN\",\"principalId\":\"service:worker\",\"scopes\":[\"internal:graph\",\"internal:vector\",\"internal:ranking\",\"internal:synthesis\",\"internal:verification\",\"rpc:delegate:worker\"]},{\"envName\":\"SCHOLARCHAIN_OPERATOR_TOKEN\",\"principalId\":\"phase15:operator\",\"scopes\":[\"metrics:read\"]}],\"secrets\":[{\"envName\":\"SCHOLARCHAIN_TLS_SERVER_KEYSTORE_B64\",\"expectedKmsKeyId\":null,\"expectedSecretName\":\"scholarchain/local/worker/SCHOLARCHAIN_TLS_SERVER_KEYSTORE_B64\",\"kind\":\"tls_server_pkcs12_b64\",\"secretArn\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/worker/SCHOLARCHAIN_TLS_SERVER_KEYSTORE_B64\"},{\"envName\":\"SCHOLARCHAIN_TLS_SERVER_PASSWORD\",\"expectedKmsKeyId\":null,\"expectedSecretName\":\"scholarchain/local/worker/SCHOLARCHAIN_TLS_SERVER_PASSWORD\",\"kind\":\"tls_server_password\",\"secretArn\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/worker/SCHOLARCHAIN_TLS_SERVER_PASSWORD\"},{\"envName\":\"SCHOLARCHAIN_TLS_PEER_TRUST_B64\",\"expectedKmsKeyId\":null,\"expectedSecretName\":\"scholarchain/local/worker/SCHOLARCHAIN_TLS_PEER_TRUST_B64\",\"kind\":\"tls_peer_pkcs12_b64\",\"secretArn\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/worker/SCHOLARCHAIN_TLS_PEER_TRUST_B64\"},{\"envName\":\"SCHOLARCHAIN_TLS_PEER_PASSWORD\",\"expectedKmsKeyId\":null,\"expectedSecretName\":\"scholarchain/local/worker/SCHOLARCHAIN_TLS_PEER_PASSWORD\",\"kind\":\"tls_peer_password\",\"secretArn\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/worker/SCHOLARCHAIN_TLS_PEER_PASSWORD\"}]}},\"runtimeImageDigest\":\"sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa\",\"runtimeSourceSha256\":\"eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee\",\"schema\":\"scholarchain.runtime-secret-scope.v3\"}").roles[role].credentialBindings
            })
          })
      }))
    }
    secret_arns = jsondecode("{\"graph/SCHOLARCHAIN_OPERATOR_TOKEN\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/credentials/private-operator\",\"graph/SCHOLARCHAIN_SERVICE_WORKER_TOKEN\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/credentials/service-worker\",\"graph/SCHOLARCHAIN_TLS_PEER_PASSWORD\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/graph/SCHOLARCHAIN_TLS_PEER_PASSWORD\",\"graph/SCHOLARCHAIN_TLS_PEER_TRUST_B64\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/graph/SCHOLARCHAIN_TLS_PEER_TRUST_B64\",\"graph/SCHOLARCHAIN_TLS_SERVER_KEYSTORE_B64\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/graph/SCHOLARCHAIN_TLS_SERVER_KEYSTORE_B64\",\"graph/SCHOLARCHAIN_TLS_SERVER_PASSWORD\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/graph/SCHOLARCHAIN_TLS_SERVER_PASSWORD\",\"query/SCHOLARCHAIN_OPERATOR_TOKEN\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/credentials/private-operator\",\"query/SCHOLARCHAIN_SERVICE_QUERY_TOKEN\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/credentials/service-query\",\"query/SCHOLARCHAIN_TLS_PEER_PASSWORD\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/query/SCHOLARCHAIN_TLS_PEER_PASSWORD\",\"query/SCHOLARCHAIN_TLS_PEER_TRUST_B64\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/query/SCHOLARCHAIN_TLS_PEER_TRUST_B64\",\"query/SCHOLARCHAIN_TLS_SERVER_KEYSTORE_B64\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/query/SCHOLARCHAIN_TLS_SERVER_KEYSTORE_B64\",\"query/SCHOLARCHAIN_TLS_SERVER_PASSWORD\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/query/SCHOLARCHAIN_TLS_SERVER_PASSWORD\",\"ranking/SCHOLARCHAIN_OPERATOR_TOKEN\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/credentials/private-operator\",\"ranking/SCHOLARCHAIN_SERVICE_WORKER_TOKEN\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/credentials/service-worker\",\"ranking/SCHOLARCHAIN_TLS_PEER_PASSWORD\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/ranking/SCHOLARCHAIN_TLS_PEER_PASSWORD\",\"ranking/SCHOLARCHAIN_TLS_PEER_TRUST_B64\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/ranking/SCHOLARCHAIN_TLS_PEER_TRUST_B64\",\"ranking/SCHOLARCHAIN_TLS_SERVER_KEYSTORE_B64\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/ranking/SCHOLARCHAIN_TLS_SERVER_KEYSTORE_B64\",\"ranking/SCHOLARCHAIN_TLS_SERVER_PASSWORD\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/ranking/SCHOLARCHAIN_TLS_SERVER_PASSWORD\",\"synthesis/SCHOLARCHAIN_OPERATOR_TOKEN\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/credentials/private-operator\",\"synthesis/SCHOLARCHAIN_SERVICE_WORKER_TOKEN\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/credentials/service-worker\",\"synthesis/SCHOLARCHAIN_TLS_PEER_PASSWORD\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/synthesis/SCHOLARCHAIN_TLS_PEER_PASSWORD\",\"synthesis/SCHOLARCHAIN_TLS_PEER_TRUST_B64\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/synthesis/SCHOLARCHAIN_TLS_PEER_TRUST_B64\",\"synthesis/SCHOLARCHAIN_TLS_SERVER_KEYSTORE_B64\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/synthesis/SCHOLARCHAIN_TLS_SERVER_KEYSTORE_B64\",\"synthesis/SCHOLARCHAIN_TLS_SERVER_PASSWORD\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/synthesis/SCHOLARCHAIN_TLS_SERVER_PASSWORD\",\"vector/SCHOLARCHAIN_OPERATOR_TOKEN\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/credentials/private-operator\",\"vector/SCHOLARCHAIN_SERVICE_WORKER_TOKEN\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/credentials/service-worker\",\"vector/SCHOLARCHAIN_TLS_PEER_PASSWORD\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/vector/SCHOLARCHAIN_TLS_PEER_PASSWORD\",\"vector/SCHOLARCHAIN_TLS_PEER_TRUST_B64\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/vector/SCHOLARCHAIN_TLS_PEER_TRUST_B64\",\"vector/SCHOLARCHAIN_TLS_SERVER_KEYSTORE_B64\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/vector/SCHOLARCHAIN_TLS_SERVER_KEYSTORE_B64\",\"vector/SCHOLARCHAIN_TLS_SERVER_PASSWORD\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/vector/SCHOLARCHAIN_TLS_SERVER_PASSWORD\",\"verification/SCHOLARCHAIN_OPERATOR_TOKEN\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/credentials/private-operator\",\"verification/SCHOLARCHAIN_SERVICE_WORKER_TOKEN\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/credentials/service-worker\",\"verification/SCHOLARCHAIN_TLS_PEER_PASSWORD\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/verification/SCHOLARCHAIN_TLS_PEER_PASSWORD\",\"verification/SCHOLARCHAIN_TLS_PEER_TRUST_B64\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/verification/SCHOLARCHAIN_TLS_PEER_TRUST_B64\",\"verification/SCHOLARCHAIN_TLS_SERVER_KEYSTORE_B64\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/verification/SCHOLARCHAIN_TLS_SERVER_KEYSTORE_B64\",\"verification/SCHOLARCHAIN_TLS_SERVER_PASSWORD\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/verification/SCHOLARCHAIN_TLS_SERVER_PASSWORD\",\"worker/SCHOLARCHAIN_OPERATOR_TOKEN\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/credentials/private-operator\",\"worker/SCHOLARCHAIN_SERVICE_QUERY_TOKEN\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/credentials/service-query\",\"worker/SCHOLARCHAIN_SERVICE_WORKER_TOKEN\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/credentials/service-worker\",\"worker/SCHOLARCHAIN_TLS_PEER_PASSWORD\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/worker/SCHOLARCHAIN_TLS_PEER_PASSWORD\",\"worker/SCHOLARCHAIN_TLS_PEER_TRUST_B64\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/worker/SCHOLARCHAIN_TLS_PEER_TRUST_B64\",\"worker/SCHOLARCHAIN_TLS_SERVER_KEYSTORE_B64\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/worker/SCHOLARCHAIN_TLS_SERVER_KEYSTORE_B64\",\"worker/SCHOLARCHAIN_TLS_SERVER_PASSWORD\":\"arn:aws:secretsmanager:us-east-2:001531385091:secret:scholarchain/local/worker/SCHOLARCHAIN_TLS_SERVER_PASSWORD\"}")
  }
  override_resource {
    target          = aws_neptune_cluster.main[0]
    override_during = plan
    values          = { endpoint = "synthetic.invalid", cluster_resource_id = "synthetic-neptune-resource" }
  }
  override_resource {
    target          = aws_sqs_queue.jobs
    override_during = plan
    values          = { arn = "arn:aws:sqs:us-east-2:001531385091:scholarchain-local-jobs.fifo", url = "https://sqs.us-east-2.amazonaws.com/001531385091/scholarchain-local-jobs.fifo", name = "scholarchain-local-jobs.fifo" }
  }
  override_resource {
    target          = aws_sfn_state_machine.bounded
    override_during = plan
    values          = { arn = "arn:aws:states:us-east-2:001531385091:stateMachine:scholarchain-local-bounded-workflow" }
  }
  assert {
    condition = (
      local.runtime_secret_receipt_ready && var.enable_runtime_services && var.enable_private_operator &&
      alltrue([for service in values(aws_ecs_service.service) : service.desired_count == var.runtime_desired_count]) &&
      alltrue([for task in values(aws_ecs_task_definition.service) :
        alltrue([for secret in jsondecode(task.container_definitions)[0].secrets : strcontains(secret.valueFrom, ":::")])
      ]) &&
      jsondecode(aws_ecs_task_definition.private_operator[0].container_definitions)[0].secrets[0].valueFrom ==
      "${var.private_operator_auth_secret_arn}:::${var.private_operator_secret_version_id}"
    )
    error_message = "Valid synthetic secret receipt must permit bounded native Titan 512 service/operator task plans with exact immutable selectors."
  }
}

run "reject_native_profile_runtime_miniLm_binding" {
  command = plan
  variables {
    enable_runtime_services         = true
    enable_neptune                  = true
    enable_interface_endpoints      = true
    enable_bedrock_endpoint         = true
    enable_bedrock_runtime_endpoint = true
    enable_states_endpoint          = true
    runtime_application_revision    = "8780c115d5ac27563ab692809d8c61dc77ed337c"
    worker_state_machine_arn        = "arn:aws:states:us-east-2:001531385091:stateMachine:scholarchain-local-bounded-workflow"
    worker_execution_name_prefix    = "job-"
    runtime_image_digest            = "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
    runtime_embedding_profile       = "bedrock-titan-v2-512"
    foundation_vector_profile       = "bedrock-titan-v2-512"
    approved_embedding_model_arns_by_role = {
      vector = ["arn:aws:bedrock:us-east-2::foundation-model/amazon.titan-embed-text-v2:0"]
      worker = ["arn:aws:bedrock:us-east-2::foundation-model/amazon.titan-embed-text-v2:0"]
    }
    enable_private_operator       = true
    private_operator_run_id       = "synthetic-native-private-operator"
    private_operator_input_bucket = "scholarchain-local-reports-001531385091"
    private_operator_input_key    = "phase15/operator-input/synthetic-native-private-operator/manifest.json"
    private_operator_input_object_arns = [
      "arn:aws:s3:::scholarchain-local-reports-001531385091/phase15/operator-input/synthetic-native-private-operator/manifest.json",
      "arn:aws:s3:::scholarchain-local-reports-001531385091/phase15/operator-input/synthetic-native-private-operator/request.json",
      "arn:aws:s3:::scholarchain-local-reports-001531385091/phase15/operator-input/synthetic-native-private-operator/approval.json"
    ]
    private_operator_evidence_bucket       = "scholarchain-local-reports-001531385091"
    private_operator_evidence_bucket_arn   = "arn:aws:s3:::scholarchain-local-reports-001531385091"
    private_operator_evidence_prefix_arn   = "arn:aws:s3:::scholarchain-local-reports-001531385091/phase15/operator-evidence/synthetic-native-private-operator/"
    private_operator_evidence_kms_key_arn  = "arn:aws:kms:us-east-2:001531385091:key/00000000-0000-0000-0000-000000000001"
    private_operator_auth_secret_arn       = "arn:aws:secretsmanager:us-east-2:001531385091:secret:synthetic-native-private-operator-token"
    private_operator_image_index_digest    = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
    private_operator_image_platform_digest = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
    worker_semantic_text_prefix_arns       = ["arn:aws:s3:::scholarchain-local-reports-001531385091/semantic-context/researcher/run_id=run-role-config-synthetic/"]
    approved_bedrock_model_arns_by_role = {
      synthesis = [for model_id in jsondecode(var.production_config_json_by_role["verification"]).scholarchain.production.runtime.models.allowedModelIds : "arn:aws:bedrock:us-east-2::foundation-model/${model_id}"]
    }
    production_config_json_by_role = {
      for role in ["graph", "vector", "query", "ranking", "synthesis", "verification", "worker"] : role => replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(jsonencode(merge(
        jsondecode(replace(replace(replace(var.production_config_json_by_role["verification"], "verification", role), "VERIFICATION", upper(role)), "synthetic-verification", "synthetic-${role}")),
        role == "worker" ? {
          scholarchain = merge(
            jsondecode(replace(replace(replace(var.production_config_json_by_role["verification"], "verification", role), "VERIFICATION", upper(role)), "synthetic-verification", "synthetic-${role}")).scholarchain,
            { production = merge(
              jsondecode(replace(replace(replace(var.production_config_json_by_role["verification"], "verification", role), "VERIFICATION", upper(role)), "synthetic-verification", "synthetic-${role}")).scholarchain.production,
              { runtime = merge(
                jsondecode(replace(replace(replace(var.production_config_json_by_role["verification"], "verification", role), "VERIFICATION", upper(role)), "synthetic-verification", "synthetic-${role}")).scholarchain.production.runtime,
                {
                  queue                        = { queueName = "scholarchain-local-jobs.fifo", queueUrl = "https://sqs.us-east-2.amazonaws.com/001531385091/scholarchain-local-jobs.fifo" }
                  stateMachineArn              = "arn:aws:states:us-east-2:001531385091:stateMachine:scholarchain-local-bounded-workflow"
                  enableSemanticChunkIngestion = true
                }
              ) }
            ) }
          )
        } : {}
      )), "UNCOMMITTED_CANDIDATE", "COMMITTED"), "d68194b694961cc2d278c928c822d9d0236a789d", "8780c115d5ac27563ab692809d8c61dc77ed337c"), "\"embeddingModelId\":\"sentence-transformers/all-MiniLM-L6-v2\"", "\"embeddingProfile\":\"bedrock-titan-v2-512\",\"embeddingArtifactKind\":\"descriptor\",\"embeddingModelId\":\"amazon.titan-embed-text-v2:0\""), "\"embeddingModelRevision\":\"1110a243fdf4706b3f48f1d95db1a4f5529b4d41\"", "\"embeddingModelRevision\":\"provider-managed\""), "\"embeddingArtifactSha256\":\"6fd5d72fe4589f189f8ebc006442dbb529bb7ce38f8082112682524616046452\"", "\"embeddingArtifactSha256\":\"32b4614118e3cde71ee68b9bbf4f77e6f6ef9f5ab6a1d9a3df00f8a3ecbc427f\""), "\"embeddingLicenseId\":\"Apache-2.0\"", "\"embeddingLicenseId\":\"aws-bedrock-provider-managed\""), "\"embeddingDimension\":384", "\"embeddingDimension\":512"), "\"pooling\":\"attention-mask-mean\"", "\"pooling\":\"provider-titan-v2\""), "\"inputLimitTokens\":\"256\"", "\"inputLimitTokens\":\"8192\""), "\"settingsHash\":\"1f6e0b43457af0de62578e61de51d87cb7cee0a98d47ed074e5b7f375691ab7e\"", "\"settingsHash\":\"32b4614118e3cde71ee68b9bbf4f77e6f6ef9f5ab6a1d9a3df00f8a3ecbc427f\""), "\"semanticModelId\":\"f56dae01210b8de3a6b78bd2e0e645635c5c2ab8f2728aceb57dc81ba6da6712\"", "\"semanticModelId\":\"c40e707737663e4456f6ee04473076665dc7a52d9363f3733d5a89cd9bd6f3e6\""), "\"semanticDimension\":384", "\"semanticDimension\":512"), "\"dimension\":384", "\"dimension\":512"), "\"modelVersion\":\"f56dae01210b8de3a6b78bd2e0e645635c5c2ab8f2728aceb57dc81ba6da6712\"", "\"modelVersion\":\"c40e707737663e4456f6ee04473076665dc7a52d9363f3733d5a89cd9bd6f3e6\""), "\"miniLm\":null", "\"miniLm\":{\"forbidden\":\"synthetic\"}")
    }
    secret_arns = {
      for item in flatten([
        for role in ["graph", "vector", "query", "ranking", "synthesis", "verification", "worker"] : [
          for key, arn in var.secret_arns : {
            key = "${role}/${replace(replace(key, "verification/", ""), "VERIFICATION", upper(role))}"
            arn = arn
          }
        ]
      ]) : item.key => item.arn
    }
  }
  override_resource {
    target          = aws_neptune_cluster.main[0]
    override_during = plan
    values          = { endpoint = "synthetic.invalid", cluster_resource_id = "synthetic-neptune-resource" }
  }
  override_resource {
    target          = aws_sqs_queue.jobs
    override_during = plan
    values          = { arn = "arn:aws:sqs:us-east-2:001531385091:scholarchain-local-jobs.fifo", url = "https://sqs.us-east-2.amazonaws.com/001531385091/scholarchain-local-jobs.fifo", name = "scholarchain-local-jobs.fifo" }
  }
  override_resource {
    target          = aws_sfn_state_machine.bounded
    override_during = plan
    values          = { arn = "arn:aws:states:us-east-2:001531385091:stateMachine:scholarchain-local-bounded-workflow" }
  }
  expect_failures = [aws_ecs_task_definition.service, aws_ecs_task_definition.private_operator]
}

run "native_titan_profile_calculates_512_but_fails_closed_without_complete_configs" {
  command = plan
  variables {
    enable_runtime_services   = true
    runtime_embedding_profile = "bedrock-titan-v2-512"
    foundation_vector_profile = "bedrock-titan-v2-512"
    approved_embedding_model_arns_by_role = {
      vector = ["arn:aws:bedrock:us-east-2::foundation-model/amazon.titan-embed-text-v2:0"]
      worker = []
    }
  }
  expect_failures = [aws_ecs_task_definition.service]
  assert {
    condition = (
      local.native_bedrock_embedding && local.model_identity.dimension == 512 &&
      local.model_identity.artifactKind == "descriptor" &&
      local.model_version == "c40e707737663e4456f6ee04473076665dc7a52d9363f3733d5a89cd9bd6f3e6" &&
      alltrue([for index in aws_s3vectors_index.semantic : index.dimension == 512]) &&
      toset([for index in aws_s3vectors_index.semantic : index.tags.ModelVersion]) == toset([local.expected_model_version]) &&
      length(aws_iam_role_policy.bedrock_embedding) == 1 &&
      toset(jsondecode(aws_iam_role_policy.bedrock_embedding["vector"].policy).Statement[0].Resource) == toset(var.approved_embedding_model_arns_by_role.vector) &&
      length([for st in jsondecode(local.bedrock_runtime_endpoint_policy).Statement : st if st.Sid == "ApprovedVectorEmbeddingModel"]) == 1 &&
      toset(one([for st in jsondecode(local.bedrock_runtime_endpoint_policy).Statement : st if st.Sid == "ApprovedVectorEmbeddingModel"]).Resource) == toset(var.approved_embedding_model_arns_by_role.vector)
    )
    error_message = "Native profile plans must use one coherent Titan descriptor/version and exact vector-role invocation boundary."
  }
}

run "native_profile_value_while_runtime_off_preserves_foundation_384" {
  command = plan
  variables {
    runtime_embedding_profile = "bedrock-titan-v2-512"
    approved_embedding_model_arns_by_role = {
      vector = ["arn:aws:bedrock:us-east-2::foundation-model/amazon.titan-embed-text-v2:0"]
      worker = ["arn:aws:bedrock:us-east-2::foundation-model/amazon.titan-embed-text-v2:0"]
    }
  }
  assert {
    condition = (
      !var.enable_runtime_services && !local.native_bedrock_embedding &&
      local.model_identity.dimension == 384 && local.model_version == "f56dae01210b8de3a6b78bd2e0e645635c5c2ab8f2728aceb57dc81ba6da6712" &&
      alltrue([for index in aws_s3vectors_index.semantic : index.dimension == 384]) &&
      length(aws_iam_role_policy.bedrock_embedding) == 0 &&
      length([for st in jsondecode(local.bedrock_runtime_endpoint_policy).Statement : st if st.Sid == "ApprovedVectorEmbeddingModel" || st.Sid == "ApprovedWorkerEmbeddingModel"]) == 0
    )
    error_message = "Selecting a future profile while runtime remains off leaves legacy 384 indexes and embedding permissions unchanged."
  }
}

run "reject_open_ended_embedding_profile" {
  command = plan
  variables { runtime_embedding_profile = "other-provider-384" }
  expect_failures = [var.runtime_embedding_profile]
}

run "reject_legacy_config_with_descriptor_kind" {
  command = plan
  variables {
    production_config_json_by_role = {
      verification = replace(var.production_config_json_by_role["verification"], "\"embeddingArtifactSha256\":", "\"embeddingArtifactKind\":\"descriptor\",\"embeddingArtifactSha256\":")
    }
  }
  expect_failures = [aws_ecs_task_definition.service]
}

run "reject_non_titan_embedding_model_binding" {
  command = plan
  variables {
    approved_embedding_model_arns_by_role = {
      vector = ["arn:aws:bedrock:us-east-2::foundation-model/amazon.nova-micro-v1:0"]
      worker = []
    }
  }
  expect_failures = [var.approved_embedding_model_arns_by_role]
}

run "embedding_arns_supplied_while_runtime_off_do_not_grant" {
  command = plan
  variables {
    approved_embedding_model_arns_by_role = {
      vector = ["arn:aws:bedrock:us-east-2::foundation-model/amazon.titan-embed-text-v2:0"]
      worker = ["arn:aws:bedrock:us-east-2::foundation-model/amazon.titan-embed-text-v2:0"]
    }
  }
  assert {
    condition     = length(aws_iam_role_policy.bedrock_embedding) == 0 && length(local.native_embedding_policy_roles) == 0
    error_message = "Exact model ARNs alone must not grant embedding invocation while runtime activation is off."
  }
}

run "semantic_prefix_does_not_grant_when_runtime_off" {
  command = plan
  variables {
    worker_semantic_text_prefix_arns = ["arn:aws:s3:::scholarchain-local-reports-001531385091/semantic-context/researcher/run_id=run-role-config-synthetic/"]
  }
  assert {
    condition = (
      length(aws_iam_role_policy.worker_semantic_text_and_vectors) == 0 &&
      length([for statement in jsondecode(local.s3vectors_endpoint_policy).Statement : statement if statement.Sid == "WorkerSemanticIngestionIndexOperations"]) == 0
    )
    error_message = "A valid prefix alone must not grant worker semantic permissions while runtime activation is off."
  }
}

run "reject_wildcard_worker_semantic_prefix" {
  command = plan
  variables {
    worker_semantic_text_prefix_arns = ["arn:aws:s3:::scholarchain-local-reports-001531385091/semantic-context/researcher/run_id=run-role-config-synthetic/*"]
  }
  expect_failures = [var.worker_semantic_text_prefix_arns]
}

run "reject_runtime_service_request_without_image_digest" {
  command = plan
  variables {
    enable_runtime_services = true
    runtime_image_digest    = ""
  }
  expect_failures = [aws_ecs_task_definition.service]
}

run "reject_runtime_desired_count_outside_hard_bound" {
  command = plan
  variables { runtime_desired_count = 3 }
  expect_failures = [var.runtime_desired_count]
}

run "reject_inverted_runtime_capacity_bounds" {
  command = plan
  variables {
    runtime_min_capacity = 2
    runtime_max_capacity = 1
  }
  expect_failures = [
    aws_ecs_service.service["query"], aws_ecs_service.service["graph"],
    aws_ecs_service.service["vector"], aws_ecs_service.service["ranking"],
    aws_ecs_service.service["synthesis"], aws_ecs_service.service["verification"],
    aws_ecs_service.service["worker"]
  ]
}


run "private_operator_default_off_has_no_task_or_endpoints" {
  command = plan
  variables {
    enable_private_operator        = false
    production_config_json_by_role = {}
    secret_arns                    = {}
  }
  assert {
    condition = (
      !var.enable_private_operator && length(aws_ecs_task_definition.private_operator) == 0 && length(aws_iam_role.private_operator_task) == 0 &&
      length(aws_iam_role.private_operator_execution) == 0 && length(aws_security_group.private_operator_tasks) == 0 &&
      !contains(keys(aws_vpc_endpoint.interface), "ecs") && !contains(keys(aws_vpc_endpoint.interface), "monitoring") &&
      !contains(keys(aws_vpc_endpoint.interface), "sts")
    )
    error_message = "The private one-shot task, IAM roles and incremental endpoints stay absent by default."
  }
}

run "private_operator_enable_flag_alone_refuses_missing_bindings" {
  command = plan
  variables {
    enable_private_operator        = true
    enable_interface_endpoints     = true
    enable_runtime_services        = true
    enable_neptune                 = true
    enable_nat                     = false
    production_config_json_by_role = {}
    secret_arns                    = {}
  }
  expect_failures = [aws_iam_role_policy.private_operator_task, aws_ecs_task_definition.service, aws_ecs_task_definition.private_operator]
}
