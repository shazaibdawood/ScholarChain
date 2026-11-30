mock_provider "aws" {
  mock_data "aws_partition" {
    defaults = { partition = "aws" }
  }
}

run "secret_metadata_modules_are_inert_by_default" {
  command = plan
  variables {
    account_id = "123456789012"
    git_sha    = "1111111111111111111111111111111111111111"
  }
  assert {
    condition     = var.enable_secret_metadata == false && length(module.runtime_secret_metadata.secret_arns_by_physical_id) == 0
    error_message = "Default-off source must not plan secret metadata or publisher policies."
  }
  assert {
    condition     = var.enable_secret_publisher_policy == false && var.enable_execution_secret_kms_policy == false
    error_message = "Optional secret IAM policy flags must remain off by default."
  }
}

run "metadata_only_stage_creates_bounded_metadata_with_all_services_off" {
  command = plan
  variables {
    account_id               = "123456789012"
    git_sha                  = "1111111111111111111111111111111111111111"
    environment              = "local"
    project                  = "scholarchain"
    deployment_principal_arn = "arn:aws:iam::123456789012:role/test-deployment-caller"
    enable_secret_metadata   = true
    runtime_secret_physical_bindings = merge(
      { for pair in setproduct(
        ["query", "graph", "vector", "ranking", "synthesis", "verification", "worker"],
        [
          { env_name = "SCHOLARCHAIN_TLS_SERVER_STORE_B64", kind = "tls_server_pkcs12_b64" },
          { env_name = "SCHOLARCHAIN_TLS_SERVER_PASSWORD", kind = "tls_server_password" },
          { env_name = "SCHOLARCHAIN_TLS_PEER_TRUST_B64", kind = "tls_peer_pkcs12_b64" },
          { env_name = "SCHOLARCHAIN_TLS_PEER_PASSWORD", kind = "tls_peer_password" }
        ]
        ) : "tls/${pair[0]}/${pair[1].env_name}" => {
        env_name = pair[1].env_name
        kind     = pair[1].kind
        name     = "scholarchain/local/${pair[0]}/${pair[1].env_name}"
      } },
      {
        "credential/private-operator" = {
          env_name = "private-operator"
          kind     = "bearer"
          name     = "scholarchain/local/credentials/private-operator"
        }
      }
    )
  }
  assert {
    condition     = var.enable_runtime_services == false && length(module.runtime_secret_metadata.secret_arns_by_physical_id) == 29
    error_message = "The metadata-only stage should render the exact 28 role TLS records and one dedicated synthetic operator credential."
  }
  assert {
    condition     = length(aws_ecs_service.service) == 7 && alltrue([for service in aws_ecs_service.service : service.desired_count == 0])
    error_message = "Metadata creation must leave all seven app services at desired zero."
  }
  assert {
    condition     = length(aws_iam_role_policy.deployment_private_operator) == 0 && length(aws_ecs_task_definition.private_operator) == 0
    error_message = "Metadata-only planning must not create or activate the private operator."
  }
}
