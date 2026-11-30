mock_provider "aws" {}

run "native512_foundation_offline_plan" {
  command = plan

  variables {
    region                          = "us-east-2"
    account_id                      = "001531385091"
    environment                     = "course"
    project                         = "scholarchain"
    git_sha                         = "8780c115d5ac27563ab692809d8c61dc77ed337c"
    runtime_image_digest            = ""
    enable_nat                      = false
    enable_emr                      = false
    enable_neptune                  = false
    enable_runtime_services         = false
    enable_interface_endpoints      = false
    enable_bedrock_endpoint         = false
    enable_bedrock_runtime_endpoint = false
    enable_states_endpoint          = false
    evidence_bundle_recovery_import = false
    foundation_vector_profile       = "bedrock-titan-v2-512"
  }

  assert {
    condition     = local.foundation_vector_identity.dimension == 512 && local.foundation_vector_identity.modelVersion == "c40e707737663e4456f6ee04473076665dc7a52d9363f3733d5a89cd9bd6f3e6" && local.foundation_vector_identity.artifactKind == "descriptor"
    error_message = "The opt-in profile must render the exact native 512 descriptor identity."
  }

  assert {
    condition     = length(aws_s3vectors_index.semantic) == 5 && alltrue([for index in aws_s3vectors_index.semantic : index.dimension == 512])
    error_message = "All five configured semantic indexes must be planned at dimension 512."
  }

  assert {
    condition     = length(aws_ecs_service.service) == 7 && alltrue([for service in aws_ecs_service.service : service.desired_count == 0])
    error_message = "All seven ECS services must remain desired-zero."
  }

  assert {
    condition     = var.enable_runtime_services == false && var.enable_nat == false && var.enable_emr == false && var.enable_neptune == false && var.enable_interface_endpoints == false && var.enable_bedrock_endpoint == false && var.enable_bedrock_runtime_endpoint == false && var.enable_states_endpoint == false
    error_message = "The foundation profile must not activate workloads, NAT, EMR, Neptune, or endpoints."
  }

  assert {
    condition     = length(aws_vpc_endpoint.interface) == 0
    error_message = "No interface endpoints may be planned by the native index profile."
  }
}

run "legacy_profile_remains_default" {
  command = plan

  variables {
    region                          = "us-east-2"
    account_id                      = "001531385091"
    environment                     = "course"
    project                         = "scholarchain"
    git_sha                         = "8780c115d5ac27563ab692809d8c61dc77ed337c"
    runtime_image_digest            = ""
    enable_runtime_services         = false
    evidence_bundle_recovery_import = false
  }

  assert {
    condition     = var.foundation_vector_profile == "local-minilm-384" && local.foundation_vector_dimension == 384 && local.foundation_vector_identity.modelVersion == "f56dae01210b8de3a6b78bd2e0e645635c5c2ab8f2728aceb57dc81ba6da6712"
    error_message = "The default foundation profile must preserve the existing protected 384 identity."
  }

  assert {
    condition     = length(aws_s3vectors_index.semantic) == 5 && alltrue([for index in aws_s3vectors_index.semantic : index.dimension == 384])
    error_message = "The default configuration must continue to render 384-dimensional indexes."
  }
}
