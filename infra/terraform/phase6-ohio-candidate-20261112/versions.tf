terraform {
  required_version = ">= 1.6.0, < 2.0.0"
  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "= 5.100.0"
    }
  }
}

provider "aws" {
  region              = var.region
  profile             = "scholarchain-readiness"
  allowed_account_ids = ["001531385091"]
  shared_config_files = [abspath("${path.module}/terraform-aws-login.config")]
}
