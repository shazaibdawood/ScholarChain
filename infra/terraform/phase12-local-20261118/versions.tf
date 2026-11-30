terraform {
  required_version = "= 1.17.0"
  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "= 6.73.0"
    }
  }
  # No backend block: local state only until a separately reviewed bootstrap.
}

provider "aws" {
  region = var.region
  default_tags {
    tags = local.tags
  }
}
