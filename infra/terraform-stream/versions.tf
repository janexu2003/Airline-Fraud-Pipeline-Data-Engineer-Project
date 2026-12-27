terraform {
  required_version = ">= 1.6"

  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 6.0"
    }
  }
  # Local state, like the lake stack. This stack is short-lived: apply, demo, destroy.
}

provider "aws" {
  region  = var.region
  profile = var.aws_profile

  default_tags {
    tags = {
      Project   = var.project
      Stack     = "stream"     # so the console's tag search shows exactly what Step 8 created
      ManagedBy = "terraform"
    }
  }
}
