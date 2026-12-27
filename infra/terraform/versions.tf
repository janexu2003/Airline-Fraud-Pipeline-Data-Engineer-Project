terraform {
  required_version = ">= 1.6"

  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 6.0"
    }
    random = {
      source  = "hashicorp/random"
      version = "~> 3.6"
    }
  }

  # State is kept in a local file (terraform.tfstate, git-ignored).
  # Teams usually keep it in S3 with locking; for a solo learning project local is fine.
}

provider "aws" {
  region  = var.region
  profile = var.aws_profile

  # Every resource gets these tags, so you can find (and cost-track) everything this project created.
  default_tags {
    tags = {
      Project   = var.project
      ManagedBy = "terraform"
    }
  }
}
