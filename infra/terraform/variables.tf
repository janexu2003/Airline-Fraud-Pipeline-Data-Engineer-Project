variable "region" {
  description = "AWS region for all resources"
  type        = string
  default     = "us-west-2"
}

variable "aws_profile" {
  description = "Profile from ~/.aws/credentials that Terraform uses (the one you set up with `aws configure`)"
  type        = string
  default     = "default"
}

variable "project" {
  description = "Short name used in resource names and tags"
  type        = string
  default     = "afp"
}

variable "bronze_retention_days" {
  description = "Delete raw (bronze) files after this many days to keep the bill near zero"
  type        = number
  default     = 30
}
