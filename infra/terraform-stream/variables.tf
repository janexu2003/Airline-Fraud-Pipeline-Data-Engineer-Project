variable "region" {
  type    = string
  default = "us-west-2"
}

variable "aws_profile" {
  description = "AWS CLI profile with admin rights (the same one you used for infra/terraform)."
  type        = string
  default     = "default"
}

variable "project" {
  type    = string
  default = "afp"
}

variable "kafka_version" {
  description = "MSK Kafka version. 3.8.x is the version AWS recommends for provisioned clusters."
  type        = string
  default     = "3.8.x"
}

variable "flink_app_zip" {
  description = "Flink application package, built by `scripts/aws_stream.sh build`."
  type        = string
  default     = "../../build/flink-app.zip"
}

variable "ec2_app_zip" {
  description = "Producer / Redis writer / dashboard package for the EC2 machine, built by `scripts/aws_stream.sh build`."
  type        = string
  default     = "../../build/ec2-app.zip"
}

variable "producer_rate" {
  description = "Normal bookings per second sent by the producer on EC2."
  type        = number
  default     = 5
}

variable "budget_email" {
  description = "If set, AWS Budgets emails this address when the month's cost passes budget_limit_usd. Leave empty to skip."
  type        = string
  default     = ""
}

variable "budget_limit_usd" {
  type    = number
  default = 20
}
