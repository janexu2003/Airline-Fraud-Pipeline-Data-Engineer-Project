# =============================================================================
# Amazon Managed Service for Apache Flink: the managed replacement for the Flink containers.
#
# One application per job, exactly like the three jobs you submit locally:
#   afp-step3    dedup + per-minute metrics   (05_job_dedup_and_metrics.sql)
#   afp-step4    fraud rules                  (06_job_fraud_rules.sql)
#   afp-archive  Kafka -> S3 bronze           (07_job_archive_s3.sql)
# They are separate (not one big job) because their settings differ: Step 3 needs a 1-hour
# state TTL, which would expire the passenger versions in Step 4's temporal join.
#
# All three run the same package: flink/aws_app/main.py + the SQL files + the Kafka connector.
# The application property `job` tells main.py which SQL file to run.
# =============================================================================

# The lake bucket comes from the Step 6 stack, so this stack can be destroyed on its own.
data "terraform_remote_state" "lake" {
  backend = "local"
  config = {
    path = "${path.module}/../terraform/terraform.tfstate"
  }
}

data "aws_s3_bucket" "lake" {
  bucket = data.terraform_remote_state.lake.outputs.lake_bucket
}

locals {
  lake_bucket = data.aws_s3_bucket.lake.bucket
  flink_jobs  = toset(["step3", "step4", "archive"])
}

# ----------------------------------------------------------------------------- code + reference data
# The key contains the file's hash: a rebuilt package gets a new key, so Terraform notices and
# updates the applications. (Same file name every time = Flink would keep running old code.)
resource "aws_s3_object" "flink_app" {
  bucket = local.lake_bucket
  key    = "artifacts/flink-app-${filemd5(var.flink_app_zip)}.zip"
  source = var.flink_app_zip
}

# Reference data for the Step 4 enrichment (passengers, airports), read by Flink from S3.
resource "aws_s3_object" "reference" {
  for_each = toset(["passengers.jsonl", "airports.jsonl"])
  bucket   = local.lake_bucket
  key      = "reference/${each.key}"
  source   = "${path.module}/../../data/reference/${each.key}"
  etag     = filemd5("${path.module}/../../data/reference/${each.key}")
}

# ----------------------------------------------------------------------------- IAM role
resource "aws_iam_role" "flink" {
  name = "${var.project}-managed-flink"
  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Principal = { Service = "kinesisanalytics.amazonaws.com" }
      Action    = "sts:AssumeRole"
    }]
  })
}

resource "aws_iam_role_policy" "flink" {
  name = "flink-access"
  role = aws_iam_role.flink.id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Sid      = "ReadCode"
        Effect   = "Allow"
        Action   = ["s3:GetObject", "s3:GetObjectVersion"]
        Resource = "${data.aws_s3_bucket.lake.arn}/artifacts/*"
      },
      {
        Sid    = "LakeReadWrite"     # read reference data, write bronze files (multipart uploads)
        Effect = "Allow"
        Action = ["s3:GetObject", "s3:PutObject", "s3:DeleteObject",
                  "s3:AbortMultipartUpload", "s3:ListMultipartUploadParts"]
        Resource = ["${data.aws_s3_bucket.lake.arn}/bronze/*", "${data.aws_s3_bucket.lake.arn}/reference/*"]
      },
      {
        Sid      = "ListLake"
        Effect   = "Allow"
        Action   = ["s3:ListBucket", "s3:GetBucketLocation", "s3:ListBucketMultipartUploads"]
        Resource = data.aws_s3_bucket.lake.arn
      },
      {
        Sid      = "Logs"
        Effect   = "Allow"
        Action   = ["logs:PutLogEvents", "logs:DescribeLogGroups", "logs:DescribeLogStreams"]
        Resource = "*"
      },
      {
        Sid    = "VpcAccess"         # the service creates network interfaces in our private subnets
        Effect = "Allow"
        Action = ["ec2:DescribeVpcs", "ec2:DescribeSubnets", "ec2:DescribeSecurityGroups",
                  "ec2:DescribeDhcpOptions", "ec2:DescribeNetworkInterfaces",
                  "ec2:CreateNetworkInterface", "ec2:CreateNetworkInterfacePermission",
                  "ec2:DeleteNetworkInterface"]
        Resource = "*"
      },
    ]
  })
}

# ----------------------------------------------------------------------------- logs
resource "aws_cloudwatch_log_group" "flink" {
  name              = "/aws/managed-flink/${var.project}"
  retention_in_days = 7
}

resource "aws_cloudwatch_log_stream" "flink" {
  for_each       = local.flink_jobs
  name           = each.key
  log_group_name = aws_cloudwatch_log_group.flink.name
}

# ----------------------------------------------------------------------------- the applications
resource "aws_kinesisanalyticsv2_application" "job" {
  for_each               = local.flink_jobs
  name                   = "${var.project}-${each.key}"
  runtime_environment    = "FLINK-1_20"          # same Flink version as the Docker image
  service_execution_role = aws_iam_role.flink.arn
  start_application      = false                 # started in order by scripts/aws_stream.sh start

  application_configuration {
    application_code_configuration {
      code_content_type = "ZIPFILE"
      code_content {
        s3_content_location {
          bucket_arn = data.aws_s3_bucket.lake.arn
          file_key   = aws_s3_object.flink_app.key
        }
      }
    }

    environment_properties {
      # Tells the service this is a Python program, and where the Kafka connector is.
      property_group {
        property_group_id = "kinesis.analytics.flink.run.options"
        property_map = {
          python  = "main.py"
          jarfile = "lib/flink-sql-connector-kafka-3.4.0-1.20.jar"
        }
      }
      # Read by main.py.
      property_group {
        property_group_id = "afp"
        property_map = {
          job             = each.key
          kafka_bootstrap = aws_msk_cluster.kafka.bootstrap_brokers
          lake_bucket     = local.lake_bucket
        }
      }
    }

    flink_application_configuration {
      checkpoint_configuration {
        configuration_type            = "CUSTOM"
        checkpointing_enabled         = true
        checkpoint_interval           = 10000      # 10 s, as in docker-compose.yml
        min_pause_between_checkpoints = 5000
      }
      monitoring_configuration {
        configuration_type = "CUSTOM"
        log_level          = "INFO"
        metrics_level      = "APPLICATION"
      }
      parallelism_configuration {
        configuration_type   = "CUSTOM"
        parallelism          = 1          # 1 KPU = 1 vCPU + 4 GB, plenty for a demo
        parallelism_per_kpu  = 1
        auto_scaling_enabled = false
      }
    }

    # No snapshots: each demo starts fresh, and nothing is left behind (or billed) after destroy.
    application_snapshot_configuration {
      snapshots_enabled = false
    }

    vpc_configuration {
      subnet_ids         = aws_subnet.private[*].id
      security_group_ids = [aws_security_group.flink.id]
    }
  }

  cloudwatch_logging_options {
    log_stream_arn = aws_cloudwatch_log_stream.flink[each.key].arn
  }

  depends_on = [aws_iam_role_policy.flink, aws_s3_object.reference]
}
