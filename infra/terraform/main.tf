# =============================================================================
# Step 6: the data lake foundation
#   S3 bucket (bronze / silver / gold / athena-results)
#   Glue Data Catalog: databases + bronze tables (queryable by Athena, no crawler needed)
#   Athena workgroup
#   IAM user with access to THIS bucket only, used by the local Flink cluster
# =============================================================================

data "aws_caller_identity" "current" {}

# Bucket names are global across all AWS accounts, so add a random suffix.
resource "random_id" "suffix" {
  byte_length = 3
}

locals {
  bucket_name = "${var.project}-lake-${data.aws_caller_identity.current.account_id}-${random_id.suffix.hex}"
  #你的桶名 afp-lake-715860912672-358180
  # Partition projection: Athena computes the partitions (dt=YYYY-MM-DD/hr=HH) from these
  # rules instead of looking them up in the catalog. That replaces a Glue Crawler.
  projection = {
    "projection.enabled"       = "true"
    "projection.dt.type"       = "date"
    "projection.dt.format"     = "yyyy-MM-dd"
    "projection.dt.range"      = "2026-01-01,NOW"
    "projection.dt.interval"   = "1"
    "projection.dt.interval.unit" = "DAYS"
    "projection.hr.type"       = "integer"
    "projection.hr.range"      = "0,23"
    "projection.hr.digits"     = "2"
  }
}

# ----------------------------------------------------------------------------- S3
resource "aws_s3_bucket" "lake" {
  bucket        = local.bucket_name
  force_destroy = true # `terraform destroy` also deletes the files. Fine for a learning project.
}

resource "aws_s3_bucket_public_access_block" "lake" {
  bucket                  = aws_s3_bucket.lake.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

#What this block does: every file written to the lake bucket is automatically encrypted with AES-256 before it's stored on disk. 
#This is called SSE-S3
resource "aws_s3_bucket_server_side_encryption_configuration" "lake" {
  bucket = aws_s3_bucket.lake.id
  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm = "AES256"
    }
  }
}

resource "aws_s3_bucket_lifecycle_configuration" "lake" {
  bucket = aws_s3_bucket.lake.id

  rule {
    id     = "expire-bronze"
    status = "Enabled"
    filter {
      prefix = "bronze/"
    }
    expiration {
      days = var.bronze_retention_days
    }
  }

  rule {
    id     = "expire-athena-results"
    status = "Enabled"
    filter {
      prefix = "athena-results/"
    }
    expiration {
      days = 7
    }
  }
}

# ----------------------------------------------------------------------------- Glue Data Catalog
resource "aws_glue_catalog_database" "layer" {
  for_each = toset(["landing", "bronze", "silver", "gold"])
  name     = "${var.project}_${each.key}"
}

# Bronze bookings: raw JSON written by Flink (duplicates and late events included).
resource "aws_glue_catalog_table" "bronze_bookings" {
  name          = "bookings"
  database_name = aws_glue_catalog_database.layer["bronze"].name
  table_type    = "EXTERNAL_TABLE"
  parameters = merge(local.projection, {
    "classification"            = "json"
    "storage.location.template" = "s3://${aws_s3_bucket.lake.bucket}/bronze/bookings/dt=$${dt}/hr=$${hr}"
  })

  partition_keys {
    name = "dt"
    type = "string"
  }
  partition_keys {
    name = "hr"
    type = "string"
  }

  storage_descriptor {
    location      = "s3://${aws_s3_bucket.lake.bucket}/bronze/bookings/"
    input_format  = "org.apache.hadoop.mapred.TextInputFormat"
    output_format = "org.apache.hadoop.hive.ql.io.HiveIgnoreKeyTextOutputFormat"
    ser_de_info {
      serialization_library = "org.openx.data.jsonserde.JsonSerDe"
    }
    dynamic "columns" {
      for_each = {
        booking_id      = "string"
        passenger_id    = "string"
        card_id         = "string"
        origin          = "string"
        destination     = "string"
        amount_usd      = "double"
        ip_country      = "string"
        event_time_ms   = "bigint"
        kafka_partition = "int"
        kafka_offset    = "bigint"
        kafka_ts        = "string"
      }
      content {
        name = columns.key
        type = columns.value
      }
    }
  }
}

# Bronze fraud alerts: every alert from the Step 4 job.
resource "aws_glue_catalog_table" "bronze_fraud_alerts" {
  name          = "fraud_alerts"
  database_name = aws_glue_catalog_database.layer["bronze"].name
  table_type    = "EXTERNAL_TABLE"
  parameters = merge(local.projection, {
    "classification"            = "json"
    "storage.location.template" = "s3://${aws_s3_bucket.lake.bucket}/bronze/fraud_alerts/dt=$${dt}/hr=$${hr}"
  })

  partition_keys {
    name = "dt"
    type = "string"
  }
  partition_keys {
    name = "hr"
    type = "string"
  }

  storage_descriptor {
    location      = "s3://${aws_s3_bucket.lake.bucket}/bronze/fraud_alerts/"
    input_format  = "org.apache.hadoop.mapred.TextInputFormat"
    output_format = "org.apache.hadoop.hive.ql.io.HiveIgnoreKeyTextOutputFormat"
    ser_de_info {
      serialization_library = "org.openx.data.jsonserde.JsonSerDe"
    }
    dynamic "columns" {
      for_each = {
        alert_id      = "string"
        rule          = "string"
        card_id       = "string"
        passenger_id  = "string"
        booking_id    = "string"
        amount_usd    = "double"
        details       = "string"
        event_time_ms = "bigint"
        event_time    = "string"
        detected_at   = "string"
      }
      content {
        name = columns.key
        type = columns.value
      }
    }
  }
}

# Bronze real-time metrics (Step 7b): every update the Step 3 job made to a (minute, airport)
# counter. The newest kafka_offset per key is the final real-time value (upsert semantics).
resource "aws_glue_catalog_table" "bronze_airport_metrics" {
  name          = "airport_metrics_1m"
  database_name = aws_glue_catalog_database.layer["bronze"].name
  table_type    = "EXTERNAL_TABLE"
  parameters = merge(local.projection, {
    "classification"            = "json"
    "storage.location.template" = "s3://${aws_s3_bucket.lake.bucket}/bronze/airport_metrics_1m/dt=$${dt}/hr=$${hr}"
  })

  partition_keys {
    name = "dt"
    type = "string"
  }
  partition_keys {
    name = "hr"
    type = "string"
  }

  storage_descriptor {
    location      = "s3://${aws_s3_bucket.lake.bucket}/bronze/airport_metrics_1m/"
    input_format  = "org.apache.hadoop.mapred.TextInputFormat"
    output_format = "org.apache.hadoop.hive.ql.io.HiveIgnoreKeyTextOutputFormat"
    ser_de_info {
      serialization_library = "org.openx.data.jsonserde.JsonSerDe"
    }
    dynamic "columns" {
      for_each = {
        minute_ms       = "bigint"
        origin          = "string"
        minute_label    = "string"
        bookings        = "bigint"
        revenue_usd     = "double"
        kafka_partition = "int"
        kafka_offset    = "bigint"
        kafka_ts        = "string"
      }
      content {
        name = columns.key
        type = columns.value
      }
    }
  }
}

# ----------------------------------------------------------------------------- Athena
resource "aws_athena_workgroup" "lake" {
  name          = var.project
  force_destroy = true
  configuration {
    enforce_workgroup_configuration = true
    result_configuration {
      output_location = "s3://${aws_s3_bucket.lake.bucket}/athena-results/"
    }
  }
}

# ----------------------------------------------------------------------------- IAM for local Flink
# Least privilege: this user can only read/write THIS bucket. Its keys go into a local .env
# file (git-ignored) that the Flink containers read. Your admin keys never enter Docker.
resource "aws_iam_user" "flink_local" {
  name = "${var.project}-flink-local"
}

resource "aws_iam_user_policy" "flink_local_s3" {
  name = "lake-bucket-access"
  user = aws_iam_user.flink_local.name
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Sid      = "ListBucket"
        Effect   = "Allow"
        Action   = ["s3:ListBucket", "s3:GetBucketLocation", "s3:ListBucketMultipartUploads"]
        Resource = aws_s3_bucket.lake.arn
      },
      {
        Sid    = "ReadWriteObjects"
        Effect = "Allow"
        Action = ["s3:GetObject", "s3:PutObject", "s3:DeleteObject",
                  "s3:AbortMultipartUpload", "s3:ListMultipartUploadParts"]
        Resource = "${aws_s3_bucket.lake.arn}/*"
      }
    ]
  })
}

resource "aws_iam_access_key" "flink_local" {
  user = aws_iam_user.flink_local.name
  # Note: the secret is stored in the local terraform.tfstate file. Keep that file private
  # (it is git-ignored). `terraform destroy` deletes the key.
}
