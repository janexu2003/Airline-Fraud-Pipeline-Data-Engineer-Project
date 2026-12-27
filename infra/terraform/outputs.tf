output "lake_bucket" {
  description = "S3 bucket of the data lake"
  value       = aws_s3_bucket.lake.bucket
}

output "region" {
  value = var.region
}

output "glue_databases" {
  value = [for db in aws_glue_catalog_database.layer : db.name]
}

output "athena_workgroup" {
  value = aws_athena_workgroup.lake.name
}

output "flink_access_key_id" {
  value = aws_iam_access_key.flink_local.id
}

output "flink_secret_access_key" {
  value     = aws_iam_access_key.flink_local.secret
  sensitive = true # hidden in normal output; scripts/write_env.sh reads it with `terraform output -raw`
}

# ----------------------------------------------------------------------------- Step 7a
output "landing_path" {
  description = "Where the partner uploads passenger files"
  value       = "s3://${aws_s3_bucket.lake.bucket}/${local.landing_prefix}"
}

output "landing_queue_url" {
  value = aws_sqs_queue.landing_events.url
}

output "landing_crawler" {
  value = aws_glue_crawler.landing_passengers.name
}
