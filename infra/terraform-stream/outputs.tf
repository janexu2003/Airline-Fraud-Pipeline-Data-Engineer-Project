output "region" {
  value = var.region
}

output "msk_bootstrap_brokers" {
  value = aws_msk_cluster.kafka.bootstrap_brokers
}

output "redis_host" {
  value = aws_elasticache_cluster.redis.cache_nodes[0].address
}

output "ec2_instance_id" {
  value = aws_instance.app.id
}

output "flink_applications" {
  description = "Started in this order by scripts/aws_stream.sh start."
  value       = [for j in ["step3", "step4", "archive"] : aws_kinesisanalyticsv2_application.job[j].name]
}

output "flink_log_group" {
  value = aws_cloudwatch_log_group.flink.name
}

output "lake_bucket" {
  value = local.lake_bucket
}
