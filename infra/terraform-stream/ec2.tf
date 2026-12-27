# =============================================================================
# ElastiCache (Redis) + one small EC2 machine for the Python parts.
#
# Why ElastiCache and not MemoryDB: Redis here is a *cache* of results that can be rebuilt
# from Kafka at any time. MemoryDB is a durable primary database (and costs more). A cache is
# the right tool.
#
# The EC2 machine runs what ran in your terminals locally:
#   afp-redis-writer  Kafka -> Redis            (systemd service, starts at boot)
#   afp-dashboard     Streamlit on port 8501    (systemd service, only reachable through SSM)
#   afp-producer      booking events -> Kafka   (started by `aws_stream.sh start`, after Flink)
# It has no SSH key and no open inbound port: you connect with AWS Systems Manager.
# =============================================================================
resource "aws_elasticache_subnet_group" "redis" {
  name       = "${var.project}-redis"
  subnet_ids = aws_subnet.private[*].id
}

resource "aws_elasticache_cluster" "redis" {
  cluster_id           = "${var.project}-redis"
  engine               = "redis"
  engine_version       = "7.1"
  node_type            = "cache.t4g.micro"
  num_cache_nodes      = 1
  port                 = 6379
  parameter_group_name = "default.redis7"
  subnet_group_name    = aws_elasticache_subnet_group.redis.name
  security_group_ids   = [aws_security_group.redis.id]
}

# ----------------------------------------------------------------------------- code package
resource "aws_s3_object" "ec2_app" {
  bucket = local.lake_bucket
  key    = "artifacts/ec2-app-${filemd5(var.ec2_app_zip)}.zip"
  source = var.ec2_app_zip
}

# ----------------------------------------------------------------------------- IAM
resource "aws_iam_role" "ec2" {
  name = "${var.project}-stream-ec2"
  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Principal = { Service = "ec2.amazonaws.com" }
      Action    = "sts:AssumeRole"
    }]
  })
}

# Lets you open a shell / port-forward through Systems Manager instead of SSH.
resource "aws_iam_role_policy_attachment" "ssm" {
  role       = aws_iam_role.ec2.name
  policy_arn = "arn:aws:iam::aws:policy/AmazonSSMManagedInstanceCore"
}

resource "aws_iam_role_policy" "ec2_code" {
  name = "read-app-package"
  role = aws_iam_role.ec2.id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect   = "Allow"
      Action   = ["s3:GetObject"]
      Resource = "${data.aws_s3_bucket.lake.arn}/artifacts/*"
    }]
  })
}

resource "aws_iam_instance_profile" "ec2" {
  name = "${var.project}-stream-ec2"
  role = aws_iam_role.ec2.name
}

# ----------------------------------------------------------------------------- the machine
data "aws_ssm_parameter" "al2023" {
  name = "/aws/service/ami-amazon-linux-latest/al2023-ami-kernel-default-x86_64"
}

resource "aws_instance" "app" {
  ami                    = data.aws_ssm_parameter.al2023.value
  instance_type          = "t3.small"
  subnet_id              = aws_subnet.public[0].id
  vpc_security_group_ids = [aws_security_group.ec2.id]
  iam_instance_profile   = aws_iam_instance_profile.ec2.name

  metadata_options {
    http_tokens = "required"     # IMDSv2 only
  }

  user_data = templatefile("${path.module}/ec2_user_data.sh.tftpl", {
    app_package     = "s3://${local.lake_bucket}/${aws_s3_object.ec2_app.key}"
    kafka_bootstrap = aws_msk_cluster.kafka.bootstrap_brokers
    redis_host      = aws_elasticache_cluster.redis.cache_nodes[0].address
    producer_rate   = var.producer_rate
    region          = var.region
  })
  user_data_replace_on_change = true     # new code package = new machine with the new code

  tags = { Name = "${var.project}-stream-app" }
}
