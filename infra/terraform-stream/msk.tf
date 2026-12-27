# =============================================================================
# Amazon MSK: the managed replacement for the Kafka container.
# Smallest setup: 2 brokers (one per AZ), kafka.t3.small, 10 GB disk each.
#
# Clients connect without authentication over plaintext on port 9092. That's acceptable only
# because the brokers sit in private subnets and the security group admits just Flink and the
# EC2 machine. In production you'd use IAM authentication + TLS (port 9098).
# =============================================================================
resource "aws_msk_configuration" "kafka" {
  name = "${var.project}-kafka"

  server_properties = <<-PROPS
    auto.create.topics.enable=false
    default.replication.factor=2
    min.insync.replicas=1
    num.partitions=3
  PROPS
}

resource "aws_msk_cluster" "kafka" {
  cluster_name           = "${var.project}-kafka"
  kafka_version          = var.kafka_version
  number_of_broker_nodes = 2

  broker_node_group_info {
    instance_type   = "kafka.t3.small"
    client_subnets  = aws_subnet.private[*].id
    security_groups = [aws_security_group.msk.id]
    storage_info {
      ebs_storage_info {
        volume_size = 10
      }
    }
  }

  client_authentication {
    unauthenticated = true
  }

  encryption_info {
    encryption_in_transit {
      client_broker = "TLS_PLAINTEXT"   # allow plaintext (9092) as well as TLS (9094)
      in_cluster    = true
    }
  }

  configuration_info {
    arn      = aws_msk_configuration.kafka.arn
    revision = aws_msk_configuration.kafka.latest_revision
  }
}
