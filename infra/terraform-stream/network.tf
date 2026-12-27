# =============================================================================
# Network: the managed services (MSK, Managed Flink, ElastiCache) only live inside a VPC.
#
#   VPC 10.20.0.0/16
#   ├── 2 public subnets   EC2 machine (producer, Redis writer, dashboard). Internet via the
#   │                      internet gateway, for `pip install` and AWS Systems Manager.
#   └── 2 private subnets  MSK brokers, Flink, Redis. No internet at all.
#
# No NAT gateway on purpose (it costs ~$0.045/hour + data). Flink only needs Kafka (inside the
# VPC) and S3, which it reaches through a free S3 *gateway endpoint*.
# =============================================================================
data "aws_availability_zones" "available" {
  state = "available"
}

locals {
  azs = slice(data.aws_availability_zones.available.names, 0, 2)   # MSK needs brokers in >= 2 AZs
}

resource "aws_vpc" "main" {
  cidr_block           = "10.20.0.0/16"
  enable_dns_support   = true
  enable_dns_hostnames = true      # MSK and ElastiCache hand out DNS names
  tags                 = { Name = "${var.project}-stream" }
}

resource "aws_internet_gateway" "main" {
  vpc_id = aws_vpc.main.id
}

resource "aws_subnet" "public" {
  count                   = 2
  vpc_id                  = aws_vpc.main.id
  cidr_block              = cidrsubnet(aws_vpc.main.cidr_block, 8, count.index)        # 10.20.0.0/24, 10.20.1.0/24
  availability_zone       = local.azs[count.index]
  map_public_ip_on_launch = true
  tags                    = { Name = "${var.project}-public-${count.index}" }
}

resource "aws_subnet" "private" {
  count             = 2
  vpc_id            = aws_vpc.main.id
  cidr_block        = cidrsubnet(aws_vpc.main.cidr_block, 8, 10 + count.index)          # 10.20.10.0/24, 10.20.11.0/24
  availability_zone = local.azs[count.index]
  tags              = { Name = "${var.project}-private-${count.index}" }
}

resource "aws_route_table" "public" {
  vpc_id = aws_vpc.main.id
  route {
    cidr_block = "0.0.0.0/0"
    gateway_id = aws_internet_gateway.main.id
  }
  tags = { Name = "${var.project}-public" }
}

resource "aws_route_table" "private" {
  vpc_id = aws_vpc.main.id      # no default route: private subnets can't reach the internet
  tags   = { Name = "${var.project}-private" }
}

resource "aws_route_table_association" "public" {
  count          = 2
  subnet_id      = aws_subnet.public[count.index].id
  route_table_id = aws_route_table.public.id
}

resource "aws_route_table_association" "private" {
  count          = 2
  subnet_id      = aws_subnet.private[count.index].id
  route_table_id = aws_route_table.private.id
}

# S3 gateway endpoint: traffic to S3 stays inside AWS, from both subnet types. Free.
resource "aws_vpc_endpoint" "s3" {
  vpc_id            = aws_vpc.main.id
  service_name      = "com.amazonaws.${var.region}.s3"
  vpc_endpoint_type = "Gateway"
  route_table_ids   = [aws_route_table.private.id, aws_route_table.public.id]
}

# ----------------------------------------------------------------------------- security groups
# Who may talk to whom. Nothing is reachable from the internet: the EC2 machine has no inbound
# rules either (you connect through AWS Systems Manager, not SSH).
resource "aws_security_group" "ec2" {
  name        = "${var.project}-ec2"
  description = "Producer, Redis writer and dashboard machine"
  vpc_id      = aws_vpc.main.id
  egress {
    from_port   = 0
    to_port     = 0
    protocol    = "-1"
    cidr_blocks = ["0.0.0.0/0"]
  }
}

resource "aws_security_group" "flink" {
  name        = "${var.project}-flink"
  description = "Managed Flink applications"
  vpc_id      = aws_vpc.main.id
  egress {
    from_port   = 0
    to_port     = 0
    protocol    = "-1"
    cidr_blocks = ["0.0.0.0/0"]
  }
}

resource "aws_security_group" "msk" {
  name        = "${var.project}-msk"
  description = "MSK brokers: Kafka plaintext port from Flink and EC2 only"
  vpc_id      = aws_vpc.main.id
  ingress {
    description     = "Kafka (plaintext, inside the VPC)"
    from_port       = 9092
    to_port         = 9092
    protocol        = "tcp"
    security_groups = [aws_security_group.flink.id, aws_security_group.ec2.id]
  }
  egress {
    from_port   = 0
    to_port     = 0
    protocol    = "-1"
    cidr_blocks = ["0.0.0.0/0"]
  }
}

resource "aws_security_group" "redis" {
  name        = "${var.project}-redis"
  description = "ElastiCache Redis: only the EC2 machine"
  vpc_id      = aws_vpc.main.id
  ingress {
    from_port       = 6379
    to_port         = 6379
    protocol        = "tcp"
    security_groups = [aws_security_group.ec2.id]
  }
}
