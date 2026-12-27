# =============================================================================
# Step 7a: event-driven FILE ingestion (a second, batch source next to the Kafka stream)
#
#   partner uploads  s3://<lake>/landing/passengers/dt=YYYY-MM-DD/passengers_YYYYMMDD.json
#        │ S3 event notification (ObjectCreated, prefix landing/passengers/, suffix .json)
#        ▼
#   SQS queue  afp-landing-events            (buffer; failed messages -> dead-letter queue)
#        │ read by
#        ▼
#   Glue Crawler  afp-landing-passengers     (S3 EVENT MODE: crawls only the folders named
#        │                                    in the queued events, on an hourly schedule;
#        ▼                                    a run with an empty queue costs nothing)
#   Glue Data Catalog  afp_landing.passengers  (schema inferred, dt partitions added)
#        ▼
#   Athena / dbt (Step 7b)
# =============================================================================

locals {
  landing_prefix = "landing/passengers/"
}

# ----------------------------------------------------------------------------- SQS
# Dead-letter queue: messages that fail to be processed 3 times end up here for inspection,
# instead of being retried forever or silently lost.
resource "aws_sqs_queue" "landing_events_dlq" {
  name                      = "${var.project}-landing-events-dlq"
  message_retention_seconds = 1209600 # 14 days, the maximum
  sqs_managed_sse_enabled   = true
}

resource "aws_sqs_queue" "landing_events" {
  name                       = "${var.project}-landing-events"
  message_retention_seconds  = 345600 # 4 days: the crawler must pick events up within this time
  visibility_timeout_seconds = 300    # while a consumer works on a message, others don't see it
  sqs_managed_sse_enabled    = true
  redrive_policy = jsonencode({
    deadLetterTargetArn = aws_sqs_queue.landing_events_dlq.arn
    maxReceiveCount     = 3
  })
}

# Allow S3 (only from OUR bucket and account) to send messages into the queue.
resource "aws_sqs_queue_policy" "landing_events" {
  queue_url = aws_sqs_queue.landing_events.id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Sid       = "AllowS3BucketNotifications"
      Effect    = "Allow"
      Principal = { Service = "s3.amazonaws.com" }
      Action    = "sqs:SendMessage"
      Resource  = aws_sqs_queue.landing_events.arn
      Condition = {
        ArnEquals    = { "aws:SourceArn" = aws_s3_bucket.lake.arn }
        StringEquals = { "aws:SourceAccount" = data.aws_caller_identity.current.account_id }
      }
    }]
  })
}

# ----------------------------------------------------------------------------- S3 -> SQS
# Note: a bucket has ONE notification configuration. If you later add more notifications
# (e.g. for another landing folder), add them as extra blocks here, not as a new resource.
resource "aws_s3_bucket_notification" "lake" {
  bucket = aws_s3_bucket.lake.id

  queue {
    id            = "landing-passengers"
    queue_arn     = aws_sqs_queue.landing_events.arn
    events        = ["s3:ObjectCreated:*"]
    filter_prefix = local.landing_prefix
    filter_suffix = ".json"
  }

  depends_on = [aws_sqs_queue_policy.landing_events] # S3 tests delivery when the rule is created
}

# ----------------------------------------------------------------------------- IAM role for the crawler
# A ROLE, not a user: the Glue service "assumes" it and gets temporary credentials.
# No access keys exist that could leak.
resource "aws_iam_role" "crawler" {
  name = "${var.project}-glue-crawler"
  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Principal = { Service = "glue.amazonaws.com" } # who may assume this role
      Action    = "sts:AssumeRole"
    }]
  })
}

# AWS-managed base policy for Glue: Data Catalog access, CloudWatch logs, etc.
resource "aws_iam_role_policy_attachment" "crawler_glue_service" {
  role       = aws_iam_role.crawler.name
  policy_arn = "arn:aws:iam::aws:policy/service-role/AWSGlueServiceRole"
}

# What THIS crawler needs on top: read the landing files, consume the queue.
resource "aws_iam_role_policy" "crawler_access" {
  name = "landing-files-and-queue"
  role = aws_iam_role.crawler.id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Sid      = "ListLandingFolder"
        Effect   = "Allow"
        Action   = ["s3:ListBucket"]
        Resource = aws_s3_bucket.lake.arn
      },
      {
        Sid      = "ReadLandingFiles"
        Effect   = "Allow"
        Action   = ["s3:GetObject"]
        Resource = "${aws_s3_bucket.lake.arn}/${local.landing_prefix}*"
      },
      {
        Sid    = "ConsumeS3Events"
        Effect = "Allow"
        Action = ["sqs:ReceiveMessage", "sqs:DeleteMessage", "sqs:DeleteMessageBatch",
                  "sqs:GetQueueUrl", "sqs:GetQueueAttributes", "sqs:SetQueueAttributes",
                  "sqs:ListDeadLetterSourceQueues", "sqs:ListQueueTags", "sqs:PurgeQueue"]
        Resource = [aws_sqs_queue.landing_events.arn, aws_sqs_queue.landing_events_dlq.arn]
      }
    ]
  })
}

# ----------------------------------------------------------------------------- Glue Crawler
resource "aws_glue_crawler" "landing_passengers" {
  name          = "${var.project}-landing-passengers"
  role          = aws_iam_role.crawler.arn
  database_name = aws_glue_catalog_database.layer["landing"].name
  description   = "Catalogs the partner's daily passenger (loyalty) files as afp_landing.passengers"

  # Hourly at :15 (UTC). In event mode an empty queue means no work and no cost,
  # so a frequent schedule only costs money when a file has actually arrived.
  schedule = "cron(15 * * * ? *)"

  s3_target {
    path                = "s3://${aws_s3_bucket.lake.bucket}/${local.landing_prefix}"
    event_queue_arn     = aws_sqs_queue.landing_events.arn
    dlq_event_queue_arn = aws_sqs_queue.landing_events_dlq.arn
  }

  # Event mode: after the first (full) crawl, only crawl folders named in the S3 events.
  recrawl_policy {
    recrawl_behavior = "CRAWL_EVENT_MODE"
  }

  schema_change_policy {
    update_behavior = "UPDATE_IN_DATABASE" # new columns from the partner are added to the table
    delete_behavior = "LOG"                # required for event mode; never drops tables
  }

  configuration = jsonencode({
    Version = 1.0
    CrawlerOutput = {
      Partitions = { AddOrUpdateBehavior = "InheritFromTable" } # new partitions reuse the table schema
      Tables     = { AddOrUpdateBehavior = "MergeNewColumns" }  # schema evolution: add, never remove
    }
  })

  depends_on = [aws_iam_role_policy.crawler_access, aws_iam_role_policy_attachment.crawler_glue_service]
}
