locals {
  name_prefix = "${var.project_name}-${var.environment}"
}

data "aws_caller_identity" "current" {}

# -----------------------------------------------------------------------------
# S3 Buckets (raw archive & processed/error/dedup records)
# -----------------------------------------------------------------------------

resource "aws_s3_bucket" "raw_logs" {
  bucket        = "${local.name_prefix}-raw-${data.aws_caller_identity.current.account_id}"
  force_destroy = true
}

resource "aws_s3_bucket_public_access_block" "raw_logs" {
  bucket                  = aws_s3_bucket.raw_logs.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_server_side_encryption_configuration" "raw_logs" {
  bucket = aws_s3_bucket.raw_logs.id

  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm = "AES256"
    }
  }
}

resource "aws_s3_bucket_lifecycle_configuration" "raw_logs" {
  bucket = aws_s3_bucket.raw_logs.id

  rule {
    id     = "expire-old-raw-logs"
    status = "Enabled"

    expiration {
      days = var.s3_expiration_days
    }
  }
}

resource "aws_s3_bucket" "processed_logs" {
  bucket        = "${local.name_prefix}-processed-${data.aws_caller_identity.current.account_id}"
  force_destroy = true
}

resource "aws_s3_bucket_public_access_block" "processed_logs" {
  bucket                  = aws_s3_bucket.processed_logs.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_server_side_encryption_configuration" "processed_logs" {
  bucket = aws_s3_bucket.processed_logs.id

  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm = "AES256"
    }
  }
}

resource "aws_s3_bucket_lifecycle_configuration" "processed_logs" {
  bucket = aws_s3_bucket.processed_logs.id

  rule {
    id     = "expire-old-processed-logs"
    status = "Enabled"

    expiration {
      days = var.s3_expiration_days
    }
  }
}

# -----------------------------------------------------------------------------
# SQS Main Queue + Dead-Letter Queue (DLQ)
# -----------------------------------------------------------------------------

resource "aws_sqs_queue" "dlq" {
  name                      = "${local.name_prefix}-dlq"
  message_retention_seconds = 1209600 # 14 days
  sqs_managed_sse_enabled   = true
}

resource "aws_sqs_queue" "logs" {
  name                       = "${local.name_prefix}-queue"
  visibility_timeout_seconds = 60
  message_retention_seconds  = 345600 # 4 days
  receive_wait_time_seconds  = 10
  sqs_managed_sse_enabled    = true

  redrive_policy = jsonencode({
    deadLetterTargetArn = aws_sqs_queue.dlq.arn
    maxReceiveCount     = var.dlq_max_receive_count
  })
}

# -----------------------------------------------------------------------------
# CloudWatch Log Group
# -----------------------------------------------------------------------------

resource "aws_cloudwatch_log_group" "lambda" {
  name              = "/aws/lambda/${local.name_prefix}-processor"
  retention_in_days = var.log_retention_days
}

# -----------------------------------------------------------------------------
# IAM Role & Least-Privilege Policy for Lambda
# -----------------------------------------------------------------------------

data "aws_iam_policy_document" "lambda_assume_role" {
  statement {
    effect  = "Allow"
    actions = ["sts:AssumeRole"]

    principals {
      type        = "Service"
      identifiers = ["lambda.amazonaws.com"]
    }
  }
}

resource "aws_iam_role" "lambda_exec" {
  name               = "${local.name_prefix}-lambda-role"
  assume_role_policy = data.aws_iam_policy_document.lambda_assume_role.json
}

data "aws_iam_policy_document" "lambda_permissions" {
  statement {
    sid     = "SQSConsume"
    effect  = "Allow"
    actions = [
      "sqs:ReceiveMessage",
      "sqs:DeleteMessage",
      "sqs:GetQueueAttributes",
    ]
    resources = [aws_sqs_queue.logs.arn]
  }

  statement {
    sid     = "S3RawWrite"
    effect  = "Allow"
    actions = [
      "s3:PutObject",
    ]
    resources = ["${aws_s3_bucket.raw_logs.arn}/raw/*"]
  }

  statement {
    sid     = "S3ProcessedReadWrite"
    effect  = "Allow"
    actions = [
      "s3:GetObject",
      "s3:HeadObject",
      "s3:PutObject",
    ]
    resources = [
      "${aws_s3_bucket.processed_logs.arn}/processed/*",
      "${aws_s3_bucket.processed_logs.arn}/errors/*",
      "${aws_s3_bucket.processed_logs.arn}/rejected/*",
      "${aws_s3_bucket.processed_logs.arn}/dedup/*",
    ]
  }

  statement {
    sid     = "CloudWatchLogs"
    effect  = "Allow"
    actions = [
      "logs:CreateLogStream",
      "logs:PutLogEvents",
    ]
    resources = ["${aws_cloudwatch_log_group.lambda.arn}:*"]
  }

  statement {
    sid       = "CloudWatchMetrics"
    effect    = "Allow"
    actions   = ["cloudwatch:PutMetricData"]
    resources = ["*"]

    condition {
      test     = "StringEquals"
      variable = "cloudwatch:namespace"
      values   = [var.cloudwatch_namespace]
    }
  }
}

resource "aws_iam_role_policy" "lambda_permissions" {
  name   = "${local.name_prefix}-lambda-policy"
  role   = aws_iam_role.lambda_exec.id
  policy = data.aws_iam_policy_document.lambda_permissions.json
}

# -----------------------------------------------------------------------------
# Lambda Function & SQS Event Source Mapping
# -----------------------------------------------------------------------------

data "archive_file" "lambda_zip" {
  type        = "zip"
  source_dir  = "${path.module}/../lambda"
  output_path = "${path.module}/build/log_processor.zip"
  excludes    = ["__pycache__", "*.pyc"]
}

resource "aws_lambda_function" "processor" {
  function_name    = "${local.name_prefix}-processor"
  role             = aws_iam_role.lambda_exec.arn
  runtime          = "python3.12"
  handler          = "handler.lambda_handler"
  filename         = data.archive_file.lambda_zip.output_path
  source_code_hash = data.archive_file.lambda_zip.output_base64sha256
  timeout          = 30
  memory_size      = 256

  environment {
    variables = {
      RAW_BUCKET           = aws_s3_bucket.raw_logs.id
      PROCESSED_BUCKET     = aws_s3_bucket.processed_logs.id
      CLOUDWATCH_NAMESPACE = var.cloudwatch_namespace
      LOG_LEVEL            = "INFO"
    }
  }

  depends_on = [
    aws_cloudwatch_log_group.lambda,
    aws_iam_role_policy.lambda_permissions,
  ]
}

resource "aws_lambda_event_source_mapping" "sqs_trigger" {
  event_source_arn        = aws_sqs_queue.logs.arn
  function_name           = aws_lambda_function.processor.arn
  batch_size              = 10
  function_response_types = ["ReportBatchItemFailures"]
}

# -----------------------------------------------------------------------------
# CloudWatch Metric Alarms & Operations Dashboard
# -----------------------------------------------------------------------------

resource "aws_cloudwatch_metric_alarm" "high_error_events" {
  alarm_name          = "${local.name_prefix}-high-error-events"
  alarm_description   = "Triggered when ERROR/CRITICAL log events exceed the threshold in 5 minutes."
  namespace           = var.cloudwatch_namespace
  metric_name         = "ErrorEvents"
  statistic           = "Sum"
  period              = 300
  evaluation_periods  = 1
  threshold           = var.error_alarm_threshold
  comparison_operator = "GreaterThanOrEqualToThreshold"
  treat_missing_data  = "notBreaching"
}

resource "aws_cloudwatch_metric_alarm" "processing_failures" {
  alarm_name          = "${local.name_prefix}-processing-failures"
  alarm_description   = "Triggered when the Lambda processor reports any failed record."
  namespace           = var.cloudwatch_namespace
  metric_name         = "ProcessingFailures"
  statistic           = "Sum"
  period              = 300
  evaluation_periods  = 1
  threshold           = 1
  comparison_operator = "GreaterThanOrEqualToThreshold"
  treat_missing_data  = "notBreaching"
}

resource "aws_cloudwatch_metric_alarm" "dlq_non_empty" {
  alarm_name          = "${local.name_prefix}-dlq-messages-visible"
  alarm_description   = "Triggered when one or more messages land in the Dead-Letter Queue."
  namespace           = "AWS/SQS"
  metric_name         = "ApproximateNumberOfMessagesVisible"
  statistic           = "Maximum"
  period              = 300
  evaluation_periods  = 1
  threshold           = 1
  comparison_operator = "GreaterThanOrEqualToThreshold"
  treat_missing_data  = "notBreaching"

  dimensions = {
    QueueName = aws_sqs_queue.dlq.name
  }
}

resource "aws_cloudwatch_dashboard" "ops" {
  dashboard_name = "${local.name_prefix}-dashboard"

  dashboard_body = jsonencode({
    widgets = [
      {
        type       = "metric"
        x          = 0
        y          = 0
        width      = 12
        height     = 6
        properties = {
          title   = "Log Processing Volume"
          region  = var.aws_region
          stat    = "Sum"
          period  = 300
          metrics = [
            [var.cloudwatch_namespace, "EventsReceived"],
            [var.cloudwatch_namespace, "EventsProcessed"],
            [var.cloudwatch_namespace, "DuplicateEvents"],
          ]
        }
      },
      {
        type       = "metric"
        x          = 12
        y          = 0
        width      = 12
        height     = 6
        properties = {
          title   = "Errors, Malformed & Failures"
          region  = var.aws_region
          stat    = "Sum"
          period  = 300
          metrics = [
            [var.cloudwatch_namespace, "WarningEvents"],
            [var.cloudwatch_namespace, "ErrorEvents"],
            [var.cloudwatch_namespace, "MalformedEvents"],
            [var.cloudwatch_namespace, "ProcessingFailures"],
          ]
        }
      },
      {
        type       = "metric"
        x          = 0
        y          = 6
        width      = 12
        height     = 6
        properties = {
          title   = "SQS Queue & DLQ Depth"
          region  = var.aws_region
          stat    = "Maximum"
          period  = 300
          metrics = [
            ["AWS/SQS", "ApproximateNumberOfMessagesVisible", "QueueName", aws_sqs_queue.logs.name],
            ["AWS/SQS", "ApproximateNumberOfMessagesVisible", "QueueName", aws_sqs_queue.dlq.name],
          ]
        }
      },
    ]
  })
}
