output "raw_bucket_name" {
  description = "S3 bucket storing raw incoming log events."
  value       = aws_s3_bucket.raw_logs.id
}

output "processed_bucket_name" {
  description = "S3 bucket storing processed, error, rejected, and dedup records."
  value       = aws_s3_bucket.processed_logs.id
}

output "sqs_queue_url" {
  description = "URL of the primary SQS log ingestion queue."
  value       = aws_sqs_queue.logs.url
}

output "sqs_dlq_url" {
  description = "URL of the Dead-Letter Queue for failed log messages."
  value       = aws_sqs_queue.dlq.url
}

output "lambda_function_arn" {
  description = "ARN of the log processor Lambda function."
  value       = aws_lambda_function.processor.arn
}

output "cloudwatch_log_group" {
  description = "CloudWatch Log Group capturing structured processor logs."
  value       = aws_cloudwatch_log_group.lambda.name
}

output "cloudwatch_dashboard_name" {
  description = "CloudWatch Dashboard name for monitoring log volume and failures."
  value       = aws_cloudwatch_dashboard.ops.dashboard_name
}
