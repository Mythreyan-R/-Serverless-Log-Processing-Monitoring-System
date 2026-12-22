variable "aws_region" {
  description = "AWS region for log-processing resources."
  type        = string
  default     = "us-east-1"
}

variable "project_name" {
  description = "Prefix for resource naming."
  type        = string
  default     = "ecommerce-log-monitor"
}

variable "environment" {
  description = "Environment label (e.g., local-sim, dev, prod)."
  type        = string
  default     = "local-sim"
}

variable "log_retention_days" {
  description = "CloudWatch log retention in days."
  type        = number
  default     = 14
}

variable "s3_expiration_days" {
  description = "Days before archived S3 log objects expire."
  type        = number
  default     = 30
}

variable "dlq_max_receive_count" {
  description = "Maximum SQS delivery attempts before moving a message to the DLQ."
  type        = number
  default     = 3
}

variable "error_alarm_threshold" {
  description = "Threshold of error events per 5 minutes that triggers the CloudWatch alarm."
  type        = number
  default     = 5
}

variable "cloudwatch_namespace" {
  description = "Custom CloudWatch metric namespace used by the Lambda processor."
  type        = string
  default     = "EcommerceLogMonitor"
}
