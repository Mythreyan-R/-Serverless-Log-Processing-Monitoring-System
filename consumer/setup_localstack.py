"""Idempotently bootstrap LocalStack S3 buckets, SQS queues (+ DLQ), and CloudWatch logs.

Usage:
    docker compose up -d
    python -m consumer.setup_localstack
"""

from __future__ import annotations

import argparse
import json
import os
from typing import Any


def bootstrap_localstack(
    endpoint_url: str = "http://localhost:4566",
    region: str = "us-east-1",
    raw_bucket: str = "ecommerce-logs-raw",
    processed_bucket: str = "ecommerce-logs-processed",
    queue_name: str = "ecommerce-logs-queue",
    dlq_name: str = "ecommerce-logs-dlq",
    log_group: str = "/aws/lambda/ecommerce-log-processor",
    max_receive_count: int = 3,
) -> dict[str, str]:
    """Create local AWS simulation resources in LocalStack Community."""
    import boto3

    kwargs: dict[str, Any] = {
        "endpoint_url": endpoint_url,
        "region_name": region,
        "aws_access_key_id": os.getenv("AWS_ACCESS_KEY_ID", "test"),
        "aws_secret_access_key": os.getenv("AWS_SECRET_ACCESS_KEY", "test"),
    }

    s3 = boto3.client("s3", **kwargs)
    sqs = boto3.client("sqs", **kwargs)
    logs = boto3.client("logs", **kwargs)

    # S3 buckets
    for bucket in (raw_bucket, processed_bucket):
        if region == "us-east-1":
            s3.create_bucket(Bucket=bucket)
        else:
            s3.create_bucket(
                Bucket=bucket,
                CreateBucketConfiguration={"LocationConstraint": region},
            )

    # Dead-Letter Queue
    dlq_resp = sqs.create_queue(QueueName=dlq_name)
    dlq_url = dlq_resp["QueueUrl"]
    dlq_arn = sqs.get_queue_attributes(QueueUrl=dlq_url, AttributeNames=["QueueArn"])[
        "Attributes"
    ]["QueueArn"]

    # Main queue with redrive policy pointing to DLQ
    redrive_policy = json.dumps(
        {
            "deadLetterTargetArn": dlq_arn,
            "maxReceiveCount": max_receive_count,
        }
    )
    queue_resp = sqs.create_queue(
        QueueName=queue_name,
        Attributes={
            "VisibilityTimeout": "10",
            "RedrivePolicy": redrive_policy,
        },
    )
    queue_url = queue_resp["QueueUrl"]

    # CloudWatch log group (ignore if already created)
    try:
        logs.create_log_group(logGroupName=log_group)
    except logs.exceptions.ResourceAlreadyExistsException:
        pass

    return {
        "raw_bucket": raw_bucket,
        "processed_bucket": processed_bucket,
        "queue_url": queue_url,
        "dlq_url": dlq_url,
        "dlq_arn": dlq_arn,
        "log_group": log_group,
    }


def main() -> int:
    parser = argparse.ArgumentParser(description="Bootstrap LocalStack resources.")
    parser.add_argument(
        "--endpoint-url",
        default=os.getenv("AWS_ENDPOINT_URL", "http://localhost:4566"),
    )
    parser.add_argument("--region", default=os.getenv("AWS_DEFAULT_REGION", "us-east-1"))
    args = parser.parse_args()

    outputs = bootstrap_localstack(endpoint_url=args.endpoint_url, region=args.region)
    print(json.dumps(outputs, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
