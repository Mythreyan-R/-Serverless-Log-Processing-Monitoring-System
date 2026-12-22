"""Local SQS-to-Lambda consumer runner (offline simulation and LocalStack modes).

- ``--mode offline`` simulates an SQS queue with retry counting and Dead-Letter Queue
  (DLQ) redrive in pure Python, invoking ``lambda/handler.py`` with the exact AWS
  SQS event contract and writing S3-structured files under ``local_s3/``.
- ``--mode localstack`` polls a live LocalStack SQS queue, invokes ``lambda_handler``
  against LocalStack S3 & CloudWatch, deletes succeeded messages, and leaves failed
  messages for SQS visibility-timeout retry -> DLQ redrive.
"""

from __future__ import annotations

import argparse
import json
import os
import shutil
import sys
import uuid
from collections import deque
from pathlib import Path
from typing import Any

# Ensure lambda/ directory is importable regardless of working directory.
REPO_ROOT = Path(__file__).resolve().parent.parent
LAMBDA_DIR = REPO_ROOT / "lambda"
if str(LAMBDA_DIR) not in sys.path:
    sys.path.insert(0, str(LAMBDA_DIR))

from consumer.daily_summary import build_daily_summary, write_summary_reports  # noqa: E402
from handler import lambda_handler  # noqa: E402
from storage import LocalFileObjectStore  # noqa: E402


def _extract_event_id(body: str) -> str | None:
    try:
        parsed = json.loads(body)
        if isinstance(parsed, dict) and isinstance(parsed.get("event_id"), str):
            return parsed["event_id"]
    except ValueError:
        return None
    return None


def run_offline(
    messages: list[str],
    storage_root: Path,
    raw_bucket: str = "ecommerce-logs-raw",
    processed_bucket: str = "ecommerce-logs-processed",
    batch_size: int = 10,
    max_receive_count: int = 3,
    clean_storage: bool = False,
) -> dict[str, Any]:
    """Run an offline SQS -> Lambda -> S3/DLQ simulation over ``messages``."""
    if clean_storage and storage_root.exists():
        shutil.rmtree(storage_root)

    store = LocalFileObjectStore(storage_root)
    queue: deque[dict[str, Any]] = deque(
        {
            "messageId": f"msg-{idx:04d}-{uuid.uuid4().hex[:6]}",
            "body": body,
            "receiveCount": 0,
        }
        for idx, body in enumerate(messages, start=1)
    )
    dlq: list[dict[str, Any]] = []
    aggregate_metrics: dict[str, int] = {}
    aggregate_outcomes: dict[str, int] = {
        "processed": 0,
        "duplicate": 0,
        "rejected": 0,
        "failed": 0,
    }

    while queue:
        batch_items: list[dict[str, Any]] = []
        for _ in range(min(batch_size, len(queue))):
            item = queue.popleft()
            item["receiveCount"] += 1
            batch_items.append(item)

        sqs_event = {
            "Records": [
                {
                    "messageId": item["messageId"],
                    "body": item["body"],
                    "attributes": {
                        "ApproximateReceiveCount": str(item["receiveCount"]),
                    },
                    "eventSource": "aws:sqs",
                    "awsRegion": "us-east-1",
                }
                for item in batch_items
            ]
        }

        response = lambda_handler(
            sqs_event,
            None,
            object_store=store,
            raw_bucket=raw_bucket,
            processed_bucket=processed_bucket,
        )

        failed_ids = {entry["itemIdentifier"] for entry in response["batchItemFailures"]}
        for key, value in response["summary"].items():
            aggregate_outcomes[key] = aggregate_outcomes.get(key, 0) + value
        for key, value in response["metrics"].items():
            aggregate_metrics[key] = aggregate_metrics.get(key, 0) + value

        # Re-queue failed messages until max_receive_count, then redrive to DLQ.
        for item in batch_items:
            if item["messageId"] in failed_ids:
                if item["receiveCount"] >= max_receive_count:
                    dlq_entry = {
                        **item,
                        "event_id": _extract_event_id(item["body"]),
                    }
                    dlq.append(dlq_entry)
                    store.put_json(
                        processed_bucket,
                        f"dlq/{item['messageId']}.json",
                        dlq_entry,
                    )
                else:
                    queue.append(item)

    daily_summary = build_daily_summary(
        storage_root=storage_root,
        processed_bucket=processed_bucket,
        dlq_messages=dlq,
        duplicates_skipped=aggregate_outcomes["duplicate"],
        processing_failures=aggregate_outcomes["failed"],
    )

    return {
        "outcomes": aggregate_outcomes,
        "metrics": aggregate_metrics,
        "dlq": dlq,
        "daily_summary": daily_summary,
    }


def run_localstack(
    queue_url: str,
    endpoint_url: str,
    region: str = "us-east-1",
    batch_size: int = 10,
    max_polls: int = 20,
) -> dict[str, Any]:
    """Poll LocalStack SQS, invoke lambda_handler, and respect partial batch failures."""
    import boto3

    os.environ["AWS_ENDPOINT_URL"] = endpoint_url
    sqs = boto3.client(
        "sqs",
        region_name=region,
        endpoint_url=endpoint_url,
        aws_access_key_id=os.getenv("AWS_ACCESS_KEY_ID", "test"),
        aws_secret_access_key=os.getenv("AWS_SECRET_ACCESS_KEY", "test"),
    )

    aggregate_outcomes: dict[str, int] = {
        "processed": 0,
        "duplicate": 0,
        "rejected": 0,
        "failed": 0,
    }
    empty_polls = 0

    for _ in range(max_polls):
        received = sqs.receive_message(
            QueueUrl=queue_url,
            MaxNumberOfMessages=min(batch_size, 10),
            AttributeNames=["ApproximateReceiveCount"],
            WaitTimeSeconds=1,
        )
        messages = received.get("Messages", [])
        if not messages:
            empty_polls += 1
            if empty_polls >= 2:
                break
            continue
        empty_polls = 0

        event = {
            "Records": [
                {
                    "messageId": msg["MessageId"],
                    "body": msg["Body"],
                    "attributes": msg.get("Attributes", {}),
                    "eventSource": "aws:sqs",
                    "awsRegion": region,
                }
                for msg in messages
            ]
        }
        response = lambda_handler(event, None)
        failed_ids = {entry["itemIdentifier"] for entry in response["batchItemFailures"]}

        for key, value in response["summary"].items():
            aggregate_outcomes[key] = aggregate_outcomes.get(key, 0) + value

        # Delete only succeeded messages; failed items remain for retry -> DLQ redrive.
        for msg in messages:
            if msg["MessageId"] not in failed_ids:
                sqs.delete_message(QueueUrl=queue_url, ReceiptHandle=msg["ReceiptHandle"])

    return {"outcomes": aggregate_outcomes}


def load_jsonl(path: Path) -> list[str]:
    lines = path.read_text(encoding="utf-8").splitlines()
    return [line for line in lines if line.strip()]


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Run SQS-to-Lambda log processor locally.")
    parser.add_argument("--mode", choices=("offline", "localstack"), default="offline")
    parser.add_argument(
        "--input",
        type=Path,
        default=Path("samples/sample_events.jsonl"),
        help="Input JSONL file when --mode=offline.",
    )
    parser.add_argument("--storage-root", type=Path, default=Path("local_s3"))
    parser.add_argument("--raw-bucket", default=os.getenv("RAW_BUCKET", "ecommerce-logs-raw"))
    parser.add_argument(
        "--processed-bucket",
        default=os.getenv("PROCESSED_BUCKET", "ecommerce-logs-processed"),
    )
    parser.add_argument("--batch-size", type=int, default=10)
    parser.add_argument("--max-receive-count", type=int, default=3)
    parser.add_argument(
        "--clean", action="store_true", help="Clear storage root before offline run."
    )
    parser.add_argument(
        "--summary-json", type=Path, default=Path("local_output/daily_summary.json")
    )
    parser.add_argument("--summary-md", type=Path, default=Path("local_output/daily_summary.md"))
    parser.add_argument("--queue-url", default=os.getenv("SQS_QUEUE_URL"))
    parser.add_argument(
        "--endpoint-url",
        default=os.getenv("AWS_ENDPOINT_URL", "http://localhost:4566"),
    )
    parser.add_argument("--region", default=os.getenv("AWS_DEFAULT_REGION", "us-east-1"))
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)

    if args.mode == "offline":
        messages = load_jsonl(args.input)
        result = run_offline(
            messages=messages,
            storage_root=args.storage_root,
            raw_bucket=args.raw_bucket,
            processed_bucket=args.processed_bucket,
            batch_size=args.batch_size,
            max_receive_count=args.max_receive_count,
            clean_storage=args.clean,
        )
        write_summary_reports(result["daily_summary"], args.summary_json, args.summary_md)
        print("Offline simulation completed:")
        print(json.dumps(result["outcomes"], indent=2))
        print(f"DLQ count: {len(result['dlq'])}")
        print(f"Summary written to {args.summary_json} and {args.summary_md}")
        return 0

    if not args.queue_url:
        print(
            "Error: --queue-url (or SQS_QUEUE_URL) is required for --mode=localstack.",
            file=sys.stderr,
        )
        return 1

    result = run_localstack(
        queue_url=args.queue_url,
        endpoint_url=args.endpoint_url,
        region=args.region,
        batch_size=args.batch_size,
    )
    print("LocalStack consumer completed:")
    print(json.dumps(result["outcomes"], indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
