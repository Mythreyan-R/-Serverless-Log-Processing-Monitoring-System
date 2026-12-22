"""AWS Lambda handler for processing SQS-buffered e-commerce log events.

Responsibilities:
- Parse and validate each SQS record against the JSON log schema.
- Protect against duplicate events using S3-backed (or pluggable) idempotency keys.
- Archive raw logs and write processed/error/rejected records organized by date & service.
- Categorize errors and emit CloudWatch metrics + structured logs.
- Report transient failures via ``batchItemFailures`` so SQS retries and redrives to a DLQ.
"""

from __future__ import annotations

import json
import logging
import os
from datetime import datetime, timezone
from typing import Any

from metrics import MetricsEmitter
from storage import ObjectStore, S3ObjectStore
from validator import ValidationError, parse_and_validate

logger = logging.getLogger("log_processor")
if not logger.handlers:
    logging.basicConfig(
        level=os.getenv("LOG_LEVEL", "INFO"),
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )


class TransientProcessingError(RuntimeError):
    """Raised when an event hits a retryable downstream failure."""


def _build_default_clients() -> tuple[ObjectStore, Any | None]:
    """Create boto3 S3 and CloudWatch clients using environment configuration."""
    import boto3

    kwargs: dict[str, Any] = {
        "region_name": os.getenv("AWS_DEFAULT_REGION", "us-east-1"),
    }
    endpoint_url = os.getenv("AWS_ENDPOINT_URL")
    if endpoint_url:
        kwargs["endpoint_url"] = endpoint_url
        kwargs.setdefault("aws_access_key_id", os.getenv("AWS_ACCESS_KEY_ID", "test"))
        kwargs.setdefault("aws_secret_access_key", os.getenv("AWS_SECRET_ACCESS_KEY", "test"))

    s3_client = boto3.client("s3", **kwargs)
    cw_client = boto3.client("cloudwatch", **kwargs)
    return S3ObjectStore(s3_client), cw_client


def _utc_today_prefix() -> str:
    return datetime.now(timezone.utc).strftime("%Y/%m/%d")


def _process_single_record(
    record: dict[str, Any],
    store: ObjectStore,
    raw_bucket: str,
    processed_bucket: str,
    metrics: MetricsEmitter,
) -> str:
    """Process one SQS record. Returns its disposition status."""
    message_id = str(record.get("messageId", "unknown"))
    body = record.get("body", "")
    attributes = record.get("attributes") or {}
    receive_count = int(attributes.get("ApproximateReceiveCount", 1))

    metrics.increment("EventsReceived")

    # 1. Validate schema & parse fields
    try:
        parsed = parse_and_validate(body)
    except ValidationError as exc:
        metrics.increment("MalformedEvents")
        rejected_record = {
            "status": "rejected",
            "reason": exc.reason,
            "error": str(exc),
            "message_id": message_id,
            "receive_count": receive_count,
            "raw_body": body,
            "rejected_at": datetime.now(timezone.utc).isoformat().replace("+00:00", "Z"),
        }
        rejected_key = f"rejected/{_utc_today_prefix()}/{message_id}.json"
        store.put_json(processed_bucket, rejected_key, rejected_record)
        logger.warning(
            "event_rejected %s",
            json.dumps({"message_id": message_id, "reason": exc.reason, "error": str(exc)}),
        )
        return "rejected"

    # 2. Simulate retryable transient error if flagged in metadata
    metadata = parsed.payload.get("metadata")
    if isinstance(metadata, dict) and metadata.get("simulate_transient_error"):
        raise TransientProcessingError(
            f"Simulated downstream timeout for event_id={parsed.event_id} (attempt {receive_count})"
        )

    # 3. Duplicate-event protection (idempotency marker in processed bucket)
    dedup_key = f"dedup/{parsed.event_id}.json"
    if store.exists(processed_bucket, dedup_key):
        metrics.increment("DuplicateEvents")
        logger.info(
            "event_duplicate_skipped %s",
            json.dumps({"event_id": parsed.event_id, "message_id": message_id}),
        )
        return "duplicate"

    # 4. Archive raw event organized by date and service
    raw_key = f"raw/{parsed.event_date}/{parsed.service}/{parsed.event_id}.json"
    store.put_json(raw_bucket, raw_key, parsed.payload)

    # 5. Build and persist processed record
    processed_at = datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")
    processed_record: dict[str, Any] = {
        **parsed.payload,
        "status": "processed",
        "is_error": parsed.is_error,
        "is_warning": parsed.is_warning,
        "error_category": parsed.error_category,
        "message_id": message_id,
        "receive_count": receive_count,
        "raw_key": raw_key,
        "processed_at": processed_at,
    }

    processed_key = f"processed/{parsed.event_date}/{parsed.service}/{parsed.event_id}.json"
    store.put_json(processed_bucket, processed_key, processed_record)

    # Write error index object for fast daily alerting/inspection
    if parsed.is_error:
        error_key = f"errors/{parsed.event_date}/{parsed.service}/{parsed.event_id}.json"
        store.put_json(processed_bucket, error_key, processed_record)
        metrics.increment("ErrorEvents")
    elif parsed.is_warning:
        metrics.increment("WarningEvents")

    # Record idempotency marker only after successful writes
    store.put_json(
        processed_bucket,
        dedup_key,
        {
            "event_id": parsed.event_id,
            "processed_key": processed_key,
            "recorded_at": processed_at,
        },
    )

    metrics.increment("EventsProcessed")
    logger.info(
        "event_processed %s",
        json.dumps(
            {
                "event_id": parsed.event_id,
                "service": parsed.service,
                "severity": parsed.severity,
                "error_category": parsed.error_category,
                "processed_key": processed_key,
            }
        ),
    )
    return "processed"


def lambda_handler(
    event: dict[str, Any],
    context: Any | None = None,
    *,
    object_store: ObjectStore | None = None,
    cloudwatch_client: Any | None = None,
    raw_bucket: str | None = None,
    processed_bucket: str | None = None,
    metric_namespace: str | None = None,
) -> dict[str, Any]:
    """Process an SQS batch event and return partial batch failures.

    Compatible with AWS Lambda SQS event source mapping configured with
    ``ReportBatchItemFailures``. Extra keyword arguments allow dependency
    injection during unit testing and local offline simulation.
    """
    records = event.get("Records", []) if isinstance(event, dict) else []
    target_raw_bucket = raw_bucket or os.getenv("RAW_BUCKET", "ecommerce-logs-raw")
    target_processed_bucket = processed_bucket or os.getenv(
        "PROCESSED_BUCKET", "ecommerce-logs-processed"
    )
    namespace = metric_namespace or os.getenv("CLOUDWATCH_NAMESPACE", "EcommerceLogMonitor")

    store = object_store
    cw = cloudwatch_client
    if store is None:
        store, default_cw = _build_default_clients()
        if cw is None:
            cw = default_cw

    metrics = MetricsEmitter(namespace=namespace, cloudwatch_client=cw)
    batch_item_failures: list[dict[str, str]] = []
    outcomes: dict[str, int] = {"processed": 0, "duplicate": 0, "rejected": 0, "failed": 0}

    for record in records:
        message_id = str(record.get("messageId", "unknown"))
        try:
            disposition = _process_single_record(
                record=record,
                store=store,
                raw_bucket=target_raw_bucket,
                processed_bucket=target_processed_bucket,
                metrics=metrics,
            )
            outcomes[disposition] = outcomes.get(disposition, 0) + 1
        except Exception as exc:  # noqa: BLE001 — isolate per-record failures for retry/DLQ
            metrics.increment("ProcessingFailures")
            outcomes["failed"] += 1
            batch_item_failures.append({"itemIdentifier": message_id})
            logger.error(
                "event_processing_failed %s",
                json.dumps({"message_id": message_id, "error": str(exc)}),
            )

    metric_snapshot = metrics.flush()

    return {
        "batchItemFailures": batch_item_failures,
        "summary": outcomes,
        "metrics": metric_snapshot,
    }
