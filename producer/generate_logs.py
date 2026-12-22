"""Generate structured e-commerce JSON log events for testing and demos.

Supports writing events to a JSONL file, stdout, or an SQS queue (e.g., LocalStack)
with optional raw-log archiving to S3. Can also inject malformed JSON, missing
fields, duplicate event IDs, and transient failure markers to exercise resilience.
"""

from __future__ import annotations

import argparse
import json
import os
import random
import sys
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

SERVICES = (
    "auth-service",
    "order-service",
    "payment-service",
    "inventory-service",
    "shipping-service",
)

EVENT_TEMPLATES: dict[str, list[tuple[str, str]]] = {
    "INFO": [
        ("auth-service", "User signed in successfully"),
        ("auth-service", "Session token refreshed"),
        ("order-service", "Order placed successfully"),
        ("order-service", "Order confirmation email queued"),
        ("payment-service", "Payment authorized successfully"),
        ("inventory-service", "Stock reserved for order"),
        ("shipping-service", "Shipping label generated"),
    ],
    "WARNING": [
        ("auth-service", "Multiple failed login attempts detected"),
        ("inventory-service", "Low stock threshold reached for SKU-402"),
        ("payment-service", "Payment gateway latency elevated above 1500ms"),
        ("order-service", "Rate limit warning for checkout endpoint"),
        ("shipping-service", "Carrier API slow response; retrying request"),
    ],
    "ERROR": [
        ("payment-service", "Payment timeout while charging card"),
        ("payment-service", "Payment declined: upstream gateway error"),
        ("order-service", "Database connection timeout saving order"),
        ("auth-service", "Authentication token validation failed"),
        ("inventory-service", "Database deadlock while updating stock count"),
        ("shipping-service", "Carrier validation failed for postal code"),
    ],
    "CRITICAL": [
        ("payment-service", "Payment processor outage: all charges failing"),
        ("order-service", "Database primary unavailable for order writes"),
    ],
}


def build_event(
    severity: str | None = None,
    service: str | None = None,
    timestamp: datetime | None = None,
    rng: random.Random | None = None,
    event_id: str | None = None,
    simulate_transient_error: bool = False,
) -> dict[str, Any]:
    """Create a single valid e-commerce log event matching samples/log_schema.json."""
    chooser = rng or random
    if severity is None:
        severity = chooser.choices(
            population=["INFO", "WARNING", "ERROR", "CRITICAL"],
            weights=[0.55, 0.20, 0.20, 0.05],
            k=1,
        )[0]

    candidates = EVENT_TEMPLATES[severity]
    if service is not None:
        filtered = [item for item in candidates if item[0] == service]
        selected_service, message = (
            chooser.choice(filtered) if filtered else (service, f"{severity} event in {service}")
        )
    else:
        selected_service, message = chooser.choice(candidates)

    ts = timestamp or datetime.now(timezone.utc)
    if ts.tzinfo is None:
        ts = ts.replace(tzinfo=timezone.utc)

    event: dict[str, Any] = {
        "event_id": event_id or f"evt-{uuid.uuid4().hex[:12]}",
        "timestamp": ts.isoformat().replace("+00:00", "Z"),
        "service": selected_service,
        "severity": severity,
        "message": message,
        "user_id": f"usr-{chooser.randint(1000, 9999)}",
        "trace_id": f"trc-{uuid.uuid4().hex[:8]}",
    }

    if selected_service in ("order-service", "payment-service", "shipping-service"):
        event["order_id"] = f"ord-{chooser.randint(10000, 99999)}"

    metadata: dict[str, Any] = {
        "region": "us-east-1",
        "env": "local-sim",
    }
    if simulate_transient_error:
        metadata["simulate_transient_error"] = True
    event["metadata"] = metadata

    return event


def generate_batch(
    count: int = 20,
    seed: int | None = 42,
    base_time: datetime | None = None,
    include_anomalies: bool = False,
) -> list[str]:
    """Generate a list of raw JSON strings representing SQS message bodies.

    When ``include_anomalies`` is True, appends:
    - 1 malformed JSON payload
    - 1 JSON event missing required fields
    - 1 duplicate event reusing an earlier ``event_id``
    - 1 transient-failure event to exercise SQS retry & DLQ handling
    """
    rng = random.Random(seed)
    start = base_time or datetime(2026, 12, 22, 10, 0, 0, tzinfo=timezone.utc)
    raw_messages: list[str] = []
    first_event: dict[str, Any] | None = None

    for idx in range(count):
        ts = start + timedelta(seconds=idx * 17)
        event = build_event(timestamp=ts, rng=rng)
        if first_event is None:
            first_event = event
        raw_messages.append(json.dumps(event))

    if include_anomalies:
        # Malformed JSON string
        raw_messages.append('{"event_id": "evt-bad-json", "service": "order-service", ')
        # Valid JSON missing required fields (no timestamp, no severity, no message)
        raw_messages.append(
            json.dumps({"event_id": "evt-missing-fields", "service": "auth-service"})
        )
        # Duplicate event reusing the first event's ID
        if first_event is not None:
            duplicate = dict(first_event)
            duplicate["message"] = f"{first_event['message']} (redelivered duplicate)"
            raw_messages.append(json.dumps(duplicate))
        # Transient error event to demonstrate retry exhaustion -> DLQ
        transient = build_event(
            severity="ERROR",
            service="payment-service",
            timestamp=start + timedelta(seconds=(count + 1) * 17),
            rng=rng,
            event_id="evt-transient-retry",
            simulate_transient_error=True,
        )
        raw_messages.append(json.dumps(transient))

    return raw_messages


def write_jsonl(messages: list[str], output_path: Path) -> None:
    """Write raw message strings one per line to ``output_path``."""
    output_path.parent.mkdir(parents=True, exist_ok=True)
    with output_path.open("w", encoding="utf-8") as handle:
        for message in messages:
            handle.write(f"{message}\n")


def publish_to_sqs(
    messages: list[str],
    queue_url: str,
    raw_bucket: str | None = None,
    endpoint_url: str | None = None,
    region: str = "us-east-1",
) -> int:
    """Send messages to SQS and optionally archive raw JSON payloads to S3."""
    import boto3  # Imported lazily so offline generation needs zero external deps.

    client_kwargs: dict[str, Any] = {"region_name": region}
    if endpoint_url:
        client_kwargs["endpoint_url"] = endpoint_url
        client_kwargs.setdefault("aws_access_key_id", os.getenv("AWS_ACCESS_KEY_ID", "test"))
        client_kwargs.setdefault(
            "aws_secret_access_key", os.getenv("AWS_SECRET_ACCESS_KEY", "test")
        )

    sqs = boto3.client("sqs", **client_kwargs)
    s3 = boto3.client("s3", **client_kwargs) if raw_bucket else None

    for idx, body in enumerate(messages):
        sqs.send_message(QueueUrl=queue_url, MessageBody=body)
        if s3 and raw_bucket:
            key = _raw_archive_key(body, idx)
            s3.put_object(
                Bucket=raw_bucket,
                Key=key,
                Body=body.encode("utf-8"),
                ContentType="application/json",
            )
    return len(messages)


def _raw_archive_key(body: str, fallback_idx: int) -> str:
    """Compute an S3 key for raw incoming logs organized by date and service."""
    now = datetime.now(timezone.utc)
    try:
        parsed = json.loads(body)
        is_dict = isinstance(parsed, dict)
        service = parsed.get("service", "unknown") if is_dict else "unknown"
        fallback_id = f"raw-{fallback_idx}"
        event_id = parsed.get("event_id", fallback_id) if is_dict else fallback_id
        ts_raw = parsed.get("timestamp") if isinstance(parsed, dict) else None
        if isinstance(ts_raw, str):
            dt = datetime.fromisoformat(ts_raw.replace("Z", "+00:00"))
        else:
            dt = now
    except ValueError:
        service = "malformed"
        event_id = f"malformed-{fallback_idx}"
        dt = now
    return f"raw/{dt:%Y/%m/%d}/{service}/{event_id}.json"


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Generate e-commerce JSON log events.")
    parser.add_argument("--count", type=int, default=20, help="Number of valid events to generate.")
    parser.add_argument("--seed", type=int, default=42, help="Random seed for reproducibility.")
    parser.add_argument(
        "--include-anomalies",
        action="store_true",
        help="Append malformed JSON, missing fields, duplicate ID, and transient-error events.",
    )
    parser.add_argument(
        "--mode",
        choices=("stdout", "file", "sqs"),
        default="file",
        help="Output destination for generated log events.",
    )
    parser.add_argument(
        "--output",
        type=Path,
        default=Path("samples/sample_events.jsonl"),
        help="Destination JSONL path when --mode=file.",
    )
    parser.add_argument("--queue-url", default=os.getenv("SQS_QUEUE_URL"), help="SQS queue URL.")
    parser.add_argument(
        "--raw-bucket", default=os.getenv("RAW_BUCKET"), help="Optional S3 raw bucket."
    )
    parser.add_argument(
        "--endpoint-url",
        default=os.getenv("AWS_ENDPOINT_URL"),
        help="Optional AWS endpoint URL (e.g., http://localhost:4566 for LocalStack).",
    )
    parser.add_argument("--region", default=os.getenv("AWS_DEFAULT_REGION", "us-east-1"))
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    messages = generate_batch(
        count=args.count,
        seed=args.seed,
        include_anomalies=args.include_anomalies,
    )

    if args.mode == "stdout":
        for message in messages:
            print(message)
        return 0

    if args.mode == "file":
        write_jsonl(messages, args.output)
        print(f"Wrote {len(messages)} log events to {args.output}")
        return 0

    if not args.queue_url:
        print("Error: --queue-url (or SQS_QUEUE_URL) is required when --mode=sqs.", file=sys.stderr)
        return 1

    sent = publish_to_sqs(
        messages=messages,
        queue_url=args.queue_url,
        raw_bucket=args.raw_bucket,
        endpoint_url=args.endpoint_url,
        region=args.region,
    )
    print(f"Published {sent} log events to SQS queue {args.queue_url}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
