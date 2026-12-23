"""Unit tests for validation, Lambda handler, idempotency, retries, and metrics."""

from __future__ import annotations

import json
from typing import Any

import pytest

from handler import lambda_handler
from storage import InMemoryObjectStore
from validator import ValidationError, categorize_error, parse_and_validate


class FakeCloudWatchClient:
    """Minimal CloudWatch stub capturing put_metric_data calls."""

    def __init__(self) -> None:
        self.calls: list[dict[str, Any]] = []

    def put_metric_data(self, **kwargs: Any) -> None:
        self.calls.append(kwargs)


def _sqs_event(bodies: list[str], receive_count: int = 1) -> dict[str, Any]:
    return {
        "Records": [
            {
                "messageId": f"msg-{idx}",
                "body": body,
                "attributes": {"ApproximateReceiveCount": str(receive_count)},
            }
            for idx, body in enumerate(bodies, start=1)
        ]
    }


def _valid_event(**overrides: Any) -> dict[str, Any]:
    event: dict[str, Any] = {
        "event_id": "evt-001",
        "timestamp": "2026-12-22T10:15:00Z",
        "service": "payment-service",
        "severity": "ERROR",
        "message": "Payment timeout while charging card",
        "order_id": "ord-1001",
    }
    event.update(overrides)
    return event


@pytest.mark.parametrize(
    ("message", "expected"),
    [
        ("Payment timeout reaching gateway", "timeout"),
        ("Database deadlock detected", "database"),
        ("Invalid authentication token", "auth"),
        ("Card charge declined by processor", "payment"),
        ("Rate limit exceeded", "rate_limit"),
        ("Postal code validation failed", "validation"),
        ("Unexpected internal state", "general"),
    ],
)
def test_categorize_error(message: str, expected: str) -> None:
    assert categorize_error(message) == expected


@pytest.mark.parametrize(
    ("raw_body", "expected_reason"),
    [
        ("{bad json", "malformed_json"),
        ('["not", "an", "object"]', "not_object"),
        (json.dumps({"event_id": "e1", "service": "auth-service"}), "missing_fields"),
        (
            json.dumps(_valid_event(severity="VERBOSE")),
            "invalid_severity",
        ),
        (
            json.dumps(_valid_event(timestamp="not-a-timestamp")),
            "invalid_timestamp",
        ),
    ],
)
def test_parse_and_validate_rejects_invalid_inputs(raw_body: str, expected_reason: str) -> None:
    with pytest.raises(ValidationError) as exc_info:
        parse_and_validate(raw_body)
    assert exc_info.value.reason == expected_reason


def test_handler_processes_info_warning_error_and_writes_by_date_service() -> None:
    store = InMemoryObjectStore()
    cw = FakeCloudWatchClient()
    events = [
        json.dumps(
            _valid_event(
                event_id="e-info",
                service="auth-service",
                severity="INFO",
                message="User signed in",
            )
        ),
        json.dumps(
            _valid_event(
                event_id="e-warn",
                service="inventory-service",
                severity="WARNING",
                message="Low stock",
            )
        ),
        json.dumps(_valid_event(event_id="e-err", service="payment-service", severity="ERROR")),
        json.dumps(
            _valid_event(
                event_id="e-crit",
                service="order-service",
                severity="CRITICAL",
                message="Database primary unavailable",
            )
        ),
    ]

    result = lambda_handler(
        _sqs_event(events),
        None,
        object_store=store,
        cloudwatch_client=cw,
        raw_bucket="raw-b",
        processed_bucket="proc-b",
        metric_namespace="TestNS",
    )

    assert result["batchItemFailures"] == []
    assert result["summary"] == {"processed": 4, "duplicate": 0, "rejected": 0, "failed": 0}
    assert result["metrics"]["ErrorEvents"] == 2
    assert result["metrics"]["WarningEvents"] == 1
    assert result["metrics"]["EventsProcessed"] == 4

    # Verify S3 key organization by date and service
    assert ("raw-b", "raw/2026/12/22/auth-service/e-info.json") in store.objects
    assert ("proc-b", "processed/2026/12/22/payment-service/e-err.json") in store.objects
    assert ("proc-b", "errors/2026/12/22/payment-service/e-err.json") in store.objects
    assert ("proc-b", "errors/2026/12/22/order-service/e-crit.json") in store.objects
    assert ("proc-b", "errors/2026/12/22/auth-service/e-info.json") not in store.objects

    # Verify CloudWatch metric publishing
    assert len(cw.calls) == 1
    assert cw.calls[0]["Namespace"] == "TestNS"
    published = {m["MetricName"]: m["Value"] for m in cw.calls[0]["MetricData"]}
    assert published["ErrorEvents"] == 2.0
    assert published["EventsProcessed"] == 4.0


def test_handler_skips_duplicate_event_ids() -> None:
    store = InMemoryObjectStore()
    payload = json.dumps(_valid_event(event_id="evt-dup-1"))

    first = lambda_handler(
        _sqs_event([payload]), None, object_store=store, raw_bucket="r", processed_bucket="p"
    )
    second = lambda_handler(
        _sqs_event([payload]), None, object_store=store, raw_bucket="r", processed_bucket="p"
    )

    assert first["summary"]["processed"] == 1
    assert second["summary"]["duplicate"] == 1
    assert second["metrics"]["DuplicateEvents"] == 1


def test_handler_rejects_malformed_without_failing_batch() -> None:
    store = InMemoryObjectStore()
    valid = json.dumps(_valid_event(event_id="evt-good"))
    malformed = '{"broken": true'

    result = lambda_handler(
        _sqs_event([malformed, valid]),
        None,
        object_store=store,
        raw_bucket="r",
        processed_bucket="p",
    )

    assert result["batchItemFailures"] == []
    assert result["summary"]["rejected"] == 1
    assert result["summary"]["processed"] == 1
    assert result["metrics"]["MalformedEvents"] == 1

    rejected_keys = [key for (_, key) in store.objects if key.startswith("rejected/")]
    assert len(rejected_keys) == 1


def test_handler_reports_transient_failure_for_retry() -> None:
    store = InMemoryObjectStore()
    retryable = json.dumps(
        _valid_event(
            event_id="evt-retry",
            metadata={"simulate_transient_error": True},
        )
    )
    good = json.dumps(_valid_event(event_id="evt-ok", severity="INFO", message="Order placed"))

    result = lambda_handler(
        _sqs_event([retryable, good], receive_count=2),
        None,
        object_store=store,
        raw_bucket="r",
        processed_bucket="p",
    )

    # Only the failing message should be returned for SQS retry
    assert result["batchItemFailures"] == [{"itemIdentifier": "msg-1"}]
    assert result["summary"]["failed"] == 1
    assert result["summary"]["processed"] == 1
    assert result["metrics"]["ProcessingFailures"] == 1


def test_handler_isolates_storage_exception_as_batch_failure() -> None:
    class FailingStore(InMemoryObjectStore):
        def put_json(self, bucket: str, key: str, data: dict[str, Any]) -> None:
            raise ConnectionError("S3 unavailable")

    result = lambda_handler(
        _sqs_event([json.dumps(_valid_event())]),
        None,
        object_store=FailingStore(),
        raw_bucket="r",
        processed_bucket="p",
    )

    assert result["batchItemFailures"] == [{"itemIdentifier": "msg-1"}]
    assert result["metrics"]["ProcessingFailures"] == 1


def test_handler_continues_when_cloudwatch_publish_fails() -> None:
    class FailingCloudWatch:
        def put_metric_data(self, **kwargs: Any) -> None:
            raise RuntimeError("protocol mismatch")

    store = InMemoryObjectStore()
    result = lambda_handler(
        _sqs_event([json.dumps(_valid_event(event_id="evt-cw-fail"))]),
        None,
        object_store=store,
        cloudwatch_client=FailingCloudWatch(),
        raw_bucket="r",
        processed_bucket="p",
    )

    assert result["batchItemFailures"] == []
    assert result["summary"]["processed"] == 1
