"""End-to-end tests for offline SQS->Lambda->DLQ simulation and daily summaries."""

from __future__ import annotations

import json
from pathlib import Path

from consumer.daily_summary import build_daily_summary, render_markdown_summary
from consumer.local_runner import run_offline
from producer.generate_logs import generate_batch


def test_offline_pipeline_handles_retries_dlq_duplicates_and_malformed(tmp_path: Path) -> None:
    messages = generate_batch(count=12, seed=42, include_anomalies=True)
    storage_root = tmp_path / "local_s3"

    result = run_offline(
        messages=messages,
        storage_root=storage_root,
        batch_size=5,
        max_receive_count=3,
        clean_storage=True,
    )

    assert result["outcomes"]["processed"] == 12
    assert result["outcomes"]["duplicate"] == 1
    assert result["outcomes"]["rejected"] == 2
    # Transient error fails 3 times before moving to DLQ
    assert result["outcomes"]["failed"] == 3
    assert len(result["dlq"]) == 1
    assert result["dlq"][0]["event_id"] == "evt-transient-retry"
    assert result["dlq"][0]["receiveCount"] == 3

    summary = result["daily_summary"]
    assert summary["totals"]["processed_events"] == 12
    assert summary["totals"]["duplicates_skipped"] == 1
    assert summary["totals"]["rejected_malformed_events"] == 2
    assert summary["totals"]["dlq_messages"] == 1
    assert summary["rejected_by_reason"] == {"malformed_json": 1, "missing_fields": 1}

    md = render_markdown_summary(summary)
    assert "# Daily Log Monitoring Summary" in md
    assert "Dead-letter queue (DLQ) messages | 1" in md


def test_daily_summary_date_filter(tmp_path: Path) -> None:
    storage_root = tmp_path / "s3"
    day1 = (
        storage_root
        / "ecommerce-logs-processed"
        / "processed"
        / "2026"
        / "12"
        / "21"
        / "auth-service"
    )
    day2 = (
        storage_root
        / "ecommerce-logs-processed"
        / "processed"
        / "2026"
        / "12"
        / "22"
        / "order-service"
    )
    day1.mkdir(parents=True)
    day2.mkdir(parents=True)

    (day1 / "e1.json").write_text(
        json.dumps(
            {
                "event_id": "e1",
                "timestamp": "2026-12-21T08:00:00Z",
                "service": "auth-service",
                "severity": "INFO",
                "is_error": False,
            }
        ),
        encoding="utf-8",
    )
    (day2 / "e2.json").write_text(
        json.dumps(
            {
                "event_id": "e2",
                "timestamp": "2026-12-22T09:00:00Z",
                "service": "order-service",
                "severity": "ERROR",
                "is_error": True,
                "error_category": "database",
            }
        ),
        encoding="utf-8",
    )

    summary = build_daily_summary(storage_root=storage_root, date_filter="2026-12-22")
    assert summary["report_date"] == "2026-12-22"
    assert summary["totals"]["processed_events"] == 1
    assert summary["totals"]["error_and_critical_events"] == 1
    assert summary["errors_by_category"] == {"database": 1}
