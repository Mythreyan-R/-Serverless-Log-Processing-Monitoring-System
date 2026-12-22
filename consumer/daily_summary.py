"""Generate a daily operations summary from processed, rejected, and DLQ records."""

from __future__ import annotations

import argparse
import json
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path
from typing import Any


def _load_json_files(directory: Path) -> list[dict[str, Any]]:
    if not directory.exists():
        return []
    records: list[dict[str, Any]] = []
    for path in sorted(directory.rglob("*.json")):
        records.append(json.loads(path.read_text(encoding="utf-8")))
    return records


def build_daily_summary(
    storage_root: Path,
    processed_bucket: str = "ecommerce-logs-processed",
    date_filter: str | None = None,
    dlq_messages: list[dict[str, Any]] | None = None,
    duplicates_skipped: int = 0,
    processing_failures: int = 0,
) -> dict[str, Any]:
    """Aggregate processed and rejected log records into a daily summary dictionary."""
    bucket_root = storage_root / processed_bucket
    processed_dir = bucket_root / "processed"
    rejected_dir = bucket_root / "rejected"

    if date_filter:
        # Accepts YYYY-MM-DD or YYYY/MM/DD
        prefix = date_filter.replace("-", "/")
        processed_dir = processed_dir / prefix
        rejected_dir = rejected_dir / prefix

    processed = _load_json_files(processed_dir)
    rejected = _load_json_files(rejected_dir)

    by_severity: Counter[str] = Counter()
    by_service: Counter[str] = Counter()
    errors_by_service: Counter[str] = Counter()
    errors_by_category: Counter[str] = Counter()
    rejected_by_reason: Counter[str] = Counter()
    dates_seen: set[str] = set()

    for record in processed:
        severity = str(record.get("severity", "UNKNOWN"))
        service = str(record.get("service", "unknown"))
        by_severity[severity] += 1
        by_service[service] += 1
        if record.get("is_error"):
            errors_by_service[service] += 1
            errors_by_category[str(record.get("error_category") or "general")] += 1
        ts = record.get("timestamp")
        if isinstance(ts, str) and len(ts) >= 10:
            dates_seen.add(ts[:10])

    for record in rejected:
        rejected_by_reason[str(record.get("reason", "unknown"))] += 1

    dlq_count = len(dlq_messages or [])
    report_date = (
        date_filter.replace("/", "-")
        if date_filter
        else (sorted(dates_seen)[0] if len(dates_seen) == 1 else "all-dates")
    )

    return {
        "report_date": report_date,
        "generated_at": datetime.now(timezone.utc).isoformat().replace("+00:00", "Z"),
        "totals": {
            "processed_events": len(processed),
            "error_and_critical_events": by_severity["ERROR"] + by_severity["CRITICAL"],
            "warning_events": by_severity["WARNING"],
            "info_events": by_severity["INFO"],
            "rejected_malformed_events": len(rejected),
            "duplicates_skipped": duplicates_skipped,
            "processing_failures_retried": processing_failures,
            "dlq_messages": dlq_count,
        },
        "by_severity": dict(sorted(by_severity.items())),
        "by_service": dict(sorted(by_service.items())),
        "errors_by_service": dict(sorted(errors_by_service.items())),
        "errors_by_category": dict(sorted(errors_by_category.items())),
        "rejected_by_reason": dict(sorted(rejected_by_reason.items())),
        "dlq_sample": [
            {
                "message_id": msg.get("messageId"),
                "receive_count": msg.get("receiveCount"),
                "event_id": msg.get("event_id"),
            }
            for msg in (dlq_messages or [])[:5]
        ],
    }


def render_markdown_summary(summary: dict[str, Any]) -> str:
    """Format a daily summary dictionary as a clean Markdown operations report."""
    totals = summary["totals"]
    lines = [
        f"# Daily Log Monitoring Summary ({summary['report_date']})",
        "",
        f"Generated at: `{summary['generated_at']}`",
        "",
        "## Totals",
        "",
        "| Metric | Count |",
        "| --- | ---: |",
        f"| Processed events | {totals['processed_events']} |",
        f"| Info events | {totals['info_events']} |",
        f"| Warning events | {totals['warning_events']} |",
        f"| Error & Critical events | {totals['error_and_critical_events']} |",
        f"| Rejected (malformed/invalid) | {totals['rejected_malformed_events']} |",
        f"| Duplicates skipped (idempotent) | {totals['duplicates_skipped']} |",
        f"| Transient retry attempts | {totals['processing_failures_retried']} |",
        f"| Dead-letter queue (DLQ) messages | {totals['dlq_messages']} |",
        "",
        "## Events by Severity",
        "",
        "| Severity | Count |",
        "| --- | ---: |",
    ]

    for key, value in summary["by_severity"].items():
        lines.append(f"| {key} | {value} |")

    lines.extend(
        [
            "",
            "## Events by Service",
            "",
            "| Service | Total | Errors/Critical |",
            "| --- | ---: | ---: |",
        ]
    )
    for service, count in summary["by_service"].items():
        err_count = summary["errors_by_service"].get(service, 0)
        lines.append(f"| `{service}` | {count} | {err_count} |")

    if summary["errors_by_category"]:
        lines.extend(
            [
                "",
                "## Errors by Category",
                "",
                "| Category | Count |",
                "| --- | ---: |",
            ]
        )
        for category, count in summary["errors_by_category"].items():
            lines.append(f"| `{category}` | {count} |")

    if summary["rejected_by_reason"]:
        lines.extend(
            [
                "",
                "## Rejected Events by Reason",
                "",
                "| Reason | Count |",
                "| --- | ---: |",
            ]
        )
        for reason, count in summary["rejected_by_reason"].items():
            lines.append(f"| `{reason}` | {count} |")

    lines.append("")
    return "\n".join(lines)


def write_summary_reports(
    summary: dict[str, Any],
    json_path: Path,
    markdown_path: Path | None = None,
) -> None:
    json_path.parent.mkdir(parents=True, exist_ok=True)
    json_path.write_text(json.dumps(summary, indent=2), encoding="utf-8")
    if markdown_path is not None:
        markdown_path.parent.mkdir(parents=True, exist_ok=True)
        markdown_path.write_text(render_markdown_summary(summary), encoding="utf-8")


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Build daily log monitoring summary.")
    parser.add_argument("--storage-root", type=Path, default=Path("local_s3"))
    parser.add_argument("--processed-bucket", default="ecommerce-logs-processed")
    parser.add_argument("--date", default=None, help="Optional YYYY-MM-DD filter.")
    parser.add_argument("--json-out", type=Path, default=Path("local_output/daily_summary.json"))
    parser.add_argument("--md-out", type=Path, default=Path("local_output/daily_summary.md"))
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    summary = build_daily_summary(
        storage_root=args.storage_root,
        processed_bucket=args.processed_bucket,
        date_filter=args.date,
    )
    write_summary_reports(summary, args.json_out, args.md_out)
    print(f"Wrote daily summary to {args.json_out} and {args.md_out}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
