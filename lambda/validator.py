"""Validation, severity classification, and error categorization for log events."""

from __future__ import annotations

import json
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any

REQUIRED_FIELDS = ("event_id", "timestamp", "service", "severity", "message")
VALID_SEVERITIES = ("INFO", "WARNING", "ERROR", "CRITICAL")

ERROR_CATEGORY_KEYWORDS: tuple[tuple[str, tuple[str, ...]], ...] = (
    ("timeout", ("timeout", "timed out", "latency")),
    ("database", ("database", "deadlock", "sql", "db ")),
    ("auth", ("auth", "login", "token", "unauthorized", "permission")),
    ("payment", ("payment", "charge", "card", "gateway", "processor")),
    ("rate_limit", ("rate limit", "throttl", "too many requests")),
    ("validation", ("validation", "invalid", "postal code", "schema")),
)


class ValidationError(ValueError):
    """Raised when an incoming log event fails schema validation."""

    def __init__(self, reason: str, message: str) -> None:
        super().__init__(message)
        self.reason = reason


@dataclass(frozen=True)
class ParsedLogEvent:
    """Normalized, validated log event with derived metadata."""

    event_id: str
    timestamp: str
    event_date: str
    service: str
    severity: str
    message: str
    error_category: str | None
    is_error: bool
    is_warning: bool
    payload: dict[str, Any]


def parse_and_validate(raw_body: str) -> ParsedLogEvent:
    """Parse raw JSON text and validate against the log event contract."""
    try:
        data = json.loads(raw_body)
    except (TypeError, json.JSONDecodeError) as exc:
        raise ValidationError("malformed_json", f"Invalid JSON payload: {exc}") from exc

    if not isinstance(data, dict):
        raise ValidationError("not_object", "Event payload must be a JSON object.")

    missing = [
        field
        for field in REQUIRED_FIELDS
        if field not in data or not isinstance(data[field], str) or not data[field].strip()
    ]
    if missing:
        raise ValidationError(
            "missing_fields",
            f"Missing or empty required fields: {', '.join(missing)}",
        )

    severity = data["severity"].strip().upper()
    if severity not in VALID_SEVERITIES:
        raise ValidationError(
            "invalid_severity",
            (
                f"Invalid severity '{data['severity']}'. "
                f"Expected one of: {', '.join(VALID_SEVERITIES)}"
            ),
        )

    timestamp_raw = data["timestamp"].strip()
    parsed_dt = _parse_iso_timestamp(timestamp_raw)
    if parsed_dt is None:
        raise ValidationError(
            "invalid_timestamp",
            f"Invalid ISO-8601 timestamp: '{timestamp_raw}'",
        )

    service = data["service"].strip().lower()
    message = data["message"].strip()
    event_id = data["event_id"].strip()

    is_error = severity in ("ERROR", "CRITICAL")
    is_warning = severity == "WARNING"
    error_category = categorize_error(message) if is_error else None

    normalized = dict(data)
    normalized["event_id"] = event_id
    normalized["timestamp"] = parsed_dt.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")
    normalized["service"] = service
    normalized["severity"] = severity
    normalized["message"] = message

    return ParsedLogEvent(
        event_id=event_id,
        timestamp=normalized["timestamp"],
        event_date=parsed_dt.astimezone(timezone.utc).strftime("%Y/%m/%d"),
        service=service,
        severity=severity,
        message=message,
        error_category=error_category,
        is_error=is_error,
        is_warning=is_warning,
        payload=normalized,
    )


def categorize_error(message: str) -> str:
    """Classify an error message into an operational category."""
    lowered = message.lower()
    for category, keywords in ERROR_CATEGORY_KEYWORDS:
        if any(keyword in lowered for keyword in keywords):
            return category
    return "general"


def _parse_iso_timestamp(value: str) -> datetime | None:
    """Parse an ISO-8601 timestamp string, defaulting naive values to UTC."""
    try:
        dt = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt
