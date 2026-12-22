"""Unit tests for the e-commerce log event producer."""

from __future__ import annotations

import json
import random
from pathlib import Path

from producer.generate_logs import build_event, generate_batch, write_jsonl
from validator import REQUIRED_FIELDS, VALID_SEVERITIES, parse_and_validate


def test_build_event_matches_schema_contract() -> None:
    event = build_event(severity="ERROR", service="payment-service", rng=random.Random(1))
    for field in REQUIRED_FIELDS:
        assert field in event
        assert isinstance(event[field], str) and event[field]
    assert event["severity"] in VALID_SEVERITIES
    assert "order_id" in event

    parsed = parse_and_validate(json.dumps(event))
    assert parsed.is_error is True
    assert parsed.error_category is not None


def test_generate_batch_deterministic_with_seed() -> None:
    first = generate_batch(count=10, seed=123)
    second = generate_batch(count=10, seed=123)
    assert len(first) == 10
    assert first != []
    # Message content and severities follow the same seeded RNG sequence
    for raw_a, raw_b in zip(first, second):
        ev_a = json.loads(raw_a)
        ev_b = json.loads(raw_b)
        assert ev_a["severity"] == ev_b["severity"]
        assert ev_a["service"] == ev_b["service"]
        assert ev_a["message"] == ev_b["message"]
        assert ev_a["timestamp"] == ev_b["timestamp"]


def test_generate_batch_with_anomalies() -> None:
    messages = generate_batch(count=5, seed=7, include_anomalies=True)
    # 5 valid + malformed JSON + missing fields + duplicate + transient error
    assert len(messages) == 9

    first_id = json.loads(messages[0])["event_id"]
    duplicate_id = json.loads(messages[7])["event_id"]
    assert duplicate_id == first_id

    transient = json.loads(messages[8])
    assert transient["metadata"]["simulate_transient_error"] is True


def test_write_jsonl(tmp_path: Path) -> None:
    output = tmp_path / "nested" / "events.jsonl"
    messages = generate_batch(count=3, seed=9)
    write_jsonl(messages, output)

    lines = output.read_text(encoding="utf-8").splitlines()
    assert lines == messages
