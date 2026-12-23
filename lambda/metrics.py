"""CloudWatch metrics emitter with structured EMF-style JSON log output."""

from __future__ import annotations

import json
import logging
from datetime import datetime, timezone
from typing import Any

logger = logging.getLogger("log_processor.metrics")

METRIC_NAMES = (
    "EventsReceived",
    "EventsProcessed",
    "ErrorEvents",
    "WarningEvents",
    "DuplicateEvents",
    "MalformedEvents",
    "ProcessingFailures",
)


class MetricsEmitter:
    """Collects batch counters and emits them to CloudWatch and structured logs."""

    def __init__(
        self,
        namespace: str = "EcommerceLogMonitor",
        cloudwatch_client: Any | None = None,
    ) -> None:
        self.namespace = namespace
        self._cw = cloudwatch_client
        self.counts: dict[str, int] = {name: 0 for name in METRIC_NAMES}

    def increment(self, name: str, value: int = 1) -> None:
        self.counts[name] = self.counts.get(name, 0) + value

    def flush(self) -> dict[str, int]:
        """Publish collected metrics to CloudWatch (if configured) and emit JSON log."""
        non_zero = {k: v for k, v in self.counts.items() if v > 0}
        if not non_zero:
            return dict(self.counts)

        # Emit CloudWatch Embedded Metric Format (EMF)-style log line for observability.
        emf_payload: dict[str, Any] = {
            "_aws": {
                "Timestamp": int(datetime.now(timezone.utc).timestamp() * 1000),
                "CloudWatchMetrics": [
                    {
                        "Namespace": self.namespace,
                        "Dimensions": [[]],
                        "Metrics": [{"Name": k, "Unit": "Count"} for k in non_zero],
                    }
                ],
            },
            **non_zero,
        }
        logger.info("metrics_emitted %s", json.dumps(emf_payload))

        if self._cw is not None:
            metric_data = [
                {
                    "MetricName": name,
                    "Value": float(value),
                    "Unit": "Count",
                    "Timestamp": datetime.now(timezone.utc),
                }
                for name, value in non_zero.items()
            ]
            try:
                self._cw.put_metric_data(Namespace=self.namespace, MetricData=metric_data)
            except Exception as exc:  # noqa: BLE001 — never fail log ingestion on metric publish
                logger.warning(
                    "metrics_publish_failed %s",
                    json.dumps({"namespace": self.namespace, "error": str(exc)}),
                )

        return dict(self.counts)
