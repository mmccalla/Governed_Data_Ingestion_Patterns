"""OP1 run metrics through OpenTelemetry (OTLP over HTTP).

Set OTEL_EXPORTER_OTLP_ENDPOINT (for example the OpenTelemetry Collector, Google Managed Prometheus, Amazon
Managed Prometheus or Azure Monitor through the collector). Without it, the metrics API is a no-op.
Each data point has only the pipeline ID. The run ID belongs in OpenLineage events, logs and evidence
records (D19). The OpenTelemetry Metrics SDK default series limit is 2000."""
from __future__ import annotations

import os
from typing import Any

from opentelemetry import metrics

_provider = None
_gauges: dict[str, Any] = {}


def _meter():
    global _provider
    if _provider is None and os.environ.get("OTEL_EXPORTER_OTLP_ENDPOINT"):
        from opentelemetry.exporter.otlp.proto.http.metric_exporter import OTLPMetricExporter
        from opentelemetry.sdk.metrics import MeterProvider
        from opentelemetry.sdk.metrics.export import PeriodicExportingMetricReader
        from opentelemetry.sdk.resources import Resource
        _provider = MeterProvider(metric_readers=[PeriodicExportingMetricReader(OTLPMetricExporter())],
                                  resource=Resource.create({"service.name": "govingest"}))
        metrics.set_meter_provider(_provider)
    return metrics.get_meter("govingest")


def record(pipeline_id: str, values: dict[str, float]) -> None:
    m = _meter()
    attrs = {"pipeline_id": pipeline_id}
    for name, value in values.items():
        gauge = _gauges.get(name)
        if gauge is None:
            gauge = m.create_gauge(f"govingest.{name}")
            _gauges[name] = gauge
        gauge.set(value, attrs)


def reset_for_tests() -> None:
    """Clear cached instruments and the provider so unit tests start from a clean state."""
    global _provider
    _gauges.clear()
    if _provider is not None:
        try:
            _provider.shutdown()
        except Exception:  # nosec B110
            _provider = None
    _provider = None


def flush() -> None:
    if _provider is not None:
        _provider.force_flush()
