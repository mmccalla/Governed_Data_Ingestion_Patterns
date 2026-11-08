"""OP1 run metrics through OpenTelemetry (OTLP over HTTP).

Set OTEL_EXPORTER_OTLP_ENDPOINT (for example the OpenTelemetry Collector, Google Managed Prometheus, Amazon
Managed Prometheus or Azure Monitor through the collector). Without it, the metrics API is a no-op.
Each data point has the run ID, so a metric links to the run record and the OpenLineage run (D19)."""
from __future__ import annotations

import os

from opentelemetry import metrics

_provider = None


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


def record(run_id: str, pipeline_id: str, values: dict[str, float]) -> None:
    m = _meter()
    attrs = {"pipeline_id": pipeline_id, "run_id": run_id}
    for name, value in values.items():
        m.create_gauge(f"govingest.{name}").set(value, attrs)


def flush() -> None:
    if _provider is not None:
        _provider.force_flush()
