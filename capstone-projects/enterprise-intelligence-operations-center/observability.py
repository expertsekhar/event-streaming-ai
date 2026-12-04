"""Phase 17 OpenTelemetry tracing and Prometheus metrics helpers.

Telemetry is optional at import time so core labs remain usable without a collector.
Only bounded, non-sensitive attributes belong in spans and metric labels.
"""
from __future__ import annotations

import os
from contextlib import contextmanager
from typing import Iterator

from prometheus_client import Counter, Histogram, start_http_server

SERVICE_NAME = os.getenv("OTEL_SERVICE_NAME", "enterprise-agentic-runtime")
METRICS_PORT = int(os.getenv("METRICS_PORT", "9464"))

EVENTS = Counter("agentic_events_processed_total", "Events processed by workflow stage", ["stage", "outcome"])
PUBLISHES = Counter("agentic_kafka_publish_total", "Kafka publish attempts", ["destination", "outcome"])
WORKFLOW_SECONDS = Histogram(
    "agentic_workflow_duration_seconds", "Workflow execution duration",
    ["workflow"], buckets=(0.01, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60),
)
APPROVAL_REQUESTS = Counter("agentic_approval_requests_total", "Approval requests emitted by the event workflow")
ACTION_REQUESTS = Counter("agentic_action_requests_total", "Simulated action gateway requests", ["outcome"])
DLQ_EVENTS = Counter("agentic_dead_letter_total", "Events routed to the dead-letter topic", ["stage"])
PROCESSING_ERRORS = Counter("agentic_processing_errors_total", "Workflow processing failures", ["stage"])


def start_metrics() -> None:
    """Expose /metrics on the configured port; call once per process."""
    start_http_server(METRICS_PORT, addr=os.getenv("METRICS_BIND_ADDRESS", "0.0.0.0"))


def tracing_enabled() -> bool:
    return os.getenv("OTEL_TRACES_EXPORTER", "otlp").lower() not in {"none", "false", "off"}


def configure_tracing() -> None:
    """Configure OTLP traces when an endpoint is supplied; otherwise use no-op API."""
    endpoint = os.getenv("OTEL_EXPORTER_OTLP_ENDPOINT")
    if not endpoint or not tracing_enabled():
        return
    from opentelemetry import trace
    from opentelemetry.sdk.resources import Resource
    from opentelemetry.sdk.trace import TracerProvider
    from opentelemetry.sdk.trace.export import BatchSpanProcessor
    from opentelemetry.exporter.otlp.proto.grpc.trace_exporter import OTLPSpanExporter
    provider = TracerProvider(resource=Resource.create({
        "service.name": SERVICE_NAME,
        "deployment.environment": os.getenv("DEPLOYMENT_ENVIRONMENT", "local"),
    }))
    provider.add_span_processor(BatchSpanProcessor(OTLPSpanExporter(endpoint=endpoint, insecure=True)))
    trace.set_tracer_provider(provider)


def tracer():
    from opentelemetry import trace
    return trace.get_tracer(SERVICE_NAME)


@contextmanager
def span(name: str, attributes: dict | None = None, context=None) -> Iterator[object]:
    """Create a span; attributes must not contain payloads, secrets, or PII."""
    with tracer().start_as_current_span(name, context=context) as current:
        if attributes:
            for key, value in attributes.items():
                if isinstance(value, (str, bool, int, float)):
                    current.set_attribute(key, value)
        yield current


def inject_trace_headers() -> list[tuple[str, bytes]]:
    from opentelemetry.propagate import inject
    carrier: dict[str, str] = {}
    inject(carrier)
    return [(key, value.encode("utf-8")) for key, value in carrier.items()]


def extract_trace_context(headers) -> object:
    from opentelemetry.propagate import extract
    carrier = {}
    for key, value in (headers or []):
        carrier[key] = value.decode("utf-8") if isinstance(value, bytes) else value
    return extract(carrier)
