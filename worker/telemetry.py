"""JSON logs, traces and metrics. Exported only when OTEL_EXPORTER_OTLP_ENDPOINT is set."""

import json
import logging
import os
from datetime import UTC, datetime

from opentelemetry import metrics, trace
from opentelemetry.exporter.otlp.proto.http.metric_exporter import OTLPMetricExporter
from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter
from opentelemetry.sdk.metrics import MeterProvider
from opentelemetry.sdk.metrics.export import PeriodicExportingMetricReader
from opentelemetry.sdk.resources import Resource
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import BatchSpanProcessor

SERVICE = "doclens-worker"
EXTRA_KEYS = ("job_id", "attempt", "error_code", "seconds")

tracer = trace.get_tracer(SERVICE)
_meter = metrics.get_meter(SERVICE)
wait_seconds = _meter.create_histogram("doclens.job.wait", "s", "Time a job waited in the queue")
work_seconds = _meter.create_histogram("doclens.job.duration", "s", "Time spent on one attempt")
job_results = _meter.create_counter("doclens.job.attempts", description="Attempts by outcome")
vlm_tokens = _meter.create_counter("doclens.vlm.tokens", description="Tokens used")


class JsonFormatter(logging.Formatter):
    def format(self, record: logging.LogRecord) -> str:
        entry = {
            "time": datetime.fromtimestamp(record.created, UTC).isoformat(),
            "level": record.levelname,
            "service": SERVICE,
            "message": record.getMessage(),
        }
        context = trace.get_current_span().get_span_context()
        if context.is_valid:
            entry["trace_id"] = format(context.trace_id, "032x")
        entry |= {k: getattr(record, k) for k in EXTRA_KEYS if hasattr(record, k)}
        if record.exc_info:
            entry["exception"] = self.formatException(record.exc_info)
        return json.dumps(entry)


def set_up():
    """Returns a function that sends anything still waiting to be exported."""
    handler = logging.StreamHandler()
    handler.setFormatter(JsonFormatter())
    logging.basicConfig(level=logging.INFO, handlers=[handler], force=True)
    for name in ("httpx", "httpx2", "aio_pika", "aiormq"):
        logging.getLogger(name).setLevel(logging.WARNING)

    resource = Resource.create({"service.name": SERVICE})
    traces = TracerProvider(resource=resource)
    readers = []
    if os.getenv("OTEL_EXPORTER_OTLP_ENDPOINT"):
        traces.add_span_processor(BatchSpanProcessor(OTLPSpanExporter()))
        readers.append(PeriodicExportingMetricReader(OTLPMetricExporter()))
    meters = MeterProvider(resource=resource, metric_readers=readers)
    trace.set_tracer_provider(traces)
    metrics.set_meter_provider(meters)

    def shut_down():
        traces.shutdown()
        meters.shutdown()

    return shut_down
