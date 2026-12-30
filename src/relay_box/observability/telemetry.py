"""Process-local telemetry with bounded labels and explicitly configured export."""

import asyncio

from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter
from opentelemetry.sdk.resources import Resource
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import BatchSpanProcessor
from prometheus_client import CollectorRegistry, Counter, Gauge, Histogram

from relay_box.config.version import APP_VERSION


class Telemetry:
    def __init__(self, process: str, endpoint: str | None) -> None:
        self.exporting = endpoint is not None
        self.registry = CollectorRegistry()
        self.requests = Counter(
            "relay_http_requests",
            "Completed HTTP requests",
            ("method", "route", "status"),
            registry=self.registry,
        )
        self.latency = Histogram(
            "relay_http_request_seconds",
            "HTTP request duration",
            ("method", "route"),
            registry=self.registry,
        )
        self.limiter = Counter(
            "relay_rate_limit",
            "Rate-limit outcomes",
            ("decision",),
            registry=self.registry,
        )
        self.dependencies = Counter(
            "relay_dependency_failures",
            "Dependency failures",
            ("dependency",),
            registry=self.registry,
        )
        self.worker = Counter(
            "relay_worker_jobs",
            "Worker state transitions",
            ("outcome",),
            registry=self.registry,
        )
        self.worker_ready = Gauge(
            "relay_worker_ready",
            "Worker can reach its durable work store",
            registry=self.registry,
        )
        self.oldest_work_age = Gauge(
            "relay_worker_oldest_eligible_seconds",
            "Age of the oldest currently eligible work item; zero when the queue is empty",
            registry=self.registry,
        )
        self.work_age = Histogram(
            "relay_worker_job_age_seconds",
            "Time between work eligibility and claim",
            registry=self.registry,
        )
        self.pool_wait = Histogram(
            "relay_db_acquire_seconds",
            "PostgreSQL pool acquisition time",
            registry=self.registry,
        )
        self.outbox_publish = Counter(
            "relay_outbox_publish",
            "Outbox publish outcomes",
            ("outcome",),
            registry=self.registry,
        )
        self.outbox_reconciled = Counter(
            "relay_outbox_reconciled",
            "Outbox entries recovered by reconciliation",
            registry=self.registry,
        )
        self.outbox_pending = Gauge(
            "relay_outbox_pending",
            "Unpublished outbox entries waiting for dispatch",
            registry=self.registry,
        )
        self.outbox_oldest_age = Gauge(
            "relay_outbox_oldest_age_seconds",
            "Age of the oldest unpublished eligible outbox entry; zero when empty",
            registry=self.registry,
        )
        self.publisher_ready = Gauge(
            "relay_publisher_ready",
            "Publisher can reach PostgreSQL and Redis",
            registry=self.registry,
        )
        self.delivery_attempts = Counter(
            "relay_delivery_attempts",
            "Delivery attempt outcomes",
            ("outcome",),
            registry=self.registry,
        )
        self.delivery_latency = Histogram(
            "relay_delivery_latency_seconds",
            "Outbound webhook HTTP attempt latency",
            registry=self.registry,
        )
        self.delivery_inflight = Gauge(
            "relay_delivery_inflight",
            "Currently active outbound delivery attempts in this worker",
            registry=self.registry,
        )
        self.queue_pending = Gauge(
            "relay_queue_pending",
            "Pending unacknowledged messages in the Redis delivery consumer group",
            registry=self.registry,
        )
        self.queue_invalid_messages = Counter(
            "relay_queue_invalid_messages",
            "Unsupported or malformed messages seen on the delivery queue",
            registry=self.registry,
        )
        self.queue_trimmed = Counter(
            "relay_queue_trimmed",
            "Already-consumed Redis stream entries trimmed safely",
            registry=self.registry,
        )
        self.circuit_opened = Counter(
            "relay_endpoint_circuit_opened",
            "Endpoint circuit breaker open transitions",
            registry=self.registry,
        )
        self.provider = TracerProvider(
            resource=Resource.create(
                {"service.name": f"relay-box-{process}", "service.version": APP_VERSION}
            ),
            shutdown_on_exit=False,
        )
        if endpoint:
            self.provider.add_span_processor(
                BatchSpanProcessor(
                    OTLPSpanExporter(endpoint=endpoint, timeout=2),
                    max_queue_size=512,
                    max_export_batch_size=128,
                    export_timeout_millis=2_000,
                )
            )
        self.tracer = self.provider.get_tracer("relay-box")

    def close(self) -> None:
        self.provider.shutdown()

    async def aclose(self) -> None:
        if self.exporting:
            await asyncio.to_thread(self.close)
        else:
            self.close()
