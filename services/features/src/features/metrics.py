"""Prometheus series for the feature API and the online / offline writers.

The processes do not share a registry. Each scrape shows only the series
that process records (ADR-014).
"""

from prometheus_client import CollectorRegistry, Counter, Gauge, Histogram, start_http_server

# 5 ms and 20 ms are the K1 bounds (ADR-014).
API_LATENCY_BUCKETS_S = (
    0.0005,
    0.001,
    0.002,
    0.003,
    0.005,
    0.0075,
    0.01,
    0.015,
    0.02,
    0.03,
    0.05,
    0.1,
    0.25,
)

# 2 s is the K2 bound (ADR-014). Finite ceiling 300 s; beyond that is +Inf
# (report as "> 300 s", never as a fake finite p95).
FRESHNESS_BUCKETS_S = (
    0.01,
    0.05,
    0.1,
    0.25,
    0.5,
    1.0,
    2.0,
    5.0,
    10.0,
    30.0,
    60.0,
    120.0,
    300.0,
)

_started_ports: set[int] = set()


class ApiMetrics:
    """Feature-read series."""

    def __init__(self, registry: CollectorRegistry) -> None:
        self.registry = registry
        self.request_duration = Histogram(
            "features_request_duration_seconds",
            "Feature read latency.",
            labelnames=("outcome",),
            buckets=API_LATENCY_BUCKETS_S,
            registry=registry,
        )
        self.values = Counter(
            "features_values_total",
            "Feature values returned.",
            labelnames=("feature", "status"),
            registry=registry,
        )
        self.degraded_responses = Counter(
            "features_degraded_responses_total",
            "Feature responses that were not fully fresh.",
            labelnames=("reason",),
            registry=registry,
        )


class WorkerMetrics:
    """Online-writer series."""

    def __init__(self, registry: CollectorRegistry) -> None:
        self.registry = registry
        self.event_to_online = Histogram(
            "features_event_to_online_seconds",
            "Time from ingest to a successful online apply.",
            buckets=FRESHNESS_BUCKETS_S,
            registry=registry,
        )
        self.events = Counter(
            "features_events_total",
            "Records handled by the online writer.",
            labelnames=("outcome",),
            registry=registry,
        )
        self.consumer_lag = Gauge(
            "features_consumer_lag",
            "Records between the log end and the consumer position.",
            labelnames=("partition",),
            registry=registry,
        )
        self.apply_retries = Counter(
            "features_apply_retries_total",
            "Apply attempts retried after a retryable failure.",
            registry=registry,
        )
        self.rewind = Counter(
            "features_worker_rewind_events_total",
            "Events replayed because the Redis watermark was behind the committed offset.",
            registry=registry,
        )
        self.rebalances = Counter(
            "features_worker_rebalances_total",
            "Kafka consumer rebalances (partitions revoked).",
            registry=registry,
        )
        self.store_uninitialized = Gauge(
            "features_store_uninitialized",
            "1 when fs:meta is missing and the online writer must not apply.",
            registry=registry,
        )
        self.paused = Gauge(
            "features_worker_paused",
            "1 when the online consumer is paused waiting on Redis (T5.8).",
            registry=registry,
        )


def api_metrics(registry: CollectorRegistry | None = None) -> ApiMetrics:
    """Build API series on ``registry``, or on a fresh one."""
    return ApiMetrics(CollectorRegistry() if registry is None else registry)


def worker_metrics(registry: CollectorRegistry | None = None) -> WorkerMetrics:
    """Build writer series on ``registry``, or on a fresh one."""
    return WorkerMetrics(CollectorRegistry() if registry is None else registry)


class OfflineMetrics:
    """Offline-writer series (ADR-018)."""

    def __init__(self, registry: CollectorRegistry) -> None:
        self.registry = registry
        self.rows_written = Counter(
            "offline_rows_written_total",
            "Rows inserted into ClickHouse by the offline writer.",
            labelnames=("table",),
            registry=registry,
        )
        self.flush_duration = Histogram(
            "offline_flush_duration_seconds",
            "Time to insert one offline batch into ClickHouse.",
            registry=registry,
        )
        self.flush_failures = Counter(
            "offline_flush_failures_total",
            "Failed offline flush attempts before a successful insert.",
            registry=registry,
        )
        self.consumer_lag = Gauge(
            "offline_consumer_lag",
            "Records between the log end and the offline consumer position.",
            labelnames=("topic", "partition"),
            registry=registry,
        )
        self.event_to_store = Histogram(
            "offline_event_to_store_seconds",
            "Time from ingest_time to a successful offline flush.",
            buckets=FRESHNESS_BUCKETS_S,
            registry=registry,
        )
        self.records = Counter(
            "offline_records_total",
            "Records handled by the offline writer.",
            labelnames=("outcome",),
            registry=registry,
        )
        self.paused = Gauge(
            "features_offline_paused",
            "1 when the offline consumer is paused waiting on ClickHouse (T5.8).",
            registry=registry,
        )


def offline_metrics(registry: CollectorRegistry | None = None) -> OfflineMetrics:
    """Build offline-writer series on ``registry``, or on a fresh one."""
    return OfflineMetrics(CollectorRegistry() if registry is None else registry)


API_METRICS = api_metrics()
WORKER_METRICS = worker_metrics()
OFFLINE_METRICS = offline_metrics()


def start_metrics_server(port: int, registry: CollectorRegistry) -> None:
    """Serve ``registry``. ``0`` leaves the server off. A second start is a no-op.

    When uvicorn runs multiple workers, only the first process binds the port;
    siblings ignore ``EADDRINUSE``.
    """
    if port <= 0 or port in _started_ports:
        return
    try:
        start_http_server(port, registry=registry)
    except OSError:
        return
    _started_ports.add(port)
