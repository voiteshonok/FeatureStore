"""HTTP API for feature reads. ``python -m features.api`` listens on port 8001."""

import asyncio
import json
import logging
import time
from collections.abc import AsyncIterator, Mapping
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Annotated, Any
from uuid import UUID, uuid4

import uvicorn
from aiokafka.admin import AIOKafkaAdminClient
from fastapi import Body, FastAPI, Request, Response
from fastapi.openapi.utils import get_openapi
from fastapi.responses import JSONResponse
from psycopg import AsyncConnection
from psycopg.rows import TupleRow
from psycopg_pool import AsyncConnectionPool
from redis.asyncio import Redis
from redis.backoff import NoBackoff
from redis.exceptions import ResponseError
from redis.exceptions import TimeoutError as RedisTimeoutError
from redis.retry import Retry

from features.breaker import CircuitBreaker, is_breaker_failure
from features.errors import install_error_handlers, install_request_id_middleware
from features.examples import (
    API_DESCRIPTION,
    ERROR_CODES,
    FEATURE_EXAMPLES,
    FEATURE_RESPONSE_EXAMPLE,
    FEATURES_DESCRIPTION,
    HEALTH_DESCRIPTION,
    HEALTH_EXAMPLE,
    OPENAPI_TAGS,
    READY_DESCRIPTION,
    READY_DOWN,
    READY_FALLBACK,
    READY_OK,
    apply_response_examples,
)
from features.fallback import SnapshotReader, fallback_values
from features.freshness import StoreUninitialized, serve
from features.metrics import API_METRICS, ApiMetrics, start_metrics_server
from features.settings import Settings
from features.windows import meta_key
from schemas import (
    CATALOG,
    FeatureRequest,
    FeatureResponse,
    FeatureSpec,
    FeatureStatus,
    FeatureValue,
    mask_pans,
)
from schemas.openapi_problems import finalize_documented_openapi

_REDIS_READY_TIMEOUT_S = 0.2
_CLICKHOUSE_READY_TIMEOUT_S = 0.3
_POSTGRES_READY_TIMEOUT_S = 1.0
_POOL_OPEN_TIMEOUT_S = 2.0
_PORT = 8001
_FEATURE_SOURCE = {
    "description": (
        "online when Redis served the vector, fallback when the snapshot did, "
        "none when both stores failed."
    ),
    "schema": {"type": "string", "enum": ["online", "fallback", "none"]},
    "example": "online",
}
_LOG_FIELDS = (
    "request_id",
    "reason",
    "component",
    "statuses",
    "card_token",
    "merchant_id",
    "ts",
    "latency_ms",
    "reason",
    "component",
    "statuses",
)
_REASON_COMPONENT = {
    "redis_breaker_open": "redis",
    "redis_timeout": "redis",
    "redis_connection": "redis",
    "store_uninitialized": "redis",
    "writer_lag": "features-worker",
    "no_data": "none",
    "clickhouse_unavailable": "clickhouse",
    "both_stores_down": "none",
}
_CATALOG_VERSION = 1

_UPSERT_DEFINITION = """
INSERT INTO features.feature_definitions (name, entity, kind, agg, default_value)
VALUES (%s, %s, %s, %s, %s)
ON CONFLICT (name) DO UPDATE SET
    entity = EXCLUDED.entity,
    kind = EXCLUDED.kind,
    agg = EXCLUDED.agg,
    default_value = EXCLUDED.default_value
WHERE features.feature_definitions.entity IS DISTINCT FROM EXCLUDED.entity
   OR features.feature_definitions.kind IS DISTINCT FROM EXCLUDED.kind
   OR features.feature_definitions.agg IS DISTINCT FROM EXCLUDED.agg
   OR features.feature_definitions.default_value IS DISTINCT FROM EXCLUDED.default_value
"""

_UPSERT_VERSION = """
INSERT INTO features.feature_versions (name, version, window_ms, stale_after_ms)
VALUES (%s, %s, %s, %s)
ON CONFLICT (name, version) DO UPDATE SET
    window_ms = EXCLUDED.window_ms,
    stale_after_ms = EXCLUDED.stale_after_ms
WHERE features.feature_versions.window_ms IS DISTINCT FROM EXCLUDED.window_ms
   OR features.feature_versions.stale_after_ms IS DISTINCT FROM EXCLUDED.stale_after_ms
"""


def _mask_value(value: object) -> object:
    if isinstance(value, str):
        return mask_pans(value)
    return value


def _mask_args(
    args: tuple[object, ...] | Mapping[str, object] | None,
) -> tuple[object, ...] | Mapping[str, object] | None:
    if isinstance(args, tuple):
        return tuple(_mask_value(item) for item in args)
    if isinstance(args, dict):
        return {str(key): _mask_value(value) for key, value in args.items()}
    return args


class PanMaskFilter(logging.Filter):
    """Mask 13–19 digit runs in the log message and its arguments."""

    def filter(self, record: logging.LogRecord) -> bool:
        if isinstance(record.msg, str):
            record.msg = mask_pans(record.msg)
        record.args = _mask_args(record.args)
        return True


class JsonFormatter(logging.Formatter):
    """One JSON object per record, with request fields when present."""

    def format(self, record: logging.LogRecord) -> str:
        payload: dict[str, object] = {
            "timestamp": datetime.fromtimestamp(record.created, UTC).isoformat(),
            "level": record.levelname,
            "logger": record.name,
            "message": mask_pans(record.getMessage()),
        }
        for key in _LOG_FIELDS:
            if hasattr(record, key):
                payload[key] = _mask_value(getattr(record, key))
        if record.exc_info:
            payload["exception"] = mask_pans(self.formatException(record.exc_info))
        return json.dumps(payload, ensure_ascii=False)


def _configure_logger(logger: logging.Logger) -> None:
    if any(isinstance(handler.formatter, JsonFormatter) for handler in logger.handlers):
        return
    handler = logging.StreamHandler()
    handler.setFormatter(JsonFormatter())
    handler.addFilter(PanMaskFilter())
    logger.addHandler(handler)
    logger.setLevel(logging.INFO)
    logger.propagate = False


def configure_logging() -> None:
    """Attach the JSON formatter and the PAN filter once."""
    _configure_logger(logging.getLogger("features"))
    _configure_logger(logging.getLogger("features.degradation"))


def _millis(value: timedelta | None) -> int | None:
    if value is None:
        return None
    return int(value.total_seconds() * 1000)


def _default_value(spec: FeatureSpec) -> float | None:
    if spec.default is None:
        return None
    return float(spec.default)


async def upsert_catalog(pool: AsyncConnectionPool[AsyncConnection[TupleRow]]) -> None:
    """Insert the code catalog. A second call leaves identical rows in place."""
    async with pool.connection() as conn, conn.transaction():
        async with conn.cursor() as cur:
            for spec in CATALOG:
                await cur.execute(
                    _UPSERT_DEFINITION,
                    (spec.name, spec.entity, spec.kind, spec.agg, _default_value(spec)),
                )
                await cur.execute(
                    _UPSERT_VERSION,
                    (spec.name, _CATALOG_VERSION, _millis(spec.window), _millis(spec.stale_after)),
                )


def _partition_count(described: object, topic: str) -> int | None:
    if not isinstance(described, list):
        return None
    for item in described:
        if not isinstance(item, dict) or item.get("topic") != topic:
            continue
        if item.get("error_code") not in (0, None):
            return None
        partitions = item.get("partitions")
        if not isinstance(partitions, list):
            return None
        return len(partitions)
    return None


async def _close_admin(admin: AIOKafkaAdminClient, logger: logging.Logger) -> None:
    try:
        await admin.close()
    except asyncio.CancelledError:
        current = asyncio.current_task()
        if current is not None and current.cancelling():
            raise
    except Exception:
        logger.warning("kafka admin close failed", exc_info=True)


async def _topic_partition_count(settings: Settings) -> int | None:
    """Return the partition count for ``raw_topic``, or None while Kafka is down."""
    logger = logging.getLogger("features")
    admin = AIOKafkaAdminClient(
        bootstrap_servers=settings.kafka_bootstrap,
        client_id="features-api",
    )
    try:
        await admin.start()
        described = await admin.describe_topics([settings.raw_topic])
        return _partition_count(described, settings.raw_topic)
    except Exception:
        logger.warning("kafka metadata check failed", exc_info=True)
        return None
    finally:
        await _close_admin(admin, logger)


async def assert_topic_partitions(settings: Settings) -> None:
    """Wait until ``transactions.raw`` exists, then require ``n_partitions``."""
    logger = logging.getLogger("features")
    backoff = settings.redis_backoff_s
    while True:
        count = await _topic_partition_count(settings)
        if count is None:
            logger.info("waiting for topic %s", settings.raw_topic)
            await asyncio.sleep(backoff)
            backoff = min(backoff * 2, settings.redis_backoff_max_s)
            continue
        if count != settings.n_partitions:
            msg = f"{settings.raw_topic} has {count} partitions, expected {settings.n_partitions}"
            raise RuntimeError(msg)
        return


async def _redis_ready(redis: Redis | None) -> bool:
    if redis is None:
        return False
    try:
        await asyncio.wait_for(redis.ping(), timeout=_REDIS_READY_TIMEOUT_S)
    except Exception:
        return False
    return True


async def _store_initialized(redis: Redis | None) -> bool:
    """True when ``fs:meta`` exists. Missing marker → fallback mode (T5.7)."""
    if redis is None:
        return False
    try:
        return bool(
            await asyncio.wait_for(redis.exists(meta_key()), timeout=_REDIS_READY_TIMEOUT_S)
        )
    except Exception:
        return False


async def _clickhouse_ready(reader: SnapshotReader | None) -> bool:
    if reader is None:
        return False
    try:
        async with asyncio.timeout(_CLICKHOUSE_READY_TIMEOUT_S):
            return await reader.ping()
    except Exception:
        return False


async def _postgres_ready(pool: AsyncConnectionPool[AsyncConnection[TupleRow]] | None) -> bool:
    if pool is None:
        return False
    try:
        await asyncio.wait_for(_probe_postgres(pool), timeout=_POSTGRES_READY_TIMEOUT_S)
    except Exception:
        return False
    return True


async def _probe_postgres(pool: AsyncConnectionPool[AsyncConnection[TupleRow]]) -> None:
    async with pool.connection() as conn:
        await conn.execute("SELECT 1")


def _probe_label(ok: bool) -> str:
    return "ok" if ok else "down"


async def _catalog_loop(
    pool: AsyncConnectionPool[AsyncConnection[TupleRow]],
    settings: Settings,
) -> None:
    """Open the pool and upsert the catalog; retry with backoff on failure."""
    logger = logging.getLogger("features")
    backoff = settings.redis_backoff_s
    while True:
        try:
            await pool.open(wait=True, timeout=_POOL_OPEN_TIMEOUT_S)
            await upsert_catalog(pool)
            logger.info("feature catalog upserted")
            return
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.warning("catalog upsert failed; retrying", exc_info=True)
            await asyncio.sleep(backoff)
            backoff = min(backoff * 2, settings.redis_backoff_max_s)


async def _partition_loop(app: FastAPI, settings: Settings) -> None:
    """Watch Kafka partition count without blocking process start (ADR-023)."""
    logger = logging.getLogger("features")
    backoff = settings.redis_backoff_s
    while True:
        try:
            count = await _topic_partition_count(settings)
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.warning("partition check failed; retrying", exc_info=True)
            count = None
        if count is None:
            logger.info("waiting for topic %s", settings.raw_topic)
            await asyncio.sleep(backoff)
            backoff = min(backoff * 2, settings.redis_backoff_max_s)
            continue
        if count != settings.n_partitions:
            app.state.partition_mismatch = True
            logger.error(
                "%s has %s partitions, expected %s",
                settings.raw_topic,
                count,
                settings.n_partitions,
            )
            await asyncio.sleep(backoff)
            backoff = min(backoff * 2, settings.redis_backoff_max_s)
            continue
        app.state.partition_mismatch = False
        logger.info("topic %s has %s partitions", settings.raw_topic, count)
        return


def _observe(metrics: ApiMetrics, outcome: str, started: float) -> None:
    metrics.request_duration.labels(outcome=outcome).observe(time.perf_counter() - started)


async def _from_fallback(
    request: Request,
    body: FeatureRequest,
    now: datetime,
    reason: str,
) -> tuple[dict[str, FeatureValue], str, str]:
    """Snapshot vector, or catalog defaults when the reader is down too."""
    reader = getattr(request.app.state, "reader", None)
    try:
        if reader is None:
            raise ConnectionError("clickhouse reader is not connected")
        snapshots = await reader.latest(body.card_token, body.merchant_id, now)
    except Exception:
        request.state.feature_reason = "both_stores_down"
        return fallback_values(body, {}, now), "none", "both_down"
    request.state.feature_reason = reason
    return fallback_values(body, snapshots, now), "fallback", "fallback"


def _log_request(body: FeatureRequest, request_id: object, started: float) -> None:
    logging.getLogger("features").info(
        "served features",
        extra={
            "request_id": str(request_id),
            "card_token": body.card_token,
            "merchant_id": body.merchant_id,
            "ts": body.ts.isoformat(),
            "latency_ms": int((time.perf_counter() - started) * 1000),
        },
    )


def _request_uuid(request: Request) -> UUID:
    raw = getattr(request.state, "request_id", None)
    if isinstance(raw, str):
        try:
            return UUID(raw)
        except ValueError:
            pass
    return uuid4()


def _component_for(reason: str) -> str:
    return _REASON_COMPONENT.get(reason, "none")


def _status_counts(features: Mapping[str, FeatureValue]) -> dict[str, int]:
    counts: dict[str, int] = {}
    for value in features.values():
        key = value.status.value
        counts[key] = counts.get(key, 0) + 1
    return counts


def _online_reason(features: Mapping[str, FeatureValue]) -> str | None:
    statuses = [value.status for value in features.values()]
    if not statuses or all(status is FeatureStatus.fresh for status in statuses):
        return None
    if any(status is FeatureStatus.stale for status in statuses):
        return "writer_lag"
    return "no_data"


def _degradation_reason(
    outcome: str,
    request: Request,
    features: Mapping[str, FeatureValue],
) -> str | None:
    if outcome == "ok":
        return _online_reason(features)
    reason = getattr(request.state, "feature_reason", None)
    return reason if isinstance(reason, str) else None


def _log_degraded(request_id: UUID, reason: str, features: Mapping[str, FeatureValue]) -> None:
    logging.getLogger("features.degradation").info(
        "degraded_response",
        extra={
            "request_id": str(request_id),
            "reason": reason,
            "component": _component_for(reason),
            "statuses": _status_counts(features),
        },
    )


@asynccontextmanager
async def _lifespan(app: FastAPI) -> AsyncIterator[None]:
    settings: Settings = app.state.settings
    start_metrics_server(settings.metrics_port, app.state.metrics.registry)
    configure_logging()
    logger = logging.getLogger("features")
    redis = Redis.from_url(
        settings.redis_url,
        decode_responses=True,
        socket_timeout=0.5,
        socket_connect_timeout=0.1,
        retry_on_timeout=False,
        retry=Retry(NoBackoff(), 0),
        retry_on_error=[],
    )
    pool: AsyncConnectionPool[AsyncConnection[TupleRow]] = AsyncConnectionPool(
        settings.database_url,
        min_size=1,
        max_size=4,
        open=False,
    )
    reader: SnapshotReader | None = None
    try:
        reader = await SnapshotReader.connect(settings)
    except Exception:
        logger.warning("clickhouse reader unavailable")
    app.state.redis = redis
    app.state.pool = pool
    app.state.reader = reader
    app.state.partition_mismatch = False
    tasks = [
        asyncio.create_task(_catalog_loop(pool, settings), name="features-catalog"),
        asyncio.create_task(_partition_loop(app, settings), name="features-partitions"),
    ]
    try:
        yield
    finally:
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        if reader is not None:
            await reader.aclose()
        try:
            await pool.close()
        except Exception:
            logger.warning("postgres pool close failed", exc_info=True)
        await redis.aclose()


def create_app(
    settings: Settings | None = None,
    *,
    metrics: ApiMetrics | None = None,
    include_test_routes: bool = False,
) -> FastAPI:
    """Build the feature API. Importing this module does not open connections."""
    app = FastAPI(
        title="Feature Store Features",
        version="1.0.0",
        description=API_DESCRIPTION,
        servers=[{"url": "http://localhost:8001"}],
        license_info={"name": "MIT", "identifier": "MIT"},
        openapi_tags=OPENAPI_TAGS,
        lifespan=_lifespan,
    )
    resolved = settings or Settings.from_env()
    app.state.settings = resolved
    app.state.metrics = API_METRICS if metrics is None else metrics
    app.state.breaker = CircuitBreaker(
        resolved.breaker_failures,
        resolved.breaker_open_s,
        resolved.breaker_close_after,
    )
    app.state.store_uninitialized = False
    app.state.partition_mismatch = False
    app.state.reader = None
    configure_logging()
    install_request_id_middleware(app)
    install_error_handlers(app)

    @app.get(
        "/health",
        tags=["ops"],
        summary="Health",
        description=HEALTH_DESCRIPTION,
        openapi_extra={"security": []},
        responses={
            200: {
                "description": "Process is running.",
                "content": {"application/json": {"example": HEALTH_EXAMPLE}},
            }
        },
    )
    async def health() -> dict[str, str]:
        return {"status": "ok"}

    @app.get(
        "/ready",
        tags=["ops"],
        summary="Ready",
        description=READY_DESCRIPTION,
        openapi_extra={"security": []},
        responses={
            200: {
                "description": "Redis (normal) or ClickHouse (fallback) can serve.",
                "content": {
                    "application/json": {
                        "examples": {
                            "normal": {"value": READY_OK},
                            "fallback": {"value": READY_FALLBACK},
                        }
                    }
                },
            },
            503: {
                "description": "Both stores are down, or the Kafka partition count mismatches.",
                "content": {"application/json": {"example": READY_DOWN}},
            },
        },
    )
    async def ready(request: Request) -> JSONResponse:
        redis_client = getattr(request.app.state, "redis", None)
        redis_ok, clickhouse_ok, postgres_ok = await asyncio.gather(
            _redis_ready(redis_client),
            _clickhouse_ready(getattr(request.app.state, "reader", None)),
            _postgres_ready(getattr(request.app.state, "pool", None)),
        )
        body: dict[str, str] = {
            "redis": _probe_label(redis_ok),
            "clickhouse": _probe_label(clickhouse_ok),
            "postgres": _probe_label(postgres_ok),
        }
        if getattr(request.app.state, "partition_mismatch", False):
            body["status"] = "not_ready"
            body["reason"] = "partition_mismatch"
            return JSONResponse(status_code=503, content=body)
        flag_uninit = getattr(request.app.state, "store_uninitialized", False)
        if flag_uninit:
            initialized = False
        elif redis_ok:
            initialized = await _store_initialized(redis_client)
        else:
            initialized = False
        if redis_ok and initialized:
            body["status"] = "ready"
            body["mode"] = "normal"
            return JSONResponse(status_code=200, content=body)
        if clickhouse_ok:
            body["status"] = "ready"
            body["mode"] = "fallback"
            return JSONResponse(status_code=200, content=body)
        body["status"] = "not_ready"
        return JSONResponse(status_code=503, content=body)

    @app.post(
        "/v1/features",
        response_model=FeatureResponse,
        tags=["features"],
        summary="Read features",
        description=FEATURES_DESCRIPTION,
        openapi_extra={"security": []},
        responses={
            200: {
                "description": "Feature vector.",
                "headers": {"X-Feature-Source": _FEATURE_SOURCE},
                "content": {"application/json": {"example": FEATURE_RESPONSE_EXAMPLE}},
            }
        },
    )
    async def post_features(
        body: Annotated[FeatureRequest, Body(openapi_examples=FEATURE_EXAMPLES)],
        request: Request,
        response: Response,
    ) -> FeatureResponse:
        started = time.perf_counter()
        request_id = _request_uuid(request)
        metrics: ApiMetrics = request.app.state.metrics
        breaker: CircuitBreaker = request.app.state.breaker
        settings: Settings = request.app.state.settings
        now = datetime.now(UTC)
        features: dict[str, FeatureValue]
        source = "online"
        outcome = "ok"
        settled = False
        try:
            if getattr(request.app.state, "store_uninitialized", False):
                features, source, outcome = await _from_fallback(
                    request, body, now, "store_uninitialized"
                )
                settled = True
            elif not breaker.allow():
                features, source, outcome = await _from_fallback(
                    request, body, now, "redis_breaker_open"
                )
                settled = True
            else:
                try:
                    async with asyncio.timeout(settings.redis_call_timeout_ms / 1000):
                        features = await serve(
                            request.app.state.redis,
                            body,
                            now=now,
                            n_partitions=settings.n_partitions,
                        )
                except StoreUninitialized:
                    settled = True
                    features, source, outcome = await _from_fallback(
                        request, body, now, "store_uninitialized"
                    )
                except ResponseError:
                    settled = True
                    _observe(metrics, "error", started)
                    _log_request(body, request_id, started)
                    raise
                except Exception as exc:
                    if not is_breaker_failure(exc):
                        raise
                    breaker.record_failure()
                    settled = True
                    reason = (
                        "redis_timeout"
                        if isinstance(exc, (TimeoutError, RedisTimeoutError))
                        else "redis_connection"
                    )
                    features, source, outcome = await _from_fallback(request, body, now, reason)
                else:
                    breaker.record_success()
                    settled = True
        finally:
            if not settled:
                breaker.abandon()
        response.headers["X-Feature-Source"] = source
        for name, value in features.items():
            metrics.values.labels(feature=name, status=value.status.value).inc()
        _observe(metrics, outcome, started)
        _log_request(body, request_id, started)
        degraded = _degradation_reason(outcome, request, features)
        if degraded is not None:
            metrics.degraded_responses.labels(reason=degraded).inc()
            _log_degraded(request_id, degraded, features)
        return FeatureResponse(request_id=request_id, features=features)

    if include_test_routes:

        @app.get("/__test__/boom")
        async def boom() -> None:
            raise RuntimeError("boom pan 4111111111111111")

    _bind_openapi(app)
    return app


def _bind_openapi(app: FastAPI) -> None:
    def openapi() -> dict[str, Any]:
        cached = app.openapi_schema
        if isinstance(cached, dict):
            return cached
        schema = get_openapi(
            title=app.title,
            version=app.version,
            description=app.description,
            routes=app.routes,
            tags=app.openapi_tags,
            servers=app.servers,
            license_info=app.license_info,
        )
        finalize_documented_openapi(
            schema,
            tags=OPENAPI_TAGS,
            errors=ERROR_CODES,
            public=True,
        )
        apply_response_examples(schema)
        app.openapi_schema = schema
        return schema

    app.openapi = openapi  # type: ignore[method-assign]


def export_openapi(path: str) -> None:
    """Write the OpenAPI document. This does not connect to Redis or Postgres."""
    destination = Path(path)
    destination.parent.mkdir(parents=True, exist_ok=True)
    destination.write_text(json.dumps(app.openapi(), indent=2) + "\n", encoding="utf-8")


def main() -> None:
    import os

    workers = int(os.environ.get("FEATURES_API_WORKERS", "1"))
    # Import string is required when workers > 1 (each worker loads the app).
    if workers <= 1:
        uvicorn.run(
            app,
            host="0.0.0.0",  # noqa: S104
            port=_PORT,
            loop="uvloop",
            http="httptools",
        )
        return
    uvicorn.run(
        "features.api:app",
        host="0.0.0.0",  # noqa: S104
        port=_PORT,
        workers=workers,
        loop="uvloop",
        http="httptools",
    )


app = create_app()


if __name__ == "__main__":
    main()
