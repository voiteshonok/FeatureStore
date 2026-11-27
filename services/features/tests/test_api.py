import json
import logging
from datetime import UTC, datetime

import pytest
from fakeredis import FakeAsyncRedis
from httpx import ASGITransport, AsyncClient
from prometheus_client import CollectorRegistry
from redis.exceptions import ConnectionError as RedisConnectionError
from redis.exceptions import ResponseError
from support import seed_store_meta

from features.api import JsonFormatter, _partition_count, create_app
from features.fallback import Snapshot
from features.metrics import ApiMetrics, api_metrics
from features.settings import Settings
from schemas import CATALOG


class _Raise:
    def __init__(self, exc: BaseException) -> None:
        self.exc = exc

    def pipeline(self, *, transaction: bool = False) -> object:
        raise self.exc


class _SnapshotReader:
    def __init__(self, *, fail: bool = False) -> None:
        self.fail = fail

    async def ping(self) -> bool:
        if self.fail:
            return False
        return True

    async def latest(
        self,
        card_token: str | None,
        merchant_id: str | None,
        now: object,
    ) -> dict[str, Snapshot | None]:
        _ = (card_token, merchant_id, now)
        if self.fail:
            raise OSError("clickhouse down")
        when = datetime(2026, 6, 1, tzinfo=UTC)
        return {"card": Snapshot(when, when, {"card_cnt_1m": 5}), "merchant": None}


class _RedisDown:
    async def ping(self) -> bool:
        raise RedisConnectionError("down")

    def pipeline(self, *, transaction: bool = False) -> object:
        raise RedisConnectionError("down")


class _RedisUp:
    async def ping(self) -> bool:
        return True

    async def exists(self, *_keys: object) -> int:
        return 1


class _Connection:
    def __init__(self, *, fail: bool) -> None:
        self.fail = fail

    async def __aenter__(self) -> "_Connection":
        return self

    async def __aexit__(self, *args: object) -> None:
        return None

    async def execute(self, _query: str) -> None:
        if self.fail:
            raise OSError("down")


class _Pool:
    def __init__(self, *, fail: bool = False) -> None:
        self.fail = fail

    def connection(self) -> _Connection:
        return _Connection(fail=self.fail)


def _app(
    redis: object,
    pool: object | None = None,
    metrics: ApiMetrics | None = None,
) -> object:
    app = create_app(Settings(metrics_port=0), metrics=metrics)
    app.state.redis = redis
    app.state.pool = pool or _Pool()
    return app


def _body() -> dict[str, object]:
    return {
        "card_token": "card-1",
        "merchant_id": "m-1",
        "ts": "2026-06-01T12:00:00Z",
    }


async def test_health_does_not_check_dependencies() -> None:
    app = create_app(Settings())
    transport = ASGITransport(app=app)
    async with AsyncClient(transport=transport, base_url="http://test") as client:
        response = await client.get("/health")
    assert response.status_code == 200
    assert response.json() == {"status": "ok"}


async def test_ready_falls_back_when_redis_is_down() -> None:
    app = _app(_RedisDown(), _Pool())
    app.state.reader = _SnapshotReader()
    transport = ASGITransport(app=app)
    async with AsyncClient(transport=transport, base_url="http://test") as client:
        response = await client.get("/ready")
    assert response.status_code == 200
    body = response.json()
    assert body["status"] == "ready"
    assert body["mode"] == "fallback"
    assert body["redis"] == "down"
    assert body["clickhouse"] == "ok"
    assert body["postgres"] == "ok"


async def test_ready_keeps_normal_when_postgres_is_down() -> None:
    app = _app(_RedisUp(), _Pool(fail=True))
    app.state.reader = _SnapshotReader()
    transport = ASGITransport(app=app)
    async with AsyncClient(transport=transport, base_url="http://test") as client:
        response = await client.get("/ready")
    assert response.status_code == 200
    body = response.json()
    assert body["status"] == "ready"
    assert body["mode"] == "normal"
    assert body["redis"] == "ok"
    assert body["clickhouse"] == "ok"
    assert body["postgres"] == "down"


async def test_ready_is_ok_when_stores_pass() -> None:
    app = _app(_RedisUp(), _Pool())
    app.state.reader = _SnapshotReader()
    transport = ASGITransport(app=app)
    async with AsyncClient(transport=transport, base_url="http://test") as client:
        response = await client.get("/ready")
    assert response.status_code == 200
    assert response.json() == {
        "status": "ready",
        "mode": "normal",
        "redis": "ok",
        "clickhouse": "ok",
        "postgres": "ok",
    }


async def test_ready_is_503_when_both_stores_are_down() -> None:
    app = _app(_RedisDown(), _Pool())
    app.state.reader = _SnapshotReader(fail=True)
    transport = ASGITransport(app=app)
    async with AsyncClient(transport=transport, base_url="http://test") as client:
        response = await client.get("/ready")
    assert response.status_code == 503
    body = response.json()
    assert body["status"] == "not_ready"
    assert body["redis"] == "down"
    assert body["clickhouse"] == "down"
    assert "mode" not in body


async def test_ready_reports_partition_mismatch() -> None:
    app = _app(_RedisUp(), _Pool())
    app.state.reader = _SnapshotReader()
    app.state.partition_mismatch = True
    transport = ASGITransport(app=app)
    async with AsyncClient(transport=transport, base_url="http://test") as client:
        response = await client.get("/ready")
    assert response.status_code == 503
    body = response.json()
    assert body["status"] == "not_ready"
    assert body["reason"] == "partition_mismatch"


async def test_nine_feature_values_are_counted_with_their_status() -> None:
    registry = CollectorRegistry()
    redis = FakeAsyncRedis(decode_responses=True)
    await seed_store_meta(redis)
    app = _app(redis, metrics=api_metrics(registry))
    transport = ASGITransport(app=app)
    async with AsyncClient(transport=transport, base_url="http://test") as client:
        response = await client.post("/v1/features", json=_body())
    assert response.status_code == 200
    features = response.json()["features"]
    assert len(features) == 9
    for name, payload in features.items():
        status = payload["status"]
        assert status == "default"
        assert (
            registry.get_sample_value(
                "features_values_total",
                {"feature": name, "status": status},
            )
            == 1
        )
    counted = sum(
        sample.value
        for family in registry.collect()
        for sample in family.samples
        if sample.name == "features_values_total"
    )
    assert counted == 9


async def test_redis_error_records_outcome_fallback() -> None:
    registry = CollectorRegistry()
    app = _app(_RedisDown(), metrics=api_metrics(registry))
    app.state.reader = _SnapshotReader()
    transport = ASGITransport(app=app)
    async with AsyncClient(transport=transport, base_url="http://test") as client:
        response = await client.post("/v1/features", json=_body())
    assert response.status_code == 200
    assert response.headers["x-feature-source"] == "fallback"
    assert response.json()["features"]["card_cnt_1m"]["status"] == "fallback"
    assert (
        registry.get_sample_value(
            "features_request_duration_seconds_count",
            {"outcome": "fallback"},
        )
        == 1
    )
    assert (
        registry.get_sample_value(
            "features_request_duration_seconds_count",
            {"outcome": "ok"},
        )
        is None
    )
    assert (
        registry.get_sample_value(
            "features_values_total",
            {"feature": "card_cnt_1m", "status": "fallback"},
        )
        == 1
    )


async def test_both_stores_down_returns_defaults() -> None:
    app = _app(_RedisDown())
    app.state.reader = _SnapshotReader(fail=True)
    transport = ASGITransport(app=app)
    async with AsyncClient(transport=transport, base_url="http://test") as client:
        response = await client.post("/v1/features", json=_body())
    assert response.status_code == 200
    assert response.headers["x-feature-source"] == "none"
    statuses = {name: item["status"] for name, item in response.json()["features"].items()}
    assert set(statuses.values()) == {"default"}


async def test_response_error_is_internal() -> None:
    app = _app(_Raise(ResponseError("WRONGTYPE")))
    transport = ASGITransport(app=app)
    async with AsyncClient(transport=transport, base_url="http://test") as client:
        response = await client.post("/v1/features", json=_body())
    assert response.status_code == 500
    assert response.json()["type"] == "internal_error"
    assert response.json()["status"] == 500
    assert "x-feature-source" not in response.headers
    assert app.state.breaker.state == "closed"


async def test_request_log_carries_the_request_id(
    caplog: pytest.LogCaptureFixture,
) -> None:
    caplog.set_level(logging.INFO, logger="features")
    redis = FakeAsyncRedis(decode_responses=True)
    await seed_store_meta(redis)
    app = _app(redis)
    transport = ASGITransport(app=app)
    async with AsyncClient(transport=transport, base_url="http://test") as client:
        response = await client.post("/v1/features", json=_body())
    assert response.status_code == 200
    request_id = response.json()["request_id"]
    assert set(response.json()["features"]) == {spec.name for spec in CATALOG}
    matched = [
        record for record in caplog.records if getattr(record, "request_id", None) == request_id
    ]
    assert matched
    record = matched[0]
    assert getattr(record, "card_token", None) == "card-1"
    assert getattr(record, "merchant_id", None) == "m-1"
    assert isinstance(getattr(record, "latency_ms", None), int)


def test_formatter_masks_a_pan() -> None:
    record = logging.LogRecord(
        name="features",
        level=logging.INFO,
        pathname=__file__,
        lineno=1,
        msg="pan 4111111111111111",
        args=(),
        exc_info=None,
    )
    payload = json.loads(JsonFormatter().format(record))
    assert "4111111111111111" not in payload["message"]
    assert "411111" in payload["message"]
    assert "1111" in payload["message"]


def test_partition_count_ignores_an_unknown_topic() -> None:
    described = [
        {
            "topic": "transactions.raw",
            "error_code": 0,
            "partitions": [{}, {}, {}, {}],
        }
    ]
    assert _partition_count(described, "transactions.raw") == 4
    missing = [{"topic": "transactions.raw", "error_code": 3, "partitions": []}]
    assert _partition_count(missing, "transactions.raw") is None
    assert _partition_count([], "transactions.raw") is None


def test_partition_count_must_be_positive() -> None:
    with pytest.raises(ValueError, match="n_partitions"):
        Settings(n_partitions=0)
