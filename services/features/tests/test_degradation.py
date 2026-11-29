"""US-3.4 degradation journal on non-fresh feature responses."""

import logging
from uuid import UUID, uuid4

import pytest
from fakeredis import FakeAsyncRedis
from httpx import ASGITransport, AsyncClient
from prometheus_client import CollectorRegistry
from pytest import MonkeyPatch
from redis.exceptions import ConnectionError as RedisConnectionError
from redis.exceptions import TimeoutError as RedisTimeoutError

from features.api import create_app
from features.fallback import Snapshot
from features.metrics import api_metrics
from features.settings import Settings
from schemas import CATALOG, FeatureStatus, FeatureValue


class _SnapshotReader:
    def __init__(self, *, fail: bool = False) -> None:
        self.fail = fail

    async def latest(
        self,
        card_token: str | None,
        merchant_id: str | None,
        now: object,
    ) -> dict[str, Snapshot | None]:
        _ = (card_token, merchant_id, now)
        if self.fail:
            raise OSError("clickhouse down")
        from datetime import UTC, datetime

        when = datetime(2026, 6, 1, tzinfo=UTC)
        return {"card": Snapshot(when, when, {"card_cnt_1m": 5}), "merchant": None}


class _Raise:
    def __init__(self, exc: BaseException) -> None:
        self.exc = exc

    def pipeline(self, *, transaction: bool = False) -> object:
        _ = transaction
        raise self.exc


class _Pool:
    def connection(self) -> object:
        raise AssertionError("postgres is unused in degradation tests")


def _app(redis: object, metrics: object | None = None) -> object:
    app = create_app(Settings(metrics_port=0), metrics=metrics)  # type: ignore[arg-type]
    app.state.redis = redis
    app.state.pool = _Pool()
    return app


def _body() -> dict[str, object]:
    return {
        "card_token": "card-1",
        "merchant_id": "m-1",
        "ts": "2026-06-01T12:00:00Z",
    }


def _vector(*statuses: FeatureStatus) -> dict[str, FeatureValue]:
    names = [spec.name for spec in CATALOG]
    chosen = list(statuses)
    while len(chosen) < len(names):
        chosen.append(statuses[-1] if statuses else FeatureStatus.fresh)
    return {
        name: FeatureValue(value=1.0, status=status)
        for name, status in zip(names, chosen, strict=False)
    }


def _degraded(caplog: pytest.LogCaptureFixture) -> list[logging.LogRecord]:
    return [
        record
        for record in caplog.records
        if record.name == "features.degradation" and record.getMessage() == "degraded_response"
    ]


async def _post(
    app: object,
    *,
    headers: dict[str, str] | None = None,
) -> object:
    transport = ASGITransport(app=app)
    async with AsyncClient(transport=transport, base_url="http://test") as client:
        return await client.post("/v1/features", json=_body(), headers=headers)


def _open_breaker(app: object) -> None:
    breaker = app.state.breaker
    for _ in range(Settings().breaker_failures):
        assert breaker.allow()
        breaker.record_failure()
    assert breaker.state == "open"


@pytest.fixture
def degradation_log(caplog: pytest.LogCaptureFixture) -> pytest.LogCaptureFixture:
    caplog.set_level(logging.INFO, logger="features.degradation")
    return caplog


async def test_all_fresh_skips_the_journal(
    degradation_log: pytest.LogCaptureFixture,
    monkeypatch: MonkeyPatch,
) -> None:
    registry = CollectorRegistry()
    app = _app(FakeAsyncRedis(decode_responses=True), metrics=api_metrics(registry))

    async def _fresh(*_args: object, **_kwargs: object) -> dict[str, FeatureValue]:
        return _vector(FeatureStatus.fresh)

    monkeypatch.setattr("features.api.serve", _fresh)
    response = await _post(app)
    assert response.status_code == 200
    assert _degraded(degradation_log) == []
    assert (
        registry.get_sample_value(
            "features_degraded_responses_total",
            {"reason": "no_data"},
        )
        is None
    )


async def test_online_defaults_are_no_data(
    degradation_log: pytest.LogCaptureFixture,
    monkeypatch: MonkeyPatch,
) -> None:
    registry = CollectorRegistry()
    app = _app(FakeAsyncRedis(decode_responses=True), metrics=api_metrics(registry))

    async def _defaults(*_args: object, **_kwargs: object) -> dict[str, FeatureValue]:
        return _vector(FeatureStatus.default)

    monkeypatch.setattr("features.api.serve", _defaults)
    response = await _post(app)
    assert response.status_code == 200
    records = _degraded(degradation_log)
    assert len(records) == 1
    assert getattr(records[0], "reason", None) == "no_data"
    assert getattr(records[0], "component", None) == "none"
    assert getattr(records[0], "statuses", None) == {"default": 9}
    assert (
        registry.get_sample_value(
            "features_degraded_responses_total",
            {"reason": "no_data"},
        )
        == 1
    )


async def test_online_stale_is_writer_lag(
    degradation_log: pytest.LogCaptureFixture,
    monkeypatch: MonkeyPatch,
) -> None:
    registry = CollectorRegistry()
    app = _app(FakeAsyncRedis(decode_responses=True), metrics=api_metrics(registry))

    async def _stale(*_args: object, **_kwargs: object) -> dict[str, FeatureValue]:
        return _vector(FeatureStatus.stale, FeatureStatus.fresh)

    monkeypatch.setattr("features.api.serve", _stale)
    response = await _post(app)
    assert response.status_code == 200
    records = _degraded(degradation_log)
    assert len(records) == 1
    assert getattr(records[0], "reason", None) == "writer_lag"
    assert getattr(records[0], "component", None) == "features-worker"
    assert getattr(records[0], "statuses", None) == {"stale": 1, "fresh": 8}
    assert (
        registry.get_sample_value(
            "features_degraded_responses_total",
            {"reason": "writer_lag"},
        )
        == 1
    )


async def test_store_uninitialized_is_journaled(
    degradation_log: pytest.LogCaptureFixture,
) -> None:
    registry = CollectorRegistry()
    app = _app(FakeAsyncRedis(decode_responses=True), metrics=api_metrics(registry))
    app.state.store_uninitialized = True
    app.state.reader = _SnapshotReader()
    response = await _post(app)
    assert response.status_code == 200
    assert response.headers["x-feature-source"] == "fallback"
    records = _degraded(degradation_log)
    assert len(records) == 1
    assert getattr(records[0], "reason", None) == "store_uninitialized"
    assert getattr(records[0], "component", None) == "redis"
    assert (
        registry.get_sample_value(
            "features_degraded_responses_total",
            {"reason": "store_uninitialized"},
        )
        == 1
    )


async def test_breaker_open_is_journaled(
    degradation_log: pytest.LogCaptureFixture,
) -> None:
    registry = CollectorRegistry()
    app = _app(FakeAsyncRedis(decode_responses=True), metrics=api_metrics(registry))
    app.state.reader = _SnapshotReader()
    _open_breaker(app)
    response = await _post(app)
    assert response.status_code == 200
    assert response.headers["x-feature-source"] == "fallback"
    records = _degraded(degradation_log)
    assert len(records) == 1
    assert getattr(records[0], "reason", None) == "redis_breaker_open"
    assert getattr(records[0], "component", None) == "redis"
    assert (
        registry.get_sample_value(
            "features_degraded_responses_total",
            {"reason": "redis_breaker_open"},
        )
        == 1
    )


@pytest.mark.parametrize(
    ("exc", "reason"),
    [
        (TimeoutError("slow"), "redis_timeout"),
        (RedisTimeoutError("slow"), "redis_timeout"),
        (RedisConnectionError("down"), "redis_connection"),
    ],
)
async def test_redis_failure_reasons(
    degradation_log: pytest.LogCaptureFixture,
    exc: BaseException,
    reason: str,
) -> None:
    registry = CollectorRegistry()
    app = _app(_Raise(exc), metrics=api_metrics(registry))
    app.state.reader = _SnapshotReader()
    response = await _post(app)
    assert response.status_code == 200
    assert response.headers["x-feature-source"] == "fallback"
    records = _degraded(degradation_log)
    assert len(records) == 1
    assert getattr(records[0], "reason", None) == reason
    assert getattr(records[0], "component", None) == "redis"
    assert (
        registry.get_sample_value(
            "features_degraded_responses_total",
            {"reason": reason},
        )
        == 1
    )


async def test_both_stores_down_is_journaled(
    degradation_log: pytest.LogCaptureFixture,
) -> None:
    registry = CollectorRegistry()
    app = _app(_Raise(RedisConnectionError("down")), metrics=api_metrics(registry))
    app.state.reader = _SnapshotReader(fail=True)
    response = await _post(app)
    assert response.status_code == 200
    assert response.headers["x-feature-source"] == "none"
    records = _degraded(degradation_log)
    assert len(records) == 1
    assert getattr(records[0], "reason", None) == "both_stores_down"
    assert getattr(records[0], "component", None) == "none"
    assert getattr(records[0], "statuses", None) == {"default": 9}
    assert (
        registry.get_sample_value(
            "features_degraded_responses_total",
            {"reason": "both_stores_down"},
        )
        == 1
    )


async def test_gateway_request_id_is_reused(
    degradation_log: pytest.LogCaptureFixture,
) -> None:
    request_id = str(uuid4())
    app = _app(_Raise(RedisConnectionError("down")))
    app.state.reader = _SnapshotReader()
    response = await _post(app, headers={"X-Request-ID": request_id})
    assert response.status_code == 200
    assert response.json()["request_id"] == request_id
    assert response.headers["x-request-id"] == request_id
    records = _degraded(degradation_log)
    assert len(records) == 1
    assert getattr(records[0], "request_id", None) == request_id
    UUID(request_id)


async def test_invalid_request_id_falls_back_to_uuid4(
    degradation_log: pytest.LogCaptureFixture,
    monkeypatch: MonkeyPatch,
) -> None:
    app = _app(FakeAsyncRedis(decode_responses=True))

    async def _defaults(*_args: object, **_kwargs: object) -> dict[str, FeatureValue]:
        return _vector(FeatureStatus.default)

    monkeypatch.setattr("features.api.serve", _defaults)
    response = await _post(app, headers={"X-Request-ID": "not-a-uuid"})
    assert response.status_code == 200
    body_id = response.json()["request_id"]
    UUID(body_id)
    assert body_id != "not-a-uuid"
    records = _degraded(degradation_log)
    assert len(records) == 1
    assert getattr(records[0], "request_id", None) == body_id
