"""T5.7 fs:meta store initialization marker."""

import logging
from unittest.mock import AsyncMock, MagicMock

import pytest
from fakeredis import FakeAsyncRedis
from httpx import ASGITransport, AsyncClient
from prometheus_client import CollectorRegistry
from support import BASE, load_ready_script, make_event, seed_store_meta

from features.api import create_app
from features.fallback import Snapshot
from features.metrics import api_metrics, worker_metrics
from features.settings import Settings
from features.windows import meta_key, to_epoch_ms, watermark_key
from features.worker import OnlineWriter, apply_event, load_script, write_store_meta
from schemas import FeatureStatus


class _SnapshotReader:
    async def ping(self) -> bool:
        return True

    async def latest(self, *_args: object, **_kwargs: object) -> dict[str, Snapshot | None]:
        from datetime import UTC, datetime

        when = datetime(2026, 6, 1, tzinfo=UTC)
        return {"card": Snapshot(when, when, {"card_cnt_1m": 5}), "merchant": None}


def _body() -> dict[str, object]:
    return {
        "card_token": "card-1",
        "merchant_id": "m-1",
        "ts": "2026-06-01T12:00:00Z",
    }


async def test_apply_without_meta_returns_uninitialized_and_writes_nothing() -> None:
    redis = FakeAsyncRedis(decode_responses=True)
    sha = await load_script(redis)
    event = make_event()
    now_ms = to_epoch_ms(BASE)
    before = await redis.dbsize()
    assert await apply_event(redis, sha, event, partition=0, offset=1, now_ms=now_ms) == (
        "uninitialized"
    )
    assert await redis.dbsize() == before
    assert await redis.exists(meta_key()) == 0
    assert await redis.exists(watermark_key(0)) == 0


async def test_apply_with_meta_still_applies() -> None:
    redis = FakeAsyncRedis(decode_responses=True)
    sha = await load_ready_script(redis)
    event = make_event()
    assert (
        await apply_event(redis, sha, event, partition=1, offset=3, now_ms=to_epoch_ms(BASE))
        == "applied"
    )
    assert await redis.hget(meta_key(), "source") == "bootstrap"


async def test_heartbeat_skips_when_meta_missing() -> None:
    redis = FakeAsyncRedis(decode_responses=True)
    writer = OnlineWriter(
        Settings(metrics_port=0),
        redis,
        consumer=MagicMock(),
        producer=MagicMock(),
        now_ms=lambda: to_epoch_ms(BASE),
        metrics=worker_metrics(CollectorRegistry()),
    )
    tp = MagicMock()
    tp.topic = "transactions.raw"
    tp.partition = 0
    writer.consumer.assignment = MagicMock(return_value={tp})
    writer.consumer.end_offsets = AsyncMock(return_value={tp: 5})
    writer.consumer.position = AsyncMock(return_value=5)
    await writer.heartbeat_once()
    assert await redis.exists(watermark_key(0)) == 0


async def test_heartbeat_writes_when_meta_present() -> None:
    redis = FakeAsyncRedis(decode_responses=True)
    await seed_store_meta(redis)
    writer = OnlineWriter(
        Settings(metrics_port=0),
        redis,
        consumer=MagicMock(),
        producer=MagicMock(),
        now_ms=lambda: to_epoch_ms(BASE),
        metrics=worker_metrics(CollectorRegistry()),
    )
    tp = MagicMock()
    tp.topic = "transactions.raw"
    tp.partition = 2
    writer.consumer.assignment = MagicMock(return_value={tp})
    writer.consumer.end_offsets = AsyncMock(return_value={tp: 1})
    writer.consumer.position = AsyncMock(return_value=1)
    await writer.heartbeat_once()
    assert await redis.hget(watermark_key(2), "as_of_ms") == str(to_epoch_ms(BASE))


async def test_ensure_store_meta_bootstraps_without_committed_offsets() -> None:
    redis = FakeAsyncRedis(decode_responses=True)
    registry = CollectorRegistry()
    metrics = worker_metrics(registry)
    writer = OnlineWriter(
        Settings(metrics_port=0),
        redis,
        consumer=MagicMock(),
        producer=MagicMock(),
        now_ms=lambda: 1_700_000_000_000,
        metrics=metrics,
    )
    tp = MagicMock()
    tp.topic = "transactions.raw"
    tp.partition = 0
    writer.consumer.committed = AsyncMock(return_value=None)
    await writer._ensure_store_meta([tp])
    assert await redis.hget(meta_key(), "source") == "bootstrap"
    assert registry.get_sample_value("features_store_uninitialized") == 0
    assert writer._store_halted is False


async def test_ensure_store_meta_halts_when_offsets_exist_without_meta(
    caplog: pytest.LogCaptureFixture,
) -> None:
    redis = FakeAsyncRedis(decode_responses=True)
    registry = CollectorRegistry()
    metrics = worker_metrics(registry)
    writer = OnlineWriter(
        Settings(metrics_port=0),
        redis,
        consumer=MagicMock(),
        producer=MagicMock(),
        metrics=metrics,
    )
    tp = MagicMock()
    tp.topic = "transactions.raw"
    tp.partition = 0
    writer.consumer.committed = AsyncMock(return_value=10)
    caplog.set_level(logging.ERROR, logger="features")
    await writer._ensure_store_meta([tp])
    assert writer._store_halted is True
    assert registry.get_sample_value("features_store_uninitialized") == 1
    assert any("make rebuild" in record.getMessage() for record in caplog.records)


async def test_api_missing_meta_falls_back_without_breaker() -> None:
    redis = FakeAsyncRedis(decode_responses=True)
    app = create_app(Settings(metrics_port=0), metrics=api_metrics())
    app.state.redis = redis
    app.state.pool = MagicMock()
    app.state.reader = _SnapshotReader()
    transport = ASGITransport(app=app)
    async with AsyncClient(transport=transport, base_url="http://test") as client:
        response = await client.post("/v1/features", json=_body())
        ready = await client.get("/ready")
    assert response.status_code == 200
    assert response.headers["x-feature-source"] == "fallback"
    assert response.json()["features"]["card_cnt_1m"]["status"] == FeatureStatus.fallback.value
    assert app.state.breaker.state == "closed"
    assert ready.status_code == 200
    assert ready.json()["mode"] == "fallback"


async def test_api_with_meta_serves_online_defaults() -> None:
    redis = FakeAsyncRedis(decode_responses=True)
    await write_store_meta(redis, source="bootstrap", now_ms=to_epoch_ms(BASE))
    app = create_app(Settings(metrics_port=0), metrics=api_metrics())
    app.state.redis = redis
    app.state.pool = MagicMock()
    app.state.reader = _SnapshotReader()
    transport = ASGITransport(app=app)
    async with AsyncClient(transport=transport, base_url="http://test") as client:
        response = await client.post("/v1/features", json=_body())
        ready = await client.get("/ready")
    assert response.status_code == 200
    assert response.headers["x-feature-source"] == "online"
    assert ready.json()["mode"] == "normal"


class StopHalt(Exception):
    pass


async def _stop_on_halt(_seconds: float) -> None:
    raise StopHalt


async def test_flushall_halts_apply_and_skips_heartbeat() -> None:
    """FLUSHALL mid-flight: no new wm:*, apply stays uninitialized (T5.7)."""
    redis = FakeAsyncRedis(decode_responses=True)
    sha = await load_ready_script(redis)
    event = make_event()
    assert (
        await apply_event(redis, sha, event, partition=0, offset=1, now_ms=to_epoch_ms(BASE))
        == "applied"
    )
    assert await redis.exists(watermark_key(0)) == 1
    await redis.flushdb()
    assert await redis.exists(meta_key()) == 0
    assert (
        await apply_event(redis, sha, event, partition=0, offset=2, now_ms=to_epoch_ms(BASE))
        == "uninitialized"
    )
    assert await redis.exists(watermark_key(0)) == 0

    class _Consumer:
        def __init__(self) -> None:
            self.paused: list[object] = []
            self.getmany_calls = 0

        def assignment(self) -> set[object]:
            tp = MagicMock()
            tp.topic = "transactions.raw"
            tp.partition = 0
            return {tp}

        def pause(self, *parts: object) -> None:
            self.paused.extend(parts)

        def resume(self, *parts: object) -> None:
            _ = parts

        async def getmany(
            self, *, timeout_ms: int = 0, max_records: int = 0
        ) -> dict[object, list[object]]:
            _ = (timeout_ms, max_records)
            self.getmany_calls += 1
            await _stop_on_halt(timeout_ms / 1000)
            return {}

        async def end_offsets(self, assignment: object) -> dict[object, int]:
            return {tp: 0 for tp in assignment}  # type: ignore[union-attr]

        async def position(self, tp: object) -> int:
            _ = tp
            return 0

    consumer = _Consumer()
    writer = OnlineWriter(
        Settings(metrics_port=0),
        redis,
        consumer=consumer,  # type: ignore[arg-type]
        producer=MagicMock(),
        now_ms=lambda: to_epoch_ms(BASE),
        sleep=_stop_on_halt,
        metrics=worker_metrics(CollectorRegistry()),
    )
    await writer.heartbeat_once()
    assert await redis.exists(watermark_key(0)) == 0
    record = MagicMock()
    record.value = event.to_bytes()
    record.partition = 0
    record.offset = 2
    record.topic = "transactions.raw"
    with pytest.raises(StopHalt):
        await writer.handle(record)
    assert writer._store_halted is True
    assert writer.counters.applied == 0
    assert consumer.getmany_calls >= 1
    assert consumer.paused
