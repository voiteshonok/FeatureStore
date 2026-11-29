"""features-api /ready without cascade (ADR-023 / T5.6)."""

import asyncio
from contextlib import asynccontextmanager
from datetime import UTC, datetime
from typing import Any

from fakeredis import FakeAsyncRedis
from httpx import ASGITransport, AsyncClient
from pytest import MonkeyPatch
from support import seed_store_meta

from features.api import _lifespan, create_app
from features.fallback import Snapshot
from features.settings import Settings


class _SnapshotReader:
    def __init__(self, *, fail: bool = False) -> None:
        self.fail = fail

    async def ping(self) -> bool:
        return not self.fail

    async def aclose(self) -> None:
        return None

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
        raise ConnectionError("down")

    def pipeline(self, *, transaction: bool = False) -> object:
        _ = transaction
        raise ConnectionError("down")


class _RedisUp:
    async def ping(self) -> bool:
        return True

    async def exists(self, *_keys: object) -> int:
        return 1


class _Pool:
    def __init__(self, *, fail: bool = False) -> None:
        self.fail = fail

    def connection(self) -> object:
        return _Connection(fail=self.fail)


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


def _app(redis: object, *, reader: object | None = None, pool: object | None = None) -> Any:
    app = create_app(Settings(metrics_port=0))
    app.state.redis = redis
    app.state.pool = pool if pool is not None else _Pool()
    app.state.reader = reader
    return app


def _body() -> dict[str, object]:
    return {
        "card_token": "card-1",
        "merchant_id": "m-1",
        "ts": "2026-06-01T12:00:00Z",
    }


async def test_uninitialized_store_uses_fallback_mode() -> None:
    app = _app(FakeAsyncRedis(decode_responses=True), reader=_SnapshotReader())
    app.state.store_uninitialized = True
    transport = ASGITransport(app=app)
    async with AsyncClient(transport=transport, base_url="http://test") as client:
        response = await client.get("/ready")
    assert response.status_code == 200
    assert response.json()["mode"] == "fallback"
    assert response.json()["redis"] == "ok"


async def test_missing_fs_meta_uses_fallback_mode() -> None:
    """Production truth is EXISTS fs:meta, not only the process flag (T5.7)."""
    redis = FakeAsyncRedis(decode_responses=True)
    app = _app(redis, reader=_SnapshotReader())
    transport = ASGITransport(app=app)
    async with AsyncClient(transport=transport, base_url="http://test") as client:
        missing = await client.get("/ready")
        await seed_store_meta(redis)
        present = await client.get("/ready")
    assert missing.status_code == 200
    assert missing.json()["mode"] == "fallback"
    assert present.status_code == 200
    assert present.json()["mode"] == "normal"


async def test_both_stores_down_still_serves_defaults() -> None:
    app = _app(_RedisDown(), reader=_SnapshotReader(fail=True))
    transport = ASGITransport(app=app)
    async with AsyncClient(transport=transport, base_url="http://test") as client:
        ready = await client.get("/ready")
        features = await client.post("/v1/features", json=_body())
    assert ready.status_code == 503
    assert features.status_code == 200
    assert features.headers["x-feature-source"] == "none"
    statuses = {name: item["status"] for name, item in features.json()["features"].items()}
    assert set(statuses.values()) == {"default"}


async def test_lifespan_yields_without_waiting_on_kafka_or_postgres(
    monkeypatch: MonkeyPatch,
) -> None:
    hang = asyncio.Event()

    class _HangPool:
        async def open(self, **_kwargs: object) -> None:
            await hang.wait()

        async def close(self) -> None:
            return None

    class _FakeRedis:
        @classmethod
        def from_url(cls, *_args: object, **_kwargs: object) -> FakeAsyncRedis:
            return FakeAsyncRedis(decode_responses=True)

    async def _hang_partitions(*_args: object, **_kwargs: object) -> None:
        await hang.wait()

    async def _no_reader(*_args: object, **_kwargs: object) -> _SnapshotReader:
        return _SnapshotReader()

    monkeypatch.setattr("features.api.Redis", _FakeRedis)
    monkeypatch.setattr("features.api.AsyncConnectionPool", lambda *_a, **_k: _HangPool())
    monkeypatch.setattr("features.api.SnapshotReader.connect", _no_reader)
    monkeypatch.setattr("features.api._partition_loop", _hang_partitions)
    monkeypatch.setattr("features.api.start_metrics_server", lambda *_a, **_k: None)

    app = create_app(Settings(metrics_port=0, kafka_bootstrap="kafka.invalid:9092"))

    @asynccontextmanager
    async def _run() -> Any:
        async with _lifespan(app):
            yield app

    async with asyncio.timeout(2):
        async with _run() as running:
            assert running.state.redis is not None
            assert running.state.reader is not None
            transport = ASGITransport(app=running)
            async with AsyncClient(transport=transport, base_url="http://test") as client:
                response = await client.post("/v1/features", json=_body())
            assert response.status_code == 200
