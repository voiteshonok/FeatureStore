"""Integration: writers catch up → K4=100%, then Redis corruption is detected."""

from __future__ import annotations

import asyncio
import os
import time
from datetime import UTC, datetime, timedelta
from uuid import uuid4

import clickhouse_connect
import pytest
from aiokafka import AIOKafkaProducer
from redis.asyncio import Redis
from support import make_event
from testcontainers.community.clickhouse import ClickHouseContainer

from features.offline import OfflineWriter
from features.settings import Settings
from features.windows import merchant_features_key, minute_bucket, read_offset, to_epoch_ms
from features.worker import serve
from parity.compare import compare_entities, entity_id_hash, merge_results
from parity.online import fetch_card_features as online_cards
from parity.online import fetch_merchant_features as online_merchants
from parity.oracle_sql import (
    build_queries,
)
from parity.oracle_sql import (
    fetch_card_features as oracle_cards,
)
from parity.oracle_sql import (
    fetch_merchant_features as oracle_merchants,
)
from schemas import TransactionEvent

pytestmark = pytest.mark.integration

_PARTITIONS = 4
_N_EVENTS = 1_000
_SVC_OFFLINE_PASSWORD = "svc_offline_dev"  # noqa: S105


def _settings(bootstrap: str, redis_url: str, clickhouse: ClickHouseContainer) -> Settings:
    host = clickhouse.get_container_host_ip()
    port = int(clickhouse.get_exposed_port(8123))
    return Settings(
        kafka_bootstrap=bootstrap,
        redis_url=redis_url,
        clickhouse_url=f"http://{host}:{port}",
        clickhouse_user="svc_offline",
        clickhouse_password=_SVC_OFFLINE_PASSWORD,
        clickhouse_db="featurestore",
        n_partitions=_PARTITIONS,
        offline_batch_rows=100,
        offline_flush_interval_s=0.2,
        metrics_port=0,
        group_id="parity-it-online",
    )


async def _produce(bootstrap: str, topic: str, events: list[TransactionEvent]) -> dict[int, int]:
    producer = AIOKafkaProducer(bootstrap_servers=bootstrap, acks="all")
    await producer.start()
    last: dict[int, int] = {}
    try:
        for event in events:
            meta = await producer.send_and_wait(
                topic,
                value=event.to_bytes(),
                key=event.card_token.encode(),
            )
            last[int(meta.partition)] = int(meta.offset)
    finally:
        await producer.stop()
    return last


async def _wait_watermarks(redis: Redis, expected: dict[int, int], timeout_s: float = 90) -> None:
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        ok = True
        for partition, offset in expected.items():
            if await read_offset(redis, partition) != offset:
                ok = False
                break
        if ok:
            return
        await asyncio.sleep(0.2)
    raise TimeoutError(f"watermarks did not reach {expected}")


async def _wait_events(
    client: clickhouse_connect.driver.Client,
    n: int,
    timeout_s: float = 90,
) -> None:
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        count = int(client.query("SELECT count() FROM featurestore.events FINAL").result_rows[0][0])
        if count >= n:
            return
        await asyncio.sleep(0.3)
    raise TimeoutError(f"clickhouse events FINAL < {n}")


async def _stop(task: asyncio.Task[None]) -> None:
    task.cancel()
    try:
        await task
    except asyncio.CancelledError:
        return


async def test_parity_detects_redis_corruption(
    kafka: object,
    redis_url: str,
    clickhouse_service: ClickHouseContainer,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    bootstrap = kafka.bootstrap  # type: ignore[attr-defined]
    settings = _settings(bootstrap, redis_url, clickhouse_service)
    monkeypatch.setenv("REDIS_URL", redis_url)
    monkeypatch.setenv("CLICKHOUSE_URL", settings.clickhouse_url)
    monkeypatch.setenv("CLICKHOUSE_USER", settings.clickhouse_user)
    monkeypatch.setenv("CLICKHOUSE_PASSWORD", settings.clickhouse_password)
    monkeypatch.setenv("CLICKHOUSE_DB", settings.clickhouse_db)

    now = datetime.now(UTC).replace(microsecond=0)
    events = [
        make_event(
            event_id=uuid4(),
            payment_id=f"parity-pay-{i}",
            card_token=f"parity-card-{i % 40}",
            merchant_id=f"parity-m-{i % 20}",
            amount_minor=100 + (i % 9),
            status="declined" if i % 7 == 0 else "approved",
            event_time=now - timedelta(seconds=i % 500),
            ingest_time=now - timedelta(seconds=i % 500),
        )
        for i in range(_N_EVENTS)
    ]
    last = await _produce(bootstrap, settings.raw_topic, events)

    redis = Redis.from_url(redis_url, decode_responses=True)
    await redis.flushdb()
    offline_settings = Settings(
        kafka_bootstrap=bootstrap,
        redis_url=redis_url,
        clickhouse_url=settings.clickhouse_url,
        clickhouse_user=settings.clickhouse_user,
        clickhouse_password=settings.clickhouse_password,
        clickhouse_db=settings.clickhouse_db,
        n_partitions=_PARTITIONS,
        offline_batch_rows=100,
        offline_flush_interval_s=0.2,
        metrics_port=0,
        group_id="parity-it-offline-unused",
    )
    # OfflineWriter uses fixed offline-writer group inside the module.
    online_task = asyncio.create_task(serve(settings))
    offline = await OfflineWriter.connect(offline_settings)
    offline_task = asyncio.create_task(offline.run())
    ch = clickhouse_connect.get_client(
        host=clickhouse_service.get_container_host_ip(),
        port=int(clickhouse_service.get_exposed_port(8123)),
        username="svc_offline",
        password=_SVC_OFFLINE_PASSWORD,
        database="featurestore",
    )
    try:
        await _wait_watermarks(redis, last)
        await _wait_events(ch, _N_EVENTS)

        t_ms = to_epoch_ms(now)
        cards = sorted({event.card_token for event in events})
        merchants = sorted({event.merchant_id for event in events})
        queries = build_queries()
        offline_card = oracle_cards(ch, queries, cards, t_ms=t_ms)
        offline_merchant = oracle_merchants(ch, queries, merchants, t_ms=t_ms)
        online_card = await online_cards(redis, cards, t_ms=t_ms)
        online_merchant = await online_merchants(redis, merchants, t_ms=t_ms)
        result = merge_results(
            compare_entities("card", online_card, offline_card, queries.card_features),
            compare_entities(
                "merchant", online_merchant, offline_merchant, queries.merchant_features
            ),
        )
        assert result.k4 == 1.0
        assert result.mismatches == []

        victim = merchants[0]
        field = f"m:{minute_bucket(t_ms)}:c"
        await redis.hincrby(merchant_features_key(victim), field, 1)
        online_merchant_bad = await online_merchants(redis, merchants, t_ms=t_ms)
        bad = merge_results(
            compare_entities("card", online_card, offline_card, queries.card_features),
            compare_entities(
                "merchant",
                online_merchant_bad,
                offline_merchant,
                queries.merchant_features,
            ),
        )
        assert bad.k4 < 1.0
        hashes = {row.entity_id_hash for row in bad.mismatches}
        assert entity_id_hash(victim) in hashes
        assert os.environ["REDIS_URL"] == redis_url
    finally:
        await _stop(online_task)
        await _stop(offline_task)
        await offline.aclose()
        await redis.aclose()
        ch.close()
