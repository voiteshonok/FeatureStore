"""Integration: rebuild matches online-writer Redis state (ADR-024)."""

from __future__ import annotations

import asyncio
import time
from datetime import UTC, datetime, timedelta
from uuid import uuid4

import pytest
from aiokafka import AIOKafkaConsumer, AIOKafkaProducer
from aiokafka.structs import TopicPartition
from redis.asyncio import Redis
from support import make_event

from features.metrics import WORKER_METRICS
from features.rebuild import RebuildRefused, run_rebuild
from features.settings import Settings
from features.windows import (
    card_stream_features,
    merchant_stream_features,
    meta_key,
    read_offset,
    to_epoch_ms,
)
from features.worker import serve, write_store_meta
from schemas import TransactionEvent, partition_for

pytestmark = pytest.mark.integration

_PARTITIONS = 4
_N_EVENTS = 2_000


def _db_url(redis_url: str, db: int) -> str:
    base = redis_url.rsplit("/", 1)[0]
    return f"{base}/{db}"


def _cards() -> list[str]:
    found: dict[int, str] = {}
    index = 0
    while len(found) < _PARTITIONS:
        token = f"rebuild-card-{index}"
        found.setdefault(partition_for(token, _PARTITIONS), token)
        index += 1
    return [found[p] for p in range(_PARTITIONS)]


async def _produce(
    bootstrap: str,
    topic: str,
    events: list[TransactionEvent],
) -> dict[int, int]:
    producer = AIOKafkaProducer(bootstrap_servers=bootstrap)
    await producer.start()
    last: dict[int, int] = {}
    try:
        futures = [
            await producer.send(
                topic,
                value=event.to_bytes(),
                key=event.card_token.encode(),
            )
            for event in events
        ]
        for future in futures:
            meta = await future
            last[int(meta.partition)] = int(meta.offset)
    finally:
        await producer.stop()
    return last


async def _end_offsets(bootstrap: str, topic: str) -> dict[int, int]:
    consumer = AIOKafkaConsumer(bootstrap_servers=bootstrap, enable_auto_commit=False)
    await consumer.start()
    try:
        tps = [TopicPartition(topic, p) for p in range(_PARTITIONS)]
        ends = await consumer.end_offsets(tps)
        return {tp.partition: int(ends[tp]) for tp in tps}
    finally:
        await consumer.stop()


async def _wait_watermarks(
    redis: Redis,
    expected: dict[int, int],
    *,
    timeout_s: float = 90,
) -> None:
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
    msg = f"watermarks did not reach {expected}"
    raise TimeoutError(msg)


async def _stop(task: asyncio.Task[None]) -> None:
    task.cancel()
    try:
        await task
    except asyncio.CancelledError:
        return


def _seed_events(
    now: datetime,
) -> tuple[list[TransactionEvent], TransactionEvent, TransactionEvent]:
    cards = _cards()
    events: list[TransactionEvent] = []
    for index in range(_N_EVENTS):
        token = cards[index % _PARTITIONS]
        when = now - timedelta(hours=1, seconds=index % 3_000)
        events.append(
            make_event(
                event_id=uuid4(),
                card_token=token,
                merchant_id=f"m-rebuild-{index % 50}",
                payment_id=f"pay-rebuild-{index}",
                amount_minor=100 + (index % 17),
                status="declined" if index % 11 == 0 else "approved",
                event_time=when,
                ingest_time=when,
            )
        )

    dup_source = events[10]
    duplicate = make_event(
        event_id=dup_source.event_id,
        card_token=dup_source.card_token,
        merchant_id=dup_source.merchant_id,
        payment_id=dup_source.payment_id,
        amount_minor=dup_source.amount_minor,
        status=dup_source.status,
        event_time=dup_source.event_time,
        ingest_time=now,
        lat=dup_source.lat,
        lon=dup_source.lon,
    )
    stale = make_event(
        event_id=uuid4(),
        card_token=cards[0],
        merchant_id="m-stale",
        payment_id="pay-stale",
        amount_minor=50,
        event_time=now - timedelta(hours=25),
        ingest_time=now - timedelta(hours=25),
    )
    return events, duplicate, stale


async def test_rebuild_matches_online_writer_and_refuses_without_flush(
    kafka: object,
    redis_url: str,
) -> None:
    bootstrap = kafka.bootstrap  # type: ignore[attr-defined]
    db0 = _db_url(redis_url, 0)
    db1 = _db_url(redis_url, 1)
    now = datetime.now(UTC).replace(microsecond=0)
    primary, duplicate, stale = _seed_events(now)
    settings_online = Settings(
        kafka_bootstrap=bootstrap,
        redis_url=db0,
        group_id="rebuild-it-online",
        metrics_port=0,
    )

    last = await _produce(bootstrap, settings_online.raw_topic, [*primary, duplicate, stale])
    assert set(last) == set(range(_PARTITIONS))

    redis0 = Redis.from_url(db0, decode_responses=True)
    redis1 = Redis.from_url(db1, decode_responses=True)
    await redis0.flushdb()
    await redis1.flushdb()

    task = asyncio.create_task(serve(settings_online))
    try:
        await _wait_watermarks(redis0, last)
    finally:
        await _stop(task)

    updates_before = await _end_offsets(bootstrap, settings_online.updates_topic)

    await write_store_meta(redis1, source="bootstrap", generation=3, now_ms=to_epoch_ms(now))
    settings_rebuild = Settings(kafka_bootstrap=bootstrap, redis_url=db1, metrics_port=0)
    stats = await run_rebuild(
        settings_rebuild,
        flush=True,
        lookback_s=86_460,
        batch_size=500,
        progress=False,
    )
    assert stats.generation == 4
    assert stats.events_read >= _N_EVENTS
    assert await redis1.hget(meta_key(), "source") == "rebuild"
    assert await redis1.hget(meta_key(), "generation") == "4"

    updates_after = await _end_offsets(bootstrap, settings_online.updates_topic)
    assert updates_after == updates_before

    t_ms = to_epoch_ms(now)
    cards = {event.card_token for event in primary}
    merchants = {event.merchant_id for event in primary}
    for token in cards:
        assert await card_stream_features(redis0, token, t_ms) == await card_stream_features(
            redis1, token, t_ms
        )
    for merchant_id in merchants:
        left = await merchant_stream_features(redis0, merchant_id, t_ms)
        right = await merchant_stream_features(redis1, merchant_id, t_ms)
        assert left == right
    for partition in range(_PARTITIONS):
        assert await read_offset(redis0, partition) == await read_offset(redis1, partition)

    with pytest.raises(RebuildRefused):
        await run_rebuild(settings_rebuild, flush=False, progress=False)

    stats_again = await run_rebuild(
        settings_rebuild,
        flush=True,
        lookback_s=86_460,
        batch_size=500,
        progress=False,
    )
    assert stats_again.generation == 5
    for token in cards:
        assert await card_stream_features(redis0, token, t_ms) == await card_stream_features(
            redis1, token, t_ms
        )

    new_event = make_event(
        event_id=uuid4(),
        card_token=next(iter(cards)),
        merchant_id="m-after-rebuild",
        payment_id="pay-after",
        event_time=now,
        ingest_time=now,
    )
    new_last = await _produce(bootstrap, settings_online.raw_topic, [new_event])
    settings_after = Settings(
        kafka_bootstrap=bootstrap,
        redis_url=db1,
        group_id="rebuild-it-after",
        metrics_port=0,
    )
    WORKER_METRICS.store_uninitialized.set(0)
    task2 = asyncio.create_task(serve(settings_after))
    try:
        expected = dict(last)
        expected.update(new_last)
        await _wait_watermarks(redis1, expected)
        value = WORKER_METRICS.registry.get_sample_value("features_store_uninitialized")
        assert value in (0.0, None) or value == 0
        assert await redis1.exists(meta_key()) == 1
    finally:
        await _stop(task2)
        await redis0.aclose()
        await redis1.aclose()
