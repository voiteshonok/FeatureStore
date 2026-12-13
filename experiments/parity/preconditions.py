"""Wait for a frozen Kafka/Redis/offline slice before measuring K4."""

from __future__ import annotations

import asyncio
import os
import time
from dataclasses import dataclass

from kafka import KafkaConsumer, TopicPartition
from kafka.admin import KafkaAdminClient
from redis.asyncio import Redis

from features.windows import read_offset

_DEFAULT_BOOTSTRAP = "localhost:29092"
_RAW_TOPIC = "transactions.raw"
_OFFLINE_GROUP = "offline-writer"
_N_PARTITIONS = 4
_STABLE_S = 10.0
_POLL_S = 1.0


class PreconditionsError(Exception):
    """Frozen-slice wait timed out or a source was unreachable."""


@dataclass(frozen=True)
class SliceState:
    """Offsets observed when the slice became frozen."""

    end_offsets: dict[int, int]
    watermarks: dict[int, int | None]
    offline_committed: dict[int, int]


def kafka_bootstrap() -> str:
    return os.environ.get("KAFKA_BOOTSTRAP", _DEFAULT_BOOTSTRAP)


def redis_url_from_env() -> str:
    explicit = os.environ.get("REDIS_URL")
    if explicit:
        return explicit
    password = os.environ.get("REDIS_PASSWORD")
    if password:
        return f"redis://:{password}@localhost:6379/0"
    return "redis://localhost:6379/0"


def end_offsets(
    bootstrap: str,
    topic: str = _RAW_TOPIC,
    n_partitions: int = _N_PARTITIONS,
) -> dict[int, int]:
    consumer = KafkaConsumer(bootstrap_servers=bootstrap, consumer_timeout_ms=5_000)
    try:
        tps = [TopicPartition(topic, p) for p in range(n_partitions)]
        ends = consumer.end_offsets(tps)
        return {tp.partition: int(ends[tp]) for tp in tps}
    finally:
        consumer.close()


def offline_committed(
    bootstrap: str,
    group: str = _OFFLINE_GROUP,
    topic: str = _RAW_TOPIC,
) -> dict[int, int]:
    admin = KafkaAdminClient(bootstrap_servers=bootstrap, client_id="parity-offsets")
    try:
        fetched = admin.list_group_offsets(group)
    except Exception as exc:
        msg = f"could not read offsets for group {group}: {exc}"
        raise PreconditionsError(msg) from exc
    finally:
        admin.close()
    offsets = fetched.get(group, {})
    found: dict[int, int] = {}
    for tp, meta in offsets.items():
        if tp.topic == topic:
            found[int(tp.partition)] = int(meta.offset)
    return found


async def watermarks(redis: Redis, n_partitions: int = _N_PARTITIONS) -> dict[int, int | None]:
    return {p: await read_offset(redis, p) for p in range(n_partitions)}


def _online_caught_up(ends: dict[int, int], wms: dict[int, int | None]) -> bool:
    for partition, end in ends.items():
        wm = wms.get(partition)
        if end <= 0:
            if wm is not None:
                return False
            continue
        if wm != end - 1:
            return False
    return True


def _offline_caught_up(ends: dict[int, int], committed: dict[int, int]) -> bool:
    for partition, end in ends.items():
        if committed.get(partition) != end:
            return False
    return True


async def wait_frozen(
    *,
    timeout_s: float = 300.0,
    bootstrap: str | None = None,
    redis_url: str | None = None,
    stable_s: float = _STABLE_S,
) -> SliceState:
    """Block until writers are caught up and end offsets stay still for ``stable_s``."""
    boot = kafka_bootstrap() if bootstrap is None else bootstrap
    url = redis_url_from_env() if redis_url is None else redis_url
    deadline = time.monotonic() + timeout_s
    redis = Redis.from_url(url, decode_responses=True)
    stable_since: float | None = None
    last_ends: dict[int, int] | None = None

    try:
        while time.monotonic() < deadline:
            ends = end_offsets(boot)
            wms = await watermarks(redis)
            try:
                committed = offline_committed(boot)
            except PreconditionsError:
                committed = {}

            caught = _online_caught_up(ends, wms) and _offline_caught_up(ends, committed)
            if caught and last_ends == ends:
                if stable_since is None:
                    stable_since = time.monotonic()
                elif time.monotonic() - stable_since >= stable_s:
                    return SliceState(
                        end_offsets=ends,
                        watermarks=wms,
                        offline_committed=committed,
                    )
            else:
                stable_since = None
            last_ends = ends
            await asyncio.sleep(_POLL_S)
    finally:
        await redis.aclose()

    msg = (
        f"frozen slice not reached within {timeout_s:.0f}s "
        f"(online/offline lag or end_offsets still moving)"
    )
    raise PreconditionsError(msg)
