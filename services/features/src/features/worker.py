"""Online writer: ``transactions.raw`` into Redis and ``features.updates``."""

import asyncio
import importlib.resources
import json
import logging
import signal
from collections.abc import Awaitable, Callable, Collection
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any, Literal, cast

from aiokafka import AIOKafkaConsumer, AIOKafkaProducer, ConsumerRebalanceListener
from aiokafka.structs import ConsumerRecord, TopicPartition
from pydantic import ValidationError
from redis.asyncio import Redis
from redis.exceptions import RedisError, ResponseError

from features.metrics import WORKER_METRICS, WorkerMetrics, start_metrics_server
from features.settings import Settings
from features.windows import (
    DAY_MS,
    _await,
    card_key,
    card_stream_features,
    format_geo,
    geo_key,
    hour_expiry_ms,
    key_expiry_ms,
    member,
    merchant_features_key,
    merchant_stream_features,
    meta_key,
    minute_expiry_ms,
    read_offset,
    to_epoch_ms,
    watermark_key,
)
from schemas import FeatureSnapshot, TransactionEvent
from schemas.catalog import Entity

_SCRIPT = importlib.resources.files("features").joinpath("apply.lua").read_text(encoding="utf-8")
_HEARTBEAT = (
    importlib.resources.files("features").joinpath("heartbeat.lua").read_text(encoding="utf-8")
)
_LOG_FIELDS = (
    "event_id",
    "partition",
    "offset",
    "outcome",
    "applied",
    "dup",
    "dup_event",
    "skipped",
    "committed",
    "watermark",
    "seek_to",
)
Sleep = Callable[[float], Awaitable[None]]
Outcome = Literal["applied", "dup", "dup_event", "uninitialized"]
MetaSource = Literal["bootstrap", "rebuild"]


class JsonFormatter(logging.Formatter):
    """One JSON object per record, with the writer fields when present."""

    def format(self, record: logging.LogRecord) -> str:
        payload: dict[str, object] = {
            "timestamp": datetime.fromtimestamp(record.created, UTC).isoformat(),
            "level": record.levelname,
            "logger": record.name,
            "message": record.getMessage(),
        }
        for key in _LOG_FIELDS:
            if hasattr(record, key):
                payload[key] = cast(object, getattr(record, key))
        if record.exc_info:
            payload["exception"] = self.formatException(record.exc_info)
        return json.dumps(payload, ensure_ascii=False)


def configure_logging() -> None:
    """Attach the JSON formatter once."""
    logger = logging.getLogger("features")
    if any(isinstance(handler.formatter, JsonFormatter) for handler in logger.handlers):
        return
    handler = logging.StreamHandler()
    handler.setFormatter(JsonFormatter())
    logger.addHandler(handler)
    logger.setLevel(logging.INFO)
    logger.propagate = False


def wall_now_ms() -> int:
    return to_epoch_ms(datetime.now(UTC))


def event_id_from_bytes(data: bytes) -> str | None:
    """Best-effort ``event_id`` from a payload that failed validation."""
    try:
        payload = json.loads(data)
    except (json.JSONDecodeError, UnicodeDecodeError):
        return None
    if isinstance(payload, dict):
        event_id = payload.get("event_id")
        if isinstance(event_id, str):
            return event_id
    return None


def _is_noscript(exc: Exception) -> bool:
    return isinstance(exc, ResponseError) and "NOSCRIPT" in str(exc)


def _is_retryable(exc: Exception) -> bool:
    if isinstance(exc, ResponseError):
        return False
    if isinstance(exc, (RedisError, TimeoutError, OSError)):
        return True
    return type(exc).__module__.startswith("aiokafka")


def _is_redis_outage(exc: Exception) -> bool:
    """True when recovery should wait on Redis PING (not Kafka producer blips)."""
    if isinstance(exc, ResponseError):
        return False
    return isinstance(exc, RedisError)


def _exc_info(exc: Exception) -> tuple[type[Exception], Exception, Any]:
    return (type(exc), exc, exc.__traceback__)


async def _quiet(call: Callable[[], Awaitable[object]]) -> None:
    try:
        await call()
    except Exception:
        logging.getLogger("features").warning("shutdown step failed", exc_info=True)


async def load_script(redis: Redis) -> str:
    """``SCRIPT LOAD`` the apply script and return its SHA."""
    sha = await _await(redis.script_load(_SCRIPT))
    return str(sha)


async def write_store_meta(
    redis: Redis,
    *,
    source: MetaSource,
    generation: int = 1,
    now_ms: int | None = None,
) -> None:
    """Write ``fs:meta`` (bootstrap or rebuild)."""
    stamp = wall_now_ms() if now_ms is None else now_ms
    await _await(
        redis.hset(
            meta_key(),
            mapping={
                "generation": str(generation),
                "initialized_at_ms": str(stamp),
                "source": source,
            },
        )
    )


def apply_call(
    event: TransactionEvent,
    *,
    partition: int,
    offset: int,
    now_ms: int,
    require_meta: bool = True,
) -> tuple[list[str], list[str]]:
    """Build KEYS and ARGV for ``apply.lua`` (worker and rebuild share this)."""
    event_time_ms = to_epoch_ms(event.event_time)
    lat = event.lat
    lon = event.lon
    if lat is not None and lon is not None:
        geo = format_geo(lat, lon, event_time_ms)
        has_geo = True
    else:
        geo = ""
        has_geo = False
    keys = [
        card_key(event.card_token),
        merchant_features_key(event.merchant_id),
        watermark_key(partition),
        geo_key(event.card_token),
        meta_key(),
    ]
    args = [
        str(offset),
        str(event_time_ms),
        member(event.event_id, event.amount_minor),
        str(now_ms),
        str(DAY_MS),
        str(event.amount_minor),
        "1" if event.status == "declined" else "0",
        str(minute_expiry_ms(event_time_ms)),
        str(hour_expiry_ms(event_time_ms)),
        str(key_expiry_ms(event_time_ms)),
        str(to_epoch_ms(event.ingest_time)),
        "1" if has_geo else "0",
        geo,
        "1" if require_meta else "0",
    ]
    return keys, args


def _decode_outcome(raw: object) -> Outcome:
    result = raw.decode() if isinstance(raw, bytes) else str(raw)
    if result == "applied":
        return "applied"
    if result == "dup":
        return "dup"
    if result == "dup_event":
        return "dup_event"
    if result == "uninitialized":
        return "uninitialized"
    msg = f"unexpected apply result {result!r}"
    raise RuntimeError(msg)


async def apply_event(
    redis: Redis,
    sha: str,
    event: TransactionEvent,
    *,
    partition: int,
    offset: int,
    now_ms: int,
    require_meta: bool = True,
) -> Outcome:
    """Apply one event.

    ``uninitialized`` — ``fs:meta`` missing and ``require_meta`` (T5.7).
    ``dup`` — partition watermark already covers the offset.
    ``dup_event`` — same ``event_id|amount`` already in the card window (ADR-017).
    """
    keys, args = apply_call(
        event,
        partition=partition,
        offset=offset,
        now_ms=now_ms,
        require_meta=require_meta,
    )
    raw = await _await(redis.evalsha(sha, len(keys), *keys, *args))
    return _decode_outcome(raw)


def _snapshot(
    entity_type: Entity,
    entity_id: str,
    event: TransactionEvent,
    features: dict[str, int | float],
    partition: int,
    offset: int,
) -> FeatureSnapshot:
    return FeatureSnapshot(
        entity_type=entity_type,
        entity_id=entity_id,
        event_id=event.event_id,
        event_time=event.event_time,
        ingest_time=event.ingest_time,
        features=features,
        source_partition=partition,
        source_offset=offset,
    )


async def publish_snapshots(
    producer: AIOKafkaProducer,
    redis: Redis,
    settings: Settings,
    event: TransactionEvent,
    *,
    partition: int,
    offset: int,
) -> None:
    """Publish the card snapshot and the merchant snapshot for one applied event."""
    t_ms = to_epoch_ms(event.event_time)
    card = _snapshot(
        "card",
        event.card_token,
        event,
        await card_stream_features(redis, event.card_token, t_ms),
        partition,
        offset,
    )
    merchant = _snapshot(
        "merchant",
        event.merchant_id,
        event,
        await merchant_stream_features(redis, event.merchant_id, t_ms),
        partition,
        offset,
    )
    for snapshot in (card, merchant):
        await producer.send_and_wait(
            settings.updates_topic,
            value=snapshot.to_bytes(),
            key=snapshot.entity_id.encode("utf-8"),
        )


@dataclass
class Counters:
    applied: int = 0
    dup: int = 0
    dup_event: int = 0
    skipped: int = 0


class OnlineWriter:
    """Consume ``transactions.raw`` and maintain Redis windows."""

    def __init__(
        self,
        settings: Settings,
        redis: Redis,
        consumer: AIOKafkaConsumer,
        producer: AIOKafkaProducer,
        *,
        now_ms: Callable[[], int] = wall_now_ms,
        sleep: Sleep = asyncio.sleep,
        metrics: WorkerMetrics | None = None,
    ) -> None:
        self.settings = settings
        self.redis = redis
        self.consumer = consumer
        self.producer = producer
        self.now_ms = now_ms
        self.sleep = sleep
        self.metrics = WORKER_METRICS if metrics is None else metrics
        self.counters = Counters()
        self._sha: str | None = None
        self._heartbeat_sha: str | None = None
        self._closed = False
        self._store_halted = False
        self._consumer_paused = False
        self._held: ConsumerRecord | None = None
        self._pause_generation = 0

    @classmethod
    async def connect(cls, settings: Settings) -> "OnlineWriter":
        """Build clients, connect to Kafka, and return a writer that owns them."""
        redis = Redis.from_url(
            settings.redis_url,
            decode_responses=True,
            socket_timeout=5.0,
            socket_connect_timeout=5.0,
        )
        consumer = AIOKafkaConsumer(
            bootstrap_servers=settings.kafka_bootstrap,
            group_id=settings.group_id,
            enable_auto_commit=False,
            auto_offset_reset="earliest",
            client_id="features-online-writer",
            max_poll_interval_ms=settings.max_poll_interval_ms,
        )
        producer = AIOKafkaProducer(
            bootstrap_servers=settings.kafka_bootstrap,
            acks="all",
            enable_idempotence=True,
            linger_ms=5,
            client_id="features-online-writer",
        )
        writer = cls(settings, redis, consumer, producer)
        # Subscribe before start so the first assignment seeks from the watermark.
        consumer.subscribe([settings.raw_topic], listener=WatermarkSeek(writer))
        await writer.start()
        return writer

    async def start(self) -> None:
        """Connect the consumer and the idempotent producer."""
        await self._retry(self.consumer.start, "kafka consumer connection failed")
        try:
            await self._retry(self.producer.start, "kafka producer connection failed")
        except Exception:
            await _quiet(self.consumer.stop)
            raise

    async def aclose(self) -> None:
        """Stop Kafka clients and close Redis. A second call does nothing."""
        if self._closed:
            return
        self._closed = True
        await _quiet(self.consumer.stop)
        await _quiet(self.producer.stop)
        await _quiet(self.redis.aclose)

    async def supervise(self) -> None:
        """Run the consume loop and the freshness heartbeat together."""
        async with asyncio.TaskGroup() as group:
            group.create_task(self.heartbeat(), name="features-heartbeat")
            group.create_task(self.consume(), name="features-consume")

    async def consume(self) -> None:
        """Poll with getmany, apply each record, keep polling during Redis pauses."""
        await self._load_with_retry()
        idle_ms = max(1, int(self.settings.redis_backoff_s * 1000))
        while True:
            batches = await self.consumer.getmany(timeout_ms=idle_ms, max_records=1)
            for records in batches.values():
                for record in records:
                    await self.handle(record)

    async def handle(self, record: ConsumerRecord) -> None:
        """Apply one record, publish when the state changed, then commit."""
        payload = record.value
        if not isinstance(payload, bytes):
            self.counters.skipped += 1
            self.metrics.events.labels(outcome="skipped").inc()
            self._log(record, "skipped invalid record", outcome="skipped", event_id=None)
            await self._commit(record, None)
            return
        try:
            event = TransactionEvent.from_bytes(payload)
        except ValidationError:
            event_id = event_id_from_bytes(payload)
            self.counters.skipped += 1
            self.metrics.events.labels(outcome="skipped").inc()
            self._log(record, "skipped invalid record", outcome="skipped", event_id=event_id)
            await self._commit(record, event_id)
            return

        seen: Outcome | None = None
        logged = False
        while True:
            try:
                outcome = await self._apply(event, record)
                if outcome == "uninitialized":
                    await self._enter_store_halt()
                    if not await self._pause_poll_until(self._store_ready, record):
                        return
                    continue
                if self._store_halted:
                    await self._clear_store_halt()
                if seen is None:
                    seen = outcome
                    if outcome == "applied":
                        seconds = (self.now_ms() - to_epoch_ms(event.ingest_time)) / 1000
                        self.metrics.event_to_online.observe(seconds)
                if await self._should_publish(outcome, record.partition, record.offset):
                    await publish_snapshots(
                        self.producer,
                        self.redis,
                        self.settings,
                        event,
                        partition=record.partition,
                        offset=record.offset,
                    )
            except Exception as exc:
                pending = await self._reload_script(exc)
                if pending is None:
                    continue
                if not _is_retryable(pending):
                    if pending is not exc:
                        raise pending from exc
                    raise
                self.metrics.apply_retries.inc()
                self._log(
                    record,
                    "apply failed",
                    outcome="retry",
                    event_id=str(event.event_id),
                    level=logging.WARNING,
                    exc=pending,
                )
                ready = self._redis_ready if _is_redis_outage(pending) else self._always_ready
                if not await self._pause_poll_until(ready, record):
                    return
                continue
            if seen is None:
                msg = "apply finished without an outcome"
                raise RuntimeError(msg)
            if not logged:
                self._count(seen)
                self._log(
                    record,
                    "applied event" if seen == "applied" else "duplicate event",
                    outcome=seen,
                    event_id=str(event.event_id),
                )
                logged = True
            await self._commit(record, str(event.event_id))
            return

    def discard_held_on_revoke(self) -> None:
        """Drop an in-flight held record after a rebalance (F4 / T5.8)."""
        if self._held is not None:
            logging.getLogger("features").warning(
                "discarded held record on revoke",
                extra={
                    "partition": self._held.partition,
                    "offset": self._held.offset,
                },
            )
            self._held = None
        self._pause_generation += 1
        if self._consumer_paused:
            self._leave_consumer_pause()

    async def _always_ready(self) -> bool:
        return True

    async def _redis_ready(self) -> bool:
        try:
            await _await(self.redis.ping())
        except Exception:
            return False
        return True

    async def _store_ready(self) -> bool:
        try:
            return int(await _await(self.redis.exists(meta_key()))) > 0
        except Exception:
            return False

    def _raw_assignment(self) -> list[TopicPartition]:
        return [tp for tp in self.consumer.assignment() if tp.topic == self.settings.raw_topic]

    def _enter_consumer_pause(self) -> None:
        assignment = self._raw_assignment()
        if assignment:
            self.consumer.pause(*assignment)
        self._consumer_paused = True
        self.metrics.paused.set(1)
        logging.getLogger("features").warning("consumer paused")

    def _leave_consumer_pause(self) -> None:
        assignment = self._raw_assignment()
        if assignment:
            self.consumer.resume(*assignment)
        self._consumer_paused = False
        self.metrics.paused.set(0)
        logging.getLogger("features").info("consumer resumed")

    async def _pause_poll_until(
        self,
        ready: Callable[[], Awaitable[bool]],
        record: ConsumerRecord,
    ) -> bool:
        """Pause, poll with getmany until ``ready``, then resume.

        Returns False when a rebalance discarded the held record.
        """
        generation = self._pause_generation
        self._held = record
        if not self._consumer_paused:
            self._enter_consumer_pause()
        backoff = self.settings.redis_backoff_s
        while True:
            if self._pause_generation != generation or self._held is None:
                return False
            timeout_ms = max(1, int(backoff * 1000))
            await self.consumer.getmany(timeout_ms=timeout_ms, max_records=1)
            if self._pause_generation != generation or self._held is None:
                return False
            if await ready():
                self._held = None
                if self._consumer_paused:
                    self._leave_consumer_pause()
                return True
            backoff = min(backoff * 2, self.settings.redis_backoff_max_s)

    async def seek_from_watermarks(self, assigned: Collection[TopicPartition]) -> None:
        """Seek each owned partition to one past the Redis watermark.

        A missing watermark leaves the committed position in place. Reads are
        retried before any seek, so a Redis blip cannot double-count the rewind.
        Then ensure ``fs:meta`` (bootstrap) or halt if offsets exist without it.
        """
        partitions = [tp for tp in assigned if tp.topic == self.settings.raw_topic]
        if not partitions:
            return

        async def once() -> None:
            loaded: list[tuple[TopicPartition, int | None, int | None]] = []
            for tp in partitions:
                committed = await self.consumer.committed(tp)
                watermark = await read_offset(self.redis, tp.partition)
                loaded.append((tp, committed, watermark))
            for tp, committed, watermark in loaded:
                seek_to = committed
                if watermark is not None:
                    seek_to = watermark + 1
                    self.consumer.seek(tp, seek_to)
                    if committed is not None:
                        rewind = committed - seek_to
                        if rewind > 0:
                            self.metrics.rewind.inc(rewind)
                self._log_assignment(tp.partition, committed, watermark, seek_to)
            await self._ensure_store_meta(partitions)

        await self._retry(once, "watermark seek failed")

    async def _ensure_store_meta(self, partitions: list[TopicPartition]) -> None:
        """Bootstrap ``fs:meta`` or halt when Kafka offsets outlive Redis (T5.7)."""
        exists = int(await _await(self.redis.exists(meta_key())))
        if exists:
            await self._clear_store_halt()
            return
        any_committed = False
        for tp in partitions:
            if await self.consumer.committed(tp) is not None:
                any_committed = True
                break
        if not any_committed:
            await write_store_meta(self.redis, source="bootstrap", now_ms=self.now_ms())
            logging.getLogger("features").info("wrote fs:meta source=bootstrap")
            await self._clear_store_halt()
            return
        await self._enter_store_halt()

    async def _enter_store_halt(self) -> None:
        self._store_halted = True
        self.metrics.store_uninitialized.set(1)
        logging.getLogger("features").error(
            "store uninitialized; run make rebuild",
        )

    async def _clear_store_halt(self) -> None:
        self._store_halted = False
        self.metrics.store_uninitialized.set(0)

    async def heartbeat(self) -> None:
        """Refresh ``as_of_ms`` on caught-up partitions. Writer state only."""
        while True:
            try:
                await self.heartbeat_once()
            except Exception as exc:
                if not _is_retryable(exc):
                    raise
                logging.getLogger("features").warning("heartbeat failed", exc_info=True)
            await self.sleep(self.settings.heartbeat_interval_s)

    async def heartbeat_once(self) -> None:
        """Set ``as_of_ms`` to now on caught-up partitions when ``fs:meta`` exists."""
        if self._store_halted or self._consumer_paused:
            return
        assignment = [
            tp for tp in self.consumer.assignment() if tp.topic == self.settings.raw_topic
        ]
        if not assignment:
            return
        ends = await self.consumer.end_offsets(assignment)
        now_ms = str(self.now_ms())
        if self._heartbeat_sha is None:
            self._heartbeat_sha = str(await _await(self.redis.script_load(_HEARTBEAT)))
        for tp in assignment:
            position = await self.consumer.position(tp)
            lag = ends[tp] - position
            self.metrics.consumer_lag.labels(partition=str(tp.partition)).set(lag)
            if position >= ends[tp]:
                await _await(
                    self.redis.evalsha(
                        self._heartbeat_sha,
                        2,
                        meta_key(),
                        watermark_key(tp.partition),
                        now_ms,
                    )
                )

    async def _apply(self, event: TransactionEvent, record: ConsumerRecord) -> Outcome:
        if self._sha is None:
            self._sha = await load_script(self.redis)
        return await apply_event(
            self.redis,
            self._sha,
            event,
            partition=record.partition,
            offset=record.offset,
            now_ms=self.now_ms(),
        )

    async def _should_publish(self, outcome: Outcome, partition: int, offset: int) -> bool:
        if outcome == "uninitialized":
            return False
        if outcome == "applied":
            return True
        if outcome == "dup_event":
            return False
        return await read_offset(self.redis, partition) == offset

    async def _reload_script(self, exc: Exception) -> Exception | None:
        """Reload after NOSCRIPT.

        ``None`` means the script is loaded and the apply should be retried
        immediately. Otherwise the returned error is what the caller retries
        or raises.
        """
        if not _is_noscript(exc):
            return exc
        try:
            self._sha = await load_script(self.redis)
        except Exception as load_exc:
            return load_exc
        return None

    async def _commit(self, record: ConsumerRecord, event_id: str | None) -> None:
        backoff = self.settings.redis_backoff_s
        offsets = {TopicPartition(record.topic, record.partition): record.offset + 1}
        while True:
            try:
                await self.consumer.commit(offsets)
                return
            except Exception as exc:
                if not _is_retryable(exc):
                    raise
                self._log(
                    record,
                    "commit failed",
                    outcome="retry",
                    event_id=event_id,
                    level=logging.WARNING,
                    exc=exc,
                )
                await self.sleep(backoff)
                backoff = min(backoff * 2, self.settings.redis_backoff_max_s)

    async def _load_with_retry(self) -> None:
        async def load() -> None:
            self._sha = await load_script(self.redis)

        await self._retry(load, "redis script load failed")

    async def _retry(self, action: Callable[[], Awaitable[object]], message: str) -> None:
        backoff = self.settings.redis_backoff_s
        while True:
            try:
                await action()
                return
            except Exception as exc:
                if not _is_retryable(exc):
                    raise
                logging.getLogger("features").warning(message, exc_info=_exc_info(exc))
                await self.sleep(backoff)
                backoff = min(backoff * 2, self.settings.redis_backoff_max_s)

    def _log_assignment(
        self,
        partition: int,
        committed: int | None,
        watermark: int | None,
        seek_to: int | None,
    ) -> None:
        logging.getLogger("features").info(
            "partition assigned",
            extra={
                "partition": partition,
                "committed": committed,
                "watermark": watermark,
                "seek_to": seek_to,
            },
        )

    def _count(self, outcome: Outcome) -> None:
        self.metrics.events.labels(outcome=outcome).inc()
        if outcome == "applied":
            self.counters.applied += 1
        elif outcome == "dup_event":
            self.counters.dup_event += 1
        else:
            self.counters.dup += 1

    def _log(
        self,
        record: ConsumerRecord,
        message: str,
        *,
        outcome: str,
        event_id: str | None,
        level: int = logging.INFO,
        exc: Exception | None = None,
    ) -> None:
        logging.getLogger("features").log(
            level,
            message,
            extra={
                "event_id": event_id,
                "partition": record.partition,
                "offset": record.offset,
                "outcome": outcome,
                "applied": self.counters.applied,
                "dup": self.counters.dup,
                "skipped": self.counters.skipped,
            },
            exc_info=_exc_info(exc) if exc is not None else None,
        )


async def serve(settings: Settings) -> None:
    """Connect and run until the task is cancelled."""
    configure_logging()
    writer = await OnlineWriter.connect(settings)
    try:
        await writer.supervise()
    finally:
        await writer.aclose()


async def run(settings: Settings) -> None:
    """Run until SIGINT or SIGTERM."""
    start_metrics_server(settings.metrics_port, WORKER_METRICS.registry)
    loop = asyncio.get_running_loop()
    task = asyncio.create_task(serve(settings), name="features-worker")
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, task.cancel)
    try:
        await task
    except asyncio.CancelledError:
        return
    finally:
        for sig in (signal.SIGINT, signal.SIGTERM):
            loop.remove_signal_handler(sig)


class WatermarkSeek(ConsumerRebalanceListener):  # type: ignore[misc]
    """Restore the read position from ``wm:{partition}.offset`` on assign."""

    def __init__(self, writer: OnlineWriter) -> None:
        self._writer = writer

    async def on_partitions_revoked(self, revoked: object) -> None:
        """Drop any held record; offsets are committed per record (F4 / T5.8)."""
        _ = revoked
        self._writer.metrics.rebalances.inc()
        self._writer.discard_held_on_revoke()

    async def on_partitions_assigned(self, assigned: set[TopicPartition]) -> None:
        """Seek before the first fetch. Redis errors stay inside the retry loop."""
        await self._writer.seek_from_watermarks(assigned)


def main() -> None:
    asyncio.run(run(Settings.from_env()))


if __name__ == "__main__":
    main()
