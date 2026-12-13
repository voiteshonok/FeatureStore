"""One-shot online-store rebuild from ``transactions.raw`` (ADR-024)."""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import json
import logging
import sys
import time
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from aiokafka import AIOKafkaConsumer
from aiokafka.structs import ConsumerRecord, TopicPartition
from pydantic import ValidationError
from redis.asyncio import Redis
from redis.exceptions import ResponseError

from features.settings import Settings
from features.windows import _await, meta_key
from features.worker import (
    JsonFormatter,
    Outcome,
    _decode_outcome,
    _is_noscript,
    apply_call,
    event_id_from_bytes,
    load_script,
    wall_now_ms,
    write_store_meta,
)
from schemas import TransactionEvent

_DEFAULT_LOOKBACK_S = 86_460  # 24 h + 60 s
_DEFAULT_BATCH = 5_000
_PROGRESS_INTERVAL_S = 5.0
_GETMANY_TIMEOUT_MS = 1_000


class RebuildRefused(Exception):
    """Live ``fs:meta`` present and ``--flush`` was not passed."""


@dataclass
class PartitionStats:
    """Per-partition read counters."""

    read: int = 0
    duration_s: float = 0.0
    started_at: float | None = None


@dataclass
class RebuildStats:
    """Aggregate rebuild counters for the JSON summary."""

    started_at: datetime
    finished_at: datetime | None = None
    lookback_s: int = _DEFAULT_LOOKBACK_S
    start_offsets: dict[str, int] = field(default_factory=dict)
    end_offsets: dict[str, int] = field(default_factory=dict)
    events_read: int = 0
    applied: int = 0
    dup: int = 0
    dup_event: int = 0
    skipped: int = 0
    generation: int = 0
    per_partition: dict[str, PartitionStats] = field(default_factory=dict)

    @property
    def duration_s(self) -> float:
        if self.finished_at is None:
            return 0.0
        return max(0.0, (self.finished_at - self.started_at).total_seconds())

    @property
    def events_per_s(self) -> float:
        if self.duration_s <= 0:
            return 0.0
        return self.events_read / self.duration_s


def configure_logging() -> None:
    """Attach the JSON formatter once (same shape as the online writer)."""
    logger = logging.getLogger("features")
    if any(isinstance(handler.formatter, JsonFormatter) for handler in logger.handlers):
        return
    handler = logging.StreamHandler()
    handler.setFormatter(JsonFormatter())
    logger.addHandler(handler)
    logger.setLevel(logging.INFO)
    logger.propagate = False


def summary_dict(stats: RebuildStats) -> dict[str, Any]:
    """JSON-serializable rebuild summary (no PAN / card_token)."""
    finished = stats.finished_at or datetime.now(UTC)
    return {
        "started_at": stats.started_at.isoformat(),
        "finished_at": finished.isoformat(),
        "duration_s": round(stats.duration_s, 3),
        "lookback_s": stats.lookback_s,
        "start_offsets": {k: stats.start_offsets[k] for k in sorted(stats.start_offsets)},
        "end_offsets": {k: stats.end_offsets[k] for k in sorted(stats.end_offsets)},
        "events_read": stats.events_read,
        "applied": stats.applied,
        "dup": stats.dup,
        "dup_event": stats.dup_event,
        "skipped": stats.skipped,
        "events_per_s": round(stats.events_per_s, 1),
        "per_partition": {
            key: {
                "read": part.read,
                "duration_s": round(part.duration_s, 3),
            }
            for key, part in sorted(stats.per_partition.items())
        },
        "generation": stats.generation,
    }


async def _read_generation(redis: Redis) -> int:
    raw = await _await(redis.hget(meta_key(), "generation"))
    if raw is None:
        return 0
    text = raw.decode() if isinstance(raw, bytes) else str(raw)
    try:
        return int(text)
    except ValueError:
        return 0


async def _meta_exists(redis: Redis) -> bool:
    return bool(await _await(redis.exists(meta_key())))


def _count(stats: RebuildStats, outcome: Outcome) -> None:
    if outcome == "applied":
        stats.applied += 1
    elif outcome == "dup":
        stats.dup += 1
    elif outcome == "dup_event":
        stats.dup_event += 1


def _note_partition_read(stats: RebuildStats, partition: int) -> None:
    part = stats.per_partition[str(partition)]
    part.read += 1
    if part.started_at is None:
        part.started_at = time.monotonic()
    part.duration_s = time.monotonic() - part.started_at


async def _apply_batch(
    redis: Redis,
    sha: str,
    batch: list[tuple[TransactionEvent, ConsumerRecord]],
    *,
    now_ms: int,
) -> tuple[str, list[Outcome]]:
    """Pipeline ``evalsha`` for one batch. Returns updated SHA and outcomes."""

    async def run(script_sha: str) -> list[object]:
        pipe = redis.pipeline(transaction=False)
        for event, record in batch:
            keys, args = apply_call(
                event,
                partition=record.partition,
                offset=record.offset,
                now_ms=now_ms,
                require_meta=False,
            )
            pipe.evalsha(script_sha, len(keys), *keys, *args)
        rows = await _await(pipe.execute())
        if not isinstance(rows, list) or len(rows) != len(batch):
            msg = "rebuild pipeline returned an unexpected shape"
            raise TypeError(msg)
        return rows

    try:
        raw_rows = await run(sha)
    except ResponseError as exc:
        if not _is_noscript(exc):
            raise
        sha = await load_script(redis)
        raw_rows = await run(sha)
    return sha, [_decode_outcome(raw) for raw in raw_rows]


async def run_rebuild(
    settings: Settings,
    *,
    flush: bool,
    lookback_s: int = _DEFAULT_LOOKBACK_S,
    batch_size: int = _DEFAULT_BATCH,
    out: Path | None = None,
    progress: bool = True,
) -> RebuildStats:
    """Replay ``[start, end)`` into Redis and write ``fs:meta`` at the end."""
    configure_logging()
    log = logging.getLogger("features")
    started_at = datetime.now(UTC)
    stats = RebuildStats(started_at=started_at, lookback_s=lookback_s)

    redis: Redis = Redis.from_url(settings.redis_url, decode_responses=True)
    consumer = AIOKafkaConsumer(
        bootstrap_servers=settings.kafka_bootstrap,
        enable_auto_commit=False,
        auto_offset_reset="earliest",
    )
    consumer_started = False

    try:
        if await _meta_exists(redis) and not flush:
            raise RebuildRefused

        prev_generation = await _read_generation(redis)
        if flush:
            await _await(redis.flushdb())
            log.info("flushed redis db before rebuild")

        await consumer.start()
        consumer_started = True
        partitions = [
            TopicPartition(settings.raw_topic, index) for index in range(settings.n_partitions)
        ]
        consumer.assign(partitions)

        end_map = await consumer.end_offsets(partitions)
        now_ms = wall_now_ms()
        lookback_ms = lookback_s * 1_000
        stamp_map = {tp: now_ms - lookback_ms for tp in partitions}
        start_hits = await consumer.offsets_for_times(stamp_map)

        active: set[TopicPartition] = set()
        for tp in partitions:
            end = int(end_map[tp])
            hit = start_hits.get(tp)
            start = end if hit is None else int(hit.offset)
            key = str(tp.partition)
            stats.start_offsets[key] = start
            stats.end_offsets[key] = end
            stats.per_partition[key] = PartitionStats()
            if start >= end:
                consumer.pause(tp)
                continue
            consumer.seek(tp, start)
            active.add(tp)

        sha = await load_script(redis)
        last_report = time.monotonic()
        pending: list[tuple[TransactionEvent, ConsumerRecord]] = []

        async def flush_pending() -> None:
            nonlocal sha
            if not pending:
                return
            apply_now = wall_now_ms()
            sha, outcomes = await _apply_batch(redis, sha, pending, now_ms=apply_now)
            for (_event, record), outcome in zip(pending, outcomes, strict=True):
                _count(stats, outcome)
                _note_partition_read(stats, record.partition)
            stats.events_read += len(pending)
            pending.clear()

        while active:
            fetched = await consumer.getmany(
                *active,
                timeout_ms=_GETMANY_TIMEOUT_MS,
                max_records=batch_size,
            )
            if not fetched:
                for tp in list(active):
                    end = stats.end_offsets[str(tp.partition)]
                    if await consumer.position(tp) >= end:
                        consumer.pause(tp)
                        active.discard(tp)
                continue

            for tp, records in fetched.items():
                end = stats.end_offsets[str(tp.partition)]
                for record in records:
                    if record.offset >= end:
                        continue
                    payload = record.value
                    if payload is None:
                        stats.skipped += 1
                        stats.events_read += 1
                        _note_partition_read(stats, tp.partition)
                        continue
                    try:
                        event = TransactionEvent.from_bytes(payload)
                    except ValidationError:
                        stats.skipped += 1
                        stats.events_read += 1
                        _note_partition_read(stats, tp.partition)
                        log.info(
                            "skipped invalid payload",
                            extra={
                                "event_id": event_id_from_bytes(payload),
                                "partition": record.partition,
                                "offset": record.offset,
                                "outcome": "skipped",
                            },
                        )
                        continue
                    pending.append((event, record))
                    if len(pending) >= batch_size:
                        await flush_pending()

                if await consumer.position(tp) >= end:
                    consumer.pause(tp)
                    active.discard(tp)

            await flush_pending()

            if progress:
                now = time.monotonic()
                if now - last_report >= _PROGRESS_INTERVAL_S:
                    elapsed = (datetime.now(UTC) - started_at).total_seconds()
                    rate = stats.events_read / elapsed if elapsed > 0 else 0.0
                    print(
                        f"events_read={stats.events_read} events_per_s={rate:.1f}",
                        file=sys.stderr,
                        flush=True,
                    )
                    last_report = now

        await flush_pending()

        generation = prev_generation + 1
        await write_store_meta(
            redis,
            source="rebuild",
            generation=generation,
            now_ms=wall_now_ms(),
        )
        stats.generation = generation
        stats.finished_at = datetime.now(UTC)
        log.info(
            "rebuild finished",
            extra={
                "applied": stats.applied,
                "dup": stats.dup,
                "dup_event": stats.dup_event,
                "skipped": stats.skipped,
                "events_read": stats.events_read,
            },
        )
    finally:
        await _await(redis.aclose())
        if consumer_started:
            with contextlib.suppress(Exception):
                await consumer.stop()

    _emit_summary(stats, out=out)
    return stats


def _emit_summary(stats: RebuildStats, *, out: Path | None) -> None:
    payload = summary_dict(stats)
    print(json.dumps(payload, sort_keys=True), flush=True)
    if out is not None:
        out.write_text(json.dumps(payload, indent=2, sort_keys=True) + "\n", encoding="utf-8")


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Rebuild the online Redis store from Kafka")
    parser.add_argument(
        "--flush",
        action="store_true",
        help="FLUSHDB before replay (required when fs:meta already exists)",
    )
    parser.add_argument("--lookback-s", type=int, default=_DEFAULT_LOOKBACK_S)
    parser.add_argument("--batch", type=int, default=_DEFAULT_BATCH)
    parser.add_argument("--out", type=Path, default=None)
    return parser


async def _amain(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    settings = Settings.from_env()
    try:
        await run_rebuild(
            settings,
            flush=args.flush,
            lookback_s=args.lookback_s,
            batch_size=args.batch,
            out=args.out,
        )
    except RebuildRefused:
        print(
            "fs:meta exists; pass --flush to rebuild (refuses to touch a live store)",
            file=sys.stderr,
        )
        return 2
    return 0


def main(argv: list[str] | None = None) -> int:
    return asyncio.run(_amain(argv))


if __name__ == "__main__":
    raise SystemExit(main())
