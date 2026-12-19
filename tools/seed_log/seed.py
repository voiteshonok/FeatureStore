"""Generate TransactionEvents and publish them straight to Kafka."""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import json
import subprocess
import sys
import time
from collections.abc import Iterator
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from uuid import UUID

from aiokafka import AIOKafkaProducer

from ingestion.publisher import TOPIC
from ingestion.tokenize import load_key, to_event
from schemas import TransactionEvent
from simulator.config import load_config
from simulator.generator import GeneratedPayment, backfill_clock, generate

_ROOT = Path(__file__).resolve().parents[2]
_PRIMARY_KINDS_EXCLUDED = frozenset({"duplicate", "retry"})
_MAX_IN_FLIGHT = 10_000
_LINGER_MS = 20
_MAX_BATCH_SIZE = 256 * 1024
_PROGRESS_INTERVAL_S = 5.0
N_PARTITIONS = 4


@dataclass
class SeedStats:
    """Counters for a seed-log run."""

    events_primary: int = 0
    events_written: int = 0
    duplicates: int = 0
    event_ids: set[UUID] = field(default_factory=set)
    first_event_time: datetime | None = None
    last_event_time: datetime | None = None
    duration_s: float = 0.0
    seed: int = 0
    run_id: str = ""

    @property
    def unique_event_ids(self) -> int:
        return len(self.event_ids)

    @property
    def events_per_s(self) -> float:
        if self.duration_s <= 0:
            return 0.0
        return self.events_written / self.duration_s


def _is_primary(kind: str) -> bool:
    return kind not in _PRIMARY_KINDS_EXCLUDED


def iter_seed_events(
    *,
    events: int,
    hours: float,
    seed: int,
    run_id: str,
    key: bytes,
    t0: datetime | None = None,
) -> Iterator[tuple[GeneratedPayment, TransactionEvent]]:
    """Yield payments until ``events`` primaries (plus their duplicates/retries)."""
    if events < 1:
        msg = "events must be positive"
        raise ValueError(msg)
    if hours <= 0:
        msg = "hours must be positive"
        raise ValueError(msg)

    stamp = datetime.now(UTC) if t0 is None else t0
    tps = events / (hours * 3600.0)
    clock, horizon, floor = backfill_clock(stamp, timedelta(hours=hours), tps)
    config = load_config().model_copy(update={"tps": tps})
    stream = generate(
        config,
        seed,
        clock,
        run_id=run_id,
        horizon=horizon,
        floor=floor,
    )
    primary = 0
    finished = False
    for item in stream:
        if finished and _is_primary(item.kind):
            return
        event = to_event(item.payment, key, now=item.send_at)
        yield item, event
        if _is_primary(item.kind):
            primary += 1
            if primary >= events:
                finished = True


def summary_dict(stats: SeedStats, *, git_sha: str | None = None) -> dict[str, Any]:
    """JSON-serializable summary without PAN or card_token."""
    return {
        "events_primary": stats.events_primary,
        "events_written": stats.events_written,
        "duplicates": stats.duplicates,
        "unique_event_ids": stats.unique_event_ids,
        "first_event_time": (
            None if stats.first_event_time is None else stats.first_event_time.isoformat()
        ),
        "last_event_time": (
            None if stats.last_event_time is None else stats.last_event_time.isoformat()
        ),
        "duration_s": round(stats.duration_s, 3),
        "events_per_s": round(stats.events_per_s, 1),
        "seed": stats.seed,
        "run_id": stats.run_id,
        "git_sha": git_sha if git_sha is not None else _git_sha(),
    }


def _git_sha() -> str:
    completed = subprocess.run(
        ["git", "rev-parse", "HEAD"],
        cwd=_ROOT,
        check=False,
        capture_output=True,
        text=True,
    )
    if completed.returncode != 0:
        return "unknown"
    return completed.stdout.strip()


def _note_event_time(stats: SeedStats, event_time: datetime) -> None:
    if stats.first_event_time is None or event_time < stats.first_event_time:
        stats.first_event_time = event_time
    if stats.last_event_time is None or event_time > stats.last_event_time:
        stats.last_event_time = event_time


async def _make_producer(bootstrap: str) -> AIOKafkaProducer:
    common: dict[str, Any] = {
        "bootstrap_servers": bootstrap,
        "acks": "all",
        "enable_idempotence": True,
        "linger_ms": _LINGER_MS,
        "max_batch_size": _MAX_BATCH_SIZE,
    }
    last_error: BaseException | None = None
    for compression in ("lz4", None):
        kwargs = dict(common)
        if compression is not None:
            kwargs["compression_type"] = compression
        producer: AIOKafkaProducer | None = None
        try:
            producer = AIOKafkaProducer(**kwargs)
            await producer.start()
        except Exception as exc:
            last_error = exc
            if producer is not None:
                with contextlib.suppress(Exception):
                    await producer.stop()
            continue
        return producer
    msg = "failed to start Kafka producer"
    raise RuntimeError(msg) from last_error


async def _drain_one(pending: set[asyncio.Future[Any]]) -> None:
    done, _ = await asyncio.wait(pending, return_when=asyncio.FIRST_COMPLETED)
    for fut in done:
        pending.discard(fut)
        fut.result()


async def run_seed(
    *,
    events: int,
    hours: float,
    seed: int,
    run_id: str,
    bootstrap: str,
    hmac_key: str | Path,
    out: Path | None = None,
    progress: bool = True,
    t0: datetime | None = None,
) -> SeedStats:
    """Generate and publish events; return stats and optionally write ``--out``."""
    key = load_key(hmac_key)
    stats = SeedStats(seed=seed, run_id=run_id)
    producer = await _make_producer(bootstrap)
    pending: set[asyncio.Future[Any]] = set()
    started = time.monotonic()
    last_report = started

    try:
        for item, event in iter_seed_events(
            events=events,
            hours=hours,
            seed=seed,
            run_id=run_id,
            key=key,
            t0=t0,
        ):
            while len(pending) >= _MAX_IN_FLIGHT:
                await _drain_one(pending)

            future = await producer.send(
                TOPIC,
                value=event.to_bytes(),
                key=event.card_token.encode("utf-8"),
            )
            pending.add(future)

            stats.events_written += 1
            stats.event_ids.add(event.event_id)
            _note_event_time(stats, event.event_time)
            if item.kind == "duplicate":
                stats.duplicates += 1
            if _is_primary(item.kind):
                stats.events_primary += 1

            if progress:
                now = time.monotonic()
                if now - last_report >= _PROGRESS_INTERVAL_S:
                    elapsed = now - started
                    rate = stats.events_written / elapsed if elapsed > 0 else 0.0
                    print(
                        f"events_written={stats.events_written} events_per_s={rate:.1f}",
                        file=sys.stderr,
                        flush=True,
                    )
                    last_report = now

        if pending:
            await asyncio.gather(*pending)
    finally:
        stats.duration_s = time.monotonic() - started
        await producer.stop()

    _emit_summary(stats, out=out)
    return stats


def _emit_summary(stats: SeedStats, *, out: Path | None) -> None:
    payload = summary_dict(stats)
    print(json.dumps(payload, sort_keys=True), flush=True)
    if out is not None:
        out.write_text(json.dumps(payload, indent=2, sort_keys=True) + "\n", encoding="utf-8")


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Seed transactions.raw without HTTP ingestion")
    parser.add_argument("--events", type=int, default=100_000)
    parser.add_argument("--hours", type=float, default=1.0)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--run-id", default="k5")
    parser.add_argument("--bootstrap", default="localhost:29092")
    parser.add_argument("--hmac-key", default="secrets/hmac_key")
    parser.add_argument("--out", type=Path, default=None)
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    asyncio.run(
        run_seed(
            events=args.events,
            hours=args.hours,
            seed=args.seed,
            run_id=args.run_id,
            bootstrap=args.bootstrap,
            hmac_key=args.hmac_key,
            out=args.out,
        )
    )
    return 0
