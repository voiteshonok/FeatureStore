"""Last-known FeatureSnapshot oracle from ``features.updates`` (ADR-023)."""

from __future__ import annotations

import threading
import time
from collections.abc import Mapping
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from typing import Any

from kafka import KafkaConsumer, TopicPartition

from schemas import FeatureSnapshot
from schemas.catalog import CATALOG, by_name

# ADR-005 / ADR-023: events newer than T − 2 s are not mismatches.
LAG_SLACK = timedelta(seconds=2)

_STREAM_24H = frozenset(
    spec.name for spec in CATALOG if spec.kind == "stream" and spec.window == timedelta(hours=24)
)
_STREAM_ALL = frozenset(spec.name for spec in CATALOG if spec.kind == "stream")


@dataclass
class EntityOracle:
    """Latest snapshot features per entity key."""

    by_entity: dict[tuple[str, str], FeatureSnapshot] = field(default_factory=dict)
    lock: threading.Lock = field(default_factory=threading.Lock)

    def update(self, snap: FeatureSnapshot) -> None:
        key = (snap.entity_type, snap.entity_id)
        with self.lock:
            current = self.by_entity.get(key)
            if current is None or _newer(snap, current):
                self.by_entity[key] = snap

    def get(self, entity_type: str, entity_id: str) -> FeatureSnapshot | None:
        with self.lock:
            return self.by_entity.get((entity_type, entity_id))

    def snapshot_map(self) -> dict[tuple[str, str], FeatureSnapshot]:
        with self.lock:
            return dict(self.by_entity)


def _newer(left: FeatureSnapshot, right: FeatureSnapshot) -> bool:
    return (left.event_time, left.ingest_time) > (right.event_time, right.ingest_time)


class OracleConsumer:
    """Background consumer that keeps the last snapshot per entity."""

    def __init__(
        self,
        *,
        bootstrap: str = "localhost:29092",
        topic: str = "features.updates",
    ) -> None:
        self._bootstrap = bootstrap
        self._topic = topic
        self.state = EntityOracle()
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None
        self._error: BaseException | None = None

    def start(self) -> None:
        if self._thread is not None:
            return
        self._thread = threading.Thread(target=self._run, name="oracle-consumer", daemon=True)
        self._thread.start()

    def stop(self, *, timeout_s: float = 5.0) -> None:
        self._stop.set()
        if self._thread is not None:
            self._thread.join(timeout=timeout_s)
            self._thread = None
        if self._error is not None:
            raise RuntimeError(f"oracle consumer failed: {self._error}") from self._error

    def _run(self) -> None:
        try:
            consumer = KafkaConsumer(
                bootstrap_servers=self._bootstrap,
                enable_auto_commit=False,
                auto_offset_reset="earliest",
                consumer_timeout_ms=500,
                value_deserializer=lambda raw: raw,
            )
            partitions = consumer.partitions_for_topic(self._topic)
            if not partitions:
                # Topic may appear shortly after stand start.
                deadline = time.monotonic() + 60.0
                while not partitions and time.monotonic() < deadline and not self._stop.is_set():
                    time.sleep(0.5)
                    partitions = consumer.partitions_for_topic(self._topic)
            if not partitions:
                msg = f"topic {self._topic} has no partitions"
                raise RuntimeError(msg)
            tps = [TopicPartition(self._topic, p) for p in sorted(partitions)]
            consumer.assign(tps)
            consumer.seek_to_beginning(*tps)
            while not self._stop.is_set():
                polled = consumer.poll(timeout_ms=500)
                for records in polled.values():
                    for record in records:
                        if record.value is None:
                            continue
                        snap = FeatureSnapshot.from_bytes(record.value)
                        self.state.update(snap)
            consumer.close()
        except BaseException as exc:  # noqa: BLE001 — surface on stop()
            self._error = exc


def compare_features(
    *,
    response_features: Mapping[str, Any],
    card_token: str,
    merchant_id: str,
    oracle: EntityOracle,
    mode: str,
    now: datetime | None = None,
) -> tuple[bool, list[str]]:
    """Return ``(ok, reasons)`` for one prober response vs the oracle.

    ``mode`` is ``fallback`` (all stream features) or ``online`` (24h windows only).
    """
    wall = now if now is not None else datetime.now(UTC)
    if wall.tzinfo is None:
        wall = wall.replace(tzinfo=UTC)
    reasons: list[str] = []
    names = _STREAM_ALL if mode == "fallback" else _STREAM_24H
    card = oracle.get("card", card_token)
    merchant = oracle.get("merchant", merchant_id)

    for name in sorted(names):
        spec = by_name(name)
        entry = response_features.get(name)
        if not isinstance(entry, Mapping):
            reasons.append(f"{name}: missing")
            continue
        status = entry.get("status")
        value = entry.get("value")
        snap = card if spec.entity == "card" else merchant
        if status == "default":
            if snap is None:
                continue
            # Snapshot exists but response says default — mismatch unless
            # the snapshot is outside the comparison window (handled below).
            if _snap_too_new(snap, wall):
                continue
            reasons.append(f"{name}: default but oracle has snapshot")
            continue
        if snap is None:
            if status in {"fallback", "fresh", "stale"} and value not in (None, 0, 0.0):
                reasons.append(f"{name}: no oracle snapshot but value={value!r}")
            continue
        if _snap_too_new(snap, wall):
            continue
        expected = snap.features.get(name)
        if expected is None:
            continue
        if not _values_equal(expected, value, agg=spec.agg):
            reasons.append(f"{name}: value {value!r} != oracle {expected!r}")
    return not reasons, reasons


def _snap_too_new(snap: FeatureSnapshot, now: datetime) -> bool:
    return snap.ingest_time > now - LAG_SLACK


def _values_equal(expected: int | float, actual: object, *, agg: str) -> bool:
    if actual is None:
        return False
    try:
        got = float(actual)  # type: ignore[arg-type]
    except (TypeError, ValueError):
        return False
    exp = float(expected)
    if agg in {"count", "sum"}:
        return int(got) == int(exp)
    return abs(got - exp) <= 1e-6
