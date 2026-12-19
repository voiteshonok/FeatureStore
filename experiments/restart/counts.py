"""Full-store counts for NFR-5 (no sampling)."""

from __future__ import annotations

import os
import re
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any, Protocol

import clickhouse_connect
from clickhouse_connect.driver import Client

_MINUTE_COUNT_FIELD = re.compile(r"^m:\d+:c$")


class RedisLike(Protocol):
    def scan_iter(self, match: str, count: int = 100) -> Any: ...
    def zcard(self, name: str) -> Any: ...
    def hgetall(self, name: str) -> Any: ...


@dataclass(frozen=True)
class CountResult:
    accepted: int
    clickhouse_rows: int
    clickhouse_dup_gap: int
    redis_card_members: int
    redis_merchant_minute_counts: int

    @property
    def ch_lost(self) -> int:
        return max(0, self.accepted - self.clickhouse_rows)

    @property
    def ch_duped(self) -> int:
        return max(0, self.clickhouse_dup_gap)

    @property
    def redis_card_lost(self) -> int:
        return max(0, self.accepted - self.redis_card_members)

    @property
    def redis_card_duped(self) -> int:
        return max(0, self.redis_card_members - self.accepted)

    @property
    def redis_merchant_lost(self) -> int:
        return max(0, self.accepted - self.redis_merchant_minute_counts)

    @property
    def redis_merchant_duped(self) -> int:
        return max(0, self.redis_merchant_minute_counts - self.accepted)

    @property
    def lost(self) -> int:
        return max(self.ch_lost, self.redis_card_lost, self.redis_merchant_lost)

    @property
    def duped(self) -> int:
        return max(self.ch_duped, self.redis_card_duped, self.redis_merchant_duped)

    def to_dict(self) -> dict[str, int]:
        return {
            "accepted": self.accepted,
            "clickhouse_rows": self.clickhouse_rows,
            "clickhouse_dup_gap": self.clickhouse_dup_gap,
            "redis_card_members": self.redis_card_members,
            "redis_merchant_minute_counts": self.redis_merchant_minute_counts,
            "ch_lost": self.ch_lost,
            "ch_duped": self.ch_duped,
            "redis_card_lost": self.redis_card_lost,
            "redis_card_duped": self.redis_card_duped,
            "redis_merchant_lost": self.redis_merchant_lost,
            "redis_merchant_duped": self.redis_merchant_duped,
            "lost": self.lost,
            "duped": self.duped,
        }


def parse_simulator_summary(payload: Mapping[str, Any]) -> dict[str, Any]:
    """Normalize simulator JSON (last line / file)."""
    required = ("accepted", "duplicates", "failed", "http_503")
    missing = [key for key in required if key not in payload]
    if missing:
        msg = f"simulator summary missing keys: {missing}"
        raise ValueError(msg)
    return {
        "accepted": int(payload["accepted"]),
        "duplicates": int(payload["duplicates"]),
        "failed": int(payload["failed"]),
        "http_503": int(payload["http_503"]),
        "generated": int(payload.get("generated", 0)),
        "sent": int(payload.get("sent", 0)),
        "elapsed_s": float(payload.get("elapsed_s", 0.0)),
    }


def sum_card_zcard(redis: RedisLike, *, match: str = "card:*", count: int = 200) -> int:
    total = 0
    for key in redis.scan_iter(match=match, count=count):
        name = key.decode() if isinstance(key, bytes) else str(key)
        total += int(redis.zcard(name))
    return total


def sum_merchant_minute_counts(
    redis: RedisLike, *, match: str = "mfeat:*", count: int = 200
) -> int:
    total = 0
    for key in redis.scan_iter(match=match, count=count):
        name = key.decode() if isinstance(key, bytes) else str(key)
        fields = redis.hgetall(name)
        for field, value in fields.items():
            fname = field.decode() if isinstance(field, bytes) else str(field)
            if not _MINUTE_COUNT_FIELD.match(fname):
                continue
            raw = value.decode() if isinstance(value, bytes) else value
            total += int(raw)
    return total


def clickhouse_client() -> Client:
    password = os.environ.get("SVC_OFFLINE_PASSWORD", "")
    return clickhouse_connect.get_client(
        host="localhost",
        port=8123,
        username="svc_offline",
        password=password,
        database="featurestore",
    )


def clickhouse_counts(client: Client) -> tuple[int, int]:
    result = client.query(
        "SELECT count(), count() - uniqExact(event_id) FROM featurestore.events FINAL"
    )
    row = result.result_rows[0]
    return int(row[0]), int(row[1])


def collect_counts(*, accepted: int, redis: RedisLike, client: Client) -> CountResult:
    ch_rows, ch_gap = clickhouse_counts(client)
    cards = sum_card_zcard(redis)
    merchants = sum_merchant_minute_counts(redis)
    return CountResult(
        accepted=accepted,
        clickhouse_rows=ch_rows,
        clickhouse_dup_gap=ch_gap,
        redis_card_members=cards,
        redis_merchant_minute_counts=merchants,
    )
