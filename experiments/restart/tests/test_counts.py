"""Unit tests for NFR-5 count helpers."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

from restart.counts import (
    CountResult,
    parse_simulator_summary,
    sum_card_zcard,
    sum_merchant_minute_counts,
)
from restart.recovery import parse_metrics_text, parse_seek_to_from_logs

_FIXTURES = Path(__file__).resolve().parent / "fixtures"


class _FakeRedis:
    def __init__(self, cards: dict[str, int], mfeats: dict[str, dict[str, str]]) -> None:
        self._cards = cards
        self._mfeats = mfeats

    def scan_iter(self, match: str, count: int = 100) -> Any:
        del count
        if match.startswith("card"):
            yield from self._cards
        else:
            yield from self._mfeats

    def zcard(self, name: str) -> int:
        return self._cards[name]

    def hgetall(self, name: str) -> dict[str, str]:
        return self._mfeats[name]


def test_parse_simulator_summary() -> None:
    payload = json.loads((_FIXTURES / "simulator.json").read_text(encoding="utf-8"))
    summary = parse_simulator_summary(payload)
    assert summary["accepted"] == 1000
    assert summary["failed"] == 0
    assert summary["http_503"] == 3


def test_sum_card_and_merchant_counts() -> None:
    fake = _FakeRedis(
        cards={"card:a": 4, "card:b": 6},
        mfeats={
            "mfeat:m1": {"m:100:c": "3", "m:100:s": "10", "h:1:c": "9"},
            "mfeat:m2": {"m:101:c": "7", "m:101:d": "1"},
        },
    )
    assert sum_card_zcard(fake) == 10
    assert sum_merchant_minute_counts(fake) == 10


def test_count_result_lost_duped() -> None:
    ok = CountResult(
        accepted=100,
        clickhouse_rows=100,
        clickhouse_dup_gap=0,
        redis_card_members=100,
        redis_merchant_minute_counts=100,
    )
    assert ok.lost == 0
    assert ok.duped == 0
    bad = CountResult(
        accepted=100,
        clickhouse_rows=90,
        clickhouse_dup_gap=2,
        redis_card_members=105,
        redis_merchant_minute_counts=100,
    )
    assert bad.ch_lost == 10
    assert bad.ch_duped == 2
    assert bad.redis_card_duped == 5
    assert bad.lost == 10
    assert bad.duped == 5


def test_parse_metrics_and_seek_logs() -> None:
    text = """
# HELP features_worker_rewind_events_total x
features_worker_rewind_events_total 12.0
features_events_total{outcome="dup"} 3.0
features_events_total{outcome="dup_event"} 1.0
features_events_total{outcome="applied"} 100.0
"""
    parsed = parse_metrics_text(text)
    assert parsed["rewind"] == 12.0
    assert parsed["dup"] == 3.0
    assert parsed["dup_event"] == 1.0
    logs = parse_seek_to_from_logs(
        '{"message": "partition assigned", "partition": 2, "seek_to": 42}\n'
    )
    assert logs == [{"seek_to": 42, "partition": 2}]
