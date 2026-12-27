"""SQL slack oracle for fresh/stale K3 probes."""

from __future__ import annotations

import json
from pathlib import Path

from failures.sql_oracle import (
    compare_sql_features,
    slack_ingest_before_ms,
    value_matches_slack,
)

_FIXTURE = Path(__file__).parent / "fixtures" / "baseline-4-vs-1.json"


def _card(**overrides: int | float) -> dict[str, int | float]:
    base: dict[str, int | float] = {
        "card_cnt_1m": 0,
        "card_cnt_1h": 0,
        "card_cnt_24h": 0,
        "card_sum_1m": 0,
        "card_sum_1h": 0,
        "card_sum_24h": 0,
    }
    base.update(overrides)
    return base


def _merchant(**overrides: int | float) -> dict[str, int | float]:
    base: dict[str, int | float] = {
        "merchant_cnt_24h": 0,
        "merchant_decline_rate_24h": 0.0,
    }
    base.update(overrides)
    return base


def test_slack_cutoff_uses_served_as_of_when_writer_lags() -> None:
    t_ms = 1_000_000
    assert slack_ingest_before_ms(t_ms, None) == t_ms - 2_000
    # Merchant stale_after is 30 s: as_of can trail T by more than 2 s.
    assert slack_ingest_before_ms(t_ms, t_ms - 3_700) == t_ms - 3_700
    assert slack_ingest_before_ms(t_ms, t_ms - 500) == t_ms - 2_000


def test_event_inside_slack_is_not_a_mismatch() -> None:
    # Redis already applied an event ingested within T-2s; SQL-without-slack
    # still shows the previous count.
    assert value_matches_slack(2, 1, 2, agg="count")
    features = {
        "card_cnt_1m": {"value": 1, "status": "fresh"},
        "card_cnt_1h": {"value": 2, "status": "fresh"},
        "card_cnt_24h": {"value": 2, "status": "fresh"},
        "card_sum_1m": {"value": 10, "status": "fresh"},
        "card_sum_1h": {"value": 20, "status": "fresh"},
        "card_sum_24h": {"value": 20, "status": "fresh"},
        "merchant_cnt_24h": {"value": 2, "status": "fresh"},
        "merchant_decline_rate_24h": {"value": 0.0, "status": "fresh"},
    }
    ok, reasons = compare_sql_features(
        features,
        card_lo=_card(
            card_cnt_1m=1,
            card_cnt_1h=1,
            card_cnt_24h=1,
            card_sum_1m=10,
            card_sum_1h=10,
            card_sum_24h=10,
        ),
        card_hi=_card(
            card_cnt_1m=1,
            card_cnt_1h=2,
            card_cnt_24h=2,
            card_sum_1m=10,
            card_sum_1h=20,
            card_sum_24h=20,
        ),
        merchant_lo=_merchant(merchant_cnt_24h=1),
        merchant_hi=_merchant(merchant_cnt_24h=2),
    )
    assert ok, reasons


def test_extra_event_older_than_slack_is_a_mismatch() -> None:
    assert not value_matches_slack(1, 2, 2, agg="count")
    features = {
        "card_cnt_1m": {"value": 1, "status": "fresh"},
        "card_cnt_1h": {"value": 1, "status": "fresh"},
        "card_cnt_24h": {"value": 1, "status": "fresh"},
        "card_sum_1m": {"value": 10, "status": "fresh"},
        "card_sum_1h": {"value": 10, "status": "fresh"},
        "card_sum_24h": {"value": 10, "status": "fresh"},
        "merchant_cnt_24h": {"value": 1, "status": "fresh"},
        "merchant_decline_rate_24h": {"value": 0.0, "status": "fresh"},
    }
    settled = _card(
        card_cnt_1m=1,
        card_cnt_1h=2,
        card_cnt_24h=2,
        card_sum_1m=10,
        card_sum_1h=20,
        card_sum_24h=20,
    )
    ok, reasons = compare_sql_features(
        features,
        card_lo=settled,
        card_hi=settled,
        merchant_lo=_merchant(merchant_cnt_24h=2),
        merchant_hi=_merchant(merchant_cnt_24h=2),
    )
    assert not ok
    assert any("card_cnt_24h" in reason for reason in reasons)


def test_decline_rate_matches_either_slack_bound() -> None:
    assert value_matches_slack(0.0, 0.0, 0.5, agg="decline_rate")
    assert value_matches_slack(0.5, 0.0, 0.5, agg="decline_rate")
    assert not value_matches_slack(0.25, 0.0, 0.5, agg="decline_rate")
    features = {
        "card_cnt_1m": {"value": 0, "status": "fresh"},
        "card_cnt_1h": {"value": 0, "status": "fresh"},
        "card_cnt_24h": {"value": 0, "status": "fresh"},
        "card_sum_1m": {"value": 0, "status": "fresh"},
        "card_sum_1h": {"value": 0, "status": "fresh"},
        "card_sum_24h": {"value": 0, "status": "fresh"},
        "merchant_cnt_24h": {"value": 2, "status": "fresh"},
        "merchant_decline_rate_24h": {"value": 0.5, "status": "fresh"},
    }
    ok, reasons = compare_sql_features(
        features,
        card_lo=_card(),
        card_hi=_card(),
        merchant_lo=_merchant(merchant_cnt_24h=2, merchant_decline_rate_24h=0.0),
        merchant_hi=_merchant(merchant_cnt_24h=2, merchant_decline_rate_24h=0.5),
    )
    assert ok, reasons


def test_baseline_four_vs_one_matches_when_clickhouse_confirms_four() -> None:
    row = json.loads(_FIXTURE.read_text(encoding="utf-8"))
    features = row["features"]
    snapshot = row["snapshot_oracle"]
    # Old snapshot oracle: last FeatureSnapshot saw one payment.
    assert features["card_cnt_24h"]["value"] == 4
    assert snapshot["card_cnt_24h"] == 1
    assert features["card_cnt_24h"]["value"] != snapshot["card_cnt_24h"]
    # ClickHouse FINAL has the four repeated seed payments the API served.
    confirmed = _card(
        card_cnt_1h=4,
        card_cnt_24h=4,
        card_sum_1h=6908,
        card_sum_24h=6908,
    )
    ok, reasons = compare_sql_features(
        features,
        card_lo=confirmed,
        card_hi=confirmed,
        merchant_lo=_merchant(merchant_cnt_24h=6),
        merchant_hi=_merchant(merchant_cnt_24h=6),
    )
    assert ok, reasons
