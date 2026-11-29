from datetime import UTC, datetime, timedelta
from uuid import uuid4

from failures.oracle import EntityOracle, compare_features
from schemas import FeatureSnapshot


def _snap(
    *,
    entity_type: str = "card",
    entity_id: str = "c1",
    features: dict[str, int | float] | None = None,
    ingest_age_s: float = 10.0,
) -> FeatureSnapshot:
    now = datetime.now(UTC)
    ingest = now - timedelta(seconds=ingest_age_s)
    return FeatureSnapshot(
        entity_type=entity_type,  # type: ignore[arg-type]
        entity_id=entity_id,
        event_id=uuid4(),
        event_time=ingest,
        ingest_time=ingest,
        features=features
        or {
            "card_cnt_1m": 1,
            "card_cnt_1h": 2,
            "card_cnt_24h": 3,
            "card_sum_1m": 10,
            "card_sum_1h": 20,
            "card_sum_24h": 30,
        },
        source_partition=0,
        source_offset=1,
    )


def test_oracle_keeps_newer_snapshot() -> None:
    oracle = EntityOracle()
    older = _snap(ingest_age_s=30, features={"card_cnt_24h": 1})
    newer = _snap(ingest_age_s=5, features={"card_cnt_24h": 9})
    # Fill required stream keys for validation
    older = _snap(ingest_age_s=30)
    newer = _snap(ingest_age_s=5)
    oracle.update(older)
    oracle.update(newer)
    got = oracle.get("card", "c1")
    assert got is not None
    assert got.features["card_cnt_24h"] == newer.features["card_cnt_24h"]


def test_compare_fallback_matches_oracle() -> None:
    oracle = EntityOracle()
    snap = _snap(ingest_age_s=10)
    oracle.update(snap)
    response = {
        name: {"status": "fallback", "value": value} for name, value in snap.features.items()
    }
    # geo is on_demand — ignored in stream compare
    response["geo_velocity_kmh"] = {"status": "default", "value": None}
    response["merchant_cnt_24h"] = {"status": "default", "value": 0}
    response["merchant_decline_rate_24h"] = {"status": "default", "value": 0}
    ok, reasons = compare_features(
        response_features=response,
        card_token="c1",
        merchant_id="m1",
        oracle=oracle,
        mode="fallback",
    )
    assert ok, reasons


def test_compare_ignores_events_within_lag_slack() -> None:
    oracle = EntityOracle()
    snap = _snap(ingest_age_s=0.5)  # newer than T−2s window relative to now
    oracle.update(snap)
    response = {
        "card_cnt_24h": {"status": "fallback", "value": 999},
        "card_cnt_1m": {"status": "fallback", "value": 999},
        "card_cnt_1h": {"status": "fallback", "value": 999},
        "card_sum_1m": {"status": "fallback", "value": 999},
        "card_sum_1h": {"status": "fallback", "value": 999},
        "card_sum_24h": {"status": "fallback", "value": 999},
        "merchant_cnt_24h": {"status": "default", "value": 0},
        "merchant_decline_rate_24h": {"status": "default", "value": 0},
        "geo_velocity_kmh": {"status": "default", "value": None},
    }
    ok, reasons = compare_features(
        response_features=response,
        card_token="c1",
        merchant_id="m1",
        oracle=oracle,
        mode="fallback",
    )
    assert ok, reasons


def test_compare_detects_mismatch() -> None:
    oracle = EntityOracle()
    snap = _snap(ingest_age_s=10)
    oracle.update(snap)
    response = {
        name: {"status": "fallback", "value": value} for name, value in snap.features.items()
    }
    response["card_cnt_24h"] = {"status": "fallback", "value": 999}
    response["merchant_cnt_24h"] = {"status": "default", "value": 0}
    response["merchant_decline_rate_24h"] = {"status": "default", "value": 0}
    response["geo_velocity_kmh"] = {"status": "default", "value": None}
    ok, reasons = compare_features(
        response_features=response,
        card_token="c1",
        merchant_id="m1",
        oracle=oracle,
        mode="fallback",
    )
    assert not ok
    assert any("card_cnt_24h" in r for r in reasons)
