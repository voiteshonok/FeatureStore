"""Unit tests for catalog-driven oracle SQL."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from pathlib import Path
from uuid import uuid4

import clickhouse_connect
import pytest
from testcontainers.community.clickhouse import ClickHouseContainer

from parity import oracle_sql
from parity.oracle_sql import build_queries, fetch_card_features, stream_specs
from schemas.catalog import CATALOG, FeatureSpec

_REPO = Path(__file__).resolve().parents[3]
_INIT = _REPO / "infra" / "clickhouse"
CLICKHOUSE_IMAGE = "clickhouse/clickhouse-server:25.3"
_SVC_OFFLINE_PASSWORD = "svc_offline_dev"  # noqa: S105


def test_build_queries_covers_all_stream_features() -> None:
    queries = build_queries()
    card_names = {spec.name for spec in stream_specs("card")}
    merchant_names = {spec.name for spec in stream_specs("merchant")}
    assert set(queries.card_features) == card_names
    assert set(queries.merchant_features) == merchant_names
    for name in card_names | merchant_names:
        blob = queries.card_sql + queries.merchant_sql
        assert name in blob
    assert "FINAL" in queries.card_sql
    assert "FINAL" in queries.merchant_sql
    assert "geo_velocity_kmh" not in queries.card_sql
    assert any(spec.name == "geo_velocity_kmh" for spec in CATALOG)
    # Card windows are open on the left: event_ms > T - window.
    assert "event_time) > {t_ms:Int64}" in queries.card_sql.replace(" ", "") or (
        "> {t_ms:Int64}" in queries.card_sql
    )
    cutoff = build_queries(ingest_cutoff=True)
    assert "ingest_before_ms" in cutoff.card_sql
    assert "ingest_before_ms" in cutoff.merchant_sql
    assert "ingest_before_ms" not in queries.card_sql


def test_unknown_card_agg_raises(monkeypatch: pytest.MonkeyPatch) -> None:
    bad = FeatureSpec(
        name="card_weird",
        entity="card",
        kind="stream",
        window=timedelta(minutes=1),
        agg="geo_velocity",
        stale_after=timedelta(seconds=5),
        default=0,
    )
    merchants = stream_specs("merchant")

    def fake(entity: str) -> tuple[FeatureSpec, ...]:
        if entity == "card":
            return (bad,)
        return merchants

    monkeypatch.setattr(oracle_sql, "stream_specs", fake)
    with pytest.raises(ValueError, match="unsupported card aggregation"):
        build_queries()


@pytest.fixture(scope="module")
def clickhouse_pair():
    container = (
        ClickHouseContainer(
            CLICKHOUSE_IMAGE,
            username="featurestore",
            password="featurestore",  # noqa: S106
            dbname="featurestore",
        )
        .with_env("CLICKHOUSE_DEFAULT_ACCESS_MANAGEMENT", "1")
        .with_env("SVC_OFFLINE_PASSWORD", _SVC_OFFLINE_PASSWORD)
        .with_env("SVC_FEATURES_READ_PASSWORD", "svc_features_read_dev")
        .with_volume_mapping(str(_INIT), "/docker-entrypoint-initdb.d", "ro")
    )
    with container:
        admin = clickhouse_connect.get_client(
            host=container.get_container_host_ip(),
            port=int(container.get_exposed_port(8123)),
            username="featurestore",
            password="featurestore",  # noqa: S106
            database="featurestore",
        )
        offline = clickhouse_connect.get_client(
            host=container.get_container_host_ip(),
            port=int(container.get_exposed_port(8123)),
            username="svc_offline",
            password=_SVC_OFFLINE_PASSWORD,
            database="featurestore",
        )
        yield admin, offline
        admin.close()
        offline.close()


@pytest.mark.integration
def test_card_window_boundary_open_on_left(clickhouse_pair) -> None:
    admin, offline = clickhouse_pair
    t = datetime(2026, 6, 1, 12, 0, 0, tzinfo=UTC)
    t_ms = int(t.timestamp() * 1000)
    token = f"boundary-{uuid4()}"
    at_left = t - timedelta(minutes=1)  # exactly T - window → excluded
    at_right = t  # exactly T → included
    admin.command("TRUNCATE TABLE featurestore.events")
    rows = []
    for when, amount in ((at_left, 11), (at_right, 22)):
        rows.append(
            [
                1,
                uuid4(),
                "pay",
                "m-1",
                amount,
                "EUR",
                "approved",
                when,
                token,
                None,
                None,
                when,
                0,
                0,
            ]
        )
    admin.insert(
        "featurestore.events",
        rows,
        column_names=[
            "schema_version",
            "event_id",
            "payment_id",
            "merchant_id",
            "amount_minor",
            "currency",
            "status",
            "event_time",
            "card_token",
            "lat",
            "lon",
            "ingest_time",
            "kafka_partition",
            "kafka_offset",
        ],
    )
    queries = build_queries()
    features = fetch_card_features(offline, queries, [token], t_ms=t_ms)
    assert features[token]["card_cnt_1m"] == 1
    assert features[token]["card_sum_1m"] == 22
