"""ClickHouse snapshot reader: newest row, 24 h cutoff, grant, catalog types."""

from datetime import UTC, datetime, timedelta
from pathlib import Path
from uuid import UUID, uuid4

import clickhouse_connect
import pytest
from clickhouse_connect.driver.exceptions import DatabaseError
from testcontainers.community.clickhouse import ClickHouseContainer

from features.fallback import SnapshotReader
from features.settings import Settings

pytestmark = pytest.mark.integration

CLICKHOUSE_IMAGE = "clickhouse/clickhouse-server:25.3"
_REPO_ROOT = Path(__file__).resolve().parents[3]
CLICKHOUSE_INIT_DIR = _REPO_ROOT / "infra" / "clickhouse"
_SVC_OFFLINE_PASSWORD = "svc_offline_dev"  # noqa: S105
_SVC_READ_PASSWORD = "svc_features_read_dev"  # noqa: S105
_COLUMNS = (
    "entity_type",
    "entity_id",
    "event_id",
    "event_time",
    "ingest_time",
    "features",
)


@pytest.fixture
def clickhouse_service():
    clickhouse = (
        ClickHouseContainer(
            CLICKHOUSE_IMAGE,
            username="featurestore",
            password="featurestore",  # noqa: S106
            dbname="featurestore",
        )
        .with_env("CLICKHOUSE_DEFAULT_ACCESS_MANAGEMENT", "1")
        .with_env("SVC_OFFLINE_PASSWORD", _SVC_OFFLINE_PASSWORD)
        .with_env("SVC_FEATURES_READ_PASSWORD", _SVC_READ_PASSWORD)
        .with_volume_mapping(str(CLICKHOUSE_INIT_DIR), "/docker-entrypoint-initdb.d", "ro")
    )
    with clickhouse:
        yield clickhouse


def _settings(clickhouse: ClickHouseContainer) -> Settings:
    host = clickhouse.get_container_host_ip()
    port = int(clickhouse.get_exposed_port(8123))
    return Settings(
        clickhouse_url=f"http://{host}:{port}",
        clickhouse_db="featurestore",
        clickhouse_read_user="svc_features_read",
        clickhouse_read_password=_SVC_READ_PASSWORD,
        metrics_port=0,
    )


def _writer(clickhouse: ClickHouseContainer):
    return clickhouse_connect.get_client(
        host=clickhouse.get_container_host_ip(),
        port=int(clickhouse.get_exposed_port(8123)),
        username="svc_offline",
        password=_SVC_OFFLINE_PASSWORD,
        database="featurestore",
    )


def _row(
    entity: str,
    entity_id: str,
    event_id: UUID,
    event_time: datetime,
    ingest_time: datetime,
    features: dict[str, float],
) -> tuple[object, ...]:
    return (entity, entity_id, event_id, event_time, ingest_time, features)


async def test_latest_picks_the_new_snapshot_and_types(
    clickhouse_service: ClickHouseContainer,
) -> None:
    now = datetime.now(UTC).replace(microsecond=0)
    event_id = uuid4()
    old = now - timedelta(hours=2)
    new = now - timedelta(minutes=5)
    stale = now - timedelta(hours=25)
    writer = _writer(clickhouse_service)
    writer.insert(
        table="feature_snapshots",
        data=[
            _row(
                "card",
                "card-1",
                event_id,
                old,
                old,
                {"card_cnt_1m": 1.0, "card_sum_1m": 10.0, "not_a_feature": 9.0},
            ),
            _row(
                "card",
                "card-1",
                event_id,
                new,
                new,
                {"card_cnt_1m": 5.0, "card_sum_1m": 40.0, "geo_velocity_kmh": 80.0},
            ),
            _row("card", "card-old", uuid4(), stale, stale, {"card_cnt_1m": 9.0}),
            _row(
                "merchant",
                "m-1",
                uuid4(),
                new,
                new,
                {"merchant_cnt_24h": 3.0, "merchant_decline_rate_24h": 0.25},
            ),
        ],
        column_names=_COLUMNS,
        database="featurestore",
    )
    writer.close()

    reader = await SnapshotReader.connect(_settings(clickhouse_service))
    try:
        assert await reader.ping()
        assert await reader.latest(None, None, now) == {}

        found = await reader.latest("card-1", "m-1", now)
        card = found["card"]
        assert card is not None
        assert card.event_time == new
        assert card.ingest_time == new
        assert card.features["card_cnt_1m"] == 5
        assert isinstance(card.features["card_cnt_1m"], int)
        assert card.features["card_sum_1m"] == 40
        assert isinstance(card.features["card_sum_1m"], int)
        assert "geo_velocity_kmh" not in card.features
        assert "not_a_feature" not in card.features

        merchant = found["merchant"]
        assert merchant is not None
        assert merchant.features["merchant_cnt_24h"] == 3
        assert isinstance(merchant.features["merchant_cnt_24h"], int)
        rate = merchant.features["merchant_decline_rate_24h"]
        assert rate == pytest.approx(0.25)
        assert isinstance(rate, float)

        missing = await reader.latest("card-missing", None, now)
        assert missing == {"card": None}
        stale_card = await reader.latest("card-old", None, now)
        assert stale_card == {"card": None}

        with pytest.raises(DatabaseError):
            await reader.client.command(
                "INSERT INTO featurestore.feature_snapshots "
                "(entity_type, entity_id, event_id, event_time, ingest_time, features) "
                "VALUES ('card', 'x', 'aaaaaaaa-bbbb-4ccc-8ddd-eeeeeeeeeeee', "
                "now64(3), now64(3), map('card_cnt_1m', 1))"
            )
    finally:
        await reader.aclose()
