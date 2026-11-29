"""Last known feature snapshot from ClickHouse (ADR-023).

One parameterized read for the card and merchant on a request. ``argMax``
picks the newest row before ReplacingMergeTree merges duplicates.
"""

from datetime import UTC, datetime, timedelta
from typing import Any

import clickhouse_connect
from clickhouse_connect.driver.exceptions import DatabaseError

from features.settings import Settings
from features.windows import to_epoch_ms
from schemas import FeatureRequest, FeatureSpec, FeatureStatus, FeatureValue
from schemas.catalog import CATALOG, Entity

_WINDOW = timedelta(hours=24)
_CONNECT_TIMEOUT_S = 0.1
_QUERY_TIMEOUT_S = 0.3
_LATEST = """
SELECT entity_type, entity_id,
       argMax(tuple(features, ingest_time, event_time), (event_time, ingest_time)) AS last
FROM featurestore.feature_snapshots
WHERE (entity_type, entity_id) IN {keys:Array(Tuple(String, String))}
  AND event_time >= {since:DateTime64(3)}
GROUP BY entity_type, entity_id
SETTINGS readonly = 1, max_execution_time = 0.3
"""


class Snapshot:
    """One entity's newest snapshot inside the 24 h window."""

    __slots__ = ("event_time", "features", "ingest_time")

    def __init__(
        self,
        event_time: datetime,
        ingest_time: datetime,
        features: dict[str, int | float],
    ) -> None:
        self.event_time = event_time
        self.ingest_time = ingest_time
        self.features = features


class SnapshotReader:
    """Read-only client for ``svc_features_read``."""

    def __init__(self, client: Any) -> None:
        self.client = client

    @classmethod
    async def connect(cls, settings: Settings) -> "SnapshotReader":
        """Open the async client. Connect 100 ms, each query 300 ms."""
        client = await clickhouse_connect.get_async_client(
            dsn=settings.clickhouse_url,
            username=settings.clickhouse_read_user,
            password=settings.clickhouse_read_password,
            database=settings.clickhouse_db,
            connect_timeout=_CONNECT_TIMEOUT_S,
            send_receive_timeout=_QUERY_TIMEOUT_S,
        )
        return cls(client)

    async def aclose(self) -> None:
        """Close the client."""
        close = getattr(self.client, "close", None)
        if close is not None:
            await close()

    async def ping(self) -> bool:
        """True when ``SELECT 1`` succeeds. Used by ``/ready`` (ADR-023)."""
        try:
            result = await self.client.query("SELECT 1")
        except (OSError, TimeoutError, DatabaseError):
            return False
        rows = result.result_rows
        return bool(rows) and rows[0][0] == 1

    async def latest(
        self,
        card_token: str | None,
        merchant_id: str | None,
        now: datetime,
    ) -> dict[Entity, Snapshot | None]:
        """Newest snapshot per requested entity, or None when it is missing or old."""
        keys: list[tuple[str, str]] = []
        found: dict[Entity, Snapshot | None] = {}
        if card_token:
            keys.append(("card", card_token))
            found["card"] = None
        if merchant_id:
            keys.append(("merchant", merchant_id))
            found["merchant"] = None
        if not keys:
            return {}
        since = now - _WINDOW
        result = await self.client.query(
            _LATEST,
            parameters={"keys": keys, "since": since},
        )
        for row in result.result_rows:
            entity = _entity(row[0])
            if entity is None or entity not in found:
                continue
            features, ingest_time, event_time = _triple(row[2])
            found[entity] = Snapshot(
                event_time=event_time,
                ingest_time=ingest_time,
                features=_typed_features(entity, features),
            )
        return found


def fallback_values(
    request: FeatureRequest,
    snapshots: dict[Entity, Snapshot | None],
    now: datetime,
) -> dict[str, FeatureValue]:
    """Catalog vector for a fallback read. Key order matches ``serve()``."""
    card = snapshots.get("card") if request.card_token else None
    merchant = snapshots.get("merchant") if request.merchant_id else None
    ordered: dict[str, FeatureValue] = {}
    for spec in CATALOG:
        if spec.agg == "geo_velocity":
            if request.card_token is not None:
                ordered[spec.name] = _catalog_default(spec)
        elif spec.entity == "card":
            if request.card_token is not None:
                ordered[spec.name] = _from_snapshot(spec, card, now)
        elif request.merchant_id is not None:
            ordered[spec.name] = _from_snapshot(spec, merchant, now)
    return ordered


def _catalog_default(spec: FeatureSpec) -> FeatureValue:
    return FeatureValue(value=spec.default, status=FeatureStatus.default)


def _from_snapshot(spec: FeatureSpec, snapshot: Snapshot | None, now: datetime) -> FeatureValue:
    if snapshot is None or spec.name not in snapshot.features:
        return _catalog_default(spec)
    age = max(0, to_epoch_ms(now) - to_epoch_ms(snapshot.ingest_time))
    return FeatureValue(
        value=snapshot.features[spec.name],
        as_of=snapshot.ingest_time,
        age_ms=age,
        status=FeatureStatus.fallback,
    )


def _entity(raw: object) -> Entity | None:
    if raw == "card" or raw == 1:
        return "card"
    if raw == "merchant" or raw == 2:
        return "merchant"
    return None


def _triple(raw: object) -> tuple[object, datetime, datetime]:
    if not isinstance(raw, (list, tuple)) or len(raw) != 3:
        msg = "snapshot argMax did not return a 3-tuple"
        raise TypeError(msg)
    features, ingest_time, event_time = raw
    return features, _as_utc(ingest_time), _as_utc(event_time)


def _as_utc(value: object) -> datetime:
    if not isinstance(value, datetime):
        msg = "snapshot time is not a datetime"
        raise TypeError(msg)
    if value.tzinfo is None:
        return value.replace(tzinfo=UTC)
    return value.astimezone(UTC)


def _typed_features(entity: Entity, raw: object) -> dict[str, int | float]:
    values = _as_mapping(raw)
    typed: dict[str, int | float] = {}
    for spec in CATALOG:
        if spec.entity != entity or spec.kind != "stream" or spec.name not in values:
            continue
        number = values[spec.name]
        if spec.agg in {"count", "sum"}:
            typed[spec.name] = int(number)
        else:
            typed[spec.name] = float(number)
    return typed


def _as_float(value: object) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        msg = "snapshot feature is not a number"
        raise TypeError(msg)
    return float(value)


def _as_mapping(raw: object) -> dict[str, float]:
    pairs: list[tuple[object, object]]
    if isinstance(raw, dict):
        pairs = list(raw.items())
    elif isinstance(raw, (list, tuple)):
        pairs = [(item[0], item[1]) for item in raw]
    else:
        msg = "snapshot features are not a map"
        raise TypeError(msg)
    return {str(key): _as_float(value) for key, value in pairs}
