"""ADR-013 freshness for one card and merchant at a caller-supplied now."""

from datetime import UTC, datetime
from typing import Any

from redis.asyncio import Redis

from features.geo import velocity_kmh
from features.windows import (
    MERCHANT_BUCKETS,
    MERCHANT_READ_LUA,
    _await,
    _parse_merchant_sum,
    card_features_from_range,
    card_key,
    geo_key,
    merchant_features_from_sum,
    merchant_features_key,
    meta_key,
    minute_bucket,
    parse_geo,
    stream_specs,
    to_epoch_ms,
    watermark_key,
    window_ms,
)
from schemas import CATALOG, FeatureRequest, FeatureSpec, FeatureStatus, FeatureValue, partition_for


class StoreUninitialized(Exception):
    """Online Redis store has no ``fs:meta`` marker (T5.7)."""


def from_epoch_ms(epoch_ms: int) -> datetime:
    """UTC datetime at millisecond precision."""
    seconds, millis = divmod(epoch_ms, 1000)
    return datetime.fromtimestamp(seconds, UTC).replace(microsecond=millis * 1000)


def _default(spec: FeatureSpec) -> FeatureValue:
    return FeatureValue(value=spec.default, status=FeatureStatus.default)


def _measured(
    spec: FeatureSpec,
    value: int | float,
    as_of_ms: int,
    now_ms: int,
) -> FeatureValue:
    if spec.stale_after is None:
        msg = f"{spec.name} has no stale_after"
        raise ValueError(msg)
    age = max(0, now_ms - as_of_ms)
    limit = int(spec.stale_after.total_seconds() * 1000)
    status = FeatureStatus.fresh if age <= limit else FeatureStatus.stale
    return FeatureValue(
        value=value,
        as_of=from_epoch_ms(as_of_ms),
        age_ms=age,
        status=status,
    )


def _as_int(value: object) -> int:
    if isinstance(value, bool) or not isinstance(value, int | str | bytes):
        msg = "watermark field was not an integer"
        raise TypeError(msg)
    return int(value)


def _parse_watermarks(rows: list[object], n_partitions: int) -> list[int | None]:
    expected = n_partitions + 1
    if len(rows) < expected:
        msg = "watermark read returned an unexpected shape"
        raise TypeError(msg)
    marker = rows[0]
    if marker is None or _as_int(marker) == 0:
        raise StoreUninitialized
    parsed: list[int | None] = []
    for row in rows[1:expected]:
        parsed.append(None if row is None else _as_int(row))
    return parsed


def _card_from_values(
    values: dict[str, int | float] | None,
    *,
    as_of_ms: int | None,
    now_ms: int,
) -> dict[str, FeatureValue]:
    specs = stream_specs("card")
    if as_of_ms is None or values is None:
        return {spec.name: _default(spec) for spec in specs}
    if all(values[spec.name] == 0 for spec in specs):
        # Empty zset yields zeros; treat as default (no as_of).
        return {spec.name: _default(spec) for spec in specs}
    return {spec.name: _measured(spec, values[spec.name], as_of_ms, now_ms) for spec in specs}


def _merchant_from_values(
    values: dict[str, int | float],
    *,
    watermarks: list[int | None],
    now_ms: int,
) -> dict[str, FeatureValue]:
    specs = stream_specs("merchant")
    present = [value for value in watermarks if value is not None]
    if len(present) != len(watermarks):
        return {spec.name: _default(spec) for spec in specs}
    count_name = next(spec.name for spec in specs if spec.agg == "count")
    if values[count_name] == 0:
        return {spec.name: _default(spec) for spec in specs}
    as_of_ms = min(present)
    return {spec.name: _measured(spec, values[spec.name], as_of_ms, now_ms) for spec in specs}


def _geo_from_raw(
    raw: object,
    request: FeatureRequest,
    spec: FeatureSpec,
) -> FeatureValue:
    if request.lat is None or request.lon is None:
        return _default(spec)
    if not isinstance(raw, str):
        return _default(spec)
    origin_lat, origin_lon, origin_ms = parse_geo(raw)
    speed = velocity_kmh(
        origin_lat,
        origin_lon,
        origin_ms,
        request.lat,
        request.lon,
        to_epoch_ms(request.ts),
    )
    if speed is None:
        return _default(spec)
    return FeatureValue(value=speed, status=FeatureStatus.fresh)


def _queue_reads(
    pipe: Any,
    request: FeatureRequest,
    *,
    now_ms: int,
    n_partitions: int,
) -> None:
    pipe.exists(meta_key())
    for partition in range(n_partitions):
        pipe.hget(watermark_key(partition), "as_of_ms")
    card_token = request.card_token
    if card_token is not None:
        specs = stream_specs("card")
        widest = max(window_ms(spec) for spec in specs)
        pipe.zrangebyscore(
            card_key(card_token),
            f"({now_ms - widest}",
            now_ms,
            withscores=True,
        )
        if request.lat is not None and request.lon is not None:
            pipe.get(geo_key(card_token))
    if request.merchant_id is not None:
        current = minute_bucket(now_ms)
        first = current - MERCHANT_BUCKETS + 1
        pipe.eval(
            MERCHANT_READ_LUA,
            1,
            merchant_features_key(request.merchant_id),
            str(first),
            str(current),
        )


async def _read_pipeline(
    redis: Redis,
    request: FeatureRequest,
    *,
    now_ms: int,
    n_partitions: int,
) -> list[object]:
    pipe = redis.pipeline(transaction=False)
    _queue_reads(
        pipe,
        request,
        now_ms=now_ms,
        n_partitions=n_partitions,
    )
    rows = await _await(pipe.execute())
    if not isinstance(rows, list):
        msg = "feature read pipeline returned an unexpected shape"
        raise TypeError(msg)
    return rows


async def serve(
    redis: Redis,
    request: FeatureRequest,
    *,
    now: datetime,
    n_partitions: int,
) -> dict[str, FeatureValue]:
    """Catalog features for the requested card and/or merchant at ``now``.

    Only the sides present on the request are read and returned. Watermarks
    and any requested card window, merchant window and geo share one Redis
    pipeline (one Lua EVAL for the merchant sum).

    ``request.ts`` is not the window clock. Geo-velocity uses it only as the
    time of the request coordinates.
    """
    now_ms = to_epoch_ms(now)
    rows = await _read_pipeline(
        redis,
        request,
        now_ms=now_ms,
        n_partitions=n_partitions,
    )
    watermarks = _parse_watermarks(rows, n_partitions)
    card: dict[str, FeatureValue] | None = None
    geo: FeatureValue | None = None
    index = n_partitions + 1
    if request.card_token is not None:
        card_values = card_features_from_range(rows[index], now_ms)
        index += 1
        partition = partition_for(request.card_token, n_partitions)
        card = _card_from_values(
            card_values,
            as_of_ms=watermarks[partition],
            now_ms=now_ms,
        )
        geo_raw: object = None
        if request.lat is not None and request.lon is not None:
            geo_raw = rows[index]
            index += 1
        geo_spec = next(spec for spec in CATALOG if spec.agg == "geo_velocity")
        geo = _geo_from_raw(geo_raw, request, geo_spec)
    merchant: dict[str, FeatureValue] | None = None
    if request.merchant_id is not None:
        total_count, total_declined = _parse_merchant_sum(rows[index])
        merchant = _merchant_from_values(
            merchant_features_from_sum(total_count, total_declined),
            watermarks=watermarks,
            now_ms=now_ms,
        )
    ordered: dict[str, FeatureValue] = {}
    for spec in CATALOG:
        if spec.agg == "geo_velocity":
            if geo is not None:
                ordered[spec.name] = geo
        elif spec.entity == "card":
            if card is not None:
                ordered[spec.name] = card[spec.name]
        elif merchant is not None:
            ordered[spec.name] = merchant[spec.name]
    return ordered
