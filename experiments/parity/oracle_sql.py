"""Catalog-driven ClickHouse SQL oracle for stream features (ADR-004 / ADR-005)."""

from __future__ import annotations

import os
from collections.abc import Sequence
from dataclasses import dataclass
from typing import Any
from urllib.parse import urlparse

import clickhouse_connect
from clickhouse_connect.driver import Client

from schemas.catalog import CATALOG, FeatureSpec

_MINUTE_MS = 60_000
_BATCH = 1_000


@dataclass(frozen=True)
class OracleQueries:
    """Rendered SQL templates (ids bound at query time)."""

    card_sql: str
    merchant_sql: str
    card_features: tuple[str, ...]
    merchant_features: tuple[str, ...]


def stream_specs(entity: str) -> tuple[FeatureSpec, ...]:
    return tuple(spec for spec in CATALOG if spec.entity == entity and spec.kind == "stream")


def _ingest_pred(ingest_cutoff: bool) -> str:
    if not ingest_cutoff:
        return ""
    return " AND toUnixTimestamp64Milli(ingest_time) <= {ingest_before_ms:Int64}"


def _card_expr(spec: FeatureSpec, *, ingest_cutoff: bool = False) -> str:
    if spec.window is None:
        msg = f"{spec.name} has no window"
        raise ValueError(msg)
    window_ms = int(spec.window.total_seconds() * 1000)
    event_ms = "toUnixTimestamp64Milli(event_time)"
    in_window = (
        f"({event_ms} > {{t_ms:Int64}} - {window_ms} AND {event_ms} <= {{t_ms:Int64}}"
        f"{_ingest_pred(ingest_cutoff)})"
    )
    if spec.agg == "count":
        return f"countIf({in_window}) AS `{spec.name}`"
    if spec.agg == "sum":
        return f"sumIf(amount_minor, {in_window}) AS `{spec.name}`"
    msg = f"unsupported card aggregation {spec.agg!r} for {spec.name}"
    raise ValueError(msg)


def _merchant_expr(spec: FeatureSpec, *, ingest_cutoff: bool = False) -> str:
    bucket = "intDiv(toUnixTimestamp64Milli(event_time), 60000)"
    in_window = (
        f"({bucket} >= {{minute_lo:Int64}} AND {bucket} <= {{minute_hi:Int64}}"
        f"{_ingest_pred(ingest_cutoff)})"
    )
    if spec.agg == "count":
        return f"countIf({in_window}) AS `{spec.name}`"
    if spec.agg == "decline_rate":
        # 0.0 when count is 0 (ADR-005 / catalog default).
        return (
            f"if(countIf({in_window}) = 0, 0., "
            f"countIf({in_window} AND status = 'declined') "
            f"/ countIf({in_window})) AS `{spec.name}`"
        )
    msg = f"unsupported merchant aggregation {spec.agg!r} for {spec.name}"
    raise ValueError(msg)


def build_queries(*, ingest_cutoff: bool = False) -> OracleQueries:
    """Build card/merchant SELECT lists from the current catalog.

    ``ingest_cutoff`` adds ADR-005 slack: only events with
    ``ingest_time <= ingest_before_ms`` contribute. Bind that parameter
    at query time.
    """
    cards = stream_specs("card")
    merchants = stream_specs("merchant")
    if not cards:
        msg = "catalog has no stream card features"
        raise ValueError(msg)
    if not merchants:
        msg = "catalog has no stream merchant features"
        raise ValueError(msg)

    card_select = ",\n  ".join(_card_expr(spec, ingest_cutoff=ingest_cutoff) for spec in cards)
    merchant_select = ",\n  ".join(
        _merchant_expr(spec, ingest_cutoff=ingest_cutoff) for spec in merchants
    )
    card_sql = (
        "SELECT\n  card_token,\n  "
        f"{card_select}\n"
        "FROM featurestore.events FINAL\n"
        "WHERE card_token IN {ids:Array(String)}\n"
        "GROUP BY card_token"
    )
    merchant_sql = (
        "SELECT\n  merchant_id,\n  "
        f"{merchant_select}\n"
        "FROM featurestore.events FINAL\n"
        "WHERE merchant_id IN {ids:Array(String)}\n"
        "GROUP BY merchant_id"
    )
    return OracleQueries(
        card_sql=card_sql,
        merchant_sql=merchant_sql,
        card_features=tuple(spec.name for spec in cards),
        merchant_features=tuple(spec.name for spec in merchants),
    )


def clickhouse_client() -> Client:
    parsed = urlparse(os.environ.get("CLICKHOUSE_URL", "http://localhost:8123"))
    return clickhouse_connect.get_client(
        host=parsed.hostname or "localhost",
        port=parsed.port or 8123,
        username=os.environ.get("CLICKHOUSE_USER", "svc_offline"),
        password=os.environ.get(
            "CLICKHOUSE_PASSWORD",
            os.environ.get("SVC_OFFLINE_PASSWORD", "svc_offline_dev"),
        ),
        database=os.environ.get("CLICKHOUSE_DB", "featurestore"),
        connect_timeout=5,
        send_receive_timeout=120,
    )


def _rows_to_features(
    rows: Sequence[Sequence[Any]],
    column_names: Sequence[str],
    id_col: str,
    feature_names: Sequence[str],
) -> dict[str, dict[str, int | float]]:
    name_index = {name: index for index, name in enumerate(column_names)}
    id_i = name_index[id_col]
    out: dict[str, dict[str, int | float]] = {}
    for row in rows:
        entity_id = str(row[id_i])
        features: dict[str, int | float] = {}
        for name in feature_names:
            value = row[name_index[name]]
            if isinstance(value, bool):
                features[name] = int(value)
            elif isinstance(value, (int, float)):
                features[name] = value
            else:
                features[name] = float(value)
        out[entity_id] = features
    return out


def _chunks(ids: Sequence[str], size: int = _BATCH) -> list[list[str]]:
    return [list(ids[i : i + size]) for i in range(0, len(ids), size)]


def fetch_card_features(
    client: Client,
    queries: OracleQueries,
    card_tokens: Sequence[str],
    *,
    t_ms: int,
    ingest_before_ms: int | None = None,
) -> dict[str, dict[str, int | float]]:
    if not card_tokens:
        return {}
    merged: dict[str, dict[str, int | float]] = {
        token: {name: 0 for name in queries.card_features} for token in card_tokens
    }
    for batch in _chunks(card_tokens):
        parameters: dict[str, Any] = {"ids": batch, "t_ms": t_ms}
        if ingest_before_ms is not None:
            parameters["ingest_before_ms"] = ingest_before_ms
        result = client.query(
            queries.card_sql,
            parameters=parameters,
        )
        found = _rows_to_features(
            result.result_rows,
            result.column_names,
            "card_token",
            queries.card_features,
        )
        merged.update(found)
    return merged


def fetch_merchant_features(
    client: Client,
    queries: OracleQueries,
    merchant_ids: Sequence[str],
    *,
    t_ms: int,
    ingest_before_ms: int | None = None,
) -> dict[str, dict[str, int | float]]:
    if not merchant_ids:
        return {}
    minute_hi = t_ms // _MINUTE_MS
    minute_lo = minute_hi - 1_439
    defaults: dict[str, int | float] = {}
    for name in queries.merchant_features:
        for spec in stream_specs("merchant"):
            if spec.name == name:
                defaults[name] = 0.0 if spec.agg == "decline_rate" else 0
                break
    merged: dict[str, dict[str, int | float]] = {
        merchant_id: dict(defaults) for merchant_id in merchant_ids
    }
    for batch in _chunks(merchant_ids):
        parameters: dict[str, Any] = {
            "ids": batch,
            "minute_lo": minute_lo,
            "minute_hi": minute_hi,
        }
        if ingest_before_ms is not None:
            parameters["ingest_before_ms"] = ingest_before_ms
        result = client.query(
            queries.merchant_sql,
            parameters=parameters,
        )
        found = _rows_to_features(
            result.result_rows,
            result.column_names,
            "merchant_id",
            queries.merchant_features,
        )
        merged.update(found)
    return merged


def count_events_final(client: Client) -> int:
    result = client.query("SELECT count() FROM featurestore.events FINAL")
    return int(result.result_rows[0][0])
