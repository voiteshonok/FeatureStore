"""Post-factum SQL oracle for fresh/stale K3 probes (ADR-005 slack)."""

from __future__ import annotations

import json
from collections import defaultdict
from collections.abc import Mapping, Sequence
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from clickhouse_connect.driver import Client
from parity.oracle_sql import (
    build_queries,
    fetch_card_features,
    fetch_merchant_features,
)

from failures.oracle import LAG_SLACK
from failures.prober import ProberStats
from schemas.catalog import CATALOG

_DECLINE_TOL = 1e-9
_STREAM = tuple(spec for spec in CATALOG if spec.kind == "stream")
_SLACK_MS = int(LAG_SLACK.total_seconds() * 1000)


def value_matches_slack(
    actual: object,
    lo: int | float,
    hi: int | float,
    *,
    agg: str,
) -> bool:
    """True when ``actual`` is legal under ADR-005 ingest slack.

    ``count`` / ``sum`` may land anywhere between the two oracles.
    ``decline_rate`` must equal one of the two bounds.
    """
    if actual is None:
        return False
    try:
        got = float(actual)  # type: ignore[arg-type]
    except (TypeError, ValueError):
        return False
    if agg in {"count", "sum"}:
        low = min(int(lo), int(hi))
        high = max(int(lo), int(hi))
        return low <= int(got) <= high
    return abs(got - float(lo)) <= _DECLINE_TOL or abs(got - float(hi)) <= _DECLINE_TOL


def compare_sql_features(
    response_features: Mapping[str, Any],
    *,
    card_lo: Mapping[str, int | float],
    card_hi: Mapping[str, int | float],
    merchant_lo: Mapping[str, int | float],
    merchant_hi: Mapping[str, int | float],
) -> tuple[bool, list[str]]:
    """Compare one API vector to the two SQL oracles at the same T."""
    reasons: list[str] = []
    for spec in _STREAM:
        entry = response_features.get(spec.name)
        if not isinstance(entry, Mapping):
            reasons.append(f"{spec.name}: missing")
            continue
        status = entry.get("status")
        value = entry.get("value")
        lo_map = card_lo if spec.entity == "card" else merchant_lo
        hi_map = card_hi if spec.entity == "card" else merchant_hi
        lo = lo_map.get(spec.name, 0 if spec.agg != "decline_rate" else 0.0)
        hi = hi_map.get(spec.name, 0 if spec.agg != "decline_rate" else 0.0)
        if status == "default":
            value = spec.default if spec.default is not None else 0
        if not value_matches_slack(value, lo, hi, agg=spec.agg):
            reasons.append(f"{spec.name}: value {value!r} not in slack [{lo!r}, {hi!r}]")
    return not reasons, reasons


def parse_probe_ts(raw: object) -> datetime | None:
    if not isinstance(raw, str):
        return None
    try:
        parsed = datetime.fromisoformat(raw.replace("Z", "+00:00"))
    except ValueError:
        return None
    if parsed.tzinfo is None:
        return parsed.replace(tzinfo=UTC)
    return parsed.astimezone(UTC)


def t_ms_of(when: datetime) -> int:
    return int(when.timestamp() * 1000)


def entity_as_of_ms(features: Mapping[str, Any], entity: str) -> int | None:
    """Writer watermark served with this entity, if the response carried one."""
    for spec in _STREAM:
        if spec.entity != entity:
            continue
        entry = features.get(spec.name)
        if not isinstance(entry, Mapping):
            continue
        parsed = parse_probe_ts(entry.get("as_of"))
        if parsed is not None:
            return t_ms_of(parsed)
    return None


def slack_ingest_before_ms(t_ms: int, as_of_ms: int | None) -> int:
    """Latest ingest_time that the lo oracle may count.

    ADR-005 drops events with ``ingest_time > T − 2 s``. Redis also cannot
    hold an event ingested after the served ``as_of`` watermark, which can
    lag ``T`` by more than 2 s while a merchant is still ``fresh`` (30 s).
    """
    cutoff = t_ms - _SLACK_MS
    if as_of_ms is None:
        return cutoff
    return min(cutoff, as_of_ms)


def recheck_fresh_rows(path: Path, client: Client) -> None:
    """Rewrite fresh/stale rows in ``prober.jsonl`` using the SQL oracle.

    Fallback rows keep the live snapshot comparison (ADR-023). ``T`` is the
    prober wall clock, matching the API window clock (server ``now``).
    """
    if not path.exists():
        return
    rows: list[dict[str, Any]] = []
    for line in path.read_text(encoding="utf-8").splitlines():
        try:
            payload = json.loads(line)
        except json.JSONDecodeError:
            continue
        if isinstance(payload, dict):
            rows.append(payload)

    by_key: dict[tuple[int, int, int], list[int]] = defaultdict(list)
    for index, row in enumerate(rows):
        if not _needs_sql(row):
            if row.get("source") == "fallback":
                row["oracle"] = "snapshot"
            continue
        when = parse_probe_ts(row.get("ts"))
        if when is None:
            row["oracle"] = "sql"
            row["value_ok"] = False
            row["value_reasons"] = ["missing probe ts"]
            row["k3_ok"] = False
            continue
        t_ms = t_ms_of(when)
        features = row.get("features")
        card_as_of = entity_as_of_ms(features, "card") if isinstance(features, Mapping) else None
        merchant_as_of = (
            entity_as_of_ms(features, "merchant") if isinstance(features, Mapping) else None
        )
        by_key[
            (
                t_ms,
                slack_ingest_before_ms(t_ms, card_as_of),
                slack_ingest_before_ms(t_ms, merchant_as_of),
            )
        ].append(index)

    queries_hi = build_queries()
    queries_lo = build_queries(ingest_cutoff=True)
    hi_cards: dict[int, dict[str, dict[str, int | float]]] = {}
    hi_merchants: dict[int, dict[str, dict[str, int | float]]] = {}
    for (t_ms, card_before, merchant_before), indexes in by_key.items():
        cards = sorted({str(rows[i]["card_token"]) for i in indexes if rows[i].get("card_token")})
        merchants = sorted(
            {str(rows[i]["merchant_id"]) for i in indexes if rows[i].get("merchant_id")}
        )
        if t_ms not in hi_cards:
            hi_cards[t_ms] = fetch_card_features(client, queries_hi, cards, t_ms=t_ms)
            hi_merchants[t_ms] = fetch_merchant_features(client, queries_hi, merchants, t_ms=t_ms)
        else:
            hi_cards[t_ms].update(fetch_card_features(client, queries_hi, cards, t_ms=t_ms))
            hi_merchants[t_ms].update(
                fetch_merchant_features(client, queries_hi, merchants, t_ms=t_ms)
            )
        card_hi = hi_cards[t_ms]
        merchant_hi = hi_merchants[t_ms]
        card_lo = fetch_card_features(
            client, queries_lo, cards, t_ms=t_ms, ingest_before_ms=card_before
        )
        merchant_lo = fetch_merchant_features(
            client,
            queries_lo,
            merchants,
            t_ms=t_ms,
            ingest_before_ms=merchant_before,
        )
        for index in indexes:
            row = rows[index]
            features = row.get("features")
            if not isinstance(features, Mapping):
                row["oracle"] = "sql"
                row["value_ok"] = False
                row["value_reasons"] = ["missing features payload"]
                row["k3_ok"] = False
                continue
            card_token = str(row.get("card_token") or "")
            merchant_id = str(row.get("merchant_id") or "")
            ok, reasons = compare_sql_features(
                features,
                card_lo=card_lo.get(card_token, {}),
                card_hi=card_hi.get(card_token, {}),
                merchant_lo=merchant_lo.get(merchant_id, {}),
                merchant_hi=merchant_hi.get(merchant_id, {}),
            )
            row["oracle"] = "sql"
            row["value_ok"] = ok
            row["value_reasons"] = reasons
            row["k3_ok"] = bool(row.get("http_status") == 200 and row.get("status_legal") and ok)

    path.write_text(
        "".join(json.dumps(row, ensure_ascii=False, default=str) + "\n" for row in rows),
        encoding="utf-8",
    )


def stats_from_jsonl(path: Path) -> ProberStats:
    """Rebuild prober counters from a (possibly rechecked) jsonl file."""
    stats = ProberStats()
    if not path.exists():
        return stats
    for line in path.read_text(encoding="utf-8").splitlines():
        try:
            row = json.loads(line)
        except json.JSONDecodeError:
            continue
        if not isinstance(row, dict):
            continue
        http_ok = row.get("http_status") == 200
        stats.record(
            phase=str(row.get("phase") or "other"),
            http_ok=http_ok,
            status_legal=bool(row.get("status_legal")),
            value_ok=bool(row.get("value_ok")),
            source=str(row.get("source") or "missing"),
        )
    return stats


def phase_rate(
    path: Path,
    *,
    phase: str,
    predicate: str,
) -> float | None:
    """Share of probes in ``phase`` matching ``predicate``.

    Predicates: ``status`` (HTTP 200 + legal statuses), ``value`` (HTTP 200 +
    value_ok), ``k3`` (both).
    """
    total = 0
    ok = 0
    if not path.exists():
        return None
    for line in path.read_text(encoding="utf-8").splitlines():
        try:
            row = json.loads(line)
        except json.JSONDecodeError:
            continue
        if not isinstance(row, dict) or row.get("phase") != phase:
            continue
        total += 1
        http_ok = row.get("http_status") == 200
        status_ok = http_ok and bool(row.get("status_legal"))
        value_ok = http_ok and bool(row.get("value_ok"))
        if predicate == "status" and status_ok:
            ok += 1
        elif predicate == "value" and value_ok:
            ok += 1
        elif predicate == "k3" and status_ok and value_ok:
            ok += 1
    if total <= 0:
        return None
    return ok / total


def oracle_counts(path: Path) -> dict[str, int]:
    counts: dict[str, int] = {}
    if not path.exists():
        return counts
    for line in path.read_text(encoding="utf-8").splitlines():
        try:
            row = json.loads(line)
        except json.JSONDecodeError:
            continue
        if not isinstance(row, dict):
            continue
        kind = str(row.get("oracle") or "unknown")
        counts[kind] = counts.get(kind, 0) + 1
    return counts


def _needs_sql(row: Mapping[str, Any]) -> bool:
    if row.get("http_status") != 200:
        return False
    source = row.get("source")
    if source == "fallback":
        return False
    features = row.get("features")
    if not isinstance(features, Mapping):
        return False
    statuses = [entry.get("status") for entry in features.values() if isinstance(entry, Mapping)]
    if statuses and all(status == "fallback" for status in statuses if status):
        return False
    return True


def stream_feature_names() -> Sequence[str]:
    return tuple(spec.name for spec in _STREAM)
