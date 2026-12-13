"""Deterministic sample of active cards and merchants from events FINAL."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, datetime

from clickhouse_connect.driver import Client

_DAY_MS = 24 * 60 * 60 * 1000


@dataclass(frozen=True)
class Sample:
    """Sampled entity ids at a fixed T."""

    cards: list[str]
    merchants: list[str]
    cards_requested: int
    merchants_requested: int
    cards_available: int
    merchants_available: int


def _from_ms(t_ms: int) -> datetime:
    return datetime.fromtimestamp(t_ms / 1000, UTC)


def sample_entities(
    client: Client,
    *,
    t_ms: int,
    seed: int,
    cards: int,
    merchants: int,
) -> Sample:
    """Pick active ids in ``(T - 24h, T]`` ordered by ``cityHash64(id, seed)``."""
    t_dt = _from_ms(t_ms)
    floor_dt = _from_ms(t_ms - _DAY_MS)

    card_avail = client.query(
        """
        SELECT uniqExact(card_token)
        FROM featurestore.events FINAL
        WHERE event_time > {floor:DateTime64(3)}
          AND event_time <= {t:DateTime64(3)}
        """,
        parameters={"floor": floor_dt, "t": t_dt},
    ).result_rows[0][0]
    merchant_avail = client.query(
        """
        SELECT uniqExact(merchant_id)
        FROM featurestore.events FINAL
        WHERE event_time > {floor:DateTime64(3)}
          AND event_time <= {t:DateTime64(3)}
        """,
        parameters={"floor": floor_dt, "t": t_dt},
    ).result_rows[0][0]

    card_rows = client.query(
        """
        SELECT card_token
        FROM featurestore.events FINAL
        WHERE event_time > {floor:DateTime64(3)}
          AND event_time <= {t:DateTime64(3)}
        GROUP BY card_token
        ORDER BY cityHash64(card_token, {seed:UInt64})
        LIMIT {n:UInt64}
        """,
        parameters={"floor": floor_dt, "t": t_dt, "seed": seed, "n": cards},
    ).result_rows
    merchant_rows = client.query(
        """
        SELECT merchant_id
        FROM featurestore.events FINAL
        WHERE event_time > {floor:DateTime64(3)}
          AND event_time <= {t:DateTime64(3)}
        GROUP BY merchant_id
        ORDER BY cityHash64(merchant_id, {seed:UInt64})
        LIMIT {n:UInt64}
        """,
        parameters={"floor": floor_dt, "t": t_dt, "seed": seed, "n": merchants},
    ).result_rows

    return Sample(
        cards=[str(row[0]) for row in card_rows],
        merchants=[str(row[0]) for row in merchant_rows],
        cards_requested=cards,
        merchants_requested=merchants,
        cards_available=int(card_avail),
        merchants_available=int(merchant_avail),
    )
