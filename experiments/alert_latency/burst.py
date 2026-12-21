"""Sequential card-velocity burst with a timestamp on the threshold payment."""

from __future__ import annotations

import asyncio
import time
from dataclasses import dataclass
from datetime import UTC, datetime

import httpx

from ingestion.tokenize import tokenize
from simulator.config import SimulatorConfig, load_config
from simulator.generator import generate_burst
from simulator.population import pan_for_index
from simulator.sender import Stats, post_payment

THRESHOLD_PAYMENT = 6
BURST_COUNT = 8
INGESTION_URL = "http://localhost:8000"


@dataclass(frozen=True)
class BurstResult:
    """Outcome of one sequential burst. PANs are never stored here."""

    card_index: int
    card_token: str
    accepted: int
    duplicates: int
    failed: int
    t0_monotonic: float | None
    t0_utc: str | None
    threshold_accepted: bool


def card_token_for_index(card_index: int, key: bytes, config: SimulatorConfig) -> str:
    """HMAC token for ``card_index`` using the same PAN formula as the simulator."""
    pan = pan_for_index(card_index, bin=config.bin, length=config.pan_length)
    return tokenize(pan, key)


async def post_burst_sequential(
    client: httpx.AsyncClient,
    *,
    url: str,
    seed: int,
    card_index: int,
    count: int = BURST_COUNT,
    run_id: str,
    key: bytes,
    config: SimulatorConfig | None = None,
    threshold: int = THRESHOLD_PAYMENT,
) -> BurstResult:
    """POST ``count`` same-card payments one after another.

    ``t0`` is the instant ingestion answers 202 on payment ``threshold`` (1-based),
    the payment that takes ``card_cnt_1m`` from 5 to 6.
    """
    if threshold < 1 or threshold > count:
        msg = "threshold must be within the burst count"
        raise ValueError(msg)
    resolved = config if config is not None else load_config()
    items = generate_burst(
        resolved,
        seed=seed,
        card_index=card_index,
        count=count,
        run_id=run_id,
    )
    token = card_token_for_index(card_index, key, resolved)
    endpoint = url.rstrip("/") + "/v1/events"
    stats = Stats()
    lock = asyncio.Lock()
    t0_monotonic: float | None = None
    t0_utc: str | None = None
    accepted_seen = 0
    for index, item in enumerate(items, start=1):
        await post_payment(client, endpoint, item.payment, stats, lock)
        if stats.accepted > accepted_seen:
            accepted_seen = stats.accepted
            if index == threshold:
                t0_monotonic = time.monotonic()
                t0_utc = datetime.now(UTC).isoformat()
    return BurstResult(
        card_index=card_index,
        card_token=token,
        accepted=stats.accepted,
        duplicates=stats.duplicates,
        failed=stats.failed + stats.http_422,
        t0_monotonic=t0_monotonic,
        t0_utc=t0_utc,
        threshold_accepted=t0_monotonic is not None,
    )
