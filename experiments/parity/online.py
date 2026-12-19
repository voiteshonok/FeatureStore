"""Read stream features from Redis at a fixed T (same helpers as the API)."""

from __future__ import annotations

import asyncio
from collections.abc import Sequence

from redis.asyncio import Redis

from features.windows import card_stream_features, merchant_stream_features

_DEFAULT_CONCURRENCY = 64


async def fetch_card_features(
    redis: Redis,
    card_tokens: Sequence[str],
    *,
    t_ms: int,
    concurrency: int = _DEFAULT_CONCURRENCY,
) -> dict[str, dict[str, int | float]]:
    sem = asyncio.Semaphore(concurrency)
    out: dict[str, dict[str, int | float]] = {}

    async def one(token: str) -> None:
        async with sem:
            out[token] = await card_stream_features(redis, token, t_ms)

    await asyncio.gather(*(one(token) for token in card_tokens))
    return out


async def fetch_merchant_features(
    redis: Redis,
    merchant_ids: Sequence[str],
    *,
    t_ms: int,
    concurrency: int = _DEFAULT_CONCURRENCY,
) -> dict[str, dict[str, int | float]]:
    sem = asyncio.Semaphore(concurrency)
    out: dict[str, dict[str, int | float]] = {}

    async def one(merchant_id: str) -> None:
        async with sem:
            out[merchant_id] = await merchant_stream_features(redis, merchant_id, t_ms)

    await asyncio.gather(*(one(merchant_id) for merchant_id in merchant_ids))
    return out
