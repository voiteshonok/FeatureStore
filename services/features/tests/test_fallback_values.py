"""fallback_values returns the same catalog keys as serve()."""

import asyncio
from datetime import UTC, datetime

from fakeredis import FakeAsyncRedis
from hypothesis import assume, given, settings
from hypothesis import strategies as st
from support import seed_store_meta

from features.fallback import Snapshot, fallback_values
from features.freshness import serve
from schemas import FeatureRequest


def _token() -> st.SearchStrategy[str]:
    return st.text(
        min_size=1,
        max_size=12,
        alphabet=st.characters(whitelist_categories=("Ll", "Nd")),
    )


@given(
    card=st.none() | _token(),
    merchant=st.none() | _token(),
    with_coords=st.booleans(),
    lat=st.floats(min_value=-90, max_value=90, allow_nan=False, allow_infinity=False),
    lon=st.floats(min_value=-180, max_value=180, allow_nan=False, allow_infinity=False),
)
@settings(max_examples=40, deadline=None)
def test_fallback_keys_match_serve(
    card: str | None,
    merchant: str | None,
    with_coords: bool,
    lat: float,
    lon: float,
) -> None:
    assume(card is not None or merchant is not None)
    payload: dict[str, object] = {
        "card_token": card,
        "merchant_id": merchant,
        "ts": "2026-06-01T12:00:00Z",
        "lat": lat if with_coords else None,
        "lon": lon if with_coords else None,
    }
    request = FeatureRequest.model_validate(payload)
    when = datetime(2026, 6, 1, tzinfo=UTC)
    snapshots: dict[str, Snapshot | None] = {}
    if card is not None:
        snapshots["card"] = Snapshot(when, when, {"card_cnt_1m": 4, "card_sum_1m": 12})
    if merchant is not None:
        snapshots["merchant"] = Snapshot(
            when,
            when,
            {"merchant_cnt_24h": 2, "merchant_decline_rate_24h": 0.5},
        )

    async def _keys() -> list[str]:
        redis = FakeAsyncRedis(decode_responses=True)
        await seed_store_meta(redis)
        online = await serve(
            redis,
            request,
            now=when,
            n_partitions=4,
        )
        return list(online)

    assert list(fallback_values(request, snapshots, when)) == asyncio.run(_keys())
