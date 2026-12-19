"""Unit tests for seed_log generation (no Kafka)."""

from __future__ import annotations

import json
import re
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest

from pan_scan.scan import find_pans
from schemas import check_event_time
from seed_log.seed import _is_primary, iter_seed_events, summary_dict
from simulator.config import load_config

_DIGITS = re.compile(r"(?<![0-9])\d{13,19}(?![0-9])")
_HMAC = bytes.fromhex("ab" * 32)
_T0 = datetime(2026, 12, 11, 12, 0, 0, tzinfo=UTC)


def _primaries(seed: int, count: int, *, run_id: str = "unit") -> list[str]:
    ids: list[str] = []
    for item, event in iter_seed_events(
        events=count,
        hours=1.0,
        seed=seed,
        run_id=run_id,
        key=_HMAC,
        t0=_T0,
    ):
        if _is_primary(item.kind):
            ids.append(str(event.event_id))
            if len(ids) >= count:
                break
    return ids


def test_same_seed_same_event_ids() -> None:
    first = _primaries(42, 1_000)
    second = _primaries(42, 1_000)
    assert first == second
    assert len(first) == 1_000


def test_different_seeds_differ() -> None:
    assert _primaries(42, 200) != _primaries(43, 200)


def test_serialized_event_has_no_pan() -> None:
    for _item, event in iter_seed_events(
        events=50,
        hours=1.0,
        seed=7,
        run_id="pan",
        key=_HMAC,
        t0=_T0,
    ):
        payload = json.loads(event.to_bytes())
        assert "pan" not in payload
        text = event.to_bytes().decode("utf-8")
        assert find_pans(text) == []
        # Ignore float fractions (lat/lon) and the hex token; look for bare digit runs.
        scrubbed = re.sub(r"\.\d+", "", text.replace(event.card_token, ""))
        assert _DIGITS.search(scrubbed) is None


def test_event_times_pass_ingestion_window() -> None:
    hours = 2.0
    lo = _T0 - timedelta(hours=hours) - timedelta(hours=24)
    hi = _T0 + timedelta(seconds=5)
    for _item, event in iter_seed_events(
        events=2_000,
        hours=hours,
        seed=11,
        run_id="window",
        key=_HMAC,
        t0=_T0,
    ):
        assert check_event_time(event.event_time, event.ingest_time) is None
        assert lo <= event.event_time <= hi


def test_duplicate_rate_near_profile() -> None:
    config = load_config()
    primaries = 10_000
    duplicates = 0
    primary = 0
    for item, _event in iter_seed_events(
        events=primaries,
        hours=1.0,
        seed=99,
        run_id="dup",
        key=_HMAC,
        t0=_T0,
    ):
        if item.kind == "duplicate":
            duplicates += 1
        if _is_primary(item.kind):
            primary += 1
    assert primary == primaries
    rate = duplicates / primaries
    assert abs(rate - config.duplicate_rate) < 0.005


def test_summary_dict_omits_tokens(tmp_path: Path) -> None:
    from seed_log.seed import SeedStats

    stats = SeedStats(
        events_primary=1,
        events_written=2,
        duplicates=1,
        seed=1,
        run_id="x",
    )
    payload = summary_dict(stats, git_sha="deadbeef")
    text = json.dumps(payload)
    assert "card_token" not in text
    assert "pan" not in text
    assert payload["git_sha"] == "deadbeef"
    out = tmp_path / "summary.json"
    out.write_text(text)
    assert "pan" not in out.read_text()


@pytest.mark.parametrize("bad", [0, -1])
def test_iter_rejects_non_positive_events(bad: int) -> None:
    with pytest.raises(ValueError, match="events"):
        next(
            iter_seed_events(
                events=bad,
                hours=1.0,
                seed=1,
                run_id="x",
                key=_HMAC,
                t0=_T0,
            )
        )
