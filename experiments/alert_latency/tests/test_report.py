"""Unit tests for NFR-3 report, masking, CSV redaction, and sequential t0."""

from __future__ import annotations

import asyncio
from pathlib import Path

import httpx

from alert_latency.burst import THRESHOLD_PAYMENT, post_burst_sequential
from alert_latency.report import (
    Sample,
    assess_validity,
    build_report,
    exit_code,
    mode_stats,
    nfr3_status,
    percentile,
    token_sha12,
    write_samples,
)
from alert_latency.sse import is_created_burst_alert, mask_card_token, parse_sse


def _sample(
    *,
    mode: str = "load",
    repeat: int = 1,
    delta_s: float | None = 0.4,
    missed: bool = False,
    miss_reason: str | None = None,
) -> Sample:
    return Sample(
        mode=mode,
        repeat=repeat,
        card_index=2_000_000 + repeat,
        token_sha12="abcd1234ef56",
        t0="2026-12-21T00:00:00+00:00",
        t1=None if missed else "2026-12-21T00:00:00.400000+00:00",
        delta_s=None if missed else delta_s,
        missed=missed,
        miss_reason=miss_reason,
    )


def test_percentile_p95() -> None:
    values = [float(i) for i in range(1, 21)]
    p95 = percentile(values, 95)
    assert p95 is not None
    assert 18.9 < p95 < 20.0


def test_mask_matches_stream_format() -> None:
    token = "abcd1234ffffeeee"  # noqa: S105
    assert mask_card_token(token) == "abcd…ee"
    payload = {
        "op": "created",
        "rule_name": "card_velocity_burst",
        "entity": "card",
        "entity_id": "abcd…ee",
    }
    assert is_created_burst_alert(payload, masked_id=mask_card_token(token))
    payload["op"] = "updated"
    assert not is_created_burst_alert(payload, masked_id=mask_card_token(token))


def test_parse_sse_alert_frame() -> None:
    buffer = (
        'event: stats\ndata: {"events_per_s": 1}\n\n'
        'event: alert\ndata: {"op":"created","rule_name":"card_velocity_burst",'
        '"entity":"card","entity_id":"abcd…ee","alert_id":"x"}\n\n'
        'event: alert\ndata: {"partial":'
    )
    events, rest = parse_sse(buffer)
    assert [name for name, _ in events] == ["stats", "alert"]
    assert events[1][1]["entity_id"] == "abcd…ee"
    assert rest.startswith("event: alert")


def test_valid_report_pass() -> None:
    samples = [_sample(mode="idle", repeat=i, delta_s=0.2) for i in range(1, 3)]
    samples += [_sample(mode="load", repeat=i, delta_s=0.5) for i in range(1, 3)]
    validity, reasons = assess_validity(
        samples=samples, repeats=2, stream_ok=True, login_ok=True, stand_ok=True
    )
    assert validity == "VALID"
    assert reasons == []
    report = build_report(validity=validity, reasons=reasons, samples=samples, config={"seed": 42})
    assert report.splitlines()[2] == "validity: VALID"
    assert "NFR-3: PASS" in report
    assert nfr3_status(samples) == "PASS"
    assert exit_code(validity=validity, samples=samples) == 0
    load = mode_stats(samples, "load")
    assert load["p95_s"] == 0.5


def test_unexplained_miss_invalid() -> None:
    samples = [_sample(mode="idle", repeat=1), _sample(mode="load", repeat=1, missed=True)]
    validity, reasons = assess_validity(
        samples=samples, repeats=1, stream_ok=True, login_ok=True, stand_ok=True
    )
    assert validity == "INVALID"
    assert any("without an explanation" in reason for reason in reasons)
    assert exit_code(validity=validity, samples=samples) == 2


def test_explained_miss_stays_valid_but_kpi_fails() -> None:
    samples = [
        _sample(mode="idle", repeat=1),
        _sample(
            mode="load",
            repeat=1,
            missed=True,
            miss_reason="rule did not fire: no matching SSE alert within timeout",
        ),
    ]
    validity, reasons = assess_validity(
        samples=samples, repeats=1, stream_ok=True, login_ok=True, stand_ok=True
    )
    assert validity == "VALID"
    report = build_report(validity=validity, reasons=reasons, samples=samples, config={})
    assert "Missed alerts" in report
    assert "rule did not fire" in report
    assert nfr3_status(samples) == "FAIL"
    assert exit_code(validity=validity, samples=samples) == 1


def test_slow_p95_is_kpi_fail_not_invalid() -> None:
    samples = [_sample(mode="idle", repeat=1, delta_s=0.2)]
    samples += [_sample(mode="load", repeat=1, delta_s=6.0)]
    validity, reasons = assess_validity(
        samples=samples, repeats=1, stream_ok=True, login_ok=True, stand_ok=True
    )
    assert validity == "VALID"
    assert reasons == []
    assert nfr3_status(samples) == "FAIL"


def test_samples_csv_has_no_pan_or_token(tmp_path: Path) -> None:
    token = "ab" * 32  # noqa: S105
    sample = Sample(
        mode="idle",
        repeat=1,
        card_index=2_000_000,
        token_sha12=token_sha12(token),
        t0="t0",
        t1="t1",
        delta_s=0.1,
        missed=False,
        miss_reason=None,
    )
    path = tmp_path / "samples.csv"
    write_samples(path, [sample])
    text = path.read_text(encoding="utf-8")
    assert token not in text
    assert "411111" not in text
    assert "pan" not in text.lower()
    assert sample.token_sha12 in text
    assert len(sample.token_sha12) == 12


def test_sequential_t0_is_sixth_202() -> None:
    accepted = {"n": 0}

    def handler(request: httpx.Request) -> httpx.Response:
        accepted["n"] += 1
        return httpx.Response(202, json={"duplicate": False})

    async def _run() -> None:
        transport = httpx.MockTransport(handler)
        async with httpx.AsyncClient(transport=transport) as client:
            result = await post_burst_sequential(
                client,
                url="http://ingestion.test",
                seed=42,
                card_index=2_000_000,
                count=8,
                run_id="test-burst",
                key=b"k" * 32,
            )
        assert accepted["n"] == 8
        assert result.threshold_accepted
        assert result.accepted == 8
        assert result.t0_monotonic is not None
        assert THRESHOLD_PAYMENT == 6

    asyncio.run(_run())


def test_t0_missing_when_sixth_payment_rejected() -> None:
    seen = {"n": 0}

    def handler(request: httpx.Request) -> httpx.Response:
        seen["n"] += 1
        if seen["n"] == 6:
            return httpx.Response(422, json={"title": "rejected"})
        return httpx.Response(202, json={"duplicate": False})

    async def _run() -> None:
        transport = httpx.MockTransport(handler)
        async with httpx.AsyncClient(transport=transport) as client:
            result = await post_burst_sequential(
                client,
                url="http://ingestion.test",
                seed=42,
                card_index=2_000_001,
                count=8,
                run_id="test-burst-fail",
                key=b"k" * 32,
            )
        assert not result.threshold_accepted
        assert result.t0_monotonic is None
        assert result.accepted == 7

    asyncio.run(_run())
