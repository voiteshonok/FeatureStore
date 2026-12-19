"""Unit tests for NFR-5 report validity."""

from __future__ import annotations

import json
from pathlib import Path

from restart.counts import CountResult, parse_simulator_summary
from restart.recovery import KillRecovery
from restart.report import assess_validity, build_report, exit_code

_FIXTURES = Path(__file__).resolve().parent / "fixtures"


def _ok_counts(accepted: int = 1000) -> CountResult:
    return CountResult(
        accepted=accepted,
        clickhouse_rows=accepted,
        clickhouse_dup_gap=0,
        redis_card_members=accepted,
        redis_merchant_minute_counts=accepted,
    )


def test_valid_report() -> None:
    sim = parse_simulator_summary(
        json.loads((_FIXTURES / "simulator.json").read_text(encoding="utf-8"))
    )
    counts = _ok_counts(sim["accepted"])
    parity = {"validity": "VALID", "k4": 1.0}
    validity, reasons = assess_validity(
        simulator=sim,
        counts=counts,
        parity=parity,
        frozen_ok=True,
    )
    assert validity == "VALID"
    assert reasons == []
    report = build_report(
        validity=validity,
        reasons=reasons,
        simulator=sim,
        counts=counts,
        parity=parity,
        recoveries=[
            KillRecovery(
                kill_index=1,
                service="features-worker",
                resume_s=1.5,
                rewind_delta=10,
                dup_delta=2,
                dup_event_delta=0,
            )
        ],
        config={"target": "both", "seed": 42},
    )
    assert "validity: VALID" in report
    assert "NFR-5: PASS" in report
    assert "| 1000 | 1000 | 1000 | 1000 | 0 | 0 |" in report
    assert exit_code(validity="VALID", reasons=[]) == 0


def test_failed_simulator_invalid() -> None:
    sim = parse_simulator_summary(
        json.loads((_FIXTURES / "simulator_failed.json").read_text(encoding="utf-8"))
    )
    validity, reasons = assess_validity(
        simulator=sim,
        counts=_ok_counts(sim["accepted"]),
        parity={"validity": "VALID", "k4": 1.0},
        frozen_ok=True,
    )
    assert validity == "INVALID"
    assert any("failed=" in r for r in reasons)
    assert exit_code(validity="INVALID", reasons=reasons) == 2


def test_lost_events_invalid() -> None:
    sim = parse_simulator_summary(
        json.loads((_FIXTURES / "simulator.json").read_text(encoding="utf-8"))
    )
    counts = CountResult(
        accepted=1000,
        clickhouse_rows=999,
        clickhouse_dup_gap=0,
        redis_card_members=1000,
        redis_merchant_minute_counts=1000,
    )
    validity, reasons = assess_validity(
        simulator=sim,
        counts=counts,
        parity={"validity": "VALID", "k4": 1.0},
        frozen_ok=True,
    )
    assert validity == "INVALID"
    assert any("lost=" in r for r in reasons)
    assert exit_code(validity="INVALID", reasons=reasons) == 1
