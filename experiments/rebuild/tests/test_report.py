"""Unit tests for K5 report parsing and validity."""

from __future__ import annotations

import json
from pathlib import Path

from rebuild.report import (
    RunSummary,
    assess_validity,
    build_report,
    exit_code,
    load_rebuild_summary,
    median_duration,
)

_FIXTURES = Path(__file__).resolve().parent / "fixtures"


def _load(name: str) -> dict:
    return json.loads((_FIXTURES / name).read_text(encoding="utf-8"))


def _run_from_rebuild(
    index: int,
    rebuild_name: str,
    *,
    parity_k4: float = 1.0,
    parity_validity: str = "VALID",
    fallback_source: str = "fallback",
    recovery_s: float = 185.0,
) -> RunSummary:
    summary = load_rebuild_summary(_FIXTURES / rebuild_name)
    return RunSummary(
        index=index,
        events_read=int(summary["events_read"]),
        duration_s=float(summary["duration_s"]),
        events_per_s=float(summary["events_per_s"]),
        lookback_s=int(summary["lookback_s"]),
        recovery_s=recovery_s,
        parity_k4=parity_k4,
        parity_validity=parity_validity,
        fallback_source=fallback_source,
        rebuild_path=f"rebuild-{index}.json",
        parity_path=f"parity-post-{index}",
    )


def test_load_rebuild_summary_one_line() -> None:
    summary = load_rebuild_summary(_FIXTURES / "rebuild-1.json")
    assert summary["events_read"] == 1_000_000
    assert summary["duration_s"] == 180.5


def test_load_rebuild_summary_skips_progress_lines() -> None:
    summary = load_rebuild_summary(_FIXTURES / "rebuild-2.json")
    assert summary["events_read"] == 1_000_000
    assert summary["duration_s"] == 200.0


def test_median_and_valid_report() -> None:
    pre = _load("parity-pre.json")
    runs = [
        _run_from_rebuild(1, "rebuild-1.json", recovery_s=190.0),
        _run_from_rebuild(2, "rebuild-2.json", recovery_s=210.0),
        _run_from_rebuild(3, "rebuild-1.json", recovery_s=195.0),
    ]
    validity, reasons = assess_validity(
        pre_parity=pre,
        runs=runs,
        expected_events=1_000_000,
    )
    assert validity == "VALID"
    assert reasons == []
    med = median_duration(runs)
    assert med == 180.5
    report = build_report(
        validity=validity,
        reasons=reasons,
        pre_parity=pre,
        runs=runs,
        config={"events": 1_000_000, "seed": 42},
    )
    assert "validity: VALID" in report
    assert "| 1 | 1000000 | 180.500 |" in report
    assert "K5 duration_s: median=180.500" in report
    assert exit_code(validity="VALID", median_s=med, bottleneck_note=None) == 0


def test_post_parity_miss_is_invalid() -> None:
    pre = _load("parity-pre.json")
    runs = [_run_from_rebuild(1, "rebuild-1.json", parity_k4=0.99)]
    validity, reasons = assess_validity(
        pre_parity=pre,
        runs=runs,
        expected_events=1_000_000,
    )
    assert validity == "INVALID"
    assert any("post-parity K4" in r for r in reasons)
    assert exit_code(validity="INVALID", median_s=180.0, bottleneck_note=None) == 2


def test_slow_k5_without_note_is_invalid() -> None:
    pre = _load("parity-pre.json")
    runs = [
        _run_from_rebuild(1, "rebuild-slow.json"),
        _run_from_rebuild(2, "rebuild-slow.json"),
        _run_from_rebuild(3, "rebuild-slow.json"),
    ]
    validity, reasons = assess_validity(
        pre_parity=pre,
        runs=runs,
        expected_events=1_000_000,
    )
    assert validity == "INVALID"
    assert any("without bottleneck note" in r for r in reasons)
    assert exit_code(validity="VALID", median_s=420.0, bottleneck_note=None) == 1


def test_slow_k5_with_bottleneck_note_is_valid() -> None:
    pre = _load("parity-pre.json")
    runs = [_run_from_rebuild(1, "rebuild-slow.json")]
    note = "single-pipeline Redis EVALSHA ~2.3k evt/s; partition parallelization pending"
    validity, reasons = assess_validity(
        pre_parity=pre,
        runs=runs,
        expected_events=1_000_000,
        bottleneck_note=note,
    )
    assert validity == "VALID"
    assert reasons == []
    report = build_report(
        validity=validity,
        reasons=reasons,
        pre_parity=pre,
        runs=runs,
        config={"events": 1_000_000},
        bottleneck_note=note,
    )
    assert "## Bottleneck" in report
    assert note in report
    assert exit_code(validity="VALID", median_s=420.0, bottleneck_note=note) == 0


def test_pre_parity_low_k4_invalid() -> None:
    pre = {"validity": "VALID", "k4": 0.99}
    validity, reasons = assess_validity(
        pre_parity=pre,
        runs=[_run_from_rebuild(1, "rebuild-1.json")],
        expected_events=1_000_000,
    )
    assert validity == "INVALID"
    assert any("pre-parity K4" in r for r in reasons)
