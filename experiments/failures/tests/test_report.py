from pathlib import Path

from failures.journal import JournalStats
from failures.prober import ProberStats
from failures.report import (
    PhaseWindow,
    assess_validity,
    build_report,
    compute_k3,
    counter_value,
    k6_p99_ms,
)


def _k6(*, reqs: float = 50_000, failed_rate: float = 0.0, dropped: float = 0.0) -> dict:
    return {
        "metrics": {
            "http_reqs": {"values": {"count": reqs}},
            "http_req_failed": {"values": {"rate": failed_rate}},
            "dropped_iterations": {"values": {"count": dropped}},
            "http_req_duration": {"values": {"p(99)": 12.0}},
            "feat_resp_non_fresh": {"values": {"count": 100}},
            "feat_source_online": {"values": {"count": 40000}},
            "feat_source_fallback": {"values": {"count": 10000}},
            "feat_source_none": {"values": {"count": 0}},
        }
    }


def test_validity_passes_warmed_full_load() -> None:
    validity, reasons = assess_validity(
        k6_summary=_k6(reqs=50_000),
        target_rps=50,
        total_duration_s=1000,
        warmed=True,
        outside_fault_error_rate=0.0001,
        delay_available=True,
        fault="stop",
    )
    assert validity == "VALID"
    assert reasons == []


def test_validity_fails_without_warmup() -> None:
    validity, reasons = assess_validity(
        k6_summary=_k6(),
        target_rps=50,
        total_duration_s=1000,
        warmed=False,
        outside_fault_error_rate=0.0,
        delay_available=True,
        fault="stop",
    )
    assert validity == "INVALID"
    assert any("warm-up" in r for r in reasons)


def test_validity_fails_low_achieved_rps() -> None:
    validity, reasons = assess_validity(
        k6_summary=_k6(reqs=1000),
        target_rps=50,
        total_duration_s=1000,
        warmed=True,
        outside_fault_error_rate=0.0,
        delay_available=True,
        fault="stop",
    )
    assert validity == "INVALID"
    assert any("achieved load" in r for r in reasons)


def test_validity_fails_outside_fault_errors() -> None:
    validity, reasons = assess_validity(
        k6_summary=_k6(),
        target_rps=50,
        total_duration_s=1000,
        warmed=True,
        outside_fault_error_rate=0.01,
        delay_available=True,
        fault="stop",
    )
    assert validity == "INVALID"
    assert any("outside fault" in r for r in reasons)


def test_validity_delay_without_pumba() -> None:
    validity, reasons = assess_validity(
        k6_summary=_k6(),
        target_rps=50,
        total_duration_s=1000,
        warmed=True,
        outside_fault_error_rate=0.0,
        delay_available=False,
        fault="delay",
    )
    assert validity == "INVALID"
    assert any("pumba" in r for r in reasons)


def test_k3_from_prober_phase() -> None:
    stats = ProberStats()
    for _ in range(99):
        stats.record(
            phase="fault",
            http_ok=True,
            status_legal=True,
            value_ok=True,
            source="fallback",
        )
    stats.record(
        phase="fault",
        http_ok=True,
        status_legal=True,
        value_ok=False,
        source="fallback",
    )
    k3 = compute_k3(stats, phase="fault")
    assert k3 == 0.99


def test_counter_value_reads_k6_export() -> None:
    assert counter_value(_k6(), "feat_resp_non_fresh") == 100.0


def test_k6_p99_reads_flat_summary_export() -> None:
    nested = _k6()
    assert k6_p99_ms(nested) == 12.0
    flat = {"metrics": {"http_req_duration": {"p(99)": 6555.86, "avg": 1364.0}}}
    assert k6_p99_ms(flat) == 6555.86


def test_build_report_contains_k3(tmp_path: Path) -> None:
    _ = tmp_path
    stats = ProberStats()
    stats.record(
        phase="fault",
        http_ok=True,
        status_legal=True,
        value_ok=True,
        source="fallback",
    )
    report = build_report(
        component="redis",
        fault="stop",
        config={
            "validity": "VALID",
            "validity_reasons": [],
            "rps": 50,
            "seed": 42,
            "backfill_seed": 42,
            "live_seed": 43,
            "backfill_run_id": "warm-fail-42",
            "live_run_id": "live-redis-stop-42",
            "fault_duration_s": 600,
            "journal_expected": 100,
            "journal_match": True,
            "k3_status_fault": 1.0,
            "k3_values_fault": 1.0,
            "baseline_value_match": 1.0,
            "oracle_counts": {"snapshot": 1},
        },
        k6_summary=_k6(),
        prober=stats,
        journal=JournalStats(
            unique_request_ids=100,
            rows=100,
            by_reason={"redis_breaker_open": 100},
        ),
        phases=[
            PhaseWindow("baseline", 1.0, 2.0),
            PhaseWindow("fault", 2.0, 3.0),
            PhaseWindow("recovery", 3.0, 4.0),
        ],
        detect_s=0.4,
        recover_s=1.2,
        rebalances=0.0,
        rewind_events=0.0,
        k6_non_fresh=100.0,
    )
    assert "K3 (fault window)" in report
    assert "K3 status (fault)" in report
    assert "K3 values (fault)" in report
    assert "Baseline value-match (oracle control)" in report
    assert "validity: **VALID**" in report
    assert "Journal unique request_id: **100**" in report
    assert "Match: **yes**" in report
    assert "fallback probes use the last `features.updates` snapshot" in report
