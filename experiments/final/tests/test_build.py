"""Unit tests for the diploma KPI final summary builder."""

from __future__ import annotations

from final.build import FINAL_DIR, _load_packs, build_rows, main


def test_build_rows_include_archived_and_ba_targets() -> None:
    packs = _load_packs()
    rows = build_rows(packs)
    by_kpi = {r.kpi: r for r in rows}

    assert by_kpi["K4 online/offline parity"].status == "met"
    assert "100.0000%" in by_kpi["K4 online/offline parity"].measured

    assert by_kpi["K5 rebuild 1M events (duration)"].status == "not met"
    assert "372" in by_kpi["K5 rebuild 1M events (duration)"].measured

    assert by_kpi["K2 p95 event→online"].status == "met"
    assert "not archived" in by_kpi["K2 p95 event→online"].pack

    assert by_kpi["NFR-11 scale 1→2 writers"].status == "met"
    assert "not archived" in by_kpi["NFR-11 scale 1→2 writers"].pack

    assert by_kpi["NFR-5 writer kill -9"].status == "met"
    assert by_kpi["NFR-3 alert p95 under load"].status == "met"


def test_main_writes_artifacts() -> None:
    assert main() == 0
    assert (FINAL_DIR / "summary.md").is_file()
    assert (FINAL_DIR / "summary.json").is_file()
    assert (FINAL_DIR / "k1_latency_vs_rps.png").is_file()
    assert (FINAL_DIR / "k5_rebuild_runs.png").is_file()
    assert (FINAL_DIR / "pan-scan.txt").is_file()
    text = (FINAL_DIR / "summary.md").read_text(encoding="utf-8")
    assert "Diploma KPI summary" in text
    assert "K5 rebuild" in text
