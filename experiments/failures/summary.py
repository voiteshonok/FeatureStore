"""Build ``summary.md`` across all failure scenario result dirs."""

from __future__ import annotations

import json
from collections.abc import Sequence
from pathlib import Path
from typing import Any

from failures.faults import SCENARIOS


def build_summary(results_root: Path, *, cut_reasons: Sequence[str] | None = None) -> str:
    """One markdown table for every known scenario under ``results_root``."""
    lines = [
        "# Failure experiments summary (K3)",
        "",
        "L = **50 RPS** (ladder 20261118; not a VALID F7 pack).",
        "",
        (
            "| Component | Fault | Validity | K3 (fault) | K3 status | K3 values | "
            "Baseline value-match | Detect s | Recover s | Rebalances | Journal match |"
        ),
        "| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |",
    ]
    seen: set[tuple[str, str]] = set()
    for component, fault in SCENARIOS:
        folder = results_root / f"{component}-{fault}"
        seen.add((component, fault))
        row = _row(folder, component, fault)
        lines.append(row)
    # Include unexpected dirs (split on last '-' so online-writer stays intact).
    known = {f"{c}-{f}" for c, f in SCENARIOS}
    for child in sorted(results_root.iterdir() if results_root.exists() else []):
        if not child.is_dir():
            continue
        if child.name in known:
            continue
        if "-" not in child.name:
            continue
        extra_component, extra_fault = child.name.rsplit("-", 1)
        if (extra_component, extra_fault) in seen:
            continue
        lines.append(_row(child, extra_component, extra_fault))
    if cut_reasons:
        lines.extend(["", "## Cuts / skips", ""])
        for reason in cut_reasons:
            lines.append(f"- {reason}")
    lines.append("")
    return "\n".join(lines)


def write_summary(
    results_root: Path,
    *,
    cut_reasons: Sequence[str] | None = None,
) -> Path:
    text = build_summary(results_root, cut_reasons=cut_reasons)
    path = results_root / "summary.md"
    path.write_text(text, encoding="utf-8")
    return path


def _row(folder: Path, component: str, fault: str) -> str:
    config = _load_json(folder / "config.json")
    report = folder / "report.md"
    if config is None and not report.exists():
        return f"| {component} | {fault} | missing | — | — | — | — | — | — | — | — |"
    validity = (config or {}).get("validity", "UNKNOWN")
    k3 = (config or {}).get("k3_fault")
    k3_status = (config or {}).get("k3_status_fault")
    k3_values = (config or {}).get("k3_values_fault")
    baseline_values = (config or {}).get("baseline_value_match")
    detect = (config or {}).get("detect_s")
    recover = (config or {}).get("recover_s")
    rebalances = (config or {}).get("rebalances")
    journal_match = (config or {}).get("journal_match")
    match = journal_match if journal_match is not None else "—"
    return (
        f"| {component} | {fault} | {validity} | {_pct(k3)} | {_pct(k3_status)} | "
        f"{_pct(k3_values)} | {_pct(baseline_values)} | {_num(detect)} | "
        f"{_num(recover)} | {_num(rebalances)} | {match} |"
    )


def _load_json(path: Path) -> dict[str, Any] | None:
    if not path.exists():
        return None
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
    except json.JSONDecodeError:
        return None
    return payload if isinstance(payload, dict) else None


def _pct(value: object) -> str:
    number = _as_float(value)
    if number is None:
        return "—"
    return f"{number:.4%}"


def _num(value: object) -> str:
    number = _as_float(value)
    if number is None:
        return "—" if value is None else str(value)
    return f"{number:.3f}"


def _as_float(value: object) -> float | None:
    if isinstance(value, bool):
        return None
    if isinstance(value, (int, float)):
        return float(value)
    if isinstance(value, str):
        try:
            return float(value)
        except ValueError:
            return None
    return None
