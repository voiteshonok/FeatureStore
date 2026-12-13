"""Validity and report.md for NFR-5 restart experiment."""

from __future__ import annotations

import json
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any

from restart.counts import CountResult
from restart.recovery import KillRecovery


def assess_validity(
    *,
    simulator: Mapping[str, Any] | None,
    counts: CountResult | None,
    parity: Mapping[str, Any] | None,
    frozen_ok: bool,
) -> tuple[str, list[str]]:
    reasons: list[str] = []
    if not frozen_ok:
        reasons.append("frozen slice not reached")
    if simulator is None:
        reasons.append("simulator summary missing")
    else:
        if int(simulator.get("failed", 1)) > 0:
            reasons.append(f"simulator failed={simulator.get('failed')}")
    if counts is None:
        reasons.append("counts missing")
    else:
        if counts.lost > 0:
            reasons.append(f"lost={counts.lost}")
        if counts.duped > 0:
            reasons.append(f"duped={counts.duped}")
    if parity is None:
        reasons.append("parity pack missing")
    else:
        if parity.get("validity") != "VALID":
            reasons.append(f"parity INVALID: {parity.get('invalid_reason', 'unknown')}")
        k4 = parity.get("k4")
        if not isinstance(k4, (int, float)) or float(k4) < 1.0:
            reasons.append(f"parity K4={k4} (need 1.0)")
    if reasons:
        return "INVALID", reasons
    return "VALID", []


def build_report(
    *,
    validity: str,
    reasons: Sequence[str],
    simulator: Mapping[str, Any] | None,
    counts: CountResult | None,
    parity: Mapping[str, Any] | None,
    recoveries: Sequence[KillRecovery],
    config: Mapping[str, Any],
) -> str:
    lines = ["# Writer restart under load (NFR-5)", ""]
    if reasons:
        lines.append(f"validity: {validity} ({'; '.join(reasons)})")
    else:
        lines.append(f"validity: {validity}")
    lines.append("")

    lines.append(f"NFR-5: {'PASS' if validity == 'VALID' else 'FAIL'}")
    lines.append("")

    if simulator is not None:
        lines.append(
            f"Simulator: accepted={simulator.get('accepted')} "
            f"failed={simulator.get('failed')} http_503={simulator.get('http_503')} "
            f"duplicates={simulator.get('duplicates')}"
        )
    else:
        lines.append("Simulator: missing")
    lines.append("")

    lines.append("| accepted | ClickHouse | Redis cards | Redis merchants | lost | duped |")
    lines.append("| ---: | ---: | ---: | ---: | ---: | ---: |")
    if counts is None:
        lines.append("| — | — | — | — | — | — |")
    else:
        lines.append(
            f"| {counts.accepted} | {counts.clickhouse_rows} | "
            f"{counts.redis_card_members} | {counts.redis_merchant_minute_counts} | "
            f"{counts.lost} | {counts.duped} |"
        )
    lines.append("")

    if parity is not None:
        lines.append(f"Parity: validity={parity.get('validity')} K4={parity.get('k4')}")
    else:
        lines.append("Parity: missing")
    lines.append("")

    lines.append("| kill | service | resume_s | rewind_delta | dup_delta | dup_event_delta |")
    lines.append("| ---: | --- | ---: | ---: | ---: | ---: |")
    if not recoveries:
        lines.append("| — | — | — | — | — | — |")
    else:
        for row in recoveries:
            resume = f"{row.resume_s:.3f}" if row.resume_s is not None else "—"
            rewind = f"{row.rewind_delta:.0f}" if row.rewind_delta is not None else "—"
            dup = f"{row.dup_delta:.0f}" if row.dup_delta is not None else "—"
            dup_e = f"{row.dup_event_delta:.0f}" if row.dup_event_delta is not None else "—"
            lines.append(
                f"| {row.kill_index} | {row.service} | {resume} | {rewind} | {dup} | {dup_e} |"
            )
    lines.append("")

    lines.append("## Config snapshot")
    lines.append("")
    lines.append("```json")
    lines.append(json.dumps(dict(config), indent=2, sort_keys=True))
    lines.append("```")
    lines.append("")
    return "\n".join(lines)


def write_report(path: Path, text: str) -> None:
    path.write_text(text, encoding="utf-8")


def write_json(path: Path, payload: Mapping[str, Any] | list[Any]) -> None:
    path.write_text(json.dumps(payload, indent=2, sort_keys=True) + "\n", encoding="utf-8")


def exit_code(*, validity: str, reasons: Sequence[str]) -> int:
    if validity == "INVALID":
        # Setup / missing data vs criterion miss
        setup_markers = (
            "frozen slice",
            "simulator summary missing",
            "counts missing",
            "parity pack missing",
            "parity INVALID",
        )
        if any(any(m in r for m in setup_markers) for r in reasons):
            return 2
        if any(r.startswith("simulator failed") for r in reasons):
            return 2
        return 1
    return 0
