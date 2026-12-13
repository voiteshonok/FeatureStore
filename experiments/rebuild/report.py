"""Validity assessment and report.md for the K5 rebuild experiment."""

from __future__ import annotations

import json
import statistics
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any

_K5_GOAL_S = 300.0
_PRE_THRESHOLD = 0.999
_POST_THRESHOLD = 1.0


@dataclass(frozen=True)
class RunSummary:
    index: int
    events_read: int
    duration_s: float
    events_per_s: float
    lookback_s: int
    recovery_s: float | None
    parity_k4: float | None
    parity_validity: str | None
    fallback_source: str | None
    rebuild_path: str
    parity_path: str


def load_rebuild_summary(path: Path) -> dict[str, Any]:
    """Parse rebuild JSON file (may include progress lines before the summary)."""
    text = path.read_text(encoding="utf-8")
    last: dict[str, Any] | None = None
    for line in text.splitlines():
        line = line.strip()
        if not line.startswith("{"):
            continue
        try:
            payload = json.loads(line)
        except json.JSONDecodeError:
            continue
        if isinstance(payload, dict) and "duration_s" in payload and "events_read" in payload:
            last = payload
    if last is not None:
        return last
    # Pretty-printed whole file (when --out wrote indent=2 only).
    try:
        payload = json.loads(text)
    except json.JSONDecodeError as exc:
        raise ValueError(f"no rebuild summary JSON in {path}") from exc
    if isinstance(payload, dict) and "duration_s" in payload:
        return payload
    raise ValueError(f"no rebuild summary JSON in {path}")


def load_parity_config(path: Path) -> dict[str, Any]:
    payload = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(payload, dict):
        raise ValueError(f"parity config is not an object: {path}")
    return dict(payload)


def median_duration(runs: Sequence[RunSummary]) -> float | None:
    values = [run.duration_s for run in runs]
    if not values:
        return None
    return float(statistics.median(values))


def assess_validity(
    *,
    pre_parity: Mapping[str, Any] | None,
    runs: Sequence[RunSummary],
    expected_events: int,
    bottleneck_note: str | None = None,
) -> tuple[str, list[str]]:
    """Return ``(VALID|INVALID, reasons)``."""
    reasons: list[str] = []
    if pre_parity is None:
        reasons.append("pre-parity pack missing")
    else:
        if pre_parity.get("validity") != "VALID":
            reasons.append(f"pre-parity INVALID: {pre_parity.get('invalid_reason', 'unknown')}")
        k4 = pre_parity.get("k4")
        if not isinstance(k4, (int, float)) or float(k4) < _PRE_THRESHOLD:
            reasons.append(f"pre-parity K4 {k4} below {_PRE_THRESHOLD}")

    if not runs:
        reasons.append("no rebuild runs")

    for run in runs:
        if run.parity_validity != "VALID":
            reasons.append(f"run {run.index}: post-parity not VALID ({run.parity_validity})")
        if run.parity_k4 is None or run.parity_k4 < _POST_THRESHOLD:
            reasons.append(f"run {run.index}: post-parity K4={run.parity_k4} (need 1.0)")
        if run.fallback_source not in {"fallback", "none"}:
            reasons.append(
                f"run {run.index}: expected fallback/none after FLUSHALL, "
                f"got {run.fallback_source!r}"
            )

    med = median_duration(runs)
    if med is not None and med > _K5_GOAL_S and not bottleneck_note:
        reasons.append(f"K5 median duration_s={med:.3f} > {_K5_GOAL_S:.0f} without bottleneck note")

    if reasons:
        return "INVALID", reasons
    return "VALID", []


def build_report(
    *,
    validity: str,
    reasons: Sequence[str],
    pre_parity: Mapping[str, Any] | None,
    runs: Sequence[RunSummary],
    config: Mapping[str, Any],
    bottleneck_note: str | None = None,
) -> str:
    lines = ["# Rebuild → parity (K5 / US-4.3)", ""]
    if reasons:
        lines.append(f"validity: {validity} ({'; '.join(reasons)})")
    else:
        lines.append(f"validity: {validity}")
    lines.append("")

    if pre_parity is not None:
        lines.append(f"Pre-parity: validity={pre_parity.get('validity')} K4={pre_parity.get('k4')}")
    else:
        lines.append("Pre-parity: missing")
    lines.append("")

    lines.append("| run | events_read | duration_s | events/s | recovery_s | parity_post |")
    lines.append("| ---: | ---: | ---: | ---: | ---: | ---: |")
    for run in runs:
        rec = f"{run.recovery_s:.3f}" if run.recovery_s is not None else "—"
        k4 = f"{run.parity_k4:.6f}" if run.parity_k4 is not None else "—"
        lines.append(
            f"| {run.index} | {run.events_read} | {run.duration_s:.3f} | "
            f"{run.events_per_s:.1f} | {rec} | {k4} |"
        )
    lines.append("")

    med = median_duration(runs)
    durations = [run.duration_s for run in runs]
    if durations:
        lines.append(
            f"K5 duration_s: median={med:.3f}, "
            f"min={min(durations):.3f}, max={max(durations):.3f} "
            f"(goal ≤ {_K5_GOAL_S:.0f} s)"
        )
    else:
        lines.append("K5 duration_s: no runs")
    lines.append("")

    expected = int(config.get("events", 0) or 0)
    if runs and expected:
        read = runs[0].events_read
        lookback = runs[0].lookback_s
        if read < expected:
            lines.append(
                f"events_read ({read}) < EVENTS ({expected}): lookback window is "
                f"{lookback}s (24h+60s); only events in that Kafka window are replayed."
            )
        else:
            lines.append(f"events_read covers requested EVENTS ({expected}).")
        lines.append("")

    if bottleneck_note:
        lines.append("## Bottleneck")
        lines.append("")
        lines.append(bottleneck_note)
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


def write_config(path: Path, payload: Mapping[str, Any]) -> None:
    path.write_text(json.dumps(dict(payload), indent=2, sort_keys=True) + "\n", encoding="utf-8")


def exit_code(*, validity: str, median_s: float | None, bottleneck_note: str | None) -> int:
    if validity == "INVALID":
        return 2
    if median_s is not None and median_s > _K5_GOAL_S and not bottleneck_note:
        return 1
    return 0
