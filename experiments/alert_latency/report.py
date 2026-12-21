"""Validity, percentiles, and report.md for NFR-3 alert latency."""

from __future__ import annotations

import csv
import hashlib
import json
import math
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any

NFR3_GOAL_S = 5.0
SAMPLE_FIELDS = (
    "mode",
    "repeat",
    "card_index",
    "token_sha12",
    "t0",
    "t1",
    "delta_s",
    "missed",
    "miss_reason",
)


@dataclass(frozen=True)
class Sample:
    """One burst → alert observation. Tokens are stored only as sha256 prefixes."""

    mode: str
    repeat: int
    card_index: int
    token_sha12: str
    t0: str | None
    t1: str | None
    delta_s: float | None
    missed: bool
    miss_reason: str | None


def token_sha12(card_token: str) -> str:
    """First 12 hex chars of SHA-256(card_token). Never hash or store a PAN."""
    return hashlib.sha256(card_token.encode()).hexdigest()[:12]


def percentile(values: Sequence[float], pct: float) -> float | None:
    """Linear-interpolated percentile. ``pct`` is in 0..100."""
    if not values:
        return None
    ordered = sorted(values)
    if len(ordered) == 1:
        return float(ordered[0])
    rank = (pct / 100.0) * (len(ordered) - 1)
    low = math.floor(rank)
    high = math.ceil(rank)
    if low == high:
        return float(ordered[low])
    weight = rank - low
    return float(ordered[low] * (1.0 - weight) + ordered[high] * weight)


def mode_stats(samples: Sequence[Sample], mode: str) -> dict[str, float | int | None]:
    chosen = [sample for sample in samples if sample.mode == mode]
    deltas = [sample.delta_s for sample in chosen if sample.delta_s is not None]
    misses = sum(1 for sample in chosen if sample.missed)
    return {
        "n": len(chosen),
        "misses": misses,
        "p50_s": percentile(deltas, 50),
        "p95_s": percentile(deltas, 95),
        "max_s": max(deltas) if deltas else None,
    }


def assess_validity(
    *,
    samples: Sequence[Sample],
    repeats: int,
    stream_ok: bool,
    login_ok: bool,
    stand_ok: bool,
) -> tuple[str, list[str]]:
    """Return ``(VALID|INVALID, reasons)``. Slow p95 is a KPI miss, not INVALID."""
    reasons: list[str] = []
    if not stand_ok:
        reasons.append("stand health check failed")
    if not login_ok:
        reasons.append("operator login failed")
    if not stream_ok:
        reasons.append("alert SSE stream failed")
    expected = repeats * 2
    if len(samples) != expected:
        reasons.append(f"expected {expected} samples, got {len(samples)}")
    unexplained = [
        sample
        for sample in samples
        if sample.missed and not (sample.miss_reason and sample.miss_reason.strip())
    ]
    if unexplained:
        reasons.append(f"{len(unexplained)} missed alerts without an explanation")
    if reasons:
        return "INVALID", reasons
    return "VALID", []


def nfr3_status(samples: Sequence[Sample]) -> str:
    stats = mode_stats(samples, "load")
    p95 = stats["p95_s"]
    misses = int(stats["misses"] or 0)
    if p95 is None:
        return "FAIL"
    if misses:
        return "FAIL"
    return "PASS" if float(p95) <= NFR3_GOAL_S else "FAIL"


def _fmt(value: float | int | None) -> str:
    if value is None:
        return "—"
    if isinstance(value, int):
        return str(value)
    return f"{value:.3f}"


def build_report(
    *,
    validity: str,
    reasons: Sequence[str],
    samples: Sequence[Sample],
    config: Mapping[str, Any],
) -> str:
    lines = ["# Alert latency (NFR-3 / US-5.1)", ""]
    if reasons:
        lines.append(f"validity: {validity} ({'; '.join(reasons)})")
    else:
        lines.append(f"validity: {validity}")
    lines.append("")
    lines.append(f"NFR-3: {nfr3_status(samples)}")
    lines.append("")
    lines.append(
        "t0 is the 202 on the 6th sequential payment of a card burst "
        "(`card_cnt_1m` crosses the `> 5` rule). t1 is the matching "
        "`card_velocity_burst` frame on the dashboard SSE stream."
    )
    lines.append("")
    lines.append("| mode | n | misses | p50_s | p95_s | max_s | goal |")
    lines.append("| --- | ---: | ---: | ---: | ---: | ---: | --- |")
    for mode in ("idle", "load"):
        stats = mode_stats(samples, mode)
        p95 = stats["p95_s"]
        goal = "—"
        if mode == "load" and p95 is not None:
            goal = "PASS" if float(p95) <= NFR3_GOAL_S else "FAIL"
        lines.append(
            f"| {mode} | {stats['n']} | {stats['misses']} | {_fmt(stats['p50_s'])} | "
            f"{_fmt(stats['p95_s'])} | {_fmt(stats['max_s'])} | {goal} |"
        )
    lines.append("")
    idle_miss = int(mode_stats(samples, "idle")["misses"] or 0)
    load_miss = int(mode_stats(samples, "load")["misses"] or 0)
    lines.append(f"Missed alerts (no SSE within timeout): idle={idle_miss}, load={load_miss}.")
    explained = [sample for sample in samples if sample.missed]
    if explained:
        lines.append("")
        lines.append("## Misses")
        lines.append("")
        for sample in explained:
            reason = sample.miss_reason or "unexplained"
            lines.append(
                f"- {sample.mode} repeat {sample.repeat} card_index={sample.card_index}: {reason}"
            )
    lines.append("")
    load_p95 = mode_stats(samples, "load")["p95_s"]
    if load_p95 is None:
        lines.append("Load p95: no successful samples.")
    else:
        cmp = "≤" if float(load_p95) <= NFR3_GOAL_S else ">"
        lines.append(f"Load p95 {float(load_p95):.3f} s {cmp} {NFR3_GOAL_S:.0f} s goal.")
    lines.append("")
    lines.append("## Config snapshot")
    lines.append("")
    lines.append("```json")
    lines.append(json.dumps(dict(config), indent=2, sort_keys=True))
    lines.append("```")
    lines.append("")
    return "\n".join(lines)


def write_samples(path: Path, samples: Sequence[Sample]) -> None:
    with path.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=list(SAMPLE_FIELDS))
        writer.writeheader()
        for sample in samples:
            writer.writerow(
                {
                    "mode": sample.mode,
                    "repeat": sample.repeat,
                    "card_index": sample.card_index,
                    "token_sha12": sample.token_sha12,
                    "t0": sample.t0 or "",
                    "t1": sample.t1 or "",
                    "delta_s": "" if sample.delta_s is None else f"{sample.delta_s:.6f}",
                    "missed": "1" if sample.missed else "0",
                    "miss_reason": sample.miss_reason or "",
                }
            )


def write_report(path: Path, text: str) -> None:
    path.write_text(text, encoding="utf-8")


def write_config(path: Path, payload: Mapping[str, Any]) -> None:
    path.write_text(json.dumps(dict(payload), indent=2, sort_keys=True) + "\n", encoding="utf-8")


def exit_code(*, validity: str, samples: Sequence[Sample]) -> int:
    if validity == "INVALID":
        return 2
    if nfr3_status(samples) != "PASS":
        return 1
    return 0
