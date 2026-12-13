"""Write parity pack artifacts (config, mismatches.csv, report.md)."""

from __future__ import annotations

import csv
import json
from pathlib import Path
from typing import Any

from parity.compare import CompareResult, Mismatch


def write_mismatches_csv(path: Path, mismatches: list[Mismatch]) -> None:
    with path.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(
            handle,
            fieldnames=["entity_type", "entity_id_hash", "feature", "online", "offline"],
        )
        writer.writeheader()
        for row in mismatches:
            writer.writerow(
                {
                    "entity_type": row.entity_type,
                    "entity_id_hash": row.entity_id_hash,
                    "feature": row.feature,
                    "online": row.online,
                    "offline": row.offline,
                }
            )


def write_config(path: Path, payload: dict[str, Any]) -> None:
    path.write_text(json.dumps(payload, indent=2, sort_keys=True) + "\n", encoding="utf-8")


def build_report(
    *,
    validity: str,
    reason: str | None,
    compare: CompareResult | None,
    threshold: float,
    config: dict[str, Any],
) -> str:
    lines = ["# Online/offline parity (K4)", ""]
    if reason:
        lines.append(f"validity: {validity} ({reason})")
    else:
        lines.append(f"validity: {validity}")
    lines.append("")

    if compare is None:
        lines.append("No comparison ran.")
        lines.append("")
        return "\n".join(lines)

    lines.append(f"K4 (entities fully matched): {compare.k4:.6f}")
    lines.append(f"Pair match rate (entity, feature): {compare.pair_rate:.6f}")
    lines.append(f"Goal: ≥ {threshold:.3f}")
    lines.append("")
    lines.append("| feature | matched | compared | rate |")
    lines.append("| --- | ---: | ---: | ---: |")
    for name in sorted(compare.by_feature):
        stats = compare.by_feature[name]
        lines.append(f"| {name} | {stats.matched} | {stats.compared} | {stats.rate:.6f} |")
    lines.append("")
    lines.append(f"Entities compared: {compare.entities_total}")
    lines.append(f"Mismatches: {len(compare.mismatches)}")
    lines.append("")
    lines.append("## First mismatches (up to 20)")
    lines.append("")
    if not compare.mismatches:
        lines.append("None.")
    else:
        lines.append("| entity_type | entity_id_hash | feature | online | offline |")
        lines.append("| --- | --- | --- | ---: | ---: |")
        for row in compare.mismatches[:20]:
            lines.append(
                f"| {row.entity_type} | {row.entity_id_hash} | {row.feature} | "
                f"{row.online} | {row.offline} |"
            )
    lines.append("")
    lines.append("## Config snapshot")
    lines.append("")
    lines.append("```json")
    lines.append(json.dumps(config, indent=2, sort_keys=True))
    lines.append("```")
    lines.append("")
    return "\n".join(lines)


def write_report(path: Path, text: str) -> None:
    path.write_text(text, encoding="utf-8")


def exit_code(*, validity: str, k4: float, threshold: float) -> int:
    if validity == "INVALID":
        return 2
    if k4 < threshold:
        return 1
    return 0
