"""Compare online Redis values to the ClickHouse oracle (K4)."""

from __future__ import annotations

import hashlib
from dataclasses import dataclass, field
from typing import Literal

EntityType = Literal["card", "merchant"]
_DECLINE_TOL = 1e-9


@dataclass(frozen=True)
class Mismatch:
    entity_type: EntityType
    entity_id_hash: str
    feature: str
    online: int | float
    offline: int | float


@dataclass
class FeatureStats:
    compared: int = 0
    matched: int = 0

    @property
    def rate(self) -> float:
        if self.compared == 0:
            return 1.0
        return self.matched / self.compared


@dataclass
class CompareResult:
    entities_total: int = 0
    entities_matched: int = 0
    pairs_total: int = 0
    pairs_matched: int = 0
    by_feature: dict[str, FeatureStats] = field(default_factory=dict)
    mismatches: list[Mismatch] = field(default_factory=list)

    @property
    def k4(self) -> float:
        if self.entities_total == 0:
            return 1.0
        return self.entities_matched / self.entities_total

    @property
    def pair_rate(self) -> float:
        if self.pairs_total == 0:
            return 1.0
        return self.pairs_matched / self.pairs_total


def entity_id_hash(entity_id: str) -> str:
    return hashlib.sha256(entity_id.encode("utf-8")).hexdigest()[:12]


def values_equal(feature: str, online: int | float, offline: int | float) -> bool:
    if "decline_rate" in feature:
        return abs(float(online) - float(offline)) <= _DECLINE_TOL
    return online == offline


def compare_entities(
    entity_type: EntityType,
    online: dict[str, dict[str, int | float]],
    offline: dict[str, dict[str, int | float]],
    feature_names: tuple[str, ...],
) -> CompareResult:
    result = CompareResult()
    for name in feature_names:
        result.by_feature[name] = FeatureStats()

    ids = sorted(set(online) | set(offline))
    for entity_id in ids:
        result.entities_total += 1
        on = online.get(entity_id, {})
        off = offline.get(entity_id, {})
        entity_ok = True
        for feature in feature_names:
            on_val = on.get(feature, 0)
            off_val = off.get(feature, 0)
            stats = result.by_feature[feature]
            stats.compared += 1
            result.pairs_total += 1
            if values_equal(feature, on_val, off_val):
                stats.matched += 1
                result.pairs_matched += 1
            else:
                entity_ok = False
                result.mismatches.append(
                    Mismatch(
                        entity_type=entity_type,
                        entity_id_hash=entity_id_hash(entity_id),
                        feature=feature,
                        online=on_val,
                        offline=off_val,
                    )
                )
        if entity_ok:
            result.entities_matched += 1
    return result


def merge_results(*parts: CompareResult) -> CompareResult:
    merged = CompareResult()
    for part in parts:
        merged.entities_total += part.entities_total
        merged.entities_matched += part.entities_matched
        merged.pairs_total += part.pairs_total
        merged.pairs_matched += part.pairs_matched
        merged.mismatches.extend(part.mismatches)
        for name, stats in part.by_feature.items():
            slot = merged.by_feature.setdefault(name, FeatureStats())
            slot.compared += stats.compared
            slot.matched += stats.matched
    return merged
