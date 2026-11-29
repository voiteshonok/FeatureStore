"""System snapshot merge and change detection (ADR-022 / T5.9)."""

from __future__ import annotations

from datetime import UTC, datetime

import pytest

from gateway.system.state import (
    LAG_THRESHOLD,
    ProbeBundle,
    ReadyProbe,
    WorkerProbe,
    build_snapshot,
    mode_for,
    should_emit_change,
)
from schemas import ComponentState, SystemStreamEvent
from schemas.stream import ComponentName, ComponentStatus, SystemMode


def _at() -> datetime:
    return datetime(2026, 11, 21, 12, 0, 0, tzinfo=UTC)


def _healthy_bundle(*, prom_ok: bool = True, worker_lag: int | None = 0) -> ProbeBundle:
    now = _at()
    return ProbeBundle(
        checked_at=now,
        gateway_status="up",
        ready={
            "ingestion": ReadyProbe(
                service="ingestion",
                status="up",
                checked_at=now,
                deps={"kafka": "up", "postgres": "up"},
            ),
            "features-api": ReadyProbe(
                service="features-api",
                status="up",
                checked_at=now,
                deps={"redis": "up", "postgres": "up", "clickhouse": "up"},
                mode="normal",
            ),
            "detection": ReadyProbe(
                service="detection",
                status="up",
                checked_at=now,
                deps={"kafka": "up", "postgres": "up"},
            ),
        },
        workers={
            "features-worker": WorkerProbe(
                name="features-worker",
                status="up",
                checked_at=now,
                lag=worker_lag,
            ),
            "features-offline": WorkerProbe(
                name="features-offline",
                status="up",
                checked_at=now,
                lag=0 if prom_ok else None,
            ),
        },
        prom_ok=prom_ok,
    )


def _by_name(event: SystemStreamEvent) -> dict[str, ComponentState]:
    return {item.name: item for item in event.components}


def _component(
    name: ComponentName,
    status: ComponentStatus,
) -> ComponentState:
    return ComponentState(name=name, status=status, checked_at=_at(), lag=None)


@pytest.mark.parametrize(
    ("features_mode", "downs", "expected"),
    [
        (None, frozenset(), "normal"),
        ("normal", frozenset(), "normal"),
        ("fallback", frozenset(), "fallback"),
        ("fallback", frozenset({"Redis"}), "fallback"),
        ("fallback", frozenset({"features-worker"}), "fallback"),
        ("fallback", frozenset({"Redis", "features-worker"}), "fallback"),
        ("fallback", frozenset({"Redis", "Kafka"}), "degraded"),
        ("fallback", frozenset({"ClickHouse"}), "degraded"),
        ("fallback", frozenset({"features-api"}), "degraded"),
        ("normal", frozenset({"Redis"}), "degraded"),
        (None, frozenset({"Redis"}), "degraded"),
    ],
)
def test_mode_for_table(
    features_mode: SystemMode | None,
    downs: frozenset[str],
    expected: SystemMode,
) -> None:
    names: tuple[ComponentName, ...] = (
        "ingestion",
        "features-worker",
        "features-offline",
        "features-api",
        "detection",
        "gateway",
        "Kafka",
        "Redis",
        "PostgreSQL",
        "ClickHouse",
    )
    components = [_component(name, "down" if name in downs else "up") for name in names]
    assert mode_for(components, features_mode=features_mode) == expected


def test_build_snapshot_normal_mode() -> None:
    event = build_snapshot(_healthy_bundle())
    assert event.mode == "normal"
    assert len(event.components) == 10
    assert _by_name(event)["Redis"].status == "up"
    assert _by_name(event)["ClickHouse"].status == "up"
    assert _by_name(event)["features-worker"].lag == 0


def test_clickhouse_down_from_features_ready() -> None:
    bundle = _healthy_bundle()
    now = _at()
    ready = dict(bundle.ready)
    ready["features-api"] = ReadyProbe(
        service="features-api",
        status="up",
        checked_at=now,
        deps={"redis": "up", "postgres": "up", "clickhouse": "down"},
        mode="fallback",
    )
    event = build_snapshot(
        ProbeBundle(
            checked_at=now,
            gateway_status="up",
            ready=ready,
            workers=bundle.workers,
            prom_ok=True,
        )
    )
    assert event.mode == "degraded"
    assert _by_name(event)["ClickHouse"].status == "down"
    assert _by_name(event)["Redis"].status == "up"


def test_clickhouse_unknown_without_features_dep() -> None:
    bundle = _healthy_bundle()
    now = _at()
    ready = dict(bundle.ready)
    ready["features-api"] = ReadyProbe(
        service="features-api",
        status="up",
        checked_at=now,
        deps={"redis": "up", "postgres": "up"},
        mode="normal",
    )
    event = build_snapshot(
        ProbeBundle(
            checked_at=now,
            gateway_status="up",
            ready=ready,
            workers=bundle.workers,
            prom_ok=True,
        )
    )
    assert _by_name(event)["ClickHouse"].status == "unknown"


def test_redis_down_with_fallback_mode() -> None:
    bundle = _healthy_bundle()
    now = _at()
    ready = dict(bundle.ready)
    ready["features-api"] = ReadyProbe(
        service="features-api",
        status="up",
        checked_at=now,
        deps={"redis": "down", "postgres": "up", "clickhouse": "up"},
        mode="fallback",
    )
    event = build_snapshot(
        ProbeBundle(
            checked_at=now,
            gateway_status="up",
            ready=ready,
            workers=bundle.workers,
            prom_ok=True,
        )
    )
    assert event.mode == "fallback"
    assert _by_name(event)["features-api"].status == "up"
    assert _by_name(event)["Redis"].status == "down"
    assert _by_name(event)["ClickHouse"].status == "up"


def test_redis_and_worker_down_still_fallback() -> None:
    bundle = _healthy_bundle()
    now = _at()
    ready = dict(bundle.ready)
    ready["features-api"] = ReadyProbe(
        service="features-api",
        status="up",
        checked_at=now,
        deps={"redis": "down", "postgres": "up", "clickhouse": "up"},
        mode="fallback",
    )
    workers = dict(bundle.workers)
    workers["features-worker"] = WorkerProbe(
        name="features-worker",
        status="down",
        checked_at=now,
        lag=None,
    )
    event = build_snapshot(
        ProbeBundle(
            checked_at=now,
            gateway_status="up",
            ready=ready,
            workers=workers,
            prom_ok=True,
        )
    )
    assert event.mode == "fallback"
    assert _by_name(event)["features-worker"].status == "down"


def test_redis_and_kafka_down_is_degraded() -> None:
    bundle = _healthy_bundle()
    now = _at()
    ready = dict(bundle.ready)
    ready["features-api"] = ReadyProbe(
        service="features-api",
        status="up",
        checked_at=now,
        deps={"redis": "down", "postgres": "up", "clickhouse": "up"},
        mode="fallback",
    )
    ready["ingestion"] = ReadyProbe(
        service="ingestion",
        status="up",
        checked_at=now,
        deps={"kafka": "down", "postgres": "up"},
    )
    ready["detection"] = ReadyProbe(
        service="detection",
        status="up",
        checked_at=now,
        deps={"kafka": "down", "postgres": "up"},
    )
    event = build_snapshot(
        ProbeBundle(
            checked_at=now,
            gateway_status="up",
            ready=ready,
            workers=bundle.workers,
            prom_ok=True,
        )
    )
    assert event.mode == "degraded"
    assert _by_name(event)["Kafka"].status == "down"
    assert _by_name(event)["Redis"].status == "down"


def test_features_api_down_claiming_fallback_is_degraded() -> None:
    bundle = _healthy_bundle()
    now = _at()
    ready = dict(bundle.ready)
    ready["features-api"] = ReadyProbe(
        service="features-api",
        status="down",
        checked_at=now,
        deps={"redis": "down", "postgres": "up", "clickhouse": "up"},
        mode="fallback",
    )
    event = build_snapshot(
        ProbeBundle(
            checked_at=now,
            gateway_status="up",
            ready=ready,
            workers=bundle.workers,
            prom_ok=True,
        )
    )
    assert event.mode == "degraded"
    assert _by_name(event)["features-api"].status == "down"


def test_prometheus_down_keeps_statuses_and_null_lag() -> None:
    event = build_snapshot(_healthy_bundle(prom_ok=False, worker_lag=50))
    assert event.mode == "normal"
    worker = _by_name(event)["features-worker"]
    assert worker.status == "up"
    assert worker.lag is None
    assert _by_name(event)["features-offline"].lag is None


def test_should_emit_change_on_status_flip() -> None:
    before = build_snapshot(_healthy_bundle())
    now = _at()
    ready = dict(_healthy_bundle().ready)
    ready["features-api"] = ReadyProbe(
        service="features-api",
        status="up",
        checked_at=now,
        deps={"redis": "down", "postgres": "up", "clickhouse": "up"},
        mode="fallback",
    )
    after = build_snapshot(
        ProbeBundle(
            checked_at=now,
            gateway_status="up",
            ready=ready,
            workers=_healthy_bundle().workers,
            prom_ok=True,
        )
    )
    assert after.mode == "fallback"
    assert should_emit_change(before, after) is True
    assert should_emit_change(after, after) is False


def test_should_emit_change_when_lag_crosses_threshold() -> None:
    low = build_snapshot(_healthy_bundle(worker_lag=LAG_THRESHOLD - 1))
    high = build_snapshot(_healthy_bundle(worker_lag=LAG_THRESHOLD))
    higher = build_snapshot(_healthy_bundle(worker_lag=LAG_THRESHOLD + 50))
    assert should_emit_change(low, high) is True
    assert should_emit_change(high, higher) is False
    assert should_emit_change(high, low) is True


def test_first_snapshot_always_emits() -> None:
    current = build_snapshot(_healthy_bundle())
    assert should_emit_change(None, current) is True
