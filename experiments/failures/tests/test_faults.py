from failures.faults import (
    COMPONENT_SERVICE,
    DELAY_MS,
    LEGAL_STATUSES,
    SCENARIOS,
    delay_ms_for,
    legal_statuses,
    service_for,
)


def test_eleven_scenarios() -> None:
    assert len(SCENARIOS) == 11
    assert ("redis", "stop") == SCENARIOS[0]


def test_service_mapping() -> None:
    assert service_for("redis") == "redis"
    assert service_for("online-writer") == "features-worker"
    assert set(COMPONENT_SERVICE) == {c for c, _ in SCENARIOS}


def test_delay_ms() -> None:
    assert delay_ms_for("redis") == 20
    assert delay_ms_for("kafka") == 200
    assert DELAY_MS["clickhouse"] == 200


def test_legal_statuses_redis_vs_clickhouse() -> None:
    assert "fallback" in legal_statuses("redis", "stop")
    assert "fresh" not in legal_statuses("redis", "stop")
    assert legal_statuses("clickhouse", "stop") == frozenset({"fresh", "stale"})
    assert len(LEGAL_STATUSES) == 11
