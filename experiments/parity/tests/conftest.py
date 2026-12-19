"""Shared containers for parity integration tests."""

from __future__ import annotations

import sys
from collections.abc import Iterator
from pathlib import Path

import pytest
from testcontainers.community.clickhouse import ClickHouseContainer
from testcontainers.community.redis import RedisContainer

_TESTS = Path(__file__).resolve().parent
_FEATURES_TESTS = _TESTS.parents[2] / "services" / "features" / "tests"
if str(_FEATURES_TESTS) not in sys.path:
    sys.path.insert(0, str(_FEATURES_TESTS))

from stack import (  # noqa: E402
    REDIS_IMAGE,
    KafkaService,
    ensure_topics,
    kafka_container,
    unused_port,
    wait_for_kafka,
)

_REPO = Path(__file__).resolve().parents[3]
_INIT = _REPO / "infra" / "clickhouse"
CLICKHOUSE_IMAGE = "clickhouse/clickhouse-server:25.3"
_SVC_OFFLINE_PASSWORD = "svc_offline_dev"  # noqa: S105


@pytest.fixture(scope="module")
def kafka() -> Iterator[KafkaService]:
    host_port = unused_port()
    bootstrap = f"127.0.0.1:{host_port}"
    container = kafka_container(host_port)
    with container:
        wait_for_kafka(bootstrap)
        ensure_topics(bootstrap)
        yield KafkaService(container, bootstrap)


@pytest.fixture(scope="module")
def redis_url() -> Iterator[str]:
    with RedisContainer(REDIS_IMAGE) as container:
        host = container.get_container_host_ip()
        port = container.get_exposed_port(6379)
        yield f"redis://{host}:{port}/0"


@pytest.fixture(scope="module")
def clickhouse_service() -> Iterator[ClickHouseContainer]:
    clickhouse = (
        ClickHouseContainer(
            CLICKHOUSE_IMAGE,
            username="featurestore",
            password="featurestore",  # noqa: S106
            dbname="featurestore",
        )
        .with_env("CLICKHOUSE_DEFAULT_ACCESS_MANAGEMENT", "1")
        .with_env("SVC_OFFLINE_PASSWORD", _SVC_OFFLINE_PASSWORD)
        .with_env("SVC_FEATURES_READ_PASSWORD", "svc_features_read_dev")
        .with_volume_mapping(str(_INIT), "/docker-entrypoint-initdb.d", "ro")
    )
    with clickhouse:
        yield clickhouse
