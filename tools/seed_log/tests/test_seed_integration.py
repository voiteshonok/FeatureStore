"""Integration: seed_log publishes to a real Kafka topic."""

from __future__ import annotations

import json
from pathlib import Path

import pytest
from aiokafka import AIOKafkaConsumer, TopicPartition
from containers import KafkaService

from schemas import TransactionEvent, partition_for
from seed_log.seed import N_PARTITIONS, run_seed

pytestmark = pytest.mark.integration

_EVENTS = 5_000


@pytest.fixture
def hmac_key_file(tmp_path: Path) -> Path:
    path = tmp_path / "hmac_key"
    path.write_text("ab" * 32 + "\n", encoding="utf-8")
    return path


async def test_seed_log_writes_keyed_partitioned_records(
    kafka: KafkaService,
    hmac_key_file: Path,
    tmp_path: Path,
) -> None:
    out = tmp_path / "summary.json"
    stats = await run_seed(
        events=_EVENTS,
        hours=1.0,
        seed=42,
        run_id="int",
        bootstrap=kafka.bootstrap,
        hmac_key=hmac_key_file,
        out=out,
        progress=False,
    )
    assert stats.events_primary == _EVENTS
    assert stats.events_written >= _EVENTS
    assert out.is_file()
    summary = json.loads(out.read_text(encoding="utf-8"))
    assert summary["events_written"] == stats.events_written
    assert "card_token" not in summary
    assert "pan" not in summary

    consumer = AIOKafkaConsumer(
        bootstrap_servers=kafka.bootstrap,
        enable_auto_commit=False,
        auto_offset_reset="earliest",
    )
    await consumer.start()
    try:
        partitions = [TopicPartition("transactions.raw", p) for p in range(N_PARTITIONS)]
        consumer.assign(partitions)
        await consumer.seek_to_beginning(*partitions)

        records: list[tuple[bytes | None, bytes, int]] = []
        idle = 0
        while len(records) < stats.events_written and idle < 40:
            batch = await consumer.getmany(timeout_ms=500, max_records=2_000)
            if not batch:
                idle += 1
                continue
            idle = 0
            for tp, messages in batch.items():
                for message in messages:
                    assert message.value is not None
                    records.append((message.key, message.value, tp.partition))
        assert len(records) == stats.events_written

        for key, value, part in records:
            assert key is not None
            event = TransactionEvent.from_bytes(value)
            assert key.decode("utf-8") == event.card_token
            assert part == partition_for(event.card_token, N_PARTITIONS)
    finally:
        await consumer.stop()
