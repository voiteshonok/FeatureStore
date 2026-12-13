"""Per-kill recovery timing and rewind / dup metrics."""

from __future__ import annotations

import re
import subprocess
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from kafka.admin import KafkaAdminClient
from parity.preconditions import kafka_bootstrap
from redis.asyncio import Redis

from features.windows import read_offset

_ROOT = Path(__file__).resolve().parents[2]
_COMPOSE = ["docker", "compose", "-f", str(_ROOT / "infra" / "docker-compose.yml")]
_RAW_TOPIC = "transactions.raw"
_OFFLINE_GROUP = "offline-writer"
_N_PARTITIONS = 4

_REWIND_RE = re.compile(r"^features_worker_rewind_events_total(?:\{[^}]*\})?\s+([0-9.eE+-]+)\s*$")
_EVENTS_RE = re.compile(
    r'^features_events_total\{outcome="(dup|dup_event|applied)"\}\s+([0-9.eE+-]+)\s*$'
)


@dataclass(frozen=True)
class KillRecovery:
    kill_index: int
    service: str
    resume_s: float | None
    rewind_delta: float | None
    dup_delta: float | None
    dup_event_delta: float | None
    note: str | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "kill_index": self.kill_index,
            "service": self.service,
            "resume_s": self.resume_s,
            "rewind_delta": self.rewind_delta,
            "dup_delta": self.dup_delta,
            "dup_event_delta": self.dup_event_delta,
            "note": self.note,
        }


def scrape_worker_metrics(service: str = "features-worker") -> dict[str, float]:
    """Fetch Prometheus text from the service container (:9000/metrics)."""
    completed = subprocess.run(
        [
            *_COMPOSE,
            "exec",
            "-T",
            service,
            "python",
            "-c",
            "import urllib.request; print(urllib.request.urlopen('http://127.0.0.1:9000/metrics').read().decode())",
        ],
        cwd=_ROOT,
        check=False,
        capture_output=True,
        text=True,
    )
    if completed.returncode != 0:
        return {}
    return parse_metrics_text(completed.stdout)


def parse_metrics_text(text: str) -> dict[str, float]:
    out: dict[str, float] = {
        "rewind": 0.0,
        "dup": 0.0,
        "dup_event": 0.0,
        "applied": 0.0,
    }
    for line in text.splitlines():
        line = line.strip()
        if not line or line.startswith("#"):
            continue
        match = _REWIND_RE.match(line)
        if match:
            out["rewind"] = float(match.group(1))
            continue
        match = _EVENTS_RE.match(line)
        if match:
            out[match.group(1)] = float(match.group(2))
    return out


def parse_seek_to_from_logs(log_text: str) -> list[dict[str, Any]]:
    """Extract assignment seek_to lines from JSON or key=value worker logs."""
    rows: list[dict[str, Any]] = []
    for line in log_text.splitlines():
        if "seek_to" not in line:
            continue
        seek_match = re.search(r'"seek_to":\s*(\d+)', line)
        part_match = re.search(r'"partition":\s*(\d+)', line)
        if seek_match is None:
            seek_match = re.search(r"seek_to[=: ]+(\d+)", line)
        if seek_match is None:
            continue
        rows.append(
            {
                "seek_to": int(seek_match.group(1)),
                "partition": int(part_match.group(1)) if part_match else None,
            }
        )
    return rows


async def online_watermark_sum(redis: Redis) -> int:
    total = 0
    for partition in range(_N_PARTITIONS):
        offset = await read_offset(redis, partition)
        if offset is not None:
            total += offset
    return total


def offline_committed_sum(*, bootstrap: str | None = None) -> int:
    admin = KafkaAdminClient(
        bootstrap_servers=bootstrap or kafka_bootstrap(),
        client_id="nfr5-restart-recovery",
    )
    try:
        fetched = admin.list_group_offsets(_OFFLINE_GROUP)
        offsets = fetched.get(_OFFLINE_GROUP, {})
        total = 0
        for tp, meta in offsets.items():
            if tp.topic == _RAW_TOPIC:
                total += int(meta.offset)
        return total
    finally:
        admin.close()


async def wait_online_resume(
    redis: Redis,
    *,
    baseline: int,
    timeout_s: float = 120.0,
    poll_s: float = 0.5,
) -> float | None:
    started = time.monotonic()
    deadline = started + timeout_s
    while time.monotonic() < deadline:
        current = await online_watermark_sum(redis)
        if current > baseline:
            return time.monotonic() - started
        await _sleep(poll_s)
    return None


def wait_offline_resume(
    *,
    baseline: int,
    timeout_s: float = 120.0,
    poll_s: float = 0.5,
) -> float | None:
    started = time.monotonic()
    deadline = started + timeout_s
    while time.monotonic() < deadline:
        current = offline_committed_sum()
        if current > baseline:
            return time.monotonic() - started
        time.sleep(poll_s)
    return None


async def _sleep(seconds: float) -> None:
    import asyncio

    await asyncio.sleep(seconds)


def metric_deltas(before: dict[str, float], after: dict[str, float]) -> dict[str, float]:
    return {
        key: float(after.get(key, 0.0) - before.get(key, 0.0))
        for key in ("rewind", "dup", "dup_event", "applied")
    }
