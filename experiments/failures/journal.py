"""Count degradation-journal rows from features-api container logs (US-3.4)."""

from __future__ import annotations

import json
import subprocess
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path

_ROOT = Path(__file__).resolve().parents[2]
_COMPOSE = ["docker", "compose", "-f", str(_ROOT / "infra" / "docker-compose.yml")]


@dataclass(frozen=True)
class JournalStats:
    """Unique degraded_response request_ids in a time window."""

    unique_request_ids: int
    rows: int
    by_reason: dict[str, int]


def collect_journal(
    *,
    since_s: float,
    until_s: float,
    env: Mapping[str, str] | None = None,
    service: str = "features-api",
) -> JournalStats:
    """Parse JSON logs from ``service`` between unix ``since_s`` and ``until_s``."""
    env_map = None if env is None else dict(env)
    completed = subprocess.run(  # noqa: S603
        [*_COMPOSE, "logs", "--no-color", "--timestamps", service],
        cwd=_ROOT,
        env=env_map,
        check=False,
        text=True,
        capture_output=True,
    )
    if completed.returncode != 0:
        return JournalStats(unique_request_ids=0, rows=0, by_reason={})

    ids: set[str] = set()
    by_reason: dict[str, int] = {}
    rows = 0
    for line in completed.stdout.splitlines():
        payload = _parse_log_line(line)
        if payload is None:
            continue
        ts = payload.get("_ts")
        if not isinstance(ts, float):
            continue
        if ts < since_s or ts > until_s:
            continue
        if payload.get("message") != "degraded_response":
            continue
        rows += 1
        request_id = payload.get("request_id")
        if isinstance(request_id, str) and request_id:
            ids.add(request_id)
        reason = payload.get("reason")
        if isinstance(reason, str) and reason:
            by_reason[reason] = by_reason.get(reason, 0) + 1
    return JournalStats(unique_request_ids=len(ids), rows=rows, by_reason=by_reason)


def _parse_log_line(line: str) -> dict[str, object] | None:
    """Compose log lines look like ``service  | 2026-…Z {json}`` or ``{json}``."""
    raw = line
    if " | " in line:
        raw = line.split(" | ", 1)[1]
    # Strip leading docker timestamp if present before JSON.
    brace = raw.find("{")
    if brace < 0:
        return None
    try:
        payload = json.loads(raw[brace:])
    except json.JSONDecodeError:
        return None
    if not isinstance(payload, dict):
        return None
    ts_raw = payload.get("timestamp")
    if isinstance(ts_raw, str):
        try:
            # fromisoformat handles +00:00; Z needs a nudge on older Pythons.
            normalized = ts_raw.replace("Z", "+00:00")
            from datetime import datetime

            payload["_ts"] = datetime.fromisoformat(normalized).timestamp()
        except ValueError:
            return None
    return payload
