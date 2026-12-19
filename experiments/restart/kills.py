"""Kill -9 writers and bring them back under compose."""

from __future__ import annotations

import json
import subprocess
import time
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Literal

Target = Literal["online", "offline", "both"]

_ROOT = Path(__file__).resolve().parents[2]
_COMPOSE = ["docker", "compose", "-f", str(_ROOT / "infra" / "docker-compose.yml")]

SERVICE_BY_TARGET: dict[str, tuple[str, ...]] = {
    "online": ("features-worker",),
    "offline": ("features-offline",),
    "both": ("features-worker", "features-offline"),
}


@dataclass(frozen=True)
class KillEvent:
    ts: str
    action: str
    service: str
    container: str
    kill_index: int


def services_for(target: Target) -> tuple[str, ...]:
    return SERVICE_BY_TARGET[target]


def container_id(service: str) -> str:
    completed = subprocess.run(
        [*_COMPOSE, "ps", "-q", service],
        cwd=_ROOT,
        check=True,
        capture_output=True,
        text=True,
    )
    cid = completed.stdout.strip().splitlines()
    if not cid or not cid[0].strip():
        msg = f"no running container for {service}"
        raise RuntimeError(msg)
    return cid[0].strip()


def kill_and_restart(service: str, *, kill_index: int) -> list[KillEvent]:
    """SIGKILL the container, then ``compose up -d --no-deps``."""
    events: list[KillEvent] = []
    cid = container_id(service)
    kill_ts = datetime.now(UTC).isoformat()
    subprocess.run(
        ["docker", "kill", "-s", "KILL", cid],
        cwd=_ROOT,
        check=True,
        capture_output=True,
        text=True,
    )
    events.append(
        KillEvent(
            ts=kill_ts,
            action="kill",
            service=service,
            container=cid,
            kill_index=kill_index,
        )
    )
    up_ts = datetime.now(UTC).isoformat()
    subprocess.run(
        [*_COMPOSE, "up", "-d", "--no-deps", service],
        cwd=_ROOT,
        check=True,
        capture_output=True,
        text=True,
    )
    # New container id after up.
    try:
        new_cid = container_id(service)
    except (RuntimeError, subprocess.CalledProcessError):
        new_cid = ""
    events.append(
        KillEvent(
            ts=up_ts,
            action="up",
            service=service,
            container=new_cid,
            kill_index=kill_index,
        )
    )
    return events


def append_events(path: Path, events: Sequence[KillEvent]) -> None:
    with path.open("a", encoding="utf-8") as handle:
        for event in events:
            handle.write(
                json.dumps(
                    {
                        "ts": event.ts,
                        "action": event.action,
                        "service": event.service,
                        "container": event.container,
                        "kill_index": event.kill_index,
                    },
                    sort_keys=True,
                )
                + "\n"
            )


def run_kill_schedule(
    *,
    target: Target,
    kills: int,
    first_delay_s: float,
    interval_s: float,
    events_path: Path,
    stop_at: float,
) -> list[KillEvent]:
    """Blocking schedule: sleep until first kill, then repeat.

    Stops early if ``time.monotonic()`` reaches ``stop_at`` (simulator end).
    """
    all_events: list[KillEvent] = []
    services = services_for(target)
    deadline_first = time.monotonic() + first_delay_s
    while time.monotonic() < deadline_first:
        if time.monotonic() >= stop_at:
            return all_events
        time.sleep(min(0.5, deadline_first - time.monotonic()))

    for index in range(1, kills + 1):
        if time.monotonic() >= stop_at:
            break
        print(f"kill round {index}/{kills} target={target}", flush=True)
        for service in services:
            batch = kill_and_restart(service, kill_index=index)
            append_events(events_path, batch)
            all_events.extend(batch)
        if index >= kills:
            break
        next_at = time.monotonic() + interval_s
        while time.monotonic() < next_at:
            if time.monotonic() >= stop_at:
                return all_events
            time.sleep(min(0.5, next_at - time.monotonic()))
    return all_events
