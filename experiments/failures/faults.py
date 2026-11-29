"""Fault injection against docker compose services (T5.10)."""

from __future__ import annotations

import shutil
import subprocess
import time
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Literal

Component = Literal["redis", "clickhouse", "kafka", "online-writer"]
FaultKind = Literal["stop", "pause", "delay"]

_ROOT = Path(__file__).resolve().parents[2]
_COMPOSE = ["docker", "compose", "-f", str(_ROOT / "infra" / "docker-compose.yml")]

COMPONENT_SERVICE: dict[Component, str] = {
    "redis": "redis",
    "clickhouse": "clickhouse",
    "kafka": "kafka",
    "online-writer": "features-worker",
}

DELAY_MS: dict[Component, int] = {
    "redis": 20,
    "clickhouse": 200,
    "kafka": 200,
}

SCENARIOS: tuple[tuple[Component, FaultKind], ...] = (
    ("redis", "stop"),
    ("redis", "pause"),
    ("redis", "delay"),
    ("clickhouse", "stop"),
    ("clickhouse", "pause"),
    ("clickhouse", "delay"),
    ("kafka", "stop"),
    ("kafka", "pause"),
    ("kafka", "delay"),
    ("online-writer", "stop"),
    ("online-writer", "pause"),
)

# Scenario → legal feature statuses during the fault window (ADR-023 / T5.10).
LEGAL_STATUSES: dict[tuple[Component, FaultKind], frozenset[str]] = {
    ("redis", "stop"): frozenset({"fallback", "default"}),
    ("redis", "pause"): frozenset({"fallback", "default"}),
    ("redis", "delay"): frozenset({"fallback", "default", "fresh", "stale"}),
    ("clickhouse", "stop"): frozenset({"fresh", "stale"}),
    ("clickhouse", "pause"): frozenset({"fresh", "stale"}),
    ("clickhouse", "delay"): frozenset({"fresh", "stale"}),
    ("kafka", "stop"): frozenset({"fresh", "stale"}),
    ("kafka", "pause"): frozenset({"fresh", "stale"}),
    ("kafka", "delay"): frozenset({"fresh", "stale"}),
    ("online-writer", "stop"): frozenset({"fresh", "stale"}),
    ("online-writer", "pause"): frozenset({"fresh", "stale"}),
}


@dataclass(frozen=True)
class FaultHandle:
    """Opaque handle so ``heal`` can reverse the injection."""

    component: Component
    fault: FaultKind
    service: str
    container: str | None = None
    pumba_proc: subprocess.Popen[str] | None = None


class FaultError(RuntimeError):
    """Fault injection failed."""


def service_for(component: Component) -> str:
    try:
        return COMPONENT_SERVICE[component]
    except KeyError as exc:
        msg = f"unknown component {component!r}"
        raise FaultError(msg) from exc


def delay_ms_for(component: Component) -> int:
    try:
        return DELAY_MS[component]
    except KeyError as exc:
        msg = f"no delay configured for {component!r}"
        raise FaultError(msg) from exc


def legal_statuses(component: Component, fault: FaultKind) -> frozenset[str]:
    key = (component, fault)
    if key not in LEGAL_STATUSES:
        msg = f"unknown scenario {component}/{fault}"
        raise FaultError(msg)
    return LEGAL_STATUSES[key]


def pumba_available() -> bool:
    """True when a host ``pumba`` binary or the gaiaadm/pumba image can run."""
    if shutil.which("pumba"):
        return True
    completed = subprocess.run(  # noqa: S603
        ["docker", "image", "inspect", "gaiaadm/pumba:latest"],
        check=False,
        capture_output=True,
        text=True,
    )
    if completed.returncode == 0:
        return True
    # Image may still be pullable.
    return shutil.which("docker") is not None


def inject(
    component: Component,
    fault: FaultKind,
    *,
    duration_s: int,
    env: Mapping[str, str] | None = None,
) -> FaultHandle:
    """Apply the fault. Caller must eventually call ``heal``."""
    service = service_for(component)
    env_map = None if env is None else dict(env)
    if fault == "stop":
        _compose(["stop", service], env=env_map)
        return FaultHandle(component=component, fault=fault, service=service)
    if fault == "pause":
        _compose(["pause", service], env=env_map)
        return FaultHandle(component=component, fault=fault, service=service)
    if fault == "delay":
        container = _container_name(service, env=env_map)
        ms = delay_ms_for(component)
        proc = _start_pumba_delay(container, ms=ms, duration_s=duration_s)
        return FaultHandle(
            component=component,
            fault=fault,
            service=service,
            container=container,
            pumba_proc=proc,
        )
    msg = f"unknown fault {fault!r}"
    raise FaultError(msg)


def heal(handle: FaultHandle, *, env: Mapping[str, str] | None = None) -> None:
    """Reverse the fault from ``inject``."""
    env_map = None if env is None else dict(env)
    if handle.fault == "stop":
        _compose(["start", handle.service], env=env_map)
        # Redis/Kafka stop can leave dependents exited; bring the read path back.
        _compose(
            [
                "up",
                "-d",
                "--no-deps",
                "features-worker",
                "features-offline",
                "features-api",
                "gateway",
            ],
            env=env_map,
        )
        time.sleep(3.0)
        return
    if handle.fault == "pause":
        _compose(["unpause", handle.service], env=env_map)
        return
    if handle.fault == "delay":
        proc = handle.pumba_proc
        if proc is not None and proc.poll() is None:
            proc.terminate()
            try:
                proc.wait(timeout=10)
            except subprocess.TimeoutExpired:
                proc.kill()
        return
    msg = f"unknown fault {handle.fault!r}"
    raise FaultError(msg)


def _compose(args: list[str], *, env: dict[str, str] | None) -> None:
    command = [*_COMPOSE, *args]
    print("+", " ".join(command), flush=True)
    completed = subprocess.run(  # noqa: S603
        command,
        cwd=_ROOT,
        env=env,
        check=False,
        text=True,
        capture_output=True,
    )
    if completed.returncode != 0:
        msg = (
            f"compose {' '.join(args)} failed ({completed.returncode}): "
            f"{completed.stderr.strip() or completed.stdout.strip()}"
        )
        raise FaultError(msg)


def _container_name(service: str, *, env: dict[str, str] | None) -> str:
    completed = subprocess.run(  # noqa: S603
        [*_COMPOSE, "ps", "-q", service],
        cwd=_ROOT,
        env=env,
        check=False,
        text=True,
        capture_output=True,
    )
    cid = completed.stdout.strip().splitlines()
    if completed.returncode != 0 or not cid or not cid[0]:
        msg = f"no running container for service {service}"
        raise FaultError(msg)
    inspect = subprocess.run(  # noqa: S603
        ["docker", "inspect", "-f", "{{.Name}}", cid[0]],
        check=False,
        text=True,
        capture_output=True,
    )
    name = inspect.stdout.strip().lstrip("/")
    if inspect.returncode != 0 or not name:
        msg = f"could not resolve container name for {service}"
        raise FaultError(msg)
    return name


def _start_pumba_delay(container: str, *, ms: int, duration_s: int) -> subprocess.Popen[str]:
    duration = f"{duration_s}s"
    if shutil.which("pumba"):
        command = [
            "pumba",
            "netem",
            "--duration",
            duration,
            "delay",
            "--time",
            str(ms),
            container,
        ]
    else:
        command = [
            "docker",
            "run",
            "--rm",
            "-v",
            "/var/run/docker.sock:/var/run/docker.sock",
            "gaiaadm/pumba:latest",
            "netem",
            "--duration",
            duration,
            "delay",
            "--time",
            str(ms),
            container,
        ]
    print("+", " ".join(command), flush=True)
    return subprocess.Popen(  # noqa: S603
        command,
        cwd=_ROOT,
        text=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
    )
