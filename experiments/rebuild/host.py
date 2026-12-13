"""Host and compose facts for the K5 results pack."""

from __future__ import annotations

import os
import platform
import subprocess
from collections.abc import Mapping
from pathlib import Path
from typing import Any

import yaml

_ROOT = Path(__file__).resolve().parents[2]


def git_sha() -> str:
    completed = subprocess.run(
        ["git", "rev-parse", "HEAD"],
        cwd=_ROOT,
        check=False,
        capture_output=True,
        text=True,
    )
    if completed.returncode != 0:
        return "unknown"
    return completed.stdout.strip()


def host_info() -> dict[str, Any]:
    mem_total = None
    meminfo = Path("/proc/meminfo")
    if meminfo.exists():
        for line in meminfo.read_text(encoding="utf-8").splitlines():
            if line.startswith("MemTotal:"):
                parts = line.split()
                mem_total = f"{parts[1]} {parts[2]}"
                break
    return {
        "platform": platform.platform(),
        "python": platform.python_version(),
        "cpu_count": os.cpu_count(),
        "mem_total": mem_total,
        "hostname": platform.node(),
    }


def compose_memory_limits() -> dict[str, str]:
    compose_path = _ROOT / "infra" / "docker-compose.yml"
    data = yaml.safe_load(compose_path.read_text(encoding="utf-8"))
    services = data.get("services", {})
    out: dict[str, str] = {}
    for name, spec in services.items():
        limits = (
            spec.get("deploy", {}).get("resources", {}).get("limits", {})
            if isinstance(spec, Mapping)
            else {}
        )
        memory = limits.get("memory")
        if memory:
            out[name] = str(memory)
    return out
