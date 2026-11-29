"""Destructive stage-5 FLUSHALL check (T5.11). Runs last; tears the stack down.

Leaves Redis uninitialized until stage-6 rebuild. Ends with ``make down -v``.
"""

from __future__ import annotations

import asyncio
import os
import subprocess
import time
from pathlib import Path

import httpx
import pytest

pytestmark = pytest.mark.e2e

_REPO = Path(__file__).resolve().parents[2]
_COMPOSE = ["docker", "compose", "-f", str(_REPO / "infra" / "docker-compose.yml")]
_GATEWAY = "http://localhost:8080"
_FEATURES = "http://localhost:8001"
_API_KEY = "dev-scoring-key"
_CARD = "tok_stage5_flush_card"
_MERCHANT = "m_stage5_flush"


def _compose(*args: str) -> None:
    subprocess.run(  # noqa: S603 — fixed compose argv, no shell
        [*_COMPOSE, *args],
        cwd=_REPO,
        check=True,
        capture_output=True,
        text=True,
    )


def _redis_password() -> str:
    env_path = _REPO / "infra" / ".env"
    if env_path.exists():
        for line in env_path.read_text(encoding="utf-8").splitlines():
            if line.startswith("REDIS_PASSWORD="):
                return line.split("=", 1)[1].strip().strip('"').strip("'")
    return os.environ.get("REDIS_PASSWORD", "")


def _flushall() -> None:
    password = _redis_password()
    args = ["exec", "-T", "redis", "redis-cli", "--no-auth-warning"]
    if password:
        args.extend(["-a", password])
    args.append("FLUSHALL")
    _compose(*args)


def _down_volumes() -> None:
    # Same as ``make clean``. Opt-in so default ``pytest -m e2e`` does not
    # kill the stack before later steps (guides, k6) in e2e.yml.
    if os.environ.get("E2E_FLUSHALL_DOWN") != "1":
        return
    subprocess.run(  # noqa: S603
        [*_COMPOSE, "--profile", "baseline", "--profile", "sim", "down", "-v"],
        cwd=_REPO,
        check=False,
        capture_output=True,
        text=True,
    )


@pytest.mark.asyncio
async def test_flushall_serves_store_uninitialized_fallback(
    request: pytest.FixtureRequest,
) -> None:
    """FLUSHALL → fallback / store uninitialized; tear stack down afterwards."""

    def _teardown() -> None:
        _down_volumes()

    request.addfinalizer(_teardown)

    _compose("start", "redis")
    _compose("up", "-d", "--no-deps", "features-worker", "features-api")
    await asyncio.sleep(2)

    async with httpx.AsyncClient(timeout=httpx.Timeout(30.0)) as client:
        # Touch the online path once while the store is healthy.
        warm = await client.post(
            f"{_GATEWAY}/v1/features",
            headers={"X-API-Key": _API_KEY, "Content-Type": "application/json"},
            json={
                "card_token": _CARD,
                "merchant_id": _MERCHANT,
                "ts": "2026-11-27T12:00:00+00:00",
                "lat": 52.52,
                "lon": 13.405,
            },
        )
        assert warm.status_code == 200, warm.text

        _flushall()
        # API detects missing fs:meta on the next read / ready probe.
        deadline = time.monotonic() + 10.0
        last: httpx.Response | None = None
        while time.monotonic() < deadline:
            last = await client.post(
                f"{_GATEWAY}/v1/features",
                headers={"X-API-Key": _API_KEY, "Content-Type": "application/json"},
                json={
                    "card_token": _CARD,
                    "merchant_id": _MERCHANT,
                    "ts": "2026-11-27T12:00:00+00:00",
                    "lat": 52.52,
                    "lon": 13.405,
                },
            )
            if last.status_code == 200:
                source = last.headers.get("x-feature-source", "")
                if source in {"fallback", "none"}:
                    break
            await asyncio.sleep(0.3)

        assert last is not None
        assert last.status_code == 200, last.text
        source = last.headers.get("x-feature-source", "")
        assert source in {"fallback", "none"}, last.headers

        ready = await client.get(f"{_FEATURES}/ready")
        assert ready.status_code == 200, ready.text
        body = ready.json()
        assert body.get("mode") == "fallback", body
