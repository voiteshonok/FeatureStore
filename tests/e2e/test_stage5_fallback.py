"""Stage 5 acceptance: Redis stop → fallback serving via gateway (T5.11).

Requires ``make secret`` and ``make up``. Non-destructive: restores Redis.
Destructive FLUSHALL lives in ``test_zz_stage5_flushall.py`` (runs last).
"""

from __future__ import annotations

import asyncio
import json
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
_LOGIN_EMAIL = "viewer@featurestore.local"
_LOGIN_PASSWORD = "demo-viewer-pass"  # noqa: S105 — seed password from 20-seed.sql
_DEADLINE_S = 10.0
_CARD = "tok_stage5_fallback_card"
_MERCHANT = "m_stage5_fallback"


def _compose(*args: str) -> None:
    subprocess.run(  # noqa: S603 — fixed compose argv, no shell
        [*_COMPOSE, *args],
        cwd=_REPO,
        check=True,
        capture_output=True,
        text=True,
    )


async def _login(client: httpx.AsyncClient) -> dict[str, str]:
    response = await client.post(
        f"{_GATEWAY}/v1/auth/login",
        json={"email": _LOGIN_EMAIL, "password": _LOGIN_PASSWORD},
    )
    if response.status_code != 204:
        pytest.fail(f"login failed: {response.status_code} {response.text}")
    token = response.cookies.get("fs_session")
    if not token:
        pytest.fail("login succeeded but fs_session cookie is missing")
    return {"Cookie": f"fs_session={token}"}


def _parse_sse(buffer: str) -> list[tuple[str, dict[str, object]]]:
    events: list[tuple[str, dict[str, object]]] = []
    for block in buffer.split("\n\n"):
        event_name: str | None = None
        data_lines: list[str] = []
        for line in block.split("\n"):
            if line.startswith("event:"):
                event_name = line[len("event:") :].strip()
            elif line.startswith("data:"):
                data_lines.append(line[len("data:") :].strip())
        if event_name is None or not data_lines:
            continue
        payload = json.loads("\n".join(data_lines))
        if isinstance(payload, dict):
            events.append((event_name, payload))
    return events


def _feature_statuses(payload: dict[str, object]) -> set[str]:
    features = payload.get("features")
    if not isinstance(features, dict):
        return set()
    out: set[str] = set()
    for entry in features.values():
        if isinstance(entry, dict) and isinstance(entry.get("status"), str):
            out.add(entry["status"])
    return out


async def _post_features(client: httpx.AsyncClient) -> httpx.Response:
    return await client.post(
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


async def _wait_stream_mode(
    client: httpx.AsyncClient,
    auth: dict[str, str],
    *,
    expected: str,
    deadline_s: float = _DEADLINE_S,
) -> dict[str, object]:
    async with client.stream(
        "GET",
        f"{_GATEWAY}/v1/stream/system",
        headers=auth,
    ) as response:
        if response.status_code != 200:
            body = await response.aread()
            pytest.fail(f"stream open failed: {response.status_code} {body!r}")
        buffer = ""
        started = time.monotonic()
        async for chunk in response.aiter_text():
            buffer += chunk
            for name, payload in _parse_sse(buffer):
                if name in {"snapshot", "change"} and payload.get("mode") == expected:
                    return payload
            if time.monotonic() - started > deadline_s:
                break
        pytest.fail(f"mode={expected!r} not seen in {deadline_s:.0f}s; buffer={buffer[-2000:]!r}")


@pytest.mark.asyncio
async def test_redis_stop_serves_fallback_via_gateway() -> None:
    _compose("start", "redis")
    _compose("up", "-d", "--no-deps", "features-worker", "features-api")
    await asyncio.sleep(2)

    async with httpx.AsyncClient(timeout=httpx.Timeout(30.0)) as client:
        auth = await _login(client)
        try:
            _compose("stop", "redis")
            # Breaker / ready probes need a beat; keep well under gateway timeout.
            await asyncio.sleep(1.0)

            response = await _post_features(client)
            assert response.status_code == 200, response.text
            source = response.headers.get("x-feature-source", "")
            assert source == "fallback", response.headers
            payload = response.json()
            statuses = _feature_statuses(payload)
            assert statuses, payload
            assert statuses <= {"fallback", "default"}, statuses

            ready = await client.get(f"{_FEATURES}/ready")
            assert ready.status_code == 200, ready.text
            assert ready.json().get("mode") == "fallback", ready.text

            stream = await _wait_stream_mode(client, auth, expected="fallback")
            assert stream.get("mode") == "fallback"
        finally:
            _compose("start", "redis")
            _compose("up", "-d", "--no-deps", "features-worker", "features-api")


@pytest.mark.asyncio
async def test_redis_start_returns_fresh_within_10s() -> None:
    _compose("stop", "redis")
    await asyncio.sleep(1.0)
    _compose("start", "redis")
    _compose("up", "-d", "--no-deps", "features-worker", "features-api")

    async with httpx.AsyncClient(timeout=httpx.Timeout(30.0)) as client:
        auth = await _login(client)
        started = time.monotonic()
        saw_online = False
        while time.monotonic() - started < _DEADLINE_S:
            response = await _post_features(client)
            if response.status_code == 200:
                source = response.headers.get("x-feature-source", "")
                statuses = _feature_statuses(response.json())
                # After empty Redis, online path may still be default until traffic;
                # accept online source (breaker closed / store initialized).
                if source == "online" and "fallback" not in statuses:
                    saw_online = True
                    break
            await asyncio.sleep(0.5)
        elapsed = time.monotonic() - started
        assert saw_online, f"online path not restored in {elapsed:.1f}s"
        assert elapsed <= _DEADLINE_S

        await _wait_stream_mode(client, auth, expected="normal", deadline_s=_DEADLINE_S)
