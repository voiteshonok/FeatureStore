"""Dashboard-style login and SSE parsing for the operator alert stream."""

from __future__ import annotations

import json
from collections.abc import Mapping
from typing import Any

import httpx

LOGIN_EMAIL = "viewer@featurestore.local"
LOGIN_PASSWORD = "demo-viewer-pass"  # noqa: S105 — seed password from 20-seed.sql
DASHBOARD_URL = "http://localhost:8081"
STREAM_PATH = "/api/v1/stream/alerts"
LOGIN_PATH = "/api/v1/auth/login"
ALERT_PATH = "/api/v1/alerts/{alert_id}"
RULE_NAME = "card_velocity_burst"


def mask_card_token(token: str) -> str:
    """Return the stream mask ``ab12…ef`` used by detection (ADR-021)."""
    if len(token) <= 6:
        return "…"
    return f"{token[:4]}…{token[-2:]}"


def parse_sse(buffer: str) -> tuple[list[tuple[str, dict[str, Any]]], str]:
    """Parse complete SSE frames and return leftover incomplete text."""
    events: list[tuple[str, dict[str, Any]]] = []
    parts = buffer.split("\n\n")
    rest = parts[-1]
    for block in parts[:-1]:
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
    return events, rest


def is_created_burst_alert(payload: Mapping[str, Any], *, masked_id: str) -> bool:
    """True when the SSE payload is a new card_velocity_burst for ``masked_id``."""
    return (
        payload.get("op") == "created"
        and payload.get("rule_name") == RULE_NAME
        and payload.get("entity") == "card"
        and payload.get("entity_id") == masked_id
    )


async def login(client: httpx.AsyncClient, *, dashboard_url: str = DASHBOARD_URL) -> None:
    """Open a viewer session. Cookie Path=/api matches the dashboard nginx."""
    response = await client.post(
        f"{dashboard_url.rstrip('/')}{LOGIN_PATH}",
        json={"email": LOGIN_EMAIL, "password": LOGIN_PASSWORD},
        headers={"X-Requested-With": "fetch"},
    )
    if response.status_code != 204:
        msg = f"login failed: {response.status_code} {response.text}"
        raise RuntimeError(msg)
    if "fs_session" not in client.cookies:
        msg = "login succeeded but fs_session cookie is missing"
        raise RuntimeError(msg)


async def fetch_alert_token(
    client: httpx.AsyncClient,
    alert_id: str,
    *,
    dashboard_url: str = DASHBOARD_URL,
) -> str | None:
    """Return the full card_token from REST alert detail, or None."""
    response = await client.get(
        f"{dashboard_url.rstrip('/')}{ALERT_PATH.format(alert_id=alert_id)}",
        headers={"X-Requested-With": "fetch"},
    )
    if response.status_code != 200:
        return None
    payload = response.json()
    if not isinstance(payload, dict):
        return None
    token = payload.get("card_token")
    return token if isinstance(token, str) and token else None
