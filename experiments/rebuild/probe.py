"""Gateway probes for store_uninitialized and recovery to online."""

from __future__ import annotations

import time
from dataclasses import dataclass
from typing import Any

import httpx

_GATEWAY = "http://localhost:8080"
_API_KEY = "dev-scoring-key"
_PAYLOAD: dict[str, Any] = {
    "card_token": "tok_k5_rebuild_probe",
    "merchant_id": "m_k5_rebuild_probe",
    "ts": "2026-12-13T12:00:00+00:00",
    "lat": 52.52,
    "lon": 13.405,
}


@dataclass(frozen=True)
class ProbeResult:
    status_code: int
    feature_source: str
    body: dict[str, Any]
    elapsed_s: float


def _post_features(client: httpx.Client) -> tuple[int, str, dict[str, Any]]:
    response = client.post(
        f"{_GATEWAY}/v1/features",
        headers={"X-API-Key": _API_KEY, "Content-Type": "application/json"},
        json=_PAYLOAD,
    )
    source = response.headers.get("x-feature-source", response.headers.get("X-Feature-Source", ""))
    try:
        body = response.json()
    except ValueError:
        body = {"raw": response.text[:500]}
    if not isinstance(body, dict):
        body = {"raw": body}
    return response.status_code, source, body


def wait_fallback(*, timeout_s: float = 30.0, interval_s: float = 0.3) -> ProbeResult:
    """Poll until gateway serves fallback/none after FLUSHALL."""
    deadline = time.monotonic() + timeout_s
    started = time.monotonic()
    last_code = 0
    last_source = ""
    last_body: dict[str, Any] = {}
    with httpx.Client(timeout=httpx.Timeout(30.0)) as client:
        while time.monotonic() < deadline:
            last_code, last_source, last_body = _post_features(client)
            if last_code == 200 and last_source in {"fallback", "none"}:
                return ProbeResult(
                    status_code=last_code,
                    feature_source=last_source,
                    body=last_body,
                    elapsed_s=time.monotonic() - started,
                )
            time.sleep(interval_s)
    return ProbeResult(
        status_code=last_code,
        feature_source=last_source,
        body=last_body,
        elapsed_s=time.monotonic() - started,
    )


def wait_online(*, timeout_s: float = 600.0, interval_s: float = 0.5) -> ProbeResult:
    """Poll until gateway serves online (fs:meta restored)."""
    deadline = time.monotonic() + timeout_s
    started = time.monotonic()
    last_code = 0
    last_source = ""
    last_body: dict[str, Any] = {}
    with httpx.Client(timeout=httpx.Timeout(30.0)) as client:
        while time.monotonic() < deadline:
            last_code, last_source, last_body = _post_features(client)
            if last_code == 200 and last_source == "online":
                return ProbeResult(
                    status_code=last_code,
                    feature_source=last_source,
                    body=last_body,
                    elapsed_s=time.monotonic() - started,
                )
            time.sleep(interval_s)
    return ProbeResult(
        status_code=last_code,
        feature_source=last_source,
        body=last_body,
        elapsed_s=time.monotonic() - started,
    )
