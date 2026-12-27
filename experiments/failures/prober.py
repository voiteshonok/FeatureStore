"""Low-rate Python prober with oracle value checks (T5.10)."""

from __future__ import annotations

import json
import threading
import time
import uuid
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import httpx

from failures.oracle import EntityOracle, compare_features


@dataclass
class ProberStats:
    """Aggregate counters for the report."""

    total: int = 0
    http_ok: int = 0
    status_legal: int = 0
    value_ok: int = 0
    k3_ok: int = 0
    by_source: dict[str, int] = field(default_factory=dict)
    by_phase: dict[str, dict[str, int]] = field(default_factory=dict)
    lock: threading.Lock = field(default_factory=threading.Lock)

    def record(
        self,
        *,
        phase: str,
        http_ok: bool,
        status_legal: bool,
        value_ok: bool,
        source: str,
    ) -> None:
        with self.lock:
            self.total += 1
            bucket = self.by_phase.setdefault(
                phase,
                {"total": 0, "http_ok": 0, "status_legal": 0, "value_ok": 0, "k3_ok": 0},
            )
            bucket["total"] += 1
            if http_ok:
                self.http_ok += 1
                bucket["http_ok"] += 1
            if status_legal:
                self.status_legal += 1
                bucket["status_legal"] += 1
            if value_ok:
                self.value_ok += 1
                bucket["value_ok"] += 1
            if http_ok and status_legal and value_ok:
                self.k3_ok += 1
                bucket["k3_ok"] += 1
            self.by_source[source] = self.by_source.get(source, 0) + 1

    def k3(self, *, phase: str | None = None) -> float | None:
        with self.lock:
            if phase is None:
                total, ok = self.total, self.k3_ok
            else:
                bucket = self.by_phase.get(phase)
                if not bucket:
                    return None
                total, ok = bucket["total"], bucket["k3_ok"]
        if total <= 0:
            return None
        return ok / total


class Prober:
    """Issue ``rate`` POSTs/s against gateway and append rows to ``prober.jsonl``."""

    def __init__(
        self,
        *,
        entities: Sequence[Mapping[str, Any]],
        out_path: Path,
        oracle: EntityOracle,
        legal_statuses: frozenset[str],
        host: str = "localhost",
        api_key: str = "dev-scoring-key",
        rate: float = 5.0,
        compare_mode: str = "online",
    ) -> None:
        if not entities:
            msg = "prober needs a non-empty entity sample"
            raise ValueError(msg)
        self._entities = list(entities)
        self._out_path = out_path
        self._oracle = oracle
        self._legal = legal_statuses
        self._url = f"http://{host}:8080/v1/features"
        self._api_key = api_key
        self._interval = 1.0 / rate
        self._compare_mode = compare_mode
        self._phase = "baseline"
        self._phase_lock = threading.Lock()
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None
        self.stats = ProberStats()
        self._out_path.parent.mkdir(parents=True, exist_ok=True)
        self._out_path.write_text("", encoding="utf-8")

    def set_phase(self, phase: str) -> None:
        with self._phase_lock:
            self._phase = phase

    def set_compare_mode(self, mode: str) -> None:
        self._compare_mode = mode

    def set_legal_statuses(self, statuses: frozenset[str]) -> None:
        self._legal = statuses

    def start(self) -> None:
        if self._thread is not None:
            return
        self._thread = threading.Thread(target=self._run, name="failure-prober", daemon=True)
        self._thread.start()

    def stop(self, *, timeout_s: float = 10.0) -> None:
        self._stop.set()
        if self._thread is not None:
            self._thread.join(timeout=timeout_s)
            self._thread = None

    def _current_phase(self) -> str:
        with self._phase_lock:
            return self._phase

    def _run(self) -> None:
        index = 0
        # Redis-stop fallback can exceed 5 s when the gateway queue backs up.
        with httpx.Client(timeout=15.0) as client:
            next_at = time.monotonic()
            while not self._stop.is_set():
                now = time.monotonic()
                if now < next_at:
                    time.sleep(min(0.05, next_at - now))
                    continue
                next_at = now + self._interval
                row = self._entities[index % len(self._entities)]
                index += 1
                self._one(client, row)

    def _one(self, client: httpx.Client, row: Mapping[str, Any]) -> None:
        phase = self._current_phase()
        request_id = str(uuid.uuid4())
        headers = {
            "Content-Type": "application/json",
            "X-API-Key": self._api_key,
            "X-Request-ID": request_id,
        }
        body = {
            "card_token": row["card_token"],
            "merchant_id": row["merchant_id"],
            "ts": datetime.now(UTC).isoformat(),
            "lat": row.get("lat"),
            "lon": row.get("lon"),
        }
        wall = datetime.now(UTC)
        try:
            res = client.post(self._url, headers=headers, json=body)
        except httpx.HTTPError as exc:
            self._write(
                {
                    "ts": wall.isoformat(),
                    "phase": phase,
                    "request_id": request_id,
                    "http_status": 0,
                    "error": str(exc),
                    "k3_ok": False,
                }
            )
            self.stats.record(
                phase=phase,
                http_ok=False,
                status_legal=False,
                value_ok=False,
                source="error",
            )
            return

        source = res.headers.get("x-feature-source", res.headers.get("X-Feature-Source", ""))
        payload: dict[str, Any] = {}
        features: dict[str, Any] = {}
        if res.status_code == 200:
            try:
                payload = res.json()
                features = payload.get("features") or {}
            except json.JSONDecodeError:
                features = {}

        statuses = {
            name: (entry.get("status") if isinstance(entry, Mapping) else None)
            for name, entry in features.items()
        }
        http_ok = res.status_code == 200
        # During fault, every feature status must be in the legal set.
        # Outside fault (baseline/heal/recovery) allow fresh/stale/default/fallback.
        legal_set = (
            self._legal
            if phase == "fault"
            else frozenset({"fresh", "stale", "default", "fallback"})
        )
        status_legal = http_ok and all(
            status in legal_set for status in statuses.values() if status is not None
        )
        # Fallback stays on the features.updates snapshot (ADR-023). Fresh/stale
        # values are checked post-factum against ClickHouse events FINAL.
        use_snapshot = source == "fallback" or (
            self._compare_mode == "fallback" and source != "online"
        )
        value_ok = False
        value_reasons: list[str] = []
        oracle_kind = "snapshot" if use_snapshot else "sql"
        if http_ok and use_snapshot:
            value_ok, value_reasons = compare_features(
                response_features=features,
                card_token=str(row["card_token"]),
                merchant_id=str(row["merchant_id"]),
                oracle=self._oracle,
                mode="fallback",
                now=wall,
            )
        elif http_ok:
            # Fresh/stale values are checked post-factum against ClickHouse.
            value_ok = True
            value_reasons = []

        self.stats.record(
            phase=phase,
            http_ok=http_ok,
            status_legal=status_legal,
            value_ok=value_ok,
            source=source or "missing",
        )
        self._write(
            {
                "ts": wall.isoformat(),
                "phase": phase,
                "request_id": request_id,
                "http_status": res.status_code,
                "source": source,
                "statuses": statuses,
                "status_legal": status_legal,
                "value_ok": value_ok,
                "value_reasons": value_reasons,
                "oracle": oracle_kind if http_ok else None,
                "k3_ok": bool(http_ok and status_legal and value_ok),
                "card_token": row["card_token"],
                "merchant_id": row["merchant_id"],
                "features": features if http_ok else None,
            }
        )

    def _write(self, row: Mapping[str, Any]) -> None:
        with self._out_path.open("a", encoding="utf-8") as handle:
            handle.write(json.dumps(row, ensure_ascii=False, default=str) + "\n")
