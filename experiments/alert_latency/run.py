"""Orchestrate NFR-3 alert latency (idle and 200 TPS background load)."""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import subprocess
import sys
import time
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import httpx
from rebuild.host import compose_memory_limits, git_sha, host_info

from alert_latency.burst import (
    BURST_COUNT,
    INGESTION_URL,
    THRESHOLD_PAYMENT,
    BurstResult,
    post_burst_sequential,
)
from alert_latency.report import (
    Sample,
    assess_validity,
    build_report,
    exit_code,
    token_sha12,
    write_config,
    write_report,
    write_samples,
)
from alert_latency.sse import (
    DASHBOARD_URL,
    STREAM_PATH,
    fetch_alert_token,
    is_created_burst_alert,
    login,
    mask_card_token,
    parse_sse,
)
from ingestion.tokenize import load_key
from simulator.config import load_config

_ROOT = Path(__file__).resolve().parents[2]
_COMPOSE = ["docker", "compose", "-f", str(_ROOT / "infra" / "docker-compose.yml")]
_RESULTS = _ROOT / "experiments" / "results"
_HMAC_KEY = _ROOT / "secrets" / "hmac_key"
_CARD_INDEX_START = 2_000_000
_PAUSE_S = 10.0
_MISS_TIMEOUT_S = 30.0
_LOAD_TPS = 200.0
_STREAM_READY_S = 15.0
_SIM_CONTAINER = "nfr3-alert-latency-sim"


class AlertCollector:
    """Background reader for ``GET /api/v1/stream/alerts``."""

    def __init__(self) -> None:
        self.events: list[tuple[float, str, dict[str, Any]]] = []
        self.ready = asyncio.Event()
        self.error: str | None = None
        self._changed = asyncio.Condition()

    async def run(self, client: httpx.AsyncClient, url: str) -> None:
        try:
            async with client.stream(
                "GET",
                url,
                headers={"Accept": "text/event-stream", "X-Requested-With": "fetch"},
                timeout=httpx.Timeout(None, connect=10.0),
            ) as response:
                if response.status_code != 200:
                    body = await response.aread()
                    self.error = f"stream open failed: {response.status_code} {body!r}"
                    self.ready.set()
                    return
                self.ready.set()
                buffer = ""
                async for chunk in response.aiter_text():
                    buffer += chunk
                    frames, buffer = parse_sse(buffer)
                    now = time.monotonic()
                    stamped = datetime.now(UTC).isoformat()
                    async with self._changed:
                        for name, payload in frames:
                            self.events.append((now, stamped, {"event": name, **payload}))
                        self._changed.notify_all()
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # noqa: BLE001 — collector records the failure for validity
            self.error = f"stream reader failed: {exc}"
            self.ready.set()

    async def wait_ready(self, timeout_s: float) -> None:
        await asyncio.wait_for(self.ready.wait(), timeout=timeout_s)
        if self.error:
            raise RuntimeError(self.error)

    async def wait_for_alert(
        self,
        *,
        masked_id: str,
        card_token: str,
        client: httpx.AsyncClient,
        dashboard_url: str,
        after_mono: float,
        timeout_s: float,
    ) -> tuple[float, str] | None:
        """Return ``(t1_monotonic, t1_utc)`` for the matching created alert."""
        deadline = time.monotonic() + timeout_s
        seen = 0
        while True:
            while seen < len(self.events):
                mono, stamped, payload = self.events[seen]
                seen += 1
                if payload.get("event") != "alert":
                    continue
                if mono < after_mono:
                    continue
                if not is_created_burst_alert(payload, masked_id=masked_id):
                    continue
                alert_id = payload.get("alert_id")
                if isinstance(alert_id, str) and alert_id:
                    rest_token = await fetch_alert_token(
                        client, alert_id, dashboard_url=dashboard_url
                    )
                    if rest_token is not None and rest_token != card_token:
                        continue
                return mono, stamped
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                return None
            async with self._changed:
                try:
                    await asyncio.wait_for(self._changed.wait(), timeout=remaining)
                except TimeoutError:
                    return None


def _parse_args(argv: list[str] | None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="NFR-3 alert latency experiment")
    parser.add_argument("--repeats", type=int, default=int(os.environ.get("REPEATS", "20")))
    parser.add_argument("--seed", type=int, default=int(os.environ.get("SEED", "42")))
    parser.add_argument("--pause-s", type=float, default=float(os.environ.get("PAUSE_S", "10")))
    parser.add_argument(
        "--miss-timeout-s",
        type=float,
        default=float(os.environ.get("MISS_TIMEOUT_S", "30")),
    )
    parser.add_argument("--tps", type=float, default=float(os.environ.get("TPS", "200")))
    parser.add_argument("--dashboard-url", default=os.environ.get("DASHBOARD_URL", DASHBOARD_URL))
    parser.add_argument("--ingestion-url", default=os.environ.get("INGESTION_URL", INGESTION_URL))
    parser.add_argument("--out-dir", type=Path, default=None)
    return parser.parse_args(argv)


def _compose_images() -> list[dict[str, str]]:
    completed = subprocess.run(
        [*_COMPOSE, "images", "--format", "json"],
        cwd=_ROOT,
        check=False,
        capture_output=True,
        text=True,
    )
    if completed.returncode != 0 or not completed.stdout.strip():
        return []
    try:
        payload = json.loads(completed.stdout)
    except json.JSONDecodeError:
        return []
    if isinstance(payload, list):
        return payload
    return []


async def _stand_ok(dashboard_url: str, ingestion_url: str) -> bool:
    try:
        async with httpx.AsyncClient(timeout=5.0) as client:
            ingestion = await client.get(f"{ingestion_url.rstrip('/')}/health")
            dashboard = await client.get(dashboard_url.rstrip("/") + "/")
            return ingestion.status_code == 200 and dashboard.status_code == 200
    except httpx.HTTPError:
        return False


def _start_simulator(
    *, tps: float, duration_s: float, seed: int, log_path: Path
) -> tuple[subprocess.Popen[str], Any]:
    cmd = [
        *_COMPOSE,
        "--profile",
        "sim",
        "run",
        "--rm",
        "--name",
        _SIM_CONTAINER,
        "simulator",
        "--tps",
        str(tps),
        "--duration",
        f"{int(duration_s)}s",
        "--seed",
        str(seed),
        "--run-id",
        "nfr3-load",
        "--url",
        "http://ingestion:8000",
    ]
    print("+", " ".join(cmd), flush=True)
    log_handle = log_path.open("w", encoding="utf-8")
    proc = subprocess.Popen(
        cmd,
        cwd=_ROOT,
        stdout=log_handle,
        stderr=subprocess.STDOUT,
        text=True,
    )
    return proc, log_handle


def _stop_simulator(proc: subprocess.Popen[str] | None, log_handle: Any) -> None:
    subprocess.run(
        ["docker", "rm", "-f", _SIM_CONTAINER],
        cwd=_ROOT,
        check=False,
        capture_output=True,
        text=True,
    )
    if proc is not None and proc.poll() is None:
        proc.terminate()
        try:
            proc.wait(timeout=30)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait(timeout=10)
    if log_handle is not None:
        log_handle.close()


def _miss_reason(burst: BurstResult, matched: bool) -> str | None:
    if matched:
        return None
    if not burst.threshold_accepted:
        return "burst not accepted: no 202 on the 6th payment"
    if burst.accepted < THRESHOLD_PAYMENT:
        return f"burst not accepted: accepted={burst.accepted}"
    return "rule did not fire: no matching SSE alert within timeout"


async def _run_mode(
    *,
    mode: str,
    repeats: int,
    seed: int,
    pause_s: float,
    miss_timeout_s: float,
    card_index_start: int,
    dashboard_url: str,
    ingestion_url: str,
    key: bytes,
    collector: AlertCollector,
    client: httpx.AsyncClient,
) -> list[Sample]:
    config = load_config()
    samples: list[Sample] = []
    async with httpx.AsyncClient(timeout=httpx.Timeout(30.0, connect=5.0)) as ingest:
        for repeat in range(1, repeats + 1):
            card_index = card_index_start + repeat - 1
            run_id = f"nfr3-{mode}-{repeat}"
            print(f"{mode} repeat {repeat}/{repeats} card_index={card_index}", flush=True)
            burst = await post_burst_sequential(
                ingest,
                url=ingestion_url,
                seed=seed,
                card_index=card_index,
                count=BURST_COUNT,
                run_id=run_id,
                key=key,
                config=config,
            )
            sha = token_sha12(burst.card_token)
            matched: tuple[float, str] | None = None
            if burst.t0_monotonic is not None:
                matched = await collector.wait_for_alert(
                    masked_id=mask_card_token(burst.card_token),
                    card_token=burst.card_token,
                    client=client,
                    dashboard_url=dashboard_url,
                    after_mono=burst.t0_monotonic,
                    timeout_s=miss_timeout_s,
                )
            missed = matched is None
            t1_utc = matched[1] if matched is not None else None
            delta = None
            if matched is not None and burst.t0_monotonic is not None:
                delta = matched[0] - burst.t0_monotonic
            samples.append(
                Sample(
                    mode=mode,
                    repeat=repeat,
                    card_index=card_index,
                    token_sha12=sha,
                    t0=burst.t0_utc,
                    t1=t1_utc,
                    delta_s=delta,
                    missed=missed,
                    miss_reason=_miss_reason(burst, matched is not None),
                )
            )
            if repeat < repeats:
                await asyncio.sleep(pause_s)
    return samples


async def _async_main(args: argparse.Namespace) -> int:
    repeats = args.repeats
    if repeats < 1:
        print("repeats must be positive", file=sys.stderr)
        return 2
    stamp = datetime.now(UTC).strftime("%Y%m%d")
    out_dir = args.out_dir or (_RESULTS / f"{stamp}-nfr3-alert-latency")
    out_dir.mkdir(parents=True, exist_ok=True)
    print(f"results → {out_dir}", flush=True)

    stand_ok = await _stand_ok(args.dashboard_url, args.ingestion_url)
    login_ok = False
    stream_ok = False
    samples: list[Sample] = []
    started_at = datetime.now(UTC).isoformat()
    config: dict[str, Any] = {
        "git_sha": git_sha(),
        "repeats": repeats,
        "seed": args.seed,
        "pause_s": args.pause_s,
        "miss_timeout_s": args.miss_timeout_s,
        "burst_count": BURST_COUNT,
        "threshold_payment": THRESHOLD_PAYMENT,
        "card_index_start": _CARD_INDEX_START,
        "tps": args.tps,
        "anomalies": False,
        "stream_entry": "dashboard-nginx",
        "stream_url": args.dashboard_url.rstrip("/") + STREAM_PATH,
        "ingestion_url": args.ingestion_url,
        "load_generator": "localhost (sequential burst + compose simulator)",
        "host": host_info(),
        "container_memory_limits": compose_memory_limits(),
        "images": _compose_images(),
        "started_at": started_at,
        "nfr3_goal_s": 5.0,
    }

    collector = AlertCollector()
    stream_task: asyncio.Task[None] | None = None
    sim_proc: subprocess.Popen[str] | None = None
    sim_log: Any = None
    try:
        if not stand_ok:
            raise RuntimeError("stand health check failed")
        key = load_key(_HMAC_KEY)
        async with httpx.AsyncClient(
            timeout=httpx.Timeout(30.0, connect=5.0),
            follow_redirects=True,
        ) as client:
            await login(client, dashboard_url=args.dashboard_url)
            login_ok = True
            stream_task = asyncio.create_task(
                collector.run(client, args.dashboard_url.rstrip("/") + STREAM_PATH)
            )
            await collector.wait_ready(_STREAM_READY_S)
            stream_ok = True

            idle_samples = await _run_mode(
                mode="idle",
                repeats=repeats,
                seed=args.seed,
                pause_s=args.pause_s,
                miss_timeout_s=args.miss_timeout_s,
                card_index_start=_CARD_INDEX_START,
                dashboard_url=args.dashboard_url,
                ingestion_url=args.ingestion_url,
                key=key,
                collector=collector,
                client=client,
            )
            samples.extend(idle_samples)

            load_duration = repeats * (args.pause_s + args.miss_timeout_s + 15.0) + 90.0
            sim_proc, sim_log = _start_simulator(
                tps=args.tps,
                duration_s=load_duration,
                seed=args.seed,
                log_path=out_dir / "simulator.log",
            )
            await asyncio.sleep(20.0)
            load_samples = await _run_mode(
                mode="load",
                repeats=repeats,
                seed=args.seed,
                pause_s=args.pause_s,
                miss_timeout_s=args.miss_timeout_s,
                card_index_start=_CARD_INDEX_START + repeats,
                dashboard_url=args.dashboard_url,
                ingestion_url=args.ingestion_url,
                key=key,
                collector=collector,
                client=client,
            )
            samples.extend(load_samples)
    except Exception as exc:  # noqa: BLE001 — pack must still be written as INVALID
        print(f"experiment failed: {exc}", file=sys.stderr, flush=True)
        if collector.error:
            stream_ok = False
    finally:
        _stop_simulator(sim_proc, sim_log)
        if stream_task is not None:
            stream_task.cancel()
            try:
                await stream_task
            except asyncio.CancelledError:
                pass

    validity, reasons = assess_validity(
        samples=samples,
        repeats=repeats,
        stream_ok=stream_ok,
        login_ok=login_ok,
        stand_ok=stand_ok,
    )
    config["validity"] = validity
    config["invalid_reasons"] = reasons
    config["finished_at"] = datetime.now(UTC).isoformat()
    config["samples"] = len(samples)
    write_samples(out_dir / "samples.csv", samples)
    write_config(out_dir / "config.json", config)
    write_report(
        out_dir / "report.md",
        build_report(validity=validity, reasons=reasons, samples=samples, config=config),
    )
    print(f"validity: {validity}", flush=True)
    return exit_code(validity=validity, samples=samples)


def main(argv: list[str] | None = None) -> int:
    args = _parse_args(argv)
    return asyncio.run(_async_main(args))


if __name__ == "__main__":
    raise SystemExit(main())
