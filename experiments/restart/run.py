"""Orchestrate NFR-5 writer restart under load (T6.6)."""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import subprocess
import sys
import threading
import time
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, cast

import redis
import redis.asyncio as redis_async
from parity.preconditions import PreconditionsError, redis_url_from_env, wait_frozen
from rebuild.host import compose_memory_limits, git_sha, host_info

from restart.counts import (
    clickhouse_client,
    collect_counts,
    parse_simulator_summary,
)
from restart.kills import Target, append_events, kill_and_restart, services_for
from restart.recovery import (
    KillRecovery,
    metric_deltas,
    offline_committed_sum,
    online_watermark_sum,
    scrape_worker_metrics,
    wait_offline_resume,
    wait_online_resume,
)
from restart.report import assess_validity, build_report, exit_code, write_json, write_report

_ROOT = Path(__file__).resolve().parents[2]
_COMPOSE = ["docker", "compose", "-f", str(_ROOT / "infra" / "docker-compose.yml")]
_RESULTS = _ROOT / "experiments" / "results"


def _parse_args(argv: list[str] | None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="NFR-5 writer restart under load")
    parser.add_argument("--target", choices=["online", "offline", "both"], required=True)
    parser.add_argument("--tps", type=float, default=float(os.environ.get("TPS", "200")))
    parser.add_argument("--duration", type=float, default=float(os.environ.get("DURATION", "300")))
    parser.add_argument("--kills", type=int, default=int(os.environ.get("KILLS", "3")))
    parser.add_argument("--interval", type=float, default=float(os.environ.get("INTERVAL", "60")))
    parser.add_argument("--seed", type=int, default=int(os.environ.get("SEED", "42")))
    parser.add_argument(
        "--first-kill-s",
        type=float,
        default=float(os.environ.get("FIRST_KILL_S", "60")),
    )
    parser.add_argument(
        "--skip-setup",
        action="store_true",
        default=os.environ.get("SKIP_SETUP") == "1",
    )
    parser.add_argument("--out-dir", type=Path, default=None)
    parser.add_argument("--cards", type=int, default=int(os.environ.get("CARDS", "2000")))
    parser.add_argument("--merchants", type=int, default=int(os.environ.get("MERCHANTS", "500")))
    parser.add_argument(
        "--parity-timeout-s",
        type=float,
        default=float(os.environ.get("PARITY_TIMEOUT_S", "600")),
    )
    return parser.parse_args(argv)


def _run(cmd: list[str], *, check: bool = True) -> subprocess.CompletedProcess[str]:
    print("+", " ".join(cmd), flush=True)
    return subprocess.run(cmd, cwd=_ROOT, check=check, text=True)


def _setup_stand() -> None:
    _run(["make", "clean"])
    _run(["make", "secret"])
    _run(["make", "up"])


def _extract_simulator_json(text: str) -> dict[str, Any]:
    last: dict[str, Any] | None = None
    for line in text.splitlines():
        line = line.strip()
        if not line.startswith("{"):
            continue
        try:
            payload = json.loads(line)
        except json.JSONDecodeError:
            continue
        if isinstance(payload, dict) and "accepted" in payload:
            last = payload
    if last is None:
        msg = "simulator summary JSON not found in output"
        raise RuntimeError(msg)
    return last


def _start_simulator(
    *, tps: float, duration_s: float, seed: int, log_path: Path
) -> tuple[subprocess.Popen[str], Any]:
    cmd = [
        *_COMPOSE,
        "--profile",
        "sim",
        "run",
        "--rm",
        "simulator",
        "--tps",
        str(tps),
        "--duration",
        f"{int(duration_s)}s",
        "--seed",
        str(seed),
        "--url",
        "http://ingestion:8000",
    ]
    print("+", " ".join(cmd), flush=True)
    # Write to a file to avoid PIPE deadlock when the simulator is chatty.
    log_handle = log_path.open("w", encoding="utf-8")
    proc = subprocess.Popen(
        cmd,
        cwd=_ROOT,
        stdout=log_handle,
        stderr=subprocess.STDOUT,
        text=True,
    )
    return proc, log_handle


def _run_parity(
    *,
    out_dir: Path,
    label: str,
    seed: int,
    cards: int,
    merchants: int,
    timeout_s: float,
) -> None:
    out_dir.mkdir(parents=True, exist_ok=True)
    env = os.environ.copy()
    env["PYTHONPATH"] = str(_ROOT / "experiments")
    cmd = [
        "uv",
        "run",
        "python",
        "-m",
        "parity.run",
        "--seed",
        str(seed),
        "--cards",
        str(cards),
        "--merchants",
        str(merchants),
        "--threshold",
        "1.0",
        "--out-dir",
        str(out_dir),
        "--label",
        label,
        "--timeout-s",
        str(timeout_s),
    ]
    print("+", " ".join(cmd), flush=True)
    subprocess.run(cmd, cwd=_ROOT, env=env, check=False, text=True)


async def _online_baseline() -> int:
    client = redis_async.Redis.from_url(redis_url_from_env(), decode_responses=True)
    try:
        return await online_watermark_sum(client)
    finally:
        await client.aclose()


async def _wait_online(baseline: int) -> float | None:
    client = redis_async.Redis.from_url(redis_url_from_env(), decode_responses=True)
    try:
        return await wait_online_resume(client, baseline=baseline, timeout_s=45.0)
    finally:
        await client.aclose()


def main(argv: list[str] | None = None) -> int:
    args = _parse_args(argv)
    target = cast(Target, args.target)
    now = datetime.now(UTC)
    pack = args.out_dir or (_RESULTS / f"{now.strftime('%Y%m%d')}-nfr5-restart-{target}")
    pack.mkdir(parents=True, exist_ok=True)
    events_path = pack / "events.jsonl"
    if events_path.exists():
        events_path.unlink()
    events_path.touch()

    config: dict[str, Any] = {
        "git_sha": git_sha(),
        "target": target,
        "tps": args.tps,
        "duration_s": args.duration,
        "kills": args.kills,
        "interval_s": args.interval,
        "first_kill_s": args.first_kill_s,
        "seed": args.seed,
        "skip_setup": args.skip_setup,
        "host": host_info(),
        "container_memory_limits": compose_memory_limits(),
        "started_at": now.isoformat(),
    }

    recoveries_live: list[KillRecovery] = []
    recovery_lock = threading.Lock()

    try:
        if not args.skip_setup:
            _setup_stand()

        sim_log = pack / "simulator.raw.log"
        sim_proc, sim_log_handle = _start_simulator(
            tps=args.tps, duration_s=args.duration, seed=args.seed, log_path=sim_log
        )
        sim_started = time.monotonic()
        # Allow kill rounds to finish even if the simulator exits a bit early.
        stop_at = sim_started + max(
            args.duration + 60.0,
            args.first_kill_s + args.interval * max(0, args.kills - 1) + 180.0,
        )

        def kill_worker() -> None:
            for index in range(1, args.kills + 1):
                target_t = sim_started + args.first_kill_s + (index - 1) * args.interval
                while time.monotonic() < target_t:
                    if time.monotonic() >= stop_at:
                        return
                    time.sleep(0.25)
                if time.monotonic() >= stop_at:
                    return

                before_metrics = (
                    scrape_worker_metrics("features-worker") if target in {"online", "both"} else {}
                )
                online_base = 0
                offline_base = 0
                if target in {"online", "both"}:
                    try:
                        online_base = asyncio.run(_online_baseline())
                    except Exception as exc:  # noqa: BLE001
                        print(f"online baseline failed: {exc}", flush=True)
                if target in {"offline", "both"}:
                    try:
                        offline_base = offline_committed_sum()
                    except Exception as exc:  # noqa: BLE001
                        print(f"offline baseline failed: {exc}", flush=True)

                print(f"kill round {index}/{args.kills} target={target}", flush=True)
                for service in services_for(target):
                    batch = kill_and_restart(service, kill_index=index)
                    append_events(events_path, batch)
                    resume_s: float | None = None
                    note: str | None = None
                    try:
                        if service == "features-worker":
                            resume_s = asyncio.run(_wait_online(online_base))
                        elif service == "features-offline":
                            resume_s = wait_offline_resume(baseline=offline_base, timeout_s=45.0)
                    except Exception as exc:  # noqa: BLE001
                        note = str(exc)
                    after_metrics = (
                        scrape_worker_metrics("features-worker")
                        if service == "features-worker"
                        else {}
                    )
                    deltas = metric_deltas(before_metrics, after_metrics)
                    with recovery_lock:
                        recoveries_live.append(
                            KillRecovery(
                                kill_index=index,
                                service=service,
                                resume_s=resume_s,
                                rewind_delta=deltas.get("rewind") if after_metrics else None,
                                dup_delta=deltas.get("dup") if after_metrics else None,
                                dup_event_delta=(
                                    deltas.get("dup_event") if after_metrics else None
                                ),
                                note=note,
                            )
                        )

        kill_thread = threading.Thread(target=kill_worker, name="nfr5-kills", daemon=True)
        kill_thread.start()

        sim_wait_s = args.duration + 180.0
        try:
            sim_proc.wait(timeout=sim_wait_s)
        except subprocess.TimeoutExpired:
            print(
                f"simulator exceeded {sim_wait_s:.0f}s; terminating",
                flush=True,
            )
            sim_proc.terminate()
            try:
                sim_proc.wait(timeout=30)
            except subprocess.TimeoutExpired:
                sim_proc.kill()
                sim_proc.wait(timeout=10)
            # Best-effort: remove a stuck compose "run" container.
            subprocess.run(
                [*_COMPOSE, "--profile", "sim", "rm", "-sf", "simulator"],
                cwd=_ROOT,
                check=False,
                capture_output=True,
                text=True,
            )
        sim_log_handle.close()
        kill_thread.join(timeout=180.0)
        sim_out = sim_log.read_text(encoding="utf-8") if sim_log.exists() else ""

        try:
            sim_json = _extract_simulator_json(sim_out)
        except RuntimeError as exc:
            config["validity"] = "INVALID"
            config["invalid_reason"] = str(exc)
            write_json(pack / "config.json", config)
            write_report(
                pack / "report.md",
                build_report(
                    validity="INVALID",
                    reasons=[str(exc)],
                    simulator=None,
                    counts=None,
                    parity=None,
                    recoveries=list(recoveries_live),
                    config=config,
                ),
            )
            return 2

        write_json(pack / "simulator.json", sim_json)
        sim_summary = parse_simulator_summary(sim_json)

        print("waiting for frozen slice…", flush=True)
        frozen_ok = True
        frozen_reason: str | None = None
        try:
            asyncio.run(wait_frozen(timeout_s=args.parity_timeout_s))
        except PreconditionsError as exc:
            frozen_ok = False
            frozen_reason = str(exc)

        counts = None
        if frozen_ok:
            ch = clickhouse_client()
            rclient = redis.Redis.from_url(redis_url_from_env(), decode_responses=True)
            try:
                counts = collect_counts(
                    accepted=sim_summary["accepted"],
                    redis=rclient,
                    client=ch,
                )
            finally:
                rclient.close()
                ch.close()
            write_json(pack / "counts.json", counts.to_dict())

        parity_dir = pack / "parity"
        parity_cfg: dict[str, Any] | None = None
        if frozen_ok:
            _run_parity(
                out_dir=parity_dir,
                label=f"restart-{target}",
                seed=args.seed,
                cards=args.cards,
                merchants=args.merchants,
                timeout_s=args.parity_timeout_s,
            )
            parity_path = parity_dir / "config.json"
            if parity_path.exists():
                loaded = json.loads(parity_path.read_text(encoding="utf-8"))
                if isinstance(loaded, dict):
                    parity_cfg = loaded

        validity, reasons = assess_validity(
            simulator=sim_summary,
            counts=counts,
            parity=parity_cfg,
            frozen_ok=frozen_ok,
        )
        if frozen_reason and frozen_reason not in reasons:
            reasons = [frozen_reason, *reasons]
            validity = "INVALID"

        config["validity"] = validity
        config["invalid_reasons"] = reasons
        if reasons:
            config["invalid_reason"] = "; ".join(reasons)
        config["simulator"] = sim_summary
        config["counts"] = counts.to_dict() if counts else None
        config["parity_path"] = str(parity_dir.relative_to(_ROOT)) if parity_cfg else None
        config["recoveries"] = [row.to_dict() for row in recoveries_live]
        config["finished_at"] = datetime.now(UTC).isoformat()

        write_json(pack / "config.json", config)
        write_report(
            pack / "report.md",
            build_report(
                validity=validity,
                reasons=reasons,
                simulator=sim_summary,
                counts=counts,
                parity=parity_cfg,
                recoveries=list(recoveries_live),
                config=config,
            ),
        )
        print(f"wrote {pack} validity={validity}", flush=True)
        return exit_code(validity=validity, reasons=reasons)
    except Exception as exc:  # noqa: BLE001
        config["validity"] = "INVALID"
        config["invalid_reason"] = str(exc)
        write_json(pack / "config.json", config)
        write_report(
            pack / "report.md",
            build_report(
                validity="INVALID",
                reasons=[str(exc)],
                simulator=None,
                counts=None,
                parity=None,
                recoveries=list(recoveries_live),
                config=config,
            ),
        )
        print(f"INVALID: {exc}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
