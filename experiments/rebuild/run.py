"""Orchestrate K5 rebuild → parity experiment (T6.5)."""

from __future__ import annotations

import argparse
import asyncio
import os
import subprocess
import sys
import time
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from rebuild.host import compose_memory_limits, git_sha, host_info
from rebuild.probe import wait_fallback, wait_online
from rebuild.report import (
    RunSummary,
    assess_validity,
    exit_code,
    load_parity_config,
    load_rebuild_summary,
    median_duration,
    write_config,
    write_report,
)
from rebuild.report import (
    build_report as build_k5_report,
)

_ROOT = Path(__file__).resolve().parents[2]
_COMPOSE = ["docker", "compose", "-f", str(_ROOT / "infra" / "docker-compose.yml")]
_RESULTS = _ROOT / "experiments" / "results"
_DEFAULT_LOOKBACK_S = 86_460


def _parse_args(argv: list[str] | None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="K5 rebuild → parity experiment")
    parser.add_argument("--runs", type=int, default=int(os.environ.get("RUNS", "3")))
    parser.add_argument("--events", type=int, default=int(os.environ.get("EVENTS", "1000000")))
    parser.add_argument("--seed", type=int, default=int(os.environ.get("SEED", "42")))
    parser.add_argument("--hours", type=float, default=float(os.environ.get("HOURS", "23")))
    parser.add_argument(
        "--skip-seed",
        action="store_true",
        default=os.environ.get("SKIP_SEED") == "1",
    )
    parser.add_argument("--cards", type=int, default=int(os.environ.get("CARDS", "8000")))
    parser.add_argument("--merchants", type=int, default=int(os.environ.get("MERCHANTS", "2000")))
    parser.add_argument("--out-dir", type=Path, default=None)
    parser.add_argument(
        "--bottleneck-note",
        default=os.environ.get("BOTTLENECK_NOTE") or None,
        help="Honest note when K5 median exceeds 300s (skips INVALID for slow K5)",
    )
    parser.add_argument(
        "--parity-timeout-s",
        type=float,
        # 1M seed can take the online writer many minutes to catch up.
        default=float(os.environ.get("PARITY_TIMEOUT_S", "3600")),
    )
    return parser.parse_args(argv)


def _run(
    command: list[str],
    *,
    cwd: Path | None = None,
    env: dict[str, str] | None = None,
    check: bool = True,
) -> subprocess.CompletedProcess[str]:
    print("+", " ".join(command), flush=True)
    return subprocess.run(
        command,
        cwd=cwd or _ROOT,
        env=env,
        check=check,
        text=True,
    )


def _redis_password() -> str:
    env_path = _ROOT / "infra" / ".env"
    if env_path.exists():
        for line in env_path.read_text(encoding="utf-8").splitlines():
            if line.startswith("REDIS_PASSWORD="):
                return line.split("=", 1)[1].strip().strip('"').strip("'")
    return os.environ.get("REDIS_PASSWORD", "")


def _stop_simulator() -> None:
    _run([*_COMPOSE, "--profile", "sim", "stop", "simulator"], check=False)


def _setup_stand(*, events: int, hours: float, seed: int) -> None:
    _run(["make", "clean"])
    _run(["make", "secret"])
    _run(["make", "up"])
    _stop_simulator()
    _run(
        [
            "make",
            "seed-log",
            f"EVENTS={events}",
            f"HOURS={hours}",
            f"SEED={seed}",
            "RUN_ID=k5",
        ]
    )


def _flushall() -> None:
    password = _redis_password()
    args = [*_COMPOSE, "exec", "-T", "redis", "redis-cli", "--no-auth-warning"]
    if password:
        args.extend(["-a", password])
    args.append("FLUSHALL")
    _run(args)


def _make_rebuild(out_path: Path) -> None:
    out_path.parent.mkdir(parents=True, exist_ok=True)
    # Tee may mix progress lines; report.load_rebuild_summary picks the JSON line.
    _run(["make", "rebuild", f"REBUILD_OUT={out_path}"])


def _run_parity(
    *,
    out_dir: Path,
    label: str,
    seed: int,
    cards: int,
    merchants: int,
    threshold: float,
    timeout_s: float,
) -> int:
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
        str(threshold),
        "--out-dir",
        str(out_dir),
        "--label",
        label,
        "--timeout-s",
        str(timeout_s),
    ]
    print("+", " ".join(cmd), flush=True)
    completed = subprocess.run(cmd, cwd=_ROOT, env=env, check=False, text=True)
    return completed.returncode


async def _wait_frozen(timeout_s: float) -> None:
    from parity.preconditions import wait_frozen

    await wait_frozen(timeout_s=timeout_s)


def main(argv: list[str] | None = None) -> int:
    args = _parse_args(argv)
    now = datetime.now(UTC)
    pack = args.out_dir or (_RESULTS / f"{now.strftime('%Y%m%d')}-k5-rebuild")
    pack.mkdir(parents=True, exist_ok=True)

    config: dict[str, Any] = {
        "git_sha": git_sha(),
        "events": args.events,
        "seed": args.seed,
        "hours": args.hours,
        "runs": args.runs,
        "skip_seed": args.skip_seed,
        "cards": args.cards,
        "merchants": args.merchants,
        "lookback_s": _DEFAULT_LOOKBACK_S,
        "host": host_info(),
        "container_memory_limits": compose_memory_limits(),
        "started_at": now.isoformat(),
        "k5_goal_s": 300.0,
        "bottleneck_note": args.bottleneck_note,
    }

    try:
        if not args.skip_seed:
            _setup_stand(events=args.events, hours=args.hours, seed=args.seed)
        else:
            _stop_simulator()

        print("waiting for frozen slice (pre)…", flush=True)
        asyncio.run(_wait_frozen(args.parity_timeout_s))

        pre_dir = pack / "parity-pre"
        pre_code = _run_parity(
            out_dir=pre_dir,
            label="pre",
            seed=args.seed,
            cards=args.cards,
            merchants=args.merchants,
            threshold=0.999,
            timeout_s=args.parity_timeout_s,
        )
        pre_cfg_path = pre_dir / "config.json"
        pre_parity = load_parity_config(pre_cfg_path) if pre_cfg_path.exists() else None
        config["parity_pre"] = str(pre_dir.relative_to(_ROOT))

        if pre_parity is None or pre_parity.get("validity") != "VALID" or pre_code == 2:
            reason = "pre-parity failed"
            if pre_parity and pre_parity.get("invalid_reason"):
                reason = str(pre_parity["invalid_reason"])
            config["validity"] = "INVALID"
            config["invalid_reason"] = reason
            write_config(pack / "config.json", config)
            write_report(
                pack / "report.md",
                build_k5_report(
                    validity="INVALID",
                    reasons=[reason],
                    pre_parity=pre_parity,
                    runs=[],
                    config=config,
                    bottleneck_note=args.bottleneck_note,
                ),
            )
            print(f"INVALID: {reason}", file=sys.stderr)
            return 2

        if float(pre_parity.get("k4", 0)) < 0.999:
            reason = f"pre-parity K4 {pre_parity.get('k4')} below 0.999"
            config["validity"] = "INVALID"
            config["invalid_reason"] = reason
            write_config(pack / "config.json", config)
            write_report(
                pack / "report.md",
                build_k5_report(
                    validity="INVALID",
                    reasons=[reason],
                    pre_parity=pre_parity,
                    runs=[],
                    config=config,
                    bottleneck_note=args.bottleneck_note,
                ),
            )
            print(f"INVALID: {reason}", file=sys.stderr)
            return 2

        run_summaries: list[RunSummary] = []
        run_records: list[dict[str, Any]] = []

        for index in range(1, args.runs + 1):
            print(f"=== rebuild run {index}/{args.runs} ===", flush=True)
            flush_t0 = time.monotonic()
            _flushall()
            fallback = wait_fallback(timeout_s=30.0)
            print(
                f"after FLUSHALL: source={fallback.feature_source} status={fallback.status_code}",
                flush=True,
            )

            rebuild_path = pack / f"rebuild-{index}.json"
            _make_rebuild(rebuild_path)
            online = wait_online(timeout_s=600.0)
            recovery_s = time.monotonic() - flush_t0
            print(
                f"recovery: source={online.feature_source} wall_s={recovery_s:.3f} "
                f"(probe_elapsed={online.elapsed_s:.3f})",
                flush=True,
            )

            print("waiting for frozen slice (post)…", flush=True)
            asyncio.run(_wait_frozen(args.parity_timeout_s))

            parity_dir = pack / f"parity-post-{index}"
            _run_parity(
                out_dir=parity_dir,
                label=f"post-{index}",
                seed=args.seed,
                cards=args.cards,
                merchants=args.merchants,
                threshold=1.0,
                timeout_s=args.parity_timeout_s,
            )
            parity_cfg = load_parity_config(parity_dir / "config.json")
            summary = load_rebuild_summary(rebuild_path)

            run = RunSummary(
                index=index,
                events_read=int(summary.get("events_read", 0)),
                duration_s=float(summary.get("duration_s", 0.0)),
                events_per_s=float(summary.get("events_per_s", 0.0)),
                lookback_s=int(summary.get("lookback_s", _DEFAULT_LOOKBACK_S)),
                recovery_s=recovery_s,
                parity_k4=float(parity_cfg["k4"]) if "k4" in parity_cfg else None,
                parity_validity=str(parity_cfg.get("validity")),
                fallback_source=fallback.feature_source,
                rebuild_path=str(rebuild_path.relative_to(_ROOT)),
                parity_path=str(parity_dir.relative_to(_ROOT)),
            )
            run_summaries.append(run)
            run_records.append(
                {
                    "index": index,
                    "events_read": run.events_read,
                    "duration_s": run.duration_s,
                    "events_per_s": run.events_per_s,
                    "lookback_s": run.lookback_s,
                    "recovery_s": run.recovery_s,
                    "parity_k4": run.parity_k4,
                    "parity_validity": run.parity_validity,
                    "fallback_source": run.fallback_source,
                    "feature_source_after_recovery": online.feature_source,
                    "rebuild_path": run.rebuild_path,
                    "parity_path": run.parity_path,
                    "rebuild_summary": summary,
                }
            )

        validity, reasons = assess_validity(
            pre_parity=pre_parity,
            runs=run_summaries,
            expected_events=args.events,
            bottleneck_note=args.bottleneck_note,
        )
        med = median_duration(run_summaries)
        config["validity"] = validity
        config["invalid_reasons"] = list(reasons)
        config["runs"] = run_records
        config["k5_median_s"] = med
        config["finished_at"] = datetime.now(UTC).isoformat()
        if reasons:
            config["invalid_reason"] = "; ".join(reasons)

        write_config(pack / "config.json", config)
        write_report(
            pack / "report.md",
            build_k5_report(
                validity=validity,
                reasons=reasons,
                pre_parity=pre_parity,
                runs=run_summaries,
                config=config,
                bottleneck_note=args.bottleneck_note,
            ),
        )
        print(
            f"wrote {pack} validity={validity} k5_median={med}",
            flush=True,
        )
        return exit_code(
            validity=validity,
            median_s=med,
            bottleneck_note=args.bottleneck_note,
        )
    except Exception as exc:
        config["validity"] = "INVALID"
        config["invalid_reason"] = str(exc)
        write_config(pack / "config.json", config)
        write_report(
            pack / "report.md",
            build_k5_report(
                validity="INVALID",
                reasons=[str(exc)],
                pre_parity=None,
                runs=[],
                config=config,
                bottleneck_note=args.bottleneck_note,
            ),
        )
        print(f"INVALID: {exc}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
