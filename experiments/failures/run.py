"""Orchestrate one failure experiment (T5.10)."""

from __future__ import annotations

import argparse
import json
import os
import platform
import re
import signal
import subprocess
import sys
import time
from collections.abc import Mapping
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, cast

import httpx
import yaml
from parity.oracle_sql import clickhouse_client

from failures.faults import (
    SCENARIOS,
    Component,
    FaultError,
    FaultKind,
    heal,
    inject,
    legal_statuses,
    pumba_available,
)
from failures.journal import collect_journal
from failures.oracle import OracleConsumer
from failures.prober import Prober
from failures.report import (
    PhaseWindow,
    ReportError,
    assess_validity,
    build_report,
    compute_k3,
    counter_value,
    k6_failed_rate,
    plot_redis_stop_statuses,
    write_statuses_csv,
)
from failures.sql_oracle import (
    oracle_counts,
    phase_rate,
    recheck_fresh_rows,
    stats_from_jsonl,
)
from failures.summary import write_summary

_ROOT = Path(__file__).resolve().parents[2]
_COMPOSE = ["docker", "compose", "-f", str(_ROOT / "infra" / "docker-compose.yml")]
_RESULTS = _ROOT / "experiments" / "results"
_LOAD_JS = _ROOT / "experiments" / "load" / "features.js"
_SAMPLE_TOKENS = _ROOT / "experiments" / "load" / "sample_tokens.py"
# Heal (compose start + dependent recreate) sits between fault and recovery.
_HEAL_BUDGET_S = 30


def main(argv: list[str] | None = None) -> int:
    args = _parse_args(argv)
    if args.all:
        return _run_all(args)
    return _run_one(
        component=cast(Component, args.component),
        fault=cast(FaultKind, args.fault),
        duration_s=args.duration,
        rps=args.rps,
        seed=args.seed,
        baseline_s=args.baseline,
        recovery_s=args.recovery,
        skip_setup=args.skip_setup,
        short=args.short,
    )


def _parse_args(argv: list[str] | None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="T5.10 failure experiment runner")
    parser.add_argument("--component", choices=[c for c, _ in SCENARIOS])
    parser.add_argument("--fault", choices=sorted({f for _, f in SCENARIOS}))
    # Fast defaults (10/20/10) finish a core matrix in ~10 minutes.
    # Formal T5.10 packs: DURATION=600 BASELINE_S=120 RECOVERY_S=180.
    parser.add_argument("--duration", type=int, default=int(os.environ.get("DURATION", "20")))
    parser.add_argument("--rps", type=int, default=int(os.environ.get("RPS", "50")))
    parser.add_argument("--seed", type=int, default=int(os.environ.get("SEED", "42")))
    parser.add_argument("--baseline", type=int, default=int(os.environ.get("BASELINE_S", "10")))
    parser.add_argument("--recovery", type=int, default=int(os.environ.get("RECOVERY_S", "10")))
    parser.add_argument("--all", action="store_true", help="Run every scenario then summary.md")
    parser.add_argument(
        "--skip-setup",
        action="store_true",
        default=os.environ.get("SKIP_SETUP") == "1",
    )
    parser.add_argument(
        "--short",
        action="store_true",
        default=os.environ.get("MODE") == "short",
        help="Alias for the default compact windows (kept for Makefile compat)",
    )
    parser.add_argument(
        "--core",
        action="store_true",
        default=os.environ.get("CORE") == "1",
        help="Only stop/pause scenarios (skip delay); Kafka/CH delay cut first",
    )
    args = parser.parse_args(argv)
    if args.all:
        return args
    if not args.component or not args.fault:
        # Makefile: C=redis F=stop
        args.component = args.component or os.environ.get("C")
        args.fault = args.fault or os.environ.get("F")
    if not args.component or not args.fault:
        parser.error("provide --component/--fault (or C=/F=) or --all")
    if (args.component, args.fault) not in SCENARIOS:
        parser.error(f"unsupported scenario {args.component}/{args.fault}")
    return args


def _run_all(args: argparse.Namespace) -> int:
    cut_reasons: list[str] = []
    stamp = datetime.now(UTC).strftime("%Y%m%d")
    root = _RESULTS / f"{stamp}-failures"
    root.mkdir(parents=True, exist_ok=True)
    exit_code = 0
    first = True
    core = bool(args.core) or os.environ.get("SHORT_CUTS") == "1"
    for component, fault in SCENARIOS:
        if fault == "delay" and (core or not pumba_available()):
            reason = f"{component}/{fault}: cut — " + (
                "core/stop-pause matrix only" if core else "pumba unavailable"
            )
            print(reason, flush=True)
            cut_reasons.append(reason)
            continue
        code = _run_one(
            component=component,
            fault=fault,
            duration_s=args.duration,
            rps=args.rps,
            seed=args.seed,
            baseline_s=args.baseline,
            recovery_s=args.recovery,
            skip_setup=args.skip_setup or not first,
            short=False,  # windows come from --duration/--baseline/--recovery
            results_root=root,
        )
        first = False
        if code != 0:
            exit_code = code
    write_summary(root, cut_reasons=cut_reasons)
    print(f"summary → {root / 'summary.md'}", flush=True)
    return exit_code


def _run_one(
    *,
    component: Component,
    fault: FaultKind,
    duration_s: int,
    rps: int,
    seed: int,
    baseline_s: int,
    recovery_s: int,
    skip_setup: bool,
    short: bool,
    results_root: Path | None = None,
) -> int:
    if short:
        baseline_s = min(baseline_s, 20)
        duration_s = min(duration_s, 60)
        recovery_s = min(recovery_s, 20)

    stamp = datetime.now(UTC).strftime("%Y%m%d")
    root = results_root or (_RESULTS / f"{stamp}-failures")
    out_dir = root / f"{component}-{fault}"
    out_dir.mkdir(parents=True, exist_ok=True)
    print(f"results → {out_dir}", flush=True)

    env = os.environ.copy()
    gateway_limit = env.get("GATEWAY_RATE_LIMIT", "400/second")
    env["GATEWAY_RATE_LIMIT"] = gateway_limit
    prom_url = env.get("PROM_URL", "http://127.0.0.1:9090")
    host = env.get("HOST", "localhost")
    api_key = env.get("API_KEY", "dev-scoring-key")
    backfill = env.get("BACKFILL", "3m")
    tps = env.get("TPS", "200")
    send_rate = env.get("SEND_RATE", "2000")

    warmed = False
    achieved: float | None = None
    if skip_setup:
        print("== SKIP_SETUP: reuse running stand ==", flush=True)
        _ensure_gateway_rate_limit(env, gateway_limit)
    else:
        print("== clean + secret + stand ==", flush=True)
        _run(["make", "clean"], cwd=_ROOT, env=env, check=False)
        _run(["make", "secret"], cwd=_ROOT, env=env)
        _run(
            [
                *_COMPOSE,
                "--profile",
                "sim",
                "build",
                "features-worker",
                "features-api",
                "features-offline",
                "gateway",
                "simulator",
            ],
            cwd=_ROOT,
            env=env,
        )
        _run(["make", "up"], cwd=_ROOT, env=env)
        _run(["make", "obs-up"], cwd=_ROOT, env=env)
        _run(
            [*_COMPOSE, "up", "-d", "--force-recreate", "--wait", "gateway"],
            cwd=_ROOT,
            env=env,
        )
        print(f"== warm-up backfill {backfill} ==", flush=True)
        backfill_out = _run(
            [
                "make",
                "backfill",
                f"BACKFILL={backfill}",
                f"TPS={tps}",
                f"SEND_RATE={send_rate}",
                f"SEED={seed}",
                f"RUN_ID=warm-fail-{seed}",
            ],
            cwd=_ROOT,
            env=env,
            capture=True,
        )
        achieved = _parse_achieved_tps(backfill_out.stdout + backfill_out.stderr)
        warmed = True

    # When reusing a stand, treat prior warm-up as done if tokens exist later.
    if skip_setup:
        warmed = True

    print("== wait features consumer lag == 0 ==", flush=True)
    _wait_features_lag(prom_url, timeout_s=float(env.get("LAG_TIMEOUT_S", "1800")))

    total_load_s = baseline_s + duration_s + recovery_s
    # k6 must cover heal; a fixed baseline+fault+recovery timer ends mid-recovery
    # on redis-stop, where compose start takes several seconds.
    k6_duration_s = total_load_s + _HEAL_BUDGET_S
    sim_duration = f"{k6_duration_s + 30}s"
    sim_name = f"fail-{component}-{fault}-sim"
    live_seed = seed + 1
    backfill_run_id = f"warm-fail-{seed}"
    live_run_id = f"live-{component}-{fault}-{seed}"
    print(f"== live simulator {tps} TPS for {sim_duration} ==", flush=True)
    _run(["docker", "rm", "-f", sim_name], check=False, env=env)
    _run(
        [
            *_COMPOSE,
            "--profile",
            "sim",
            "run",
            "-d",
            "--name",
            sim_name,
            "--rm",
            "simulator",
            "--tps",
            tps,
            "--duration",
            sim_duration,
            "--seed",
            str(live_seed),
            "--run-id",
            live_run_id,
            "--url",
            "http://ingestion:8000",
        ],
        cwd=_ROOT,
        env=env,
    )

    tokens_path = out_dir / "tokens.json"
    shared_tokens = _RESULTS / f"{datetime.now(UTC).strftime('%Y%m%d')}-failures" / "tokens.json"
    reuse = Path(env.get("TOKENS_FILE", "")) if env.get("TOKENS_FILE") else None
    if reuse is None and skip_setup:
        # Same stand: reuse tokens harvested earlier in this pack.
        candidates = [
            root / "redis-stop" / "tokens.json",
            root / "tokens.json",
        ]
        reuse = next((p for p in candidates if p.exists()), None)
    if reuse is not None and reuse.exists():
        print(f"== reuse tokens {reuse} ==", flush=True)
        tokens = json.loads(reuse.read_text(encoding="utf-8"))
        tokens_path.write_text(json.dumps(tokens, indent=2) + "\n", encoding="utf-8")
    else:
        print("== sample tokens ==", flush=True)
        _run(
            [
                "uv",
                "run",
                "python",
                str(_SAMPLE_TOKENS),
                "--output",
                str(tokens_path),
                "--n",
                "200",
            ],
            cwd=_ROOT,
            env=env,
        )
        tokens = json.loads(tokens_path.read_text(encoding="utf-8"))
        shared_tokens.parent.mkdir(parents=True, exist_ok=True)
        shared_tokens.write_text(json.dumps(tokens, indent=2) + "\n", encoding="utf-8")
    probe_entities = tokens[:200]
    if len(probe_entities) < 10:
        print("too few tokens harvested", file=sys.stderr)
        _run(["docker", "stop", sim_name], check=False, env=env)
        return 1

    # Snapshot metrics before the run for deltas.
    rebalances_before = _prom_value(prom_url, "sum(features_worker_rebalances_total)") or 0.0
    rewind_before = _prom_value(prom_url, "sum(features_worker_rewind_events_total)") or 0.0

    oracle = OracleConsumer(bootstrap=env.get("KAFKA_BOOTSTRAP", "localhost:29092"))
    oracle.start()
    catchup_s = float(env.get("ORACLE_CATCHUP_S", "2"))
    print(f"== oracle catch-up {catchup_s:g}s ==", flush=True)
    time.sleep(catchup_s)

    compare_mode = "fallback" if component == "redis" else "online"
    prober = Prober(
        entities=probe_entities,
        out_path=out_dir / "prober.jsonl",
        oracle=oracle.state,
        legal_statuses=legal_statuses(component, fault),
        host=host,
        api_key=api_key,
        rate=5.0,
        compare_mode=compare_mode,
    )
    prober.set_phase("baseline")
    prober.start()

    k6_summary_path = out_dir / "k6-gateway.json"
    load_tokens = _ROOT / "experiments" / "load" / "tokens.json"
    load_tokens.write_text(json.dumps(tokens, indent=2) + "\n", encoding="utf-8")

    k6_cmd = [
        "k6",
        "run",
        "--no-thresholds",
        "-e",
        "TARGET=gateway",
        "-e",
        "MODE=failures",
        "-e",
        f"HOST={host}",
        "-e",
        f"API_KEY={api_key}",
        "-e",
        f"RATE={rps}",
        "-e",
        f"DURATION={k6_duration_s}s",
        "-e",
        f"TOKENS_FILE={load_tokens}",
        "--summary-export",
        str(k6_summary_path),
        str(_LOAD_JS),
    ]
    print("+", " ".join(k6_cmd), flush=True)
    k6_proc = subprocess.Popen(  # noqa: S603
        k6_cmd,
        cwd=_ROOT,
        env=env,
        text=True,
    )

    phases: list[PhaseWindow] = []
    handle = None
    detect_s: float | None = None
    recover_s: float | None = None
    fault_start = 0.0
    fault_end = 0.0
    try:
        t0 = time.time()
        # Baseline
        print(f"== baseline {baseline_s}s ==", flush=True)
        time.sleep(baseline_s)
        phases.append(PhaseWindow("baseline", t0, time.time()))

        # Inject fault
        print(f"== fault {component}/{fault} for {duration_s}s ==", flush=True)
        prober.set_phase("fault")
        if component == "redis":
            prober.set_compare_mode("fallback")
        delay_ok = pumba_available()
        if fault == "delay" and not delay_ok:
            raise FaultError("pumba unavailable")
        fault_start = time.time()
        handle = inject(component, fault, duration_s=duration_s, env=env)
        detect_s = _wait_detect(prober, component=component, timeout_s=min(60.0, duration_s))
        time.sleep(max(0.0, duration_s - (time.time() - fault_start)))
        fault_end = time.time()
        phases.append(PhaseWindow("fault", fault_start, fault_end))

        # Heal is outside the fault window: Redis is coming back, so online
        # stale/fresh answers are legal again. Leaving the prober in "fault"
        # marks those probes illegal (redis-stop allows only fallback/default).
        print(f"== heal + recovery {recovery_s}s ==", flush=True)
        prober.set_phase("heal")
        heal_start = time.time()
        heal(handle, env=env)
        handle = None
        phases.append(PhaseWindow("heal", heal_start, time.time()))
        prober.set_phase("recovery")
        prober.set_compare_mode("online")
        recover_start = time.time()
        recover_s = _wait_recover(prober, timeout_s=min(60.0, recovery_s))
        remaining = recovery_s - (time.time() - recover_start)
        if remaining > 0:
            time.sleep(remaining)
        phases.append(PhaseWindow("recovery", recover_start, time.time()))
    except FaultError as exc:
        print(f"fault error: {exc}", file=sys.stderr)
        if handle is not None:
            try:
                heal(handle, env=env)
            except FaultError:
                pass
        k6_proc.terminate()
        prober.stop()
        oracle.stop()
        _run(["docker", "stop", sim_name], check=False, env=env)
        invalid_config: dict[str, Any] = {
            "component": component,
            "fault": fault,
            "validity": "INVALID",
            "validity_reasons": [str(exc)],
            "rps": rps,
            "seed": seed,
            "created_at": datetime.now(UTC).isoformat(),
        }
        _write_json(out_dir / "config.json", invalid_config)
        return 1
    finally:
        # Stop k6 after recovery so the load window matches the scenario,
        # including heal. k6 writes --summary-export on SIGINT.
        _stop_k6(k6_proc)
        prober.stop()
        try:
            oracle.stop()
        except RuntimeError as exc:
            print(f"oracle stop: {exc}", file=sys.stderr)
        print("== stop simulator ==", flush=True)
        _run(["docker", "stop", sim_name], check=False, env=env)

    if not k6_summary_path.exists():
        print("k6 summary missing", file=sys.stderr)
        return 1
    k6_summary = json.loads(k6_summary_path.read_text(encoding="utf-8"))

    print("== wait offline writer lag == 0 before SQL oracle ==", flush=True)
    _wait_offline_lag(prom_url, timeout_s=float(env.get("LAG_TIMEOUT_S", "1800")))
    sql_error: str | None = None
    try:
        client = clickhouse_client()
        try:
            recheck_fresh_rows(out_dir / "prober.jsonl", client)
        finally:
            client.close()
        prober.stats = stats_from_jsonl(out_dir / "prober.jsonl")
    except Exception as exc:  # noqa: BLE001 — surface as INVALID, keep the pack
        sql_error = f"SQL oracle recheck failed: {exc}"
        print(sql_error, file=sys.stderr)
        _invalidate_sql_placeholders(out_dir / "prober.jsonl", sql_error)
        prober.stats = stats_from_jsonl(out_dir / "prober.jsonl")

    # Outside-fault error rate from prober phases baseline+recovery.
    outside = _outside_error_rate(prober.stats)
    # Load gate stays on the planned baseline+fault+recovery window (T5.10).
    # k6 itself runs through heal; counting heal seconds in the expected
    # request total marks redis-stop INVALID when fallback latency rises.
    validity, validity_reasons = assess_validity(
        k6_summary=k6_summary,
        target_rps=float(rps),
        total_duration_s=float(total_load_s),
        warmed=warmed,
        outside_fault_error_rate=outside,
        delay_available=pumba_available(),
        fault=fault,
    )
    baseline_value_match = phase_rate(out_dir / "prober.jsonl", phase="baseline", predicate="value")
    if sql_error:
        validity = "INVALID"
        validity_reasons = [*validity_reasons, sql_error]
    elif baseline_value_match is None:
        validity = "INVALID"
        validity_reasons = [*validity_reasons, "baseline value-match missing"]
    elif baseline_value_match < 0.99:
        validity = "INVALID"
        validity_reasons = [
            *validity_reasons,
            f"baseline value-match {baseline_value_match:.4%} < 99%",
        ]

    journal = collect_journal(
        since_s=phases[0].started_unix if phases else time.time(),
        until_s=phases[-1].ended_unix if phases else time.time(),
        env=env,
    )
    k6_non_fresh = counter_value(k6_summary, "feat_resp_non_fresh")
    # Prober also hits POST /v1/features and emits degraded_response rows.
    prober_non_fresh = _prober_non_fresh_count(out_dir / "prober.jsonl")
    expected_journal = int(k6_non_fresh) + prober_non_fresh
    # Allow ±1: race between last prober/k6 response and log flush at window end.
    journal_match = abs(journal.unique_request_ids - expected_journal) <= 1

    rebalances_after = _prom_value(prom_url, "sum(features_worker_rebalances_total)")
    rewind_after = _prom_value(prom_url, "sum(features_worker_rewind_events_total)")
    rebalances = None if rebalances_after is None else rebalances_after - rebalances_before
    rewind_events = None if rewind_after is None else rewind_after - rewind_before

    try:
        write_statuses_csv(
            out_dir / "statuses_per_second.csv",
            prom_url=prom_url,
            phases=phases,
            fault_start=fault_start,
            fault_end=fault_end,
            prober_path=out_dir / "prober.jsonl",
        )
    except Exception as exc:  # noqa: BLE001
        print(f"statuses csv: {exc}", file=sys.stderr)

    if component == "redis" and fault == "stop":
        try:
            plot_redis_stop_statuses(
                out_dir / "statuses_per_second.csv",
                out_dir / "statuses_timeline.png",
            )
        except Exception as exc:  # noqa: BLE001
            print(f"plot: {exc}", file=sys.stderr)

    k3_fault = compute_k3(prober.stats, phase="fault")
    prober_path = out_dir / "prober.jsonl"
    config: dict[str, Any] = {
        "git_sha": _git_sha(),
        "component": component,
        "fault": fault,
        "rps": rps,
        "seed": seed,
        "backfill_seed": seed,
        "live_seed": live_seed,
        "backfill_run_id": backfill_run_id,
        "live_run_id": live_run_id,
        "baseline_s": baseline_s,
        "fault_duration_s": duration_s,
        "recovery_s": recovery_s,
        "short": short,
        "l_rps_note": "L=50 from ladder 20261118; F7 VALID pack not available",
        "backfill": {
            "depth": backfill,
            "tps": float(tps),
            "send_rate": float(send_rate),
            "achieved_tps": achieved,
        },
        "GATEWAY_RATE_LIMIT": gateway_limit,
        "container_memory_limits": _compose_memory_limits(),
        "host": _host_info(),
        "phases": [
            {
                "name": p.name,
                "started_unix": p.started_unix,
                "ended_unix": p.ended_unix,
            }
            for p in phases
        ],
        "detect_s": detect_s,
        "recover_s": recover_s,
        "rebalances": rebalances,
        "rewind_events": rewind_events,
        "k3_fault": k3_fault,
        "k3_all": prober.stats.k3(),
        "k3_status_fault": phase_rate(prober_path, phase="fault", predicate="status"),
        "k3_values_fault": phase_rate(prober_path, phase="fault", predicate="value"),
        "k3_status_baseline": phase_rate(prober_path, phase="baseline", predicate="status"),
        "baseline_value_match": baseline_value_match,
        "oracle_counts": oracle_counts(prober_path),
        "k6_failed_rate": k6_failed_rate(k6_summary),
        "k6_non_fresh": k6_non_fresh,
        "prober_non_fresh": prober_non_fresh,
        "journal_expected": expected_journal,
        "journal_unique": journal.unique_request_ids,
        "journal_match": journal_match,
        "journal_by_reason": journal.by_reason,
        "prober": {
            "total": prober.stats.total,
            "k3_ok": prober.stats.k3_ok,
            "by_phase": prober.stats.by_phase,
            "by_source": prober.stats.by_source,
        },
        "validity": validity,
        "validity_reasons": validity_reasons,
        "created_at": datetime.now(UTC).isoformat(),
    }
    # Redis stop acceptance gates documented in report (do not auto-INVALID).
    if component == "redis" and fault == "stop" and validity == "VALID":
        if k3_fault is not None and k3_fault < 0.99:
            validity_reasons = [*validity_reasons, f"K3 {k3_fault:.4%} < 99%"]
            # Keep VALID flag from load gates; surface K3 in report.
            config["k3_gate"] = "FAIL"
        else:
            config["k3_gate"] = "PASS"
        if rebalances is not None and rebalances > 0:
            config["rebalance_gate"] = "FAIL"
        else:
            config["rebalance_gate"] = "PASS"

    _write_json(out_dir / "config.json", config)
    report = build_report(
        component=component,
        fault=fault,
        config=config,
        k6_summary=k6_summary,
        prober=prober.stats,
        journal=journal,
        phases=phases,
        detect_s=detect_s,
        recover_s=recover_s,
        rebalances=rebalances,
        rewind_events=rewind_events,
        k6_non_fresh=k6_non_fresh,
    )
    (out_dir / "report.md").write_text(report, encoding="utf-8")
    print(report)
    print(f"wrote {out_dir} validity={validity} k3={k3_fault}", flush=True)

    # Refresh aggregate summary when running under a dated root.
    try:
        write_summary(root)
    except Exception as exc:  # noqa: BLE001
        print(f"summary: {exc}", file=sys.stderr)
    return 0


def _wait_detect(prober: Prober, *, component: Component, timeout_s: float) -> float | None:
    """Seconds until first non-fresh / fallback signal after fault injection."""
    deadline = time.monotonic() + timeout_s
    start = time.monotonic()
    while time.monotonic() < deadline:
        # Read last lines of prober.jsonl
        path = prober._out_path  # noqa: SLF001
        if path.exists():
            lines = path.read_text(encoding="utf-8").splitlines()
            for line in reversed(lines[-50:]):
                try:
                    row = json.loads(line)
                except json.JSONDecodeError:
                    continue
                if row.get("phase") != "fault":
                    continue
                source = row.get("source")
                statuses = row.get("statuses") or {}
                if component == "redis" and source in {"fallback", "none"}:
                    return time.monotonic() - start
                if any(s in {"stale", "fallback", "default"} for s in statuses.values()):
                    return time.monotonic() - start
        time.sleep(0.2)
    return None


def _wait_recover(prober: Prober, *, timeout_s: float) -> float | None:
    deadline = time.monotonic() + timeout_s
    start = time.monotonic()
    while time.monotonic() < deadline:
        path = prober._out_path  # noqa: SLF001
        if path.exists():
            lines = path.read_text(encoding="utf-8").splitlines()
            for line in reversed(lines[-50:]):
                try:
                    row = json.loads(line)
                except json.JSONDecodeError:
                    continue
                if row.get("phase") != "recovery":
                    continue
                statuses = row.get("statuses") or {}
                if statuses and all(s == "fresh" for s in statuses.values() if s is not None):
                    return time.monotonic() - start
                if row.get("source") == "online" and row.get("http_status") == 200:
                    # Partial fresh is enough to mark recovery start.
                    if any(s == "fresh" for s in statuses.values()):
                        return time.monotonic() - start
        time.sleep(0.2)
    return None


def _prober_non_fresh_count(path: Path) -> int:
    """Count prober rows whose feature statuses were not all fresh."""
    if not path.exists():
        return 0
    count = 0
    for line in path.read_text(encoding="utf-8").splitlines():
        try:
            row = json.loads(line)
        except json.JSONDecodeError:
            continue
        statuses = row.get("statuses") or {}
        if not statuses:
            if row.get("http_status") != 200:
                count += 1
            continue
        if any(status != "fresh" for status in statuses.values() if status is not None):
            count += 1
    return count


def _outside_error_rate(stats: Any) -> float | None:
    total = 0
    bad = 0
    for phase in ("baseline", "recovery"):
        bucket = stats.by_phase.get(phase)
        if not bucket:
            continue
        total += int(bucket.get("total", 0))
        ok = int(bucket.get("http_ok", 0))
        bad += int(bucket.get("total", 0)) - ok
    if total <= 0:
        return None
    return bad / total


def _stop_k6(proc: subprocess.Popen[str]) -> None:
    """Ask k6 to finish and write its summary. SIGINT matches a Ctrl-C stop."""
    if proc.poll() is not None:
        return
    proc.send_signal(signal.SIGINT)
    try:
        proc.wait(timeout=60)
    except subprocess.TimeoutExpired:
        proc.kill()
        proc.wait(timeout=10)


def _wait_features_lag(prom_url: str, *, timeout_s: float) -> None:
    deadline = time.monotonic() + timeout_s
    while True:
        lag = _prom_value(prom_url, "sum(features_consumer_lag)")
        if lag is not None and lag <= 0:
            return
        if time.monotonic() >= deadline:
            print(f"warning: features lag still {lag!r}, continuing", flush=True)
            return
        time.sleep(5.0)


def _invalidate_sql_placeholders(path: Path, reason: str) -> None:
    """Drop deferred fresh/stale value_ok placeholders when the SQL oracle fails."""
    if not path.exists():
        return
    rows: list[str] = []
    for line in path.read_text(encoding="utf-8").splitlines():
        try:
            row = json.loads(line)
        except json.JSONDecodeError:
            rows.append(line)
            continue
        if isinstance(row, dict) and row.get("oracle") == "sql":
            row["value_ok"] = False
            row["value_reasons"] = [reason]
            row["k3_ok"] = False
            rows.append(json.dumps(row, ensure_ascii=False, default=str))
        else:
            rows.append(line)
    path.write_text("\n".join(rows) + ("\n" if rows else ""), encoding="utf-8")


def _wait_offline_lag(prom_url: str, *, timeout_s: float) -> None:
    """SQL oracle needs events FINAL; wait until the offline writer is caught up."""
    deadline = time.monotonic() + timeout_s
    while True:
        lag = _prom_value(prom_url, "sum(offline_consumer_lag)")
        if lag is not None and lag <= 0:
            return
        if time.monotonic() >= deadline:
            print(f"warning: offline lag still {lag!r}, continuing", flush=True)
            return
        time.sleep(5.0)


def _prom_value(prom_url: str, expr: str) -> float | None:
    try:
        response = httpx.get(
            f"{prom_url.rstrip('/')}/api/v1/query",
            params={"query": expr},
            timeout=15.0,
        )
        response.raise_for_status()
        payload = response.json()
    except (httpx.HTTPError, json.JSONDecodeError):
        payload = None
    if isinstance(payload, dict):
        results = payload.get("data", {}).get("result", [])
        if results:
            value = results[0].get("value")
            if value and len(value) >= 2 and value[1] not in {"NaN", "+Inf", "-Inf"}:
                return float(value[1])
    # Fallback when Prometheus DNS to features-worker flakes: scrape the container.
    if "rebalances_total" in expr:
        return _worker_counter("features_worker_rebalances_total")
    if "rewind_events_total" in expr:
        return _worker_counter("features_worker_rewind_events_total")
    return None


def _worker_counter(metric: str) -> float | None:
    completed = subprocess.run(  # noqa: S603
        [
            *_COMPOSE,
            "exec",
            "-T",
            "features-worker",
            "python",
            "-c",
            (
                "import urllib.request; "
                "print(urllib.request.urlopen('http://127.0.0.1:9000/metrics').read().decode())"
            ),
        ],
        cwd=_ROOT,
        check=False,
        capture_output=True,
        text=True,
    )
    if completed.returncode != 0:
        return None
    total = 0.0
    found = False
    for line in completed.stdout.splitlines():
        if line.startswith("#") or not line.startswith(metric):
            continue
        parts = line.split()
        if len(parts) < 2:
            continue
        try:
            total += float(parts[-1])
            found = True
        except ValueError:
            continue
    return total if found else None


def _ensure_gateway_rate_limit(env: Mapping[str, str], gateway_limit: str) -> None:
    current = _gateway_env_rate_limit()
    if current == gateway_limit:
        return
    print(f"== recreate gateway rate limit → {gateway_limit} ==", flush=True)
    _run(
        [*_COMPOSE, "up", "-d", "--force-recreate", "--wait", "gateway"],
        cwd=_ROOT,
        env=env,
    )


def _gateway_env_rate_limit() -> str | None:
    completed = subprocess.run(  # noqa: S603
        [
            "docker",
            "inspect",
            "-f",
            "{{range .Config.Env}}{{println .}}{{end}}",
            "infra-gateway-1",
        ],
        cwd=_ROOT,
        check=False,
        capture_output=True,
        text=True,
    )
    if completed.returncode != 0:
        return None
    for line in completed.stdout.splitlines():
        if line.startswith("GATEWAY_RATE_LIMIT="):
            return line.split("=", 1)[1]
    return None


def _parse_achieved_tps(output: str) -> float | None:
    for line in reversed(output.splitlines()):
        line = line.strip()
        if not line.startswith("{"):
            continue
        try:
            payload = json.loads(line)
        except json.JSONDecodeError:
            continue
        if "achieved_tps" in payload:
            return float(payload["achieved_tps"])
    match = re.search(r"achieved_tps=([0-9.]+)", output)
    if match:
        return float(match.group(1))
    return None


def _compose_memory_limits() -> dict[str, str]:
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


def _host_info() -> dict[str, Any]:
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


def _git_sha() -> str:
    completed = subprocess.run(  # noqa: S603
        ["git", "rev-parse", "HEAD"],
        cwd=_ROOT,
        check=False,
        capture_output=True,
        text=True,
    )
    if completed.returncode != 0:
        return "unknown"
    return completed.stdout.strip()


def _write_json(path: Path, payload: object) -> None:
    path.write_text(json.dumps(payload, indent=2, sort_keys=True) + "\n", encoding="utf-8")


def _run(
    command: list[str],
    *,
    cwd: Path | None = None,
    env: Mapping[str, str] | None = None,
    check: bool = True,
    capture: bool = False,
) -> subprocess.CompletedProcess[str]:
    print("+", " ".join(command), flush=True)
    return subprocess.run(  # noqa: S603
        command,
        cwd=cwd,
        env=None if env is None else dict(env),
        check=check,
        text=True,
        capture_output=capture,
    )


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except (ReportError, subprocess.CalledProcessError) as exc:
        print(exc, file=sys.stderr)
        raise SystemExit(1) from exc
