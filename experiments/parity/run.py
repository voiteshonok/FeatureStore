"""Orchestrate the K4 online/offline parity experiment."""

from __future__ import annotations

import argparse
import asyncio
import os
import platform
import subprocess
import sys
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from redis.asyncio import Redis

from features.worker import wall_now_ms
from parity.compare import CompareResult, compare_entities, merge_results
from parity.online import fetch_card_features as online_cards
from parity.online import fetch_merchant_features as online_merchants
from parity.oracle_sql import (
    build_queries,
    clickhouse_client,
    count_events_final,
)
from parity.oracle_sql import (
    fetch_card_features as oracle_cards,
)
from parity.oracle_sql import (
    fetch_merchant_features as oracle_merchants,
)
from parity.preconditions import (
    PreconditionsError,
    SliceState,
    redis_url_from_env,
    wait_frozen,
)
from parity.report import (
    build_report,
    exit_code,
    write_config,
    write_mismatches_csv,
    write_report,
)
from parity.sample import sample_entities

_ROOT = Path(__file__).resolve().parents[2]
_RESULTS = _ROOT / "experiments" / "results"


def _git_sha() -> str:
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


def _pack_dir(label: str | None, now: datetime) -> Path:
    stamp = now.strftime("%Y%m%d")
    name = f"{stamp}-parity" if not label else f"{stamp}-parity-{label}"
    return _RESULTS / name


def _parse_args(argv: list[str] | None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="K4 online/offline parity check")
    parser.add_argument("--seed", type=int, default=int(os.environ.get("SEED", "42")))
    parser.add_argument("--cards", type=int, default=int(os.environ.get("CARDS", "8000")))
    parser.add_argument("--merchants", type=int, default=int(os.environ.get("MERCHANTS", "2000")))
    parser.add_argument("--t-ms", type=int, default=None)
    parser.add_argument("--out-dir", type=Path, default=None)
    parser.add_argument("--label", default=os.environ.get("LABEL") or None)
    parser.add_argument(
        "--threshold",
        type=float,
        default=float(os.environ.get("THRESHOLD", "0.999")),
    )
    parser.add_argument(
        "--timeout-s",
        type=float,
        default=float(os.environ.get("PARITY_TIMEOUT_S", "300")),
    )
    return parser.parse_args(argv)


async def _run_compare(
    *,
    t_ms: int,
    seed: int,
    cards: int,
    merchants: int,
    slice_state: SliceState,
) -> tuple[CompareResult, dict[str, Any], Any]:
    queries = build_queries()
    client = clickhouse_client()
    try:
        sample = sample_entities(
            client,
            t_ms=t_ms,
            seed=seed,
            cards=cards,
            merchants=merchants,
        )
        offline_card = oracle_cards(client, queries, sample.cards, t_ms=t_ms)
        offline_merchant = oracle_merchants(client, queries, sample.merchants, t_ms=t_ms)
        events_count = count_events_final(client)
    finally:
        client.close()

    redis = Redis.from_url(redis_url_from_env(), decode_responses=True)
    try:
        online_card = await online_cards(redis, sample.cards, t_ms=t_ms)
        online_merchant = await online_merchants(redis, sample.merchants, t_ms=t_ms)
    finally:
        await redis.aclose()

    card_cmp = compare_entities("card", online_card, offline_card, queries.card_features)
    merchant_cmp = compare_entities(
        "merchant",
        online_merchant,
        offline_merchant,
        queries.merchant_features,
    )
    compare = merge_results(card_cmp, merchant_cmp)
    meta = {
        "sample": {
            "cards_requested": sample.cards_requested,
            "merchants_requested": sample.merchants_requested,
            "cards_sampled": len(sample.cards),
            "merchants_sampled": len(sample.merchants),
            "cards_available": sample.cards_available,
            "merchants_available": sample.merchants_available,
        },
        "events_final_count": events_count,
        "end_offsets": {str(k): v for k, v in sorted(slice_state.end_offsets.items())},
        "watermarks": {str(k): v for k, v in sorted(slice_state.watermarks.items())},
        "offline_committed": {str(k): v for k, v in sorted(slice_state.offline_committed.items())},
    }
    return compare, meta, sample


async def _amain(argv: list[str] | None = None) -> int:
    args = _parse_args(argv)
    now = datetime.now(UTC)
    out_dir = args.out_dir or _pack_dir(args.label, now)
    out_dir.mkdir(parents=True, exist_ok=True)

    config: dict[str, Any] = {
        "git_sha": _git_sha(),
        "seed": args.seed,
        "threshold": args.threshold,
        "hostname": platform.node(),
        "label": args.label,
        "started_at": now.isoformat(),
    }

    try:
        slice_state = await wait_frozen(timeout_s=args.timeout_s)
    except PreconditionsError as exc:
        config["validity"] = "INVALID"
        config["invalid_reason"] = str(exc)
        write_config(out_dir / "config.json", config)
        write_mismatches_csv(out_dir / "mismatches.csv", [])
        write_report(
            out_dir / "report.md",
            build_report(
                validity="INVALID",
                reason=str(exc),
                compare=None,
                threshold=args.threshold,
                config=config,
            ),
        )
        print(f"INVALID: {exc}", file=sys.stderr)
        return 2

    t_ms = args.t_ms if args.t_ms is not None else wall_now_ms()
    config["t_ms"] = t_ms
    config["t_iso"] = datetime.fromtimestamp(t_ms / 1000, UTC).isoformat()

    compare, meta, _sample = await _run_compare(
        t_ms=t_ms,
        seed=args.seed,
        cards=args.cards,
        merchants=args.merchants,
        slice_state=slice_state,
    )
    config.update(meta)
    reason = None
    if compare.k4 < args.threshold:
        reason = f"K4 {compare.k4:.6f} below threshold {args.threshold}"
    config["validity"] = "VALID"
    config["k4"] = compare.k4
    config["pair_rate"] = compare.pair_rate
    if reason:
        config["threshold_miss"] = reason

    write_config(out_dir / "config.json", config)
    write_mismatches_csv(out_dir / "mismatches.csv", compare.mismatches)
    write_report(
        out_dir / "report.md",
        build_report(
            validity="VALID",
            reason=reason,
            compare=compare,
            threshold=args.threshold,
            config=config,
        ),
    )
    print(f"wrote {out_dir} k4={compare.k4:.6f}", flush=True)
    return exit_code(validity="VALID", k4=compare.k4, threshold=args.threshold)


def main(argv: list[str] | None = None) -> int:
    return asyncio.run(_amain(argv))


if __name__ == "__main__":
    raise SystemExit(main())
