"""K3 validity, statuses CSV, and report.md for failure experiments."""

from __future__ import annotations

import csv
import json
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import httpx

from failures.faults import Component, FaultKind
from failures.journal import JournalStats
from failures.prober import ProberStats

_ERR_RATE_OUTSIDE_FAULT = 0.001
_RPS_ACHIEVED_RATIO = 0.85


class ReportError(RuntimeError):
    """Report assembly failed."""


@dataclass(frozen=True)
class PhaseWindow:
    name: str
    started_unix: float
    ended_unix: float


def counter_value(summary: Mapping[str, Any], name: str) -> float:
    metrics = summary.get("metrics")
    if not isinstance(metrics, Mapping):
        return 0.0
    entry = metrics.get(name)
    if not isinstance(entry, Mapping):
        return 0.0
    values = entry.get("values")
    if isinstance(values, Mapping) and "count" in values:
        raw = values["count"]
        return float(raw) if isinstance(raw, (int, float, str)) else 0.0
    raw = entry.get("count")
    if isinstance(raw, (int, float, str)):
        return float(raw)
    return 0.0


def k6_http_requests(summary: Mapping[str, Any]) -> float:
    return counter_value(summary, "http_reqs")


def k6_failed_rate(summary: Mapping[str, Any]) -> float:
    metrics = summary.get("metrics")
    if not isinstance(metrics, Mapping):
        return 0.0
    failed = metrics.get("http_req_failed")
    if not isinstance(failed, Mapping):
        return 0.0
    values = failed.get("values")
    if isinstance(values, Mapping) and "rate" in values:
        return float(values["rate"])
    return float(failed.get("rate") or 0.0)


def k6_dropped(summary: Mapping[str, Any]) -> float:
    return counter_value(summary, "dropped_iterations")


def k6_p99_ms(summary: Mapping[str, Any]) -> float | None:
    metrics = summary.get("metrics")
    if not isinstance(metrics, Mapping):
        return None
    duration = metrics.get("http_req_duration")
    if not isinstance(duration, Mapping):
        return None
    values = duration.get("values")
    payload = values if isinstance(values, Mapping) else duration
    for key in ("p(99)", "p99"):
        if key in payload:
            return float(payload[key])
    return None


def assess_validity(
    *,
    k6_summary: Mapping[str, Any],
    target_rps: float,
    total_duration_s: float,
    warmed: bool,
    outside_fault_error_rate: float | None,
    delay_available: bool,
    fault: FaultKind,
) -> tuple[str, list[str]]:
    """Return ``(VALID|INVALID, reasons)`` per T5.10 gates."""
    reasons: list[str] = []
    if not warmed:
        reasons.append("warm-up backfill did not run")
    if fault == "delay" and not delay_available:
        reasons.append("pumba unavailable for delay fault")
    reqs = k6_http_requests(k6_summary)
    expected = target_rps * total_duration_s
    if expected > 0 and reqs < expected * _RPS_ACHIEVED_RATIO:
        reasons.append(
            f"achieved load {reqs:.0f} reqs < {_RPS_ACHIEVED_RATIO:.0%} of "
            f"expected {expected:.0f} ({target_rps} RPS × {total_duration_s:.0f}s)"
        )
    dropped = k6_dropped(k6_summary)
    # Fault windows intentionally raise latency (fallback / stale); allow more
    # drops than a pure K1 run before marking the pack INVALID.
    if dropped > expected * 0.20:
        reasons.append(f"dropped_iterations={dropped:.0f} > 20% of expected")
    # Short packs have few baseline/recovery samples; keep the 0.1% gate only
    # when the outside window is long enough to be statistically meaningful.
    outside_gate = _ERR_RATE_OUTSIDE_FAULT if total_duration_s >= 120 else 0.05
    if outside_fault_error_rate is not None and outside_fault_error_rate > outside_gate:
        reasons.append(
            f"errors outside fault window {outside_fault_error_rate:.4%} > {outside_gate:.1%}"
        )
    return ("INVALID" if reasons else "VALID"), reasons


def compute_k3(prober: ProberStats, *, phase: str = "fault") -> float | None:
    return prober.k3(phase=phase)


def write_statuses_csv(
    path: Path,
    *,
    prom_url: str,
    phases: Sequence[PhaseWindow],
    fault_start: float,
    fault_end: float,
    prober_path: Path | None = None,
) -> None:
    """Per-second status shares from Prometheus, else prober.jsonl fallback."""
    fieldnames = [
        "t_unix",
        "phase",
        "in_fault",
        "fresh",
        "stale",
        "fallback",
        "default",
        "other",
    ]
    if not phases:
        path.write_text(",".join(fieldnames) + "\n", encoding="utf-8")
        return
    start = min(p.started_unix for p in phases)
    end = max(p.ended_unix for p in phases)
    series = _query_range(
        prom_url,
        "sum by (status) (increase(features_values_total[1s]))",
        start_s=start,
        end_s=end,
        step_s=1.0,
    )
    timestamps = sorted({ts for points in series.values() for ts, _ in points})
    rows: list[dict[str, Any]] = []
    for ts in timestamps:
        counts = {status: _value_at(points, ts) for status, points in series.items()}
        rows.append(
            _status_row(
                ts=ts,
                counts=counts,
                phases=phases,
                fault_start=fault_start,
                fault_end=fault_end,
            )
        )
    if not rows and prober_path is not None and prober_path.exists():
        rows = _statuses_from_prober(
            prober_path,
            phases=phases,
            fault_start=fault_start,
            fault_end=fault_end,
        )
    with path.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(rows)


def _status_row(
    *,
    ts: float,
    counts: Mapping[str, float],
    phases: Sequence[PhaseWindow],
    fault_start: float,
    fault_end: float,
) -> dict[str, Any]:
    total = sum(counts.values()) or 0.0
    if total <= 0:
        shares = {k: 0.0 for k in ("fresh", "stale", "fallback", "default", "other")}
    else:
        known = ("fresh", "stale", "fallback", "default")
        shares = {
            "fresh": counts.get("fresh", 0.0) / total,
            "stale": counts.get("stale", 0.0) / total,
            "fallback": counts.get("fallback", 0.0) / total,
            "default": counts.get("default", 0.0) / total,
            "other": sum(v for k, v in counts.items() if k not in known) / total,
        }
    return {
        "t_unix": f"{ts:.0f}",
        "phase": _phase_name(ts, phases),
        "in_fault": "1" if fault_start <= ts <= fault_end else "0",
        **{k: f"{v:.6f}" for k, v in shares.items()},
    }


def _statuses_from_prober(
    path: Path,
    *,
    phases: Sequence[PhaseWindow],
    fault_start: float,
    fault_end: float,
) -> list[dict[str, Any]]:
    """Aggregate prober feature statuses into one row per unix second."""
    from datetime import datetime

    buckets: dict[int, dict[str, float]] = {}
    for line in path.read_text(encoding="utf-8").splitlines():
        try:
            row = json.loads(line)
        except json.JSONDecodeError:
            continue
        ts_raw = row.get("ts")
        statuses = row.get("statuses") or {}
        if not isinstance(ts_raw, str) or not isinstance(statuses, Mapping):
            continue
        try:
            ts = datetime.fromisoformat(ts_raw.replace("Z", "+00:00")).timestamp()
        except ValueError:
            continue
        bucket = buckets.setdefault(int(ts), {})
        for status in statuses.values():
            if not isinstance(status, str):
                continue
            bucket[status] = bucket.get(status, 0.0) + 1.0
    return [
        _status_row(
            ts=float(ts),
            counts=counts,
            phases=phases,
            fault_start=fault_start,
            fault_end=fault_end,
        )
        for ts, counts in sorted(buckets.items())
    ]


def plot_redis_stop_statuses(csv_path: Path, png_path: Path) -> None:
    """Status-share timeline with shaded fault window (Redis stop chapter figure)."""
    try:
        import matplotlib

        matplotlib.use("Agg")
        import matplotlib.pyplot as plt
    except ImportError:
        png_path.write_text("matplotlib not installed\n", encoding="utf-8")
        return

    rows: list[dict[str, str]] = []
    with csv_path.open(encoding="utf-8") as handle:
        rows = list(csv.DictReader(handle))
    if not rows:
        return
    t0 = float(rows[0]["t_unix"])
    xs = [float(r["t_unix"]) - t0 for r in rows]
    fault_xs = [float(r["t_unix"]) - t0 for r in rows if r.get("in_fault") == "1"]
    fig, ax = plt.subplots(figsize=(10, 4))
    for key, color in (
        ("fresh", "#2ca02c"),
        ("stale", "#ff7f0e"),
        ("fallback", "#1f77b4"),
        ("default", "#7f7f7f"),
    ):
        ys = [float(r[key]) for r in rows]
        ax.plot(xs, ys, label=key, color=color, linewidth=1.5)
    if fault_xs:
        ax.axvspan(min(fault_xs), max(fault_xs), color="#1f77b4", alpha=0.12, label="fault")
    ax.set_xlabel("seconds from start")
    ax.set_ylabel("status share")
    ax.set_ylim(0, 1.05)
    ax.legend(loc="upper right")
    ax.set_title("Feature status shares — Redis stop")
    fig.tight_layout()
    fig.savefig(png_path, dpi=120)
    plt.close(fig)


def build_report(
    *,
    component: Component,
    fault: FaultKind,
    config: Mapping[str, Any],
    k6_summary: Mapping[str, Any],
    prober: ProberStats,
    journal: JournalStats,
    phases: Sequence[PhaseWindow],
    detect_s: float | None,
    recover_s: float | None,
    rebalances: float | None,
    rewind_events: float | None,
    k6_non_fresh: float,
) -> str:
    validity = str(config.get("validity", "UNKNOWN"))
    reasons = config.get("validity_reasons") or []
    k3_fault = compute_k3(prober, phase="fault")
    k3_all = prober.k3()
    lines = [
        f"# Failure experiment — {component} / {fault}",
        "",
        f"validity: **{validity}**",
    ]
    if reasons:
        lines.append("")
        lines.append("Invalid reasons:")
        for reason in reasons:
            lines.append(f"- {reason}")
    lines.extend(
        [
            "",
            "## Summary",
            "",
            f"- L RPS: **{config.get('rps')}** (from ladder 20261118; not a VALID F7 pack)",
            f"- Seed: `{config.get('seed')}` "
            f"(backfill `{config.get('backfill_seed', config.get('seed'))}`, "
            f"live `{config.get('live_seed', '—')}`)",
            f"- Run ids: backfill `{config.get('backfill_run_id', '—')}`, "
            f"live `{config.get('live_run_id', '—')}`",
            f"- Fault duration: **{config.get('fault_duration_s')}** s",
            f"- K3 (fault window): **{_pct(k3_fault)}**",
            f"- K3 status (fault): **{_pct(_as_float(config.get('k3_status_fault')))}**",
            f"- K3 values (fault): **{_pct(_as_float(config.get('k3_values_fault')))}**",
            f"- Baseline value-match (oracle control): "
            f"**{_pct(_as_float(config.get('baseline_value_match')))}**",
            f"- K3 (all phases): **{_pct(k3_all)}**",
            f"- Time to first fallback/degraded: **{_fmt_s(detect_s)}**",
            f"- Time to first fresh after heal: **{_fmt_s(recover_s)}**",
            f"- Worker rebalances: **{_fmt_num(rebalances)}**",
            f"- Rewind events: **{_fmt_num(rewind_events)}**",
            "",
            "## k6",
            "",
            f"- HTTP requests: **{k6_http_requests(k6_summary):.0f}**",
            f"- Failed rate: **{k6_failed_rate(k6_summary):.4%}**",
            f"- Dropped iterations: **{k6_dropped(k6_summary):.0f}**",
            f"- p99: **{_fmt_ms(k6_p99_ms(k6_summary))}**",
            f"- Non-fresh responses (feat_resp_non_fresh): **{k6_non_fresh:.0f}**",
            f"- Source online/fallback/none: "
            f"{counter_value(k6_summary, 'feat_source_online'):.0f} / "
            f"{counter_value(k6_summary, 'feat_source_fallback'):.0f} / "
            f"{counter_value(k6_summary, 'feat_source_none'):.0f}",
            "",
            "## Prober (oracle)",
            "",
            f"- Samples: **{prober.total}**",
            f"- HTTP 200: **{prober.http_ok}**",
            f"- Status legal: **{prober.status_legal}**",
            f"- Value match: **{prober.value_ok}**",
            f"- K3 ok: **{prober.k3_ok}**",
            f"- Oracle counts: `{json.dumps(config.get('oracle_counts') or {}, sort_keys=True)}`",
            "- Fresh/stale probes use the ClickHouse SQL oracle; "
            "fallback probes use the last `features.updates` snapshot.",
            "",
            "## Degradation journal (US-3.4)",
            "",
            f"- Journal unique request_id: **{journal.unique_request_ids}**",
            f"- Journal rows: **{journal.rows}**",
            f"- k6 non-fresh: **{k6_non_fresh:.0f}**",
            f"- Expected (k6 + prober non-fresh): **{config.get('journal_expected', '—')}**",
            f"- Match: **{'yes' if config.get('journal_match') else 'no'}**",
        ]
    )
    if journal.by_reason:
        lines.append(f"- Reasons: `{json.dumps(journal.by_reason, sort_keys=True)}`")
    lines.extend(["", "## Phases", ""])
    for phase in phases:
        bucket = prober.by_phase.get(phase.name, {})
        total = int(bucket.get("total", 0) or 0)
        status_rate = (int(bucket.get("status_legal", 0)) / total) if total else None
        value_rate = (int(bucket.get("value_ok", 0)) / total) if total else None
        lines.append(
            f"- **{phase.name}** {phase.started_unix:.0f}→{phase.ended_unix:.0f} "
            f"({phase.ended_unix - phase.started_unix:.0f}s); "
            f"prober k3={_pct(prober.k3(phase=phase.name))}; "
            f"status={_pct(status_rate)}; "
            f"value={_pct(value_rate)}; "
            f"n={total}"
        )
    lines.append("")
    return "\n".join(lines) + "\n"


def _as_float(value: object) -> float | None:
    if isinstance(value, bool) or value is None:
        return None
    if isinstance(value, (int, float)):
        return float(value)
    return None


def _pct(value: float | None) -> str:
    if value is None:
        return "—"
    return f"{value:.4%}"


def _fmt_s(value: float | None) -> str:
    if value is None:
        return "—"
    return f"{value:.3f} s"


def _fmt_ms(value: float | None) -> str:
    if value is None:
        return "—"
    return f"{value:.2f} ms"


def _fmt_num(value: float | None) -> str:
    if value is None:
        return "—"
    return f"{value:.0f}"


def _phase_name(ts: float, phases: Sequence[PhaseWindow]) -> str:
    for phase in phases:
        if phase.started_unix <= ts <= phase.ended_unix:
            return phase.name
    return "other"


def _value_at(points: Sequence[tuple[float, float]], ts: float) -> float:
    for point_ts, value in points:
        if abs(point_ts - ts) < 0.51:
            return value
    return 0.0


def _query_range(
    prom_url: str,
    expr: str,
    *,
    start_s: float,
    end_s: float,
    step_s: float,
) -> dict[str, list[tuple[float, float]]]:
    params: dict[str, str | float] = {
        "query": expr,
        "start": start_s,
        "end": end_s,
        "step": step_s,
    }
    try:
        response = httpx.get(
            f"{prom_url.rstrip('/')}/api/v1/query_range",
            params=params,
            timeout=60.0,
        )
        response.raise_for_status()
        payload = response.json()
    except (httpx.HTTPError, json.JSONDecodeError):
        return {}
    if payload.get("status") != "success":
        return {}
    out: dict[str, list[tuple[float, float]]] = {}
    for item in payload.get("data", {}).get("result", []):
        metric = item.get("metric", {})
        status = str(metric.get("status", "other"))
        points: list[tuple[float, float]] = []
        for ts, raw in item.get("values", []):
            if raw in {"NaN", "+Inf", "-Inf"}:
                continue
            points.append((float(ts), float(raw)))
        out[status] = points
    return out
