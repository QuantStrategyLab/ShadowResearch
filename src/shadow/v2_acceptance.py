"""Offline, read-only V2-S3 acceptance harness and 3 x 3 allocation verifier.
Everything runs in a temporary directory on synthetic Tiingo-format data. The
module never imports a CLK-01 runtime, never starts the clock, never places an
order, and never calls the network.
"""
from __future__ import annotations
import argparse
import ast
from collections.abc import Mapping, Sequence
from datetime import date, timedelta
from decimal import Decimal, ROUND_FLOOR
import json
import math
import os
import re
import subprocess
import sys
from pathlib import Path
import tempfile
from typing import Any
from quant_platform_kit.risk import capital_scaling, estimate_ibkr_commission_usd, load_v2_policy
from quant_platform_kit.risk.v2_policy import V2PolicySpec
from shadow.v2_backup import create_backup, restore_backup
from shadow.v2_feeder import (
    V2FeederError,
    append_v2_lane_record,
    derive_required_symbols,
    load_calendar_spec,
    replay_v2_lane,
    resolve_calendar_session,
    validate_chain_id,
)
from shadow.v2_lane import V2ShadowLane
REPORT_SCHEMA = "qsl.v2_s3_acceptance_report.v1"
MATRIX_SCHEMA = "qsl.v2_3x3_matrix.v1"
CHAIN_ID = "shadow-v2-drill"
RISK_TIERS = ("CAPITAL_PRESERVATION", "BALANCED_COMPOUNDING", "GROWTH_COMPOUNDING")
STARTING_NOTIONALS = (1500.0, 15000.0, 50000.0)
CASH_PROXY = "SHY"
FALLBACK_PROXY_RISK_ON = "QLD"
LAMBDA_STEPS = capital_scaling.LAMBDA_STEPS
FORBIDDEN_MODULES = ("shadow." + "cloudrun_job", "shadow." + "scheduler", "shadow." + "sizing", "shadow." + "ledger")
RUNTIME_FORBIDDEN_ORCHESTRATORS = ("shadow." + "cloudrun_job", "shadow." + "scheduler")
_ABS_PATH_RE = re.compile(r"(?:/(?:Users|home|private/var|var|tmp)/[^\s'\",;:\])}]+)")
BASE_PRICES = {"GLD": 240.0, "IEF": 95.0, "QLD": 110.0, "QQQ": 520.0, "SCHD": 28.0,
               "SHY": 82.0, "SPY": 600.0, "XLK": 230.0}
EPS = 1e-9
def _num(value: object, name: str, *, positive: bool = False) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ValueError(f"{name} must be a finite number")
    number = float(value)
    if not math.isfinite(number) or (positive and number <= 0.0):
        raise ValueError(f"{name} must be positive and finite" if positive else f"{name} must be finite")
    return number


def _r(value: float) -> float:
    return round(float(value), 10)


def _clean(raw: Mapping[str, float]) -> dict[str, float]:
    out: dict[str, float] = {}
    for symbol, weight in raw.items():
        if not isinstance(symbol, str) or not symbol or symbol != symbol.strip():
            raise ValueError("weight symbols must be non-empty strings")
        value = _num(weight, f"weight[{symbol}]")
        if value < 0.0:
            raise ValueError(f"weight[{symbol}] must be non-negative")
        if value > 0.0:
            out[symbol] = out.get(symbol, 0.0) + value
    return {symbol: out[symbol] for symbol in sorted(out) if out[symbol] > 1e-15}


def _nav_vector(value: object, name: str) -> tuple[list[float], list[bool]]:
    if value is None:
        return [float(item) for item in STARTING_NOTIONALS], [False] * len(STARTING_NOTIONALS)
    if isinstance(value, Mapping):
        out, overridden = [], []
        for notional in STARTING_NOTIONALS:
            matched = next(((True, item) for key, item in value.items()
                            if math.isclose(float(key), notional, rel_tol=0.0, abs_tol=1e-6)), (False, notional))
            overridden.append(matched[0])
            out.append(_num(matched[1], name, positive=True))
        if any(not any(math.isclose(float(key), item, rel_tol=0.0, abs_tol=1e-6)
                       for item in STARTING_NOTIONALS) for key in value):
            raise ValueError(f"{name} has an unknown notional key")
        return out, overridden
    if isinstance(value, (int, float)) and not isinstance(value, bool):
        return [_num(value, name, positive=True)] * len(STARTING_NOTIONALS), [True] * len(STARTING_NOTIONALS)
    if isinstance(value, Sequence) and not isinstance(value, (str, bytes)) and len(value) == len(STARTING_NOTIONALS):
        return [_num(item, name, positive=True) for item in value], [True] * len(STARTING_NOTIONALS)
    raise ValueError(f"{name} must be a mapping, scalar, or 3-item sequence")

def _allocate(nav: float, weights: Mapping[str, Decimal], prices: Mapping[str, float]) -> dict[str, Any]:
    quantities, invested, commission = {}, 0.0, 0.0
    nav_dec = Decimal(str(nav))
    for symbol in sorted(weights):
        raw = nav_dec * weights[symbol] / Decimal(str(prices[symbol]))
        shares = quantities[symbol] = int(raw.to_integral_value(rounding=ROUND_FLOOR))
        if shares:
            invested += shares * prices[symbol]
            commission += estimate_ibkr_commission_usd(shares, prices[symbol])
    actual = {symbol: quantities[symbol] * prices[symbol] / nav for symbol in weights}
    deviation = math.fsum(abs(actual[symbol] - float(weights[symbol])) for symbol in weights) * 100.0
    return {"quantities": quantities, "actual": {symbol: _r(actual[symbol]) for symbol in actual},
            "invested": _r(invested), "idle": _r(nav - invested), "commission": _r(commission),
            "deviation": _r(deviation)}


def _merge(base: Mapping[str, float], lambda_eff: Decimal) -> dict[str, Decimal]:
    merged: dict[str, Decimal] = {}
    for symbol, weight in base.items():
        val = lambda_eff * Decimal(str(weight))
        if val > 0:
            merged[symbol] = merged.get(symbol, Decimal("0")) + val
    cash_w = Decimal("1") - lambda_eff
    if cash_w > 0:
        merged[CASH_PROXY] = merged.get(CASH_PROXY, Decimal("0")) + cash_w
    return {symbol: merged[symbol] for symbol in sorted(merged) if merged[symbol] > Decimal("1e-15")}


def _fallback(spec: V2PolicySpec, lambda_eff: Decimal, risk_on: bool) -> dict[str, Decimal]:
    proxy = FALLBACK_PROXY_RISK_ON if risk_on else CASH_PROXY
    bucket_b = Decimal(str(spec.bucket_b_weight))
    merged: dict[str, Decimal] = {}
    for symbol, weight in (
        (proxy, lambda_eff * (Decimal("1") - bucket_b)),
        (spec.bucket_b_symbol, lambda_eff * bucket_b),
        (CASH_PROXY, Decimal("1") - lambda_eff),
    ):
        if weight > 0:
            merged[symbol] = merged.get(symbol, Decimal("0")) + weight
    return {symbol: merged[symbol] for symbol in sorted(merged) if merged[symbol] > Decimal("1e-15")}


def derive_v2_3x3_matrix(*, spec: V2PolicySpec, portfolio_weights: Mapping[str, float],
                         regime_risk_on: bool, prices_usd: Mapping[str, float],
                         cell_navs_usd: object | None = None, cell_nav_s_usd: object | None = None,
                         monthly_cashflow_usd: float = 300.0) -> dict[str, Any]:
    """Derive the 3 risk tiers x 3 notionals allocation matrix deterministically.

    ``portfolio_weights`` is the base V2 ``lambda=1.0`` combined A+B weight set.
    NAV overrides accept a partial notional-keyed mapping, a 3-item sequence, or
    a scalar. If only ``cell_navs_usd`` is overridden, ``monthly_cashflow_usd``
    derives the smoothed NAV; otherwise ``nav_s`` defaults to the starting
    notional so the boundary cell reproduces the spec's ``lambda_ref``.
    """
    if not isinstance(spec, V2PolicySpec):
        raise ValueError("spec must be a V2PolicySpec")
    spec.require_frozen()
    spec.require_clock_stopped()
    if not isinstance(regime_risk_on, bool):
        raise ValueError("regime_risk_on must be a boolean")
    cashflow = _num(monthly_cashflow_usd, "monthly_cashflow_usd")
    if cashflow < 0.0:
        raise ValueError("monthly_cashflow_usd must be non-negative")
    if not isinstance(portfolio_weights, Mapping) or not portfolio_weights:
        raise ValueError("portfolio_weights must be a non-empty mapping")
    if not isinstance(prices_usd, Mapping):
        raise ValueError("prices_usd must be a mapping")
    base = _clean(portfolio_weights)
    if not math.isclose(math.fsum(base.values()), 1.0, rel_tol=0.0, abs_tol=1e-9):
        raise ValueError("portfolio_weights must sum to 1.0")
    navs, nav_overridden = _nav_vector(cell_navs_usd, "cell_navs_usd")
    if cell_nav_s_usd is not None:
        nav_s_values, _ = _nav_vector(cell_nav_s_usd, "cell_nav_s_usd")
    else:
        nav_s_values = [nav + cashflow if flag else nav for nav, flag in zip(navs, nav_overridden)]
    required = set(base) | {CASH_PROXY, FALLBACK_PROXY_RISK_ON, spec.bucket_b_symbol}
    prices = {}
    for symbol in sorted(required):
        if symbol not in prices_usd:
            raise ValueError(f"prices_usd is missing {symbol}")
        prices[symbol] = _num(prices_usd[symbol], f"prices_usd[{symbol}]", positive=True)

    limit = float(spec.spec["whole_share_representability"]["max_deviation_pct_points"])
    cells = []
    for tier in RISK_TIERS:
        config, lambda_ref = spec.capital_scaling_config(tier), float(spec.spec["risk_tiers"][tier]["lambda_ref"])
        for notional, nav, nav_s in zip(STARTING_NOTIONALS, navs, nav_s_values):
            dd_eff = config.dd_eff(nav_s)
            selected = spec.lambda_curve.select(dd_eff)
            lambda_eff_dec = Decimal("0") if selected is None else Decimal(selected) / Decimal(LAMBDA_STEPS)
            lambda_eff = float(lambda_eff_dec)
            target = _merge(base, lambda_eff_dec)
            raw = _allocate(nav, target, prices)
            triggered = raw["deviation"] > limit + EPS
            fallback_target = _fallback(spec, lambda_eff_dec, regime_risk_on)
            fallback = _allocate(nav, fallback_target, prices)
            final, final_target = (fallback, fallback_target) if triggered else (raw, target)
            cells.append({
                "tier": tier, "notional_usd": notional, "nav_usd": _r(nav), "nav_s_usd": _r(nav_s),
                "nav_ref_usd": _r(config.nav_ref), "dd_eff": _r(dd_eff), "lambda_ref": _r(lambda_ref),
                "lambda_eff": _r(lambda_eff),
                "lambda_matches_ref": nav_s <= config.nav_ref + EPS
                and math.isclose(lambda_eff, lambda_ref, rel_tol=0.0, abs_tol=1e-12),
                "target_weights": {symbol: _r(float(value)) for symbol, value in target.items()},
                "quantities": raw["quantities"], "actual_weights": raw["actual"],
                "invested_usd": raw["invested"], "idle_cash_usd": raw["idle"],
                "commission_usd": raw["commission"], "raw_deviation_pp": raw["deviation"],
                "fallback_triggered": triggered,
                "fallback_target_weights": {symbol: _r(float(value)) for symbol, value in fallback_target.items()},
                "fallback_deviation_pp": fallback["deviation"],
                "final_quantities": dict(final["quantities"]),
                "final_allocation": {"quantities": final["quantities"], "cash_usd": final["idle"],
                                     "commission_usd": final["commission"]},
                "final_deviation_pp": final["deviation"],
            })
    fallback_cells = [cell for cell in cells if cell["fallback_triggered"]]
    summary = {
        "schema": MATRIX_SCHEMA, "cell_count": len(cells), "risk_tiers": list(RISK_TIERS),
        "notionals_usd": list(STARTING_NOTIONALS), "nav_ref_usd": _r(cells[0]["nav_ref_usd"]),
        "max_deviation_pct_points": limit,
        "nav_ref_boundary_matches_lambda_ref": all(
            cell["lambda_matches_ref"] for cell in cells if cell["nav_s_usd"] <= cell["nav_ref_usd"] + EPS),
        "lambda_ref_by_tier": {tier: _r(float(spec.spec["risk_tiers"][tier]["lambda_ref"])) for tier in RISK_TIERS},
        "fallback_cells": [f"{cell['tier']}@{int(cell['notional_usd'])}" for cell in fallback_cells],
        "fallback_count": len(fallback_cells),
        "max_raw_deviation_pp": max(cell["raw_deviation_pp"] for cell in cells),
        "max_final_deviation_pp": max(cell["final_deviation_pp"] for cell in cells),
        "all_final_within_limit": all(cell["final_deviation_pp"] <= limit + EPS for cell in cells),
        "monthly_cashflow_usd": _r(cashflow),
    }
    return {"schema": MATRIX_SCHEMA, "cells": cells, "summary": summary}


# ---------------------------------------------------------------------------
# Offline acceptance
# ---------------------------------------------------------------------------


def _calendar_sessions(calendar: Mapping[str, Any]) -> list[tuple[str, Mapping[str, Any]]]:
    rules = calendar["rules"]
    cursor, end = date.fromisoformat(str(rules["coverage_start_date"])), date.fromisoformat(str(rules["coverage_end_date"]))
    sessions = []
    while cursor <= end:
        try:
            sessions.append((cursor.isoformat(), resolve_calendar_session(cursor.isoformat(), calendar)))
        except V2FeederError:
            pass
        cursor += timedelta(days=1)
    return sessions


def _select_window(sessions: Sequence[tuple[str, Mapping[str, Any]]]) -> tuple[list[str], list[str], list[str]]:
    dates, by_date = [item[0] for item in sessions], dict(sessions)
    month_end = {current for index, current in enumerate(dates)
                 if index + 1 == len(dates) or current[:7] != dates[index + 1][:7]}
    for start in range(len(dates) - 21, -1, -1):
        window = dates[start:start + 20]
        early = [item for item in window if by_date[item].get("session_state") == "half_day"]
        ends = [item for item in window if item in month_end]
        if early and ends:
            return window, early, ends
    raise V2FeederError("no 20-session XNYS window with an early close and a month end")


def _synthetic_payloads(symbols: Sequence[str], sessions: Sequence[str], action_date: str) -> dict[str, bytes]:
    payloads = {}
    for symbol_index, symbol in enumerate(sorted(symbols)):
        base, rows = BASE_PRICES.get(symbol, 100.0 + 10.0 * symbol_index), []
        for index, session_date in enumerate(sessions):
            price = round(max(1.0, base * (1.0 + 0.00035 * index
                         + 0.018 * math.sin(index * 0.13 + symbol_index * 0.7)
                         + 0.007 * math.cos(index * 0.07 + symbol_index * 0.3))), 6)
            action = symbol == "QQQ" and session_date == action_date
            rows.append({"date": f"{session_date}T00:00:00.000Z", "open": price,
                         "high": round(price * 1.005, 6), "low": round(price * 0.995, 6),
                         "close": price, "volume": 1000000,
                         "adjClose": round(price * 0.997, 6), "divCash": 0.42 if action else 0.0,
                         "splitFactor": 2.0 if action else 1.0})
        payloads[symbol] = json.dumps(rows, separators=(",", ":")).encode("utf-8")
    return payloads


def _without_symbol(payloads: Mapping[str, bytes], symbol: str) -> dict[str, bytes]:
    if symbol not in payloads:
        raise AssertionError(f"missing fixture symbol: {symbol}")
    return {key: value for key, value in payloads.items() if key != symbol}


def _without_row(payloads: Mapping[str, bytes], symbol: str, session_date: str) -> dict[str, bytes]:
    rows = [row for row in json.loads(payloads[symbol].decode("utf-8")) if str(row["date"])[:10] != session_date]
    return {**payloads, symbol: json.dumps(rows, separators=(",", ":")).encode("utf-8")}


def _with_action(payloads: Mapping[str, bytes], symbol: str, session_date: str,
                 div_cash: float, split_factor: float) -> dict[str, bytes]:
    rows = json.loads(payloads[symbol].decode("utf-8"))
    for row in rows:
        if str(row["date"])[:10] == session_date:
            row["divCash"], row["splitFactor"] = div_cash, split_factor
            break
    else:
        raise AssertionError(f"fixture has no {symbol} row for {session_date}")
    return {**payloads, symbol: json.dumps(rows, separators=(",", ":")).encode("utf-8")}


def _snapshot(lane_dir: Path) -> tuple[bytes, bytes, tuple[str, ...]]:
    archive = lane_dir / "archive"
    return ((lane_dir / "head.json").read_bytes(), (lane_dir / "records.jsonl").read_bytes(),
            tuple(sorted(entry.name for entry in archive.iterdir())) if archive.is_dir() else ())


def _expect_failure(*, lane_dir: Path, signal_date: str, payloads: Mapping[str, bytes],
                    calendar: Mapping[str, Any], spec: V2PolicySpec, expected: str) -> str:
    before = _snapshot(lane_dir)
    try:
        append_v2_lane_record(lane_dir=lane_dir, signal_date=signal_date, chain_id=CHAIN_ID,
                              spec=spec, payloads=payloads, calendar_spec=calendar)
    except V2FeederError as exc:
        message = str(exc)
        if expected not in message:
            raise AssertionError(f"unexpected fail-closed reason: {message}") from exc
    else:
        raise AssertionError(f"append unexpectedly succeeded for {signal_date}")
    if _snapshot(lane_dir) != before:
        raise AssertionError("failed append mutated the lane")
    return message


def _clk_imports() -> list[str]:
    tree, found = ast.parse(Path(__file__).read_text(encoding="utf-8")), []
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            found.extend(alias.name for alias in node.names
                         if any(alias.name == bad or alias.name.startswith(bad + ".") for bad in FORBIDDEN_MODULES))
        elif isinstance(node, ast.ImportFrom):
            module = node.module or ""
            if any(module == bad or module.startswith(bad + ".") for bad in FORBIDDEN_MODULES):
                found.append(module)
            elif module == "shadow":
                found.extend(f"shadow.{alias.name}" for alias in node.names
                             if f"shadow.{alias.name}" in FORBIDDEN_MODULES)
    return sorted(set(found))


def _runtime_clk01_orchestrators() -> list[str]:
    src_dir = str(Path(__file__).resolve().parents[1])
    env = dict(os.environ)
    existing = env.get("PYTHONPATH", "")
    env["PYTHONPATH"] = f"{src_dir}{os.pathsep}{existing}" if existing else src_dir
    probe = (
        "import json, sys, shadow.v2_acceptance; "
        f"print(json.dumps(sorted(m for m in {RUNTIME_FORBIDDEN_ORCHESTRATORS!r} if m in sys.modules)))"
    )
    raw = subprocess.check_output([sys.executable, "-c", probe], env=env, text=True)
    return list(json.loads(raw.strip()))


def _sanitize_error(text: str) -> str:
    return _ABS_PATH_RE.sub("<redacted-path>", text)


def _run(checks: list[dict[str, Any]], check_id: str, title: str, action: Any) -> Any:
    try:
        detail = action()
    except Exception as exc:  # keep later checks reportable
        checks.append({"id": check_id, "name": title, "passed": False, "status": "FAILED",
                       "error": _sanitize_error(f"{type(exc).__name__}: {exc}")})
        return None
    checks.append({"id": check_id, "name": title, "passed": True, "status": "PASS", **dict(detail or {})})
    return detail


def _report(checks: Sequence[Mapping[str, Any]], spec: V2PolicySpec | None, window: Sequence[str],
            early: Sequence[str], month_ends: Sequence[str], matrix: Mapping[str, Any]) -> dict[str, Any]:
    return {
        "schema": REPORT_SCHEMA, "ok": len(checks) == 9 and all(bool(check.get("passed")) for check in checks),
        "spec_version": None if spec is None else spec.spec.get("spec_version"),
        "policy_id": None if spec is None else spec.policy.policy_id, "chain_id": CHAIN_ID,
        "sessions_verified": len(window), "early_close_sessions": list(early),
        "month_end_sessions": list(month_ends), "clock_started": False, "orders_placed": 0,
        "kelly_applied": False, "live": "OFF", "paper": "OFF", "checks": list(checks),
        "matrix_summary": dict(matrix),
    }


def run_v2_s3_acceptance(repo_root: str | Path | None = None) -> dict[str, Any]:
    """Run V2S3-01..V2S3-09 entirely offline and return a JSON-safe report."""
    specs_root = (Path(repo_root) if repo_root is not None else Path(__file__).resolve().parents[2]) / "specs"
    checks, matrix_summary = [], {}
    spec: V2PolicySpec | None = None
    calendar: dict[str, Any] | None = None
    window: list[str] = []
    early_closes: list[str] = []
    month_ends: list[str] = []

    with tempfile.TemporaryDirectory(prefix="v2-s3-acceptance-") as temporary:
        work, lane_dir = Path(temporary), Path(temporary) / "lane"

        def check_01() -> dict[str, Any]:
            nonlocal spec, calendar
            spec = load_v2_policy()
            spec.require_frozen()
            spec.require_clock_stopped()
            if spec.bucket_b_symbol != "SCHD":
                raise AssertionError(f"unexpected bucket_b: {spec.bucket_b_symbol}")
            calendar = load_calendar_spec([specs_root / "csa22-v1", specs_root / "csa22-v2"])
            return {"spec_version": spec.spec["spec_version"], "spec_status": spec.status,
                    "bucket_b": spec.bucket_b_symbol, "bucket_b_symbol": spec.bucket_b_symbol,
                    "clock_started": spec.clock_started}

        _run(checks, "V2S3-01", "Frozen V2-S0 spec verified", check_01)
        if spec is None or calendar is None:
            return _report(checks, spec, window, early_closes, month_ends, matrix_summary)

        sessions = _calendar_sessions(calendar)
        window, early_closes, month_ends = _select_window(sessions)
        symbols = derive_required_symbols(spec)
        action_date = window[min(10, len(window) - 1)]
        payloads = _synthetic_payloads(symbols, [item[0] for item in sessions], action_date)
        next_date = sessions[[item[0] for item in sessions].index(window[-1]) + 1][0]
        records: list[dict[str, Any]] = []

        def check_02() -> dict[str, Any]:
            nonlocal records
            for index, signal_date in enumerate(window):
                append_v2_lane_record(lane_dir=lane_dir, signal_date=signal_date, chain_id=CHAIN_ID,
                                      spec=spec, payloads=payloads, calendar_spec=calendar,
                                      prior_regime_risk_on=False if index == 0 else None,
                                      recorded_at_utc=f"{signal_date}T00:00:00Z")
            records = V2ShadowLane.open(lane_dir).replay()
            dates = [str(record["envelope"]["signal_date"]) for record in records]
            if len(records) != 20 or dates != window:
                raise AssertionError(f"record_count={len(records)} dates_match={dates == window}")
            for record in records:
                envelope = record["envelope"]
                if envelope["chain_id"] != CHAIN_ID or envelope["clock_started"] is not False \
                        or envelope["orders_placed"] != 0 or envelope["kelly_applied"] is not False:
                    raise AssertionError("chain/clock/order/kelly invariant violated")
            return {"record_count": len(records), "first_signal_date": dates[0],
                    "last_signal_date": dates[-1],
                    "strictly_increasing": all(left < right for left, right in zip(dates, dates[1:]))}

        _run(checks, "V2S3-02", "20 consecutive XNYS sessions appended", check_02)

        def check_03() -> dict[str, Any]:
            replay = replay_v2_lane(lane_dir, spec=spec, calendar_spec=calendar)
            if replay.get("bit_for_bit_match") is not True or replay.get("records") != 20 \
                    or replay.get("signal_dates") != window:
                raise AssertionError("replay did not return a 20-record bit-for-bit match")
            return {"record_count": replay["records"], "bit_for_bit_match": replay["bit_for_bit_match"]}

        _run(checks, "V2S3-03", "Full replay is bit-for-bit", check_03)

        def check_04() -> dict[str, Any]:
            missing_symbol = _expect_failure(lane_dir=lane_dir, signal_date=next_date,
                                             payloads=_without_symbol(payloads, "SHY"), calendar=calendar,
                                             spec=spec, expected="payload_symbols_missing")
            missing_row = _expect_failure(lane_dir=lane_dir, signal_date=next_date,
                                          payloads=_without_row(payloads, "SPY", next_date), calendar=calendar,
                                          spec=spec, expected="tiingo_session_missing")
            return {"signal_date": next_date, "missing_symbol_error": missing_symbol,
                    "missing_row_error": missing_row, "lane_unchanged": True}

        _run(checks, "V2S3-04", "Missing data fails closed with zero writes", check_04)

        def check_05() -> dict[str, Any]:
            half_day = resolve_calendar_session(early_closes[0], calendar)
            if half_day.get("session_state") != "half_day" or half_day.get("close_local") != "13:00":
                raise AssertionError("half-day session did not resolve to a 13:00 close")
            rejected = {}
            for rejected_date in ("2026-12-25", "2026-12-26"):
                try:
                    resolve_calendar_session(rejected_date, calendar)
                except V2FeederError as exc:
                    rejected[rejected_date] = str(exc)
                else:
                    raise AssertionError(f"{rejected_date} unexpectedly resolved as a session")
            return {"early_close": True, "early_close_sessions": list(early_closes),
                    "half_day_close_local": half_day["close_local"], "rejected": rejected}

        _run(checks, "V2S3-05", "Early close verified; holiday/weekend rejected", check_05)

        def check_06() -> dict[str, Any]:
            row = next(row for row in json.loads(payloads["QQQ"].decode("utf-8"))
                       if str(row["date"])[:10] == action_date)
            if not (float(row["divCash"]) > 0.0 and float(row["splitFactor"]) == 2.0):
                raise AssertionError("corporate-action fixture is not the expected control")
            if action_date not in window:
                raise AssertionError("corporate-action session is outside the window")
            split_error = _expect_failure(lane_dir=lane_dir, signal_date=next_date,
                                          payloads=_with_action(payloads, "QQQ", next_date, 0.0, 0.0),
                                          calendar=calendar, spec=spec,
                                          expected="tiingo_corporate_action_invalid")
            dividend_error = _expect_failure(lane_dir=lane_dir, signal_date=next_date,
                                             payloads=_with_action(payloads, "QQQ", next_date, -0.5, 1.0),
                                             calendar=calendar, spec=spec,
                                             expected="tiingo_corporate_action_invalid")
            return {"action_session": action_date, "div_cash": float(row["divCash"]),
                    "split_factor": float(row["splitFactor"]), "replayed_cleanly": True,
                    "invalid_split_error": split_error, "invalid_dividend_error": dividend_error,
                    "lane_unchanged": True}

        _run(checks, "V2S3-06", "Corporate actions replay; invalid actions fail closed", check_06)

        def check_07() -> dict[str, Any]:
            nonlocal matrix_summary
            if not records:
                raise AssertionError("no candidate record available for the matrix")
            candidate = records[-1]["payload"]
            base = {key: float(value) for key, value in candidate["target_weights"].items()}
            risk_on = bool(candidate["regime"]["risk_on"])
            prices = {symbol: BASE_PRICES.get(symbol, 100.0) for symbol in symbols}
            matrix = derive_v2_3x3_matrix(spec=spec, portfolio_weights=base,
                                          regime_risk_on=risk_on, prices_usd=prices)
            scaled = derive_v2_3x3_matrix(spec=spec, portfolio_weights=base, regime_risk_on=risk_on,
                                          prices_usd=prices, cell_navs_usd={50000.0: 150000.0},
                                          cell_nav_s_usd={50000.0: 150000.0})
            if matrix["summary"]["nav_ref_boundary_matches_lambda_ref"] is not True:
                raise AssertionError("default matrix nav_s <= nav_ref did not match lambda_ref")
            scaled_cells = [cell for cell in scaled["cells"] if cell["notional_usd"] == 50000.0]
            if len(scaled_cells) != len(RISK_TIERS) or not all(
                cell["lambda_eff"] < cell["lambda_ref"] for cell in scaled_cells
            ):
                raise AssertionError("150000 NAV did not scale lambda_eff below lambda_ref across all tiers")
            scaled_cell = scaled_cells[0]
            cells = matrix["cells"]
            if len(cells) != 9:
                raise AssertionError(f"matrix produced {len(cells)} cells")
            triggered = [cell for cell in cells if cell["notional_usd"] == 1500.0 and cell["fallback_triggered"]]
            if not triggered:
                raise AssertionError("1500 cells did not exercise the simplified fallback")
            if not all(cell["fallback_deviation_pp"] < cell["raw_deviation_pp"] for cell in triggered):
                raise AssertionError("fallback did not reduce whole-share deviation")
            if not all(cell["fallback_deviation_pp"] <= matrix["summary"]["max_deviation_pct_points"] + EPS
                       for cell in triggered):
                raise AssertionError("fallback allocation still exceeds the deviation limit")
            matrix_summary = {**matrix["summary"], "scaled_down_at_150000": True,
                              "scaled_150000_lambda_eff": scaled_cell["lambda_eff"],
                              "scaled_150000_lambda_ref": scaled_cell["lambda_ref"],
                              "scaled_150000_by_tier": {c["tier"]: c["lambda_eff"] for c in scaled_cells},
                              "small_notional_fallback_clean": True}
            return {"cell_count": len(cells),
                    "nav_ref_boundary_matches_lambda_ref": matrix["summary"]["nav_ref_boundary_matches_lambda_ref"],
                    "scaled_150000_lambda_eff": scaled_cell["lambda_eff"],
                    "scaled_150000_by_tier": {c["tier"]: c["lambda_eff"] for c in scaled_cells},
                    "small_notional_fallback_cells": len(triggered)}

        _run(checks, "V2S3-07", "3 x 3 derived allocation matrix verified", check_07)

        def check_08() -> dict[str, Any]:
            backup = create_backup(lane_dir, work / "lane-backup.zip")
            restored_dir = work / "lane-restored"
            restore = restore_backup(work / "lane-backup.zip", restored_dir)
            restored_records = V2ShadowLane.open(restored_dir).replay()
            if len(restored_records) != 20 or backup.get("record_count") != 20 or restore.get("record_count") != 20:
                raise AssertionError("backup/restore record count mismatch")
            bytes_match = (
                (restored_dir / "records.jsonl").read_bytes() == (lane_dir / "records.jsonl").read_bytes()
                and (restored_dir / "head.json").read_bytes() == (lane_dir / "head.json").read_bytes()
            )
            if not bytes_match:
                raise AssertionError("restored lane chain files differ from source")
            return {"record_count": len(restored_records), "bit_for_bit_match": bytes_match,
                    "backup_scope": "lane_chain_only"}

        _run(checks, "V2S3-08", "Backup and restore roundtrip", check_08)

        def check_09() -> dict[str, Any]:
            rejected = {}
            for chain_id in ("prod-sh2-v2", "drill-sh1-v1"):
                try:
                    validate_chain_id(chain_id)
                except V2FeederError as exc:
                    rejected[chain_id] = str(exc)
                else:
                    raise AssertionError(f"{chain_id} unexpectedly accepted")
            violations = _clk_imports()
            loaded_orchestrators = _runtime_clk01_orchestrators()
            if violations or loaded_orchestrators:
                raise AssertionError(
                    f"forbidden imports: direct={violations}, runtime_orchestrators={loaded_orchestrators}"
                )
            return {"rejected_chain_ids": sorted(rejected), "forbidden_imports": violations,
                    "runtime_clk01_orchestrators_loaded": loaded_orchestrators,
                    "scope": "direct_imports_and_runtime_orchestrators"}

        _run(checks, "V2S3-09", "Chain isolation and zero CLK-01 imports", check_09)

    return _report(checks, spec, window, early_closes, month_ends, matrix_summary)


def _canonical(report: Mapping[str, Any]) -> str:
    return json.dumps(report, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False)


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Run the offline V2-S3 acceptance harness")
    parser.add_argument("--output", help="optional path for the canonical JSON report")
    args = parser.parse_args(argv)
    report = run_v2_s3_acceptance()
    text = _canonical(report)
    print(text)
    if args.output:
        output = Path(args.output)
        output.parent.mkdir(parents=True, exist_ok=True)
        output.write_text(text + "\n", encoding="utf-8")
    return 0 if report["ok"] is True else 1


if __name__ == "__main__":
    raise SystemExit(main())


__all__ = ("CHAIN_ID", "MATRIX_SCHEMA", "REPORT_SCHEMA", "RISK_TIERS", "STARTING_NOTIONALS",
           "derive_v2_3x3_matrix", "main", "run_v2_s3_acceptance")
