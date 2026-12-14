"""One-time genesis writer for V2-S4 observation with digest & Tiingo regime cross-checks.

Writes ``genesis.json`` to the private trusted-head GCS bucket with ``ifGenerationMatch=0``
so an existing genesis object is never overwritten. Fails closed on any digest mismatch,
non-next scheduled start date, source-vs-image code manifest mismatch, missing Tiingo
history, ambiguous hysteresis state, or month-end regime mismatch.
"""

from __future__ import annotations

import argparse
from collections.abc import Mapping, Sequence
from datetime import date, datetime, time, timedelta, timezone
import hashlib
from http.client import HTTPSConnection
import json
import math
import os
from pathlib import Path
import re
from urllib.parse import quote
from zoneinfo import ZoneInfo

from quant_platform_kit.risk.benchmark_dca_and_regime import (
    SmaHysteresisRegimeConfig,
    evaluate_sma_hysteresis_regime,
)
from quant_platform_kit.risk.v2_policy import load_v2_policy

from shadow.calendar_consumer import resolve_session
from shadow.v2_feeder import _completed_month_end_sessions, load_calendar_spec
from shadow.v2_lane import GENESIS_PREV
from shadow.v2_observation import code_manifest_digest

EXPECTED_POLICY_DIGEST = "ec700f85fdde8bd05b859a30d2e064a2f8f4aaab16a4cf0899e719b032794217"
EXPECTED_CALENDAR_DIGEST = "37861829891ef0efcc0c8a0eaf7103569d38606518003677e4c6dcf2a77a5f98"
_CONFIG_PATH = Path(__file__).resolve().parents[2] / "config/v2-s4-scheduler.json"
_SHA256_RE = re.compile(r"^[0-9a-f]{64}$")
_BUCKET_RE = re.compile(r"^[a-z0-9][a-z0-9._-]{1,220}[a-z0-9]$")
_MAX_TIINGO_BYTES = 4 * 1024 * 1024


def load_scheduler_config(path: Path = _CONFIG_PATH) -> dict:
    """Load the V2-S4 schedule window configuration."""
    return json.loads(path.read_text(encoding="utf-8"))


def verify_pinned_digests(*, policy_digest: str, calendar_digest: str) -> None:
    """Fail closed unless policy and calendar digests match the frozen V2-S4 values."""
    if policy_digest != EXPECTED_POLICY_DIGEST:
        raise ValueError(
            f"policy digest mismatch: got {policy_digest!r}, expected {EXPECTED_POLICY_DIGEST!r}"
        )
    if calendar_digest != EXPECTED_CALENDAR_DIGEST:
        raise ValueError(
            f"calendar digest mismatch: got {calendar_digest!r}, expected {EXPECTED_CALENDAR_DIGEST!r}"
        )


def verify_code_manifest_match(*, source_code_digest: str, image_code_digest: str) -> None:
    """Require exact equality between the reviewed source tree digest and the in-image digest."""
    if not _SHA256_RE.fullmatch(source_code_digest):
        raise ValueError("source_code_digest must be a 64-character lowercase hex SHA-256")
    if not _SHA256_RE.fullmatch(image_code_digest):
        raise ValueError("image_code_digest must be a 64-character lowercase hex SHA-256")
    if source_code_digest != image_code_digest:
        raise ValueError(
            f"code_manifest_digest mismatch: source={source_code_digest!r} != image={image_code_digest!r}"
        )


def resolve_next_scheduled_session(
    calendar: Mapping,
    *,
    now: datetime | None = None,
    config: Mapping | None = None,
) -> str:
    """Return the first XNYS session whose on-time scheduler trigger has not yet passed in NY time."""
    cfg = dict(config) if config is not None else load_scheduler_config()
    tz = ZoneInfo(str(cfg["timezone"]))
    moment_utc = now if now is not None else datetime.now(timezone.utc)
    if moment_utc.tzinfo is None:
        raise ValueError("now must be timezone-aware")
    moment_et = moment_utc.astimezone(tz)
    cursor = moment_et.date()
    for _ in range(31):
        day_str = cursor.isoformat()
        session = resolve_session("XNYS", day_str, spec=calendar)
        state = session["session_state"]
        if state == "unknown":
            raise ValueError(f"calendar coverage missing at {day_str!r}")
        if session["is_trading_day"] and state in ("regular", "half_day") and not session["blocks_eligibility"]:
            window_start = time.fromisoformat(str(cfg[state][0]))
            trigger_et = datetime.combine(cursor, window_start, tz)
            if moment_et < trigger_et:
                return day_str
        cursor += timedelta(days=1)
    raise ValueError("unable to resolve next scheduled XNYS session within 31 days")


def validate_genesis_start(
    start: str,
    calendar: Mapping,
    *,
    now: datetime | None = None,
    config: Mapping | None = None,
) -> str:
    """Reject any start date that is not the exact next XNYS session the scheduler will run."""
    parsed = date.fromisoformat(start).isoformat()
    if parsed != start:
        raise ValueError(f"start must be canonical YYYY-MM-DD, got {start!r}")
    expected = resolve_next_scheduled_session(calendar, now=now, config=config)
    if start != expected:
        raise ValueError(
            f"genesis start {start!r} must equal the next scheduled XNYS session {expected!r} (America/New_York)"
        )
    return start


def resolve_last_completed_month_end(start: str, calendar: Mapping) -> str:
    """Return the last XNYS trading day of the calendar month strictly preceding ``start``."""
    start_day = date.fromisoformat(start)
    start_session = resolve_session("XNYS", start_day.isoformat(), spec=calendar)
    if start_session["session_state"] == "unknown" or not start_session["is_trading_day"]:
        raise ValueError(f"genesis start {start!r} is not an eligible XNYS trading day")
    cursor = start_day.replace(day=1) - timedelta(days=1)
    for _ in range(16):
        candidate = cursor.isoformat()
        session = resolve_session("XNYS", candidate, spec=calendar)
        if session["session_state"] == "unknown":
            raise ValueError(f"calendar coverage missing at {candidate!r}")
        if session["is_trading_day"]:
            return candidate
        cursor -= timedelta(days=1)
    raise ValueError(f"unable to resolve prior month-end XNYS session before {start!r}")


def parse_tiingo_spy_adj_closes(raw: bytes, *, as_of_date: str) -> list[tuple[str, float]]:
    """Parse Tiingo daily JSON and validate sorted positive ``adjClose`` series ending at ``as_of_date``."""
    if not raw or len(raw) > _MAX_TIINGO_BYTES:
        raise ValueError("Tiingo response empty or exceeds size bound")
    rows = json.loads(raw.decode("utf-8"))
    if not isinstance(rows, list) or not rows:
        raise ValueError("Tiingo SPY response must be a non-empty JSON list")
    series: list[tuple[str, float]] = []
    prev_day = ""
    for row in rows:
        if not isinstance(row, dict):
            raise ValueError("Tiingo row must be a JSON object")
        raw_date = str(row.get("date") or "")[:10]
        if not raw_date:
            raise ValueError("Tiingo row missing date")
        date.fromisoformat(raw_date)
        if raw_date > as_of_date:
            continue
        if prev_day and raw_date <= prev_day:
            raise ValueError(f"Tiingo SPY dates not strictly increasing at {raw_date!r}")
        raw_px = row.get("adjClose")
        if isinstance(raw_px, bool) or not isinstance(raw_px, (int, float)):
            raise ValueError(f"invalid adjClose at {raw_date!r}")
        px = float(raw_px)
        if not math.isfinite(px) or px <= 0.0:
            raise ValueError(f"non-positive adjClose at {raw_date!r}")
        series.append((raw_date, px))
        prev_day = raw_date
    if not series or series[-1][0] != as_of_date:
        last_seen = series[-1][0] if series else "none"
        raise ValueError(f"Tiingo SPY series missing prior month-end session {as_of_date!r} (last={last_seen!r})")
    return series


def fetch_tiingo_spy_raw(
    *,
    start_date: str,
    end_date: str,
    api_key: str,
    connection_factory=HTTPSConnection,
) -> bytes:
    """Fetch read-only Tiingo daily SPY prices for ``[start_date, end_date]``."""
    if not api_key or not api_key.strip():
        raise ValueError("TIINGO_API_KEY is required")
    path = f"/tiingo/daily/SPY/prices?startDate={quote(start_date)}&endDate={quote(end_date)}&format=json"
    conn = connection_factory("api.tiingo.com", timeout=30)
    try:
        conn.request(
            "GET",
            path,
            headers={
                "Authorization": f"Token {api_key.strip()}",
                "Accept": "application/json",
                "User-Agent": "shadow-v2-s4-genesis/1.0",
            },
        )
        resp = conn.getresponse()
        body = resp.read(_MAX_TIINGO_BYTES + 1)
    finally:
        conn.close()
    if resp.status != 200:
        raise RuntimeError(f"Tiingo SPY fetch failed with HTTP {resp.status}")
    if len(body) > _MAX_TIINGO_BYTES:
        raise ValueError("Tiingo SPY response exceeded maximum allowed bytes")
    return body


def expected_calendar_sessions(calendar: Mapping, *, as_of_date: str) -> tuple[list[str], list[str]]:
    """Return ``(all_xnys_sessions, completed_xnys_month_ends)`` from calendar coverage start through ``as_of_date``."""
    rules = calendar.get("rules") if isinstance(calendar, Mapping) else None
    cov_start_raw = str((rules or {}).get("coverage_start_date") or "")
    if not cov_start_raw:
        raise ValueError("calendar spec missing rules.coverage_start_date")
    cov_start = date.fromisoformat(cov_start_raw)
    end_day = date.fromisoformat(as_of_date)
    if end_day < cov_start:
        raise ValueError(f"as_of_date {as_of_date!r} precedes calendar coverage start {cov_start_raw!r}")
    sessions: list[str] = []
    cursor = cov_start
    while cursor <= end_day:
        day_str = cursor.isoformat()
        info = resolve_session("XNYS", day_str, spec=calendar)
        if info["session_state"] == "unknown":
            raise ValueError(f"calendar coverage missing at {day_str!r}")
        if info["is_trading_day"] and not info["blocks_eligibility"]:
            sessions.append(day_str)
        cursor += timedelta(days=1)
    month_ends = list(_completed_month_end_sessions(as_of_date, calendar))
    return sessions, month_ends


def cross_check_prior_regime(
    *,
    series: Sequence[tuple[str, float]],
    calendar: Mapping,
    as_of_date: str,
    requested_risk_on: bool,
    sma_window: int = 200,
    hysteresis_band: float = 0.02,
) -> dict:
    """Advance frozen QPK hysteresis ONLY at pinned XNYS month-ends; refuse any missing session."""
    if type(requested_risk_on) is not bool:
        raise ValueError("requested_risk_on must be a bool")
    all_sessions, completed_month_ends = expected_calendar_sessions(calendar, as_of_date=as_of_date)
    if not completed_month_ends or completed_month_ends[-1] != as_of_date:
        raise ValueError(f"as_of_date {as_of_date!r} is not a completed XNYS month-end session")
    session_index = {d: i for i, d in enumerate(all_sessions)}
    evaluable_month_ends = [me for me in completed_month_ends if session_index.get(me, -1) + 1 >= sma_window]
    if not evaluable_month_ends:
        raise ValueError(f"insufficient XNYS calendar history before {as_of_date!r} for SMA{sma_window}")

    by_date: dict[str, float] = {}
    for raw_day, raw_px in series:
        if raw_day in by_date:
            raise ValueError(f"duplicate SPY observation for {raw_day!r}")
        by_date[raw_day] = float(raw_px)

    first_me_idx = session_index[evaluable_month_ends[0]]
    window_start_idx = first_me_idx - sma_window + 1
    required_sessions = all_sessions[window_start_idx:]
    month_end_set = set(evaluable_month_ends)
    for req_day in required_sessions:
        if req_day not in by_date:
            kind = "XNYS month-end session" if req_day in month_end_set else "required XNYS session"
            raise ValueError(f"missing {kind} {req_day!r} in Tiingo SPY series")

    ordered_closes = [by_date[d] for d in required_sessions]
    req_index = {d: i for i, d in enumerate(required_sessions)}
    month_end_lengths = [req_index[me] + 1 for me in evaluable_month_ends]

    cfg = SmaHysteresisRegimeConfig(sma_window=sma_window, hysteresis_band=hysteresis_band)
    final_decisions = {}
    for seed in (True, False):
        state = seed
        last_decision = None
        for me_day, length in zip(evaluable_month_ends, month_end_lengths, strict=True):
            decision = evaluate_sma_hysteresis_regime(
                closes=ordered_closes[:length],
                prior_risk_on=state,
                config=cfg,
            )
            if not decision.is_valid:
                raise ValueError(f"invalid regime decision at month-end {me_day}: {decision.reason_code}")
            state = decision.risk_on
            last_decision = decision
        final_decisions[seed] = last_decision
    dec_true = final_decisions[True]
    dec_false = final_decisions[False]
    if dec_true.risk_on != dec_false.risk_on:
        raise ValueError(
            "prior_regime_risk_on did not converge across month-end hysteresis seeds "
            f"(as_of={as_of_date}, close={dec_true.last_close:.2f}, sma={dec_true.sma_value:.2f})"
        )
    computed = dec_true.risk_on
    summary = {
        "as_of_month_end": as_of_date,
        "month_ends_evaluated": len(evaluable_month_ends),
        "observations": len(ordered_closes),
        "computed_risk_on": computed,
        "requested_risk_on": requested_risk_on,
        "last_close": round(float(dec_true.last_close), 4),
        "sma_value": round(float(dec_true.sma_value), 4),
        "lower_threshold": round(float(dec_true.lower_threshold), 4),
        "upper_threshold": round(float(dec_true.upper_threshold), 4),
        "reason_code": dec_true.reason_code,
    }
    if computed != requested_risk_on:
        raise ValueError(
            f"prior_regime_risk_on mismatch: requested={requested_risk_on} "
            f"but month-end QPK SMA{sma_window}±{hysteresis_band:.0%} computed {computed} "
            f"(as_of={as_of_date}, close={summary['last_close']}, sma={summary['sma_value']})"
        )
    return summary


def build_genesis_payload(
    *,
    start: str,
    prior_regime_risk_on: bool,
    image_digest: str,
    source_code_digest: str,
    image_code_digest: str,
    policy_digest: str,
    calendar_digest: str,
    calendar: Mapping,
    now: datetime | None = None,
    config: Mapping | None = None,
) -> dict:
    """Validate every digest, start window, and field, then construct canonical ``genesis.json``."""
    if type(prior_regime_risk_on) is not bool:
        raise ValueError("prior_regime_risk_on must be a bool")
    if not _SHA256_RE.fullmatch(image_digest):
        raise ValueError("image_digest must be a 64-character lowercase hex SHA-256")
    verify_code_manifest_match(source_code_digest=source_code_digest, image_code_digest=image_code_digest)
    verify_pinned_digests(policy_digest=policy_digest, calendar_digest=calendar_digest)
    validate_genesis_start(start, calendar, now=now, config=config)
    resolve_last_completed_month_end(start, calendar)
    return {
        "previous": GENESIS_PREV,
        "start": start,
        "prior_regime_risk_on": prior_regime_risk_on,
        "identity": {
            "image": image_digest,
            "code": source_code_digest,
            "calendar": calendar_digest,
            "policy": policy_digest,
        },
    }


def write_genesis_if_absent(
    *,
    head_bucket: str,
    payload: dict,
    access_token: str,
    connection_factory=HTTPSConnection,
) -> dict:
    """Write ``genesis.json`` using GCS ``ifGenerationMatch=0`` (create-only; never overwrites)."""
    if not _BUCKET_RE.fullmatch(head_bucket):
        raise ValueError("invalid head bucket name")
    if not access_token or not access_token.strip():
        raise ValueError("GCS access token is required")
    body = json.dumps(payload, sort_keys=True, separators=(",", ":")).encode("utf-8")
    path = f"/upload/storage/v1/b/{quote(head_bucket, safe='')}/o?uploadType=media&ifGenerationMatch=0&name=genesis.json"
    conn = connection_factory("storage.googleapis.com", timeout=30)
    try:
        conn.request(
            "POST",
            path,
            body=body,
            headers={
                "Authorization": f"Bearer {access_token.strip()}",
                "Content-Type": "application/json",
                "User-Agent": "shadow-v2-s4-genesis/1.0",
            },
        )
        resp = conn.getresponse()
        raw = resp.read(65536)
    finally:
        conn.close()
    if resp.status == 412:
        raise FileExistsError("genesis.json already exists in head bucket (ifGenerationMatch=0)")
    if resp.status != 200:
        raise RuntimeError(f"GCS genesis upload failed with HTTP {resp.status}")
    meta = json.loads(raw.decode("utf-8")) if raw else {}
    return {
        "written": True,
        "object": "genesis.json",
        "generation": str(meta.get("generation") or ""),
        "sha256": hashlib.sha256(body).hexdigest(),
    }


def _parse_bool(raw: str) -> bool:
    cleaned = raw.strip().lower()
    if cleaned == "true":
        return True
    if cleaned == "false":
        return False
    raise ValueError(f"expected 'true' or 'false', got {raw!r}")


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Verify and write V2-S4 genesis.json (create-only).")
    parser.add_argument("--start", required=True, help="Explicit next scheduled XNYS session date (YYYY-MM-DD)")
    parser.add_argument("--prior-regime-risk-on", required=True, help="Expected prior month-end regime ('true' or 'false')")
    parser.add_argument("--image-digest", required=True, help="64-hex container image SHA-256 digest")
    parser.add_argument("--image-code-digest", required=True, help="64-hex in-image code_manifest_digest")
    parser.add_argument("--head-bucket", required=True, help="Private GCS trusted-head bucket name")
    parser.add_argument("--dry-run", action="store_true", help="Verify everything without writing to GCS")
    args = parser.parse_args(argv)

    requested_risk_on = _parse_bool(args.prior_regime_risk_on)
    spec = load_v2_policy()
    spec.require_frozen()
    calendar = load_calendar_spec()
    verify_pinned_digests(policy_digest=spec.spec_digest, calendar_digest=calendar["spec_digest"])

    # Compute code_manifest_digest independently from the reviewed source tree at merged main
    # and require exact equality with the in-image value before writing genesis.
    source_code_digest = code_manifest_digest()
    verify_code_manifest_match(
        source_code_digest=source_code_digest,
        image_code_digest=args.image_code_digest,
    )

    validate_genesis_start(args.start, calendar)
    prior_month_end = resolve_last_completed_month_end(args.start, calendar)
    coverage_start = str(calendar["rules"]["coverage_start_date"])
    tiingo_raw = fetch_tiingo_spy_raw(
        start_date=coverage_start,
        end_date=prior_month_end,
        api_key=os.environ.get("TIINGO_API_KEY", ""),
    )
    series = parse_tiingo_spy_adj_closes(tiingo_raw, as_of_date=prior_month_end)
    regime_check = cross_check_prior_regime(
        series=series,
        calendar=calendar,
        as_of_date=prior_month_end,
        requested_risk_on=requested_risk_on,
        sma_window=spec.policy.sma_window,
        hysteresis_band=spec.policy.hysteresis_band,
    )
    payload = build_genesis_payload(
        start=args.start,
        prior_regime_risk_on=requested_risk_on,
        image_digest=args.image_digest,
        source_code_digest=source_code_digest,
        image_code_digest=args.image_code_digest,
        policy_digest=spec.spec_digest,
        calendar_digest=calendar["spec_digest"],
        calendar=calendar,
    )
    result = {
        "start": args.start,
        "prior_month_end": prior_month_end,
        "regime_cross_check": regime_check,
        "identity": payload["identity"],
        "dry_run": bool(args.dry_run),
    }
    if not args.dry_run:
        result["gcs"] = write_genesis_if_absent(
            head_bucket=args.head_bucket,
            payload=payload,
            access_token=os.environ.get("GCS_ACCESS_TOKEN", ""),
        )
    print(json.dumps(result, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
