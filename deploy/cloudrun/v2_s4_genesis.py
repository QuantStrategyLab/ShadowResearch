"""One-time genesis writer for V2-S4 observation with digest & Tiingo regime cross-checks.

Writes ``genesis.json`` to the private trusted-head GCS bucket with ``ifGenerationMatch=0``
so an existing genesis object is never overwritten. Fails closed on any digest mismatch,
non-trading start date, missing Tiingo history, ambiguous hysteresis state, or regime mismatch.
"""

from __future__ import annotations

import argparse
from collections.abc import Sequence
from datetime import date, timedelta
import hashlib
from http.client import HTTPSConnection
import json
import math
import os
import re
from urllib.parse import quote

from quant_platform_kit.risk.benchmark_dca_and_regime import (
    SmaHysteresisRegimeConfig,
    evaluate_sma_hysteresis_regime,
)
from quant_platform_kit.risk.v2_policy import load_v2_policy

from shadow.calendar_consumer import resolve_session
from shadow.v2_feeder import load_calendar_spec
from shadow.v2_lane import GENESIS_PREV

EXPECTED_POLICY_DIGEST = "ec700f85fdde8bd05b859a30d2e064a2f8f4aaab16a4cf0899e719b032794217"
EXPECTED_CALENDAR_DIGEST = "37861829891ef0efcc0c8a0eaf7103569d38606518003677e4c6dcf2a77a5f98"
_SHA256_RE = re.compile(r"^[0-9a-f]{64}$")
_BUCKET_RE = re.compile(r"^[a-z0-9][a-z0-9._-]{1,220}[a-z0-9]$")
_MAX_TIINGO_BYTES = 4 * 1024 * 1024
_WARMUP_CALENDAR_DAYS = 1100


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


def resolve_prior_trading_day(start: str, calendar: dict) -> str:
    """Validate ``start`` is an XNYS trading day and return the immediately preceding trading day."""
    start_day = date.fromisoformat(start)
    start_session = resolve_session("XNYS", start_day.isoformat(), spec=calendar)
    if start_session["session_state"] == "unknown" or not start_session["is_trading_day"]:
        raise ValueError(f"genesis start {start!r} is not an eligible XNYS trading day")
    for offset in range(1, 16):
        candidate = (start_day - timedelta(days=offset)).isoformat()
        session = resolve_session("XNYS", candidate, spec=calendar)
        if session["session_state"] == "unknown":
            raise ValueError(f"calendar coverage missing before {start!r} at {candidate!r}")
        if session["is_trading_day"]:
            return candidate
    raise ValueError(f"unable to resolve prior XNYS trading day before {start!r}")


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
        raise ValueError(f"Tiingo SPY series missing prior session {as_of_date!r} (last={last_seen!r})")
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


def cross_check_prior_regime(
    *,
    closes: Sequence[float],
    requested_risk_on: bool,
    sma_window: int = 200,
    hysteresis_band: float = 0.02,
) -> dict:
    """Walk frozen QPK ``evaluate_sma_hysteresis_regime`` from both seeds and verify convergence."""
    if type(requested_risk_on) is not bool:
        raise ValueError("requested_risk_on must be a bool")
    if len(closes) < sma_window:
        raise ValueError(f"insufficient SPY history: got {len(closes)}, need >= {sma_window}")
    cfg = SmaHysteresisRegimeConfig(sma_window=sma_window, hysteresis_band=hysteresis_band)
    final_decisions = {}
    for seed in (True, False):
        state = seed
        last_decision = None
        for idx in range(sma_window, len(closes) + 1):
            decision = evaluate_sma_hysteresis_regime(
                closes=closes[:idx],
                prior_risk_on=state,
                config=cfg,
            )
            if not decision.is_valid:
                raise ValueError(f"invalid regime decision during warmup: {decision.reason_code}")
            state = decision.risk_on
            last_decision = decision
        final_decisions[seed] = last_decision
    dec_true = final_decisions[True]
    dec_false = final_decisions[False]
    if dec_true.risk_on != dec_false.risk_on:
        raise ValueError(
            "prior_regime_risk_on did not converge across hysteresis seeds "
            f"(close={dec_true.last_close:.2f}, sma={dec_true.sma_value:.2f})"
        )
    computed = dec_true.risk_on
    summary = {
        "computed_risk_on": computed,
        "requested_risk_on": requested_risk_on,
        "observations": len(closes),
        "last_close": round(float(dec_true.last_close), 4),
        "sma_value": round(float(dec_true.sma_value), 4),
        "lower_threshold": round(float(dec_true.lower_threshold), 4),
        "upper_threshold": round(float(dec_true.upper_threshold), 4),
        "reason_code": dec_true.reason_code,
    }
    if computed != requested_risk_on:
        raise ValueError(
            f"prior_regime_risk_on mismatch: requested={requested_risk_on} "
            f"but frozen QPK SMA{sma_window}±{hysteresis_band:.0%} computed {computed} "
            f"(close={summary['last_close']}, sma={summary['sma_value']})"
        )
    return summary


def build_genesis_payload(
    *,
    start: str,
    prior_regime_risk_on: bool,
    image_digest: str,
    code_digest: str,
    policy_digest: str,
    calendar_digest: str,
    calendar: dict,
) -> dict:
    """Validate every digest and field and construct the canonical ``genesis.json`` document."""
    if type(prior_regime_risk_on) is not bool:
        raise ValueError("prior_regime_risk_on must be a bool")
    if not _SHA256_RE.fullmatch(image_digest):
        raise ValueError("image_digest must be a 64-character lowercase hex SHA-256")
    if not _SHA256_RE.fullmatch(code_digest):
        raise ValueError("code_digest must be a 64-character lowercase hex SHA-256")
    verify_pinned_digests(policy_digest=policy_digest, calendar_digest=calendar_digest)
    resolve_prior_trading_day(start, calendar)
    return {
        "previous": GENESIS_PREV,
        "start": start,
        "prior_regime_risk_on": prior_regime_risk_on,
        "identity": {
            "image": image_digest,
            "code": code_digest,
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
    parser.add_argument("--start", required=True, help="Genesis start session date (YYYY-MM-DD)")
    parser.add_argument("--prior-regime-risk-on", required=True, help="Expected prior regime ('true' or 'false')")
    parser.add_argument("--image-digest", required=True, help="64-hex container image SHA-256 digest")
    parser.add_argument("--code-digest", required=True, help="64-hex in-image code_manifest_digest")
    parser.add_argument("--head-bucket", required=True, help="Private GCS trusted-head bucket name")
    parser.add_argument("--dry-run", action="store_true", help="Verify everything without writing to GCS")
    args = parser.parse_args(argv)

    requested_risk_on = _parse_bool(args.prior_regime_risk_on)
    spec = load_v2_policy()
    spec.require_frozen()
    calendar = load_calendar_spec()
    verify_pinned_digests(policy_digest=spec.spec_digest, calendar_digest=calendar["spec_digest"])

    prior_day = resolve_prior_trading_day(args.start, calendar)
    warmup_start = (date.fromisoformat(prior_day) - timedelta(days=_WARMUP_CALENDAR_DAYS)).isoformat()
    tiingo_raw = fetch_tiingo_spy_raw(
        start_date=warmup_start,
        end_date=prior_day,
        api_key=os.environ.get("TIINGO_API_KEY", ""),
    )
    series = parse_tiingo_spy_adj_closes(tiingo_raw, as_of_date=prior_day)
    regime_check = cross_check_prior_regime(
        closes=[px for _, px in series],
        requested_risk_on=requested_risk_on,
        sma_window=spec.policy.sma_window,
        hysteresis_band=spec.policy.hysteresis_band,
    )
    payload = build_genesis_payload(
        start=args.start,
        prior_regime_risk_on=requested_risk_on,
        image_digest=args.image_digest,
        code_digest=args.code_digest,
        policy_digest=spec.spec_digest,
        calendar_digest=calendar["spec_digest"],
        calendar=calendar,
    )
    result = {
        "start": args.start,
        "prior_session_date": prior_day,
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
