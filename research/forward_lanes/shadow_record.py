#!/usr/bin/env python3
"""Forward shadow lane recorder (V3 round 2, prereg section 7). READ-ONLY research recorder: no orders, no broker, no funds path.

Subcommands
  init-t0   --lane-config lanes.json --code-hash <hash> --snapshot-hash <sha256> [--t0 YYYY-MM-DD]
            Writes t0-ledger.json ONCE (refuses to overwrite). The committed t0-ledger.json is frozen: never regenerate it.
  run       [--date YYYY-MM-DD] [--source yfinance|csv:<dir>] [--ledger-dir DIR]
            Backfill every missing session since T0 (flagged backfilled=true, point-in-time fields NA), then record --date (default today).
            Idempotent per (date, ticker); rows with fetch_failed=true are re-fetched by the next run. Exit code 1 if any fetch failed or returned nothing (errors are also written to errors.log), except a late ticker on its first day.
  record    Same as run for a single date, without backfill.
  tokenized-weekly / status / selftest   as before.
Outputs (append-only CSV, normally on branch data/forward-lanes): ledger/daily_<lane>.csv, ledger/tokenized_weekly.csv, ledger/errors.log
"""
import argparse
import csv
import hashlib
import json
import os
import sys
import datetime as dt
from zoneinfo import ZoneInfo

HERE = os.path.dirname(os.path.abspath(__file__))
T0F = os.path.join(HERE, "t0-ledger.json")
LEDGER = os.path.join(HERE, "ledger")
SESSIONS_E1 = 126
MARKET_TZ = ZoneInfo("America/New_York")
MARKET_CLOSE_CUTOFF = dt.time(16, 30)  # 30m after 16:00 ET regular US close


def default_session_date(now=None):
    """Latest completed US market calendar date in America/New_York."""
    now_utc = now if now is not None else dt.datetime.now(dt.timezone.utc)
    if now_utc.tzinfo is None:
        now_utc = now_utc.replace(tzinfo=dt.timezone.utc)
    now_et = now_utc.astimezone(MARKET_TZ)
    return now_et.date() - dt.timedelta(days=1) if now_et.time() < MARKET_CLOSE_CUTOFF else now_et.date()
# Yahoo publishes the finished UTC day of these tickers hours late. The next run backfills it and fails if it is still absent.
LATE_TICKERS = frozenset({"BTC-USD"})
# Fields that only exist at the moment of the session (never reconstructed after the fact).
POINT_IN_TIME = ("nav", "premium_discount_pct", "expense_ratio", "bid_ask_spread_proxy_close", "btc_spot_ref", "weekend_btc_move_vs_next_open_gap")

LANES = {  # lane -> tickers recorded, fields; 'NA' when the free source lacks a field (never imputed)
    "dbmf10": dict(tickers=["DBMF", "SHY", "SPY", "IEF"], fields=["close", "volume", "dividend_ex_amount", "nav", "premium_discount_pct"]),
    "rsst_gde": dict(tickers=["RSST", "GDE", "SPY", "DBMF", "GLD"], fields=["close", "volume", "dividend_ex_amount", "nav", "premium_discount_pct", "expense_ratio"]),
    "ibit_budget": dict(tickers=["IBIT", "BTC-USD"], fields=["close", "volume", "bid_ask_spread_proxy_close", "btc_spot_ref", "weekend_btc_move_vs_next_open_gap"]),
}


def sha(path):
    with open(path, "rb") as fh: return hashlib.sha256(fh.read()).hexdigest()


def sessions_after(t0, n, cal):
    out = [d for d in cal if d >= t0]; return out[n] if len(out) > n else None


def us_calendar(start, end, holidays):
    d = start; out = []
    while d <= end:
        if d.weekday() < 5 and d.isoformat() not in holidays: out.append(d)
        d += dt.timedelta(days=1)
    return out


def session_calendar(start, end, holidays):
    """Real XNYS calendar when pandas_market_calendars is installed, else weekdays minus the holiday list in lanes.json."""
    try:
        import pandas_market_calendars as pmc
    except ImportError:
        return us_calendar(start, end, holidays)
    return [d.date() for d in pmc.get_calendar("XNYS").valid_days(start_date=start.isoformat(), end_date=end.isoformat())]


def init_t0(a, t0f=None):
    t0f = t0f or T0F
    if os.path.exists(t0f): sys.exit("t0-ledger.json exists: T0 cannot be changed (section 7)")
    with open(a.lane_config) as fh: cfg = json.load(fh)
    t0 = dt.date.fromisoformat(a.t0) if a.t0 else dt.date.today()
    cal = us_calendar(t0, t0 + dt.timedelta(days=int(365 * 3.2)), set(cfg.get("us_market_holidays", [])))
    ev = [sessions_after(t0, SESSIONS_E1 * k, cal) for k in range(1, 7)]
    rec = dict(t0=t0.isoformat(), data_snapshot_sha256=a.snapshot_hash, code_hash=a.code_hash, lane_config_sha256=sha(a.lane_config),
               evaluation_dates_E1_then_every_126_sessions=[d.isoformat() for d in ev if d], day_1000_checkpoint_session=1000,
               tolerances=dict(max_dd_worse_than_v2_pp=0.5, growth_lag_pp_per_year=1.0, record_completeness=0.98, tracking_difference_tolerance="written into lanes.json at T0"),
               created_utc=dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds"),
               note="Frozen. No evaluation date is moved to wait for a better result or for coverage. Promotion is an Owner decision in the console; this script never promotes.")
    with open(t0f, "w") as fh: json.dump(rec, fh, indent=1)
    print("T0 ledger written:", rec["t0"], rec["evaluation_dates_E1_then_every_126_sessions"][:2])


def fetch_yf(ticker, day, backfill=False):
    """One session of data. backfill=True returns only fields that can be fetched after the fact (close, volume, dividend)."""
    import yfinance as yf
    tk = yf.Ticker(ticker)
    d = tk.history(start=day.isoformat(), end=(day + dt.timedelta(days=1)).isoformat(), auto_adjust=False, actions=True)
    if len(d) == 0: return None
    r = d.iloc[0]; close = float(r["Close"])
    row = dict(close=close, volume=float(r["Volume"]), dividend_ex_amount=float(r.get("Dividends", 0.0)))
    if backfill: return row  # point-in-time fields stay NA
    info = {}
    try: info = tk.info or {}
    except Exception: pass
    nav = info.get("navPrice")
    row.update(nav=nav if nav else "NA", premium_discount_pct=(100 * (close / nav - 1)) if nav else "NA", expense_ratio=info.get("netExpenseRatio", "NA"),
               bid_ask_spread_proxy_close=((info.get("ask", 0) - info.get("bid", 0)) / close * 100 if info.get("ask") and info.get("bid") else "NA"),
               btc_spot_ref=close if ticker == "BTC-USD" else "NA", weekend_btc_move_vs_next_open_gap="NA")
    return row


def fetch_csv(dirpath):
    def f(ticker, day, backfill=False):
        p = os.path.join(dirpath, f"{ticker}.csv")
        if not os.path.exists(p): return None
        with open(p) as fh:
            for row in csv.DictReader(fh):
                if row["date"] == day.isoformat(): return {k: (float(v) if v not in ("", "NA") else "NA") for k, v in row.items() if k != "date"}
        return None
    return f


def read_done(path):
    if not os.path.exists(path): return set()
    with open(path) as fh: return {(r["date"], r["ticker"]) for r in csv.DictReader(fh) if r.get("fetch_failed") != "true"}


def read_seen(path):
    """All (date, ticker) keys present, including failed-fetch rows (a retry must not append a second failed row)."""
    if not os.path.exists(path): return set()
    with open(path) as fh: return {(r["date"], r["ticker"]) for r in csv.DictReader(fh)}


def missing_sessions(cal, done_by_lane):
    """Sessions (ascending) with at least one lane/ticker row absent from the ledger."""
    out = []
    for d in cal:
        iso = d.isoformat()
        if any((iso, t) not in done_by_lane[lane] for lane, spec in LANES.items() for t in spec["tickers"]): out.append(d)
    return out


def log_error(ledger, msg):
    with open(os.path.join(ledger, "errors.log"), "a") as fh: fh.write(msg + "\n")


def fetch_logged(fetch, ticker, day, backfilled, ledger, lane):
    """Return (row or None, late). Every missing row is logged. Late means empty, without an error, on a late ticker's first day."""
    try: row = fetch(ticker, day, backfilled)
    except Exception as e: log_error(ledger, f"{day} {lane} {ticker} {type(e).__name__}"); return None, False
    late = row is None and ticker in LATE_TICKERS and not backfilled
    if row is None: log_error(ledger, f"{day} {lane} {ticker} " + ("not published yet" if late else "no data"))
    return row, late


def write_session(day, fetch, t0h, ledger, backfilled):
    """Append the missing (date, ticker) rows of one session to every lane CSV. Returns the number of failed fetches."""
    failures = 0
    for lane, spec in LANES.items():
        path = os.path.join(ledger, f"daily_{lane}.csv"); done = read_done(path); seen = read_seen(path); new = not os.path.exists(path)
        cols = ["date", "ticker"] + spec["fields"] + ["backfilled", "fetch_failed", "t0_ledger_hash", "recorded_utc"]
        with open(path, "a", newline="") as fh:
            w = csv.writer(fh)
            if new: w.writerow(cols)
            for t in spec["tickers"]:
                if (day.isoformat(), t) in done: continue
                row, late = fetch_logged(fetch, t, day, backfilled, ledger, lane)
                failed = row is None
                failures += failed and not late
                if failed and (day.isoformat(), t) in seen: continue  # earlier failed row already on record; retry failed again
                row = row or {}
                vals = ["NA" if (backfilled and k in POINT_IN_TIME) else row.get(k, "NA") for k in spec["fields"]]
                w.writerow([day.isoformat(), t] + vals + [str(backfilled).lower(), str(failed).lower(), t0h, dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds")])
    return failures


def run_sessions(t0, today, holidays, fetch, t0h, ledger, backfill=True, cal=None):
    """Backfill missing sessions in [T0, today) then record today. Returns total failed fetches."""
    os.makedirs(ledger, exist_ok=True)
    cal = cal if cal is not None else us_calendar(dt.date.fromisoformat(t0), today, holidays)
    done = {lane: read_done(os.path.join(ledger, f"daily_{lane}.csv")) for lane in LANES}
    days = [d for d in missing_sessions(cal, done) if backfill or d == today]
    failures = 0
    for d in days: failures += write_session(d, fetch, t0h, ledger, backfilled=(d != today))
    print("sessions written:", [d.isoformat() for d in days], "failures:", failures)
    return failures


def load_ctx(a):
    if not os.path.exists(T0F): sys.exit("no t0-ledger.json: the clock has not been started (needs Owner approval of T0)")
    with open(T0F) as fh: t0 = json.load(fh)
    day = dt.date.fromisoformat(a.date) if a.date else default_session_date()
    if day < dt.date.fromisoformat(t0["t0"]): sys.exit("date before T0")
    with open(os.path.join(HERE, "lanes.json")) as fh: holidays = set(json.load(fh).get("us_market_holidays", []))
    if sha(os.path.join(HERE, "lanes.json")) != t0["lane_config_sha256"]: sys.exit("lanes.json differs from the frozen lane_config_sha256")
    fetch = fetch_yf if a.source == "yfinance" else fetch_csv(a.source.split(":", 1)[1])
    return t0, day, holidays, fetch, sha(T0F)[:16], getattr(a, "ledger_dir", None) or LEDGER


def cmd_run(a):
    t0, day, holidays, fetch, t0h, ledger = load_ctx(a)
    cal = session_calendar(dt.date.fromisoformat(t0["t0"]), day, holidays)
    if day not in cal: print("not a session:", day); return 0
    failures = run_sessions(t0["t0"], day, holidays, fetch, t0h, ledger, backfill=(a.cmd == "run"), cal=cal)
    return 1 if failures else 0


def tokenized_weekly(a, ledger=None):
    ledger = ledger or LEDGER; os.makedirs(ledger, exist_ok=True); p = os.path.join(ledger, "tokenized_weekly.csv"); new = not os.path.exists(p)
    with open(a.lane_config) as fh: cfg = json.load(fh).get("tokenized", {})
    with open(p, "a", newline="") as fh:
        w = csv.writer(fh)
        if new: w.writerow(["week_ending", "token", "underlying", "token_price_ref", "underlying_us_close", "gap_pct", "spread", "issuer_custody_doc_change", "redemption_terms", "platform_incident", "note"])
        for tok in cfg.get("tokens", []):
            w.writerow([a.date or dt.date.today().isoformat(), tok.get("token"), tok.get("underlying"), "MANUAL", "MANUAL", "MANUAL", "MANUAL", "MANUAL", "MANUAL", "MANUAL", "research only: no shadow position, spot tokens only"])
    print("tokenized weekly rows appended (fields marked MANUAL are filled by the due-diligence memo)")


def status(a):
    if not os.path.exists(T0F): sys.exit("clock not started")
    with open(T0F) as fh: t0 = json.load(fh)
    with open(a.lane_config) as fh: cfg = json.load(fh)
    ledger = getattr(a, "ledger_dir", None) or LEDGER; today = dt.date.today()
    cal = session_calendar(dt.date.fromisoformat(t0["t0"]), today, set(cfg.get("us_market_holidays", [])))
    for lane in LANES:
        have = {d for d, _ in read_done(os.path.join(ledger, f"daily_{lane}.csv"))}
        print(lane, f"sessions since T0={len(cal)}", f"recorded={len(have)}", f"completeness={len(have)/max(len(cal),1):.3f}", "(needs >= 0.98)")
    print("next evaluation dates:", [d for d in t0["evaluation_dates_E1_then_every_126_sessions"] if d >= today.isoformat()][:2])


def selftest():
    import tempfile
    import types
    tmp = tempfile.mkdtemp(); t0f = os.path.join(tmp, "t0.json"); ledger = os.path.join(tmp, "ledger")
    cfgp = os.path.join(tmp, "lanes.json"); json.dump(dict(us_market_holidays=["2027-01-01"], tokenized=dict(tokens=[dict(token="TEST", underlying="TST")])), open(cfgp, "w"))
    init_t0(types.SimpleNamespace(lane_config=cfgp, code_hash="selftest", snapshot_hash="0" * 64, t0="2027-01-04"), t0f)
    try: init_t0(types.SimpleNamespace(lane_config=cfgp, code_hash="x", snapshot_hash="x", t0="2027-01-04"), t0f); raise SystemExit("overwrite allowed: FAIL")
    except SystemExit as e: assert "cannot be changed" in str(e)
    def fake(t, d, backfill=False):
        return dict(close=100.0, volume=1.0, dividend_ex_amount=0.0, nav=100.1, premium_discount_pct=-0.1, expense_ratio=0.0085, bid_ask_spread_proxy_close=0.02, btc_spot_ref=1.0, weekend_btc_move_vs_next_open_gap=0.0)
    day = dt.date(2027, 1, 5)
    for _ in range(2): assert run_sessions("2027-01-04", day, {"2027-01-01"}, fake, "h", ledger) == 0
    with open(os.path.join(ledger, "daily_dbmf10.csv")) as fh: rows = list(csv.DictReader(fh))
    assert len(rows) == 8, len(rows)   # 2 sessions x 4 tickers; idempotent: second call adds nothing
    assert {r["backfilled"] for r in rows if r["date"] == "2027-01-04"} == {"true"} and {r["backfilled"] for r in rows if r["date"] == "2027-01-05"} == {"false"}
    tokenized_weekly(types.SimpleNamespace(lane_config=cfgp, date="2027-01-08"), ledger)
    print("SELFTEST OK")


if __name__ == "__main__":
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter); sp = ap.add_subparsers(dest="cmd", required=True)
    p = sp.add_parser("init-t0"); p.add_argument("--lane-config", required=True); p.add_argument("--code-hash", required=True); p.add_argument("--snapshot-hash", required=True); p.add_argument("--t0")
    for name in ("run", "record"):
        p = sp.add_parser(name); p.add_argument("--date"); p.add_argument("--source", default="yfinance"); p.add_argument("--ledger-dir")
    p = sp.add_parser("tokenized-weekly"); p.add_argument("--lane-config", required=True); p.add_argument("--date")
    p = sp.add_parser("status"); p.add_argument("--lane-config", required=True); p.add_argument("--ledger-dir")
    sp.add_parser("selftest")
    a = ap.parse_args()
    if a.cmd in ("run", "record"): sys.exit(cmd_run(a))
    {"init-t0": init_t0, "tokenized-weekly": tokenized_weekly, "status": status}.get(a.cmd, lambda x: selftest())(a)
