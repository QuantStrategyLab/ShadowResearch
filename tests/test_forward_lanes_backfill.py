import csv
import datetime as dt
import importlib.util
import os
import tempfile
import unittest

_PATH = os.path.join(os.path.dirname(__file__), "..", "research", "forward_lanes", "shadow_record.py")
_spec = importlib.util.spec_from_file_location("shadow_record", _PATH)
sr = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(sr)

HOLIDAYS = {"2027-01-01"}
FULL = dict(close=10.0, volume=5.0, dividend_ex_amount=0.1, nav=10.1, premium_discount_pct=-1.0, expense_ratio=0.01,
            bid_ask_spread_proxy_close=0.02, btc_spot_ref=10.0, weekend_btc_move_vs_next_open_gap=0.0)


def fetch_ok(ticker, day, backfill=False):
    if backfill:
        return {k: FULL[k] for k in ("close", "volume", "dividend_ex_amount")}
    return dict(FULL)


def rows(ledger, lane="dbmf10"):
    with open(os.path.join(ledger, f"daily_{lane}.csv")) as fh:
        return list(csv.DictReader(fh))


class BackfillTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.ledger = os.path.join(self.tmp.name, "ledger")

    def run_to(self, today, fetch=fetch_ok, t0="2027-01-04"):
        return sr.run_sessions(t0, dt.date.fromisoformat(today), HOLIDAYS, fetch, "h", self.ledger)

    def test_missing_sessions_found_and_flagged(self):
        self.assertEqual(self.run_to("2027-01-06"), 0)
        r = rows(self.ledger)
        self.assertEqual(sorted({x["date"] for x in r}), ["2027-01-04", "2027-01-05", "2027-01-06"])
        flags = {x["date"]: x["backfilled"] for x in r}
        self.assertEqual(flags, {"2027-01-04": "true", "2027-01-05": "true", "2027-01-06": "false"})

    def test_backfill_keeps_point_in_time_fields_na(self):
        self.run_to("2027-01-05")
        old, today = rows(self.ledger)[0], rows(self.ledger)[-1]
        self.assertEqual(old["date"], "2027-01-04")
        self.assertEqual((old["close"], old["nav"], old["premium_discount_pct"]), ("10.0", "NA", "NA"))
        self.assertEqual(today["nav"], "10.1")
        ib = rows(self.ledger, "ibit_budget")[0]
        self.assertEqual((ib["btc_spot_ref"], ib["bid_ask_spread_proxy_close"]), ("NA", "NA"))

    def test_idempotent_and_fills_only_gaps(self):
        self.run_to("2027-01-05")
        n = len(rows(self.ledger))
        self.run_to("2027-01-05")
        self.assertEqual(len(rows(self.ledger)), n)
        self.run_to("2027-01-08")  # gap Jan 6-7 backfilled, Jan 4-5 untouched
        r = rows(self.ledger)
        self.assertEqual(len(r), 5 * 4)
        self.assertEqual({x["date"]: x["backfilled"] for x in r}["2027-01-05"], "false")

    def test_holidays_and_weekends_skipped(self):
        self.run_to("2027-01-11", t0="2026-12-31")
        dates = {x["date"] for x in rows(self.ledger)}
        self.assertNotIn("2027-01-01", dates)
        self.assertNotIn("2027-01-02", dates)
        self.assertNotIn("2027-01-03", dates)
        self.assertIn("2026-12-31", dates)

    def test_failed_fetch_counts_and_is_logged(self):
        def flaky(ticker, day, backfill=False):
            if ticker == "SHY":
                raise RuntimeError("boom")
            return None if ticker == "GLD" else fetch_ok(ticker, day, backfill)
        failures = self.run_to("2027-01-04", fetch=flaky)
        self.assertEqual(failures, 2)
        with open(os.path.join(self.ledger, "errors.log")) as fh:
            log = fh.read()
        self.assertIn("SHY RuntimeError", log)
        self.assertIn("GLD no data", log)
        self.assertEqual({x["close"] for x in rows(self.ledger) if x["ticker"] == "SHY"}, {"NA"})

    def test_failed_fetch_is_retried_by_next_run(self):
        calls = {"n": 0}

        def flaky(ticker, day, backfill=False):
            if ticker == "SHY" and calls["n"] == 0:
                return None
            return fetch_ok(ticker, day, backfill)
        self.assertEqual(self.run_to("2027-01-05", fetch=flaky), 1 * 2)  # SHY fails on both sessions
        shy = [x for x in rows(self.ledger) if x["ticker"] == "SHY"]
        self.assertEqual({x["fetch_failed"] for x in shy}, {"true"})
        self.assertEqual({x["fetch_failed"] for x in rows(self.ledger) if x["ticker"] == "SPY"}, {"false"})
        calls["n"] = 1
        self.assertEqual(self.run_to("2027-01-05", fetch=flaky), 0)
        shy = [x for x in rows(self.ledger) if x["ticker"] == "SHY"]
        self.assertEqual([x["fetch_failed"] for x in shy], ["true", "true", "false", "false"])
        self.assertEqual(self.run_to("2027-01-05", fetch=flaky), 0)  # now complete: nothing appended
        self.assertEqual(len(rows(self.ledger)), 4 * 2 + 2)

    def test_still_failing_does_not_pile_up_rows(self):
        def none(t, d, backfill=False):
            return None

        self.assertEqual(self.run_to("2027-01-04", fetch=none), 10)  # BTC-USD may be late on its first day
        self.assertEqual(self.run_to("2027-01-04", fetch=none), 10)  # BTC-USD may be late on its first day
        self.assertEqual(len(rows(self.ledger)), 4)

    def test_late_btc_is_pending_for_one_day_only(self):
        def late(ticker, day, backfill=False):
            return None if ticker == "BTC-USD" else fetch_ok(ticker, day, backfill)

        self.assertEqual(self.run_to("2027-01-04", fetch=late), 0)
        row = next(x for x in rows(self.ledger, "ibit_budget") if x["ticker"] == "BTC-USD")
        self.assertEqual((row["close"], row["fetch_failed"]), ("NA", "true"))
        with open(os.path.join(self.ledger, "errors.log")) as fh:
            self.assertIn("BTC-USD not published yet", fh.read())
        self.assertEqual(self.run_to("2027-01-05", fetch=late), 1)  # Jan 4 is still absent
        self.assertEqual(self.run_to("2027-01-06"), 0)

    def test_btc_source_error_still_fails(self):
        def broken(ticker, day, backfill=False):
            if ticker == "BTC-USD":
                raise RuntimeError("boom")
            return fetch_ok(ticker, day, backfill)

        self.assertEqual(self.run_to("2027-01-04", fetch=broken), 1)

    @unittest.skipIf(importlib.util.find_spec("pandas_market_calendars") is None, "pandas_market_calendars not installed")
    def test_xnys_calendar_excludes_christmas_2026(self):
        cal = sr.session_calendar(dt.date(2026, 12, 21), dt.date(2026, 12, 29), set())
        self.assertNotIn(dt.date(2026, 12, 25), cal)
        self.assertIn(dt.date(2026, 12, 24), cal)
        self.assertIn(dt.date(2026, 12, 28), cal)

    def test_injected_calendar_drives_sessions(self):
        cal = [dt.date(2026, 12, 24), dt.date(2026, 12, 28)]
        sr.run_sessions("2026-12-15", dt.date(2026, 12, 28), set(), fetch_ok, "h", self.ledger, cal=cal)
        self.assertEqual(sorted({x["date"] for x in rows(self.ledger)}), ["2026-12-24", "2026-12-28"])

    def test_missing_sessions_pure(self):
        cal = sr.us_calendar(dt.date(2027, 1, 4), dt.date(2027, 1, 6), HOLIDAYS)
        done = {lane: {("2027-01-04", t) for t in spec["tickers"]} for lane, spec in sr.LANES.items()}
        done["dbmf10"].discard(("2027-01-04", "IEF"))
        self.assertEqual([d.isoformat() for d in sr.missing_sessions(cal, done)], ["2027-01-04", "2027-01-05", "2027-01-06"])

    def test_frozen_files_consistent(self):
        import json
        base = os.path.dirname(_PATH)
        with open(os.path.join(base, "t0-ledger.json")) as fh:
            t0 = json.load(fh)
        self.assertEqual(t0["t0"], "2026-12-15")
        self.assertEqual(sr.sha(os.path.join(base, "lanes.json")), t0["lane_config_sha256"])

    def test_default_session_date_uses_ny_close_not_utc(self):
        # 2026-12-17T03:33Z is 2026-12-16 22:33 EST (after Dec 16 close, before Dec 17 open).
        self.assertEqual(
            sr.default_session_date(dt.datetime(2026, 12, 17, 3, 33, tzinfo=dt.timezone.utc)),
            dt.date(2026, 12, 16),
        )
        # 2026-12-16T23:45Z is 2026-12-16 18:45 EST -> Dec 16.
        self.assertEqual(
            sr.default_session_date(dt.datetime(2026, 12, 16, 23, 45, tzinfo=dt.timezone.utc)),
            dt.date(2026, 12, 16),
        )
        # 2026-12-17T14:00Z is 2026-12-17 09:00 EST (before close) -> previous day Dec 16.
        self.assertEqual(
            sr.default_session_date(dt.datetime(2026, 12, 17, 14, 0, tzinfo=dt.timezone.utc)),
            dt.date(2026, 12, 16),
        )
        # 2026-12-17T21:30Z is 2026-12-17 16:30 EST (at cutoff) -> Dec 17.
        self.assertEqual(
            sr.default_session_date(dt.datetime(2026, 12, 17, 21, 30, tzinfo=dt.timezone.utc)),
            dt.date(2026, 12, 17),
        )


if __name__ == "__main__":
    unittest.main()
