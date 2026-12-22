"""Transient FRED refusals are retried within bounds; every other outcome is final."""

import tempfile
import unittest
from datetime import datetime, timezone
from pathlib import Path

from shadow.calendar_consumer import load_spec
from shadow.feeder_live import SourceUnavailableError, emit_live_market_records
from shadow.fetch_retry import with_retry
from tests.test_sh2_pipeline import build_live_mock_transport

SESSION = "2026-01-06"
CALENDAR = Path(__file__).resolve().parents[1] / "specs/csa22-v2"
OK = (200, b"ok")
DROPPED = SourceUnavailableError("transport_error:TimeoutError")


class RetryTests(unittest.TestCase):
    def run_fetch(self, answers, deadline=None):
        clock = [0.0]
        calls, sleeps = [], []

        def transport(url, _headers):
            calls.append(url)
            answer = answers[len(calls) - 1]
            if isinstance(answer, Exception):
                raise answer
            return answer

        def sleep(seconds):
            sleeps.append(seconds)
            clock[0] += seconds

        fetch = with_retry(transport, retry_on=SourceUnavailableError, clock=lambda: clock[0],
                           sleeper=sleep, deadline_monotonic=deadline)
        try:
            result = fetch("https://example.test/csv", {})
        except SourceUnavailableError as exc:
            result = str(exc)
        return result, len(calls), sleeps

    def test_transient_failures_recover(self):
        for failure in ((403, b""), (429, b""), (503, b""), DROPPED):
            with self.subTest(failure=failure):
                self.assertEqual(self.run_fetch([failure, OK]), (OK, 2, [15.0]))
                self.assertEqual(self.run_fetch([failure, failure, OK]), (OK, 3, [15.0, 30.0]))

    def test_persistent_failure_stops_after_three_attempts(self):
        self.assertEqual(self.run_fetch([(403, b"")] * 4), ((403, b""), 3, [15.0, 30.0]))
        self.assertEqual(self.run_fetch([DROPPED] * 4), (str(DROPPED), 3, [15.0, 30.0]))

    def test_settled_answers_are_never_retried(self):
        for answer in (OK, (404, b"missing"), (400, b"")):
            self.assertEqual(self.run_fetch([answer]), (answer, 1, []))

    def test_budget_ends_retries_without_sleeping_past_the_deadline(self):
        self.assertEqual(self.run_fetch([(403, b"")] * 3, deadline=15.0), ((403, b""), 1, []))
        self.assertEqual(self.run_fetch([(403, b"")] * 3, deadline=40.0), ((403, b""), 2, [15.0]))
        self.assertEqual(self.run_fetch([DROPPED] * 3, deadline=10.0), (str(DROPPED), 1, []))


class FeederTests(unittest.TestCase):
    def tbill(self, failures):
        base = build_live_mock_transport(SESSION)
        fred, others, sleeps = [], [], []

        def transport(url, headers):
            if "fred.stlouisfed.org" not in url:
                others.append(url)
                return base(url, headers)
            fred.append(url)
            return (403, b"denied") if len(fred) <= failures else base(url, headers)

        with tempfile.TemporaryDirectory() as folder:
            records = emit_live_market_records(
                session_date=SESSION, archive_dir=Path(folder), transport=transport,
                environ={"TIINGO_API_KEY": "synthetic"}, clock=lambda: 0.0, sleeper=sleeps.append,
                utc_clock=lambda: datetime(2026, 1, 6, 22, 30, tzinfo=timezone.utc), calendar_spec=load_spec(CALENDAR),
            )
        self.assertEqual(len(others), 6)
        return next(row for row in records if row["instrument"] == "TBILL_3M"), len(fred), sleeps

    def test_one_403_no_longer_rejects_the_session(self):
        record, calls, sleeps = self.tbill(1)
        self.assertTrue(record["eligibility"]["eligible"], record)
        self.assertEqual((calls, sleeps), (2, [15.0]))

    def test_persistent_403_still_fails_closed_with_its_reason(self):
        record, calls, sleeps = self.tbill(9)
        self.assertIsNone(record["normalized_value"])
        self.assertFalse(record["eligibility"]["eligible"])
        self.assertEqual(record["eligibility"]["reason"], "source_unavailable:fred")
        self.assertEqual(record["disclosures"]["detail"], "fred_http_403")
        self.assertEqual((calls, sleeps), (3, [15.0, 30.0]))


if __name__ == "__main__":
    unittest.main()
