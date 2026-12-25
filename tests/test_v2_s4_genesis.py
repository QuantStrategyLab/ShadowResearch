"""Offline tests for V2-S4 genesis verification, month-end Tiingo regime cross-check, and workflow contracts."""

from __future__ import annotations

from datetime import date, datetime, timedelta, timezone
from io import BytesIO
import json
import os
from pathlib import Path
import sys
import unittest
from unittest.mock import patch
from zoneinfo import ZoneInfo

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from deploy.cloudrun import v2_s4_genesis as gen
from quant_platform_kit.risk.v2_policy import load_v2_policy
from shadow import v2_observation as job
from shadow.v2_feeder import load_calendar_spec

_ET = ZoneInfo("America/New_York")


class _FakeHTTPResponse:
    def __init__(self, status: int, body: bytes):
        self.status = status
        self._buf = BytesIO(body)

    def read(self, amt: int | None = None) -> bytes:
        return self._buf.read() if amt is None else self._buf.read(amt)


class _FakeHTTPSConnection:
    def __init__(self, host: str, timeout: int = 30, *, status: int = 200, body: bytes = b"{}", calls: list | None = None):
        self.host = host
        self.timeout = timeout
        self._status = status
        self._body = body
        self._calls = calls if calls is not None else []

    def request(self, method: str, path: str, body=None, headers=None):
        self._calls.append((self.host, method, path, body, dict(headers or {})))

    def getresponse(self):
        return _FakeHTTPResponse(self._status, self._body)

    def close(self):
        pass


class V2S4GenesisTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.calendar = load_calendar_spec()
        cls.policy = load_v2_policy()

    def test_pinned_digests_and_source_vs_image_code_manifest_match(self):
        gen.verify_pinned_digests(
            policy_digest=self.policy.spec_digest,
            calendar_digest=self.calendar["spec_digest"],
        )
        with self.assertRaisesRegex(ValueError, "policy digest mismatch"):
            gen.verify_pinned_digests(
                policy_digest="0" * 64,
                calendar_digest=self.calendar["spec_digest"],
            )
        with self.assertRaisesRegex(ValueError, "calendar digest mismatch"):
            gen.verify_pinned_digests(
                policy_digest=self.policy.spec_digest,
                calendar_digest="0" * 64,
            )
        src_code = job.code_manifest_digest()
        gen.verify_code_manifest_match(source_code_digest=src_code, image_code_digest=src_code)
        with self.assertRaisesRegex(ValueError, "code_manifest_digest mismatch"):
            gen.verify_code_manifest_match(source_code_digest=src_code, image_code_digest="f" * 64)

    def test_validate_genesis_start_requires_exact_next_scheduled_ny_session(self):
        # Regular Monday before 17:30 ET -> today is the next scheduled session.
        before_regular = datetime(2026, 12, 14, 11, 30, tzinfo=_ET).astimezone(timezone.utc)
        self.assertEqual(gen.resolve_next_scheduled_session(self.calendar, now=before_regular), "2026-12-14")
        self.assertEqual(gen.validate_genesis_start("2026-12-14", self.calendar, now=before_regular), "2026-12-14")
        with self.assertRaisesRegex(ValueError, "must equal the next scheduled XNYS session"):
            gen.validate_genesis_start("2026-12-15", self.calendar, now=before_regular)
        with self.assertRaisesRegex(ValueError, "must equal the next scheduled XNYS session"):
            gen.validate_genesis_start("2026-12-01", self.calendar, now=before_regular)

        # Regular Monday at 17:35 ET (past 17:30 trigger) -> Tuesday 2026-12-15.
        after_regular = datetime(2026, 12, 14, 17, 35, tzinfo=_ET).astimezone(timezone.utc)
        self.assertEqual(gen.resolve_next_scheduled_session(self.calendar, now=after_regular), "2026-12-15")
        with self.assertRaisesRegex(ValueError, "must equal the next scheduled XNYS session"):
            gen.validate_genesis_start("2026-12-14", self.calendar, now=after_regular)

        # Half-day 2026-12-24 before 17:30 ET -> 2026-12-24; after 17:30 ET -> skips Christmas & weekend to 2026-12-28.
        before_half = datetime(2026, 12, 24, 17, 0, tzinfo=_ET).astimezone(timezone.utc)
        after_half = datetime(2026, 12, 24, 17, 35, tzinfo=_ET).astimezone(timezone.utc)
        self.assertEqual(gen.resolve_next_scheduled_session(self.calendar, now=before_half), "2026-12-24")
        self.assertEqual(gen.resolve_next_scheduled_session(self.calendar, now=after_half), "2026-12-28")

        # Prior completed month-end for any December 2026 start is 2026-11-30.
        self.assertEqual(gen.resolve_last_completed_month_end("2026-12-15", self.calendar), "2026-11-30")

    def test_cross_check_prior_regime_advances_only_at_month_ends_and_ignores_intramonth_breach(self):
        from quant_platform_kit.risk.benchmark_dca_and_regime import (
            SmaHysteresisRegimeConfig,
            evaluate_sma_hysteresis_regime,
        )

        all_days, _ = gen.expected_calendar_sessions(self.calendar, as_of_date="2026-11-30")
        self.assertEqual(all_days[-1], "2026-11-30")
        nov_indices = [i for i, d in enumerate(all_days) if d.startswith("2026-11")]
        self.assertGreaterEqual(len(nov_indices), 18)

        # Ramp upward cleanly through 2026-10-30 so October month-end closes > +2% above SMA200 (locks risk_on=True).
        prices: list[float] = []
        for idx, day in enumerate(all_days):
            if day <= "2026-10-30":
                prices.append(500.0 + idx * 0.6)
            else:
                # Hold strictly inside the +/-2% hysteresis band on every November session after October month-end,
                # except a single sharp intra-month breach on the 8th November session (below -2% band).
                sma_now = sum(prices[-199:]) / 199.0
                if idx == nov_indices[7]:
                    prices.append(round(sma_now * 0.94, 4))  # >6% below SMA200 -> daily variant flips False!
                else:
                    prices.append(round(sma_now * 1.002, 4))  # strictly inside +/-2% band through 2026-11-30!

        # Prove that a daily-update algorithm actually flips to False on this exact series and stays False at 2026-11-30!
        cfg = SmaHysteresisRegimeConfig(sma_window=200, hysteresis_band=0.02)
        daily_state = True
        for length in range(200, len(prices) + 1):
            daily_state = evaluate_sma_hysteresis_regime(
                closes=prices[:length], prior_risk_on=daily_state, config=cfg
            ).risk_on
        self.assertIs(daily_state, False, "fixture must cause daily-update variant to flip False by 2026-11-30")

        # Month-end-only algorithm ignores the intra-November breach and keeps True at 2026-11-30.
        series = list(zip(all_days, prices, strict=True))
        summary = gen.cross_check_prior_regime(
            series=series,
            calendar=self.calendar,
            as_of_date="2026-11-30",
            requested_risk_on=True,
            sma_window=200,
            hysteresis_band=0.02,
        )
        self.assertIs(summary["computed_risk_on"], True)
        self.assertEqual(summary["as_of_month_end"], "2026-11-30")
        self.assertEqual(summary["reason_code"], "INSIDE_HYSTERESIS_HOLD_PRIOR")

        with self.assertRaisesRegex(ValueError, "prior_regime_risk_on mismatch"):
            gen.cross_check_prior_regime(
                series=series,
                calendar=self.calendar,
                as_of_date="2026-11-30",
                requested_risk_on=False,
                sma_window=200,
                hysteresis_band=0.02,
            )

        # Missing an XNYS month-end session (2026-10-30) MUST refuse genesis rather than shifting month-end to 10-29!
        missing_month_end = [(d, px) for d, px in series if d != "2026-10-30"]
        with self.assertRaisesRegex(ValueError, "missing XNYS month-end session '2026-10-30'"):
            gen.cross_check_prior_regime(
                series=missing_month_end,
                calendar=self.calendar,
                as_of_date="2026-11-30",
                requested_risk_on=True,
                sma_window=200,
                hysteresis_band=0.02,
            )

        # Missing any interior XNYS session needed for the SMA window MUST also refuse genesis!
        missing_interior = [(d, px) for d, px in series if d != "2026-06-15"]
        with self.assertRaisesRegex(ValueError, "missing required XNYS session '2026-06-15'"):
            gen.cross_check_prior_regime(
                series=missing_interior,
                calendar=self.calendar,
                as_of_date="2026-11-30",
                requested_risk_on=True,
                sma_window=200,
                hysteresis_band=0.02,
            )

        # Conversely, a breach that persists THROUGH month-end 2026-11-30 flips risk_on to False.
        bear_prices = list(prices)
        sma_before_last = sum(bear_prices[-200:-1]) / 199.0
        bear_prices[-1] = round(sma_before_last * 0.90, 4)
        bear_series = list(zip(all_days, bear_prices, strict=True))
        bear_summary = gen.cross_check_prior_regime(
            series=bear_series,
            calendar=self.calendar,
            as_of_date="2026-11-30",
            requested_risk_on=False,
            sma_window=200,
            hysteresis_band=0.02,
        )
        self.assertIs(bear_summary["computed_risk_on"], False)

        # Flat series that never leaves +/-2% at any month-end fails closed as ambiguous.
        flat_series = [(d, 700.0) for d in all_days]
        with self.assertRaisesRegex(ValueError, "did not converge"):
            gen.cross_check_prior_regime(
                series=flat_series,
                calendar=self.calendar,
                as_of_date="2026-11-30",
                requested_risk_on=True,
                sma_window=200,
                hysteresis_band=0.02,
            )

    def test_parse_tiingo_spy_adj_closes_validates_ordering_and_as_of_date(self):
        start = date(2026, 11, 25)
        rows = [
            {"date": f"{(start + timedelta(days=i)).isoformat()}T00:00:00.000Z", "adjClose": 730.0 + i}
            for i in range(6)
        ]
        parsed = gen.parse_tiingo_spy_adj_closes(json.dumps(rows).encode(), as_of_date="2026-11-30")
        self.assertEqual(parsed[-1], ("2026-11-30", 735.0))
        with self.assertRaisesRegex(ValueError, "missing prior month-end session"):
            gen.parse_tiingo_spy_adj_closes(json.dumps(rows[:-1]).encode(), as_of_date="2026-11-30")

    def test_build_genesis_payload_matches_v2_observation_runtime_contract(self):
        img = "a" * 64
        code = job.code_manifest_digest()
        now_before = datetime(2026, 12, 14, 18, 0, tzinfo=_ET).astimezone(timezone.utc)
        payload = gen.build_genesis_payload(
            start="2026-12-15",
            prior_regime_risk_on=True,
            image_digest=img,
            source_code_digest=code,
            image_code_digest=code,
            policy_digest=self.policy.spec_digest,
            calendar_digest=self.calendar["spec_digest"],
            calendar=self.calendar,
            now=now_before,
        )
        self.assertEqual(payload["previous"], job.GENESIS_PREV)
        self.assertEqual(payload["start"], "2026-12-15")
        self.assertIs(payload["prior_regime_risk_on"], True)
        self.assertEqual(
            payload["identity"],
            {
                "image": img,
                "code": code,
                "calendar": gen.EXPECTED_CALENDAR_DIGEST,
                "policy": gen.EXPECTED_POLICY_DIGEST,
            },
        )
        store = {("heads", "genesis.json"): json.dumps(payload).encode()}

        class _Store:
            def read(self, bucket, name):
                return store.get((bucket, name))

        with (
            patch.dict(os.environ, V2_HEAD_BUCKET="heads", V2_DATA_BUCKET="data", V2_IMAGE_DIGEST=img),
            patch.object(job, "Objects", return_value=_Store()),
        ):
            self.assertEqual(job.run(now=lambda: datetime(2026, 12, 14, 17, 31, tzinfo=_ET)), "not_due")

    def test_write_genesis_if_absent_enforces_generation_match_zero(self):
        calls: list = []
        now_before = datetime(2026, 12, 14, 18, 0, tzinfo=_ET).astimezone(timezone.utc)
        code = job.code_manifest_digest()
        payload = gen.build_genesis_payload(
            start="2026-12-15",
            prior_regime_risk_on=True,
            image_digest="a" * 64,
            source_code_digest=code,
            image_code_digest=code,
            policy_digest=gen.EXPECTED_POLICY_DIGEST,
            calendar_digest=gen.EXPECTED_CALENDAR_DIGEST,
            calendar=self.calendar,
            now=now_before,
        )
        res = gen.write_genesis_if_absent(
            head_bucket="example-v2-heads",
            payload=payload,
            access_token="tok-123",
            connection_factory=lambda host, timeout=30: _FakeHTTPSConnection(
                host, timeout, status=200, body=b'{"generation":"1733000000000000"}', calls=calls
            ),
        )
        self.assertTrue(res["written"])
        self.assertEqual(res["generation"], "1733000000000000")
        self.assertEqual(len(calls), 1)
        self.assertEqual(calls[0][0], "storage.googleapis.com")
        self.assertEqual(calls[0][1], "POST")
        self.assertIn("ifGenerationMatch=0", calls[0][2])
        self.assertIn("name=genesis.json", calls[0][2])

        with self.assertRaises(FileExistsError):
            gen.write_genesis_if_absent(
                head_bucket="example-v2-heads",
                payload=payload,
                access_token="tok-123",
                connection_factory=lambda host, timeout=30: _FakeHTTPSConnection(host, timeout, status=412, body=b""),
            )

    def test_workflows_and_ops_dispatch_contract(self):
        deploy_wf = (ROOT / ".github/workflows/v2-s4-deploy.yml").read_text(encoding="utf-8")
        genesis_wf = (ROOT / ".github/workflows/v2-s4-genesis.yml").read_text(encoding="utf-8")
        autoland_cfg = json.loads((ROOT / ".github/governance/autoland.json").read_text(encoding="utf-8"))

        self.assertEqual(autoland_cfg["ops_dispatch"], ["v2-s4-deploy.yml", "v2-s4-genesis.yml"])
        for wf in (deploy_wf, genesis_wf):
            self.assertIn("workflow_dispatch:", wf)
            self.assertNotIn("pull_request:", wf)
            self.assertIn("id-token: write", wf)
            self.assertIn("contents: read", wf)
            self.assertIn("environment: v2-s4-deploy", wf)
            self.assertIn("if: github.ref == 'refs/heads/main'", wf)
            self.assertIn("google-github-actions/auth@7c6bc770dae815cd3e89ee6cdf493a5fab2cc093", wf)
            self.assertIn("google-github-actions/setup-gcloud@aa5489c8933f4cc7a4f7d45035b3b1440c9c10db", wf)
            self.assertIn(gen.EXPECTED_POLICY_DIGEST, wf)
            self.assertIn(gen.EXPECTED_CALENDAR_DIGEST, wf)
        # Deploy uses DEPLOY_SERVICE_ACCOUNT; genesis uses dedicated V2_S4_GENESIS_SERVICE_ACCOUNT.
        self.assertIn("service_account: ${{ vars.DEPLOY_SERVICE_ACCOUNT }}", deploy_wf)
        self.assertIn("service_account: ${{ vars.V2_S4_GENESIS_SERVICE_ACCOUNT }}", genesis_wf)
        self.assertNotIn("DEPLOY_SERVICE_ACCOUNT", genesis_wf)
        # No default start date variable in genesis workflow.
        self.assertNotIn("V2_S4_GENESIS_START", genesis_wf)
        self.assertNotIn("2026-12-01", genesis_wf)
        # Deploy workflow MUST be update-only (describe + update existing job; never create jobs or touch Cloud Scheduler).
        self.assertIn("gcloud run jobs describe", deploy_wf)
        self.assertIn("gcloud run jobs update", deploy_wf)
        self.assertNotIn("gcloud run jobs deploy", deploy_wf)
        self.assertNotIn("gcloud run jobs create", deploy_wf)
        self.assertNotIn("gcloud scheduler", deploy_wf)
        self.assertNotIn("V2_S4_SCHEDULER_NAME", deploy_wf)
        self.assertNotIn("ifGenerationMatch", deploy_wf)
        self.assertIn("deploy/cloudrun/v2_s4_genesis.py", genesis_wf)


if __name__ == "__main__":
    unittest.main()
