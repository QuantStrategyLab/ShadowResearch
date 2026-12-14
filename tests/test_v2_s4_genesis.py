"""Offline tests for V2-S4 genesis verification, Tiingo regime cross-check, and workflow contracts."""

from __future__ import annotations

from datetime import date, datetime, timedelta
from io import BytesIO
import json
import os
from pathlib import Path
import sys
import unittest
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from deploy.cloudrun import v2_s4_genesis as gen
from quant_platform_kit.risk.v2_policy import load_v2_policy
from shadow import v2_observation as job
from shadow.v2_feeder import load_calendar_spec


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

    def test_pinned_digests_match_frozen_repo_artifacts_and_reject_drift(self):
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

    def test_resolve_prior_trading_day_handles_2026_12_01_and_rejects_holidays(self):
        self.assertEqual(gen.resolve_prior_trading_day("2026-12-01", self.calendar), "2026-11-30")
        with self.assertRaisesRegex(ValueError, "not an eligible XNYS trading day"):
            gen.resolve_prior_trading_day("2026-12-25", self.calendar)
        with self.assertRaisesRegex(ValueError, "not an eligible XNYS trading day"):
            gen.resolve_prior_trading_day("2026-11-29", self.calendar)

    def test_cross_check_prior_regime_converges_inside_hysteresis_band_and_rejects_mismatch(self):
        # Build a realistic 300-bar series: rises well above +2% SMA200 band (locking risk_on=True),
        # then finishes on a bar with close=732.92 vs SMA200=731.27 (inside the +/-2% hysteresis band).
        warmup = [500.0 + i * 1.2 for i in range(100)]
        # Last 200 closes whose exact mean is 731.27 and final close is 732.92:
        # 199 bars at x + 732.92 = 200 * 731.27 -> x = (146254.0 - 732.92) / 199
        bar_val = (200.0 * 731.27 - 732.92) / 199.0
        closes_bull = warmup + [bar_val] * 199 + [732.92]
        summary = gen.cross_check_prior_regime(
            closes=closes_bull,
            requested_risk_on=True,
            sma_window=200,
            hysteresis_band=0.02,
        )
        self.assertIs(summary["computed_risk_on"], True)
        self.assertAlmostEqual(summary["last_close"], 732.92, places=2)
        self.assertAlmostEqual(summary["sma_value"], 731.27, places=2)
        self.assertEqual(summary["reason_code"], "INSIDE_HYSTERESIS_HOLD_PRIOR")

        with self.assertRaisesRegex(ValueError, "prior_regime_risk_on mismatch"):
            gen.cross_check_prior_regime(
                closes=closes_bull,
                requested_risk_on=False,
                sma_window=200,
                hysteresis_band=0.02,
            )

        # Bearish convergence: falls below -2% lower band -> risk_on=False.
        closes_bear = [750.0] * 210 + [650.0] * 30
        summary_bear = gen.cross_check_prior_regime(
            closes=closes_bear,
            requested_risk_on=False,
            sma_window=200,
            hysteresis_band=0.02,
        )
        self.assertIs(summary_bear["computed_risk_on"], False)
        with self.assertRaisesRegex(ValueError, "prior_regime_risk_on mismatch"):
            gen.cross_check_prior_regime(
                closes=closes_bear,
                requested_risk_on=True,
                sma_window=200,
                hysteresis_band=0.02,
            )

        # Flat series that never leaves +/-2% band fails closed as ambiguous across seeds.
        with self.assertRaisesRegex(ValueError, "did not converge"):
            gen.cross_check_prior_regime(
                closes=[700.0] * 250,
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
        with self.assertRaisesRegex(ValueError, "missing prior session"):
            gen.parse_tiingo_spy_adj_closes(json.dumps(rows[:-1]).encode(), as_of_date="2026-11-30")

    def test_build_genesis_payload_matches_v2_observation_runtime_contract(self):
        img = "a" * 64
        code = job.code_manifest_digest()
        payload = gen.build_genesis_payload(
            start="2026-12-01",
            prior_regime_risk_on=True,
            image_digest=img,
            code_digest=code,
            policy_digest=self.policy.spec_digest,
            calendar_digest=self.calendar["spec_digest"],
            calendar=self.calendar,
        )
        self.assertEqual(payload["previous"], job.GENESIS_PREV)
        self.assertEqual(payload["start"], "2026-12-01")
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
        # Verify v2_observation accepts this genesis payload cleanly (before start date -> not_due).
        store = {("heads", "genesis.json"): json.dumps(payload).encode()}

        class _Store:
            def read(self, bucket, name):
                return store.get((bucket, name))

        with (
            patch.dict(os.environ, V2_HEAD_BUCKET="heads", V2_DATA_BUCKET="data", V2_IMAGE_DIGEST=img),
            patch.object(job, "Objects", return_value=_Store()),
        ):
            self.assertEqual(job.run(now=lambda: datetime(2026, 11, 30, 17, 31, tzinfo=job._ET)), "not_due")

    def test_write_genesis_if_absent_enforces_generation_match_zero(self):
        calls: list = []
        payload = gen.build_genesis_payload(
            start="2026-12-01",
            prior_regime_risk_on=True,
            image_digest="a" * 64,
            code_digest="b" * 64,
            policy_digest=gen.EXPECTED_POLICY_DIGEST,
            calendar_digest=gen.EXPECTED_CALENDAR_DIGEST,
            calendar=self.calendar,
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

        # Existing object -> GCS returns 412 -> must fail closed and never overwrite.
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
        self.assertIn("30 14,17 * * 1-5", deploy_wf)
        self.assertIn("America/New_York", deploy_wf)
        self.assertIn("--tasks=1", deploy_wf)
        self.assertIn("--max-retries=0", deploy_wf)
        self.assertIn("--parallelism=1", deploy_wf)
        self.assertNotIn("ifGenerationMatch", deploy_wf)
        self.assertIn("deploy/cloudrun/v2_s4_genesis.py", genesis_wf)


if __name__ == "__main__":
    unittest.main()
