"""Acceptance tests for the offline V2-S3 harness and 3 x 3 matrix."""

from __future__ import annotations

import ast
from contextlib import redirect_stdout
from dataclasses import replace
from decimal import Decimal, ROUND_FLOOR
from io import StringIO
import json
import math
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from quant_platform_kit.risk import estimate_ibkr_commission_usd, load_v2_policy
import shadow.v2_acceptance as v2_acceptance
from shadow.v2_acceptance import derive_v2_3x3_matrix, main, run_v2_s3_acceptance

BASE_WEIGHTS = {"GLD": 0.14, "QLD": 0.245, "QQQ": 0.175, "SCHD": 0.30, "SPY": 0.14}
PRICES = {"GLD": 240.0, "IEF": 95.0, "QLD": 110.0, "QQQ": 520.0, "SCHD": 28.0,
          "SHY": 82.0, "SPY": 600.0, "XLK": 230.0}
_REPORT_CACHE: dict | None = None


def _report() -> dict:
    global _REPORT_CACHE
    if _REPORT_CACHE is None:
        _REPORT_CACHE = run_v2_s3_acceptance()
    return _REPORT_CACHE


def _matrix(**overrides):
    spec = load_v2_policy()
    params = {"spec": spec, "portfolio_weights": BASE_WEIGHTS, "regime_risk_on": True, "prices_usd": PRICES}
    params.update(overrides)
    return spec, derive_v2_3x3_matrix(**params)


class AcceptanceRunnerTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.report = _report()

    def test_end_to_end_all_nine_checks_pass(self) -> None:
        self.assertTrue(self.report["ok"])
        self.assertEqual(self.report["schema"], "qsl.v2_s3_acceptance_report.v1")
        self.assertEqual([check["id"] for check in self.report["checks"]], [f"V2S3-0{i}" for i in range(1, 10)])
        self.assertTrue(all(check["passed"] and check["status"] == "PASS" for check in self.report["checks"]))
        self.assertEqual(self.report["sessions_verified"], 20)
        self.assertEqual(self.report["chain_id"], "shadow-v2-drill")
        self.assertTrue(self.report["early_close_sessions"])
        self.assertTrue(self.report["month_end_sessions"])

    def test_safety_locks_are_reported_off(self) -> None:
        self.assertIs(self.report["clock_started"], False)
        self.assertEqual(self.report["orders_placed"], 0)
        self.assertIs(self.report["kelly_applied"], False)
        self.assertEqual(self.report["live"], "OFF")
        self.assertEqual(self.report["paper"], "OFF")

    def test_session_window_and_replay_details(self) -> None:
        checks = {check["id"]: check for check in self.report["checks"]}
        self.assertEqual(checks["V2S3-02"]["record_count"], 20)
        self.assertTrue(checks["V2S3-02"]["strictly_increasing"])
        self.assertTrue(checks["V2S3-03"]["bit_for_bit_match"])
        self.assertTrue(checks["V2S3-04"]["lane_unchanged"])
        self.assertTrue(checks["V2S3-05"]["early_close"])
        self.assertEqual(checks["V2S3-05"]["half_day_close_local"], "13:00")
        self.assertTrue(checks["V2S3-06"]["replayed_cleanly"])
        self.assertTrue(checks["V2S3-08"]["bit_for_bit_match"])
        self.assertEqual(checks["V2S3-09"]["forbidden_imports"], [])

    def test_matrix_summary_is_attached(self) -> None:
        summary = self.report["matrix_summary"]
        self.assertEqual(summary["cell_count"], 9)
        self.assertTrue(summary["nav_ref_boundary_matches_lambda_ref"])
        self.assertTrue(summary["scaled_down_at_150000"])
        self.assertTrue(summary["small_notional_fallback_clean"])
        self.assertLess(summary["scaled_150000_lambda_eff"], summary["scaled_150000_lambda_ref"])


class MatrixTests(unittest.TestCase):
    def test_nine_cells_and_weight_math(self) -> None:
        _, matrix = _matrix()
        cells = matrix["cells"]
        self.assertEqual(len(cells), 9)
        self.assertEqual(len({(cell["tier"], cell["notional_usd"]) for cell in cells}), 9)
        for cell in cells:
            target = cell["target_weights"]
            self.assertAlmostEqual(math.fsum(target.values()), 1.0, places=9)
            self.assertAlmostEqual(cell["lambda_eff"], cell["lambda_ref"], places=9)
            nav, shares = cell["nav_usd"], 0
            for symbol, weight in target.items():
                expected = int(
                    (Decimal(str(nav)) * Decimal(str(weight)) / Decimal(str(PRICES[symbol])))
                    .to_integral_value(rounding=ROUND_FLOOR)
                )
                self.assertEqual(cell["quantities"][symbol], expected)
                shares += expected * PRICES[symbol]
            self.assertAlmostEqual(cell["invested_usd"], shares, places=5)
            self.assertAlmostEqual(cell["idle_cash_usd"], nav - shares, places=5)
            commission = sum(
                estimate_ibkr_commission_usd(cell["quantities"][symbol], PRICES[symbol])
                for symbol in target if cell["quantities"][symbol]
            )
            self.assertAlmostEqual(cell["commission_usd"], commission, places=6)
            deviation = math.fsum(
                abs(cell["actual_weights"][symbol] - target[symbol]) for symbol in target
            ) * 100.0
            self.assertAlmostEqual(cell["raw_deviation_pp"], deviation, places=6)

    def test_nav_ref_boundary_reproduces_lambda_ref(self) -> None:
        _, matrix = _matrix()
        boundary = [cell for cell in matrix["cells"] if cell["notional_usd"] == 50000.0]
        self.assertEqual(len(boundary), 3)
        for cell in boundary:
            self.assertLessEqual(cell["nav_s_usd"], cell["nav_ref_usd"])
            self.assertTrue(cell["lambda_matches_ref"])
            self.assertEqual(cell["lambda_eff"], cell["lambda_ref"])

    def test_nav_above_ref_scales_lambda_down(self) -> None:
        _, matrix = _matrix(cell_navs_usd={50000.0: 150000.0}, cell_nav_s_usd={50000.0: 150000.0})
        for cell in matrix["cells"]:
            if cell["notional_usd"] != 50000.0:
                continue
            self.assertGreater(cell["nav_s_usd"], cell["nav_ref_usd"])
            self.assertLess(cell["lambda_eff"], cell["lambda_ref"])
            self.assertFalse(cell["lambda_matches_ref"])
        self.assertTrue(matrix["summary"]["nav_ref_boundary_matches_lambda_ref"])

    def test_monthly_cashflow_derives_nav_s_when_nav_overridden(self) -> None:
        _, matrix = _matrix(cell_navs_usd={50000.0: 150000.0}, monthly_cashflow_usd=300.0)
        cell = next(cell for cell in matrix["cells"] if cell["notional_usd"] == 50000.0)
        self.assertEqual(cell["nav_s_usd"], 150300.0)
        self.assertLess(cell["lambda_eff"], cell["lambda_ref"])
        self.assertEqual(matrix["summary"]["monthly_cashflow_usd"], 300.0)

    def test_small_notional_fallback_triggers_and_reduces_deviation(self) -> None:
        _, matrix = _matrix()
        triggered = [
            cell for cell in matrix["cells"]
            if cell["notional_usd"] == 1500.0 and cell["fallback_triggered"]
        ]
        self.assertTrue(triggered)
        for cell in triggered:
            self.assertLess(cell["fallback_deviation_pp"], cell["raw_deviation_pp"])
            self.assertLessEqual(cell["fallback_deviation_pp"], 10.0 + 1e-9)
            self.assertEqual(cell["final_deviation_pp"], cell["fallback_deviation_pp"])
            self.assertIn("SCHD", cell["fallback_target_weights"])
            self.assertIn("QLD", cell["fallback_target_weights"])
            self.assertEqual(cell["final_quantities"], cell["final_allocation"]["quantities"])

    def test_risk_off_fallback_uses_shy_proxy_and_sums_to_one(self) -> None:
        _, matrix = _matrix(regime_risk_on=False)
        for cell in matrix["cells"]:
            fb = cell["fallback_target_weights"]
            self.assertNotIn("QLD", fb)
            self.assertIn("SHY", fb)
            self.assertAlmostEqual(math.fsum(fb.values()), 1.0, places=9)
        growth = next(c for c in matrix["cells"] if c["tier"] == "GROWTH_COMPOUNDING" and c["notional_usd"] == 1500.0)
        self.assertAlmostEqual(growth["fallback_target_weights"]["SHY"], 0.70, places=9)
        self.assertAlmostEqual(growth["fallback_target_weights"]["SCHD"], 0.30, places=9)

    def test_exact_decimal_boundary_whole_share_allocation(self) -> None:
        _, matrix = _matrix(
            portfolio_weights={"QLD": 0.70, "SCHD": 0.30},
            prices_usd={**PRICES, "QLD": 97.50},
        )
        balanced_1500 = next(
            c for c in matrix["cells"]
            if c["tier"] == "BALANCED_COMPOUNDING" and c["notional_usd"] == 1500.0
        )
        self.assertEqual(balanced_1500["quantities"]["QLD"], 7)

    def test_partial_nav_override_does_not_mutate_unspecified_cells(self) -> None:
        _, matrix = _matrix(cell_navs_usd={1500.0: 1600.0}, monthly_cashflow_usd=300.0)
        c1500 = next(c for c in matrix["cells"] if c["notional_usd"] == 1500.0)
        c50000 = next(c for c in matrix["cells"] if c["notional_usd"] == 50000.0)
        self.assertEqual(c1500["nav_s_usd"], 1900.0)
        self.assertEqual(c50000["nav_s_usd"], 50000.0)
        self.assertTrue(c50000["lambda_matches_ref"])

    def test_failed_check_redacts_local_filesystem_paths(self) -> None:
        with tempfile.TemporaryDirectory() as missing_parent:
            report = run_v2_s3_acceptance(repo_root=Path(missing_parent) / "nonexistent")
        self.assertFalse(report["ok"])
        serialized = json.dumps(report)
        self.assertNotIn("/" + "Users/", serialized)
        self.assertNotIn("/" + "tmp/", serialized)
        self.assertIn("<redacted-path>", serialized)

    def test_invalid_inputs_are_rejected(self) -> None:
        spec = load_v2_policy()
        common = {"spec": spec, "regime_risk_on": True, "prices_usd": PRICES}
        with self.assertRaises(ValueError):
            derive_v2_3x3_matrix(portfolio_weights={**BASE_WEIGHTS, "SHY": 0.1}, **common)
        with self.assertRaises(ValueError):
            derive_v2_3x3_matrix(portfolio_weights={**BASE_WEIGHTS, "QLD": -0.1, "SHY": 0.345}, **common)
        with self.assertRaises(ValueError):
            derive_v2_3x3_matrix(
                portfolio_weights=BASE_WEIGHTS, spec=spec, regime_risk_on=True,
                prices_usd={key: value for key, value in PRICES.items() if key != "SHY"},
            )
        with self.assertRaises(ValueError):
            derive_v2_3x3_matrix(
                portfolio_weights=BASE_WEIGHTS, spec=spec, regime_risk_on=True,
                prices_usd={**PRICES, "SHY": 0.0},
            )
        with self.assertRaises(ValueError):
            derive_v2_3x3_matrix(portfolio_weights=BASE_WEIGHTS, spec=spec,
                                 regime_risk_on="yes", prices_usd=PRICES)
        with self.assertRaises(ValueError):
            derive_v2_3x3_matrix(portfolio_weights=BASE_WEIGHTS, spec=spec, regime_risk_on=True,
                                 prices_usd=PRICES, cell_navs_usd=[1500.0, 15000.0])

    def test_unfrozen_or_started_spec_is_rejected(self) -> None:
        spec = load_v2_policy()
        with self.assertRaises(ValueError):
            derive_v2_3x3_matrix(
                spec=replace(spec, status="draft_pending_owner_freeze"),
                portfolio_weights=BASE_WEIGHTS, regime_risk_on=True, prices_usd=PRICES,
            )
        with self.assertRaises(ValueError):
            derive_v2_3x3_matrix(
                spec=replace(spec, clock_started=True),
                portfolio_weights=BASE_WEIGHTS, regime_risk_on=True, prices_usd=PRICES,
            )


class CliTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.report = _report()

    def test_main_prints_canonical_json_and_exits_zero(self) -> None:
        stdout = StringIO()
        with patch.object(v2_acceptance, "run_v2_s3_acceptance", return_value=self.report):
            with redirect_stdout(stdout):
                code = main([])
        self.assertEqual(code, 0)
        parsed = json.loads(stdout.getvalue())
        self.assertEqual(parsed["schema"], self.report["schema"])
        self.assertTrue(parsed["ok"])

    def test_output_file_matches_stdout(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            target = Path(temporary) / "nested" / "report.json"
            stdout = StringIO()
            with patch.object(v2_acceptance, "run_v2_s3_acceptance", return_value=self.report):
                with redirect_stdout(stdout):
                    code = main(["--output", str(target)])
            self.assertEqual(code, 0)
            self.assertEqual(target.read_text(encoding="utf-8").strip(), stdout.getvalue().strip())

    def test_main_exits_one_when_report_is_not_ok(self) -> None:
        failed = {**self.report, "ok": False}
        with patch.object(v2_acceptance, "run_v2_s3_acceptance", return_value=failed):
            with redirect_stdout(StringIO()):
                self.assertEqual(main([]), 1)


class IsolationTests(unittest.TestCase):
    def test_acceptance_module_has_no_direct_clk01_imports(self) -> None:
        tree = ast.parse(Path(v2_acceptance.__file__).read_text(encoding="utf-8"))
        imported: list[str] = []
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                imported.extend(alias.name for alias in node.names)
            elif isinstance(node, ast.ImportFrom):
                module = node.module or ""
                imported.append(module)
                if module == "shadow":
                    imported.extend(f"shadow.{alias.name}" for alias in node.names)
        forbidden = ("shadow.cloudrun_job", "shadow.scheduler", "shadow.sizing", "shadow.ledger")
        for name in forbidden:
            self.assertFalse(
                any(item == name or item.startswith(name + ".") for item in imported),
                msg=f"forbidden direct import: {name}",
            )

    def test_forbidden_modules_are_not_bound_in_module_namespace(self) -> None:
        for name in ("cloudrun_job", "scheduler", "sizing", "ledger"):
            self.assertFalse(hasattr(v2_acceptance, name), msg=name)


if __name__ == "__main__":
    unittest.main()
