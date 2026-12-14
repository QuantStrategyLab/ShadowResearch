"""Tests for the read-only V2 market-data feeder and its SHA-pinned dependency."""

from __future__ import annotations

import contextlib
import hashlib
import importlib.metadata
import io
import json
import os
from datetime import date, timedelta
from pathlib import Path
import re
import shutil
import stat
import sys
import tempfile
import threading
import tomllib
from typing import Any
import unittest
from unittest import mock

_REPO_ROOT = Path(__file__).resolve().parents[1]
_SRC = str(_REPO_ROOT / "src")
if _SRC not in sys.path:
    sys.path.insert(0, _SRC)

import quant_platform_kit
from quant_platform_kit.risk import v2_policy as qpk_v2_policy
from quant_platform_kit.risk.v2_policy import load_v2_policy

from shadow.calendar_consumer import resolve_session
from shadow.feeder import select_tiingo_adj_close_row
from shadow.feeder_live import SourceThrottledError, TiingoDailyAdapter
from shadow.v2_feeder import (
    DEFAULT_CHAIN_ID,
    V2FeederError,
    _publish_archive,
    _stage_archive,
    append_v2_lane_record,
    build_v2_feeder_inputs,
    build_v2_feeder_plan,
    compose_calendar_specs,
    derive_required_symbols,
    dry_run_v2_feeder,
    load_calendar_spec,
    load_payloads,
    main,
    replay_v2_lane,
)
from shadow.ots import build_synthetic_ots_fixture
from shadow.v2_lane import V2ShadowLane

REPO_ROOT = _REPO_ROOT
PYPROJECT = REPO_ROOT / "pyproject.toml"
PINNED_SHA = "748f63944ff156b102ac5577e9d74c2f81f86462"
PIN_URL = (
    "git+https://github.com/QuantStrategyLab/QuantPlatformKit.git@" + PINNED_SHA
)
FIRST_SIGNAL = "2026-05-29"
SECOND_SIGNAL = "2026-06-30"
MID_MONTH_SIGNAL = "2026-06-15"
HOLIDAY_SIGNAL = "2026-07-03"
WEEKEND_SIGNAL = "2026-06-13"

_SESSION_CACHE: dict[tuple[str, str, str], list[str]] = {}


def _sessions_between(start: str, end: str, calendar: dict) -> list[str]:
    calendar_key = str(calendar.get("spec_digest") or json.dumps(calendar, sort_keys=True))
    key = (start, end, calendar_key)
    cached = _SESSION_CACHE.get(key)
    if cached is not None:
        return cached
    sessions: list[str] = []
    cursor = date.fromisoformat(start)
    limit = date.fromisoformat(end)
    while cursor <= limit:
        if resolve_session("XNYS", cursor.isoformat(), spec=calendar)["is_trading_day"]:
            sessions.append(cursor.isoformat())
        cursor += timedelta(days=1)
    _SESSION_CACHE[key] = sessions
    return sessions


class _PayloadBuilder:
    def __init__(self, calendar: dict, end: str = "2026-07-10") -> None:
        self.calendar = calendar
        self._base_sessions = _sessions_between("2025-01-01", end, calendar)

    def build(
        self,
        *,
        missing: set[tuple[str, str]] | None = None,
        zero_close: set[tuple[str, str]] | None = None,
        bad_split: set[tuple[str, str]] | None = None,
        symbols: tuple[str, ...] | None = None,
    ) -> dict[str, bytes]:
        wanted = symbols or derive_required_symbols(load_v2_policy())
        missing = missing or set()
        zero_close = zero_close or set()
        bad_split = bad_split or set()
        payloads: dict[str, bytes] = {}
        for symbol_index, symbol in enumerate(wanted):
            rows: list[dict[str, object]] = []
            for index, session_date in enumerate(self._base_sessions):
                if (symbol, session_date) in missing:
                    continue
                price = 100.0 + 10.0 * symbol_index + (index + 1) * 0.08
                price += 0.001 * symbol_index * (index + 1)
                adjusted = 0.0 if (symbol, session_date) in zero_close else round(price, 6)
                rows.append(
                    {
                        "date": f"{session_date}T00:00:00.000Z",
                        "close": round(price, 6),
                        "adjClose": adjusted,
                        "divCash": 0.0,
                        "splitFactor": 0.0
                        if (symbol, session_date) in bad_split
                        else 1.0,
                    }
                )
            payloads[symbol] = json.dumps(rows, separators=(",", ":")).encode("utf-8")
        return payloads

    def truncated(self, payloads: dict[str, bytes], signal_date: str) -> dict[str, bytes]:
        truncated: dict[str, bytes] = {}
        for symbol, raw in payloads.items():
            rows = [
                row
                for row in json.loads(raw.decode("utf-8"))
                if str(row["date"])[:10] <= signal_date
            ]
            truncated[symbol] = json.dumps(rows, separators=(",", ":")).encode("utf-8")
        return truncated


def _write_fixtures(root: Path, payloads: dict[str, bytes], signal_date: str | None = None) -> Path:
    target = root / signal_date if signal_date is not None else root
    target.mkdir(parents=True, exist_ok=True)
    for symbol, raw in payloads.items():
        (target / f"{symbol}.json").write_bytes(raw)
    return target


def _read_json(path: Path) -> dict:
    return json.loads(path.read_text(encoding="utf-8"))


def _tree_snapshot(root: Path) -> dict[str, bytes | None]:
    if not root.exists():
        return {}
    snapshot: dict[str, bytes | None] = {}
    for entry in sorted(root.rglob("*")):
        relative = str(entry.relative_to(root))
        snapshot[relative] = entry.read_bytes() if entry.is_file() else None
    return snapshot


def _mutate_payload_row(
    payloads: dict[str, bytes],
    symbol: str,
    session_date: str,
    mutate,
) -> dict[str, bytes]:
    updated = dict(payloads)
    rows = json.loads(updated[symbol].decode("utf-8"))
    for row in rows:
        if str(row["date"])[:10] == session_date:
            mutate(row)
            break
    else:
        raise AssertionError(f"fixture has no {symbol} row for {session_date}")
    updated[symbol] = json.dumps(rows, separators=(",", ":")).encode("utf-8")
    return updated


def _set_tree_readonly(root: Path) -> None:
    entries: list[Path] = [root]
    for current, directories, files in os.walk(root):
        entries.extend(Path(current) / name for name in directories)
        entries.extend(Path(current) / name for name in files)
    for entry in reversed(entries):
        os.chmod(entry, 0o555 if entry.is_dir() else 0o444)


def _restore_tree_permissions(root: Path) -> None:
    if not root.exists():
        return
    for current, directories, files in os.walk(root):
        os.chmod(current, 0o755)
        for name in directories:
            os.chmod(Path(current) / name, 0o755)
        for name in files:
            os.chmod(Path(current) / name, 0o644)


class _FeederTestBase(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.calendar = load_calendar_spec()
        cls.spec = load_v2_policy()
        cls.builder = _PayloadBuilder(cls.calendar)
        cls.symbols = derive_required_symbols(cls.spec)
        cls.payloads = cls.builder.build(symbols=cls.symbols)

    def setUp(self) -> None:
        self._temporary = tempfile.TemporaryDirectory()
        self.addCleanup(self._temporary.cleanup)
        self.root = Path(self._temporary.name)
        self.lane_dir = self.root / "lane"
        self.fixtures_dir = _write_fixtures(self.root / "fixtures", self.payloads)

    def assert_no_lane_writes(self) -> None:
        self.assertFalse(self.lane_dir.exists())
        self.assert_no_ledger_or_archive_writes()

    def assert_no_ledger_or_archive_writes(self) -> None:
        self.assertFalse((self.lane_dir / "records.jsonl").exists())
        self.assertFalse((self.lane_dir / "head.json").exists())
        self.assertFalse((self.lane_dir / "archive").exists())


class PackagingPinTests(unittest.TestCase):
    def test_quant_platform_kit_imports_from_the_formal_dependency(self) -> None:
        module_path = Path(quant_platform_kit.__file__).resolve()
        self.assertTrue(module_path.is_file())
        self.assertFalse(module_path.is_relative_to(REPO_ROOT / "src"))
        direct_url_raw = importlib.metadata.distribution("quant-platform-kit").read_text(
            "direct_url.json"
        )
        self.assertIsNotNone(direct_url_raw)
        direct_url = json.loads(direct_url_raw)
        self.assertEqual(direct_url.get("vcs_info", {}).get("commit_id"), PINNED_SHA)
        self.assertTrue(callable(qpk_v2_policy.load_v2_policy))
        self.assertTrue(callable(qpk_v2_policy.build_v2_shadow_candidate))
        self.assertTrue(callable(qpk_v2_policy.verify_v2_shadow_candidate))
        self.assertTrue(callable(qpk_v2_policy.verify_v2_shadow_envelope))
        self.assertEqual(len(qpk_v2_policy.GENESIS_PREV_RECORD_SHA256), 64)

    def test_pyproject_pins_exact_forty_character_commit_sha(self) -> None:
        document = tomllib.loads(PYPROJECT.read_text(encoding="utf-8"))
        self.assertEqual(document["build-system"]["build-backend"], "setuptools.build_meta")
        self.assertIn("setuptools>=68", document["build-system"]["requires"])
        project = document["project"]
        self.assertEqual(project["name"], "shadow-research")
        self.assertEqual(project["version"], "0.1.0")
        self.assertEqual(project["requires-python"], ">=3.12")
        dependencies = project["dependencies"]
        pin_lines = [item for item in dependencies if "quant-platform-kit" in item]
        self.assertEqual(len(pin_lines), 1)
        match = re.fullmatch(
            r"quant-platform-kit @ " + re.escape(PIN_URL),
            pin_lines[0].strip(),
        )
        self.assertIsNotNone(match)
        sha = re.search(r"@([0-9a-f]{40})$", pin_lines[0]).group(1)
        self.assertEqual(sha, PINNED_SHA)
        self.assertEqual(len(sha), 40)
        self.assertEqual(
            document["tool"]["setuptools"]["package-dir"], {"": "src"}
        )
        self.assertEqual(
            document["tool"]["setuptools"]["packages"]["find"]["where"], ["src"]
        )


class AppendAndHysteresisTests(_FeederTestBase):
    def test_genesis_and_multi_month_append_propagate_hysteresis(self) -> None:
        first = append_v2_lane_record(
            lane_dir=self.lane_dir,
            signal_date=FIRST_SIGNAL,
            spec=self.spec,
            payloads=self.payloads,
            calendar_spec=self.calendar,
            prior_regime_risk_on=True,
        )
        self.assertEqual(first["schema"], "qsl.v2_feeder_result.v1")
        self.assertEqual(first["status"], "appended")
        self.assertEqual(first["mode"], "append")
        self.assertEqual(first["head"]["count"], 1)
        self.assertEqual(first["chain_id"], DEFAULT_CHAIN_ID)
        self.assertFalse(first["clock_started"])
        self.assertEqual(first["orders_placed"], 0)
        self.assertFalse(first["kelly_applied"])
        self.assertFalse(first["envelope"]["clock_started"])
        self.assertEqual(first["envelope"]["orders_placed"], 0)
        self.assertFalse(first["envelope"]["kelly_applied"])

        second = append_v2_lane_record(
            lane_dir=self.lane_dir,
            signal_date=SECOND_SIGNAL,
            spec=self.spec,
            payloads=self.payloads,
            calendar_spec=self.calendar,
        )
        self.assertEqual(second["head"]["count"], 2)
        self.assertEqual(
            second["prior_regime_risk_on"],
            first["envelope"]["regime"]["risk_on"],
        )
        self.assertEqual(
            second["prev_record_sha256"], first["envelope_sha256"]
        )
        records = V2ShadowLane(self.lane_dir).replay()
        self.assertEqual(
            [record["envelope"]["signal_date"] for record in records],
            [FIRST_SIGNAL, SECOND_SIGNAL],
        )
        self.assertEqual(
            records[1]["envelope"]["prev_record_sha256"],
            records[0]["envelope"]["envelope_sha256"],
        )
        for record in records:
            self.assertFalse(record["envelope"]["clock_started"])
            self.assertEqual(record["envelope"]["orders_placed"], 0)
            self.assertFalse(record["envelope"]["kelly_applied"])

        archive = self.lane_dir / "archive" / FIRST_SIGNAL
        manifest = _read_json(archive / "manifest.json")
        self.assertEqual(manifest["schema"], "qsl.v2_feeder_archive.v1")
        self.assertEqual(manifest["signal_date"], FIRST_SIGNAL)
        self.assertEqual(manifest["spec_digest"], self.spec.spec_digest)
        self.assertEqual(manifest["chain_id"], DEFAULT_CHAIN_ID)
        self.assertEqual(
            manifest["required_symbols"], list(self.symbols)
        )
        self.assertEqual(
            set(manifest["payload_sha256"]), set(self.symbols)
        )
        for symbol in self.symbols:
            raw = (archive / f"{symbol}.json").read_bytes()
            self.assertEqual(
                hashlib.sha256(raw).hexdigest(),
                manifest["payload_sha256"][symbol],
            )
            self.assertEqual(raw, self.payloads[symbol])
        self.assertEqual(len(manifest["normalized_inputs"]["spy_daily_closes"]), 200)
        self.assertEqual(len(manifest["normalized_inputs"]["month_end_sessions"]), 13)

    def test_genesis_requires_explicit_prior_regime(self) -> None:
        with self.assertRaises(V2FeederError):
            append_v2_lane_record(
                lane_dir=self.lane_dir,
                signal_date=FIRST_SIGNAL,
                spec=self.spec,
                payloads=self.payloads,
                calendar_spec=self.calendar,
                prior_regime_risk_on=None,
            )
        self.assert_no_lane_writes()

    def test_prior_regime_mismatch_fails_closed_with_zero_writes(self) -> None:
        append_v2_lane_record(
            lane_dir=self.lane_dir,
            signal_date=FIRST_SIGNAL,
            spec=self.spec,
            payloads=self.payloads,
            calendar_spec=self.calendar,
            prior_regime_risk_on=True,
        )
        records_before = (self.lane_dir / "records.jsonl").read_bytes()
        with self.assertRaises(V2FeederError):
            append_v2_lane_record(
                lane_dir=self.lane_dir,
                signal_date=SECOND_SIGNAL,
                spec=self.spec,
                payloads=self.payloads,
                calendar_spec=self.calendar,
                prior_regime_risk_on=False,
            )
        self.assertEqual((self.lane_dir / "records.jsonl").read_bytes(), records_before)
        self.assertFalse((self.lane_dir / "archive" / SECOND_SIGNAL).exists())

    def test_non_increasing_signal_date_is_rejected(self) -> None:
        append_v2_lane_record(
            lane_dir=self.lane_dir,
            signal_date=SECOND_SIGNAL,
            spec=self.spec,
            payloads=self.payloads,
            calendar_spec=self.calendar,
            prior_regime_risk_on=True,
        )
        with self.assertRaises(V2FeederError):
            append_v2_lane_record(
                lane_dir=self.lane_dir,
                signal_date=SECOND_SIGNAL,
                spec=self.spec,
                payloads=self.payloads,
                calendar_spec=self.calendar,
            )
        with self.assertRaises(V2FeederError):
            append_v2_lane_record(
                lane_dir=self.lane_dir,
                signal_date=FIRST_SIGNAL,
                spec=self.spec,
                payloads=self.payloads,
                calendar_spec=self.calendar,
            )
        self.assertEqual(V2ShadowLane(self.lane_dir).status()["count"], 1)

    def test_spec_digest_change_is_rejected(self) -> None:
        append_v2_lane_record(
            lane_dir=self.lane_dir,
            signal_date=FIRST_SIGNAL,
            spec=self.spec,
            payloads=self.payloads,
            calendar_spec=self.calendar,
            prior_regime_risk_on=True,
        )
        document = json.loads(
            qpk_v2_policy.DEFAULT_V2_POLICY_PATH.read_text(encoding="utf-8")
        )
        document["created_at"] = "2026-12-04"
        changed_path = self.root / "changed-policy.json"
        changed_path.write_text(json.dumps(document), encoding="utf-8")
        changed_spec = load_v2_policy(changed_path)
        self.assertNotEqual(changed_spec.spec_digest, self.spec.spec_digest)
        with self.assertRaises(V2FeederError):
            append_v2_lane_record(
                lane_dir=self.lane_dir,
                signal_date=SECOND_SIGNAL,
                spec=changed_spec,
                payloads=self.payloads,
                calendar_spec=self.calendar,
            )
        self.assertEqual(V2ShadowLane(self.lane_dir).status()["count"], 1)

    def test_publish_failure_does_not_commit_a_record(self) -> None:
        with mock.patch(
            "shadow.v2_feeder._publish_archive",
            side_effect=OSError("simulated disk failure"),
        ):
            with self.assertRaises(OSError):
                append_v2_lane_record(
                    lane_dir=self.lane_dir,
                    signal_date=FIRST_SIGNAL,
                    spec=self.spec,
                    payloads=self.payloads,
                    calendar_spec=self.calendar,
                    prior_regime_risk_on=True,
                )
        self.assert_no_ledger_or_archive_writes()

    def test_lane_append_failure_rolls_back_published_archive(self) -> None:
        with mock.patch.object(
            V2ShadowLane,
            "append",
            side_effect=RuntimeError("simulated append failure"),
        ):
            with self.assertRaises(RuntimeError):
                append_v2_lane_record(
                    lane_dir=self.lane_dir,
                    signal_date=FIRST_SIGNAL,
                    spec=self.spec,
                    payloads=self.payloads,
                    calendar_spec=self.calendar,
                    prior_regime_risk_on=True,
                )
        self.assert_no_ledger_or_archive_writes()

    def test_interrupted_head_write_recovers_on_next_append_while_read_paths_stay_strict(self) -> None:
        with mock.patch.object(
            V2ShadowLane,
            "_write_head",
            side_effect=OSError("simulated head write failure"),
        ):
            with self.assertRaises(OSError):
                append_v2_lane_record(
                    lane_dir=self.lane_dir,
                    signal_date=FIRST_SIGNAL,
                    spec=self.spec,
                    payloads=self.payloads,
                    calendar_spec=self.calendar,
                    prior_regime_risk_on=True,
                )
        head_path = self.lane_dir / "head.json"
        self.assertFalse(head_path.exists())
        self.assertTrue((self.lane_dir / "records.jsonl").is_file())
        self.assertTrue((self.lane_dir / "archive" / FIRST_SIGNAL).is_dir())

        with self.assertRaises(V2FeederError):
            dry_run_v2_feeder(
                signal_date=MID_MONTH_SIGNAL,
                lane_dir=self.lane_dir,
                spec=self.spec,
                payloads=self.payloads,
                calendar_spec=self.calendar,
            )
        with self.assertRaises(V2FeederError):
            replay_v2_lane(self.lane_dir, spec=self.spec, calendar_spec=self.calendar)
        self.assertFalse(head_path.exists())

        real_write_head = V2ShadowLane._write_head
        write_calls = 0

        def fail_on_second_write(
            lane_self: V2ShadowLane, head: dict[str, Any]
        ) -> None:
            nonlocal write_calls
            write_calls += 1
            if write_calls == 2:
                raise OSError("simulated second head write failure")
            real_write_head(lane_self, head)

        with mock.patch.object(
            V2ShadowLane,
            "_write_head",
            autospec=True,
            side_effect=fail_on_second_write,
        ):
            with self.assertRaises(OSError):
                append_v2_lane_record(
                    lane_dir=self.lane_dir,
                    signal_date=MID_MONTH_SIGNAL,
                    spec=self.spec,
                    payloads=self.payloads,
                    calendar_spec=self.calendar,
                )
        stale_head = json.loads(head_path.read_text(encoding="utf-8"))
        self.assertEqual(stale_head["count"], 1)

        with self.assertRaises(V2FeederError):
            replay_v2_lane(self.lane_dir, spec=self.spec, calendar_spec=self.calendar)

        appended = append_v2_lane_record(
            lane_dir=self.lane_dir,
            signal_date=SECOND_SIGNAL,
            spec=self.spec,
            payloads=self.payloads,
            calendar_spec=self.calendar,
        )
        self.assertEqual(appended["head"]["count"], 3)
        replayed = replay_v2_lane(
            self.lane_dir, spec=self.spec, calendar_spec=self.calendar
        )
        self.assertTrue(replayed["bit_for_bit_match"])
        self.assertEqual(replayed["records"], 3)

    def test_interrupted_head_tmp_recovers_on_next_append_while_stray_tmp_is_rejected(
        self,
    ) -> None:
        real_replace = os.replace

        def fail_head_replace(src: Any, dst: Any) -> None:
            if Path(dst).name == "head.json":
                raise OSError("simulated head replace failure")
            real_replace(src, dst)

        with mock.patch("shadow.v2_lane.os.replace", side_effect=fail_head_replace):
            with self.assertRaises(OSError):
                append_v2_lane_record(
                    lane_dir=self.lane_dir,
                    signal_date=FIRST_SIGNAL,
                    spec=self.spec,
                    payloads=self.payloads,
                    calendar_spec=self.calendar,
                    prior_regime_risk_on=True,
                )
        head_tmp = self.lane_dir / "head.json.tmp"
        self.assertTrue(head_tmp.is_file())
        self.assertFalse((self.lane_dir / "head.json").exists())
        self.assertTrue((self.lane_dir / "records.jsonl").is_file())

        with self.assertRaises(V2FeederError):
            dry_run_v2_feeder(
                signal_date=MID_MONTH_SIGNAL,
                lane_dir=self.lane_dir,
                spec=self.spec,
                payloads=self.payloads,
                calendar_spec=self.calendar,
            )
        with self.assertRaises(V2FeederError):
            replay_v2_lane(self.lane_dir, spec=self.spec, calendar_spec=self.calendar)
        self.assertTrue(head_tmp.is_file())

        appended = append_v2_lane_record(
            lane_dir=self.lane_dir,
            signal_date=MID_MONTH_SIGNAL,
            spec=self.spec,
            payloads=self.payloads,
            calendar_spec=self.calendar,
        )
        self.assertEqual(appended["head"]["count"], 2)
        self.assertFalse(head_tmp.exists())
        replayed = replay_v2_lane(
            self.lane_dir, spec=self.spec, calendar_spec=self.calendar
        )
        self.assertTrue(replayed["bit_for_bit_match"])
        self.assertEqual(replayed["records"], 2)

        stray_lane = self.root / "stray-head-tmp-lane"
        stray_lane.mkdir()
        (stray_lane / "head.json.tmp").write_text("{}\n", encoding="utf-8")
        before = _tree_snapshot(stray_lane)
        with self.assertRaises(V2FeederError):
            append_v2_lane_record(
                lane_dir=stray_lane,
                signal_date=FIRST_SIGNAL,
                spec=self.spec,
                payloads=self.payloads,
                calendar_spec=self.calendar,
                prior_regime_risk_on=True,
            )
        self.assertEqual(_tree_snapshot(stray_lane), before)

    def test_pre_record_interrupted_archive_recovers_on_next_append_while_read_paths_stay_strict(
        self,
    ) -> None:
        genesis_plan = build_v2_feeder_plan(
            signal_date=FIRST_SIGNAL,
            lane_dir=self.lane_dir,
            spec=self.spec,
            payloads=self.payloads,
            calendar_spec=self.calendar,
            prior_regime_risk_on=True,
        )
        staging, final_dir = _stage_archive(self.lane_dir, genesis_plan)
        _publish_archive(staging, final_dir)
        stale_stage = self.lane_dir / "archive" / ".staging-crashed"
        stale_stage.mkdir()
        self.assertTrue(final_dir.is_dir())
        self.assertFalse((self.lane_dir / "records.jsonl").exists())

        with self.assertRaises(V2FeederError):
            dry_run_v2_feeder(
                signal_date=FIRST_SIGNAL,
                lane_dir=self.lane_dir,
                spec=self.spec,
                payloads=self.payloads,
                calendar_spec=self.calendar,
                prior_regime_risk_on=True,
            )
        self.assertTrue(final_dir.is_dir())
        self.assertTrue(stale_stage.is_dir())

        first = append_v2_lane_record(
            lane_dir=self.lane_dir,
            signal_date=FIRST_SIGNAL,
            spec=self.spec,
            payloads=self.payloads,
            calendar_spec=self.calendar,
            prior_regime_risk_on=True,
        )
        self.assertEqual(first["head"]["count"], 1)
        self.assertFalse(stale_stage.exists())

        next_plan = build_v2_feeder_plan(
            signal_date=MID_MONTH_SIGNAL,
            lane_dir=self.lane_dir,
            spec=self.spec,
            payloads=self.payloads,
            calendar_spec=self.calendar,
        )
        staging_two, final_two = _stage_archive(self.lane_dir, next_plan)
        _publish_archive(staging_two, final_two)
        with self.assertRaises(V2FeederError):
            replay_v2_lane(self.lane_dir, spec=self.spec, calendar_spec=self.calendar)
        with self.assertRaises(V2FeederError):
            dry_run_v2_feeder(
                signal_date=SECOND_SIGNAL,
                lane_dir=self.lane_dir,
                spec=self.spec,
                payloads=self.payloads,
                calendar_spec=self.calendar,
            )
        self.assertTrue(final_two.is_dir())

        second = append_v2_lane_record(
            lane_dir=self.lane_dir,
            signal_date=SECOND_SIGNAL,
            spec=self.spec,
            payloads=self.payloads,
            calendar_spec=self.calendar,
        )
        self.assertEqual(second["head"]["count"], 2)
        self.assertFalse(final_two.exists())
        replayed = replay_v2_lane(
            self.lane_dir, spec=self.spec, calendar_spec=self.calendar
        )
        self.assertTrue(replayed["bit_for_bit_match"])
        self.assertEqual(replayed["records"], 2)

        tampered_plan = build_v2_feeder_plan(
            signal_date="2026-07-10",
            lane_dir=self.lane_dir,
            spec=self.spec,
            payloads=self.payloads,
            calendar_spec=self.calendar,
        )
        t_staging, t_final = _stage_archive(self.lane_dir, tampered_plan)
        _publish_archive(t_staging, t_final)
        spy_archive = t_final / "SPY.json"
        spy_archive.write_bytes(b"corrupted")
        with self.assertRaises(V2FeederError):
            append_v2_lane_record(
                lane_dir=self.lane_dir,
                signal_date="2026-07-10",
                spec=self.spec,
                payloads=self.payloads,
                calendar_spec=self.calendar,
            )
        self.assertTrue(t_final.is_dir())

    def test_concurrent_append_holds_writer_lock_across_publish_and_append(self) -> None:
        append_v2_lane_record(
            lane_dir=self.lane_dir,
            signal_date=FIRST_SIGNAL,
            spec=self.spec,
            payloads=self.payloads,
            calendar_spec=self.calendar,
            prior_regime_risk_on=True,
        )
        real_append = V2ShadowLane.append
        publish_reached = threading.Event()
        allow_commit = threading.Event()
        errors: list[BaseException] = []
        results: list[dict[str, Any]] = []

        def paused_append(
            lane_self: V2ShadowLane, envelope: Any, payload: Any
        ) -> dict[str, Any]:
            if envelope.get("signal_date") == MID_MONTH_SIGNAL:
                publish_reached.set()
                self.assertTrue(allow_commit.wait(timeout=5.0))
            return real_append(lane_self, envelope, payload)

        def writer_two() -> None:
            try:
                results.append(
                    append_v2_lane_record(
                        lane_dir=self.lane_dir,
                        signal_date=SECOND_SIGNAL,
                        spec=self.spec,
                        payloads=self.payloads,
                        calendar_spec=self.calendar,
                    )
                )
            except BaseException as exc:  # pragma: no cover - surfaced below
                errors.append(exc)

        with mock.patch.object(
            V2ShadowLane, "append", autospec=True, side_effect=paused_append
        ):
            thread_one_err: list[BaseException] = []

            def writer_one() -> None:
                try:
                    results.append(
                        append_v2_lane_record(
                            lane_dir=self.lane_dir,
                            signal_date=MID_MONTH_SIGNAL,
                            spec=self.spec,
                            payloads=self.payloads,
                            calendar_spec=self.calendar,
                        )
                    )
                except BaseException as exc:  # pragma: no cover - surfaced below
                    thread_one_err.append(exc)

            t1 = threading.Thread(target=writer_one)
            t2 = threading.Thread(target=writer_two)
            t1.start()
            self.assertTrue(publish_reached.wait(timeout=5.0))
            t2.start()
            # Give writer 2 a moment to contend on the common writer lock; it must block
            # instead of deleting writer 1's just-published archive.
            t2.join(timeout=0.1)
            self.assertTrue(t2.is_alive())
            self.assertTrue((self.lane_dir / "archive" / MID_MONTH_SIGNAL).is_dir())
            allow_commit.set()
            t1.join(timeout=5.0)
            t2.join(timeout=5.0)

        self.assertEqual(thread_one_err, [])
        self.assertEqual(errors, [])
        self.assertEqual(sorted(item["head"]["count"] for item in results), [2, 3])
        replayed = replay_v2_lane(
            self.lane_dir, spec=self.spec, calendar_spec=self.calendar
        )
        self.assertTrue(replayed["bit_for_bit_match"])
        self.assertEqual(replayed["records"], 3)

    def test_production_and_sh1_chain_ids_are_rejected(self) -> None:
        for chain_id in (
            "prod-sh2-v2",
            "PROD-SH2-V2",
            "prod-anything",
            "drill-sh1-v1",
            "../escape",
            "a/b",
            "has space",
            ".hidden",
        ):
            with self.subTest(chain_id=chain_id):
                with self.assertRaises(V2FeederError):
                    append_v2_lane_record(
                        lane_dir=self.lane_dir,
                        signal_date=FIRST_SIGNAL,
                        chain_id=chain_id,
                        spec=self.spec,
                        payloads=self.payloads,
                        calendar_spec=self.calendar,
                        prior_regime_risk_on=True,
                    )
                self.assert_no_lane_writes()


class CausalConstructionTests(_FeederTestBase):
    def test_future_payload_rows_do_not_change_output(self) -> None:
        with_future = dry_run_v2_feeder(
            signal_date=SECOND_SIGNAL,
            spec=self.spec,
            payloads=self.payloads,
            calendar_spec=self.calendar,
            prior_regime_risk_on=True,
        )
        truncated = self.builder.truncated(self.payloads, SECOND_SIGNAL)
        without_future = dry_run_v2_feeder(
            signal_date=SECOND_SIGNAL,
            spec=self.spec,
            payloads=truncated,
            calendar_spec=self.calendar,
            prior_regime_risk_on=True,
        )
        self.assertEqual(
            with_future["envelope_sha256"], without_future["envelope_sha256"]
        )
        self.assertEqual(
            with_future["payload_sha256"], without_future["payload_sha256"]
        )
        self.assertEqual(with_future["mode"], "dry-run")
        self.assertTrue(with_future["is_valid"])

    def test_missing_signal_date_fails_closed(self) -> None:
        payloads = self.builder.build(missing={("SHY", SECOND_SIGNAL)})
        with self.assertRaises(V2FeederError):
            append_v2_lane_record(
                lane_dir=self.lane_dir,
                signal_date=SECOND_SIGNAL,
                spec=self.spec,
                payloads=payloads,
                calendar_spec=self.calendar,
                prior_regime_risk_on=True,
            )
        self.assert_no_lane_writes()

    def test_missing_intermediate_xnys_day_fails_closed(self) -> None:
        payloads = self.builder.build(missing={("SPY", "2026-03-02")})
        with self.assertRaises(V2FeederError):
            append_v2_lane_record(
                lane_dir=self.lane_dir,
                signal_date=SECOND_SIGNAL,
                spec=self.spec,
                payloads=payloads,
                calendar_spec=self.calendar,
                prior_regime_risk_on=True,
            )
        self.assert_no_lane_writes()

    def test_missing_month_end_fails_closed(self) -> None:
        payloads = self.builder.build(missing={("QQQ", "2026-01-30")})
        with self.assertRaises(V2FeederError):
            append_v2_lane_record(
                lane_dir=self.lane_dir,
                signal_date=SECOND_SIGNAL,
                spec=self.spec,
                payloads=payloads,
                calendar_spec=self.calendar,
                prior_regime_risk_on=True,
            )
        self.assert_no_lane_writes()

    def test_non_positive_close_and_invalid_split_factor_fail_closed(self) -> None:
        zero_payloads = self.builder.build(zero_close={("SPY", "2026-04-01")})
        with self.assertRaises(V2FeederError):
            dry_run_v2_feeder(
                signal_date=SECOND_SIGNAL,
                spec=self.spec,
                payloads=zero_payloads,
                calendar_spec=self.calendar,
                prior_regime_risk_on=True,
            )
        split_payloads = self.builder.build(bad_split={("QQQ", "2026-01-30")})
        with self.assertRaises(V2FeederError):
            dry_run_v2_feeder(
                signal_date=SECOND_SIGNAL,
                spec=self.spec,
                payloads=split_payloads,
                calendar_spec=self.calendar,
                prior_regime_risk_on=True,
            )

    def test_partial_corporate_action_fields_fail_closed(self) -> None:
        payloads = dict(self.payloads)
        rows = json.loads(payloads["QQQ"].decode("utf-8"))
        for row in rows:
            if str(row["date"])[:10] == "2026-01-30":
                row.pop("splitFactor", None)
                break
        else:
            self.fail("expected month-end row is missing from the fixture")
        payloads["QQQ"] = json.dumps(rows, separators=(",", ":")).encode("utf-8")
        with self.assertRaises(V2FeederError):
            dry_run_v2_feeder(
                signal_date=SECOND_SIGNAL,
                spec=self.spec,
                payloads=payloads,
                calendar_spec=self.calendar,
                prior_regime_risk_on=True,
            )


class MidMonthTests(_FeederTestBase):
    def test_mid_month_daily_runs_through_signal_but_monthly_stops_at_prior_month(self) -> None:
        mid = build_v2_feeder_inputs(
            signal_date=MID_MONTH_SIGNAL,
            spec=self.spec,
            payloads=self.payloads,
            calendar_spec=self.calendar,
        )
        month_end = build_v2_feeder_inputs(
            signal_date=SECOND_SIGNAL,
            spec=self.spec,
            payloads=self.payloads,
            calendar_spec=self.calendar,
        )
        self.assertEqual(len(mid.spy_daily_closes), 200)
        self.assertEqual(len(month_end.spy_daily_closes), 200)
        self.assertEqual(mid.spy_sessions[-1], MID_MONTH_SIGNAL)
        self.assertEqual(month_end.spy_sessions[-1], SECOND_SIGNAL)
        self.assertEqual(mid.month_end_sessions[-1], "2026-05-29")
        self.assertEqual(month_end.month_end_sessions[-1], SECOND_SIGNAL)
        self.assertEqual(len(mid.month_end_sessions), 13)
        self.assertEqual(len(month_end.month_end_sessions), 13)
        self.assertEqual(len(mid.monthly_total_returns["SPY"]), 12)
        self.assertEqual(len(month_end.monthly_total_returns["SPY"]), 12)
        self.assertNotEqual(
            mid.monthly_total_returns["SPY"],
            month_end.monthly_total_returns["SPY"],
        )

        all_sessions = _sessions_between("2025-01-01", MID_MONTH_SIGNAL, self.calendar)
        expected_last = round(
            100.0 + 10.0 * self.symbols.index("SPY") + len(all_sessions) * 0.08
            + 0.001 * self.symbols.index("SPY") * len(all_sessions),
            6,
        )
        self.assertAlmostEqual(mid.spy_daily_closes[-1], expected_last, places=6)


class ReplayTests(_FeederTestBase):
    def _append_two(self) -> None:
        append_v2_lane_record(
            lane_dir=self.lane_dir,
            signal_date=FIRST_SIGNAL,
            spec=self.spec,
            payloads=self.payloads,
            calendar_spec=self.calendar,
            prior_regime_risk_on=True,
        )
        append_v2_lane_record(
            lane_dir=self.lane_dir,
            signal_date=SECOND_SIGNAL,
            spec=self.spec,
            payloads=self.payloads,
            calendar_spec=self.calendar,
        )

    def test_offline_replay_is_bit_for_bit(self) -> None:
        self._append_two()
        result = replay_v2_lane(self.lane_dir, spec=self.spec, calendar_spec=self.calendar)
        self.assertEqual(result["schema"], "qsl.v2_feeder_replay.v1")
        self.assertTrue(result["bit_for_bit_match"])
        self.assertEqual(result["records"], 2)
        self.assertEqual(result["signal_dates"], [FIRST_SIGNAL, SECOND_SIGNAL])
        self.assertEqual(result["chain_id"], DEFAULT_CHAIN_ID)

    def test_tampered_archive_payload_is_rejected(self) -> None:
        self._append_two()
        path = self.lane_dir / "archive" / FIRST_SIGNAL / "SPY.json"
        path.write_bytes(path.read_bytes() + b"\n")
        with self.assertRaises(V2FeederError):
            replay_v2_lane(self.lane_dir, spec=self.spec, calendar_spec=self.calendar)

    def test_tampered_normalized_manifest_inputs_are_rejected(self) -> None:
        self._append_two()
        path = self.lane_dir / "archive" / FIRST_SIGNAL / "manifest.json"
        manifest = _read_json(path)
        manifest["normalized_inputs"]["spy_daily_closes"][0] = "1"
        path.write_text(json.dumps(manifest, sort_keys=True), encoding="utf-8")
        with self.assertRaises(V2FeederError):
            replay_v2_lane(self.lane_dir, spec=self.spec, calendar_spec=self.calendar)

    def test_tampered_record_is_rejected(self) -> None:
        self._append_two()
        records_path = self.lane_dir / "records.jsonl"
        lines = records_path.read_text(encoding="utf-8").splitlines()
        entry = json.loads(lines[0])
        entry["envelope"]["orders_placed"] = 1
        lines[0] = json.dumps(entry, separators=(",", ":"))
        records_path.write_text("\n".join(lines) + "\n", encoding="utf-8")
        with self.assertRaises(V2FeederError):
            replay_v2_lane(self.lane_dir, spec=self.spec, calendar_spec=self.calendar)

    def test_missing_archive_payload_is_rejected(self) -> None:
        self._append_two()
        (self.lane_dir / "archive" / SECOND_SIGNAL / "IEF.json").unlink()
        with self.assertRaises(V2FeederError):
            replay_v2_lane(self.lane_dir, spec=self.spec, calendar_spec=self.calendar)

    def test_dry_run_and_replay_do_not_repair_a_stale_head(self) -> None:
        append_v2_lane_record(
            lane_dir=self.lane_dir,
            signal_date=FIRST_SIGNAL,
            spec=self.spec,
            payloads=self.payloads,
            calendar_spec=self.calendar,
            prior_regime_risk_on=True,
        )
        head_path = self.lane_dir / "head.json"
        head_path.unlink()
        with self.assertRaises(V2FeederError):
            dry_run_v2_feeder(
                signal_date=SECOND_SIGNAL,
                lane_dir=self.lane_dir,
                spec=self.spec,
                payloads=self.payloads,
                calendar_spec=self.calendar,
            )
        self.assertFalse(head_path.exists())
        with self.assertRaises(V2FeederError):
            replay_v2_lane(
                self.lane_dir, spec=self.spec, calendar_spec=self.calendar
            )
        self.assertFalse(head_path.exists())

    def test_replay_does_not_repair_a_missing_trailing_newline(self) -> None:
        append_v2_lane_record(
            lane_dir=self.lane_dir,
            signal_date=FIRST_SIGNAL,
            spec=self.spec,
            payloads=self.payloads,
            calendar_spec=self.calendar,
            prior_regime_risk_on=True,
        )
        records_path = self.lane_dir / "records.jsonl"
        original = records_path.read_bytes()
        self.assertTrue(original.endswith(b"\n"))
        records_path.write_bytes(original[:-1])
        result = replay_v2_lane(
            self.lane_dir, spec=self.spec, calendar_spec=self.calendar
        )
        self.assertTrue(result["bit_for_bit_match"])
        self.assertEqual(records_path.read_bytes(), original[:-1])


class LaneDirectoryIsolationTests(_FeederTestBase):
    def _clk01_directory(self) -> Path:
        root = self.root / "clk01-data"
        (root / "ledger").mkdir(parents=True)
        (root / "ledger" / "seq_000000.record.json").write_text("{}\n", encoding="utf-8")
        (root / "state_snapshots").mkdir()
        (root / "reports").mkdir()
        (root / ".chain.lock").write_text("", encoding="utf-8")
        (root / "completeness_000000.json").write_text("{}\n", encoding="utf-8")
        return root

    def _mixed_lane_directory(self) -> Path:
        root = self.root / "mixed-lane"
        root.mkdir()
        (root / "records.jsonl").write_text("", encoding="utf-8")
        (root / "ledger").mkdir()
        return root

    def _unrelated_specs_bundle(self) -> Path:
        root = self.root / "specs" / "csa22-v1"
        root.mkdir(parents=True)
        (root / "calendar.json").write_text("{}\n", encoding="utf-8")
        (root / "manifest.json").write_text("{}\n", encoding="utf-8")
        return root

    def _assert_all_modes_fail_closed(self, lane_dir: Path) -> None:
        before = _tree_snapshot(lane_dir)
        with self.subTest(mode="append"):
            with self.assertRaises(V2FeederError):
                append_v2_lane_record(
                    lane_dir=lane_dir,
                    signal_date=FIRST_SIGNAL,
                    spec=self.spec,
                    payloads=self.payloads,
                    calendar_spec=self.calendar,
                    prior_regime_risk_on=True,
                )
            self.assertEqual(_tree_snapshot(lane_dir), before)
        with self.subTest(mode="dry-run"):
            with self.assertRaises(V2FeederError):
                dry_run_v2_feeder(
                    signal_date=FIRST_SIGNAL,
                    lane_dir=lane_dir,
                    spec=self.spec,
                    payloads=self.payloads,
                    calendar_spec=self.calendar,
                    prior_regime_risk_on=True,
                )
            self.assertEqual(_tree_snapshot(lane_dir), before)
        with self.subTest(mode="replay"):
            with self.assertRaises(V2FeederError):
                replay_v2_lane(
                    lane_dir,
                    spec=self.spec,
                    calendar_spec=self.calendar,
                )
            self.assertEqual(_tree_snapshot(lane_dir), before)

    def test_clk01_style_directory_is_rejected_by_every_mode(self) -> None:
        self._assert_all_modes_fail_closed(self._clk01_directory())

    def test_mixed_v2_and_foreign_entries_are_rejected(self) -> None:
        self._assert_all_modes_fail_closed(self._mixed_lane_directory())

    def test_unrelated_specs_bundle_is_rejected(self) -> None:
        self._assert_all_modes_fail_closed(self._unrelated_specs_bundle())

    def test_reserved_production_path_component_is_rejected_without_creation(self) -> None:
        for component in ("prod-sh2-v2", "prod-other", "PROD-UPPER"):
            lane_dir = self.root / component / "new-lane"
            with self.subTest(component=component):
                with self.assertRaises(V2FeederError):
                    append_v2_lane_record(
                        lane_dir=lane_dir,
                        signal_date=FIRST_SIGNAL,
                        spec=self.spec,
                        payloads=self.payloads,
                        calendar_spec=self.calendar,
                        prior_regime_risk_on=True,
                    )
                self.assertFalse(lane_dir.exists())

    def test_relative_lane_dir_inside_clk01_or_prod_cwd_is_rejected(self) -> None:
        prod_dir = self.root / "prod-sh2-v2"
        prod_dir.mkdir(parents=True)
        clk01_dir = self._clk01_directory()
        prev_cwd = os.getcwd()
        self.addCleanup(os.chdir, prev_cwd)
        for base in (prod_dir, clk01_dir):
            with self.subTest(base=base.name):
                os.chdir(base)
                rel = Path("new-lane")
                with self.assertRaises(V2FeederError):
                    append_v2_lane_record(
                        lane_dir=rel,
                        signal_date=FIRST_SIGNAL,
                        spec=self.spec,
                        payloads=self.payloads,
                        calendar_spec=self.calendar,
                        prior_regime_risk_on=True,
                    )
                self.assertFalse((base / "new-lane").exists())

    def test_orphaned_anchor_or_archive_without_records_blocks_append_and_dry_run(self) -> None:
        for leftover in ("records.jsonl.ots", "anchor.json", "archive"):
            with self.subTest(leftover=leftover):
                lane_dir = self.root / f"orphan-{leftover.replace('.', '_')}"
                lane_dir.mkdir()
                target = lane_dir / leftover
                if leftover == "archive":
                    target.mkdir()
                else:
                    target.write_bytes(b"stale")
                before = _tree_snapshot(lane_dir)
                with self.assertRaises(V2FeederError):
                    append_v2_lane_record(
                        lane_dir=lane_dir,
                        signal_date=FIRST_SIGNAL,
                        spec=self.spec,
                        payloads=self.payloads,
                        calendar_spec=self.calendar,
                        prior_regime_risk_on=True,
                    )
                with self.assertRaises(V2FeederError):
                    dry_run_v2_feeder(
                        signal_date=FIRST_SIGNAL,
                        lane_dir=lane_dir,
                        spec=self.spec,
                        payloads=self.payloads,
                        calendar_spec=self.calendar,
                        prior_regime_risk_on=True,
                    )
                self.assertEqual(_tree_snapshot(lane_dir), before)

    def test_empty_protected_shadow_data_dir_env_is_rejected(self) -> None:
        empty_mount = self.root / "empty-prod-mount"
        empty_mount.mkdir()
        anchor_file = self.root / "anchor-mount" / "trusted_head.json"
        anchor_file.parent.mkdir()
        env_values = [str(empty_mount)]
        case_alias = self.root / "EMPTY-PROD-MOUNT"
        if case_alias.exists() and os.path.samefile(empty_mount, case_alias):
            env_values.append(str(case_alias))
        for env_dir_value in env_values:
            with self.subTest(env_dir_value=env_dir_value):
                with mock.patch.dict(
                    os.environ,
                    {
                        "SHADOW_DATA_DIR": env_dir_value,
                        "SHADOW_TRUSTED_HEAD_ANCHOR_PATH": str(anchor_file),
                    },
                    clear=False,
                ):
                    for target in (empty_mount, empty_mount / "nested", anchor_file.parent):
                        with self.subTest(target=target.name):
                            with self.assertRaises(V2FeederError):
                                append_v2_lane_record(
                                    lane_dir=target,
                                    signal_date=FIRST_SIGNAL,
                                    spec=self.spec,
                                    payloads=self.payloads,
                                    calendar_spec=self.calendar,
                                    prior_regime_risk_on=True,
                                )
                            self.assertEqual(list(empty_mount.iterdir()), [])
                            self.assertEqual(list(anchor_file.parent.iterdir()), [])

    def test_symlinked_archive_or_lane_is_rejected_without_following(self) -> None:
        external = self.root / "external-target"
        external.mkdir()
        lane_dir = self.root / "symlink-archive-lane"
        lane_dir.mkdir()
        (lane_dir / "archive").symlink_to(external, target_is_directory=True)
        with self.assertRaises(V2FeederError):
            append_v2_lane_record(
                lane_dir=lane_dir,
                signal_date=FIRST_SIGNAL,
                spec=self.spec,
                payloads=self.payloads,
                calendar_spec=self.calendar,
                prior_regime_risk_on=True,
            )
        self.assertEqual(list(external.iterdir()), [])

        symlink_lane = self.root / "symlink-lane"
        symlink_lane.symlink_to(external, target_is_directory=True)
        with self.assertRaises(V2FeederError):
            append_v2_lane_record(
                lane_dir=symlink_lane,
                signal_date=FIRST_SIGNAL,
                spec=self.spec,
                payloads=self.payloads,
                calendar_spec=self.calendar,
                prior_regime_risk_on=True,
            )
        self.assertEqual(list(external.iterdir()), [])

    def test_symlinked_manifest_and_fixtures_are_rejected(self) -> None:
        append_v2_lane_record(
            lane_dir=self.lane_dir,
            signal_date=FIRST_SIGNAL,
            spec=self.spec,
            payloads=self.payloads,
            calendar_spec=self.calendar,
            prior_regime_risk_on=True,
        )
        manifest = self.lane_dir / "archive" / FIRST_SIGNAL / "manifest.json"
        relocated = self.root / "relocated-manifest.json"
        shutil.move(str(manifest), str(relocated))
        manifest.symlink_to(relocated)
        with self.assertRaises(V2FeederError):
            replay_v2_lane(self.lane_dir, spec=self.spec, calendar_spec=self.calendar)

        ext_fixture = self.root / "ext-fixtures"
        ext_fixture.mkdir()
        for symbol, raw in self.payloads.items():
            (ext_fixture / f"{symbol}.json").write_bytes(raw)
        sym_fixtures = self.root / "sym-fixtures"
        sym_fixtures.mkdir()
        (sym_fixtures / FIRST_SIGNAL).symlink_to(ext_fixture, target_is_directory=True)
        with self.assertRaises(V2FeederError):
            load_payloads(
                symbols=self.symbols,
                signal_date=FIRST_SIGNAL,
                fixtures_dir=sym_fixtures,
            )

    def test_append_rejects_chain_missing_prior_archive_or_payload_before_writing(self) -> None:
        append_v2_lane_record(
            lane_dir=self.lane_dir,
            signal_date=FIRST_SIGNAL,
            spec=self.spec,
            payloads=self.payloads,
            calendar_spec=self.calendar,
            prior_regime_risk_on=True,
        )
        (self.lane_dir / "archive" / FIRST_SIGNAL / "SPY.json").unlink()
        records_before = (self.lane_dir / "records.jsonl").read_bytes()
        with self.assertRaises(V2FeederError):
            append_v2_lane_record(
                lane_dir=self.lane_dir,
                signal_date=SECOND_SIGNAL,
                spec=self.spec,
                payloads=self.payloads,
                calendar_spec=self.calendar,
            )
        self.assertEqual((self.lane_dir / "records.jsonl").read_bytes(), records_before)

        shutil.rmtree(self.lane_dir / "archive")
        with self.assertRaises(V2FeederError):
            append_v2_lane_record(
                lane_dir=self.lane_dir,
                signal_date=SECOND_SIGNAL,
                spec=self.spec,
                payloads=self.payloads,
                calendar_spec=self.calendar,
            )
        self.assertEqual((self.lane_dir / "records.jsonl").read_bytes(), records_before)
        self.assertFalse((self.lane_dir / "archive").exists())


class SymbolFilenameSafetyTests(_FeederTestBase):
    def _policy_with_symbol(self, symbol: str):
        document = json.loads(
            qpk_v2_policy.DEFAULT_V2_POLICY_PATH.read_text(encoding="utf-8")
        )
        document["bucket_a"]["momentum"]["pool"][0] = symbol
        policy_path = self.root / "unsafe-policy.json"
        policy_path.write_text(json.dumps(document), encoding="utf-8")
        return load_v2_policy(policy_path)

    def test_unsafe_policy_symbols_are_rejected(self) -> None:
        for symbol in ("../escape", "BAD/QQQ", "manifest", "Manifest", "..", "a\\b"):
            with self.subTest(symbol=symbol):
                spec = self._policy_with_symbol(symbol)
                with self.assertRaises(V2FeederError):
                    derive_required_symbols(spec)
                with self.assertRaises(V2FeederError):
                    dry_run_v2_feeder(
                        signal_date=FIRST_SIGNAL,
                        spec=spec,
                        payloads=self.payloads,
                        calendar_spec=self.calendar,
                        prior_regime_risk_on=True,
                    )
        self.assert_no_lane_writes()

    def test_load_payloads_rejects_an_unsafe_symbol_before_reading(self) -> None:
        adapter = _FakeAdapter(self.payloads)
        with self.assertRaises(V2FeederError):
            load_payloads(
                symbols=["SPY", "../escape"],
                signal_date=FIRST_SIGNAL,
                adapter=adapter,
            )
        self.assertEqual(adapter.calls, [])
        for symbol in ("../escape", "BAD/QQQ", "manifest"):
            with self.subTest(symbol=symbol):
                with self.assertRaises(V2FeederError):
                    load_payloads(
                        symbols=[symbol],
                        signal_date=FIRST_SIGNAL,
                        fixtures_dir=self.fixtures_dir,
                    )

    def test_case_folding_symbol_collision_is_rejected(self) -> None:
        spec = self._policy_with_symbol("spy")
        with self.assertRaises(V2FeederError):
            derive_required_symbols(spec)
        with self.assertRaises(V2FeederError):
            dry_run_v2_feeder(
                signal_date=FIRST_SIGNAL,
                spec=spec,
                payloads={**self.payloads, "spy": self.payloads["SPY"]},
                calendar_spec=self.calendar,
                prior_regime_risk_on=True,
            )
        adapter = _FakeAdapter({**self.payloads, "spy": self.payloads["SPY"]})
        with self.assertRaises(V2FeederError):
            load_payloads(
                symbols=["SPY", "spy"],
                signal_date=FIRST_SIGNAL,
                adapter=adapter,
            )
        self.assertEqual(adapter.calls, [])


class ReplayCompletenessTests(_FeederTestBase):
    def _append_one(self) -> None:
        append_v2_lane_record(
            lane_dir=self.lane_dir,
            signal_date=FIRST_SIGNAL,
            spec=self.spec,
            payloads=self.payloads,
            calendar_spec=self.calendar,
            prior_regime_risk_on=True,
        )

    def test_orphan_archive_date_without_record_is_rejected(self) -> None:
        self._append_one()
        orphan = self.lane_dir / "archive" / "2026-07-31"
        orphan.mkdir()
        (orphan / "manifest.json").write_text("{}\n", encoding="utf-8")
        with self.assertRaises(V2FeederError):
            replay_v2_lane(self.lane_dir, spec=self.spec, calendar_spec=self.calendar)

    def test_invalid_archive_root_entries_are_rejected(self) -> None:
        self._append_one()
        archive_root = self.lane_dir / "archive"
        for name in (".staging-2026-07-31-deadbeef", "not-a-date", "notes.txt"):
            with self.subTest(name=name):
                path = archive_root / name
                if name == "notes.txt":
                    path.write_text("stray\n", encoding="utf-8")
                else:
                    path.mkdir()
                with self.assertRaises(V2FeederError):
                    replay_v2_lane(
                        self.lane_dir, spec=self.spec, calendar_spec=self.calendar
                    )
                if path.is_dir():
                    path.rmdir()
                else:
                    path.unlink()

    def test_unexpected_file_inside_archive_date_is_rejected(self) -> None:
        self._append_one()
        (self.lane_dir / "archive" / FIRST_SIGNAL / "notes.txt").write_text(
            "stray\n", encoding="utf-8"
        )
        with self.assertRaises(V2FeederError):
            replay_v2_lane(self.lane_dir, spec=self.spec, calendar_spec=self.calendar)

    def test_missing_archive_directory_for_record_is_rejected(self) -> None:
        self._append_one()
        shutil.rmtree(self.lane_dir / "archive" / FIRST_SIGNAL)
        with self.assertRaises(V2FeederError):
            replay_v2_lane(self.lane_dir, spec=self.spec, calendar_spec=self.calendar)

    def test_uninitialized_and_unrelated_directories_are_rejected(self) -> None:
        empty = self.root / "empty-lane"
        empty.mkdir()
        with self.assertRaises(V2FeederError):
            replay_v2_lane(empty, spec=self.spec, calendar_spec=self.calendar)

        unrelated = self.root / "specs" / "csa22-v1"
        unrelated.mkdir(parents=True)
        (unrelated / "calendar.json").write_text("{}\n", encoding="utf-8")
        (unrelated / "manifest.json").write_text("{}\n", encoding="utf-8")
        with self.assertRaises(V2FeederError):
            replay_v2_lane(unrelated, spec=self.spec, calendar_spec=self.calendar)


class MidMonthSignalValidationTests(_FeederTestBase):
    def test_mid_month_non_spy_missing_or_invalid_adjclose_fails_closed(self) -> None:
        def remove_adjclose(row: dict) -> None:
            row.pop("adjClose", None)

        def zero_adjclose(row: dict) -> None:
            row["adjClose"] = 0.0

        for label, mutate in (("missing", remove_adjclose), ("zero", zero_adjclose)):
            with self.subTest(adjclose=label):
                payloads = _mutate_payload_row(
                    self.payloads, "QQQ", MID_MONTH_SIGNAL, mutate
                )
                with self.assertRaises(V2FeederError):
                    build_v2_feeder_inputs(
                        signal_date=MID_MONTH_SIGNAL,
                        spec=self.spec,
                        payloads=payloads,
                        calendar_spec=self.calendar,
                    )


class CorporateActionNullTests(_FeederTestBase):
    def test_explicit_null_corporate_action_fields_fail_closed(self) -> None:
        def omitted_divcash_null_split(row: dict) -> None:
            row.pop("divCash", None)
            row["splitFactor"] = None

        def present_divcash_null_split(row: dict) -> None:
            row["divCash"] = 0.0
            row["splitFactor"] = None

        def null_divcash_present_split(row: dict) -> None:
            row["divCash"] = None
            row["splitFactor"] = 1.0

        for label, mutate in (
            ("omitted_divcash_null_split", omitted_divcash_null_split),
            ("present_divcash_null_split", present_divcash_null_split),
            ("null_divcash_present_split", null_divcash_present_split),
        ):
            with self.subTest(case=label):
                payloads = _mutate_payload_row(
                    self.payloads, "QQQ", "2026-05-29", mutate
                )
                with self.assertRaises(V2FeederError):
                    dry_run_v2_feeder(
                        signal_date=MID_MONTH_SIGNAL,
                        spec=self.spec,
                        payloads=payloads,
                        calendar_spec=self.calendar,
                        prior_regime_risk_on=True,
                    )


class DirectoryFsyncTests(_FeederTestBase):
    def test_directory_fsync_oserror_propagates_and_prevents_append(self) -> None:
        real_fsync = os.fsync

        def fail_directory_fsync(descriptor: int) -> None:
            if stat.S_ISDIR(os.fstat(descriptor).st_mode):
                raise OSError(5, "simulated directory fsync failure")
            real_fsync(descriptor)

        with mock.patch(
            "shadow.v2_feeder.os.fsync", side_effect=fail_directory_fsync
        ), mock.patch.object(V2ShadowLane, "append") as append_mock:
            with self.assertRaises(V2FeederError):
                append_v2_lane_record(
                    lane_dir=self.lane_dir,
                    signal_date=FIRST_SIGNAL,
                    spec=self.spec,
                    payloads=self.payloads,
                    calendar_spec=self.calendar,
                    prior_regime_risk_on=True,
                )
        append_mock.assert_not_called()
        self.assertFalse((self.lane_dir / "records.jsonl").exists())
        self.assertFalse((self.lane_dir / "head.json").exists())
        self.assertFalse((self.lane_dir / "archive").exists())

    def test_post_rename_archive_fsync_failure_rolls_back_archive_so_retry_succeeds(self) -> None:
        real_fsync = os.fsync
        dir_calls = 0

        def fail_post_rename_parent_fsync(descriptor: int) -> None:
            nonlocal dir_calls
            if stat.S_ISDIR(os.fstat(descriptor).st_mode):
                dir_calls += 1
                # First two dir fsyncs occur inside _atomic_write_bytes/_stage_archive
                # on staging dirs and archive_root prior to os.replace; fail the
                # post-os.replace sync in _publish_archive.
                if dir_calls >= 12:
                    raise OSError(5, "simulated post-rename parent dir fsync failure")
            real_fsync(descriptor)

        with mock.patch(
            "shadow.v2_feeder.os.fsync", side_effect=fail_post_rename_parent_fsync
        ), mock.patch.object(V2ShadowLane, "append") as append_mock:
            with self.assertRaises(V2FeederError):
                append_v2_lane_record(
                    lane_dir=self.lane_dir,
                    signal_date=FIRST_SIGNAL,
                    spec=self.spec,
                    payloads=self.payloads,
                    calendar_spec=self.calendar,
                    prior_regime_risk_on=True,
                )
        append_mock.assert_not_called()
        self.assertFalse((self.lane_dir / "archive" / FIRST_SIGNAL).exists())
        retry = append_v2_lane_record(
            lane_dir=self.lane_dir,
            signal_date=FIRST_SIGNAL,
            spec=self.spec,
            payloads=self.payloads,
            calendar_spec=self.calendar,
            prior_regime_risk_on=True,
        )
        self.assertEqual(retry["head"]["count"], 1)

    def test_precreated_empty_lane_dir_is_preserved_on_first_archive_failure(self) -> None:
        self.lane_dir.mkdir()
        real_fsync = os.fsync

        def fail_directory_fsync(descriptor: int) -> None:
            if stat.S_ISDIR(os.fstat(descriptor).st_mode):
                raise OSError(5, "simulated directory fsync failure")
            real_fsync(descriptor)

        with mock.patch(
            "shadow.v2_feeder.os.fsync", side_effect=fail_directory_fsync
        ):
            with self.assertRaises(V2FeederError):
                append_v2_lane_record(
                    lane_dir=self.lane_dir,
                    signal_date=FIRST_SIGNAL,
                    spec=self.spec,
                    payloads=self.payloads,
                    calendar_spec=self.calendar,
                    prior_regime_risk_on=True,
                )
        self.assertTrue(self.lane_dir.is_dir())
        self.assertFalse((self.lane_dir / "records.jsonl").exists())
        self.assertFalse((self.lane_dir / "head.json").exists())
        self.assertFalse((self.lane_dir / "archive").exists())
        self.assertLessEqual(
            {entry.name for entry in self.lane_dir.iterdir()},
            {"lock"},
        )


class ReadOnlyVerificationTests(_FeederTestBase):
    def test_dry_run_and_replay_do_not_need_a_lock_file(self) -> None:
        append_v2_lane_record(
            lane_dir=self.lane_dir,
            signal_date=FIRST_SIGNAL,
            spec=self.spec,
            payloads=self.payloads,
            calendar_spec=self.calendar,
            prior_regime_risk_on=True,
        )
        lock_path = self.lane_dir / "lock"
        if lock_path.exists():
            lock_path.unlink()
        _set_tree_readonly(self.lane_dir)
        self.addCleanup(_restore_tree_permissions, self.lane_dir)

        dry = dry_run_v2_feeder(
            signal_date=SECOND_SIGNAL,
            lane_dir=self.lane_dir,
            spec=self.spec,
            payloads=self.payloads,
            calendar_spec=self.calendar,
        )
        self.assertTrue(dry["is_valid"])
        self.assertFalse(lock_path.exists())

        replayed = replay_v2_lane(
            self.lane_dir, spec=self.spec, calendar_spec=self.calendar
        )
        self.assertTrue(replayed["bit_for_bit_match"])
        self.assertEqual(replayed["records"], 1)
        self.assertFalse(lock_path.exists())

    def test_half_or_mismatched_anchor_pair_is_rejected_read_only(self) -> None:
        append_v2_lane_record(
            lane_dir=self.lane_dir,
            signal_date=FIRST_SIGNAL,
            spec=self.spec,
            payloads=self.payloads,
            calendar_spec=self.calendar,
            prior_regime_risk_on=True,
        )
        anchor_path = self.lane_dir / "anchor.json"
        proof_path = self.lane_dir / "records.jsonl.ots"
        lock_path = self.lane_dir / "lock"
        if lock_path.exists():
            lock_path.unlink()
        anchor_path.write_text("{}\n", encoding="utf-8")
        with self.assertRaises(V2FeederError):
            replay_v2_lane(self.lane_dir, spec=self.spec, calendar_spec=self.calendar)
        proof_bytes = b"not-an-ots-proof"
        proof_path.write_bytes(proof_bytes)
        with self.assertRaises(V2FeederError):
            replay_v2_lane(self.lane_dir, spec=self.spec, calendar_spec=self.calendar)

        # Even if anchor.json carries matching counts and hashes, an invalid OTS
        # proof bytes payload must fail verify_ots_bytes.
        head = json.loads((self.lane_dir / "head.json").read_text(encoding="utf-8"))
        records_digest = hashlib.sha256((self.lane_dir / "records.jsonl").read_bytes()).hexdigest()
        anchor_path.write_text(
            json.dumps(
                {
                    "schema": "qsl.v2_shadow_anchor.v1",
                    "record_count": 1,
                    "last_envelope_sha256": head["last_envelope_sha256"],
                    "records_sha256": records_digest,
                    "proof_sha256": hashlib.sha256(proof_bytes).hexdigest(),
                }
            )
            + "\n",
            encoding="utf-8",
        )
        with self.assertRaises(V2FeederError):
            replay_v2_lane(self.lane_dir, spec=self.spec, calendar_spec=self.calendar)
        self.assertFalse((self.lane_dir / "lock").exists())

        # Genuine synthetic OTS proof anchored on the lane passes read-only replay.
        anchor_path.unlink()
        proof_path.unlink()
        lane = V2ShadowLane.open(self.lane_dir)
        ots_bytes, _ = build_synthetic_ots_fixture(records_digest)
        lane.anchor_records(ots_bytes)
        if lock_path.exists():
            lock_path.unlink()
        replayed = replay_v2_lane(self.lane_dir, spec=self.spec, calendar_spec=self.calendar)
        self.assertTrue(replayed["bit_for_bit_match"])
        self.assertFalse(lock_path.exists())

    def test_boolean_count_in_head_is_rejected_read_only(self) -> None:
        append_v2_lane_record(
            lane_dir=self.lane_dir,
            signal_date=FIRST_SIGNAL,
            spec=self.spec,
            payloads=self.payloads,
            calendar_spec=self.calendar,
            prior_regime_risk_on=True,
        )
        head_path = self.lane_dir / "head.json"
        head = json.loads(head_path.read_text(encoding="utf-8"))
        head["count"] = True
        head_path.write_text(json.dumps(head) + "\n", encoding="utf-8")
        with self.assertRaises(V2FeederError):
            replay_v2_lane(self.lane_dir, spec=self.spec, calendar_spec=self.calendar)
        with self.assertRaises(V2FeederError):
            dry_run_v2_feeder(
                signal_date=SECOND_SIGNAL,
                lane_dir=self.lane_dir,
                spec=self.spec,
                payloads=self.payloads,
                calendar_spec=self.calendar,
            )


class CalendarSpecDirectoryTests(_FeederTestBase):
    def test_parent_directory_composes_every_contiguous_bundle(self) -> None:
        specs_parent = REPO_ROOT / "specs"
        calendar = load_calendar_spec(specs_parent)
        self.assertEqual(calendar["rules"]["coverage_start_date"], "2025-01-01")
        self.assertEqual(calendar["rules"]["coverage_end_date"], "2027-12-31")
        inputs = build_v2_feeder_inputs(
            signal_date=SECOND_SIGNAL,
            spec=self.spec,
            payloads=self.payloads,
            calendar_spec=calendar,
        )
        self.assertEqual(len(inputs.spy_daily_closes), 200)
        self.assertEqual(len(inputs.month_end_sessions), 13)

    def test_cli_accepts_a_parent_directory_and_repeated_bundles(self) -> None:
        specs_parent = REPO_ROOT / "specs"
        cases = (
            ["--calendar-spec-dir", str(specs_parent)],
            [
                "--calendar-spec-dir",
                str(specs_parent / "csa22-v1"),
                "--calendar-spec-dir",
                str(specs_parent / "csa22-v2"),
            ],
        )
        for extra in cases:
            with self.subTest(arguments=extra):
                stdout = io.StringIO()
                stderr = io.StringIO()
                with contextlib.redirect_stdout(stdout), contextlib.redirect_stderr(
                    stderr
                ):
                    code = main(
                        [
                            "dry-run",
                            "--signal-date",
                            SECOND_SIGNAL,
                            "--fixtures-dir",
                            str(self.fixtures_dir),
                            "--prior-regime-risk-on",
                            "true",
                            *extra,
                        ]
                    )
                self.assertEqual(code, 0, stderr.getvalue())
                self.assertTrue(json.loads(stdout.getvalue())["is_valid"])

    def test_single_year_bundle_still_fails_on_insufficient_month_ends(self) -> None:
        payloads = _PayloadBuilder(self.calendar, end="2026-12-31").build(
            symbols=self.symbols
        )
        with self.assertRaises(V2FeederError) as caught:
            dry_run_v2_feeder(
                signal_date="2026-12-31",
                spec=self.spec,
                payloads=payloads,
                calendar_spec_dir=REPO_ROOT / "specs" / "csa22-v2",
                prior_regime_risk_on=True,
            )
        self.assertIn("insufficient_completed_month_ends", str(caught.exception))


class _FakeAdapter:
    def __init__(self, payloads: dict[str, bytes], *, error: Exception | None = None) -> None:
        self.payloads = payloads
        self.error = error
        self.calls: list[tuple[str, str, int]] = []

    def fetch_bytes_for_session(
        self,
        ticker: str,
        session_date: str,
        *,
        lookback_days: int = 0,
        price_field: str = "close",
    ) -> bytes:
        self.calls.append((ticker, session_date, lookback_days))
        if self.error is not None:
            raise self.error
        return self.payloads[ticker]


class LiveAdapterTests(_FeederTestBase):
    def test_mocked_adapter_success_uses_bounded_lookback(self) -> None:
        adapter = _FakeAdapter(self.payloads)
        result = append_v2_lane_record(
            lane_dir=self.lane_dir,
            signal_date=FIRST_SIGNAL,
            spec=self.spec,
            adapter=adapter,
            calendar_spec=self.calendar,
            prior_regime_risk_on=True,
        )
        self.assertEqual(result["head"]["count"], 1)
        self.assertEqual(len(adapter.calls), len(self.symbols))
        for ticker, session_date, lookback in adapter.calls:
            self.assertIn(ticker, self.symbols)
            self.assertEqual(session_date, FIRST_SIGNAL)
            self.assertGreaterEqual(lookback, 450)

    def test_http_429_fails_closed_with_zero_lane_writes(self) -> None:
        adapter = TiingoDailyAdapter(
            transport=lambda url, headers: (429, b""),
            environ={"TIINGO_API_KEY": "test-only-placeholder"},
        )
        with self.assertRaises((V2FeederError, SourceThrottledError)):
            append_v2_lane_record(
                lane_dir=self.lane_dir,
                signal_date=FIRST_SIGNAL,
                spec=self.spec,
                adapter=adapter,
                calendar_spec=self.calendar,
                prior_regime_risk_on=True,
            )
        self.assert_no_lane_writes()

    def test_live_payload_missing_signal_session_fails_closed(self) -> None:
        missing = self.builder.build(missing={("SPY", FIRST_SIGNAL)})
        adapter = _FakeAdapter(missing)
        with self.assertRaises(V2FeederError):
            append_v2_lane_record(
                lane_dir=self.lane_dir,
                signal_date=FIRST_SIGNAL,
                spec=self.spec,
                adapter=adapter,
                calendar_spec=self.calendar,
                prior_regime_risk_on=True,
            )
        self.assert_no_lane_writes()

    def test_missing_genesis_prior_regime_fails_before_fetching_market_data(self) -> None:
        adapter = _FakeAdapter(self.payloads)
        with self.assertRaises(V2FeederError) as caught:
            dry_run_v2_feeder(
                signal_date=FIRST_SIGNAL,
                spec=self.spec,
                adapter=adapter,
                calendar_spec=self.calendar,
            )
        self.assertIn("prior_regime_risk_on is required", str(caught.exception))
        self.assertEqual(adapter.calls, [])

    def test_adapter_without_price_field_and_internal_type_error_fail_closed(self) -> None:
        class _NoPriceFieldAdapter:
            def __init__(self, payloads: dict[str, bytes]) -> None:
                self.payloads = payloads
                self.calls = 0

            def fetch_bytes_for_session(
                self, ticker: str, session_date: str, *, lookback_days: int = 0
            ) -> bytes:
                self.calls += 1
                return self.payloads[ticker]

        class _InternalTypeErrorAdapter:
            def __init__(self) -> None:
                self.calls = 0

            def fetch_bytes_for_session(
                self,
                ticker: str,
                session_date: str,
                *,
                lookback_days: int = 0,
                price_field: str = "close",
            ) -> bytes:
                self.calls += 1
                raise TypeError("internal price_field bug")

        no_pf = _NoPriceFieldAdapter(self.payloads)
        with self.assertRaises(V2FeederError) as caught:
            load_payloads(
                symbols=self.symbols,
                signal_date=FIRST_SIGNAL,
                adapter=no_pf,
            )
        self.assertIn("adapter_missing_price_field_adj_close", str(caught.exception))
        self.assertEqual(no_pf.calls, 0)

        boom = _InternalTypeErrorAdapter()
        with self.assertRaises(V2FeederError):
            load_payloads(
                symbols=self.symbols,
                signal_date=FIRST_SIGNAL,
                adapter=boom,
            )
        self.assertEqual(boom.calls, 1)

    def test_load_payloads_rejects_mixed_date_root_fallback_and_bad_lookback(self) -> None:
        date_dir = self.fixtures_dir / FIRST_SIGNAL
        date_dir.mkdir()
        (date_dir / "SPY.json").write_bytes(self.payloads["SPY"])
        with self.assertRaises(V2FeederError):
            load_payloads(
                symbols=self.symbols,
                signal_date=FIRST_SIGNAL,
                fixtures_dir=self.fixtures_dir,
            )
        with self.assertRaises(V2FeederError):
            load_payloads(
                symbols=self.symbols,
                signal_date=FIRST_SIGNAL,
                fixtures_dir=self.fixtures_dir,
                lookback_days=10,
            )

    def test_calendar_composition_rejects_rule_mismatch_and_handles_midmonth_tail_coverage(
        self,
    ) -> None:
        v1 = load_calendar_spec(REPO_ROOT / "specs" / "csa22-v1")
        v2 = load_calendar_spec(REPO_ROOT / "specs" / "csa22-v2")
        bad_v2 = {
            **v2,
            "rules": {**v2["rules"], "timezone": "UTC"},
        }
        with self.assertRaises(V2FeederError):
            compose_calendar_specs([v1, bad_v2])
        with self.assertRaises(V2FeederError):
            compose_calendar_specs([{"spec_digest": "abc"}])  # type: ignore[list-item]

        partial_v2 = {
            **v2,
            "rules": {**v2["rules"], "coverage_end_date": "2026-06-15"},
        }
        composed_partial = compose_calendar_specs([v1, partial_v2])
        mid = dry_run_v2_feeder(
            signal_date="2026-06-12",
            spec=self.spec,
            payloads=self.payloads,
            calendar_spec=composed_partial,
            prior_regime_risk_on=True,
        )
        self.assertTrue(mid["is_valid"])

        with self.assertRaises(V2FeederError) as caught:
            dry_run_v2_feeder(
                signal_date="2025-05-30",
                spec=self.spec,
                payloads=self.payloads,
                calendar_spec=v1,
                prior_regime_risk_on=True,
            )
        self.assertIn("insufficient_xnys_history", str(caught.exception))


class CliTests(_FeederTestBase):
    def _run(self, argv: list[str]) -> tuple[int, str, str]:
        stdout = io.StringIO()
        stderr = io.StringIO()
        with contextlib.redirect_stdout(stdout), contextlib.redirect_stderr(stderr):
            code = main(argv)
        return code, stdout.getvalue(), stderr.getvalue()

    def test_cli_dry_run_append_and_replay_round_trip(self) -> None:
        code, stdout, _ = self._run(
            [
                "dry-run",
                "--signal-date",
                FIRST_SIGNAL,
                "--fixtures-dir",
                str(self.fixtures_dir),
                "--prior-regime-risk-on",
                "true",
            ]
        )
        self.assertEqual(code, 0)
        dry = json.loads(stdout)
        self.assertEqual(dry["schema"], "qsl.v2_feeder_result.v1")
        self.assertEqual(dry["mode"], "dry-run")
        self.assertTrue(dry["is_valid"])
        self.assertFalse(self.lane_dir.exists())

        code, stdout, _ = self._run(
            [
                "append",
                "--signal-date",
                FIRST_SIGNAL,
                "--lane-dir",
                str(self.lane_dir),
                "--fixtures-dir",
                str(self.fixtures_dir),
                "--prior-regime-risk-on",
                "true",
            ]
        )
        self.assertEqual(code, 0)
        appended = json.loads(stdout)
        self.assertEqual(appended["status"], "appended")
        self.assertEqual(appended["head"]["count"], 1)

        code, stdout, _ = self._run(["replay", "--lane-dir", str(self.lane_dir)])
        self.assertEqual(code, 0)
        replayed = json.loads(stdout)
        self.assertTrue(replayed["bit_for_bit_match"])
        self.assertEqual(replayed["records"], 1)

    def test_cli_rejects_protected_chain_ids(self) -> None:
        for chain_id in ("prod-sh2-v2", "prod-other", "drill-sh1-v1"):
            with self.subTest(chain_id=chain_id):
                code, _, stderr = self._run(
                    [
                        "append",
                        "--signal-date",
                        FIRST_SIGNAL,
                        "--lane-dir",
                        str(self.lane_dir),
                        "--fixtures-dir",
                        str(self.fixtures_dir),
                        "--chain-id",
                        chain_id,
                        "--prior-regime-risk-on",
                        "true",
                    ]
                )
                self.assertEqual(code, 1)
                payload = json.loads(stderr)
                self.assertEqual(payload["schema"], "qsl.v2_feeder_error.v1")
                self.assert_no_lane_writes()

    def test_cli_rejects_holiday_and_weekend_signal_dates(self) -> None:
        for signal_date in (HOLIDAY_SIGNAL, WEEKEND_SIGNAL):
            with self.subTest(signal_date=signal_date):
                code, _, stderr = self._run(
                    [
                        "append",
                        "--signal-date",
                        signal_date,
                        "--lane-dir",
                        str(self.lane_dir),
                        "--fixtures-dir",
                        str(self.fixtures_dir),
                        "--prior-regime-risk-on",
                        "true",
                    ]
                )
                self.assertEqual(code, 1)
                payload = json.loads(stderr)
                self.assertIn("not an open XNYS session", payload["error"])
                self.assert_no_lane_writes()


class MonthEndPriorTests(_FeederTestBase):
    """The trend prior is the last month-end decision, never a daily record."""

    GENESIS_DAY = "2026-04-30"
    MID_DAY = "2026-05-15"
    MONTH_END = "2026-05-29"
    FLAT = 100.0

    def _payloads(self, overrides: dict[str, float]) -> dict[str, bytes]:
        rows = json.loads(self.payloads["SPY"].decode("utf-8"))
        for row in rows:
            day = str(row["date"])[:10]
            price = overrides.get(day, self.FLAT) if day <= self.MONTH_END else self.FLAT
            row["close"] = row["adjClose"] = price
        updated = dict(self.payloads)
        updated["SPY"] = json.dumps(rows, separators=(",", ":")).encode("utf-8")
        return updated

    def _run(self, prior: bool, mid: float, month_end: float) -> tuple[list[bool], dict]:
        payloads = self._payloads({self.MID_DAY: mid, self.MONTH_END: month_end})
        results = []
        for index, day in enumerate((self.GENESIS_DAY, self.MID_DAY, self.MONTH_END)):
            results.append(
                append_v2_lane_record(
                    lane_dir=self.lane_dir,
                    signal_date=day,
                    spec=self.spec,
                    payloads=payloads,
                    calendar_spec=self.calendar,
                    prior_regime_risk_on=prior if index == 0 else None,
                )
            )
        replay = replay_v2_lane(self.lane_dir, spec=self.spec, calendar_spec=self.calendar)
        self.assertTrue(replay["bit_for_bit_match"])
        return [r["envelope"]["regime"]["risk_on"] for r in results], payloads

    def _qpk_expected(self, payloads: dict[str, bytes], prior: bool, day: str) -> bool:
        from quant_platform_kit.risk.benchmark_dca_and_regime import (
            SmaHysteresisRegimeConfig,
            evaluate_sma_hysteresis_regime,
        )

        inputs = build_v2_feeder_inputs(
            signal_date=day, spec=self.spec, payloads=payloads, calendar_spec=self.calendar
        )
        regime = self.spec.policy
        return evaluate_sma_hysteresis_regime(
            closes=inputs.spy_daily_closes,
            prior_risk_on=prior,
            config=SmaHysteresisRegimeConfig(
                sma_window=regime.sma_window, hysteresis_band=regime.hysteresis_band
            ),
        ).risk_on

    def test_intramonth_break_then_back_inside_stays_on(self) -> None:
        risk_on, payloads = self._run(True, mid=90.0, month_end=100.0)
        self.assertEqual(risk_on, [True, False, True])
        self.assertTrue(self._qpk_expected(payloads, True, self.MONTH_END))

    def test_intramonth_upper_break_then_back_inside_stays_off(self) -> None:
        risk_on, payloads = self._run(False, mid=110.0, month_end=100.0)
        self.assertEqual(risk_on, [False, True, False])
        self.assertFalse(self._qpk_expected(payloads, False, self.MONTH_END))

    def test_month_end_crossing_switches(self) -> None:
        for prior, mid, month_end in ((True, 100.0, 90.0), (False, 100.0, 110.0)):
            with self.subTest(prior=prior), tempfile.TemporaryDirectory() as tmp:
                self.lane_dir = Path(tmp) / "lane"
                risk_on, payloads = self._run(prior, mid, month_end)
                self.assertEqual(risk_on[-1], not prior)
                self.assertEqual(
                    risk_on[-1], self._qpk_expected(payloads, prior, self.MONTH_END)
                )

    def _first_manifest_fault(self, fault: str) -> None:
        payloads = self._payloads({})
        append_v2_lane_record(
            lane_dir=self.lane_dir, signal_date=self.GENESIS_DAY, spec=self.spec,
            payloads=payloads, calendar_spec=self.calendar, prior_regime_risk_on=True,
        )
        manifest = self.lane_dir / "archive" / self.GENESIS_DAY / "manifest.json"
        if fault == "missing":
            manifest.unlink()
        else:
            real = self.root / "real-manifest.json"
            manifest.rename(real)
            manifest.symlink_to(real)
        for call in (dry_run_v2_feeder, append_v2_lane_record):
            with self.subTest(call=call.__name__, fault=fault):
                with self.assertRaisesRegex(
                    V2FeederError, f"archive_manifest_missing:{self.GENESIS_DAY}"
                ):
                    call(
                        lane_dir=self.lane_dir, signal_date=self.MID_DAY, spec=self.spec,
                        payloads=payloads, calendar_spec=self.calendar,
                    )

    def test_missing_first_manifest_is_rejected_on_live_path(self) -> None:
        self._first_manifest_fault("missing")

    def test_symlinked_first_manifest_is_rejected_on_live_path(self) -> None:
        self._first_manifest_fault("symlink")

    def test_replay_rejects_daily_state_as_prior(self) -> None:
        self._run(True, mid=90.0, month_end=100.0)
        manifest_path = self.lane_dir / "archive" / self.MONTH_END / "manifest.json"
        manifest = _read_json(manifest_path)
        manifest["prior_regime_risk_on"] = False
        manifest_path.write_text(json.dumps(manifest), encoding="utf-8")
        with self.assertRaises(V2FeederError):
            replay_v2_lane(self.lane_dir, spec=self.spec, calendar_spec=self.calendar)


if __name__ == "__main__":
    unittest.main()
