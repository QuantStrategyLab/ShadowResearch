"""The 2027 production chain: calendar binding, first session and 20 sessions offline."""

from __future__ import annotations

from datetime import date, datetime, timedelta
import json
from pathlib import Path
import sys
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT / "src"), str(ROOT / "demo")]

from run_sh2_demo import build_live_mock_transport  # noqa: E402
from shadow.cloudrun_job import run_cloudrun_job  # noqa: E402
from shadow.ledger import GENESIS_PREV_HASH, NO_PENDING_REJECTED_STATE_SHA256  # noqa: E402
from shadow.ots import OpenTimestampsClient, build_synthetic_ots_fixture  # noqa: E402
from shadow.scheduler import (  # noqa: E402
    PRODUCTION_CHAIN_CALENDARS,
    CalendarCoverageError,
    ProductionConfigIdentityError,
    load_production_scheduler_config,
)

CONFIG = ROOT / "config" / "production-scheduler-2027.json"
MLK_DAY = date(2027, 1, 18)


class _Ots(OpenTimestampsClient):
    def __init__(self, height: int) -> None:
        super().__init__()
        self.height = height

    def stamp_digest(self, sha256_hex: str) -> tuple[bytes, str]:
        return build_synthetic_ots_fixture(sha256_hex, bitcoin_height=self.height)[0], "https://a.pool.opentimestamps.org"


def _config(tmp_path: Path, **changes) -> Path:
    raw = json.loads(CONFIG.read_text(encoding="utf-8"))
    raw.update(changes)
    path = tmp_path / "config.json"
    path.write_text(json.dumps(raw), encoding="utf-8")
    return path


def _run(tmp_path: Path, day: str, *, at: str = "22:30", head: str = GENESIS_PREV_HASH, height: int = 990000,
         wall_day: str | None = None) -> dict:
    ticks = iter(range(0, 1_000_000, 25))
    wall = datetime.fromisoformat(f"{wall_day or day}T{at}:00+00:00")
    # No session date is passed. The job must find it in the 2027 calendar.
    return run_cloudrun_job(
        data_dir=tmp_path / "data", mode="production",
        config_path=_config(tmp_path, production_chain_locked=False, clk01_active=True),
        transport=build_live_mock_transport(day), ots_client=_Ots(height),
        environ={
            "TIINGO_API_KEY": "synthetic",
            "SHADOW_TRUSTED_HEAD_SHA256": head,
            "SHADOW_TRUSTED_PENDING_STATE_SHA256": NO_PENDING_REJECTED_STATE_SHA256,
        },
        wall_clock=lambda: wall, clock=lambda: float(next(ticks)), sleeper=lambda _seconds: None,
        trusted_head_anchor_path=tmp_path / "anchor.json",
    )


class Chain2027Test(unittest.TestCase):
    def setUp(self) -> None:
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.tmp = Path(directory.name)

    def test_config_is_locked_and_bound_to_the_2027_calendar(self) -> None:
        cfg = load_production_scheduler_config(CONFIG)
        assert cfg.production_chain_locked is True and cfg.clk01_active is False
        assert (cfg.calendar_version, cfg.calendar_spec_digest) == PRODUCTION_CHAIN_CALENDARS["prod-sh2-v3"]
        old = json.loads((ROOT / "config" / "production-scheduler.json").read_text(encoding="utf-8"))
        new = json.loads(CONFIG.read_text(encoding="utf-8"))
        changed = {key for key in old.keys() | new.keys() if old.get(key) != new.get(key)}
        assert changed == {"chain_id", "calendar_version", "calendar_spec_digest"}

    def test_a_chain_cannot_use_another_years_calendar(self) -> None:
        version, digest = PRODUCTION_CHAIN_CALENDARS["prod-sh2-v2"]
        with self.assertRaisesRegex(CalendarCoverageError, "prod-sh2-v3"):
            load_production_scheduler_config(_config(self.tmp, calendar_version=version, calendar_spec_digest=digest))
        with self.assertRaisesRegex(CalendarCoverageError, "prod-sh2-v2"):
            load_production_scheduler_config(_config(self.tmp, chain_id="prod-sh2-v2"))
        with self.assertRaises(ProductionConfigIdentityError):
            load_production_scheduler_config(_config(self.tmp, chain_id="prod-sh2-v4"))

    def test_genesis_on_the_first_2027_session_fails_closed(self) -> None:
        # The prior session is in the 2026 calendar, so no one-day return can be computed.
        result = _run(self.tmp, "2027-01-04")
        assert result["status"] == "fail_closed" and result["reason"] == "stale_or_missing_input"
        assert not result["appended"]

    def test_chain_starts_on_the_second_session_and_counts_twenty(self) -> None:
        # The 14:30 ET run still sees the previous session. It must leave a fresh chain untouched.
        early = _run(self.tmp, "2027-01-04", at="19:30", wall_day="2027-01-05")
        assert early["reason"] == "late_after_commitment_deadline_backfill_rejected"
        assert early.get("pending_rejected_state_sha256") is None and not (self.tmp / "anchor.json").exists()

        day, head, count = date(2027, 1, 5), GENESIS_PREV_HASH, 0
        while count < 20:
            if day.weekday() < 5 and day != MLK_DAY:
                result = _run(self.tmp, day.isoformat(), head=head, height=990000 + count)
                assert (result["status"], result["session_date"], result["sequence"]) == ("committed", day.isoformat(), count)
                head, count = result["record_sha256"], count + 1
                last = day
            day += timedelta(days=1)
        assert last == date(2027, 2, 2)
        report = json.loads((self.tmp / "data" / "reports" / f"completeness_{last}.json").read_text(encoding="utf-8"))
        assert report["consecutive_session_count"] == 20 and report["chain_id"] == "prod-sh2-v3"


if __name__ == "__main__":
    unittest.main()
