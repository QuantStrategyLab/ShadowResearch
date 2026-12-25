"""Exercise real V2 append, archive replay and detached timestamp validation offline."""

from contextlib import redirect_stdout
from datetime import datetime, timezone
from io import BytesIO, StringIO
import json
import os
from pathlib import Path
import shutil
import tempfile
import unittest
from unittest.mock import patch
from zipfile import ZipFile

import shadow
from shadow import v2_observation as job
from shadow.ots import build_synthetic_ots_fixture
from shadow.v2_observation import Objects
from tests.test_v2_feeder import _PayloadBuilder


class Store(dict):

    def read(self, bucket, name):
        return self.get((bucket, name))

    def create(self, bucket, name, body):
        if (bucket, name) in self:
            raise RuntimeError("duplicate")
        self[bucket, name] = body


class ObservationTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.payloads = _PayloadBuilder(job.load_calendar_spec(), "2026-12-31").build()

    def setUp(self):
        self.store = Store()
        self.store["heads", "genesis.json"] = json.dumps({
            "start": "2026-12-23", "previous": job.GENESIS_PREV, "prior_regime_risk_on": False,
            "identity": {"image": "a"*64, "code": job.code_manifest_digest(),
                         "calendar": job.load_calendar_spec()["spec_digest"],
                         "policy": job.load_v2_policy().spec_digest},
        }).encode()
        self.enterContext(patch.dict(os.environ, V2_HEAD_BUCKET="heads", V2_DATA_BUCKET="data", V2_IMAGE_DIGEST="a"*64))
        self.enterContext(patch.object(job, "Objects", return_value=self.store))
        self.fetch = self.enterContext(patch.object(job, "load_payloads", return_value=self.payloads))
        self.enterContext(patch.object(job.OpenTimestampsClient, "stamp_digest", side_effect=build_synthetic_ots_fixture))

    def observe(self, day, hour):
        return job.run(now=lambda: datetime(2026, 12, day, hour, 31, tzinfo=job._ET))

    def test_two_sessions_half_day_holiday_and_duplicate(self):
        self.assertEqual(self.observe(23, 14), "not_due")
        self.assertEqual(self.observe(23, 17), "observed")
        # Tiingo publishes late on half days too, so the early slot must neither run nor leave a miss.
        self.assertEqual(self.observe(24, 14), "not_due")
        self.assertEqual(self.observe(24, 17), "observed")
        self.assertEqual(self.observe(24, 17), "already_observed")
        self.assertEqual(self.observe(25, 17), "closed")
        self.assertEqual(len(self.store), 5)
        receipt = json.loads(self.store["heads", "2026-12-24.json"])
        self.assertEqual(receipt["head"]["count"], 2)
        self.assertEqual(receipt["head"]["chain_id"], "shadow-v2-2026-12-23")
        with ZipFile(BytesIO(self.store["data", "2026-12-24.zip"])) as archive:
            record = json.loads(archive.read("record.json"))
            self.assertEqual(record["payload"]["code_digest"], job.code_manifest_digest())
            self.assertEqual(receipt["identity"]["code"], record["payload"]["code_digest"])
            envelope = record["envelope"]
            self.assertEqual(envelope["orders_placed"], 0)
            self.assertFalse(envelope["clock_started"])
            self.assertFalse(envelope["kelly_applied"])

    def test_missed_first_day_extends_window_and_never_backfills(self):
        with patch.dict(job._CONFIG, sessions=2):
            with self.assertRaises(TimeoutError):
                self.observe(23, 18)
            with self.assertRaises(TimeoutError):
                self.observe(23, 17)
            self.fetch.assert_not_called()
            self.assertEqual(self.observe(24, 17), "observed")
            self.assertEqual(self.observe(28, 17), "observed")
            self.assertEqual(self.observe(29, 17), "window_ended")
            self.assertEqual(self.fetch.call_count, 2)
        self.assertNotIn(("data", "2026-12-23.zip"), self.store)
        self.assertEqual(json.loads(self.store["heads", "2026-12-23.json"])["reason"], "deadline_exceeded")
        self.assertEqual(json.loads(self.store["heads", "2026-12-28.json"])["head"]["count"], 2)

    def test_absent_trigger_and_uncommitted_archive_are_misses(self):
        self.observe(23, 17)
        self.store["data", "2026-12-28.zip"] = b"staged"
        self.assertEqual(self.observe(29, 17), "observed")
        for day in ("2026-12-24", "2026-12-28"):
            failure = json.loads(self.store["heads", day + ".json"])
            self.assertEqual((failure["status"], failure["reason"]), ("failed", "missing_commit"))
        self.assertEqual(json.loads(self.store["heads", "2026-12-29.json"])["head"]["count"], 2)
        self.assertEqual(self.observe(29, 17), "already_observed")
        self.assertEqual(self.fetch.call_count, 2)

    def test_genesis_pins_every_digest_before_first_fetch_or_miss(self):
        for field in ("image", "code", "calendar", "policy"):
            with self.subTest(field=field):
                genesis = json.loads(self.store["heads", "genesis.json"])
                genesis["identity"][field] = "b"*64
                with patch.dict(self.store, {("heads", "genesis.json"): json.dumps(genesis).encode()}):
                    with self.assertRaisesRegex(ValueError, "identity mismatch"):
                        self.observe(24, 17)
                    self.fetch.assert_not_called()
                    self.assertEqual(len(self.store), 1)

    def test_changed_installed_code_with_same_image_env_rejects_before_fetch_or_miss(self):
        with tempfile.TemporaryDirectory() as tmp:
            package = Path(tmp) / "shadow"
            shutil.copytree(Path(shadow.__file__).parent, package, ignore=shutil.ignore_patterns("__pycache__"))
            with patch.object(shadow, "__file__", str(package / "__init__.py")):
                approved = json.loads(self.store["heads", "genesis.json"])["identity"]
                self.assertEqual(job.code_manifest_digest(), approved["code"])
                with (package / "v2_feeder.py").open("a") as source:
                    source.write("\nchanged = True\n")
                with self.assertRaisesRegex(ValueError, "identity mismatch"):
                    self.observe(24, 17)  # Otherwise records a miss for the 23rd.
        self.fetch.assert_not_called()
        self.assertEqual(len(self.store), 1)

    def test_fetch_time_and_sanitized_failure(self):
        start = datetime(2026, 12, 23, 17, 31, tzinfo=job._ET)
        completed = start.replace(minute=36)
        clock = iter([start, start, completed, completed, completed])
        self.assertEqual(job.run(now=lambda: next(clock)), "observed")
        with ZipFile(BytesIO(self.store["data", "2026-12-23.zip"])) as archive:
            manifest = json.loads(archive.read("archive/manifest.json"))
            self.assertEqual(manifest["source"], "Tiingo")
            self.assertEqual(manifest["retrieval_time_utc"], completed.astimezone(timezone.utc).isoformat())
            self.assertEqual(manifest["recorded_at_utc"], manifest["retrieval_time_utc"])
        self.fetch.side_effect = RuntimeError("private provider details")
        out = StringIO()
        with redirect_stdout(out), self.assertRaises(RuntimeError):
            self.observe(24, 17)
        failure = json.loads(out.getvalue())
        self.assertEqual(failure["session_date"], "2026-12-24")
        self.assertEqual((failure["stage"], failure["reason"]), ("fetch", "fetch_failed"))
        self.assertNotIn("private", out.getvalue())

    def test_failed_timestamp_never_commits(self):
        with patch.object(job.OpenTimestampsClient, "stamp_digest", side_effect=RuntimeError):
            with self.assertRaises(RuntimeError):
                self.observe(23, 17)
        self.assertEqual(len(self.store), 1)

    def test_archive_or_identity_drift_stops_chain(self):
        self.observe(23, 17)
        with patch.dict(os.environ, V2_IMAGE_DIGEST="b"*64):
            with self.assertRaises(ValueError):
                self.observe(24, 17)
        self.store["data", "2026-12-23.zip"] = b"changed"
        with self.assertRaises(ValueError):
            self.observe(24, 17)
        self.assertEqual(len(self.store), 3)

    def test_cutoff_before_publication(self):
        late = iter(datetime(2026, 12, 23, hour, 31, tzinfo=job._ET) for hour in (17, 17, 17, 18))
        with self.assertRaises(TimeoutError):
            job.run(now=lambda: next(late))
        self.assertNotIn(("data", "2026-12-23.zip"), self.store)
        self.assertEqual(json.loads(self.store["heads", "2026-12-23.json"])["status"], "failed")

    def test_invalid_trusted_head(self):
        self.observe(23, 17)
        receipt = json.loads(self.store["heads", "2026-12-23.json"])
        receipt["head"]["count"] = 0
        self.store["heads", "2026-12-23.json"] = json.dumps(receipt).encode()
        with self.assertRaisesRegex(ValueError, "trusted head"):
            self.observe(23, 17)

    def test_storage_creation_is_conditional(self):
        with patch.object(job, "HTTPSConnection") as storage, patch.object(job, "HTTPConnection") as metadata:
            metadata.return_value.getresponse.return_value.status = 200
            metadata.return_value.getresponse.return_value.read.return_value = b'{"access_token":""}'
            client = Objects()
            storage.return_value.getresponse.return_value.status = 412
            with self.assertRaises(RuntimeError):
                client.create("data", "day.zip", b"")
            self.assertIn("ifGenerationMatch=0", storage.return_value.request.call_args.args[1])

    def test_no_fallback_genesis_or_shared_storage(self):
        with patch.dict(os.environ, V2_HEAD_BUCKET="data"):
            with self.assertRaises(ValueError):
                self.observe(23, 17)
        self.store["heads", "genesis.json"] = b'{"previous":"invalid"}'
        with self.assertRaises(ValueError):
            self.observe(23, 17)
