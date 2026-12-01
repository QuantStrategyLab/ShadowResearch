from __future__ import annotations

import hashlib
import io
import json
import os
import shutil
import tempfile
import threading
import time
import unittest
from unittest import mock
import zipfile
from pathlib import Path

from shadow.ledger import sha256_canonical
from shadow.ots import build_synthetic_ots_fixture
from shadow.v2_backup import V2BackupError, create_backup, restore_backup, verify_backup
from shadow.v2_lane import (
    DEFAULT_CHAIN_ID,
    ENVELOPE_SCHEMA,
    GENESIS_PREV,
    PAYLOAD_SCHEMA,
    V2LaneError,
    V2ShadowLane,
    compute_payload_sha256,
)


def _pair(signal_date: str, *, prev: str = GENESIS_PREV):
    payload = {
        "schema": PAYLOAD_SCHEMA,
        "signal_date": signal_date,
        "target_weights": {"QLD": 0.7, "QUAL": 0.3},
        "record_sha256": "",
    }
    payload["record_sha256"] = compute_payload_sha256(payload)
    envelope = {
        "schema": ENVELOPE_SCHEMA,
        "chain_id": DEFAULT_CHAIN_ID,
        "payload_sha256": payload["record_sha256"],
        "signal_date": signal_date,
        "spec_digest": "a" * 64,
        "prev_record_sha256": prev,
        "orders_placed": 0,
        "kelly_applied": False,
        "clock_started": False,
    }
    envelope["envelope_sha256"] = sha256_canonical(envelope)
    return envelope, payload


def _rewrite_zip(source: Path, target: Path, replacements: dict[str, bytes]) -> None:
    with zipfile.ZipFile(source) as archive:
        entries = {name: archive.read(name) for name in archive.namelist()}
    entries.update(replacements)
    with zipfile.ZipFile(target, "w", compression=zipfile.ZIP_DEFLATED) as archive:
        for name, data in entries.items():
            archive.writestr(name, data)


class V2BackupTests(unittest.TestCase):
    def setUp(self) -> None:
        self.temporary = tempfile.TemporaryDirectory()
        self.addCleanup(self.temporary.cleanup)
        self.root = Path(self.temporary.name)
        self.lane_root = self.root / "lane"
        self.lane = V2ShadowLane(self.lane_root)
        first, first_payload = _pair("2026-10-30")
        self.lane.append(first, first_payload)
        second, second_payload = _pair("2026-11-30", prev=first["envelope_sha256"])
        self.lane.append(second, second_payload)
        self.backup = self.root / "backup.zip"

    def test_create_verify_restore_round_trip(self) -> None:
        manifest = create_backup(self.lane_root, self.backup)
        self.assertEqual(manifest["record_count"], 2)
        verified = verify_backup(self.backup)
        self.assertEqual(verified["last_envelope_sha256"], manifest["last_envelope_sha256"])
        restored = self.root / "restored"
        restore_backup(self.backup, restored)
        self.assertEqual(len(V2ShadowLane(restored).replay()), 2)

    def test_create_rejects_missing_lane(self) -> None:
        with self.assertRaises(V2BackupError):
            create_backup(self.root / "absent", self.backup)

    def test_verify_rejects_tampered_records(self) -> None:
        create_backup(self.lane_root, self.backup)
        tampered = self.root / "tampered.zip"
        _rewrite_zip(self.backup, tampered, {"records.jsonl": b'{"bad":true}\n'})
        with self.assertRaises(V2BackupError):
            verify_backup(tampered)

    def test_verify_rejects_manifest_count_mismatch(self) -> None:
        create_backup(self.lane_root, self.backup)
        with zipfile.ZipFile(self.backup) as archive:
            manifest = json.loads(archive.read("manifest.json").decode("utf-8"))
        manifest["record_count"] = 99
        tampered = self.root / "count.zip"
        _rewrite_zip(
            self.backup,
            tampered,
            {"manifest.json": json.dumps(manifest).encode("utf-8")},
        )
        with self.assertRaises(V2BackupError):
            verify_backup(tampered)

    def test_restore_refuses_non_empty_destination(self) -> None:
        create_backup(self.lane_root, self.backup)
        destination = self.root / "occupied"
        destination.mkdir()
        (destination / "keep.txt").write_text("keep", encoding="utf-8")
        with self.assertRaises(V2BackupError):
            restore_backup(self.backup, destination)
        self.assertTrue((destination / "keep.txt").exists())

    def test_restore_leaves_no_partial_files_on_bad_backup(self) -> None:
        tampered = self.root / "tampered.zip"
        with zipfile.ZipFile(tampered, "w") as archive:
            archive.writestr("records.jsonl", b"x")
        destination = self.root / "partial"
        with self.assertRaises(V2BackupError):
            restore_backup(tampered, destination)
        self.assertFalse(destination.exists())

    def test_backup_is_deterministic_for_fixed_timestamp(self) -> None:
        from datetime import datetime, timezone

        moment = datetime(2026, 11, 30, 12, 0, tzinfo=timezone.utc)
        first = create_backup(self.lane_root, self.root / "a.zip", now=moment)
        second = create_backup(self.lane_root, self.root / "b.zip", now=moment)
        self.assertEqual(first, second)


if __name__ == "__main__":
    unittest.main()


class V2BackupChainTests(unittest.TestCase):
    def test_custom_chain_id_is_backed_up(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            lane = V2ShadowLane(root / "lane", chain_id="shadow-v2-custom")
            payload = {
                "schema": PAYLOAD_SCHEMA,
                "signal_date": "2026-10-30",
                "target_weights": {"QLD": 0.7, "QUAL": 0.3},
                "record_sha256": "",
            }
            payload["record_sha256"] = compute_payload_sha256(payload)
            envelope = {
                "schema": ENVELOPE_SCHEMA,
                "chain_id": "shadow-v2-custom",
                "payload_sha256": payload["record_sha256"],
                "signal_date": "2026-10-30",
                "spec_digest": "b" * 64,
                "prev_record_sha256": GENESIS_PREV,
                "orders_placed": 0,
                "kelly_applied": False,
                "clock_started": False,
            }
            envelope["envelope_sha256"] = sha256_canonical(envelope)
            lane.append(envelope, payload)
            backup = root / "custom.zip"
            manifest = create_backup(root / "lane", backup)
            self.assertEqual(manifest["chain_id"], "shadow-v2-custom")
            verify_backup(backup)

    def test_verify_rejects_spec_digest_mismatch(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            lane_root = root / "lane"
            lane = V2ShadowLane(lane_root)
            first, first_payload = _pair("2026-10-30")
            lane.append(first, first_payload)
            backup = root / "backup.zip"
            create_backup(lane_root, backup)
            with zipfile.ZipFile(backup) as archive:
                manifest = json.loads(archive.read("manifest.json").decode("utf-8"))
            manifest["spec_digest"] = "f" * 64
            tampered = root / "spec.zip"
            _rewrite_zip(backup, tampered, {"manifest.json": json.dumps(manifest).encode("utf-8")})
            with self.assertRaises(V2BackupError):
                verify_backup(tampered)


class V2BackupAnchoredBytesTests(unittest.TestCase):
    def test_restore_preserves_anchored_bytes_without_newline(self) -> None:
        from shadow.ots import build_synthetic_ots_fixture

        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            lane_root = root / "lane"
            lane = V2ShadowLane(lane_root)
            first, first_payload = _pair("2026-10-30")
            lane.append(first, first_payload)
            data = lane.records_path.read_bytes()[:-1]
            lane.records_path.write_bytes(data)
            digest = hashlib.sha256(data).hexdigest()
            ots_bytes, _ = build_synthetic_ots_fixture(digest)
            lane.anchor_records(ots_bytes)
            backup = root / "anchored.zip"
            create_backup(lane_root, backup)
            restored = root / "restored"
            restore_backup(backup, restored)
            self.assertEqual((restored / "records.jsonl").read_bytes(), data)
            (restored / "anchor.json").write_bytes(lane.anchor_path.read_bytes())
            (restored / "records.jsonl.ots").write_bytes(lane.proof_path.read_bytes())
            V2ShadowLane(restored).verify_anchor()


class V2BackupAnchorTests(unittest.TestCase):
    def setUp(self) -> None:
        self.temporary = tempfile.TemporaryDirectory()
        self.addCleanup(self.temporary.cleanup)
        self.root = Path(self.temporary.name)
        self.lane_root = self.root / "lane"
        self.lane = V2ShadowLane(self.lane_root)
        first, first_payload = _pair("2026-10-30")
        self.lane.append(first, first_payload)
        second, second_payload = _pair("2026-11-30", prev=first["envelope_sha256"])
        self.lane.append(second, second_payload)
        self.backup = self.root / "backup.zip"

    def _make_anchored_lane(self, name: str) -> V2ShadowLane:
        lane = V2ShadowLane(self.root / name)
        envelope, payload = _pair("2026-10-30")
        lane.append(envelope, payload)
        digest = hashlib.sha256(lane.records_path.read_bytes()).hexdigest()
        ots_bytes, _ = build_synthetic_ots_fixture(digest)
        lane.anchor_records(ots_bytes)
        return lane

    def _anchor_current_lane(self) -> dict:
        digest = hashlib.sha256(self.lane.records_path.read_bytes()).hexdigest()
        ots_bytes, _ = build_synthetic_ots_fixture(digest)
        return self.lane.anchor_records(ots_bytes)

    def test_no_anchor_manifest_is_unchanged(self) -> None:
        manifest = create_backup(self.lane_root, self.backup)
        self.assertNotIn("anchor", manifest)
        self.assertEqual(set(manifest["files"]), {"records.jsonl", "head.json"})
        self.assertEqual(verify_backup(self.backup), manifest)

    def test_fresh_anchor_round_trip(self) -> None:
        self._anchor_current_lane()
        manifest = create_backup(self.lane_root, self.backup)
        self.assertEqual(manifest["anchor"]["status"], "fresh")
        self.assertTrue(manifest["anchor"]["covers_records"])
        self.assertEqual(
            set(manifest["files"]),
            {"records.jsonl", "head.json", "anchor.json", "records.jsonl.ots"},
        )
        verified = verify_backup(self.backup)
        self.assertEqual(verified["anchor"]["status"], "fresh")
        restored = self.root / "restored"
        restored_manifest = restore_backup(self.backup, restored)
        self.assertEqual(restored_manifest["anchor"]["status"], "fresh")
        self.assertEqual(
            (restored / "anchor.json").read_bytes(), self.lane.anchor_path.read_bytes()
        )
        self.assertEqual(
            (restored / "records.jsonl.ots").read_bytes(), self.lane.proof_path.read_bytes()
        )

    def test_restore_fails_when_destination_anchor_verification_fails(self) -> None:
        self._anchor_current_lane()
        create_backup(self.lane_root, self.backup)
        restored = self.root / "restored"
        real_verify_anchor = V2ShadowLane.verify_anchor

        def failing_verify_anchor(lane: V2ShadowLane) -> dict:
            if Path(lane.root).resolve() == restored.resolve():
                raise V2LaneError("destination anchor verification failed")
            return real_verify_anchor(lane)

        with mock.patch.object(
            V2ShadowLane,
            "verify_anchor",
            autospec=True,
            side_effect=failing_verify_anchor,
        ):
            with self.assertRaises(V2BackupError):
                restore_backup(self.backup, restored)

    def test_stale_anchor_round_trip(self) -> None:
        old_lane = self._make_anchored_lane("old-lane")
        shutil.copyfile(old_lane.anchor_path, self.lane.anchor_path)
        shutil.copyfile(old_lane.proof_path, self.lane.proof_path)
        manifest = create_backup(self.lane_root, self.backup)
        self.assertEqual(manifest["anchor"]["status"], "stale")
        self.assertFalse(manifest["anchor"]["covers_records"])
        self.assertEqual(manifest["anchor"]["record_count"], 1)
        self.assertEqual(verify_backup(self.backup)["anchor"]["status"], "stale")
        restored = self.root / "restored"
        restored_manifest = restore_backup(self.backup, restored)
        self.assertEqual(restored_manifest["anchor"]["status"], "stale")
        self.assertTrue((restored / "anchor.json").is_file())
        self.assertTrue((restored / "records.jsonl.ots").is_file())
        with self.assertRaises(V2LaneError):
            V2ShadowLane.open(restored).verify_anchor()

    def test_verify_rejects_tampered_proof(self) -> None:
        self._anchor_current_lane()
        create_backup(self.lane_root, self.backup)
        tampered = self.root / "tampered-proof.zip"
        _rewrite_zip(self.backup, tampered, {"records.jsonl.ots": b"not an ots proof"})
        with self.assertRaises(V2BackupError):
            verify_backup(tampered)

    def test_verify_rejects_tampered_anchor(self) -> None:
        self._anchor_current_lane()
        create_backup(self.lane_root, self.backup)
        tampered = self.root / "tampered-anchor.zip"
        _rewrite_zip(self.backup, tampered, {"anchor.json": b'{"bad":true}\n'})
        with self.assertRaises(V2BackupError):
            verify_backup(tampered)

    def test_create_refuses_when_only_anchor_json_exists(self) -> None:
        self._anchor_current_lane()
        self.lane.proof_path.unlink()
        with self.assertRaises(V2BackupError):
            create_backup(self.lane_root, self.backup)
        self.assertFalse(self.backup.exists())

    def test_create_refuses_when_only_proof_exists(self) -> None:
        self._anchor_current_lane()
        self.lane.anchor_path.unlink()
        with self.assertRaises(V2BackupError):
            create_backup(self.lane_root, self.backup)
        self.assertFalse(self.backup.exists())

    def test_verify_and_restore_reject_anchor_files_missing_from_manifest(self) -> None:
        self._anchor_current_lane()
        create_backup(self.lane_root, self.backup)
        with zipfile.ZipFile(self.backup) as archive:
            entries = {name: archive.read(name) for name in archive.namelist()}
        manifest = json.loads(entries["manifest.json"].decode("utf-8"))
        manifest.pop("anchor", None)
        manifest["files"].pop("anchor.json")
        manifest["files"].pop("records.jsonl.ots")
        entries["manifest.json"] = json.dumps(manifest).encode("utf-8")
        entries["records.jsonl.ots"] = b"corrupted proof left in the zip"
        tampered = self.root / "unanchored-manifest.zip"
        with zipfile.ZipFile(tampered, "w", compression=zipfile.ZIP_DEFLATED) as archive:
            for name, data in entries.items():
                archive.writestr(name, data)

        with self.assertRaises(V2BackupError):
            verify_backup(tampered)
        destination = self.root / "from-unanchored-manifest"
        with self.assertRaises(V2BackupError):
            restore_backup(tampered, destination)
        self.assertFalse(destination.exists())

    def test_restore_uses_verified_bytes_when_archive_changes_between_opens(self) -> None:
        old_lane = self._make_anchored_lane("old-lane")
        shutil.copyfile(old_lane.anchor_path, self.lane.anchor_path)
        shutil.copyfile(old_lane.proof_path, self.lane.proof_path)
        manifest = create_backup(self.lane_root, self.backup)
        self.assertEqual(manifest["anchor"]["status"], "stale")
        with zipfile.ZipFile(self.backup) as archive:
            original = {name: archive.read(name) for name in archive.namelist()}
        changed = self.root / "changed.zip"
        _rewrite_zip(self.backup, changed, {"records.jsonl.ots": b"different proof bytes"})
        changed_bytes = changed.read_bytes()
        real_zipfile = zipfile.ZipFile
        opens = {"count": 0}

        def opening(file, *args, **kwargs):
            opens["count"] += 1
            if opens["count"] > 1:
                return real_zipfile(io.BytesIO(changed_bytes), *args, **kwargs)
            return real_zipfile(file, *args, **kwargs)

        restored = self.root / "restored"
        with mock.patch("shadow.v2_backup.zipfile.ZipFile", side_effect=opening):
            restored_manifest = restore_backup(self.backup, restored)
        self.assertEqual(opens["count"], 1)
        self.assertEqual(restored_manifest, manifest)
        self.assertEqual(
            (restored / "anchor.json").read_bytes(), original["anchor.json"]
        )
        self.assertEqual(
            (restored / "records.jsonl.ots").read_bytes(), original["records.jsonl.ots"]
        )

    def test_create_observes_anchor_published_under_the_lane_lock(self) -> None:
        digest = hashlib.sha256(self.lane.records_path.read_bytes()).hexdigest()
        ots_bytes, _ = build_synthetic_ots_fixture(digest)
        anchor_path = self.lane.anchor_path
        paused = threading.Event()
        release = threading.Event()
        writer_errors: list[BaseException] = []
        backup_result: dict[str, object] = {}
        real_replace = os.replace

        def slow_replace(source, destination):
            if Path(destination) == anchor_path:
                paused.set()
                release.wait(10)
            return real_replace(source, destination)

        def write_anchor() -> None:
            try:
                self.lane.anchor_records(ots_bytes)
            except BaseException as exc:  # pragma: no cover - surfaced below
                writer_errors.append(exc)

        def run_backup() -> None:
            try:
                backup_result["manifest"] = create_backup(self.lane_root, self.backup)
            except BaseException as exc:  # pragma: no cover - surfaced below
                backup_result["error"] = exc

        with mock.patch("shadow.v2_lane.os.replace", side_effect=slow_replace):
            writer = threading.Thread(target=write_anchor)
            backup = threading.Thread(target=run_backup)
            try:
                writer.start()
                self.assertTrue(paused.wait(5), "writer never paused before anchor.json")
                backup.start()
                time.sleep(0.2)
            finally:
                release.set()
                writer.join(10)
                backup.join(10)
        self.assertFalse(writer.is_alive())
        self.assertFalse(backup.is_alive())
        self.assertEqual(writer_errors, [])
        self.assertNotIn("error", backup_result, backup_result.get("error"))
        manifest = backup_result["manifest"]
        self.assertEqual(manifest["anchor"]["status"], "fresh")
        self.assertIn("anchor.json", manifest["files"])
        self.assertIn("records.jsonl.ots", manifest["files"])
