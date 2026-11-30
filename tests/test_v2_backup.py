from __future__ import annotations

import hashlib
import json
import tempfile
import unittest
import zipfile
from pathlib import Path

from shadow.ledger import sha256_canonical
from shadow.v2_backup import V2BackupError, create_backup, restore_backup, verify_backup
from shadow.v2_lane import (
    DEFAULT_CHAIN_ID,
    ENVELOPE_SCHEMA,
    GENESIS_PREV,
    PAYLOAD_SCHEMA,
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
