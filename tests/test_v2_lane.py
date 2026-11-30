from __future__ import annotations

import hashlib
import json
import tempfile
import unittest
from pathlib import Path

from shadow.ledger import sha256_canonical
from shadow.v2_lane import (
    DEFAULT_CHAIN_ID,
    ENVELOPE_SCHEMA,
    GENESIS_PREV,
    PAYLOAD_SCHEMA,
    V2LaneError,
    V2ShadowLane,
    compute_payload_sha256,
    verify_envelope,
)


def _payload(signal_date: str, weights: dict[str, float] | None = None) -> dict:
    payload = {
        "schema": PAYLOAD_SCHEMA,
        "signal_date": signal_date,
        "target_weights": weights or {"QLD": 0.7, "QUAL": 0.3},
        "record_sha256": "",
    }
    payload["record_sha256"] = compute_payload_sha256(payload)
    return payload


def _envelope(payload: dict, *, prev: str = GENESIS_PREV, spec_digest: str = "a" * 64) -> dict:
    envelope = {
        "schema": ENVELOPE_SCHEMA,
        "chain_id": DEFAULT_CHAIN_ID,
        "payload_sha256": payload["record_sha256"],
        "signal_date": payload["signal_date"],
        "spec_digest": spec_digest,
        "prev_record_sha256": prev,
        "orders_placed": 0,
        "kelly_applied": False,
        "clock_started": False,
    }
    envelope["envelope_sha256"] = sha256_canonical(envelope)
    return envelope


def _pair(signal_date: str, *, prev: str = GENESIS_PREV, spec_digest: str = "a" * 64):
    payload = _payload(signal_date)
    return _envelope(payload, prev=prev, spec_digest=spec_digest), payload


class V2LaneTests(unittest.TestCase):
    def setUp(self) -> None:
        self.temporary = tempfile.TemporaryDirectory()
        self.addCleanup(self.temporary.cleanup)
        self.root = Path(self.temporary.name)
        self.lane = V2ShadowLane(self.root)

    def test_append_and_replay_two_records(self) -> None:
        first, first_payload = _pair("2026-10-30")
        head = self.lane.append(first, first_payload)
        self.assertEqual(head["count"], 1)
        second, second_payload = _pair("2026-11-30", prev=first["envelope_sha256"])
        head = self.lane.append(second, second_payload)
        self.assertEqual(head["count"], 2)
        records = self.lane.replay()
        self.assertEqual(
            [record["envelope"]["signal_date"] for record in records],
            ["2026-10-30", "2026-11-30"],
        )
        self.assertEqual(self.lane.status()["last_envelope_sha256"], second["envelope_sha256"])

    def test_empty_status_is_genesis(self) -> None:
        status = self.lane.status()
        self.assertEqual(status["count"], 0)
        self.assertEqual(status["last_envelope_sha256"], GENESIS_PREV)
        self.assertEqual(status["last_signal_date"], "")

    def test_wrong_previous_hash_is_rejected(self) -> None:
        envelope, payload = _pair("2026-10-30", prev="b" * 64)
        with self.assertRaises(V2LaneError):
            self.lane.append(envelope, payload)

    def test_duplicate_or_older_signal_date_is_rejected(self) -> None:
        first, payload = _pair("2026-10-30")
        self.lane.append(first, payload)
        duplicate, duplicate_payload = _pair("2026-10-30", prev=first["envelope_sha256"])
        with self.assertRaises(V2LaneError):
            self.lane.append(duplicate, duplicate_payload)
        older, older_payload = _pair("2026-09-30", prev=first["envelope_sha256"])
        with self.assertRaises(V2LaneError):
            self.lane.append(older, older_payload)

    def test_spec_digest_cannot_change_inside_a_chain(self) -> None:
        first, payload = _pair("2026-10-30")
        self.lane.append(first, payload)
        changed, changed_payload = _pair(
            "2026-11-30", prev=first["envelope_sha256"], spec_digest="c" * 64
        )
        with self.assertRaises(V2LaneError):
            self.lane.append(changed, changed_payload)

    def test_clock_started_envelope_is_rejected(self) -> None:
        envelope, payload = _pair("2026-10-30")
        envelope["clock_started"] = True
        envelope["envelope_sha256"] = sha256_canonical(
            {key: value for key, value in envelope.items() if key != "envelope_sha256"}
        )
        with self.assertRaises(V2LaneError):
            self.lane.append(envelope, payload)

    def test_float_envelope_is_rejected(self) -> None:
        envelope, _ = _pair("2026-10-30")
        envelope["bucket_b_weight"] = 0.3
        with self.assertRaises(V2LaneError):
            verify_envelope(envelope)

    def test_payload_tamper_is_rejected(self) -> None:
        envelope, payload = _pair("2026-10-30")
        payload["target_weights"]["QUAL"] = 0.9
        with self.assertRaises(V2LaneError):
            self.lane.append(envelope, payload)

    def test_replay_detects_a_tampered_record(self) -> None:
        envelope, payload = _pair("2026-10-30")
        self.lane.append(envelope, payload)
        entry = json.loads(self.lane.records_path.read_text(encoding="utf-8"))
        entry["envelope"]["orders_placed"] = 1
        self.lane.records_path.write_text(json.dumps(entry) + "\n", encoding="utf-8")
        with self.assertRaises(V2LaneError):
            self.lane.replay()

    def test_replay_detects_head_mismatch(self) -> None:
        envelope, payload = _pair("2026-10-30")
        self.lane.append(envelope, payload)
        head = json.loads(self.lane.head_path.read_text(encoding="utf-8"))
        head["count"] = 99
        self.lane.head_path.write_text(json.dumps(head), encoding="utf-8")
        with self.assertRaises(V2LaneError):
            self.lane.replay()

    def test_replay_detects_tampered_head_signal_date(self) -> None:
        envelope, payload = _pair("2026-10-30")
        self.lane.append(envelope, payload)
        head = json.loads(self.lane.head_path.read_text(encoding="utf-8"))
        head["last_signal_date"] = "2026-01-01"
        self.lane.head_path.write_text(json.dumps(head), encoding="utf-8")
        with self.assertRaises(V2LaneError):
            self.lane.replay()

    def test_missing_records_with_nonempty_head_is_rejected(self) -> None:
        envelope, payload = _pair("2026-10-30")
        self.lane.append(envelope, payload)
        self.lane.records_path.unlink()
        with self.assertRaises(V2LaneError):
            self.lane.replay()

    def test_interrupted_head_write_is_recovered_on_next_append(self) -> None:
        first, first_payload = _pair("2026-10-30")
        self.lane.append(first, first_payload)
        second, second_payload = _pair("2026-11-30", prev=first["envelope_sha256"])
        self.lane.append(second, second_payload)
        head = json.loads(self.lane.head_path.read_text(encoding="utf-8"))
        head["count"] = 1
        head["last_envelope_sha256"] = first["envelope_sha256"]
        head["last_signal_date"] = "2026-10-30"
        self.lane.head_path.write_text(json.dumps(head), encoding="utf-8")
        third, third_payload = _pair("2026-12-30", prev=second["envelope_sha256"])
        recovered = self.lane.append(third, third_payload)
        self.assertEqual(recovered["count"], 3)
        self.assertEqual(len(self.lane.replay()), 3)


if __name__ == "__main__":
    unittest.main()


class V2LaneSeparatorTests(unittest.TestCase):
    def test_u2028_inside_payload_does_not_split_the_record(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            lane = V2ShadowLane(Path(temporary))
            payload = _payload("2026-10-30")
            payload["note"] = "a\u2028b"
            payload["record_sha256"] = compute_payload_sha256(payload)
            envelope = _envelope(payload)
            lane.append(envelope, payload)
            self.assertEqual(len(lane.replay()), 1)


class V2LaneSeparatorRepairTests(unittest.TestCase):
    def test_missing_trailing_newline_is_repaired_before_append(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            lane = V2ShadowLane(Path(temporary))
            first, first_payload = _pair("2026-10-30")
            lane.append(first, first_payload)
            data = lane.records_path.read_bytes()
            self.assertTrue(data.endswith(b"\n"))
            lane.records_path.write_bytes(data[:-1])
            second, second_payload = _pair("2026-11-30", prev=first["envelope_sha256"])
            lane.append(second, second_payload)
            self.assertEqual(len(lane.replay()), 2)


class V2LaneAnchorTests(unittest.TestCase):
    def _lane_with_record(self, root: Path) -> V2ShadowLane:
        lane = V2ShadowLane(root)
        envelope, payload = _pair("2026-10-30")
        lane.append(envelope, payload)
        return lane

    def test_anchor_and_verify(self) -> None:
        from shadow.ots import build_synthetic_ots_fixture

        with tempfile.TemporaryDirectory() as temporary:
            lane = self._lane_with_record(Path(temporary))
            digest = hashlib.sha256(lane.records_path.read_bytes()).hexdigest()
            ots_bytes, _ = build_synthetic_ots_fixture(digest)
            anchor = lane.anchor_records(ots_bytes)
            self.assertEqual(anchor["records_sha256"], digest)
            self.assertEqual(lane.verify_anchor(), anchor)

    def test_append_after_anchor_is_rejected(self) -> None:
        from shadow.ots import build_synthetic_ots_fixture

        with tempfile.TemporaryDirectory() as temporary:
            lane = self._lane_with_record(Path(temporary))
            digest = hashlib.sha256(lane.records_path.read_bytes()).hexdigest()
            ots_bytes, _ = build_synthetic_ots_fixture(digest)
            lane.anchor_records(ots_bytes)
            second, second_payload = _pair("2026-11-30", prev=lane.status()["last_envelope_sha256"])
            with self.assertRaises(V2LaneError):
                lane.append(second, second_payload)

    def test_tampered_proof_is_rejected(self) -> None:
        from shadow.ots import build_synthetic_ots_fixture

        with tempfile.TemporaryDirectory() as temporary:
            lane = self._lane_with_record(Path(temporary))
            digest = hashlib.sha256(lane.records_path.read_bytes()).hexdigest()
            ots_bytes, _ = build_synthetic_ots_fixture(digest)
            lane.anchor_records(ots_bytes)
            lane.proof_path.write_bytes(ots_bytes + b"\x00")
            with self.assertRaises(V2LaneError):
                lane.verify_anchor()

    def test_double_anchor_is_rejected(self) -> None:
        from shadow.ots import build_synthetic_ots_fixture

        with tempfile.TemporaryDirectory() as temporary:
            lane = self._lane_with_record(Path(temporary))
            digest = hashlib.sha256(lane.records_path.read_bytes()).hexdigest()
            ots_bytes, _ = build_synthetic_ots_fixture(digest)
            lane.anchor_records(ots_bytes)
            with self.assertRaises(V2LaneError):
                lane.anchor_records(ots_bytes)


class V2LaneAnchorMetadataTests(unittest.TestCase):
    def test_verify_anchor_rejects_corrupted_metadata(self) -> None:
        from shadow.ots import build_synthetic_ots_fixture

        with tempfile.TemporaryDirectory() as temporary:
            lane = V2ShadowLane(Path(temporary))
            envelope, payload = _pair("2026-10-30")
            lane.append(envelope, payload)
            digest = hashlib.sha256(lane.records_path.read_bytes()).hexdigest()
            ots_bytes, _ = build_synthetic_ots_fixture(digest)
            anchor = lane.anchor_records(ots_bytes)
            anchor["record_count"] = 999
            anchor["last_envelope_sha256"] = "0" * 64
            lane.anchor_path.write_text(json.dumps(anchor), encoding="utf-8")
            with self.assertRaises(V2LaneError):
                lane.verify_anchor()

    def test_anchor_preserves_bytes_without_trailing_newline(self) -> None:
        from shadow.ots import build_synthetic_ots_fixture

        with tempfile.TemporaryDirectory() as temporary:
            lane = V2ShadowLane(Path(temporary))
            envelope, payload = _pair("2026-10-30")
            lane.append(envelope, payload)
            data = lane.records_path.read_bytes()[:-1]
            lane.records_path.write_bytes(data)
            digest = hashlib.sha256(data).hexdigest()
            ots_bytes, _ = build_synthetic_ots_fixture(digest)
            lane.anchor_records(ots_bytes)
            self.assertEqual(lane.records_path.read_bytes(), data)
            lane.verify_anchor()


class V2LaneSealedBytesTests(unittest.TestCase):
    def test_read_paths_do_not_mutate_a_sealed_file(self) -> None:
        from shadow.ots import build_synthetic_ots_fixture

        with tempfile.TemporaryDirectory() as temporary:
            lane = V2ShadowLane(Path(temporary))
            envelope, payload = _pair("2026-10-30")
            lane.append(envelope, payload)
            data = lane.records_path.read_bytes()[:-1]
            lane.records_path.write_bytes(data)
            digest = hashlib.sha256(data).hexdigest()
            ots_bytes, _ = build_synthetic_ots_fixture(digest)
            lane.anchor_records(ots_bytes)
            lane.status()
            lane.replay()
            lane.snapshot()
            self.assertEqual(lane.records_path.read_bytes(), data)
            lane.verify_anchor()
