from __future__ import annotations

import json

import pytest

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


def test_append_and_replay_two_records(tmp_path) -> None:
    lane = V2ShadowLane(tmp_path)
    first, first_payload = _pair("2026-10-30")
    head = lane.append(first, first_payload)
    assert head["count"] == 1
    second, second_payload = _pair("2026-11-30", prev=first["envelope_sha256"])
    head = lane.append(second, second_payload)
    assert head["count"] == 2
    records = lane.replay()
    assert [record["envelope"]["signal_date"] for record in records] == ["2026-10-30", "2026-11-30"]
    assert lane.status()["last_envelope_sha256"] == second["envelope_sha256"]


def test_empty_status_is_genesis(tmp_path) -> None:
    status = V2ShadowLane(tmp_path).status()
    assert status["count"] == 0
    assert status["last_envelope_sha256"] == GENESIS_PREV
    assert status["last_signal_date"] == ""


def test_wrong_previous_hash_is_rejected(tmp_path) -> None:
    lane = V2ShadowLane(tmp_path)
    envelope, payload = _pair("2026-10-30", prev="b" * 64)
    with pytest.raises(V2LaneError):
        lane.append(envelope, payload)


def test_duplicate_or_older_signal_date_is_rejected(tmp_path) -> None:
    lane = V2ShadowLane(tmp_path)
    first, payload = _pair("2026-10-30")
    lane.append(first, payload)
    duplicate, dup_payload = _pair("2026-10-30", prev=first["envelope_sha256"])
    with pytest.raises(V2LaneError):
        lane.append(duplicate, dup_payload)
    older, older_payload = _pair("2026-09-30", prev=first["envelope_sha256"])
    with pytest.raises(V2LaneError):
        lane.append(older, older_payload)


def test_spec_digest_cannot_change_inside_a_chain(tmp_path) -> None:
    lane = V2ShadowLane(tmp_path)
    first, payload = _pair("2026-10-30")
    lane.append(first, payload)
    changed, changed_payload = _pair("2026-11-30", prev=first["envelope_sha256"], spec_digest="c" * 64)
    with pytest.raises(V2LaneError):
        lane.append(changed, changed_payload)


def test_clock_started_envelope_is_rejected(tmp_path) -> None:
    lane = V2ShadowLane(tmp_path)
    envelope, payload = _pair("2026-10-30")
    envelope["clock_started"] = True
    envelope["envelope_sha256"] = sha256_canonical(
        {key: value for key, value in envelope.items() if key != "envelope_sha256"}
    )
    with pytest.raises(V2LaneError):
        lane.append(envelope, payload)


def test_float_envelope_is_rejected(tmp_path) -> None:
    lane = V2ShadowLane(tmp_path)
    envelope, payload = _pair("2026-10-30")
    envelope["bucket_b_weight"] = 0.3
    with pytest.raises(V2LaneError):
        verify_envelope(envelope)


def test_payload_tamper_is_rejected(tmp_path) -> None:
    lane = V2ShadowLane(tmp_path)
    envelope, payload = _pair("2026-10-30")
    payload["target_weights"]["QUAL"] = 0.9
    with pytest.raises(V2LaneError):
        lane.append(envelope, payload)


def test_replay_detects_a_tampered_record(tmp_path) -> None:
    lane = V2ShadowLane(tmp_path)
    envelope, payload = _pair("2026-10-30")
    lane.append(envelope, payload)
    entry = json.loads(lane.records_path.read_text(encoding="utf-8"))
    entry["envelope"]["orders_placed"] = 1
    lane.records_path.write_text(json.dumps(entry) + "\n", encoding="utf-8")
    with pytest.raises(V2LaneError):
        lane.replay()


def test_replay_detects_head_mismatch(tmp_path) -> None:
    lane = V2ShadowLane(tmp_path)
    envelope, payload = _pair("2026-10-30")
    lane.append(envelope, payload)
    head = json.loads(lane.head_path.read_text(encoding="utf-8"))
    head["count"] = 99
    lane.head_path.write_text(json.dumps(head), encoding="utf-8")
    with pytest.raises(V2LaneError):
        lane.replay()
