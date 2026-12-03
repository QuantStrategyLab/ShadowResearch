"""V2 shadow lane (S2): append-only envelopes plus detached candidate payloads.

The lane is deliberately isolated from the ``policy_v0_pre`` production chain.
It appends a no-float envelope (canonical body) and stores the original
float-bearing candidate payload beside it. Every append verifies:

- the envelope digest and its ``orders_placed=0`` / ``kelly_applied=false`` /
  ``clock_started=false`` invariants;
- the payload digest against ``payload_sha256``;
- the previous-envelope hash link, strictly increasing signal dates, and one
  spec digest per chain.

It cannot start a forward clock or place an order: ``clock_started=true`` and
any order-bearing envelope are rejected. OpenTimestamps anchoring and the
20-session acceptance report remain S3 work.
"""

from __future__ import annotations

from collections.abc import Mapping
from contextlib import contextmanager
from datetime import date
import fcntl
import hashlib
import json
import os
from pathlib import Path
import re
import threading
from typing import Any, Iterator

from shadow.ledger import sha256_canonical
from shadow.ots import verify_ots_bytes

ENVELOPE_SCHEMA = "qsl.v2_shadow_envelope.v1"
PAYLOAD_SCHEMA = "qsl.v2_shadow_candidate.v1"
GENESIS_PREV = "0" * 64
DEFAULT_CHAIN_ID = "shadow-v2-drill"

_HEX64 = re.compile(r"^[0-9a-f]{64}$")
_SIGNAL_DATE = re.compile(r"^[0-9]{4}-[0-9]{2}-[0-9]{2}$")
_REQUIRED_ENVELOPE = frozenset(
    {
        "schema",
        "chain_id",
        "payload_sha256",
        "signal_date",
        "spec_digest",
        "prev_record_sha256",
        "orders_placed",
        "kelly_applied",
        "clock_started",
    }
)


class V2LaneError(ValueError):
    """Raised when an envelope, payload, or chain link violates its contract."""


def _require_mapping(value: object, field_name: str) -> Mapping[str, Any]:
    if not isinstance(value, Mapping):
        raise V2LaneError(f"{field_name} must be a mapping")
    return value


def _require_hex64(value: object, field_name: str) -> str:
    if not isinstance(value, str) or not _HEX64.fullmatch(value):
        raise V2LaneError(f"{field_name} must be a 64-character lowercase hex digest")
    return value


def _contains_float(value: object) -> bool:
    if isinstance(value, float):
        return True
    if isinstance(value, Mapping):
        return any(_contains_float(item) for item in value.values())
    if isinstance(value, (list, tuple)):
        return any(_contains_float(item) for item in value)
    return False


def compute_payload_sha256(payload: Mapping[str, Any]) -> str:
    """Hash the float-bearing candidate payload with the V2 canonical JSON rules."""
    body = {key: value for key, value in payload.items() if key != "record_sha256"}
    text = json.dumps(
        body,
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
        allow_nan=False,
    )
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def verify_envelope(envelope: Mapping[str, Any], *, expected_chain_id: str = DEFAULT_CHAIN_ID) -> None:
    """Verify a no-float envelope's digest, schema, and shadow invariants."""
    payload = _require_mapping(envelope, "envelope")
    missing = _REQUIRED_ENVELOPE - set(payload)
    if missing:
        raise V2LaneError(f"envelope missing fields: {sorted(missing)}")
    if payload.get("schema") != ENVELOPE_SCHEMA:
        raise V2LaneError(f"envelope schema must be {ENVELOPE_SCHEMA!r}")
    if payload.get("chain_id") != expected_chain_id:
        raise V2LaneError("envelope chain_id does not match this lane")
    if _contains_float(payload):
        raise V2LaneError("envelope must not contain floats")
    declared = _require_hex64(payload.get("envelope_sha256"), "envelope_sha256")
    body = {key: value for key, value in payload.items() if key != "envelope_sha256"}
    if sha256_canonical(body) != declared:
        raise V2LaneError("envelope_sha256 does not match the canonical body")
    if payload.get("orders_placed") != 0:
        raise V2LaneError("orders_placed must be 0")
    if payload.get("kelly_applied") is not False:
        raise V2LaneError("kelly_applied must be false")
    if payload.get("clock_started") is not False:
        raise V2LaneError("clock_started must be false; the lane cannot start a clock")
    _require_hex64(payload.get("payload_sha256"), "payload_sha256")
    _require_hex64(payload.get("spec_digest"), "spec_digest")
    signal_date = payload.get("signal_date")
    if not isinstance(signal_date, str) or not _SIGNAL_DATE.fullmatch(signal_date):
        raise V2LaneError("signal_date must be YYYY-MM-DD")
    date.fromisoformat(signal_date)


def verify_payload(payload: Mapping[str, Any], envelope: Mapping[str, Any]) -> None:
    """Verify the detached payload digest and its link to the envelope."""
    body = _require_mapping(payload, "payload")
    if body.get("schema") != PAYLOAD_SCHEMA:
        raise V2LaneError(f"payload schema must be {PAYLOAD_SCHEMA!r}")
    if body.get("signal_date") != envelope.get("signal_date"):
        raise V2LaneError("payload signal_date does not match the envelope")
    declared = _require_hex64(body.get("record_sha256"), "payload record_sha256")
    if compute_payload_sha256(body) != declared:
        raise V2LaneError("payload record_sha256 does not match the payload")
    if declared != envelope.get("payload_sha256"):
        raise V2LaneError("payload_sha256 does not match the payload record_sha256")


_LANE_RLOCKS_GUARD = threading.Lock()
_LANE_RLOCKS: dict[Path, threading.RLock] = {}
_LOCK_DEPTHS = threading.local()


def _lane_rlock(root: Path) -> threading.RLock:
    with _LANE_RLOCKS_GUARD:
        lock = _LANE_RLOCKS.get(root)
        if lock is None:
            lock = threading.RLock()
            _LANE_RLOCKS[root] = lock
        return lock


def _active_lock_depths() -> dict[Path, int]:
    depths = getattr(_LOCK_DEPTHS, "depths", None)
    if depths is None:
        depths = {}
        _LOCK_DEPTHS.depths = depths
    return depths


class V2ShadowLane:
    """A single-writer append-only chain for V2 drill records."""

    def __init__(self, root: str | Path, chain_id: str = DEFAULT_CHAIN_ID) -> None:
        if not isinstance(chain_id, str) or not chain_id or chain_id != chain_id.strip():
            raise V2LaneError("chain_id must be a non-empty string without whitespace")
        self.root = Path(root)
        self.chain_id = chain_id
        self.records_path = self.root / "records.jsonl"
        self.head_path = self.root / "head.json"
        self.anchor_path = self.root / "anchor.json"
        self.proof_path = self.root / "records.jsonl.ots"
        self.lock_path = self.root / "lock"

    @classmethod
    def open(cls, root: str | Path) -> "V2ShadowLane":
        """Open a lane using the chain id persisted in its head."""
        candidate = cls(root)
        if candidate.head_path.exists():
            try:
                head = json.loads(candidate.head_path.read_text(encoding="utf-8"))
            except (OSError, json.JSONDecodeError) as exc:
                raise V2LaneError("head.json is not readable") from exc
            chain_id = head.get("chain_id") if isinstance(head, dict) else None
            if isinstance(chain_id, str) and chain_id:
                candidate = cls(root, chain_id=chain_id)
        return candidate

    def verify_chain(self, *, repair: bool = False) -> dict[str, Any]:
        """Validate the chain without writing; return the reconstructed head."""
        with self._locked():
            _, head = self._reconcile_locked(repair=repair)
            return dict(head)

    def snapshot(self, *, include_anchor: bool = False) -> dict[str, Any]:
        """Return records, head, and exact file bytes under one writer lock.

        With ``include_anchor`` the anchor-pair existence check and the reads of
        ``anchor.json`` / ``records.jsonl.ots`` happen under the same lock that
        ``anchor_records()`` uses to publish both files, so a concurrent anchor
        cannot yield a partial pair or be omitted from the snapshot.
        """
        with self._locked():
            if include_anchor:
                has_anchor = self.anchor_path.is_file()
                has_proof = self.proof_path.is_file()
                if has_anchor != has_proof:
                    raise V2LaneError(
                        "lane must contain both anchor.json and records.jsonl.ots or neither"
                    )
            records, head = self._reconcile_locked()
            records_bytes = self.records_path.read_bytes() if self.records_path.exists() else b""
            head_bytes = self.head_path.read_bytes() if self.head_path.exists() else b""
            result = {
                "records": records,
                "head": dict(head),
                "records_bytes": records_bytes,
                "head_bytes": head_bytes,
            }
            if include_anchor:
                result["anchor_bytes"] = self.anchor_path.read_bytes() if has_anchor else None
                result["proof_bytes"] = self.proof_path.read_bytes() if has_proof else None
            return result

    @contextmanager
    def _locked(self) -> Iterator[None]:
        key = self.root.resolve()
        rlock = _lane_rlock(key)
        depths = _active_lock_depths()
        with rlock:
            depth = depths.get(key, 0)
            if depth > 0:
                depths[key] = depth + 1
                try:
                    yield
                finally:
                    depths[key] = depth
                return
            self.root.mkdir(parents=True, exist_ok=True)
            with self.lock_path.open("a+") as handle:
                fcntl.flock(handle.fileno(), fcntl.LOCK_EX)
                depths[key] = 1
                try:
                    yield
                finally:
                    depths.pop(key, None)
                    fcntl.flock(handle.fileno(), fcntl.LOCK_UN)

    def _read_head(self) -> dict[str, Any]:
        if not self.head_path.exists():
            return {
                "chain_id": self.chain_id,
                "count": 0,
                "last_envelope_sha256": GENESIS_PREV,
                "last_signal_date": "",
                "spec_digest": "",
            }
        payload = json.loads(self.head_path.read_text(encoding="utf-8"))
        if not isinstance(payload, dict):
            raise V2LaneError("head.json must be an object")
        return payload

    def _write_head(self, head: Mapping[str, Any]) -> None:
        temporary = self.head_path.with_suffix(".json.tmp")
        temporary.write_text(json.dumps(dict(head), sort_keys=True, indent=2) + "\n", encoding="utf-8")
        with temporary.open("rb") as handle:
            os.fsync(handle.fileno())
        os.replace(temporary, self.head_path)

    def _parse_records(self) -> list[dict[str, Any]]:
        if not self.records_path.exists():
            return []
        records: list[dict[str, Any]] = []
        previous = GENESIS_PREV
        last_signal_date = ""
        spec_digest = ""
        for number, line in enumerate(self.records_path.read_text(encoding="utf-8").split("\n"), start=1):
            if not line.strip():
                continue
            try:
                entry = json.loads(line)
            except json.JSONDecodeError as exc:
                raise V2LaneError(f"record {number} is not valid JSON") from exc
            entry_map = _require_mapping(entry, f"record {number}")
            envelope = _require_mapping(entry_map.get("envelope"), f"record {number} envelope")
            payload = _require_mapping(entry_map.get("payload"), f"record {number} payload")
            verify_envelope(envelope, expected_chain_id=self.chain_id)
            verify_payload(payload, envelope)
            if envelope["prev_record_sha256"] != previous:
                raise V2LaneError(f"record {number} breaks the hash chain")
            if last_signal_date and envelope["signal_date"] <= last_signal_date:
                raise V2LaneError(f"record {number} signal_date is not increasing")
            if spec_digest and envelope["spec_digest"] != spec_digest:
                raise V2LaneError(f"record {number} changes spec_digest")
            previous = envelope["envelope_sha256"]
            last_signal_date = envelope["signal_date"]
            spec_digest = envelope["spec_digest"]
            records.append({"envelope": dict(envelope), "payload": dict(payload)})
        return records

    def _expected_head(self, records: list[dict[str, Any]]) -> dict[str, Any]:
        if not records:
            return {
                "chain_id": self.chain_id,
                "count": 0,
                "last_envelope_sha256": GENESIS_PREV,
                "last_signal_date": "",
                "spec_digest": "",
            }
        last = records[-1]["envelope"]
        return {
            "chain_id": self.chain_id,
            "count": len(records),
            "last_envelope_sha256": last["envelope_sha256"],
            "last_signal_date": last["signal_date"],
            "spec_digest": last["spec_digest"],
        }

    def _head_matches(self, head: Mapping[str, Any], expected: Mapping[str, Any]) -> bool:
        return (
            head.get("chain_id") == expected["chain_id"]
            and int(head.get("count", -1)) == expected["count"]
            and head.get("last_envelope_sha256") == expected["last_envelope_sha256"]
            and head.get("last_signal_date") == expected["last_signal_date"]
            and head.get("spec_digest") == expected["spec_digest"]
        )

    def _head_is_prefix(self, head: Mapping[str, Any], records: list[dict[str, Any]]) -> bool:
        count = int(head.get("count", -1))
        if count == 0:
            return head.get("chain_id") == self.chain_id and head.get("last_envelope_sha256") == GENESIS_PREV
        if count > len(records):
            return False
        last = records[count - 1]["envelope"]
        return (
            head.get("chain_id") == self.chain_id
            and head.get("last_envelope_sha256") == last["envelope_sha256"]
            and head.get("last_signal_date") == last["signal_date"]
            and head.get("spec_digest") == last["spec_digest"]
        )

    def _ensure_record_separator(self) -> None:
        if not self.records_path.exists():
            return
        data = self.records_path.read_bytes()
        if data and not data.endswith(b"\n"):
            with self.records_path.open("ab") as handle:
                handle.write(b"\n")
                handle.flush()
                os.fsync(handle.fileno())

    def _reconcile_locked(
        self, *, repair: bool | None = None
    ) -> tuple[list[dict[str, Any]], dict[str, Any]]:
        if repair is None:
            repair = not self.anchor_path.exists()
        if repair:
            self._ensure_record_separator()
        records = self._parse_records()
        expected = self._expected_head(records)
        head = self._read_head()
        if self._head_matches(head, expected):
            return records, expected
        if self._head_is_prefix(head, records) and int(head.get("count", 0)) < expected["count"]:
            # An interrupted append left durable records behind a stale head.
            if repair:
                self._write_head(expected)
                return records, expected
        raise V2LaneError("head does not match the records")

    def status(self) -> dict[str, Any]:
        with self._locked():
            _, head = self._reconcile_locked()
            return dict(head)

    def anchor_records(self, ots_bytes: bytes) -> dict[str, Any]:
        """Verify an OpenTimestamps proof for the current records file and seal the lane.

        The proof must commit to the exact ``records.jsonl`` bytes. An anchored
        lane refuses further appends; start a new chain for more records.
        """
        with self._locked():
            if self.anchor_path.exists():
                raise V2LaneError("lane is already anchored")
            _, head = self._reconcile_locked(repair=False)
            records_bytes = self.records_path.read_bytes()
            digest = hashlib.sha256(records_bytes).hexdigest()
            ok, meta = verify_ots_bytes(ots_bytes, digest)
            if not ok:
                raise V2LaneError(f"OTS proof rejected: {meta}")
            temporary = self.proof_path.with_suffix(".ots.tmp")
            temporary.write_bytes(ots_bytes)
            with temporary.open("rb") as handle:
                os.fsync(handle.fileno())
            os.replace(temporary, self.proof_path)
            anchor = {
                "schema": "qsl.v2_shadow_anchor.v1",
                "records_sha256": digest,
                "proof_sha256": hashlib.sha256(ots_bytes).hexdigest(),
                "record_count": int(head["count"]),
                "last_envelope_sha256": head["last_envelope_sha256"],
            }
            temporary_anchor = self.anchor_path.with_suffix(".json.tmp")
            temporary_anchor.write_text(json.dumps(anchor, sort_keys=True, indent=2) + "\n", encoding="utf-8")
            with temporary_anchor.open("rb") as handle:
                os.fsync(handle.fileno())
            os.replace(temporary_anchor, self.anchor_path)
            directory_fd = os.open(self.root, os.O_RDONLY)
            try:
                os.fsync(directory_fd)
            finally:
                os.close(directory_fd)
            return anchor

    def verify_anchor(self) -> dict[str, Any]:
        """Re-verify the stored OTS proof against the current records file."""
        with self._locked():
            if not self.anchor_path.exists() or not self.proof_path.exists():
                raise V2LaneError("lane has no anchor")
            anchor = json.loads(self.anchor_path.read_text(encoding="utf-8"))
            ots_bytes = self.proof_path.read_bytes()
            records, head = self._reconcile_locked(repair=False)
            digest = hashlib.sha256(self.records_path.read_bytes()).hexdigest()
            if anchor.get("record_count") != len(records):
                raise V2LaneError("anchor record count does not match the records")
            if anchor.get("last_envelope_sha256") != head["last_envelope_sha256"]:
                raise V2LaneError("anchor last envelope hash does not match the records")
            if anchor.get("records_sha256") != digest:
                raise V2LaneError("records file no longer matches the anchor")
            if anchor.get("proof_sha256") != hashlib.sha256(ots_bytes).hexdigest():
                raise V2LaneError("OTS proof bytes no longer match the anchor")
            ok, meta = verify_ots_bytes(ots_bytes, digest)
            if not ok:
                raise V2LaneError(f"OTS proof rejected: {meta}")
            return anchor

    def append(self, envelope: Mapping[str, Any], payload: Mapping[str, Any]) -> dict[str, Any]:
        """Append one verified envelope/payload pair and return the new head."""
        verify_envelope(envelope, expected_chain_id=self.chain_id)
        verify_payload(payload, envelope)
        with self._locked():
            if self.anchor_path.exists():
                raise V2LaneError("lane is anchored; start a new chain for more records")
            _, head = self._reconcile_locked()
            if envelope["prev_record_sha256"] != head["last_envelope_sha256"]:
                raise V2LaneError("prev_record_sha256 does not match the current head")
            signal_date = envelope["signal_date"]
            if head["last_signal_date"] and signal_date <= head["last_signal_date"]:
                raise V2LaneError("signal_date must strictly increase")
            if head["spec_digest"] and envelope["spec_digest"] != head["spec_digest"]:
                raise V2LaneError("spec_digest changed inside one chain")
            line = json.dumps(
                {"envelope": dict(envelope), "payload": dict(payload)},
                ensure_ascii=False,
                sort_keys=True,
                separators=(",", ":"),
                allow_nan=False,
            )
            with self.records_path.open("a", encoding="utf-8") as handle:
                handle.write(line + "\n")
                handle.flush()
                os.fsync(handle.fileno())
            new_head = {
                "chain_id": self.chain_id,
                "count": int(head["count"]) + 1,
                "last_envelope_sha256": envelope["envelope_sha256"],
                "last_signal_date": signal_date,
                "spec_digest": envelope["spec_digest"],
            }
            self._write_head(new_head)
            return dict(new_head)

    def replay(self) -> list[dict[str, Any]]:
        """Read and verify the whole chain under the writer lock."""
        with self._locked():
            records, head = self._reconcile_locked()
            if int(head["count"]) != len(records):
                raise V2LaneError("head count does not match the record count")
            return records

__all__ = (
    "DEFAULT_CHAIN_ID",
    "ENVELOPE_SCHEMA",
    "GENESIS_PREV",
    "PAYLOAD_SCHEMA",
    "V2LaneError",
    "V2ShadowLane",
    "compute_payload_sha256",
    "verify_envelope",
    "verify_payload",
)
