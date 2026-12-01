"""Backup, verify, and restore a V2 shadow lane directory.

A backup is a zip with the lane's ``records.jsonl`` and ``head.json`` plus a
manifest that pins their SHA-256 digests, the chain id, the record count, and
the last envelope hash. When the lane has an OpenTimestamps anchor
(``anchor.json`` and ``records.jsonl.ots``), both files are carried in the zip
and the manifest records whether the anchor covers the backed-up records.
Verification replays the extracted records through ``V2ShadowLane`` and checks
a fresh anchor with ``verify_anchor()`` before declaring the backup usable.

The tool is deliberately non-destructive: restore refuses a non-empty
destination and never touches a live lane directory.
"""

from __future__ import annotations

import argparse
from datetime import datetime, timezone
import hashlib
import io
import json
from pathlib import Path
import tempfile
import zipfile

from shadow.v2_lane import V2LaneError, V2ShadowLane

BACKUP_SCHEMA = "qsl.v2_shadow_backup.v1"
_MANIFEST = "manifest.json"
_RECORDS = "records.jsonl"
_HEAD = "head.json"
_ANCHOR = "anchor.json"
_PROOF = "records.jsonl.ots"
_REQUIRED_FILES = (_RECORDS, _HEAD)
_ANCHOR_FILES = (_ANCHOR, _PROOF)


class V2BackupError(ValueError):
    """Raised when a backup is missing, corrupt, or unsafe to restore."""


def _sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def _parse_anchor(data: bytes) -> dict:
    try:
        anchor = json.loads(data.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise V2BackupError("anchor.json is not valid JSON") from exc
    if not isinstance(anchor, dict):
        raise V2BackupError("anchor.json must be an object")
    return anchor


def _anchor_covers(
    anchor: dict, records_bytes: bytes, record_count: int, last_envelope_sha256: object
) -> bool:
    """Return True when the anchor commits to exactly these records bytes."""
    return (
        anchor.get("record_count") == record_count
        and anchor.get("last_envelope_sha256") == last_envelope_sha256
        and anchor.get("records_sha256") == _sha256_bytes(records_bytes)
    )


def _read_lane_files(lane_root: Path) -> dict[str, bytes]:
    records = lane_root / _RECORDS
    head = lane_root / _HEAD
    if not records.is_file() or not head.is_file():
        raise V2BackupError("lane root must contain records.jsonl and head.json")
    return {_RECORDS: records.read_bytes(), _HEAD: head.read_bytes()}


def create_backup(lane_root: str | Path, destination: str | Path, *, now: datetime | None = None) -> dict:
    """Verify the lane, then write a self-describing zip backup."""
    root = Path(lane_root)
    target = Path(destination)
    if target.exists():
        raise V2BackupError("destination already exists")
    if not root.is_dir():
        raise V2BackupError("lane root must contain records.jsonl and head.json")
    lane = V2ShadowLane.open(root)
    try:
        snapshot = lane.snapshot(include_anchor=True)
    except V2LaneError as exc:
        raise V2BackupError(str(exc)) from exc
    except OSError as exc:
        raise V2BackupError("lane files are not readable") from exc
    records = snapshot["records"]
    head = snapshot["head"]
    files = {_RECORDS: snapshot["records_bytes"], _HEAD: snapshot["head_bytes"]}
    if not files[_RECORDS] or not files[_HEAD]:
        raise V2BackupError("lane root must contain records.jsonl and head.json")
    anchor = None
    if snapshot["anchor_bytes"] is not None:
        anchor = _parse_anchor(snapshot["anchor_bytes"])
        files[_ANCHOR] = snapshot["anchor_bytes"]
        files[_PROOF] = snapshot["proof_bytes"]
    created_at = (now or datetime.now(timezone.utc)).astimezone(timezone.utc)
    manifest = {
        "schema": BACKUP_SCHEMA,
        "created_at": created_at.isoformat().replace("+00:00", "Z"),
        "chain_id": head["chain_id"],
        "record_count": len(records),
        "last_envelope_sha256": head["last_envelope_sha256"],
        "spec_digest": head["spec_digest"],
        "files": {name: _sha256_bytes(data) for name, data in files.items()},
    }
    if anchor is not None:
        covers = _anchor_covers(anchor, files[_RECORDS], len(records), head["last_envelope_sha256"])
        manifest["anchor"] = {
            "status": "fresh" if covers else "stale",
            "covers_records": covers,
            "record_count": anchor.get("record_count"),
            "last_envelope_sha256": anchor.get("last_envelope_sha256"),
            "records_sha256": anchor.get("records_sha256"),
            "proof_sha256": anchor.get("proof_sha256"),
        }
    target.parent.mkdir(parents=True, exist_ok=True)
    with zipfile.ZipFile(target, "w", compression=zipfile.ZIP_DEFLATED) as archive:
        for name, data in files.items():
            archive.writestr(name, data)
        archive.writestr(_MANIFEST, json.dumps(manifest, sort_keys=True, indent=2) + "\n")
    return manifest


def _read_backup_bytes(path: str | Path) -> bytes:
    archive_path = Path(path)
    if not archive_path.is_file():
        raise V2BackupError("backup file does not exist")
    try:
        return archive_path.read_bytes()
    except OSError as exc:
        raise V2BackupError("backup file is not readable") from exc


def _verify_archive(raw: bytes) -> tuple[dict, dict[str, bytes]]:
    """Verify one in-memory archive, returning its manifest and file bytes.

    Every entry actually present in the zip must be described by the manifest.
    Checking only manifest-listed files would let a zip whose manifest lost the
    anchor block/digests pass while still carrying ``anchor.json`` and
    ``records.jsonl.ots``; those files would then be silently dropped by
    restore.
    """
    try:
        with zipfile.ZipFile(io.BytesIO(raw)) as archive:
            entries = archive.namelist()
            names = set(entries)
            if len(entries) != len(names):
                raise V2BackupError("backup contains duplicate entries")
            if _MANIFEST not in names or not set(_REQUIRED_FILES).issubset(names):
                raise V2BackupError("backup is missing required entries")
            try:
                manifest = json.loads(archive.read(_MANIFEST).decode("utf-8"))
            except (UnicodeDecodeError, json.JSONDecodeError) as exc:
                raise V2BackupError("backup manifest is not valid JSON") from exc
            if not isinstance(manifest, dict) or manifest.get("schema") != BACKUP_SCHEMA:
                raise V2BackupError("backup manifest schema is not supported")
            expected = manifest.get("files")
            if not isinstance(expected, dict) or not set(_REQUIRED_FILES).issubset(expected):
                raise V2BackupError("backup manifest does not describe the required files")
            if not set(expected).issubset(set(_REQUIRED_FILES) | set(_ANCHOR_FILES)):
                raise V2BackupError("backup manifest lists unsupported files")
            anchor_files = [name for name in _ANCHOR_FILES if name in expected]
            if len(anchor_files) == 1:
                raise V2BackupError("backup manifest describes only one anchor file")
            if not set(anchor_files).issubset(names):
                raise V2BackupError("backup is missing the anchor entries described by the manifest")
            if anchor_files and not isinstance(manifest.get("anchor"), dict):
                raise V2BackupError("backup manifest is missing anchor metadata")
            if not anchor_files and manifest.get("anchor") is not None:
                raise V2BackupError("backup manifest describes an anchor that is not present")
            unexpected = names - (set(expected) | {_MANIFEST})
            if unexpected:
                raise V2BackupError(
                    "backup contains entries not described by the manifest: "
                    + ", ".join(sorted(unexpected))
                )
            missing = set(expected) - names
            if missing:
                raise V2BackupError(
                    "backup is missing entries described by the manifest: "
                    + ", ".join(sorted(missing))
                )
            data = {name: archive.read(name) for name in expected}
    except zipfile.BadZipFile as exc:
        raise V2BackupError("backup is not a valid zip") from exc

    for name, payload in data.items():
        if expected.get(name) != _sha256_bytes(payload):
            raise V2BackupError(f"backup digest mismatch for {name}")

    with tempfile.TemporaryDirectory() as temporary:
        root = Path(temporary)
        for name, payload in data.items():
            (root / name).write_bytes(payload)
        lane = V2ShadowLane(root, chain_id=str(manifest.get("chain_id", "")))
        records = lane.replay()
        head = lane.status()
        anchor_meta = manifest.get("anchor")
        if isinstance(anchor_meta, dict):
            anchor = _parse_anchor(data[_ANCHOR])
            if anchor.get("proof_sha256") != _sha256_bytes(data[_PROOF]):
                raise V2BackupError("backup anchor proof digest does not match records.jsonl.ots")
            for key in ("record_count", "last_envelope_sha256", "records_sha256"):
                if anchor_meta.get(key) != anchor.get(key):
                    raise V2BackupError(f"backup anchor metadata mismatch for {key}")
            covers = _anchor_covers(
                anchor, data[_RECORDS], len(records), head["last_envelope_sha256"]
            )
            status = "fresh" if covers else "stale"
            if anchor_meta.get("status") != status:
                raise V2BackupError("backup anchor coverage does not match the manifest")
            if "covers_records" in anchor_meta and anchor_meta.get("covers_records") is not covers:
                raise V2BackupError("backup anchor coverage does not match the manifest")
            if covers:
                try:
                    V2ShadowLane.open(root).verify_anchor()
                except V2LaneError as exc:
                    raise V2BackupError(f"backup anchor does not verify: {exc}") from exc
    if len(records) != manifest.get("record_count"):
        raise V2BackupError("backup record count does not match the manifest")
    if head["last_envelope_sha256"] != manifest.get("last_envelope_sha256"):
        raise V2BackupError("backup last envelope hash does not match the manifest")
    if head["spec_digest"] != manifest.get("spec_digest"):
        raise V2BackupError("backup spec digest does not match the manifest")
    if head["chain_id"] != manifest.get("chain_id"):
        raise V2BackupError("backup chain id does not match the manifest")
    return manifest, data


def verify_backup(path: str | Path) -> dict:
    """Verify file digests, lane replay, manifest counts, and any anchor."""
    manifest, _ = _verify_archive(_read_backup_bytes(path))
    return manifest


def restore_backup(path: str | Path, destination: str | Path) -> dict:
    """Verify a backup, then restore its verified bytes into an empty directory.

    The archive is read and verified exactly once; restore writes only the
    bytes returned by that verification, so the zip cannot change between
    verification and restore.
    """
    manifest, data = _verify_archive(_read_backup_bytes(path))
    target = Path(destination)
    if target.exists() and (not target.is_dir() or any(target.iterdir())):
        raise V2BackupError("destination must be absent or an empty directory")
    expected = manifest.get("files", {})
    names = list(_REQUIRED_FILES) + [name for name in _ANCHOR_FILES if name in expected]
    target.mkdir(parents=True, exist_ok=True)
    for name in names:
        (target / name).write_bytes(data[name])
    lane = V2ShadowLane(target, chain_id=str(manifest["chain_id"]))
    lane.verify_chain()
    anchor_meta = manifest.get("anchor")
    if isinstance(anchor_meta, dict) and anchor_meta.get("status") == "fresh":
        try:
            V2ShadowLane.open(target).verify_anchor()
        except V2LaneError as exc:
            raise V2BackupError(f"restored anchor does not verify: {exc}") from exc
    return manifest


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Backup, verify, or restore a V2 shadow lane")
    subparsers = parser.add_subparsers(dest="command", required=True)
    create = subparsers.add_parser("create")
    create.add_argument("--lane", required=True)
    create.add_argument("--out", required=True)
    verify = subparsers.add_parser("verify")
    verify.add_argument("--backup", required=True)
    restore = subparsers.add_parser("restore")
    restore.add_argument("--backup", required=True)
    restore.add_argument("--dest", required=True)
    args = parser.parse_args(argv)
    if args.command == "create":
        manifest = create_backup(args.lane, args.out)
    elif args.command == "verify":
        manifest = verify_backup(args.backup)
    else:
        manifest = restore_backup(args.backup, args.dest)
    print(json.dumps(manifest, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())


__all__ = (
    "BACKUP_SCHEMA",
    "V2BackupError",
    "create_backup",
    "restore_backup",
    "verify_backup",
)
