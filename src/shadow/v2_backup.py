"""Backup, verify, and restore a V2 shadow lane directory.

A backup is a zip with the lane's ``records.jsonl`` and ``head.json`` plus a
manifest that pins their SHA-256 digests, the chain id, the record count, and
the last envelope hash. Verification replays the extracted records through
``V2ShadowLane`` before declaring the backup usable.

The tool is deliberately non-destructive: restore refuses a non-empty
destination and never touches a live lane directory.
"""

from __future__ import annotations

import argparse
from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path
import tempfile
import zipfile

from shadow.v2_lane import V2LaneError, V2ShadowLane

BACKUP_SCHEMA = "qsl.v2_shadow_backup.v1"
_MANIFEST = "manifest.json"
_RECORDS = "records.jsonl"
_HEAD = "head.json"
_REQUIRED_FILES = (_RECORDS, _HEAD)


class V2BackupError(ValueError):
    """Raised when a backup is missing, corrupt, or unsafe to restore."""


def _sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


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
    lane = V2ShadowLane.open(root)
    snapshot = lane.snapshot()
    records = snapshot["records"]
    head = snapshot["head"]
    files = {_RECORDS: snapshot["records_bytes"], _HEAD: snapshot["head_bytes"]}
    if not files[_RECORDS] or not files[_HEAD]:
        raise V2BackupError("lane root must contain records.jsonl and head.json")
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
    target.parent.mkdir(parents=True, exist_ok=True)
    with zipfile.ZipFile(target, "w", compression=zipfile.ZIP_DEFLATED) as archive:
        for name, data in files.items():
            archive.writestr(name, data)
        archive.writestr(_MANIFEST, json.dumps(manifest, sort_keys=True, indent=2) + "\n")
    return manifest


def verify_backup(path: str | Path) -> dict:
    """Verify file digests, lane replay, and manifest counts inside a backup."""
    archive_path = Path(path)
    if not archive_path.is_file():
        raise V2BackupError("backup file does not exist")
    try:
        with zipfile.ZipFile(archive_path) as archive:
            names = set(archive.namelist())
            if _MANIFEST not in names or not set(_REQUIRED_FILES).issubset(names):
                raise V2BackupError("backup is missing required entries")
            try:
                manifest = json.loads(archive.read(_MANIFEST).decode("utf-8"))
            except (UnicodeDecodeError, json.JSONDecodeError) as exc:
                raise V2BackupError("backup manifest is not valid JSON") from exc
            if not isinstance(manifest, dict) or manifest.get("schema") != BACKUP_SCHEMA:
                raise V2BackupError("backup manifest schema is not supported")
            data = {name: archive.read(name) for name in _REQUIRED_FILES}
    except zipfile.BadZipFile as exc:
        raise V2BackupError("backup is not a valid zip") from exc

    expected = manifest.get("files")
    if not isinstance(expected, dict) or set(expected) != set(_REQUIRED_FILES):
        raise V2BackupError("backup manifest does not describe the required files")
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
    if len(records) != manifest.get("record_count"):
        raise V2BackupError("backup record count does not match the manifest")
    if head["last_envelope_sha256"] != manifest.get("last_envelope_sha256"):
        raise V2BackupError("backup last envelope hash does not match the manifest")
    if head["spec_digest"] != manifest.get("spec_digest"):
        raise V2BackupError("backup spec digest does not match the manifest")
    if head["chain_id"] != manifest.get("chain_id"):
        raise V2BackupError("backup chain id does not match the manifest")
    return manifest


def restore_backup(path: str | Path, destination: str | Path) -> dict:
    """Verify a backup, then restore it into an empty destination directory."""
    manifest = verify_backup(path)
    target = Path(destination)
    if target.exists() and (not target.is_dir() or any(target.iterdir())):
        raise V2BackupError("destination must be absent or an empty directory")
    with zipfile.ZipFile(path) as archive:
        data = {name: archive.read(name) for name in _REQUIRED_FILES}
    target.mkdir(parents=True, exist_ok=True)
    for name, payload in data.items():
        (target / name).write_bytes(payload)
    lane = V2ShadowLane(target, chain_id=str(manifest["chain_id"]))
    lane.verify_chain()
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
