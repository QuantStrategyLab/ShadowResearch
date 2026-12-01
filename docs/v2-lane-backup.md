# V2 lane backup and restore

`shadow.v2_backup` snapshots a V2 drill lane into a zip and verifies it by
replaying the extracted records. It is non-destructive: restore refuses a
non-empty destination and never writes to a live lane directory.

## Backup contents

- `records.jsonl` and `head.json` — the exact lane bytes.
- `anchor.json` and `records.jsonl.ots` — the lane's OpenTimestamps anchor and
  proof, included only when both exist. A lane with exactly one of the two is
  refused rather than backed up with a partial anchor.
- `manifest.json` — `qsl.v2_shadow_backup.v1` with the chain id, record count,
  last envelope hash, spec digest, and SHA-256 for each file. When the anchor
  is present the manifest also carries an `anchor` block with the anchor's
  `record_count`, `last_envelope_sha256`, `records_sha256`, `proof_sha256`,
  `covers_records`, and a `status`: `fresh` when the anchor covers the
  backed-up records and `stale` when records were added after the anchor was
  written.

`verify` checks the manifest, the digest of every file it lists, the replay
result, and the manifest count/hash. For a `fresh` anchor it also re-checks the
proof offline with `V2ShadowLane.verify_anchor()`; a `stale` anchor is accepted
because it is a normal state, not corruption. A backup that fails any check is
not usable. Backups written before anchor support (no anchor entries) still
verify unchanged.

## CLI

```bash
PYTHONPATH=src python3 -m shadow.v2_backup create --lane <lane-dir> --out backup.zip
PYTHONPATH=src python3 -m shadow.v2_backup verify --backup backup.zip
PYTHONPATH=src python3 -m shadow.v2_backup restore --backup backup.zip --dest <empty-dir>
```

## Guarantees and limits

- The manifest is self-describing but not signed; store the zip where the
  operator can compare its digest with an independent record.
- No encryption and no off-site replication; those belong to the operations
  bucket policy.
- The zip covers `records.jsonl` and `head.json` and, when the lane has one,
  the `anchor.json` / `records.jsonl.ots` pair. `verify` checks anchor digests
  and verifies a fresh proof offline; OTS calendars are never contacted, so a
  pending proof is confirmed only as bytes and structure.
- A `stale` anchor (records appended after anchoring, for example after a
  restore or a copied lane) is backed up and marked `stale` in the manifest;
  `verify` does not run `verify_anchor()` for it and `restore` reports the
  status instead of failing. Re-anchor the restored lane if coverage matters.
- `restore` replays the restored lane and, for a `fresh` anchor, calls
  `V2ShadowLane.open(dest).verify_anchor()` and fails if it raises. A restored
  lane is therefore checked in one step; corrupt archive bytes cannot be
  mistaken for a valid restore.
- The tool does not replace S3 acceptance work.
