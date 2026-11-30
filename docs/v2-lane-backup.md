# V2 lane backup and restore

`shadow.v2_backup` snapshots a V2 drill lane into a zip and verifies it by
replaying the extracted records. It is non-destructive: restore refuses a
non-empty destination and never writes to a live lane directory.

## Backup contents

- `records.jsonl` and `head.json` — the exact lane bytes.
- `manifest.json` — `qsl.v2_shadow_backup.v1` with the chain id, record count,
  last envelope hash, spec digest, and SHA-256 for each file.

`verify` checks the manifest, both file digests, the replay result, and the
manifest count/hash. A backup that fails any check is not usable.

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
- The zip covers `records.jsonl` and `head.json` only. Archive `anchor.json`
  and `records.jsonl.ots` alongside it and run `verify_anchor()` after a
  restore; the backup tool does not verify OTS proofs.
- The tool does not replace S3 acceptance work.
- A restored lane is replayed before the call returns, so a corrupt archive
  cannot be mistaken for a valid restore.
