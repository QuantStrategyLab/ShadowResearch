# SH-2 Cloud Run Jobs Deployment Runbook (`us-east1`, Item 18)

> **Supersession Notice (Item 18):** Mac mini runtime and clock templates in
> [`deploy/scheduler/`](../deploy/scheduler/) and [`docs/sh1-scheduler-runbook.md`](sh1-scheduler-runbook.md)
> are **deprecated / superseded** for SH-2 runtime operations (archived only to preserve SH-1 unit tests).
> SH-2 runs on secret-free GCP Cloud Run Jobs in `us-east1`, triggered by Cloud Scheduler.

## 1. Architecture & Secret Hygiene

- **Image:** [`Dockerfile`](../Dockerfile) (`python:3.13-slim-bookworm`, unprivileged user `shadowapp` UID/GID `10001`, zero baked credentials, no default `SHADOW_DATA_DIR`).
- **Vendored Engine Pin:** Copies `vendor/fuse_engine/fuse-eval-spec-v1/12e9b502367a4993d0c36e75ac5c8d24acaee2d1247c5b594796d5adda04ca45/` with `0444` file permissions and zero pre-generated `__pycache__` mutation.
- **Credentials:** `TIINGO_API_KEY` is bound via GCP Secret Manager reference in [`deploy/cloudrun/job-spec.example.yaml`](../deploy/cloudrun/job-spec.example.yaml), never stored in container images or logs.
- **Persistent State:** Persistent volume (`ledger/`, `archive/`, `replay/`, `reports/`, `state_snapshots/`) explicitly configured via `SHADOW_DATA_DIR` (`/var/lib/shadow/data`) and mounted in [`deploy/cloudrun/job-spec.example.yaml`](../deploy/cloudrun/job-spec.example.yaml) (`gcsfuse.run.googleapis.com` with `uid=10001,gid=10001`, or POSIX Cloud Filestore). Omitting `SHADOW_DATA_DIR` fails closed (`exit 3`) to prevent ephemeral container writes.

### 1.1 Market-data sources (SH2S / `prod-sh2-v2`)

The seven required CLK-01 inputs no longer depend on Yahoo Finance or the U.S. Treasury CSV host.
They are sourced only from Tiingo, the NY Fed Markets API, and keyless FRED:

| Instrument | Source | Series / field | Vintage & disclosure |
| --- | --- | --- | --- |
| `TQQQ` | Tiingo | `TQQQ` daily `close` | Market-close proxy, NAV unverified |
| `SOXL` | Tiingo | `SOXL` daily `close` | Market-close proxy, NAV unverified |
| `QQQ` | Tiingo | `QQQ` daily `close` | Market-close proxy, NAV unverified |
| `XNDX` | Tiingo | `QQQ` daily `adjClose` | Nasdaq-100 total-return **proxy**; proxy label in completeness report |
| `SEMI` | Tiingo | `SOXX` daily `adjClose` | NYSE (formerly ICE) Semiconductor Index total-return **proxy**; `XSOX`/`ICESEMIT` substitution disclosed for sessions on/after `2021-08-25` |
| `SOFR` | NY Fed Markets API | SOFR | T-1 effective date enforced; lag disclosed |
| `TBILL_3M` | FRED | `DGS3MO` | T-1 effective date enforced (same rule as SOFR); lag disclosed |

A FRED request that times out or returns `403`, `408`, `429` or `5xx` is retried after 15 and then
30 seconds, within the market-fetch budget. A late, missing or malformed observation is never retried.
If the third attempt fails, `O1` still rejects the session with `source_unavailable:fred`.

`TIINGO_API_KEY` remains the only required secret and is read from the environment / Secret Manager.
`config/*-scheduler.json` carries `fred_endpoint` (`id=DGS3MO`) and `tiingo_api_key_env`; it carries
**no** `yahoo_symbol_map` or `treasury_endpoint` on the required path. The legacy Yahoo/Treasury
adapters remain in code for historical acceptance tests only and are never selected by
`LIVE_SERIES`.

## 2. Standing Safety Locks & OA-SH2-2 Gate

The default [`config/production-scheduler.json`](../config/production-scheduler.json)
(`schema_version="sh2-production-scheduler-v2"`, `chain_id="prod-sh2-v2"`) enforces:

- `production_chain_locked: true` (`OA-SH2-2` locked)
- `clk01_active: false`
- `live=OFF`, `kelly=OFF`, `kelly_applied=false`, `orders_placed=0`, `loss_breakers_armed=false`, `enforcement_mode="shadow_would_have_tripped"`, `H="0"`, `B0="50000"`, `stop_loss_return_rule="OFF"`

While `production_chain_locked: true`, `python3 -m shadow.cloudrun_job --mode production` fails closed with `0` ledger appends (`exit 2`, `status="production_chain_locked"`).

## 3. Stateless Retry Idempotency, Lease Fencing & Continuity

1. **Single-Writer Execution Serialization & Lease Fencing:** [`ShadowLedger.chain_lock()`](../src/shadow/ledger.py) combines local `fcntl.flock` with `.chain.lease.json` (`O_CREAT | O_EXCL`). Because `parallelism: 1` / `taskCount: 1` / `maxRetries: 0` only bound a single execution and GCS FUSE `O_EXCL` does not enforce cross-instance creation atomicity before close/flush, production triggering MUST enforce an external execution-lifecycle lock (never starting a new execution while one is running) OR use POSIX-locking Cloud Filestore / storage-native GCS `ifGenerationMatch=0` leases. Container mount ownership is bound to `shadowapp` (`10001:10001`) via `mountOptions: "uid=10001,gid=10001,implicit-dirs"`. Active local writers fail closed with `ChainConcurrencyConflictError` (`exit 4`).
2. **Idempotent Retry (`already_committed_no_op`):** Re-invoking `python3 -m shadow.cloudrun_job` after completion on an already committed `(chain_id, session_date)` returns `status: "already_committed_no_op"` (`idempotent_noop: true`, `appended: false`, `exit 0`), verifies or deterministically recovers `state_snapshots/`, and retires any superseded `pending_rejected_state.json` left by an interrupted unlink.
3. **Atomic State Checkpoints:** Every committed session stages `state_snapshots/seq_NNNNNN.state.json` and `latest.state.json` atomically inside `before_record_commit` (rolling back if commit fails). Rejected `O1`/`O2` evaluations persist `state_snapshots/pending_rejected_state.json` so breaker latches survive into the next session without fabricating ledger entries.
4. **External Genesis, History, Monotonic Anchor & Pending-State Authentication (`seq=0`, `seq >= 1`, Retry, & Rejection Continuity):** In `mode="production"`, every run requires `SHADOW_TRUSTED_HEAD_ANCHOR_PATH` (`--trusted-head-anchor-path`) pointing outside `SHADOW_DATA_DIR` (e.g., on a separate dedicated GCS anchor mount `/var/run/shadow/anchor/trusted_head.json`) so committed ledger heads (`sequence`, `head_sha256`) and persisted rejection state digests (`pending_rejected_state_sha256`) atomically advance a monotonic external anchor (`c-sh-trusted-head-anchor-v1`) on each commit and post-evaluation rejection, rejecting state-bucket rollbacks even before secret rotation. Empty-bucket genesis (`seq=0`) additionally fails closed (`production_genesis_unauthenticated`, `exit 3`, `0` writes) unless `SHADOW_TRUSTED_HEAD_SHA256` explicitly carries `GENESIS_PREV_HASH` (`"0" * 64`). On every `seq >= 1` run AND same-session retry, `SHADOW_TRUSTED_HEAD_SHA256` MUST match the externally authorized current committed head `record_sha256` AND the external anchor (WITHOUT retaining the zero genesis marker; `SHADOW_BITCOIN_MERKLE_ROOTS_PATH` corroborates OTS receipts but never substitutes for an authorized head). Additionally, `SHADOW_TRUSTED_PENDING_STATE_SHA256` is mandatory on every advancing production run (`"0" * 64` `NO_PENDING_REJECTED_STATE_SHA256` when no unconsumed rejection exists, failing closed if a pending snapshot or post-head rejected completeness report exists; or the emitted `pending_rejected_state_sha256` after an `O1`/`O2`/deadline/OTS failure until a committed session retires it, failing closed with `exit 3` if unauthenticated, missing, deleted, rolled back, or tampered).

### 4.1 Redeploy and genesis for `prod-sh2-v2` (new source chain)

The SH2S input change is a **new spec/chain**. Never point the new image at `prod-sh2-v1` state.

1. Deploy the new image with the pinned `schema_version="sh2-production-scheduler-v2"` /
   `chain_id="prod-sh2-v2"` config. Provide `TIINGO_API_KEY` exactly as before; no Yahoo or
   Treasury configuration is required.
2. Start from **empty** `ledger/`, `archive/`, `replay/`, `reports/`, and `state_snapshots/`
   prefixes (fresh data bucket or fresh prefix). Do not copy `prod-sh2-v1` records, anchors,
   pending state, or replay bundles.
3. Fresh genesis (`seq=0`) requires all of the following once:
   - `SHADOW_TRUSTED_HEAD_ANCHOR_PATH` points to a new, empty/external anchor path.
   - `SHADOW_TRUSTED_HEAD_SHA256="0000000000000000000000000000000000000000000000000000000000000000"` (`GENESIS_PREV_HASH`).
   - `SHADOW_TRUSTED_PENDING_STATE_SHA256="0000000000000000000000000000000000000000000000000000000000000000"` (`NO_PENDING_REJECTED_STATE_SHA256`).
4. After the first commit, replace the zero head marker with the committed `record_sha256` /
   anchor head and keep authenticating the emitted pending-state digest as described above.
5. Verify the first completeness report shows all seven required series `arrived` with the
   `XNDX`/`SEMI` proxy labels, the `SEMI` substitution disclosure, and the `TBILL_3M` `T-1`
   lag / `FRED:DGS3MO` source disclosure. Replay must return `bit_for_bit_match: true`.

### 4.2 Yearly chain for 2027 (`prod-sh2-v3`)

Each chain pins its code hash, config hash and calendar digest. `csa22-v2` ends on
2026-12-31, so 2027 needs a new chain with
[`config/production-scheduler-2027.json`](../config/production-scheduler-2027.json).
Never point a changed image at an existing chain: every append is refused with
`distinct_chain_required`.

1. Keep the 2026 image, config and state until the 2026-12-31 session is committed. Pause
   both job triggers after that run and keep the old state read-only.
2. Copy the deployed 2026 config. Change only `chain_id`, `calendar_version` and
   `calendar_spec_digest` to the values in the 2027 file.
3. Deploy the new image with that config and complete the genesis steps in section 4.1 with
   a new data prefix and a new anchor path.
4. Start on **2027-01-05**. The 2027-01-04 session cannot start the chain, because its prior
   session is outside the 2027 calendar and the one-day return cannot be computed. Resume
   only the end-of-day trigger for the first run. Resume the half-day trigger after the
   first commit.
5. Twenty consecutive sessions from 2027-01-05 end on 2027-02-02. A missed session restarts
   the count.
