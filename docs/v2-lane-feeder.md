# V2 lane feeder

`shadow.v2_feeder` is the read-only market-data feeder for the V2 shadow lane.
It consumes Tiingo adjusted-close payloads, derives the causal V2 signal
inputs, builds the candidate through `QuantPlatformKit`, and optionally appends
it to a `shadow.v2_lane` chain. It has no broker, order, sizing, or capital
authority: every record carries `clock_started=false`, `orders_placed=0`, and
`kelly_applied=false`.

## Dependency pin

`pyproject.toml` depends on QuantPlatformKit by its exact 40-character `main`
commit SHA:

```text
quant-platform-kit @ git+https://github.com/QuantStrategyLab/QuantPlatformKit.git@748f63944ff156b102ac5577e9d74c2f81f86462
```

The V2 signal math stays in `quant_platform_kit.risk.v2_policy` and
`quant_platform_kit.risk.v2_regime`; this repository does not copy it. Install
the package before running the feeder or the unit suite:

```bash
python -m pip install --no-cache-dir -e .
```

## CLI

```bash
python3 -m shadow.v2_feeder dry-run \
  --signal-date 2026-06-30 \
  --fixtures-dir <fixtures-dir> \
  --calendar-spec-dir specs \
  --prior-regime-risk-on true

python3 -m shadow.v2_feeder append \
  --signal-date 2026-06-30 \
  --lane-dir <lane-dir> \
  --fixtures-dir <fixtures-dir> \
  --calendar-spec-dir specs/csa22-v1 \
  --calendar-spec-dir specs/csa22-v2 \
  --prior-regime-risk-on true

python3 -m shadow.v2_feeder replay --lane-dir <lane-dir>
```

- `--calendar-spec-dir` accepts a published bundle or a parent directory. A
  parent such as `specs` composes every contiguous `csa22-*` bundle it
  contains; repeat the option to compose bundles explicitly. A single-year
  bundle still fails closed when it cannot supply 200 sessions and 13
  month-ends.
- `dry-run` computes and prints the candidate envelope without writing a lane
  or archive. It accepts `--lane-dir` to continue an existing chain, otherwise
  a genesis run needs an explicit `--prior-regime-risk-on true|false`.
- `append` writes `<lane-dir>/archive/<signal-date>/<SYMBOL>.json`, an atomic
  `manifest.json`, and one `qsl.v2_shadow_envelope.v1` lane record; the CLI
  prints a `qsl.v2_feeder_result.v1` summary.
- `replay` verifies the lane hash chain, every archived payload digest, archive
  dates against committed records, and a fresh `build_v2_shadow_candidate(...)`
  build. Success reports `bit_for_bit_match: true`.
- `dry-run`, `replay`, and pre-append inspection open lane files read-only and
  never create a missing `lock`; only `append` takes the writer lock (and
  reconciles interrupted unanchored `head.json` writes or interrupted
  pre-record archive state before strict preflight).

Live reads use `TiingoDailyAdapter` with a bounded `--lookback-days` (default
550, minimum 450). HTTP errors, HTTP 429, credentials that are absent, and
payloads missing the signal session fail closed with zero lane writes. Without
`--fixtures-dir`, the CLI fetches from Tiingo using `TIINGO_API_KEY`.

Fixture layout is either `<fixtures-dir>/<SYMBOL>.json` or
`<fixtures-dir>/<signal-date>/<SYMBOL>.json`.

## Causal rules

- The signal date must be an open XNYS session in the published C-SA-22
  packages. Weekends, holidays, and dates outside coverage are rejected.
- Only payload rows dated on or before the signal date are used; trailing rows
  are ignored. Every required symbol must contain the signal-date row.
- `spy_daily_closes` is exactly `sma_window` (200) consecutive XNYS adjusted
  closes ending on the signal date. Every expected session must be present,
  finite, and strictly positive.
- `monthly_total_returns` covers every required symbol over the last
  `max(momentum_lookbacks) + 1` (13) completed month-end XNYS sessions, giving
  12 monthly total returns per symbol. Missing month-ends, non-finite or
  non-positive closes, and invalid `divCash` / `splitFactor` values fail closed.
- A mid-month signal date evaluates the latest completed month-end
  (`2026-06-15` uses `2026-05-29`), while `spy_daily_closes` still runs through
  the signal date. A signal date that is itself the month-end session includes
  that month.

The required universe is derived from the loaded spec: the momentum pool, the
cash proxy, bucket B, the spec's core equity symbols, and `SPY`, deduplicated
and sorted.

## Chain continuity and isolation

- The default chain id is `shadow-v2-drill`.
- A `--lane-dir` must be an isolated V2 lane directory. Any path component
  starting with `prod-` (including `prod-sh2-v2`), `/var/lib/shadow`,
  `SHADOW_DATA_DIR`, `SHADOW_TRUSTED_HEAD_ANCHOR_PATH`, any ancestor CLK-01
  directory (`.chain.lock` or `ledger/` + `state_snapshots/`), symlinks, or
  any existing entry outside `records.jsonl`, `head.json`, `lock`,
  `anchor.json`, `records.jsonl.ots`, and `archive` is rejected before the first
  read or write. A CLK-01 production directory is therefore never treated as a
  new chain.
- `prod-*` chain ids and `drill-sh1-v1` are rejected. The feeder does not
  directly import `cloudrun_job`, `scheduler`, `sizing`, or `ledger`, and never
  reads or writes the `prod-sh2-v2` chain. It reuses only the permitted
  read-only row selector from `shadow.feeder`, the Tiingo adapter, the V2 lane,
  and the C-SA-22 calendar consumer.
- The latest record supplies `prev_record_sha256`. The prior `regime.risk_on`
  hysteresis state is the strategy state: it comes from the latest month-end
  decision record (the genesis value until the first one), and daily records
  never change it. A caller-supplied `--prior-regime-risk-on` must match it
  or the append fails closed.
- An empty lane requires an explicit boolean prior regime; it is never
  defaulted.
- Signal dates must strictly increase and one `spec_digest` is enforced per
  chain.
- A committed signal date or archive is never overwritten. The archive
  manifest records the spec digest, chain id, per-symbol SHA-256 digests, and
  the normalized daily and monthly inputs.

## Safety

- Candidate validation requires `is_valid=true`; an invalid candidate produces
  zero lane writes.
- Envelope verification asserts `clock_started=false`, `orders_placed=0`, and
  `kelly_applied=false` before append and again during replay.
- Replay detects a tampered record, a tampered payload, a changed manifest
  input, and a missing archive file.

## Scheduled forward observations

**Start gate.** Do not deploy or create genesis without explicit Owner authorization.

**Calendar year.** The image carries the calendars it was built with, and their digest is part of the frozen identity. A lane cannot cross into a year its image does not cover: it fails with `calendar_failed` or `genesis_failed` and records nothing. A new calendar therefore needs a new image, new empty buckets and a new genesis. The 2027 calendar has 251 sessions from 2027-01-04, so a lane that starts there can miss one.

Build `deploy/cloudrun/v2-s4.Dockerfile` from the repository root. Run a
single-task job with retries disabled on `30 17 * * 1-5` in
`America/New_York`. The independent `config/v2-s4-scheduler.json` selects
17:30–18:00 on regular sessions and half days, because Tiingo publishes
end-of-day closes late on both. Holidays and earlier triggers do nothing. A
missed deadline fails without backfill. Retire the schedule after 250
verified observations.

Bind the existing Tiingo secret as `TIINGO_API_KEY`. Set `V2_IMAGE_DIGEST`
to the deployed image SHA-256 in hex, `V2_DATA_BUCKET` and `V2_HEAD_BUCKET`
to distinct, empty, private buckets dedicated to this lane. The job identity
needs object read and create only. Before the first scheduled session, the
owner creates `genesis.json` in the head bucket with the first XNYS date
(`start`), an explicit boolean `prior_regime_risk_on` and `previous` equal to
the 64-zero genesis digest. Include an `identity` object with the approved
`image` (64 hex characters, no prefix), `code` (runtime manifest SHA-256),
`policy` (frozen V2 spec digest) and `calendar` (calendar spec digest).
Pin the job to that immutable image and set the matching image digest in
its environment.

Before creating genesis, run the following in the reviewed source tree
with its pinned dependencies and in the approved image using Python as the
entrypoint. Use the matching hex result for `identity.code`.

```bash
PYTHONPATH=src python -c 'from shadow.v2_observation import code_manifest_digest; print(code_manifest_digest())'
```

The job recomputes the manifest from the installed `shadow` and
`quant_platform_kit` packages (excluding `__pycache__`) and the S4 scheduler
configuration. A mismatch in any of the four values stops the run before
market data retrieval, archive restoration or publication, including missed
session reports. Each record stores the computed manifest as `code_digest`.
The chain id is `shadow-v2-<start>`. Keep the identity fixed throughout the window.

Each execution rebuilds a temporary local lane from immutable daily ZIPs,
checks trusted heads and detached OpenTimestamps proofs over the cumulative
records, appends through the feeder and replays all archives. The ZIP stores
one record, the session's raw inputs and manifest, and the detached proof.
The manifest records `source` (Tiingo) and `retrieval_time_utc` at completion
of the last fetch. That same instant is bound to the record as `recorded_at_utc`.
Sealing the working lane would prevent further appends. The job publishes
the ZIP first, then the dated trusted head with the archive digest. Both
writes require generation zero. A committed head with a missing or corrupt
archive stops the run. Preserve all objects for owner review.

An expired deadline or a prior session without a committed head reserves
that date's `<YYYY-MM-DD>.json` in the head bucket with `status=failed`.
An uncommitted ZIP stays uncounted. Failure records never replace the last
trusted head or supply a regime. The next on-time run resumes from the last trusted head. The hysteresis prior
advances only with a valid month-end decision, not with daily observations.
Missed sessions extend the window and are never backfilled or counted; replay
applies the same month-end rule. Failure logs include `session_date`, `stage` and
a sanitized `reason` code. A gap can extend beyond the pinned calendar's
coverage. Stop for owner review if the calendar cannot resolve a session.

Only the observation count advances. The frozen candidate still requires
`clock_started=false`, `kelly_applied=false` and `orders_placed=0`.
