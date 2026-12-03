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
- An existing record supplies `prev_record_sha256` and the prior
  `regime.risk_on` hysteresis state. A caller-supplied
  `--prior-regime-risk-on` must match it or the append fails closed.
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
