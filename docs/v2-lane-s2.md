# V2 shadow lane (S2)

`shadow.v2_lane` is the read-only drill lane for V2 target-weight records. It
appends one no-float envelope and one detached candidate payload per signal
date. It cannot start a forward clock or place an order.

## Record pair

Each line in `records.jsonl` is `{"envelope": ..., "payload": ...}`.

- **envelope** (`qsl.v2_shadow_envelope.v1`): canonical, float-free body with
  decimal-string weights, `payload_sha256`, `prev_record_sha256`,
  `spec_digest`, `signal_date`, and `orders_placed=0` / `kelly_applied=false` /
  `clock_started=false`.
- **payload** (`qsl.v2_shadow_candidate.v1`): the original float-bearing
  candidate record produced by `QuantPlatformKit`; its `record_sha256` is
  recomputed over the payload excluding that field.

`envelope_sha256` and `payload_sha256` are independent: the envelope protects
the chain body, the payload protects the float evidence. The lane verifies both
on append and replay.

## Chain invariants

- `chain_id` is fixed per lane directory and must match every envelope.
- `prev_record_sha256` must equal the previous envelope digest (genesis is 64
  zeros).
- `signal_date` strictly increases.
- one `spec_digest` per chain; a spec change starts a new chain.
- `head.json` stores the count, last digest, last date, and spec digest; replay
  compares it with the records.
- a single-writer `flock` serializes appends.

## OTS anchoring

`anchor_records(ots_bytes)` verifies an OpenTimestamps proof against the exact
`records.jsonl` bytes and then **seals** the lane:

- the proof must commit to the file's SHA-256;
- `anchor.json` stores the records digest, proof digest, record count, and last
  envelope hash;
- further appends are refused; start a new chain for more records.

`verify_anchor()` re-hashes the file, the proof bytes, and the proof itself.
Anchoring is optional and cannot be repeated on the same lane.

## What it does not do

- No trusted-head rotation or Bitcoin confirmation policy; only offline proof
  verification is implemented.
- No 20-session acceptance report.
- No forward clock: `clock_started=true` is rejected, and the lane never writes
  a clock state of its own.
- No production chain: the default chain id is `shadow-v2-drill`.

## Usage

```python
from shadow.v2_lane import V2ShadowLane

lane = V2ShadowLane("data/v2-shadow-drill", chain_id="shadow-v2-drill")
lane.append(envelope, payload)
records = lane.replay()
```

Generate the pair with
`QuantPlatformKit.risk.build_v2_shadow_candidate(...).to_ledger_envelope()`
and `candidate.as_dict()`.
