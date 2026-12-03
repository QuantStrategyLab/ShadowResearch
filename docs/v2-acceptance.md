# V2-S3 read-only acceptance

Offline acceptance harness for the V2 shadow lane. It verifies the frozen
`V2-S0` policy contract, a 20-session XNYS append/replay chain, fail-closed
market-data paths, corporate actions, backup/restore, chain isolation, and the
deterministic `3 x 3` derived allocation matrix.

## Safety boundary

- `clock_started=false`, `orders_placed=0`, `kelly_applied=false`, `live=OFF`, `paper=OFF`.
- No broker or order path is imported or called.
- No outbound network: Tiingo fixtures are synthetic and generated in-process; OTS is not contacted.
- Runs in a private temporary directory; it never writes the repository or `SHADOW_DATA_DIR`.
- `prod-*` and `drill-sh1-v1` chains are rejected; `shadow-v2-drill` is the only accepted chain.
- `shadow.v2_acceptance` has no direct import of `shadow.cloudrun_job`, `shadow.scheduler`, `shadow.sizing`, or `shadow.ledger`.

## Usage

From the repository root, using the project interpreter:

```bash
PYTHONPATH=src .venv/bin/python -m shadow.v2_acceptance
PYTHONPATH=src .venv/bin/python -m shadow.v2_acceptance --output /tmp/v2-s3-report.json
PYTHONPATH=src .venv/bin/python -m unittest discover -s tests -p "test_v2_acceptance.py" -v
```

The CLI prints canonical JSON and exits `0` only when `report["ok"]` is true.

## Checks

| ID | What it proves |
| --- | --- |
| `V2S3-01` | Frozen `V2-S0` spec: frozen status, stopped clock, `bucket_b == "SCHD"`. |
| `V2S3-02` | 20 consecutive XNYS sessions appended to `shadow-v2-drill`; dates increase and all safety flags hold. |
| `V2S3-03` | Full `replay_v2_lane` returns `bit_for_bit_match=True` and 20 records. |
| `V2S3-04` | Missing symbol and missing signal-date row raise `V2FeederError` with zero lane mutation. |
| `V2S3-05` | The window contains a half-day session (13:00 close); holiday and weekend dates are rejected. |
| `V2S3-06` | `divCash > 0` / `splitFactor == 2.0` replays cleanly; non-positive split and negative dividend fail closed. |
| `V2S3-07` | 9 matrix cells are valid; `nav_s <= nav_ref` reproduces `lambda_ref`; `$150,000` scales `lambda_eff` down; `$1,500` exercises the simplified fallback. |
| `V2S3-08` | `create_backup` -> `restore_backup` -> replay of the restored chain is bit-for-bit. |
| `V2S3-09` | `prod-sh2-v2` and `drill-sh1-v1` are rejected; no CLK-01 direct imports. |

## Matrix contract

`derive_v2_3x3_matrix` combines the base V2 `lambda=1.0` A+B weights with `SHY`
using each cell's `lambda_eff`:

```text
target = lambda_eff * V2 + (1 - lambda_eff) * SHY
```

`dd_eff` and `lambda_eff` come from `QuantPlatformKit`'s `capital_scaling`
curve and `lambda_curve.select`, not from a hardcoded `lambda_ref`. Quantities
are whole shares (`floor(nav * weight / price)`); idle cash, IBKR Pro Tiered
commission, and `sum(|w_actual - w_target|) * 100` are reported per cell.

When raw deviation exceeds the spec limit (10.0 pp), the pre-registered
`core_two_sleeve_plus_cash` fallback is evaluated: `QLD` when risk-on else
`SHY`, plus `SCHD`, plus `SHY` cash, all scaled by `lambda_eff`. Each cell
records `fallback_triggered`, `raw_deviation_pp`, `fallback_deviation_pp`, and
the final whole-share allocation.

## Report shape

The report uses `schema="qsl.v2_s3_acceptance_report.v1"` and includes `ok`,
`spec_version`, `policy_id`, `chain_id`, `sessions_verified`,
`early_close_sessions`, the three safety flags, all nine `checks`, and
`matrix_summary`. The matrix uses `qsl.v2_3x3_matrix.v1`.

The harness prints only synthetic fixture data and booleans/counters; it does
not emit private digests, absolute filesystem paths, or cloud URLs.
