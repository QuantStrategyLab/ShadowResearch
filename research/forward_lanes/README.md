# Forward shadow lanes, V3 round 2 (prereg section 7) - recording spec

Status: T0 = 2026-12-15 is frozen in `t0-ledger.json` (never regenerate it). Recording runs from `.github/workflows/forward-lanes.yml` (Mon-Fri 23:45 UTC plus manual dispatch). It places no orders and touches no funds path. Data is written only to the branch `data/forward-lanes` (never main) under `ledger/`.

## What is recorded (after each US close; free sources only)
| Lane | Tickers | Fields (daily CSV `ledger/daily_<lane>.csv`) |
|---|---|---|
| `dbmf10` (DBMF 10%) | DBMF, SHY, SPY, IEF | close, volume, ex-date dividend amount, NAV, premium/discount |
| `rsst_gde` (RSST / GDE, max 5% of NAV each as a core-sleeve replacement) | RSST, GDE, SPY, DBMF, GLD | close, volume, dividend, NAV, premium/discount, expense ratio |
| `ibit_budget` (R2-6 sizing rule, w_I <= 2%) | IBIT, BTC-USD | close, volume, spread proxy at close, BTC spot reference |
| tokenized US equities (research only) | none held | weekly due-diligence rows `ledger/tokenized_weekly.csv` (filled by hand into the memo) |

Rules baked in: `NA` is written when a free source lacks a field (never imputed); a failed or empty fetch is logged in `ledger/errors.log` and counts against the 98% completeness rule; every row carries the hash of `t0-ledger.json`; `record` is idempotent per (date, ticker). Each run first backfills every missing session since T0 (close, volume, dividends only; NAV, premium/discount, expense ratio, spread and BTC spot reference stay `NA`); backfilled rows carry `backfilled=true`. A failed or empty fetch makes the run exit non-zero; the NA row is marked `fetch_failed=true` and re-fetched by the next run. `BTC-USD` is the exception: Yahoo publishes its finished UTC day hours late, so an empty first fetch is only logged, and the run fails if the next session still cannot backfill it. Sessions come from the real XNYS calendar when `pandas_market_calendars` is installed (workflow and CI), else from `lanes.json` holidays.

## Not yet automated (honest gaps)
1. Derived columns of section 7 (shadow TWR and drawdown vs V2 and vs the equal-risk SHY control, co-decline window flag, tracking difference vs the unstacked construction, budget `used` vs C, 2% sleeve stop) need the shadow V2 ledger of the V2-S4 clock; they are computed from the raw daily CSVs plus that ledger in the E1 review step, not by this recorder.
2. Premium/discount needs a NAV: yfinance `navPrice` is often missing, so the issuer's daily NAV file should be added as a `csv:<dir>` source for DBMF, RSST, GDE before T0.
3. The weekend BTC move vs IBIT next-open gap and the token price columns need a spot source and a token venue; both are left as `NA` / `MANUAL`.
4. Holiday list covers 2027 only; extend `lanes.json` before the later evaluation dates.

## Commands
```
python -I shadow_record.py selftest                         # offline, writes only to a temp dir (runs in CI)
python -I shadow_record.py run [--date YYYY-MM-DD] [--source yfinance | csv:<dir>] [--ledger-dir DIR]   # backfill + record
python -I shadow_record.py record [...]                     # single date, no backfill
python -I shadow_record.py tokenized-weekly --lane-config lanes.json
python -I shadow_record.py status --lane-config lanes.json [--ledger-dir DIR]
```
`init-t0` freezes: data snapshot hash, code commit hash, T0, E1 = T0 + 126 sessions and every 126 sessions after, the E1 no-harm tolerances (0.5 pp drawdown, 1 pp annualised growth lag, 98% completeness). Day-1,000 checkpoint is a session count of 1,000 for any lane that goes live. No evaluation date may be moved.

## What E1 decides (restated)
E1 is a no-harm and fidelity check, not economic proof. A lane becomes eligible for an Owner promotion decision only if recording is complete (>= 98% of sessions, no unexplained P&L), tracking difference stays inside the tolerance written at T0, no kill criterion fired, the shadow portfolio (V2 plus the lane at its cap) has max drawdown no worse than V2 by more than 0.5 pp and a growth lag of at most 1 pp a year; DBMF additionally needs `HISTORY_PASS` (verified tax treatment), 500 forward sessions and a new co-decline event, so E1 can never bypass those. Promotion is an Owner decision in the console; the system never promotes a lane.
Exploration sleeve: total <= 5% of capital, each item starts at 1% and reaches at most 2%, no leverage, no averaging down, 2%-of-capital sleeve loss stop pauses all items. Tokenized equities have no promotion path.
