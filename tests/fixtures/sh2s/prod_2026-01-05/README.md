# Offline production fixture provenance

- `fred_dgs3mo_2026-01-05.csv` is a **synthetic** FRED-shaped DGS3MO CSV (see its first line);
  dates and holiday gaps follow the XNYS calendar, values are made up. No recorded market data is committed.
- `tiingo_qqq_2026-01-05.json` and `tiingo_soxx_2026-01-05.json` are **synthetic**
  Tiingo-shaped daily payloads, not recorded market data. They deliberately model a
  distribution day: `close != adjClose` on every row, so wiring the XNDX/SEMI proxy to
  `close` instead of `adjClose` fails the fixture assertions.
- `tiingo_tqqq_2026-01-05.json`, `tiingo_soxl_2026-01-05.json`, and
  `nyfed_sofr_2026-01-05.json` are also synthetic Tiingo/NY Fed-shaped payloads.
