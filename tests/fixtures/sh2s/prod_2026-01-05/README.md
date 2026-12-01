# Offline production fixture provenance

- `fred_dgs3mo_2026-01-05.csv` is a **real recorded keyless** FRED response, fetched
  once on 2026-12-01 from
  `https://fred.stlouisfed.org/graph/fredgraph.csv?id=DGS3MO&cosd=2025-12-01&coed=2026-01-06`.
  The bytes are saved unchanged (no comments or synthetic rows added).
- `tiingo_qqq_2026-01-05.json` and `tiingo_soxx_2026-01-05.json` are **synthetic**
  Tiingo-shaped daily payloads, not recorded market data. They deliberately model a
  distribution day: `close != adjClose` on every row, so wiring the XNDX/SEMI proxy to
  `close` instead of `adjClose` fails the fixture assertions.
- `tiingo_tqqq_2026-01-05.json`, `tiingo_soxl_2026-01-05.json`, and
  `nyfed_sofr_2026-01-05.json` are also synthetic Tiingo/NY Fed-shaped payloads.
