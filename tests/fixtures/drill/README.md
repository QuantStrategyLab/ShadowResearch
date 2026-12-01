# Synthetic drill fixtures

The Tiingo, NY Fed, Treasury, and Yahoo files in this directory are synthetic
provider-shaped payloads, not recorded market data. The `fred_dgs3mo_2025-11-21.csv`
file is also synthetic (see its first line). The Tiingo proxy payloads for QQQ/SOXX
(`tiingo_qqq_*`, `tiingo_soxx_*`, and the dedicated XNDX variant) deliberately have
`close != adjClose` so using `close` for the XNDX/SEMI adjusted-close proxy fails a test.
