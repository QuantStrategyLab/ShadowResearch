# Synthetic feeder fixtures

All Tiingo (`tiingo_*.json`) and NY Fed (`nyfed_*.json`) files in this directory are
synthetic provider-shaped payloads, not recorded market data. `fred_dgs3mo_2025-11-21.csv`
is also synthetic (see its first line). The Tiingo proxy payloads for QQQ/SOXX
(`tiingo_qqq_*`, `tiingo_soxx_*`, and the dedicated XNDX variant) deliberately have
`close != adjClose` so using `close` for the XNDX/SEMI adjusted-close proxy fails a test.
