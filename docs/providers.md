# Providers Reference

`finance-downloader` ships with 9 auto-discovered providers under `src/finance_downloader/providers/`.

## Overview Matrix

| Provider | Key Required? | Default Key Env | Default Rate Limit | Default Refresh Mode | Supported Data Types | HTTP / Retry Layer |
|---|---|---|---|---|---|---|
| `yahoo` | No | — | None | `incremental` | `eod_prices`, `dividends`, `splits`, `fundamentals` | `yfinance` + library retry |
| `fred` | Optional (free) | `FRED_API_KEY` | 120/min (keyed) / 30/min (keyless) | `full` | `economic` | `utils/http.get` + `provider_retry` |
| `eodhd` | Yes (free tier) | `EODHD_API_KEY` | 20/min | `incremental` (`full` for `economic_calendar`) | `eod_prices`, `dividends`, `splits`, `fundamentals`, `economic_calendar`, `realtime_quote` (via `DataClient.get_quotes` only) | `utils/http.get` + `provider_retry` |
| `alpha_vantage` | Yes (free tier) | `ALPHAVANTAGE_API_KEY` | 5/min | `incremental` | `eod_prices`, `economic` | `utils/http.get` + `provider_retry` |
| `finnhub` | Yes (free tier) | `FINNHUB_API_KEY` | 60/min | `incremental` (`full` for `economic_calendar`) | `eod_prices`, `fundamentals`, `economic_calendar` | `utils/http.get` + `provider_retry` |
| `cftc` | Optional (free) | `CFTC_APP_TOKEN` | 60/min | `full` | `positioning` | `utils/http.get` + `provider_retry` |
| `treasury` | No | — | 30/min | `rolling_overlap` | `yield_curve` | `utils/http.get` + `provider_retry` |
| `databento` | Yes ($125 free) | `DATABENTO_API_KEY` | None | `incremental` | `eod_prices`, `intraday` | `databento` client + retry |
| `sec_edgar` | No | *(uses `SEC_EDGAR_USER_AGENT`)* | 500/min (fixed) | `incremental` | `filings` | `requests.Session` + retry |

### Standardized Price Columns

All price providers that expose adjusted closes (`eodhd`, `yahoo`, `alpha_vantage`) emit the standardized column set (whichever columns are present):

```
open, high, low, close, volume, adjusted_close
```

Legacy v0.1 files containing `adj_close` are normalized to `adjusted_close` on read and on merge by `DataStorage`.

---

## 1. Yahoo Finance (`yahoo`)

- **Module:** [yahoo.py](../src/finance_downloader/providers/yahoo.py)
- **API Key:** Not required
- **Data Types:** `eod_prices`, `dividends`, `splits`, `fundamentals`
- **Default Refresh Mode:** `incremental`

Uses `yfinance` with `auto_adjust=False` for `eod_prices`, renaming columns to `open, high, low, close, volume, adjusted_close`. Supports US and international Yahoo tickers (e.g. `AAPL`, `VOD.L`, `SAP.DE`, `7203.T`, `BHP.AX`, `^GSPC`, `EURUSD=X`).

> **Timezone note:** `yfinance` returns timezone-aware `DatetimeIndex` values in the exchange's local timezone (including positive-UTC exchanges such as `Europe/London`, `Europe/Berlin`, and `Australia/Sydney`). Both Parquet and CSV storage preserve the IANA timezone across DST transitions so local trading dates never shift (see [storage-and-errors.md](storage-and-errors.md#4-csv-timezone--dst-preservation)).

---

## 2. FRED (`fred`)

- **Module:** [fred.py](../src/finance_downloader/providers/fred.py)
- **API Key:** Optional (`FRED_API_KEY`) — `requires_api_key()` is `False`, `is_available()` is always `True`
- **Data Types:** `economic`
- **Default Refresh Mode:** `full` (macro series are frequently revised retroactively)

Calls the FRED endpoints directly over HTTP (no `fredapi` dependency) and logs its active mode (`keyed` or `keyless`) once at `INFO` on first use:

- **Keyed mode (`FRED_API_KEY` set):**
  - Endpoint: `GET https://api.stlouisfed.org/fred/series/observations?series_id={id}&api_key={key}&file_type=json` (plus `observation_start`/`observation_end`).
  - Default rate limit: **120 calls/minute**.
  - HTTP `400` responses containing an unknown-series message (`does not exist`, `unknown series`, `not found`) map to `ErrorCode.SYMBOL_UNKNOWN` (not retried).
  - `get_last_available_date()` queries `/fred/series` and reads `seriess[0].observation_end`.
- **Keyless mode (key unset, or explicitly disabled via `"api_key_env": ""`):**
  - Endpoint: `GET https://fred.stlouisfed.org/graph/fredgraph.csv?id={id}` (plus `cosd`/`coed`).
  - Default rate limit: **30 calls/minute**.
  - Accepts both `observation_date,<ID>` and legacy `DATE,<ID>` CSV headers.
  - HTTP `404` maps to `ErrorCode.SYMBOL_UNKNOWN`.
  - `get_last_available_date()` returns `None`.

In both modes, FRED's missing-value marker `.` is parsed as `NaN` and dropped. Output has a `DatetimeIndex` named `date` (FRED period-start dates, e.g. 1st of the month) and a single `value` column.

---

## 3. EODHD (`eodhd`)

- **Module:** [eodhd.py](../src/finance_downloader/providers/eodhd.py)
- **API Key:** Required (`EODHD_API_KEY`)
- **Data Types:** `eod_prices`, `dividends`, `splits`, `fundamentals`, `economic_calendar`, `realtime_quote` (not valid in jobs; see below)
- **Default Refresh Mode:** `incremental` (`full` for `economic_calendar`)
- **Default Rate Limit:** 20 calls/minute (configurable via `rate_limit_per_minute`; note that EODHD's free plan also enforces a 20 calls/**day** limit that the per-minute limiter does not track)

Symbols follow `TICKER.EXCHANGE` format (e.g. `AAPL.US`, `VOD.LSE`, `BMW.XETRA`, `EURUSD.FOREX`, `GSPC.INDX`, `BTC-USD.CC`). Symbols without a `.` automatically receive `.US`.

- **Endpoints & output:**
  - `eod_prices` (`eod/{symbol}`): `open, high, low, close, volume, adjusted_close`
  - `dividends` (`div/{symbol}`): `amount`
  - `splits` (`splits/{symbol}`): `ratio`
  - `fundamentals` (`fundamentals/{symbol}`): quarterly Income Statement, Balance Sheet, and Cash Flow records
  - `economic_calendar` (`economic-events?from=...&to=...&limit=1000&offset={n}`): paged macro calendar events (use symbol `"economic_calendar"`, `full` refresh mode). Indexed by tz-aware UTC `datetime_utc` (non-unique) with columns `event_id, country, event, impact, period, actual, estimate, prev, unit` (`impact` and `unit` are `None`). Requires a plan covering economic events; HTTP `403` maps to `PROVIDER_AUTH` without retry.
  - `realtime_quote` (`real-time/{first}?s={rest}`): delayed quotes returned by [`DataClient.get_quotes`](client.md#5-real-time-quotes-get_quotes), never stored. Batches hold `extra["realtime_batch_size"]` symbols (positive integer, default `15`); an invalid value makes provider construction fail with `ValueError` (jobs then report `INTERNAL_ERROR`).
- **Error classification:** HTTP `404` on symbol endpoints → `SYMBOL_UNKNOWN` (not retried); non-list JSON, missing `date` column, or invalid dates → `PARSE_ERROR`.
- **Tip:** For ETFs/equities with dividends, configure `"refresh_mode": "full"` with `"lookback_days": 800` so ex-dividend restatements of `adjusted_close` propagate cleanly across your research window without losing older rows before the window.

---

## 4. Alpha Vantage (`alpha_vantage`)

- **Module:** [alpha_vantage.py](../src/finance_downloader/providers/alpha_vantage.py)
- **API Key:** Required (`ALPHAVANTAGE_API_KEY`)
- **Data Types:** `eod_prices`, `economic`
- **Default Refresh Mode:** `incremental`
- **Default Rate Limit:** 5 calls/minute

- **EOD prices (`TIME_SERIES_DAILY_ADJUSTED`):**
  - Emits `open, high, low, close, volume, adjusted_close`.
  - Automatically chooses `outputsize="compact"` (latest ~100 trading days) only when the requested start date is within the last 100 calendar days; otherwise requests `outputsize="full"`.
- **Economic indicators:** Maps `GDP`/`REAL_GDP`, `CPI`, `INFLATION`, `UNEMPLOYMENT`, `TREASURY_YIELD`, `FEDERAL_FUNDS_RATE`, `RETAIL_SALES`, `NONFARM_PAYROLL` (or any raw Alpha Vantage function name). Supports `job.extra`:
  - `interval` (default `"monthly"`) for `REAL_GDP`, `TREASURY_YIELD`, `CPI`
  - `maturity` (default `"10year"`) for `TREASURY_YIELD`
- **HTTP 200 payload classification:**
  - `Note` or `Information` mentioning `"premium endpoint"` → `ErrorCode.PROVIDER_AUTH` (not retried, e.g. `TIME_SERIES_DAILY_ADJUSTED` on a free key).
  - Any other `Note` or `Information` (including standard rate-limit messages with `alphavantage.co/premium/` upsell links) → `ErrorCode.RATE_LIMITED` (retryable).
  - `Error Message` mentioning `"apikey"` → `ErrorCode.PROVIDER_AUTH`; `"invalid api call"` → `ErrorCode.SYMBOL_UNKNOWN`; other errors → `ErrorCode.PROVIDER_HTTP`.
  - Invalid dates → `ErrorCode.PARSE_ERROR`. Economic indicators missing the `date` or `value` column → `ErrorCode.PARSE_ERROR`; daily price payloads missing a column are returned with only the columns present.

---

## 5. Finnhub (`finnhub`)

- **Module:** [finnhub.py](../src/finance_downloader/providers/finnhub.py)
- **API Key:** Required (`FINNHUB_API_KEY`)
- **Data Types:** `eod_prices`, `fundamentals`, `economic_calendar`
- **Default Refresh Mode:** `incremental` (`full` for `economic_calendar`)
- **Default Rate Limit:** 60 calls/minute

- `eod_prices` (`/stock/candle`, daily resolution): emits `open, high, low, close, volume`. Missing `o`/`h`/`l`/`c`/`v` keys, ragged arrays, or non-object JSON raise `ErrorCode.PARSE_ERROR`.
- `fundamentals` (`/stock/financials-reported`, quarterly): flattened reported financial concepts indexed by filing date.
- `economic_calendar` (`/calendar/economic?from=...&to=...`, use symbol `"economic_calendar"`): macro calendar events indexed by tz-aware UTC `datetime_utc` (non-unique) with columns `event_id, country, event, impact, period, actual, estimate, prev, unit`. Requires a paid Finnhub plan; HTTP `401`/`403` maps to `PROVIDER_AUTH` without retry.

---

## 6. CFTC Commitments of Traders (`cftc`)

- **Module:** [cftc_cot.py](../src/finance_downloader/providers/cftc_cot.py)
- **API Key:** Optional (`CFTC_APP_TOKEN`, sent via `X-App-Token` header and automatically registered for redaction)
- **Data Types:** `positioning`
- **Default Refresh Mode:** `full`
- **Default Rate Limit:** 60 calls/minute

Queries CFTC's Socrata public reporting API (`https://publicreporting.cftc.gov/resource/{dataset_id}.json`), paging automatically in 1,000-row chunks until a partial page is returned.

### Symbol Format

Symbols use `<dataset_id>:<cftc_contract_market_code>` (stored on disk with `:` sanitized to `_`, e.g. `gpe5-46if_13874A_positioning.parquet`):

| Dataset ID | Report |
|---|---|
| `gpe5-46if` | Traders in Financial Futures (TFF), futures only |
| `72hh-3qpy` | Disaggregated, futures only |

Contract codes may contain ASCII letters, digits, `_`, `-`, and `+` (for consolidated market codes such as `13874+`). Unknown dataset IDs, malformed symbols, or empty responses raise `ErrorCode.SYMBOL_UNKNOWN`.

### Verified Example Symbols

| Symbol | Contract |
|---|---|
| `gpe5-46if:13874A` | E-mini S&P 500 (CME) |
| `gpe5-46if:043602` | US 10-Year Treasury Note (CBOT) |
| `gpe5-46if:099741` | Euro FX (CME) |
| `gpe5-46if:097741` | Japanese Yen (CME) |
| `72hh-3qpy:088691` | Gold (COMEX) |
| `72hh-3qpy:067651` | WTI Crude Oil (NYMEX) |

### Output Schema

Index: `date` (`DatetimeIndex`, the Tuesday "as-of" report date). Numeric fields arrive as strings from Socrata and are cast with `pd.to_numeric(..., errors="coerce")`. Missing required source fields raise `ErrorCode.PARSE_ERROR`.

| Output Column | TFF (`gpe5-46if`) Source | Disaggregated (`72hh-3qpy`) Source |
|---|---|---|
| `open_interest` | `open_interest_all` | `open_interest_all` |
| `lev_long` / `lev_short` / `lev_net` | `lev_money_positions_long` / `lev_money_positions_short` / `long - short` | — |
| `am_long` / `am_short` / `am_net` | `asset_mgr_positions_long` / `asset_mgr_positions_short` / `long - short` | — |
| `dealer_long` / `dealer_short` / `dealer_net` | `dealer_positions_long_all` / `dealer_positions_short_all` / `long - short` | — |
| `mm_long` / `mm_short` / `mm_net` | — | `m_money_positions_long_all` / `m_money_positions_short_all` / `long - short` |
| `pm_long` / `pm_short` / `pm_net` | — | `prod_merc_positions_long` / `prod_merc_positions_short` / `long - short` |
| `swap_long` / `swap_short` / `swap_net` | — | `swap_positions_long_all` / `swap__positions_short_all` / `long - short` |
| `net` | `lev_net` | `mm_net` |
| `pct_oi` | `100 * net / open_interest` (`NaN` if `open_interest == 0`) | `100 * net / open_interest` (`NaN` if `open_interest == 0`) |
| `release_date_est` | `date + 3 days` | `date + 3 days` |

> **Point-in-time caveat:** `release_date_est` reflects the normal Friday release. US federal holiday weeks are released later (typically Monday), so backtesting code requiring strict point-in-time correctness must treat `release_date_est` as an estimate.

---

## 7. US Treasury Yield Curve (`treasury`)

- **Module:** [us_treasury.py](../src/finance_downloader/providers/us_treasury.py)
- **API Key:** Not required
- **Data Types:** `yield_curve`
- **Default Refresh Mode:** `rolling_overlap` (recommend `overlap_days: 30`)
- **Default Rate Limit:** 30 calls/minute

Fetches daily Treasury par yield curve CSV files from `home.treasury.gov` one calendar year at a time.

- **Symbol:** Only `"yield_curve"` is valid; any other symbol raises `ErrorCode.SYMBOL_UNKNOWN`.
- **Year range:** Fetches every calendar year from `start.year` through `min(end, today).year` inclusive (`today` computed in `job.settle_tz`). When no `start_date`/`lookback_days` is given on initial download, defaults `start` to `YYYY-01-01` of `today.year - 2`.
- **404 handling:** A `404` is **never retried**.
  - If `404` occurs for the current calendar year on or before **10 January** (before the new year's table is published), that year is treated as empty.
  - Any other `404` immediately raises `ProviderError(ErrorCode.PROVIDER_HTTP, status=404)` so callers can fall back.
- **Tenor normalization:** Headers matching `^(\d+(?:\.\d+)?) (Mo|Month|Yr|Year)$` are normalized to `m{n}` / `y{n}` (with `.` replaced by `_`) and sorted by maturity length:
  ```
  m1, m1_5, m2, m3, m4, m6, y1, y2, y3, y5, y7, y10, y20, y30
  ```
  - Unrecognized headers are dropped with a warning.
  - Missing tenors in older years (e.g. `m1_5` and `m4` in 2019) align cleanly as `NaN` when concatenating across years.
  - Rows arrive newest-first from Treasury and are sorted ascending; blank `Date` rows raise `ErrorCode.PARSE_ERROR`.
- `get_last_available_date()` checks `today.year` (in `America/New_York`) and falls back to `today.year - 1` whenever the current-year request fails or returns no rows (in practice, early January). The runner does not call this method.

---

## 8. Databento (`databento`)

- **Module:** [databento.py](../src/finance_downloader/providers/databento.py)
- **Installation:** Optional extra `pip install -e ".[databento]"`
- **API Key:** Required (`DATABENTO_API_KEY`)
- **Data Types:** `eod_prices`, `intraday`
- **Default Refresh Mode:** `incremental`

Wraps `databento.Historical.timeseries.get_range()`. Supports `job.extra`:

- `dataset` (default `"GLBX.MDP3"`)
- `schema` (default `"ohlcv-1d"` for `eod_prices`, `"ohlcv-1m"` for `intraday`)
- `stype_in` (default `"raw_symbol"`)

---

## 9. SEC EDGAR (`sec_edgar`)

- **Module:** [sec_edgar.py](../src/finance_downloader/providers/sec_edgar.py)
- **API Key:** Not required; set `SEC_EDGAR_USER_AGENT` (e.g. `"YourName your@email.com"`) per SEC fair-access policy
- **Data Types:** `filings`
- **Default Refresh Mode:** `incremental`
- **Rate Limit:** fixed at 500 calls/minute (under SEC's 10 req/s limit); `rate_limit_per_minute` is ignored

Maps stock tickers to CIK numbers via `company_tickers.json` and extracts US-GAAP 10-K/10-Q concepts from the XBRL `companyfacts` API. Override the extracted US-GAAP concept list via `job.extra["concepts"]`.
