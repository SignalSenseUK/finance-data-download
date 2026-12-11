# Finance Data Download

A modular, configuration-driven Python tool for downloading financial and macroeconomic time series from multiple providers into an atomic, revision-safe Parquet/CSV data store.

## Highlights

- **Typed Python `DataClient` facade:** Thread-safe lazy syncing (`SeriesFrame`), staleness/holiday checks, offline `refresh="never"` mode, immutable hash-verified Parquet snapshots (`snapshot_to` / `load_snapshot`), real-time quotes (`get_quotes`), and economic calendars (`get_calendar`).
- **9 auto-discovered providers:** Yahoo Finance, FRED (keyed JSON + keyless CSV), EODHD, Alpha Vantage, Finnhub, CFTC Commitments of Traders, US Treasury par yield curve, Databento, and SEC EDGAR.
- **Revision-safe refresh modes & settled-bar cutoff:** `incremental`, `rolling_overlap`, and `full` window refreshes with `lookback_days` / `lookahead_days`, a 50% shrink guard, and timezone-aware settlement cutoffs (`America/New_York` 17:00 default; `"24:00"` UTC for 24/7 markets).
- **Atomic, locked storage:** Cross-platform per-dataset `FileLock`, temp-file + `fsync` + `os.replace` (data published before metadata), POSIX directory `fsync`, damaged-file protection, and UTC schema-v2 provenance sidecars.
- **International & DST-safe CSV/Parquet storage:** Preserves IANA timezones (`index_tz`) across DST transitions for non-US positive-UTC exchanges as well as US markets.
- **Classified errors, retries & secret redaction:** Structured `ProviderError` / `ErrorCode`, status-aware retries (`429` with `Retry-After` cap, `5xx`, timeouts/chunked errors) for EODHD, FRED, Finnhub, Alpha Vantage, CFTC, and US Treasury (Yahoo, Databento, and SEC EDGAR keep their existing retries), and automatic API-key redaction in errors, tracebacks, and logs (`diagnose=False`).
- **Provider-level concurrency:** Runs independent provider groups concurrently via `ThreadPoolExecutor` (`max_workers`) while serializing calls per provider and preserving config order.

---

## Documentation

| Guide | Contents |
|---|---|
| [Python `DataClient` Guide](docs/client.md) | Typed read/sync facade (`SeriesFrame`), staleness rules, offline mode, immutable snapshots (`snapshot_to` / `load_snapshot`), real-time quotes (`get_quotes`), and economic calendars (`get_calendar`) |
| [Configuration & Refresh Semantics](docs/configuration.md) | JSON config schema, `.env` & `default_api_key_env` rules, `incremental` / `rolling_overlap` / `full` modes, `lookback_days` / `lookahead_days`, shrink guard, settled-bar cutoff, concurrency |
| [Providers Reference](docs/providers.md) | Detailed guide for all 9 providers, symbol formats (including CFTC `<dataset>:<code>` and Treasury `yield_curve`), output schemas, rate limits, and error quirks |
| [Storage, Metadata & Error Handling](docs/storage-and-errors.md) | Atomic write protocol, `DataStorage` API, CSV timezone/DST round-tripping, v2 metadata sidecar schema, `ErrorCode` table, retries, and secret redaction |
| [CLI Reference](docs/cli.md) | `run`, `fetch`, `providers`, and `status` flags, examples, exit codes, and cron scheduling |
| [Overnight Manifest & Scheduling (`ops/`)](ops/README.md) | Daily macro manifest ([`configs/macro_daily.json`](configs/macro_daily.json)), macOS `launchd`, Linux `systemd`, and `cron` templates with timezone/DST rules |
| [Developer & Contributor Guide](docs/development.md) | Architecture, programmatic Python usage, adding new providers, testing conventions, and CI matrix |

*Design specifications:* [v0.2.0 Upgrade Spec — Part A (Core, Storage, Providers)](docs/upgrade-spec-v0.2.md) · [v0.3.0 Spec (DataClient, Calendar, Quotes, Ops)](docs/upgrade-spec-v0.3.md)

---

## Supported Providers

| Provider | API Key | Default Refresh Mode | Data Types |
|---|---|---|---|
| **Yahoo Finance** (`yahoo`) | No | `incremental` | `eod_prices`, `dividends`, `splits`, `fundamentals` |
| **FRED** (`fred`) | Optional (`FRED_API_KEY`) | `full` | `economic` (keyed JSON or keyless CSV) |
| **EODHD** (`eodhd`) | Required (`EODHD_API_KEY`) | `incremental` (`full` for `economic_calendar`) | `eod_prices`, `dividends`, `splits`, `fundamentals`, `economic_calendar`, `realtime_quote` |
| **Alpha Vantage** (`alpha_vantage`) | Required (`ALPHAVANTAGE_API_KEY`) | `incremental` | `eod_prices`, `economic` |
| **Finnhub** (`finnhub`) | Required (`FINNHUB_API_KEY`) | `incremental` (`full` for `economic_calendar`) | `eod_prices`, `fundamentals`, `economic_calendar` |
| **CFTC COT** (`cftc`) | Optional (`CFTC_APP_TOKEN`) | `full` | `positioning` (TFF & Disaggregated) |
| **US Treasury** (`treasury`) | No | `rolling_overlap` | `yield_curve` (`yield_curve` symbol) |
| **Databento** (`databento`) | Required (`DATABENTO_API_KEY`) | `incremental` | `eod_prices`, `intraday` |
| **SEC EDGAR** (`sec_edgar`) | No (`SEC_EDGAR_USER_AGENT`) | `incremental` | `filings` (10-K, 10-Q) |

---

## Breaking Changes in v0.2.0

- **Price column rename (`adj_close` → `adjusted_close`):** Price files written by `eodhd`, `yahoo`, and `alpha_vantage` now emit `adjusted_close` instead of `adj_close`. `DataStorage.read()` and merges normalize legacy `adj_close` columns on the fly so library readers are unaffected; external scripts opening Parquet/CSV files directly will see `adjusted_close` after the first v0.2 write.

See [CHANGELOG.md](CHANGELOG.md) for the full list of changes in 0.2.0.

---

## Installation

Requires Python **3.10+**.

```bash
# Using uv (recommended)
uv sync

# With dev tools (pytest, pytest-cov, ruff)
uv sync --extra dev

# Or with pip
pip install -e .
pip install -e ".[dev]"

# Optional provider extras
pip install -e ".[databento]"

# Pin a release tag from another project
pip install "finance-downloader @ git+https://github.com/SignalSenseUK/finance-data-download.git@v0.3.0"
```

---

## Quick Start

### 1. Configure environment variables (optional for free providers)

```bash
cp .env.example .env
# Edit .env with keys for any keyed providers you use.
# Yahoo, FRED (keyless CSV), CFTC, US Treasury, and SEC EDGAR work without API keys.
```

`finance-download run` loads `.env` from the config file's directory, falling back to the working directory. `finance-download fetch` loads `.env` from the working directory. In both cases variables already set in the environment take precedence, and each provider reads its key from its default environment variable (for example `EODHD_API_KEY`).

### 2. Run jobs from a config file

```bash
finance-download run --config configs/example_config.json
```

### 3. Run ad-hoc fetches

```bash
# Daily equities via Yahoo Finance
finance-download fetch -p yahoo -s AAPL MSFT -t eod_prices --start-date 2020-01-01

# Rolling 14-day overlap via EODHD
finance-download fetch -p eodhd -s SPY.US GLD.US -t eod_prices \
  --refresh-mode rolling_overlap --overlap-days 14

# Macro indicators via FRED (keyless CSV or keyed JSON)
finance-download fetch -p fred -s GDP PAYEMS DGS10 -t economic

# Weekly CFTC Commitments of Traders (E-mini S&P 500 + Gold)
finance-download fetch -p cftc -s gpe5-46if:13874A 72hh-3qpy:088691 -t positioning

# US Treasury daily par yield curve
finance-download fetch -p treasury -s yield_curve -t yield_curve --overlap-days 30
```

### 4. Inspect providers and local datasets

```bash
finance-download providers
finance-download status --output-dir ./data
```

---

## Testing & Linting

```bash
uv run pytest -v
uv run pytest --cov=finance_downloader
uv run ruff check

# Optional live-API integration tests (requires network & API keys)
uv run pytest -m integration tests/test_integration/ -v
```
