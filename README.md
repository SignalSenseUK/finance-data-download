# Finance Data Download

A modular, configuration-driven Python tool for downloading financial market data from multiple providers. Designed for scheduled runs with revision-safe refresh modes, atomic locked storage, and classified error handling.

## Features

- **9 data providers** with a plugin architecture for easy extension
- **JSON configuration** for defining download jobs and provider settings
- **Refresh modes & settled-bar cutoff** — `incremental`, `rolling_overlap`, and `full` window refreshes with timezone-aware settlement cutoffs
- **Atomic, locked storage** — per-dataset `FileLock`, temp-file + `fsync` + `os.replace`, and UTC provenance metadata sidecars
- **Provider-level concurrency** — runs independent provider groups concurrently while serializing calls per provider
- **Classified errors & secret redaction** — status-aware retries (`429`/`5xx`/timeouts only) for EODHD, FRED, Finnhub, Alpha Vantage, CFTC and US Treasury (Yahoo, Databento and SEC EDGAR keep their existing retries), and automatic API-key redaction in errors and logs
- **CLI with 4 subcommands** — `run`, `fetch`, `providers`, `status`
- **Parquet and CSV** output formats

## Supported Providers

| Provider | API Key | Default Refresh Mode | Data Types |
|---|---|---|---|
| **Yahoo Finance** (`yahoo`) | No | `incremental` | EOD prices, dividends, splits, fundamentals |
| **FRED** (`fred`) | Optional (free) | `full` | Economic indicators (800k+ series; keyless CSV or keyed JSON API) |
| **EODHD** (`eodhd`) | Free tier | `incremental` | EOD prices, dividends, splits, fundamentals |
| **Databento** (`databento`) | Paid ($125 free) | `incremental` | EOD/intraday OHLCV for futures & equities |
| **Alpha Vantage** (`alpha_vantage`) | Free tier | `incremental` | EOD prices, economic indicators |
| **Finnhub** (`finnhub`) | Free tier | `incremental` | EOD prices, fundamentals |
| **SEC EDGAR** (`sec_edgar`) | No | `incremental` | Company financial filings (10-K, 10-Q) |
| **CFTC COT** (`cftc`) | Optional (`CFTC_APP_TOKEN`) | `full` | Weekly Commitments of Traders positioning (TFF & Disaggregated) |
| **US Treasury** (`treasury`) | No | `rolling_overlap` | Daily Treasury par yield curve (`yield_curve`) |

## Breaking Changes in v0.2.0

- **Price column rename (`adj_close` → `adjusted_close`):** Price files written by `eodhd`, `yahoo`, and `alpha_vantage` now emit `adjusted_close` instead of `adj_close`. `DataStorage.read()` renames legacy `adj_close` columns on the fly so callers reading through the library are unaffected; scripts opening Parquet/CSV files directly will see `adjusted_close` after the first v0.2.0 write.

## Installation

```bash
pip install -e .

# With dev dependencies
pip install -e ".[dev]"
```

## Quick Start

### 1. Set up API keys

```bash
cp .env.example .env
# Edit .env with your API keys (FRED works without a key via CSV, or faster with FRED_API_KEY)
source .env  # or use direnv / dotenv
```

### 2. Run from a config file

```bash
finance-download run --config configs/example_config.json
```

### 3. Ad-hoc download

```bash
# Download Apple and Microsoft daily prices via Yahoo Finance
finance-download fetch --provider yahoo --symbols AAPL MSFT --data-type eod_prices --start-date 2020-01-01

# Re-fetch a rolling 14-day overlap window to pick up bar revisions
finance-download fetch --provider eodhd --symbols SPY.US --data-type eod_prices --refresh-mode rolling_overlap --overlap-days 14

# Download GDP data from FRED (works with or without FRED_API_KEY)
finance-download fetch --provider fred --symbols GDP UNRATE --data-type economic
```

### 4. List providers

```bash
finance-download providers
```

### 5. Check download status

```bash
finance-download status --output-dir ./data
```

## Configuration

Create a JSON config file (see `configs/example_config.json`):

```json
{
  "output_dir": "./data",
  "storage_format": "parquet",
  "log_level": "INFO",
  "max_workers": 4,
  "providers": {
    "yahoo": {},
    "fred": { "api_key_env": "FRED_API_KEY" }
  },
  "jobs": [
    {
      "name": "us_equities",
      "provider": "yahoo",
      "data_type": "eod_prices",
      "symbols": ["AAPL", "MSFT"],
      "start_date": "2020-01-01",
      "refresh_mode": "rolling_overlap",
      "overlap_days": 14,
      "exclude_partial_today": true,
      "settle_tz": "America/New_York",
      "settle_after": "17:00",
      "output_subdir": "equities/eod"
    }
  ]
}
```

### Refresh Modes and Settled-Bar Cutoff

Each job accepts optional refresh settings (existing v0.1 configs remain valid without edits):

- **`refresh_mode`:** `incremental` (fetch from `last_data_date + 1 day` and upsert), `rolling_overlap` (re-fetch `overlap_days` behind `last_data_date` and upsert to capture bar revisions), or `full` (re-fetch `[start_date, end_date]` and atomically replace rows inside that window, protected by a 50% shrink guard unless `allow_shrink: true`). When omitted, the provider's default mode is used (`full` for FRED and CFTC, `rolling_overlap` for US Treasury, `incremental` for others).
- **`lookback_days`:** When `start_date` is unset, fetch from `today - lookback_days` (in `settle_tz`).
- **`exclude_partial_today` (default `true`), `settle_tz` (default `"America/New_York"`), `settle_after` (default `"17:00"`):** For daily settled types (`eod_prices`, `yield_curve`), drops today's partial bar when running before `settle_after` in `settle_tz`. Use `"24:00"` with `"UTC"` for 24/7 markets like crypto.
- **`max_workers` (top-level, default `4`):** Maximum concurrent provider groups; set to `1` for strictly serial execution.

## Scheduling with Cron

```bash
# Run weekdays at 6 PM (after US market close)
0 18 * * 1-5 /path/to/venv/bin/finance-download run --config /path/to/config.json >> /var/log/finance-download.log 2>&1
```

## Adding a New Provider

1. Create a new file in `src/finance_downloader/providers/`
2. Subclass `BaseProvider`:

```python
from finance_downloader.core.base_provider import BaseProvider
from finance_downloader.core.models import DataType, DownloadJob, ProviderConfig

class MyProvider(BaseProvider):
    name = "my_provider"
    supported_data_types = [DataType.EOD_PRICES]

    def download(self, job, start_override=None):
        # Your download logic here
        return df

    def get_last_available_date(self, symbol, data_type):
        return None
```

3. The provider is automatically discovered — no registration code needed.

## Project Structure

```
src/finance_downloader/
├── cli.py               # CLI entry point
├── config.py            # Config loading
├── runner.py            # Job orchestration, refresh modes, concurrency
├── core/
│   ├── base_provider.py # Abstract base class
│   ├── errors.py        # Classified ProviderError
│   ├── models.py        # Pydantic data models
│   ├── registry.py      # Auto-discovery registry
│   └── storage.py       # Atomic locked Parquet/CSV + UTC metadata
├── providers/
│   ├── yahoo.py         # Yahoo Finance
│   ├── fred.py          # FRED (keyed JSON + keyless CSV)
│   ├── eodhd.py         # EODHD
│   ├── databento.py     # Databento
│   ├── alpha_vantage.py # Alpha Vantage
│   ├── finnhub.py       # Finnhub
│   ├── sec_edgar.py     # SEC EDGAR
│   ├── cftc_cot.py      # CFTC Commitments of Traders
│   └── us_treasury.py   # US Treasury daily par yield curve
└── utils/
    ├── clock.py         # Injectable UTC clock helpers
    ├── http.py          # Classified HTTP get, retries, secret redaction
    ├── logging.py       # loguru config with redaction patcher
    └── rate_limiter.py  # Token-bucket rate limiter
```

## Testing

```bash
uv run pytest
uv run pytest --cov=finance_downloader
uv run ruff check
```
