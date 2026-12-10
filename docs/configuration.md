# Configuration & Refresh Semantics

`finance-downloader` is driven by a JSON configuration file validated by Pydantic models ([models.py](../src/finance_downloader/core/models.py)). Existing v0.1 configuration files continue to load without edits—all v0.2 refresh, cutoff, and concurrency settings are optional with backwards-compatible defaults.

---

## 1. Environment & `.env` Loading

When `load_config(path)` loads a configuration file, it automatically searches for a `.env` file using `python-dotenv` in this order:

1. `<config_dir>/.env` (same directory as the JSON config file)
2. `<cwd>/.env` (current working directory)
3. Default `load_dotenv()` discovery

Existing environment variables in the shell take precedence over `.env`.

### API Key Resolution (`default_api_key_env`)

Every provider subclassing `BaseProvider` can declare `default_api_key_env`. When a provider's entry in `"providers"` omits `api_key_env` (for example `"fred": {}`, `"eodhd": {"rate_limit_per_minute": 10}`, or an ad-hoc `finance-download fetch`), the provider automatically falls back to its default environment variable:

| Provider | Default env var | Required? |
|---|---|---|
| `eodhd` | `EODHD_API_KEY` | Yes |
| `fred` | `FRED_API_KEY` | No (keyless CSV fallback) |
| `finnhub` | `FINNHUB_API_KEY` | Yes |
| `alpha_vantage` | `ALPHAVANTAGE_API_KEY` | Yes |
| `databento` | `DATABENTO_API_KEY` | Yes |
| `cftc` | `CFTC_APP_TOKEN` | No (optional higher rate limit) |
| `yahoo`, `treasury`, `sec_edgar` | *(none)* | No (`sec_edgar` reads `SEC_EDGAR_USER_AGENT`) |

Setting `"api_key_env": ""` (empty string) explicitly disables the key:

- The provider ignores `default_api_key_env`.
- Key-required providers mark themselves unavailable and log a warning that the key is disabled.
- `fred` runs in keyless CSV mode even if `FRED_API_KEY` is exported in the environment.

---

## 2. Configuration Schema

### Top-Level (`AppConfig`)

| Field | Type | Default | Constraints / Description |
|---|---|---|---|
| `output_dir` | `str` | `"./data"` | Base directory for stored data files and metadata sidecars |
| `storage_format` | `"parquet" \| "csv"` | `"parquet"` | Output file format |
| `log_level` | `str` | `"INFO"` | Loguru log level (`DEBUG`, `INFO`, `WARNING`, `ERROR`) |
| `log_file` | `str \| null` | `null` | Optional rotating log file path (10 MB rotation, 30-day retention) |
| `max_workers` | `int` | `4` | `>= 1`. Maximum concurrent provider groups (`1` forces strictly serial execution) |
| `providers` | `dict[str, ProviderConfig]` | `{}` | Per-provider settings keyed by provider name |
| `jobs` | `list[DownloadJob]` | `[]` | Ordered list of download jobs |

### Provider Settings (`ProviderConfig`)

| Field | Type | Default | Description |
|---|---|---|---|
| `api_key_env` | `str \| null` | `null` | Environment variable name holding the key (`null` uses provider default; `""` disables key) |
| `rate_limit_per_minute` | `int \| null` | `null` | Overrides the provider's default token-bucket rate limit. Honoured by `eodhd`, `fred`, `finnhub`, `alpha_vantage`, `cftc` and `treasury`; ignored by `sec_edgar` (fixed 500/min), `yahoo` and `databento` (no limiter) |
| `extra` | `dict[str, Any]` | `{}` | Provider-specific options |

### Job Specification (`DownloadJob`)

| Field | Type | Default | Constraints / Description |
|---|---|---|---|
| `name` | `str` | *(required)* | Job label used in logs and CLI output. Uniqueness is not enforced; give each job a distinct name so failures can be told apart |
| `provider` | `str` | *(required)* | Registered provider name (e.g. `"eodhd"`, `"fred"`, `"cftc"`, `"treasury"`) |
| `data_type` | `DataType` | *(required)* | One of `eod_prices`, `intraday`, `dividends`, `splits`, `fundamentals`, `economic`, `filings`, `positioning`, `yield_curve`, `economic_calendar`. `realtime_quote` is **rejected** at validation time |
| `symbols` | `list[str]` | *(required)* | Symbols to fetch serially within this job |
| `start_date` | `YYYY-MM-DD \| null` | `null` | Explicit fetch-window start date (inclusive) |
| `end_date` | `YYYY-MM-DD \| null` | `null` | Explicit fetch-window end date (inclusive) |
| `output_subdir` | `str` | `""` | Subdirectory under `output_dir` |
| `extra` | `dict[str, Any]` | `{}` | Provider-specific job options (e.g. Databento `dataset`/`schema`, Alpha Vantage `interval`/`maturity`, SEC EDGAR `concepts`) |
| `refresh_mode` | `"incremental" \| "rolling_overlap" \| "full" \| null` | `null` | `null` uses `provider.default_refresh_mode(data_type)` |
| `overlap_days` | `int` | `14` | `>= 0`. Calendar days re-fetched behind `last_data_date` in `rolling_overlap` |
| `lookback_days` | `int \| null` | `null` | `> 0`. When `start_date` is unset, sets window start to `today - lookback_days` (ignored if `start_date` is set) |
| `lookahead_days` | `int \| null` | `null` | `> 0`. When `end_date` is unset, sets window end to `today + lookahead_days` in `settle_tz` (ignored if `end_date` is set); propagated to providers and recorded as `fetch_end` |
| `exclude_partial_today` | `bool` | `true` | Applies the settled-bar cutoff (§4) to daily settled data types |
| `settle_tz` | `str` | `"America/New_York"` | Valid IANA timezone name used for `today` and the settlement cutoff |
| `settle_after` | `str` | `"17:00"` | Local time (`HH:MM`, `HH:MM:SS`, or `"24:00"`) after which today's bar is considered settled |
| `allow_shrink` | `bool` | `false` | Disables the 50% shrink guard in `full` mode (and allows unwindowed `full` to overwrite a damaged file) |

---

## 3. Refresh Modes

Each job resolves its effective refresh mode as:

```
effective_mode = job.refresh_mode or provider.default_refresh_mode(job.data_type)
```

Provider defaults:

| Provider | Default mode | Rationale |
|---|---|---|
| `fred` | `full` | Macro series (`PAYEMS`, `PCEPILFE`, `ICSA`, `GDPNOW`, etc.) are regularly revised retroactively |
| `cftc` | `full` | Weekly history is small (~1,000 rows, 1–2 pages) and full refreshes pick up CFTC corrections |
| `treasury` | `rolling_overlap` | Re-fetches recent curve rows to pick up revisions without re-downloading every historical year |
| `eodhd`, `finnhub` (`economic_calendar`) | `full` | Replaces the fetched calendar window so rescheduled/cancelled events and late actuals stay accurate |
| All other providers / types | `incremental` | Preserves v0.1 append-only behavior unless opted in |

### Fetch Window & Storage Rules

Let:
- `today` = current date in `job.settle_tz`
- `L` = `meta.last_data_date` from the dataset's metadata sidecar (or `None` if no local data)
- `S` = `job.start_date` if set, else `today - lookback_days` if `lookback_days` is set, else `None`
- `E` = `job.end_date` if set, else `today + lookahead_days` if `lookahead_days` is set, else `None`

| Mode | No local data | Local data exists | Storage write |
|---|---|---|---|
| `incremental` | Fetch `[S, E]` | Fetch `[L + 1 day, E]`; skip with `rows_downloaded=0` if `L + 1 day >= cutoff` (or `L + 1 day > E`) | `DataStorage.upsert` |
| `rolling_overlap` | Fetch `[S, E]` | Fetch `[max(S, L - overlap_days), E]` (`S` ignored if `None`) | `DataStorage.upsert` |
| `full` | Fetch `[S, E]` | Fetch `[S, E]` | `DataStorage.replace_range(start=S, end=E)` |

In `incremental` mode, when no settled-bar cutoff applies, `cutoff` defaults to `today + 1 day` in `settle_tz`.

### Safeguards & Edge Cases

- **Window clipping (`full`):** Rows returned by a provider outside `[S, E]` (for instance, providers that ignore `end_date`) are dropped before counting, shrink-guard checks, and writing so rows outside the window are never duplicated.
- **Shrink guard (`full` only):** If local data exists and `allow_shrink` is `false`, the runner counts existing stored rows inside `[S, E]`. If the new fetch returns fewer than 50% of that count, no write occurs and the symbol fails with `ErrorCode.REPLACE_GUARD`. If the existing file on disk is corrupt/unreadable, the guard fails with `ErrorCode.INTERNAL_ERROR` instead of silently overwriting it (pass `allow_shrink: true` on an unwindowed `full` job or call `DataStorage.write()` directly to repair).
- **Empty results:**
  - In `incremental` and `rolling_overlap`, an empty fetch (including when all fetched rows are dropped by the cutoff) succeeds with `rows_downloaded=0` and updates `last_checked` (and `fetch_start`/`fetch_end`) via `DataStorage.touch_checked()` without touching the data file.
  - In `full`, an empty fetch fails with `ErrorCode.PROVIDER_EMPTY` and leaves the existing file untouched — **except** for `economic_calendar`, where an empty window (such as a weekend) is treated as success, updates `last_checked`/`fetch_start`/`fetch_end` via `touch_checked()`, and leaves stored rows unchanged.
- **Non-time-series data** (frames without a `DatetimeIndex`, such as period-indexed fundamentals): `rolling_overlap` behaves as an unwindowed `full` replace with the shrink guard, and the settled-bar cutoff is not applied.
- **Row counts:** `DownloadResult.rows_downloaded` is the number of fetched rows remaining after the cutoff (and `full` window clipping); `rows_total` is the total stored row count after the write.

---

## 4. Settled-Bar Cutoff

The settled-bar cutoff prevents partially formed intraday bars from being saved and frozen as final daily closes.

- Applies **only** to `SETTLED_DAILY_TYPES = {eod_prices, yield_curve}` when `exclude_partial_today: true`.
- Never applied to `economic`, `positioning`, `dividends`, `splits`, `fundamentals`, `filings`, `intraday`, or `economic_calendar`.

At runtime, using the runner's UTC clock converted to `job.settle_tz`:

```python
now_local = now_utc(clock).astimezone(ZoneInfo(job.settle_tz))
today = now_local.date()
settled_today = settle_after != "24:00" and now_local.time() >= parse(settle_after)
cutoff = today + timedelta(days=1) if settled_today else today
```

Any row with `index.date >= cutoff` is dropped before writing.

### Common Configurations

- **US equities / ETFs / Treasuries (default):** `settle_tz: "America/New_York"`, `settle_after: "17:00"`.
  - A run at 15:00 ET Friday computes `cutoff = Friday` → drops Friday's incomplete bar.
  - An overnight run at 00:30 `Europe/Athens` Saturday is 17:30 ET Friday (or 18:30 ET during US/EU DST mismatch weeks) → `cutoff = Saturday` → keeps Friday's settled bar.
- **24/7 Crypto:** `settle_tz: "UTC"`, `settle_after: "24:00"`.
  - `"24:00"` means today's bar is never considered settled until after UTC midnight (`settled_today` is always `False`, so `cutoff = today`).
  - At 23:59 UTC Friday, Friday's bar is dropped; at 00:01 UTC Saturday, Friday's bar is kept and Saturday's is dropped.
- **Disable cutoff:** set `"exclude_partial_today": false`.

---

## 5. Provider-Level Concurrency

`DownloadRunner.run_all_jobs()` executes jobs grouped by `job.provider`:

- Provider instances are resolved from `ProviderRegistry` **before** worker threads start.
- Distinct provider groups run concurrently on a `ThreadPoolExecutor(max_workers=min(config.max_workers, len(groups)))`.
- Jobs and symbols within the same provider run **serially**, so each provider's `RateLimiter` and `requests.Session` are accessed by one thread at a time.
- Returned `list[JobResult]` is always in **original config order** regardless of completion order.
- An error in one provider group never aborts other provider groups.
- If two jobs from different providers write to the same dataset path, per-dataset `FileLock` serializes their writes safely.
- Set `"max_workers": 1` for strictly serial execution across all providers.

---

## 6. Annotated Multi-Provider Example

```json
{
  "output_dir": "./data",
  "storage_format": "parquet",
  "log_level": "INFO",
  "log_file": "./logs/download.log",
  "max_workers": 4,
  "providers": {
    "eodhd": { "rate_limit_per_minute": 20 },
    "fred": {},
    "cftc": {},
    "treasury": {}
  },
  "jobs": [
    {
      "name": "etfs_adjusted",
      "provider": "eodhd",
      "data_type": "eod_prices",
      "symbols": ["SPY.US", "TLT.US", "GLD.US"],
      "refresh_mode": "full",
      "lookback_days": 800,
      "output_subdir": "equities/etfs"
    },
    {
      "name": "fx_and_indices",
      "provider": "eodhd",
      "data_type": "eod_prices",
      "symbols": ["EURUSD.FOREX", "GSPC.INDX"],
      "refresh_mode": "rolling_overlap",
      "overlap_days": 14,
      "lookback_days": 800,
      "output_subdir": "macro/markets"
    },
    {
      "name": "crypto_utc",
      "provider": "eodhd",
      "data_type": "eod_prices",
      "symbols": ["BTC-USD.CC"],
      "refresh_mode": "rolling_overlap",
      "overlap_days": 7,
      "settle_tz": "UTC",
      "settle_after": "24:00",
      "output_subdir": "crypto"
    },
    {
      "name": "fred_macro",
      "provider": "fred",
      "data_type": "economic",
      "symbols": ["PAYEMS", "PCEPILFE", "ICSA", "DGS10"],
      "output_subdir": "macro/fred"
    },
    {
      "name": "cftc_cot",
      "provider": "cftc",
      "data_type": "positioning",
      "symbols": ["gpe5-46if:13874A", "72hh-3qpy:088691"],
      "output_subdir": "macro/cftc"
    },
    {
      "name": "us_treasury_curve",
      "provider": "treasury",
      "data_type": "yield_curve",
      "symbols": ["yield_curve"],
      "overlap_days": 30,
      "output_subdir": "macro/treasury"
    }
  ]
}
```
