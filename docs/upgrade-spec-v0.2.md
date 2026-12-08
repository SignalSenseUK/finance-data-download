# Upgrade Specification: `finance-downloader` v0.2.0

**Repository:** `/home/samir/finance-data-download` (`finance-downloader`)
**Target version:** `0.2.0`
**Date:** 2026-12-08
**Primary consumer:** `market-briefing` (v1.2.0) and general quantitative research workflows
**Goal:** Evolve `finance-downloader` from a serial CLI download script into a revision-safe, atomic, multi-provider **historical data warehouse and typed Python access layer** (`DataClient`) supporting EODHD, FRED, CFTC COT, US Treasury, and optional paid economic calendars.

---

## 1. Architectural Role & Scope Boundary

`finance-downloader` owns **settled historical time-series and structured calendar datasets** stored in local Parquet with provenance metadata:

- **In scope (v0.2.0):**
  - EODHD daily OHLCV (with `adjusted_close`), dividends, splits, fundamentals, optional `/economic-events`, and stateless batched `/real-time/` helper.
  - FRED macro, rates, credit OAS, breakevens, and liquidity series (via `fredapi` with automatic keyless CSV fallback).
  - CFTC Commitments of Traders (COT) weekly positioning via public Socrata JSON API (TFF + Disaggregated).
  - US Treasury daily par yield curve CSV.
  - Finnhub economic calendar (`/calendar/economic`) alongside existing candles/fundamentals.
  - Existing Databento, Yahoo, Alpha Vantage, SEC EDGAR providers (preserved without breaking changes).
  - Typed read/sync Python facade (`DataClient`) and immutable snapshot export (`snapshot_to`) for downstream reproducible pipelines.
- **Out of scope:**
  - Ephemeral news scraping (`investingLive`, RSS) and LLM extraction (owned by `market-briefing`).
  - Unofficial browser-spoofed TradingView overnight scanners (kept in `market-briefing`, though a stateless `TradingViewQuoteProvider` may be added later if desired).

---

## 2. Critical Defects in v0.1.0 Addressed by v0.2.0

| # | Current v0.1.0 Behaviour | Why It Breaks Quantitative Consumers | v0.2.0 Requirement |
|---|---|---|---|
| 1 | `runner.py` strictly fetches `last_data_date + 1 day` and appends | (a) ETF ex-dividend/split events retroactively rescale all prior `adjusted_close` values; (b) FRED revises `PAYEMS`, `PCEPILFE`, `ICSA`, `GDPNOW`; (c) EODHD revises historical gold/FX bars; (d) fetching a partial live bar dated today permanently freezes an intraday print as a settled close. | Add `RefreshMode` (`incremental`, `rolling_overlap`, `full`) and `exclude_partial_today` / `exclude_date` cutoff guard. |
| 2 | `storage.py` writes Parquet and `.meta.json` directly in-place with naive `datetime.now()` | Risk of torn reads if a consumer reads during an overnight/morning sync; naive timestamps violate UTC provenance contracts. | Atomic temp-file + `os.replace()` writes; UTC-aware `datetime.now(timezone.utc)` in `DownloadMetadata`. |
| 3 | No typed read/sync library facade | Consumers must hard-code internal Parquet paths and `subdir` layouts. | Add `finance_downloader.DataClient` returning typed `SeriesFrame` / `CalendarFrame` with provenance and `snapshot_to()`. |
| 4 | Blanket `@retry` on all exceptions (`eodhd.py`, `fred.py`, `finnhub.py`); raw URLs logged on error | Retries `401`/`403`/`404` wastefully; `requests.HTTPError` leaks `?api_token=...` / `?token=...` into `loguru` logs. | Retry ONLY timeouts, `429`, and `5xx`; redact secret query params before logging; return structured `ErrorCode` on `DownloadResult`. |
| 5 | `runner.py` executes jobs and symbols strictly serially | Slow on 60+ symbol macro refreshes. | Provider-level concurrency (`ThreadPoolExecutor`, one worker per provider, keeping serial rate-limiting inside each provider). |
| 6 | Missing CFTC COT, US Treasury, and Economic Calendar support; `eodhd.py` renames `adjusted_close` → `adj_close` | Forces downstream repos to re-implement macro/positioning adapters and remap columns. | Add `cftc_cot.py`, `us_treasury.py`, Finnhub/EODHD `ECONOMIC_CALENDAR`, and standardize `adjusted_close` column name. |

---

## 3. Normative Contracts (v0.2.0)

### 3.1 Model Additions (`src/finance_downloader/core/models.py`)

```python
class DataType(str, Enum):
    EOD_PRICES = "eod_prices"
    INTRADAY = "intraday"
    DIVIDENDS = "dividends"
    SPLITS = "splits"
    FUNDAMENTALS = "fundamentals"
    ECONOMIC = "economic"
    FILINGS = "filings"
    # New in v0.2.0:
    POSITIONING = "positioning"          # CFTC COT weekly
    YIELD_CURVE = "yield_curve"          # US Treasury daily par curve
    ECONOMIC_CALENDAR = "economic_calendar"  # Finnhub / EODHD events
    REALTIME_QUOTE = "realtime_quote"    # Stateless batched quote (not persisted to historical Parquet)

class RefreshMode(str, Enum):
    INCREMENTAL = "incremental"          # last_data_date + 1 day (immutable append-only series)
    ROLLING_OVERLAP = "rolling_overlap"  # re-fetch trailing overlap_days and dedup keep="last"
    FULL = "full"                        # full re-fetch and atomic replace (FRED, COT, ETFs)

class ErrorCode(str, Enum):
    PROVIDER_TIMEOUT = "PROVIDER_TIMEOUT"
    PROVIDER_HTTP = "PROVIDER_HTTP"
    PROVIDER_AUTH = "PROVIDER_AUTH"
    RATE_LIMITED = "RATE_LIMITED"
    PROVIDER_EMPTY = "PROVIDER_EMPTY"
    SYMBOL_UNKNOWN = "SYMBOL_UNKNOWN"
    PARSE_ERROR = "PARSE_ERROR"
    INTERNAL_ERROR = "INTERNAL_ERROR"
```

Updates to existing models:
- `DownloadJob`:
  - `refresh_mode: RefreshMode = RefreshMode.ROLLING_OVERLAP`
  - `overlap_days: int = 14` (used when `refresh_mode == RefreshMode.ROLLING_OVERLAP`)
  - `exclude_partial_today: bool = True` (drops bars with `date >= today` before writing settled Parquet; note: respects caller's `exclude_date` override for UTC/exchange-timezone clarity).
- `DownloadMetadata`:
  - `schema_version: int = 2` (reads v1 sidecars cleanly by assuming UTC if naive)
  - `last_downloaded: datetime` (MUST be timezone-aware UTC)
  - `refresh_mode: str | None = None`
- `DownloadResult`:
  - `error_code: ErrorCode | None = None`

### 3.2 Atomic Storage Rules (`src/finance_downloader/core/storage.py`)

1. Write Parquet/CSV to `.<filename>.<pid>.tmp` in the same directory, flush, then `os.replace(tmp, data_path)`.
2. Compute `sha256:` file hash on the final replaced file, then write `.meta.json` atomically via temp + `os.replace()`.
3. `write()` and `append()` MUST accept `exclude_date: date | None = None` and drop any rows where `index.date >= exclude_date` before persisting settled files.
4. `last_downloaded` MUST be `datetime.now(timezone.utc)`.

### 3.3 `DataClient` Public Read/Sync Facade (`src/finance_downloader/client.py`)

Downstream consumers (`market-briefing`, research notebooks) MUST use `DataClient` rather than reading raw Parquet files directly:

```python
@dataclass(frozen=True)
class SeriesFrame:
    provider: str
    symbol: str
    data_type: DataType
    df: pd.DataFrame                     # DatetimeIndex named 'date', sorted ascending
    fetched_at: datetime                 # tz-aware UTC from metadata sidecar
    last_data_date: date | None
    source_file_hash: str                # sha256:...
    from_cache: bool
    error_code: ErrorCode | None = None
    error: str | None = None

class DataClient:
    def __init__(
        self,
        data_dir: str | Path,
        storage_format: StorageFormat = StorageFormat.PARQUET,
        provider_configs: dict[str, ProviderConfig] | None = None,
    ) -> None: ...

    def get_series(
        self,
        provider: str,
        symbol: str,
        data_type: DataType,
        *,
        start: date | None = None,
        end: date | None = None,
        subdir: str = "",
        refresh: Literal["if_stale", "never", "always"] = "if_stale",
        refresh_mode: RefreshMode = RefreshMode.ROLLING_OVERLAP,
        overlap_days: int = 14,
        stale_before: date | None = None,    # e.g. window.settled_cutoff; triggers sync if last_data_date < stale_before
        exclude_date: date | None = None,    # e.g. window.run_date; drops partial live bars
    ) -> SeriesFrame: ...

    def get_calendar(
        self,
        provider: str,                       # "finnhub" or "eodhd"
        start: date,
        end: date,
        *,
        refresh: Literal["if_stale", "never", "always"] = "if_stale",
    ) -> SeriesFrame: ...

    def snapshot_to(
        self,
        frame: SeriesFrame,
        target_dir: str | Path,
        key: str,
    ) -> tuple[Path, Path]:
        """Write an immutable <key>.parquet + <key>.meta.json snapshot for offline replay."""
```

**Freshness behaviour (`refresh="if_stale"`):**
- Read `.meta.json`. If file exists and `meta.last_data_date >= (stale_before or end)`, return cached slice with `from_cache=True` and **zero network calls**.
- Otherwise execute targeted refresh via `DownloadRunner` using `refresh_mode` and `exclude_date`, then return the freshly sliced `SeriesFrame` (`from_cache=False`).
- If the network refresh fails but a local Parquet file exists, return the cached data with `error_code` / `error` populated so the caller can decide whether to mark the quote `STALE` with a declared defect.
- When `refresh="never"`, NEVER make network calls (supports pure offline mode).

---

## 4. Provider Specifications (New & Upgraded)

### 4.1 `providers/cftc_cot.py` (New — Free)
- `name = "cftc"`, `supported_data_types = [DataType.POSITIONING]`, `requires_api_key() = False` (optional `CFTC_APP_TOKEN` header `X-App-Token`).
- Symbol format: `<dataset_id>:<cftc_contract_market_code>`
  - TFF Futures Only (`gpe5-46if`): `gpe5-46if:13874A` (ES), `gpe5-46if:043602` (UST 10y), `gpe5-46if:099741` (EUR), `gpe5-46if:097741` (JPY).
  - Disaggregated Futures Only (`72hh-3qpy`): `72hh-3qpy:088691` (Gold), `72hh-3qpy:067651` (WTI).
- Endpoint: `GET https://publicreporting.cftc.gov/resource/{dataset_id}.json` with SoQL `$where=cftc_contract_market_code='{code}'`, `$order=report_date_as_yyyy_mm_dd DESC`, `$limit=260`.
- Normalized columns (indexed by `date` = Tuesday `report_date_as_yyyy_mm_dd`):
  - For TFF (`gpe5-46if`): `lev_long`, `lev_short`, `lev_net`, `am_long`, `am_short`, `am_net`, `open_interest`, `net` (= `lev_net`), `pct_oi` (= `100 * net / open_interest`).
  - For Disaggregated (`72hh-3qpy`): `mm_long`, `mm_short`, `mm_net`, `open_interest`, `net` (= `mm_net`), `pct_oi`.
- Default refresh policy: `RefreshMode.FULL` (weekly series, ~260 rows is one lightweight JSON call).

### 4.2 `providers/us_treasury.py` (New — Free)
- `name = "treasury"`, `supported_data_types = [DataType.YIELD_CURVE]`, `requires_api_key() = False`.
- Endpoint: `https://home.treasury.gov/resource-center/data-chart-center/interest-rates/daily-treasury-rates.csv/{YYYY}/all?type=daily_treasury_yield_curve&field_tdr_date_value={YYYY}&page&_format=csv`.
- Symbol: `"yield_curve"` (fetches current + prior year when `start` spans years).
- Parses `MM/DD/YYYY` dates and normalizes columns to `m1, m2, m3, m6, y1, y2, y3, y5, y7, y10, y20, y30` (float %).
- On HTTP 404: **do NOT retry**, raise classified `ProviderError(ErrorCode.PROVIDER_HTTP, status=404)` immediately so `market-briefing` falls back to EODHD yields with `TREASURY_404`.

### 4.3 `providers/fred.py` (Upgraded — Keyless Fallback + Revision Safe)
- When `FRED_API_KEY` is set: continue using `fredapi` (with optional vintage/info access).
- When `FRED_API_KEY` is unset: automatically fall back to direct public CSV `https://fred.stlouisfed.org/graph/fredgraph.csv?id={symbol}` (parsing `.` as `NaN` and dropping missing rows), so `is_available()` is always `True`!
- Default recommended refresh policy for macro jobs: `RefreshMode.FULL` (captures every historical revision to `PAYEMS`, `PCEPILFE`, `ICSA`, `GDPNOW`, `WRESBAL`, `WTREGEN`).

### 4.4 `providers/eodhd.py` (Upgraded — Column Standardization, Batch RT, Calendar, Redaction)
- **Column standardization:** Rename `adjusted_close` to **`adjusted_close`** (preserving `adjusted_close` rather than shortening to `adj_close`; add backward-compat read shim if existing Parquet files have `adj_close`).
- **Retry & redaction:** Retry only on `Timeout`, `ConnectionError`, `429`, `5xx`. Strip `api_token` from any exception message or debug log via `utils/http.py` helper `redact_url(url)`.
- **New data types:**
  - `DataType.REALTIME_QUOTE`: batched `GET /real-time/{first}?s={rest}&fmt=json` (1–2 calls for 38 symbols instead of 38 serial calls).
  - `DataType.ECONOMIC_CALENDAR`: `GET /economic-events?from=...&to=...&fmt=json` (cleanly returns `PROVIDER_AUTH` on 403 for lower-tier plans without retrying).
- **Rate limit:** Default `rate_limit_per_minute` configurable via `ProviderConfig` (e.g., `60` for paid plans).

### 4.5 `providers/finnhub.py` (Upgraded — Economic Calendar)
- Add `DataType.ECONOMIC_CALENDAR` calling `GET /calendar/economic?from={start}&to={end}` and returning normalized DataFrame (`datetime_utc`, `country`, `event`, `impact`, `actual`, `estimate`, `prev`, `unit`).
- Fix retry decorator to NOT retry `401`/`403`/`404` and redact `token` in error strings.

---

## 5. Phased Implementation / PR Plan (Estimated 4–5 Engineering Days)

| PR | Scope | Files Touched | Acceptance Tests |
|---|---|---|---|
| **PR 1 · Core & Storage** | `RefreshMode`, `ErrorCode`, new `DataType`s, `DownloadJob` overlap/partial-today fields, atomic temp+`os.replace` storage, UTC `DownloadMetadata`, `runner.py` refresh modes + provider concurrency | `core/models.py`, `core/storage.py`, `runner.py`, `utils/http.py` (new) | `test_storage.py` (atomic replace, UTC tz-aware, `exclude_date`), `test_runner.py` (`rolling_overlap` overwrites revised bar, `full` overwrites ETF `adjusted_close`, concurrent providers) |
| **PR 2 · Provider Hardening** | Status-aware retries & secret redaction across EODHD/FRED/Finnhub; EODHD `adjusted_close` + batched `REALTIME_QUOTE` + `ECONOMIC_CALENDAR`; FRED keyless CSV fallback; Finnhub `ECONOMIC_CALENDAR` | `providers/eodhd.py`, `providers/fred.py`, `providers/finnhub.py`, `utils/http.py` | `test_eodhd.py`, `test_fred.py`, `test_finnhub.py` (401/403/404 never retried; zero token leak in logs; FRED CSV `.` parsed as `NaN`; EODHD batched RT) |
| **PR 3 · CFTC COT & US Treasury** | Implement `CftcCotProvider` (`gpe5-46if` + `72hh-3qpy`) and `UsTreasuryProvider` (`daily-treasury-rates.csv`) | `providers/cftc_cot.py` (new), `providers/us_treasury.py` (new) | `test_cftc_cot.py` (recorded TFF & Disaggregated JSON fixtures), `test_us_treasury.py` (valid CSV + 404 fast-fail) |
| **PR 4 · `DataClient` Facade & Macro Config** | Implement `DataClient` (`get_series`, `get_calendar`, `snapshot_to`), add `configs/macro_briefing.json` and `ops/com.signalsense.finance-download.plist` (00:30 EET weekday schedule), export in `__init__.py` | `client.py` (new), `__init__.py`, `configs/macro_briefing.json` (new), `README.md` | `test_client.py` (warm cache = 0 HTTP calls; stale cache triggers sync; `refresh="never"` offline; `snapshot_to` remains immutable after Parquet overwrite) |
| **PR 5 · Release `v0.2.0`** | Bump `pyproject.toml` to `0.2.0`, run full `pytest --cov` + `ruff check`, tag `v0.2.0`, wire into `market-briefing/pyproject.toml` | `pyproject.toml`, `uv.lock` | All unit/contract tests green, `ruff` clean, end-to-end smoke run of `configs/macro_briefing.json` |

---

## 6. Overnight Job Manifest Convention (`configs/macro_briefing.json`)

Scheduled via `launchd` at **00:30 EET weekdays** (`30 0 * * 2-6` for Tue–Sat after Mon–Fri US close, or `30 0 * * 1-5` plus Saturday 00:30 EET so Friday US close is synced before Monday 06:40 EET!):

> [!IMPORTANT]
> **Watch the weekday cron trap:** Friday's US cash close happens at **23:00 EET Friday**. A `00:30 EET` post-US-close sync therefore runs on **Tuesday through Saturday mornings (`30 0 * * 2-6`)**, NOT Monday–Friday! Running `2-6` ensures Friday's US close and Friday's 15:30 ET CFTC COT release are already in local Parquet by Saturday 00:30 EET — ready for Monday's 06:40 EET briefing with zero morning lag.

Recommended `refresh_mode` per job group in `configs/macro_briefing.json`:
- `eodhd_indices_fx_vol_yields_crypto` (27 symbols): `refresh_mode: "rolling_overlap"`, `overlap_days: 14`, `exclude_partial_today: true`
- `eodhd_etfs` (11 ETFs: `SPY`, `RSP`, `IWM`, `IWD`, `IWF`, `XLI`, `XLU`, `TLT`, `IEF`, `HYG`, `GLD`): `refresh_mode: "full"` (ensures `adjusted_close` ex-dividend restatements always propagate across the full 800-day window)
- `fred_macro_rates_credit_liquidity` (18 series): `refresh_mode: "full"` (captures every historical revision)
- `cftc_cot_weekly` (6 contracts): `refresh_mode: "full"`
- `us_treasury_curve` (`yield_curve`): `refresh_mode: "rolling_overlap"`, `overlap_days: 30`
- *(Optional when paid feed approved)* `economic_calendar` (`finnhub` or `eodhd`): `refresh_mode: "full"` over `[today - 7d, today + 14d]`
