# Upgrade Specification: `finance-downloader` v0.2.0 — Part A (Core, Storage, Providers)

**Repository:** `SignalSenseUK/finance-data-download` (`finance-downloader`)
**Target version:** `0.2.0`
**Revised:** 2026-12-08 (supersedes the original single-document draft)
**Primary use:** quantitative research workflows and applications that need a local, revision-safe store of market and macro data
**Follow-up:** [v0.3 specification — DataClient, Economic Calendar, Real-Time Quotes, Ops](upgrade-spec-v0.3.md) (formerly Part B)
**Status:** Part A was released on its own as `0.2.0` (2026-12-10; see `CHANGELOG.md`). The former Part B is now the [v0.3 specification](upgrade-spec-v0.3.md).

**Goal:** Evolve `finance-downloader` from a serial CLI download script into a revision-safe, atomic, multi-provider historical data warehouse with a typed Python access layer (`DataClient`).

The work is split into two documents:

- **Part A (this document, PRs 1–3)** covers the storage engine, refresh semantics, error handling, provider hardening, and the two new free providers. It can be implemented directly.
- **Part B (PRs 4–6)**, now the separate [v0.3 specification](upgrade-spec-v0.3.md), covers `DataClient`, the economic calendar, real-time quotes, the overnight manifest, scheduling, and release. Part B depends on Part A's storage and metadata contracts and must not start until PR 1 is merged.

Words in capitals (MUST, MUST NOT, SHOULD) are normative.

---

## 1. Scope

**In scope for v0.2.0 (Part A):**

- Refresh modes (`incremental`, `rolling_overlap`, `full`) with a settled-bar cutoff.
- Atomic, locked storage writes with UTC provenance metadata.
- Classified errors (`ErrorCode`), status-aware retries, and secret redaction.
- Provider-level concurrency in the runner.
- EODHD, FRED, Finnhub and Alpha Vantage hardening; FRED keyless CSV fallback.
- Standardized `adjusted_close` column across all price providers.
- New providers: CFTC Commitments of Traders (`cftc`) and US Treasury par yield curve (`treasury`).

**In scope for Part B (now targeting v0.3.0):** `DataClient`, `snapshot_to`, economic calendar (Finnhub/EODHD), EODHD batched real-time quotes, an example overnight manifest, an example `launchd` schedule, release.

**Out of scope:** ephemeral news scraping (`investingLive`, RSS), LLM extraction, and browser-spoofed TradingView scanners. They belong in downstream applications.

### 1.1 Compatibility policy

v0.2.0 keeps existing configs working without edits. Exactly one intentional breaking change is allowed, and it MUST be called out in the README and release notes:

- **Price column rename:** `adj_close` becomes `adjusted_close` in files written by `eodhd`, `yahoo` and `alpha_vantage` (§5.1). `DataStorage.read()` renames `adj_close` on the fly, so any code that reads through the library is unaffected. Only code that opens the Parquet files directly sees the new name after the first v0.2.0 write.

Everything else is additive or opt-in. In particular, the default refresh mode for existing jobs stays `incremental` (§3.2).

---

## 2. Defects in v0.1.0 Addressed by Part A

| # | Current v0.1.0 behaviour | Impact | v0.2.0 requirement |
|---|---|---|---|
| 1 | `runner.py` fetches `last_data_date + 1 day` and appends | Ex-dividend events restate prior `adjusted_close`; FRED revises `PAYEMS`, `PCEPILFE`, `ICSA`, `GDPNOW`; EODHD revises gold/FX bars; a partial bar fetched before the close is frozen as a settled close | Refresh modes (§3.2) and a settled-bar cutoff (§3.3) |
| 2 | `storage.py` writes Parquet and `.meta.json` in place; naive `datetime.now()`; read-modify-write `append` without locking | Torn reads during a sync; lost updates when two writers touch one dataset; ambiguous timestamps | Locked, atomic writes (§4); UTC-aware metadata (§3.4) |
| 4 | Blanket `@retry` on all exceptions; raw URLs in exception text | Retries `401`/`403`/`404`; `api_token`/`token`/`apikey` leak into logs and `DownloadResult.error` | Classified `ProviderError`, status-aware retries, redaction (§3.5) |
| 5 | Jobs and symbols run strictly serially | Slow multi-provider refreshes | Provider-level concurrency (§3.6) |
| 6 | No CFTC or Treasury support; `adj_close` naming | Downstream repos re-implement adapters and remap columns | `cftc`, `treasury` providers; `adjusted_close` (§5–6) |

Defect 3 (no typed read facade) and the calendar/real-time parts of defect 6 are addressed in Part B.

---

## 3. Normative Contracts

### 3.1 Model additions (`core/models.py`)

```python
class DataType(str, Enum):
    EOD_PRICES = "eod_prices"
    INTRADAY = "intraday"
    DIVIDENDS = "dividends"
    SPLITS = "splits"
    FUNDAMENTALS = "fundamentals"
    ECONOMIC = "economic"
    FILINGS = "filings"
    # New in v0.2.0
    POSITIONING = "positioning"              # CFTC COT weekly
    YIELD_CURVE = "yield_curve"              # US Treasury daily par curve
    ECONOMIC_CALENDAR = "economic_calendar"  # Part B
    REALTIME_QUOTE = "realtime_quote"        # Part B; never valid in a DownloadJob

class RefreshMode(str, Enum):
    INCREMENTAL = "incremental"
    ROLLING_OVERLAP = "rolling_overlap"
    FULL = "full"

class ErrorCode(str, Enum):
    PROVIDER_TIMEOUT = "PROVIDER_TIMEOUT"          # timeout or connection failure
    PROVIDER_HTTP = "PROVIDER_HTTP"                # 5xx, or 4xx not covered below
    PROVIDER_AUTH = "PROVIDER_AUTH"                # 401/403, missing/invalid key, plan tier
    RATE_LIMITED = "RATE_LIMITED"                  # 429 after retries exhausted
    PROVIDER_EMPTY = "PROVIDER_EMPTY"              # empty response where data is required (§3.2)
    SYMBOL_UNKNOWN = "SYMBOL_UNKNOWN"              # 404 on a symbol-scoped endpoint
    PARSE_ERROR = "PARSE_ERROR"                    # unparseable body or missing required fields
    REPLACE_GUARD = "REPLACE_GUARD"                # full refresh refused by shrink guard (§3.2)
    NOT_CACHED = "NOT_CACHED"                      # Part B: offline read with no local file
    INTERNAL_ERROR = "INTERNAL_ERROR"              # anything else
```

`DownloadJob` additions (all optional, so existing configs remain valid):

| Field | Type / default | Meaning |
|---|---|---|
| `refresh_mode` | `RefreshMode \| None = None` | `None` means use the provider default for this data type (§3.2) |
| `overlap_days` | `int = 14` (≥ 0) | Calendar days re-fetched behind `last_data_date` in `rolling_overlap` |
| `lookback_days` | `int \| None = None` (> 0) | When `start_date` is unset, fetch from `today - lookback_days`. Ignored if `start_date` is set |
| `exclude_partial_today` | `bool = True` | Apply the settled-bar cutoff (§3.3). Only affects data types in `SETTLED_DAILY_TYPES` |
| `settle_tz` | `str = "America/New_York"` | IANA zone used for the cutoff |
| `settle_after` | `str = "17:00"` | Local time in `settle_tz` after which the bar dated today counts as settled. `"24:00"` means "only after midnight" (use for crypto with `settle_tz="UTC"`) |
| `allow_shrink` | `bool = False` | Disable the full-refresh shrink guard for this job |

A `model_validator` on `DownloadJob` MUST reject `data_type == REALTIME_QUOTE` and an unparseable `settle_tz`/`settle_after`.

`AppConfig` addition: `max_workers: int = 4` (≥ 1). `1` restores fully serial execution.

`DownloadResult` addition: `error_code: ErrorCode | None = None`.

`JobResult` is unchanged.

### 3.2 Refresh modes (`runner.py`)

**Effective mode:** `job.refresh_mode` if set, else `provider.default_refresh_mode(job.data_type)`. `BaseProvider.default_refresh_mode()` returns `INCREMENTAL`, so existing providers keep v0.1 behaviour. New and upgraded providers override it:

| Provider | Data type | Default mode |
|---|---|---|
| `cftc` | `POSITIONING` | `FULL` |
| `treasury` | `YIELD_CURVE` | `ROLLING_OVERLAP` (`overlap_days` from job, recommend 30) |
| `fred` | `ECONOMIC` | `FULL` |
| all others | all | `INCREMENTAL` |

**Fetch window.** Let `L = last_data_date` from metadata (or `None`), `S = job.start_date or (today - lookback_days if lookback_days else None)`, and `E = job.end_date`. "Today" is always the clock's date in `job.settle_tz` (§3.3).

| Mode | No local data | Local data exists | How the result is stored |
|---|---|---|---|
| `INCREMENTAL` | fetch `[S, E]` | fetch `[L + 1 day, E]`; skip with `rows_downloaded=0` if `L + 1 day >= cutoff`, where `cutoff` comes from §3.3, or is `today + 1 day` in `settle_tz` when no cutoff applies (this matches v0.1) | `DataStorage.upsert` |
| `ROLLING_OVERLAP` | fetch `[S, E]` | fetch `[max(S, L - overlap_days), E]` (S ignored if `None`) | `DataStorage.upsert` |
| `FULL` | fetch `[S, E]` | fetch `[S, E]` | `DataStorage.replace_range(start=S, end=E)` |

- **Upsert** keeps every existing row, overwrites rows whose index matches a fetched row (`keep="last"`), adds new rows, and sorts. Rows missing from the fetch are kept. This is the current `append()` behaviour.
- **Replace range** removes every stored row whose index falls inside `[start, end]` (open-ended when `None`), inserts the fetched rows, and keeps rows outside the window. With `S=None` and `E=None` this replaces the whole file. Rows before `S` survive, so a provider that only returns a limited history (for example, a free tier) cannot truncate older data.
- **Shrink guard (FULL only):** if local data exists and the fetch returns fewer than 50% of the stored rows inside the same window, the runner MUST NOT write, and MUST return `success=False, error_code=REPLACE_GUARD`. `allow_shrink=True` disables the guard.
- **Empty results:** in `INCREMENTAL` and `ROLLING_OVERLAP`, an empty fetch is a success with `rows_downloaded=0`. In `FULL`, an empty fetch is `success=False, error_code=PROVIDER_EMPTY`, and the existing file is untouched.
- **Non-time-series data** (frames without a `DatetimeIndex`, for example fundamentals indexed by period): `ROLLING_OVERLAP` behaves as `FULL` without a window (whole-file replace with the shrink guard), and the cutoff is not applied.
- After every successful fetch, including empty ones, the runner MUST update `last_checked` in the metadata (§3.4), even when no data file is written.
- `rows_downloaded` is the number of fetched rows after the cutoff is applied. `rows_total` is the stored row count after the write.

### 3.3 Settled-bar cutoff

`SETTLED_DAILY_TYPES = {EOD_PRICES, YIELD_CURVE}`. For other data types the cutoff is never applied.

For a job with `exclude_partial_today=True`, the runner computes an exclusive cutoff date:

```python
now_local = clock().astimezone(ZoneInfo(job.settle_tz))
today = now_local.date()
settled_today = settle_after != "24:00" and now_local.time() >= parse(settle_after)
cutoff = today + timedelta(days=1) if settled_today else today
```

Rows with `index.date >= cutoff` MUST be dropped before writing. `exclude_partial_today=False` means no cutoff.

The runner takes an injectable `clock: Callable[[], datetime]` (default `lambda: datetime.now(timezone.utc)`) so tests can fix the time. `date.today()` MUST NOT be used anywhere in the runner or storage layer.

Worked example for the overnight run (`00:30` Europe/Athens on Saturday): that is 17:30 ET on Friday in standard time and in summer time, and 18:30 ET in the weeks when US and EU daylight-saving dates differ. All of these are after `17:00` ET, so Friday's bar is kept. A run at 15:00 ET Friday drops Friday's bar.

`DataStorage.upsert` and `replace_range` accept `exclude_date: date | None` and apply the same filter, so `DataClient` (Part B) can pass an explicit cutoff. The runner passes its computed cutoff through this parameter.

### 3.4 Metadata (`DownloadMetadata`)

| Field | Change |
|---|---|
| `schema_version: int = 1` | New. Missing in v0.1 sidecars, so they parse as `1`. Writers MUST set `2` |
| `last_downloaded: datetime` | MUST be timezone-aware UTC when written. Time of the last data-file write |
| `last_checked: datetime \| None = None` | New. UTC time of the last successful fetch, including fetches that returned no new rows |
| `first_data_date: date \| None = None` | New |
| `refresh_mode: str \| None = None` | New. Effective mode of the last write |
| `fetch_start`, `fetch_end: date \| None = None` | New. Window requested by the last successful fetch |
| `exclude_date: date \| None = None` | New. Cutoff applied by the last write |
| `index_tz: str \| None = None` | New. IANA zone name of a timezone-aware `DatetimeIndex` (`None` for naive, non-datetime or fixed-offset indexes). CSV readers convert offset timestamps back to this zone; without it, a single shared offset is read as a fixed offset and mixed offsets as UTC |
| `package_version: str \| None = None` | New. `finance_downloader.__version__` of the writer |

Reading v1 sidecars: v0.1 wrote naive **local** time. A `field_validator` MUST interpret a naive `last_downloaded` as the system local zone (`dt.astimezone()`) and convert it to UTC. It MUST NOT assume UTC.

### 3.5 Errors, retries and redaction

**`core/errors.py` (new):**

```python
class ProviderError(Exception):
    def __init__(self, code: ErrorCode, message: str, *, status: int | None = None,
                 retryable: bool = False) -> None: ...
    code: ErrorCode
    status: int | None
    retryable: bool
```

The message MUST already be redacted when the exception is constructed. `utils/http.get` MUST raise it `from None`, so the original `requests` exception (whose text and traceback may contain the unredacted URL) is not chained; the message names the original exception type instead.

**`utils/http.py` (new):**

- `register_secret(value: str) -> None`: adds a value (stripped of surrounding whitespace) to a process-wide set of secrets. Values shorter than 8 characters are ignored, so a short or placeholder key cannot cause ordinary text to be masked. `BaseProvider.__init__` MUST register its API key when one is loaded.
- `redact(text: str) -> str`: replaces every registered secret with `***`, and the value of any `api_token`, `token`, `apikey`, `api_key` or `key` query parameter with `***`.
- `redact_url(url: str) -> str`: `redact` applied to a URL.
- `get(session, url, *, params, headers=None, timeout=30, not_found=ErrorCode.SYMBOL_UNKNOWN) -> requests.Response`: performs the request and raises a classified `ProviderError` on failure, using the table below.
- `provider_retry`: a `tenacity.retry` decorator: 3 attempts, exponential wait 1–10 s, retries only when `ProviderError.retryable` is `True`, re-raises the last error. On `429` it honours `Retry-After` (seconds or HTTP date); the wait is capped at 60 s in one place, the wait strategy, not in the header parser.

| Condition | `ErrorCode` | Retry |
|---|---|---|
| `requests.Timeout`, `requests.ConnectionError`, `requests.exceptions.ChunkedEncodingError` (body cut off mid-read) | `PROVIDER_TIMEOUT` | yes |
| HTTP 429 | `RATE_LIMITED` | yes |
| HTTP 5xx | `PROVIDER_HTTP` | yes |
| HTTP 401, 403 | `PROVIDER_AUTH` | no |
| HTTP 404 | the call's `not_found` code (`SYMBOL_UNKNOWN` by default, `PROVIDER_HTTP` for non-symbol endpoints) | no |
| other HTTP 4xx | `PROVIDER_HTTP` | no |
| JSON/CSV decode error, `requests.exceptions.ContentDecodingError`, missing required column | `PARSE_ERROR` | no |

**Runner:** `_download_symbol` MUST catch `ProviderError` and return `DownloadResult(success=False, error_code=e.code, error=str(e))`. Any other exception becomes `INTERNAL_ERROR` with `error=redact(str(e))`.

**Logging:** `utils/logging.setup_logging` MUST install a loguru `patcher` that applies `redact()` to every record's message, to string values in `extra`, and to the text of an attached exception and its `__cause__`/`__context__` chain (by substituting redacted copies, never mutating the original exception), as a backstop for log lines this spec does not anticipate. Both the stderr and file sinks MUST be added with `diagnose=False`, because loguru's diagnose mode prints local variable values (which can include keys and URLs) in tracebacks.

**Scope:** `eodhd`, `fred`, `finnhub`, `alpha_vantage`, `cftc` and `treasury` MUST use `utils/http.get` and `provider_retry`. `yahoo`, `databento` and `sec_edgar` keep their current retry decorators in v0.2.0 (they use client libraries or carry no secret). The runner and logging redaction still cover them.

### 3.6 Provider-level concurrency

- `run_all_jobs` groups jobs by `job.provider`, preserving config order within each group.
- Groups run on a `ThreadPoolExecutor(max_workers=min(config.max_workers, number_of_groups))`. Jobs and symbols within a group run serially, so each provider's `RateLimiter` and client library are used by one thread at a time.
- Provider instances MUST be resolved from the registry before the pool starts.
- The returned `list[JobResult]` MUST be in config order regardless of completion order.
- An exception in one group MUST NOT stop other groups. It is turned into failed `DownloadResult`s for the affected job.
- Two jobs from different providers that target the same dataset file are serialized by the storage lock (§4).

---

## 4. Atomic Storage (`core/storage.py`)

**Dependency:** add `filelock>=3.12` to `pyproject.toml` (cross-platform; `fcntl` is POSIX-only).

**Public API (v0.2.0):**

- `read(symbol, data_type, subdir="") -> pd.DataFrame`: unchanged signature. MUST rename an `adj_close` column to `adjusted_close` when `adjusted_close` is absent.
- `read_meta(...)`: unchanged.
- `upsert(df, symbol, data_type, provider, subdir="", *, exclude_date=None, meta_updates=None) -> Path`
- `replace_range(df, symbol, data_type, provider, subdir="", *, start=None, end=None, exclude_date=None, meta_updates=None) -> Path`
- `touch_checked(symbol, data_type, provider, subdir="", *, fetch_start=None, fetch_end=None) -> None`: updates `last_checked` and the fetch window without touching the data file. Creates nothing if the dataset does not exist.
- `write(...)` and `append(...)` stay as thin aliases of `replace_range(start=None, end=None)` and `upsert` for compatibility.
- `read_consistent(symbol, data_type, subdir="") -> tuple[pd.DataFrame, DownloadMetadata | None]`: reads metadata, then data; if the data file's SHA-256 differs from `meta.file_hash`, retries up to 3 times 50 ms apart, then returns the latest pair and logs a warning. Part B uses this.

**Write protocol** (every method that changes a dataset):

1. Acquire `FileLock(<dir>/.<stem>.lock, timeout=120)`. The lock covers the entire read-modify-write, so concurrent upserts from threads or processes cannot lose rows. A timeout raises `ProviderError(INTERNAL_ERROR)`.
2. Apply `exclude_date` (only when the index is a `DatetimeIndex`).
3. Write the data to `<dir>/.<filename>.<uuid4hex>.tmp`, `flush()`, `os.fsync()`, then `os.replace(tmp, data_path)`.
4. Compute `file_hash` from the replaced file, then write `.meta.json` with the same temp-fsync-replace sequence. Data is always replaced before metadata, so a reader that sees new metadata always sees the matching data.
5. On POSIX, `fsync` the directory.
6. Release the lock. On any exception, delete the temp file.

**Other rules:**

- Remove `.<filename>.*.tmp` files older than one hour on the next write to the same dataset.
- Filename sanitizing MUST also replace `:` with `_` (needed for CFTC symbols). No existing provider uses `:` in symbols, so existing filenames are unchanged.
- Empty DataFrames are never written. `upsert` of an empty frame is a no-op; `replace_range` of an empty frame is prevented by the runner (§3.2).
- `last_downloaded` and `last_checked` come from an injectable clock: `DataStorage(..., clock=...)`, defaulting to the system UTC clock (`utils/clock.system_clock`). The runner passes its own clock (§3.3) to the storage it creates, so one fixed clock drives both in tests. A naive value returned by a clock is treated as UTC.

---

## 5. Provider Changes

**API key variable:** `BaseProvider` gains a class attribute `default_api_key_env: str | None`. When the `ProviderConfig` passed in does not set `api_key_env` (including `fetch`, which passes `ProviderConfig()`, and config entries such as `"fred": {}`), the provider uses this default. `eodhd`, `fred`, `finnhub`, `alpha_vantage` and `databento` set it to their documented variable. Setting `api_key_env` to an empty string disables the key: the provider ignores its default variable, a provider that requires a key reports itself unavailable with a warning that the key is disabled, and `fred` falls back to keyless mode.

### 5.1 Column standardization (`eodhd`, `yahoo`, `alpha_vantage`)

All three MUST emit `open, high, low, close, volume, adjusted_close` (whichever are available). Because `read()` maps old files, an upsert onto a v0.1 file produces a single `adjusted_close` column, never both.

### 5.2 `providers/eodhd.py`

- Use `utils/http.get` and `provider_retry`; remove the blanket `@retry`.
- `404` on `eod/`, `div/`, `splits/`, `fundamentals/` → `SYMBOL_UNKNOWN`.
- `rate_limit_per_minute` stays configurable (default 20). Note: the EODHD free plan is limited to 20 calls per **day**, which the per-minute limiter does not enforce.
- Real-time quotes and economic events: see Part B.

### 5.3 `providers/fred.py`

- Stop using `fredapi` for downloads. Call the FRED REST API directly so HTTP status codes can be classified (`fredapi` converts HTTP errors into `ValueError` text):
  - **Keyed** (`FRED_API_KEY` set): `GET https://api.stlouisfed.org/fred/series/observations?series_id={id}&api_key={key}&file_type=json&observation_start={S}&observation_end={E}`. Parse `observations[].date` and `.value`.
  - **Keyless** (no key): `GET https://fred.stlouisfed.org/graph/fredgraph.csv?id={id}&cosd={S}&coed={E}`. The header is `observation_date,<ID>` (checked 2026-12-08); the parser MUST also accept `DATE` as the date column.
  - In both modes, the value `.` is missing data: parse as `NaN`, then drop.
  - `400` with an unknown-series message (keyed) or `404` (keyless) → `SYMBOL_UNKNOWN`.
- `requires_api_key()` returns `False`; `is_available()` returns `True`. Log the mode (keyed or keyless) once at `INFO` on first use.
- Keyless rate limit default: 30 calls/minute (the CSV endpoint is a website endpoint and may throttle). Keyed default stays 120.
- `get_last_available_date` uses `/fred/series?series_id=` (keyed) or returns `None` (keyless).
- Remove `fredapi` from `pyproject.toml` dependencies and update `uv.lock`.
- FRED dates are period-start dates (monthly series are dated the 1st). This is why `ECONOMIC` is not in `SETTLED_DAILY_TYPES`.

### 5.4 `providers/finnhub.py`

- Replace `retry_if_exception_type(Exception)` with `provider_retry`; route requests through `utils/http.get`.
- Economic calendar: see Part B.

### 5.5 `providers/alpha_vantage.py`

- Route requests through `utils/http.get` so the `apikey` parameter is redacted. Alpha Vantage reports quota errors as HTTP 200 with a `Note` or `Information` field; map those to `RATE_LIMITED` (retryable). Exception: an `Information` or `Note` message that mentions a premium endpoint (for example `TIME_SERIES_DAILY_ADJUSTED` on a free key) maps to `PROVIDER_AUTH` and is not retried. An `Error Message` that mentions `apikey` (invalid or missing key) also maps to `PROVIDER_AUTH`; `Invalid API call` stays `SYMBOL_UNKNOWN`.

---

## 6. New Providers

### 6.1 `providers/cftc_cot.py` (free)

- `name = "cftc"`, `supported_data_types = [DataType.POSITIONING]`, `requires_api_key() = False`. If `CFTC_APP_TOKEN` is set, send it as the `X-App-Token` header and register it as a secret.
- **Symbol format:** `<dataset_id>:<cftc_contract_market_code>`. The code may contain letters, digits, `_`, `-` and `+` (CFTC uses codes such as `13874+`); anything else → `SYMBOL_UNKNOWN`. Supported datasets:
  - `gpe5-46if`: Traders in Financial Futures (TFF), futures only.
  - `72hh-3qpy`: Disaggregated, futures only.
  - Any other dataset ID → `ProviderError(SYMBOL_UNKNOWN)`.
- **Request:** `GET https://publicreporting.cftc.gov/resource/{dataset_id}.json` with
  - `$where=cftc_contract_market_code='{code}'` plus ` AND report_date_as_yyyy_mm_dd >= '{S}T00:00:00'` when a start date applies,
  - `$order=report_date_as_yyyy_mm_dd ASC`, `$limit=1000`, `$offset` paged until a page returns fewer than 1000 rows.
  - No row limit on total history: full history is roughly 1,000 weekly rows per contract (1–2 calls).
- An empty result for a well-formed symbol → `SYMBOL_UNKNOWN`.
- All numeric fields arrive as strings; cast with `pd.to_numeric(errors="coerce")`.
- **Index:** `date` = `report_date_as_yyyy_mm_dd` (the Tuesday "as of" date), parsed from `YYYY-MM-DDT00:00:00.000`.
- **Output columns** (source field names checked against live responses on 2026-12-08):

| Output | TFF (`gpe5-46if`) source | Disaggregated (`72hh-3qpy`) source |
|---|---|---|
| `open_interest` | `open_interest_all` | `open_interest_all` |
| `lev_long` / `lev_short` | `lev_money_positions_long` / `lev_money_positions_short` | — |
| `am_long` / `am_short` | `asset_mgr_positions_long` / `asset_mgr_positions_short` | — |
| `dealer_long` / `dealer_short` | `dealer_positions_long_all` / `dealer_positions_short_all` | — |
| `mm_long` / `mm_short` | — | `m_money_positions_long_all` / `m_money_positions_short_all` |
| `pm_long` / `pm_short` | — | `prod_merc_positions_long` / `prod_merc_positions_short` |
| `swap_long` / `swap_short` | — | `swap_positions_long_all` / `swap__positions_short_all` (note the double underscore in the source) |
| `*_net` | `long - short` for each group | `long - short` for each group |
| `net` | `lev_net` | `mm_net` |
| `pct_oi` | `100 * net / open_interest` | `100 * net / open_interest` |
| `release_date_est` | `date + 3 days` | `date + 3 days` |

  `release_date_est` is the usual Friday release. Holiday weeks are released later, so research code that needs point-in-time correctness MUST treat it as an estimate. A missing required source field → `PARSE_ERROR`.
- Default refresh mode: `FULL` (§3.2). With no start date this re-fetches the whole history every run, which is cheap and captures CFTC corrections.
- Example contract codes: TFF `13874A` (E-mini S&P 500), `043602` (10-year note), `099741` (EUR), `097741` (JPY); Disaggregated `088691` (gold), `067651` (WTI). All six were checked against live responses on 2026-12-09 and download correctly.

### 6.2 `providers/us_treasury.py` (free)

- `name = "treasury"`, `supported_data_types = [DataType.YIELD_CURVE]`, `requires_api_key() = False`. The only valid symbol is `"yield_curve"`; anything else → `SYMBOL_UNKNOWN`.
- **Request per calendar year:** `GET https://home.treasury.gov/resource-center/data-chart-center/interest-rates/daily-treasury-rates.csv/{YYYY}/all?type=daily_treasury_yield_curve&field_tdr_date_value={YYYY}&page&_format=csv`.
- **Years fetched:** every year from `start.year` to `end.year` inclusive, where `start` is the fetch-window start (§3.2) and `end` is `job.end_date` or today. If there is no start (first download with no `start_date`/`lookback_days`), use 1 January of `today.year - 2`.
- **404 handling:** a 404 is never retried. If it is for the current year and today is on or before 10 January (no data published yet), treat that year as empty. Any other 404 → `ProviderError(PROVIDER_HTTP, status=404)` immediately, failing the symbol so callers can fall back (for example, to EODHD yields). Requests for future years return 404 (checked 2026-12-08), which is why `end` is capped at today.
- **Parsing:** `Date` is `MM/DD/YYYY`. Rows arrive newest first; sort ascending. Values are percent floats.
- **Column mapping:** the set of tenors changes over time. 2019 files have 12 tenors; 2026 files add `1.5 Month` and `4 Mo` (checked 2026-12-08). Normalize every header with the pattern `^(\d+(?:\.\d+)?) (Mo|Month|Yr|Year)$` to `m{n}` or `y{n}`, replacing `.` with `_`:
  `1 Mo→m1, 1.5 Month→m1_5, 2 Mo→m2, 3 Mo→m3, 4 Mo→m4, 6 Mo→m6, 1 Yr→y1, 2 Yr→y2, 3 Yr→y3, 5 Yr→y5, 7 Yr→y7, 10 Yr→y10, 20 Yr→y20, 30 Yr→y30`.
  Headers that do not match are dropped with a warning. Tenors missing from a year are `NaN`. Concatenating years MUST align on column names.
- Default refresh mode: `ROLLING_OVERLAP`.

---

## 7. CLI and Documentation

- `fetch` gains `--refresh-mode {incremental,rolling_overlap,full}` and `--overlap-days N`.
- `run` and `fetch` print each failed symbol with its `error_code`. Exit codes are unchanged (0 all succeeded, 1 otherwise).
- `providers` lists `cftc` and `treasury`, and shows FRED as not requiring a key.
- README: provider table, refresh modes and cutoff, the `adjusted_close` change (§1.1), and the new `CFTC_APP_TOKEN` variable. Fix the README's existing wrong provider filenames (`databento_provider.py`, `finnhub_provider.py`).

---

## 8. PR Plan (Part A)

Each PR MUST keep the full suite green (`uv run pytest`, currently 64 tests) and `uv run ruff check` clean. HTTP calls in tests MUST be mocked or replayed from recorded fixtures; no test may hit the network.

| PR | Scope | Files | Acceptance tests |
|---|---|---|---|
| **1 · Core & storage** | §3.1–3.4, §3.6, §4; `core/errors.py`; `utils/http.py` (`redact`, `register_secret`, `ProviderError` classification, `provider_retry`); logging patcher; `filelock` dependency | `core/models.py`, `core/errors.py`, `core/storage.py`, `core/base_provider.py`, `runner.py`, `utils/http.py`, `utils/logging.py`, `cli.py`, `pyproject.toml`, `uv.lock` | **Storage:** temp file + replace leaves no `.tmp` on success or failure; data replaced before meta; two threads upserting disjoint rows into one dataset lose nothing; `exclude_date` drops rows; `adj_close` file read as `adjusted_close`; v1 sidecar with naive time converts from local to UTC; `schema_version` 1 vs 2. **Runner (fixed clock):** each mode's fetch window; `rolling_overlap` overwrites a revised bar; `full` overwrites a restated `adjusted_close` and keeps rows before `S`; shrink guard returns `REPLACE_GUARD`; empty `full` returns `PROVIDER_EMPTY`; cutoff at 15:00 ET drops today's bar and at 17:30 ET keeps it; `settle_after="24:00"`; `last_checked` updated on empty fetch; provider default mode used when job omits it; results in config order with two providers running concurrently; `max_workers=1` serial. **HTTP:** classification table; 401/403/404 not retried; 429/5xx/timeout retried 3 times; `redact` removes registered secrets and token params. **Config:** `REALTIME_QUOTE` job rejected; v0.1 `example_config.json` still loads. |
| **2 · Provider hardening** | §5 | `providers/eodhd.py`, `providers/fred.py`, `providers/finnhub.py`, `providers/alpha_vantage.py`, `providers/yahoo.py`, `pyproject.toml`, `uv.lock`, README | `adjusted_close` emitted by all three price providers; a failing request's `DownloadResult.error` and captured loguru output contain no API key; EODHD 404 → `SYMBOL_UNKNOWN`; FRED keyed JSON and keyless CSV (both headers) with `.` → dropped; FRED keyless when the env var is unset; Alpha Vantage `Note` → `RATE_LIMITED`. |
| **3 · CFTC & Treasury** | §6 | `providers/cftc_cot.py`, `providers/us_treasury.py`, `tests/fixtures/...` | Recorded TFF and Disaggregated fixtures (contract codes verified at recording time); paging across 1000-row pages; net and `pct_oi` arithmetic; unknown dataset → `SYMBOL_UNKNOWN`; Treasury 2019 and 2026 fixtures concatenate with aligned columns; unknown header dropped; 404 not retried and → `PROVIDER_HTTP`; early-January 404 for the current year → empty; registry discovers both providers. |

Estimated effort for Part A: 4 engineering days.
