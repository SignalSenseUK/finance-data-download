# Upgrade Specification: `finance-downloader` v0.3.0 (DataClient, Calendar, Quotes, Ops)

**Target version:** `0.3.0`
**Revised:** 2026-12-10 (formerly "v0.2.0 Part B"; revised against the released v0.2.0 code)
**Builds on:** [v0.2 specification](upgrade-spec-v0.2.md), released as `0.2.0` on 2026-12-10 (see `CHANGELOG.md`). Section references written "v0.2 §n" point to that document.

Words in capitals (MUST, MUST NOT, SHOULD) are normative. Items marked **[verify]** depend on provider behaviour that could not be checked without a paid key; they MUST be confirmed when test fixtures are recorded, and the spec updated if they differ.

---

## 0. What v0.2.0 already provides

v0.3.0 reuses these v0.2.0 APIs as they are. Names and signatures below are the released ones.

| Area | v0.2.0 API used by v0.3.0 |
|---|---|
| Runner | `DownloadRunner(config, registry, *, clock=system_clock)`; `run_job(job, *, exclude_date=None) -> JobResult`. Each `DownloadResult` carries `success`, `error_code` and a redacted `error`. |
| Storage | `DataStorage.read_consistent(symbol, data_type, subdir="") -> (df, meta)`; `replace_range(..., start, end, exclude_date, meta_updates)`; `touch_checked(..., fetch_start, fetch_end)`; `window_mask(df, start, end)` (inclusive, compares each row's index date). Writes are atomic and guarded by a cross-process file lock per dataset. |
| Metadata | `DownloadMetadata` fields `last_downloaded`, `last_checked`, `last_data_date`, `fetch_start`, `fetch_end` (dates), `file_hash` (`"sha256:<hex>"`, from `core.models.sha256_hash`), `index_tz`, `package_version`. Every successful write sets `last_checked`. An empty incremental or rolling fetch calls `touch_checked`. |
| Errors | `ProviderError`, `ErrorCode` (including `NOT_CACHED`, reserved for this release), `provider_retry`, `redact`, `register_secret`. |
| Models | `DataType.ECONOMIC_CALENDAR` and `DataType.REALTIME_QUOTE` already exist. `DownloadJob` already rejects `REALTIME_QUOTE`. `SETTLED_DAILY_TYPES = {EOD_PRICES, YIELD_CURVE}`. |
| Config | `load_config(path)` loads `.env` from the config file's directory, falling back to the working directory. Variables already in the environment win. |
| Registry | `ProviderRegistry()` (not a singleton), `discover_providers()`, `get_provider(name, config)` (instantiates and caches), `get_providers_for_data_type(dt)`. |

Two v0.2.0 behaviours shape the design below:

- **Constructing a provider opens an HTTP session.** Every provider builds a `requests.Session` in `__init__`. `ProviderRegistry.initialize_providers()` and `list_providers()` both instantiate provider classes.
- **Providers do not see the runner's clock.** The runner and storage use the injected clock, but the Treasury provider reads the system clock for "today" (`UsTreasuryProvider._today`).

---

## 1. `DataClient` (`src/finance_downloader/client.py`)

Applications and research notebooks that consume the stored data MUST use `DataClient` instead of reading Parquet paths directly.

### 1.1 Construction and dataset resolution

```python
class DataClient:
    def __init__(self, config: AppConfig, *, clock: Callable[[], datetime] | None = None) -> None: ...

    @classmethod
    def from_config(cls, path: str | Path) -> "DataClient": ...
```

- **Registry:** the client builds its **own** `ProviderRegistry` instance, not the module-level `registry` singleton, which caches the first config it sees. It then calls `discover_providers()`. Discovery only imports modules; it does not instantiate providers.
- **Lazy providers:** the client MUST NOT call `initialize_providers()` or `list_providers()`, because both instantiate providers and open HTTP sessions.
  - It creates a provider instance only when the first sync for that provider needs one, through `registry.get_provider(name, config.providers.get(name))`.
  - Creation MUST be guarded by a client-level lock. Otherwise two threads could create two instances, each with its own rate limiter.
- **Validation without instantiation:** add `ProviderRegistry.get_provider_class(name) -> type[BaseProvider]`, which raises `ValueError` for an unknown name. The client checks `data_type in cls.supported_data_types` on the class.
- **`.env`:** `from_config` uses `load_config`, so it loads `.env` exactly as `finance-download run` does. `DataClient(config)` does not load `.env`; callers that build `AppConfig` themselves are responsible for the environment.
- **Clock:** the clock (default `system_clock`) is used for staleness checks and is passed to `DownloadRunner`, which passes it to `DataStorage`. Providers do not receive it (see §0). Tests that sync the `treasury` provider MUST also patch `UsTreasuryProvider._today`.
- **Dataset resolution:** callers name a dataset by `(provider, symbol, data_type)`. The client looks for a job in `config.jobs` with that provider and data type whose `symbols` contains the symbol. It then uses that job's `output_subdir` and refresh settings: `refresh_mode`, `overlap_days`, `lookback_days`, `lookahead_days`, `start_date`, `end_date`, the settle fields and `allow_shrink`. This removes the need for callers to know directory layouts.
  - No matching job: use subdir `""` and `DownloadJob` defaults.
  - More than one matching job: raise `ValueError` (the config is ambiguous).
  - An explicit `subdir=` argument sets the subdir. Only a matching job whose `output_subdir` equals it lends its settings; if none does, `DownloadJob` defaults apply, and if several do, raise `ValueError`.
  - A stored dataset whose metadata names a different provider or symbol is never returned or overwritten for this request (two providers, or two symbols that sanitize to the same file name such as `AAPL.US` and `AAPL_US`, would otherwise mix rows).
- **Programming errors:** an unknown provider, or a provider class that does not support the data type, raises `ValueError`. These are programming errors, not data errors.
- **Thread safety:** the client is safe to use from several threads.
  - v0.2.0's storage lock serializes writes per dataset across processes, so the client is also safe to use while the overnight CLI run is in progress.
  - The client SHOULD also hold an in-process lock per resolved storage path (`{subdir}/{sanitized_symbol}_{data_type}`, which does not include the provider) around the staleness check and sync. Two threads asking for the same stale dataset then make one fetch, not two.

### 1.2 `SeriesFrame`

```python
@dataclass(frozen=True)
class SeriesFrame:
    provider: str
    symbol: str
    data_type: DataType
    df: pd.DataFrame                # a private copy; see index rules below
    fetched_at: datetime | None     # meta.last_downloaded (UTC); None if no local data
    checked_at: datetime | None     # meta.last_checked (UTC)
    last_data_date: date | None
    source_file_hash: str | None    # meta.file_hash ("sha256:...") returned by read_consistent
    from_cache: bool                # True if no successful network sync happened in this call
    error_code: ErrorCode | None = None
    error: str | None = None        # already redacted
```

- **Index rules for daily and weekly series** (every data type with a `DatetimeIndex` except `ECONOMIC_CALENDAR`):
  - The index is a tz-naive `DatetimeIndex` named `date`, sorted ascending. Each value is the observation date: the trading date, report date, or FRED period start.
  - v0.2.0 stores some of these tz-aware. Yahoo prices and dividends keep yfinance's exchange-timezone index, recorded in `meta.index_tz`. The client MUST convert such an index to tz-naive by dropping the timezone without converting to UTC (`tz_localize(None)`), so the local trading date is kept.
- **Calendar index:** for the economic calendar the index is a tz-aware UTC `DatetimeIndex` named `datetime_utc` (§2).
- **Other data types:** data types stored without a `DatetimeIndex` (for example EODHD `fundamentals`, indexed by `period`, and `filings`) are returned as stored. `start` and `end` do not slice them.
- **Copy:** `df` MUST be a copy, so mutating it never affects other frames or the cache.
- The previous draft's `CalendarFrame` is dropped. The calendar uses `SeriesFrame` with `data_type=ECONOMIC_CALENDAR`.

### 1.3 `get_series`

```python
def get_series(
    self,
    provider: str,
    symbol: str,
    data_type: DataType,
    *,
    start: date | None = None,
    end: date | None = None,
    subdir: str | None = None,
    refresh: Literal["if_stale", "never", "always"] = "if_stale",
    refresh_mode: RefreshMode | None = None,     # None = resolved job / provider default
    overlap_days: int | None = None,             # None = resolved job value
    stale_before: date | None = None,
    max_age: timedelta = timedelta(hours=24),
    recheck_interval: timedelta = timedelta(hours=6),
    exclude_date: date | None = None,            # None = runner's computed cutoff (v0.2 §3.3)
) -> SeriesFrame: ...
```

`start` and `end` are inclusive and only slice the returned frame, using `window_mask` semantics. They never change what is fetched or stored. The fetch window comes from the resolved job and refresh mode (v0.2 §3.2).

**Staleness (`refresh="if_stale"`).** Let `meta` be the dataset's metadata and `now = clock()`.

1. No local data → stale.
2. `end` is set and `meta.last_data_date >= end` → fresh. The request is entirely historical and already covered.
3. `stale_before` is set: stale if `meta.last_data_date < stale_before` **and** `meta.last_checked` is older than `now - recheck_interval`. The second condition stops a loop on holidays and for series that publish with a lag. Once a sync has run and found nothing newer, the cache is used until `recheck_interval` passes.
4. Otherwise (no `stale_before`): stale if `meta.last_checked` is older than `now - max_age`. For v1 metadata, use `last_downloaded`.

Rule 3 relies on v0.2.0 behaviour: a sync that finds no new rows still updates `last_checked` (`touch_checked`), and so does a sync that writes rows.

Callers with a business-calendar notion of "the last settled date" (for example, the most recent fully settled trading session from an exchange calendar) pass it as `stale_before`. Callers without one rely on `max_age`. This replaces the draft rule `last_data_date >= (stale_before or end)`, which could never be satisfied for weekly or monthly series.

**Sync.** When a sync is needed, the client:

1. Builds a single-symbol `DownloadJob` from the resolved job plus any `refresh_mode` and `overlap_days` overrides.
2. Calls `DownloadRunner(config, registry, clock=clock).run_job(job, exclude_date=exclude_date)`.
3. Takes the outcome from `results[0]`.
4. Reads the dataset with `read_consistent` and slices it.

A result with `success=True` and `rows_downloaded=0` ("no new data") counts as a successful sync.

**Outcomes:**

| Situation | `df` | `from_cache` | `error_code` |
|---|---|---|---|
| Fresh cache | cached slice | `True` | `None` |
| Sync succeeded | new slice | `False` | `None` |
| Sync failed, local data exists | cached slice | `True` | from the failed `DownloadResult` |
| Sync failed, no local data | empty | `True` | from the failed `DownloadResult` |
| `refresh="never"`, local data exists | cached slice | `True` | `None` |
| `refresh="never"`, no local data | empty | `True` | `NOT_CACHED` |

- `refresh="never"` MUST make no network calls and MUST NOT instantiate any provider, which keeps it fully offline (§1.1).
- `refresh="always"` syncs unconditionally, then behaves as in the table.
- A provider that is unavailable (missing key) fails the sync with `PROVIDER_AUTH`, as v0.2.0's runner reports it.
- `get_series` MUST NOT raise for provider or data errors; they are reported through `error_code` and `error`. It raises only for the programming errors in §1.1.

### 1.4 `snapshot_to` and `load_snapshot`

```python
def snapshot_to(self, frame: SeriesFrame, target_dir: str | Path, key: str) -> tuple[Path, Path]: ...
def load_snapshot(self, target_dir: str | Path, key: str) -> SeriesFrame: ...
```

- `key` MUST match `^[A-Za-z0-9._-]+$`; otherwise `ValueError`.
- `snapshot_to` writes `frame.df` (the in-memory slice, not the source file) to `<target_dir>/<key>.parquet`, always in Parquet regardless of `storage_format`. It also writes `<key>.meta.json`, with hashes in the `sha256_hash` format:

```json
{
  "schema_version": 1,
  "key": "...",
  "provider": "...", "symbol": "...", "data_type": "...",
  "fetched_at": "...", "checked_at": "...", "last_data_date": "...",
  "source_file_hash": "sha256:...",
  "snapshot_file_hash": "sha256:...",
  "row_count": 0,
  "slice_start": "...", "slice_end": "...",
  "from_cache": true, "error_code": null,
  "created_at": "<UTC>",
  "package_version": "0.3.0"
}
```

- **Immutability:** if either target file already exists, raise `FileExistsError`. Each file is written to a temp file and fsynced, then published with `os.link(tmp, target)`, and the temp file is removed. `os.link` fails if the target exists, which makes "create if absent" atomic. If the metadata link fails after the Parquet link succeeded, remove the Parquet file and re-raise.
  - This differs from v0.2.0 storage, which publishes with `os.replace` because it overwrites on purpose.
- `load_snapshot` reads both files, verifies `snapshot_file_hash`, and returns a `SeriesFrame` with `from_cache=True`. A hash mismatch raises `ValueError`.

---

## 2. Economic Calendar (`DataType.ECONOMIC_CALENDAR`)

### 2.1 Storage model

- One dataset per provider. The symbol is always `"economic_calendar"`.
- Index: `datetime_utc`, a tz-aware UTC `DatetimeIndex`. Several events can share a timestamp, so the index is **not** unique.
- Columns (all providers):

| Column | Type | Notes |
|---|---|---|
| `event_id` | str | `sha1(f"{provider}|{country}|{event}|{datetime_utc.isoformat()}")[:16]` |
| `country` | str | ISO-3166 alpha-2 where the provider supplies it |
| `event` | str | |
| `impact` | str \| None | `low` / `medium` / `high`; `None` where the provider has no impact field |
| `period` | str \| None | Reference period, for example `"Nov"` |
| `actual`, `estimate`, `prev` | float \| None | |
| `unit` | str \| None | |

- **Refresh:** calendars are stored with `RefreshMode.FULL` over a bounded window, using v0.2.0's `replace_range(start, end)`.
  - Every stored row inside the fetched window is replaced by the fetched rows. Rows outside the window are kept.
  - This handles rescheduled and cancelled events and late `actual` values without relying on a unique key. `event_id` is for consumers and for dropping exact duplicates within one fetch.
- **Window bounds:** `replace_range` and `window_mask` already compare each row's index date. For a UTC index that date is the UTC calendar date, so the window `[start, end]` covers `start 00:00 UTC` through `end 23:59:59.999999 UTC`. No storage change is needed.
- The settled-bar cutoff does not apply (`ECONOMIC_CALENDAR` is not in `SETTLED_DAILY_TYPES`), so future events are kept.
- **Shrink guard:** it applies as in v0.2.0. A replace is refused with `REPLACE_GUARD` when the fetch returns fewer than half the stored rows in the window, unless `allow_shrink` is set. Ordinary reschedules and cancellations stay well under that threshold.
- **Empty fetch (runner change):** v0.2.0's runner fails an empty `FULL` fetch with `PROVIDER_EMPTY`. A calendar window can legitimately contain no events, for example a one-day window on a weekend.
  - For `ECONOMIC_CALENDAR`, an empty fetch MUST be treated as success. The runner records the window with `touch_checked(fetch_start=..., fetch_end=...)` and leaves stored rows unchanged.
  - Stored events in an empty window are therefore not removed. This is an accepted limitation.
- **Provider changes:** add `DataType.ECONOMIC_CALENDAR` to `supported_data_types` in `finnhub` and `eodhd`. Override `default_refresh_mode` so it returns `FULL` for `ECONOMIC_CALENDAR`; both providers currently inherit `INCREMENTAL`.

### 2.2 Relative windows in config

Add one field to `DownloadJob` (additive): `lookahead_days: int | None = Field(default=None, gt=0)`, validated like `lookback_days`.

- When `end_date` is unset and `lookahead_days` is set, the fetch window ends at `today + lookahead_days`, where today is in `settle_tz`. An explicit `end_date` wins.
- Together with `lookback_days`, a job can express `[today - 7d, today + 14d]`.
- **Runner change:** providers read the end of the window from `job.end_date`. v0.2.0 records `fetch_end = job.end_date`, which is `None` for open-ended jobs.
  - When `lookahead_days` applies, the runner MUST set the computed end on the single-symbol job copy it passes to `provider.download`.
  - It MUST also use the computed end as `base_end` (the `replace_range` window) and record it as `fetch_end`.

### 2.3 `DataClient.get_calendar`

```python
def get_calendar(
    self,
    provider: str,                        # "finnhub" or "eodhd"
    start: date,
    end: date,
    *,
    countries: list[str] | None = None,   # filter on the returned slice only
    refresh: Literal["if_stale", "never", "always"] = "if_stale",
    max_age: timedelta = timedelta(hours=6),
) -> SeriesFrame: ...
```

- **Fresh** when `meta.fetch_start <= start`, `meta.fetch_end >= end`, and `meta.last_checked` is within `max_age`. A missing `fetch_start` or `fetch_end` is stale. Otherwise a sync fetches exactly `[start, end]` (`start_date=start`, `end_date=end` on the job).
- `fetch_start` and `fetch_end` describe the **last** fetch only, not the union of everything stored. A narrow `get_calendar` call followed by a wider one therefore refetches. This costs extra calls but never returns wrong data.
- Outcomes and error handling follow the `get_series` table (§1.3).

### 2.4 Finnhub (`providers/finnhub.py`)

- **Request:** `GET https://finnhub.io/api/v1/calendar/economic?from={start}&to={end}`, with the key sent as the `token` query parameter, as the existing Finnhub requests do. `redact` already masks `token`.
- **Response body:** `{"economicCalendar": [ {"time", "country", "event", "impact", "actual", "estimate", "prev", "unit"} ]}`. **[verify]**
- `time` is parsed as UTC. **[verify]**
- This endpoint requires a paid Finnhub plan. A 401/403 → `PROVIDER_AUTH`, not retried (v0.2 classification).

### 2.5 EODHD (`providers/eodhd.py`)

- **Request:** `GET https://eodhd.com/api/economic-events?from={start}&to={end}&limit=1000&offset={n}&fmt=json&api_token=...`, paged until a page returns fewer than 1000 rows. **[verify]** the page size limit.
- **Field mapping** **[verify]**: `date → datetime_utc` (treated as UTC), `country → country`, `type → event`, `period → period`, `actual → actual`, `estimate → estimate`, `previous → prev`. `impact` and `unit` are `None`.
- A 403 on lower-tier plans → `PROVIDER_AUTH`, not retried.

---

## 3. Real-Time Quotes (`DataType.REALTIME_QUOTE`)

Quotes are never stored and never run through `DownloadRunner`; v0.2.0 already rejects `REALTIME_QUOTE` jobs at config load.

### 3.1 Provider hook

Add to `BaseProvider`:

```python
def get_quotes(self, symbols: list[str]) -> tuple[pd.DataFrame, dict[str, ErrorCode]]:
    raise NotImplementedError
```

Only providers that list `REALTIME_QUOTE` in `supported_data_types` implement it. In v0.3.0 that is EODHD only. Adding it to EODHD's list makes `finance-download providers` show it; the runner never sees it because such jobs are rejected.

### 3.2 EODHD implementation

- **Batching:** batches of `batch_size` symbols, default 15, configurable via `ProviderConfig.extra["realtime_batch_size"]`.
  - Each batch is one call, `GET /real-time/{first}?s={comma-separated rest}&fmt=json`, made through `utils.http.get` with `provider_retry` like the other EODHD requests.
  - Each call takes one token from the EODHD rate limiter (default 20 per minute).
  - 38 symbols take 3 calls at the default size.
  - **[verify]** the maximum batch size EODHD accepts, and whether each symbol counts separately against the daily quota.
- **Symbols:** symbols without an exchange suffix get `.US`, as in v0.2.0's EODHD symbol handling. The returned index uses the symbol as the caller passed it.
- **Response shape:** the response is an object for one symbol and a list for several; both MUST be handled.
- **Field mapping** **[verify]**: `code → symbol` (index), `timestamp` (Unix seconds) `→ timestamp_utc`, `open`, `high`, `low`, `close`, `volume`, `previousClose → previous_close`, `change`, `change_p → change_pct`. The string `"NA"` is `NaN`.
- **Errors:**
  - A requested symbol is reported as `SYMBOL_UNKNOWN` in the error dict when it is missing from the response, or returned with all-`NA` prices and no timestamp.
  - A failed batch reports its error code for every symbol in that batch. Other batches still run.
- **Freshness:** EODHD real-time data is delayed; consumers MUST judge freshness from `timestamp_utc`, not from call time.

### 3.3 `DataClient.get_quotes`

```python
@dataclass(frozen=True)
class QuoteFrame:
    provider: str
    df: pd.DataFrame                    # index "symbol"; columns as in §3.2
    requested_at: datetime              # UTC, from the client's clock
    errors: dict[str, ErrorCode]        # per-symbol failures; empty when all succeeded
```

```python
def get_quotes(self, provider: str, symbols: list[str]) -> QuoteFrame: ...
```

- There is no caching.
- It raises `ValueError` only for a provider that does not support `REALTIME_QUOTE`.
- An unavailable provider (missing key) reports `PROVIDER_AUTH` for every symbol and makes no call.

---

## 4. Example Overnight Manifest and Scheduling

### 4.1 `configs/macro_daily.json`

An example manifest that refreshes a broad set of macro and market datasets once per US trading day. It shows every v0.3 feature working together and doubles as an end-to-end test fixture. Users copy and edit it; nothing in the package depends on its contents.

Job groups and settings:

| Job | Provider / type | Symbols | Settings |
|---|---|---|---|
| `eodhd_indices_fx_vol_yields` | `eodhd` / `eod_prices` | Major equity indices, FX pairs, volatility indices and government bond yields (final list chosen in PR 3, §7) | `rolling_overlap`, `overlap_days: 14`, `lookback_days: 800` |
| `eodhd_crypto` | `eodhd` / `eod_prices` | Major crypto pairs (final list chosen in PR 3) | `rolling_overlap`, `overlap_days: 14`, `lookback_days: 800`, `settle_tz: "UTC"`, `settle_after: "24:00"` (crypto trades around the clock, so it MUST be a separate job) |
| `eodhd_etfs` | `eodhd` / `eod_prices` | `SPY, RSP, IWM, IWD, IWF, XLI, XLU, TLT, IEF, HYG, GLD` (no suffix needed; `.US` is assumed) | `full`, `lookback_days: 800` (propagates `adjusted_close` restatements across the window) |
| `fred_macro_rates_credit_liquidity` | `fred` / `economic` | At least `PAYEMS, PCEPILFE, ICSA, GDPNOW, WRESBAL, WTREGEN` (final list chosen in PR 3) | provider default (`full`) |
| `cftc_cot_weekly` | `cftc` / `positioning` | `gpe5-46if:13874A, gpe5-46if:043602, gpe5-46if:099741, gpe5-46if:097741, 72hh-3qpy:088691, 72hh-3qpy:067651` (all verified live on 2026-12-09) | provider default (`full`) |
| `us_treasury_curve` | `treasury` / `yield_curve` | `yield_curve` | `rolling_overlap` (provider default), `overlap_days: 30` |
| `economic_calendar` (optional; needs a paid Finnhub or EODHD plan) | `finnhub` or `eodhd` / `economic_calendar` | `economic_calendar` | `full`, `lookback_days: 7`, `lookahead_days: 14` |

- FRED works without a key in v0.2.0 (keyless CSV, 30 requests per minute). Setting `FRED_API_KEY` raises the limit to 120 per minute and is recommended for larger series lists.
- The PR MUST NOT be merged with placeholder symbols. A test MUST load the manifest with `load_config` and validate every job against `AppConfig`.

### 4.2 Example schedule (`ops/finance-download.plist`)

An example macOS `launchd` agent. It is documentation, not a requirement; any scheduler that runs `finance-download run` works.

- **The agent:** it runs `<abs path>/.venv/bin/finance-download run --config <abs path>/configs/macro_daily.json`.
  - `ProgramArguments` MUST use absolute paths, because `launchd` does not use the login shell's `PATH`.
  - stdout and stderr are redirected to a log file.
- **API keys:** `run` loads `.env` from the config file's directory (`configs/.env`) and falls back to the working directory. `launchd` starts jobs in `/` unless told otherwise, so the plist MUST either set `WorkingDirectory` to the repository root (where `.env` lives) or the keys MUST live in `configs/.env`. `ops/README.md` MUST say which.
- **Timing rule:** run once after each US session settles. The run MUST start after 17:00 ET (the default `settle_after`, v0.2 §3.3) and, on Fridays, after the 15:30 ET CFTC release. A margin of at least 30 minutes is recommended.
- **Host timezone:** `launchd`'s `StartCalendarInterval` uses the machine's local time. `ops/README.md` MUST give the setting for a few common zones, including the weekday shift when the run falls after local midnight. For example:
  - `America/New_York`: 18:30, Monday to Friday.
  - `Europe/London`: 23:30, Monday to Friday. This is 18:30 or 19:30 ET depending on the DST weeks.
  - `Europe/Athens`: 00:30, Tuesday to Saturday. This is 17:30 or 18:30 ET.
- **DST:** US and EU clocks change on different dates. The example times above stay after 17:00 ET in every week of the year.
- **Crypto:** jobs with `settle_after: "24:00"` UTC keep the previous UTC day and drop the partial current one.
- **Known gap:** in weeks with a US federal holiday, CFTC publishes on the following Monday. The next scheduled run picks it up.
- **Missed runs:** if the Mac is asleep at the scheduled time, `launchd` runs the missed job once on wake. This is acceptable because refreshes are idempotent.
- `ops/README.md` documents install (`launchctl bootstrap gui/$UID <plist>`) and removal.
---

## 5. Release and Distribution

- **Version:** bump `version` in `pyproject.toml` and `__version__` in `__init__.py` to `0.3.0`, regenerate `uv.lock`, and add a `0.3.0` entry to `CHANGELOG.md`. v0.3.0 has no breaking changes; the `adjusted_close` rename is already in the `0.2.0` entry.
- **Exports:** export `DataClient`, `SeriesFrame`, `QuoteFrame`, `DataType`, `RefreshMode` and `ErrorCode` from `finance_downloader/__init__.py`.
- **Documentation:**
  - Add `docs/client.md` (the `DataClient` guide).
  - Document `lookahead_days` in `docs/configuration.md`.
  - Document the calendar and quote endpoints in `docs/providers.md`.
  - Link the new pages from the README.
- **Tag:** tag `v0.3.0` on `main`.
- **Installing from the tag:** downstream projects can pin the release as a git dependency, `finance-downloader @ git+https://github.com/SignalSenseUK/finance-data-download.git@v0.3.0`.

---

## 6. PR Plan

Each PR MUST keep the full suite green (`uv run pytest`; 221 passed and 6 integration tests skipped at v0.2.0) and `uv run ruff check` clean. CI runs Python 3.10, 3.11 and 3.12, so code MUST stay 3.10-compatible. For example, `BaseException.add_note` exists only from 3.11, and `issubclass` rejects aliases such as `Callable[[], datetime]` on 3.10. All tests mock HTTP or replay recorded fixtures, and use an injected clock.

| PR | Scope | Files | Acceptance tests |
|---|---|---|---|
| **1 · DataClient** | §1, §3 | `client.py`, `core/registry.py` (`get_provider_class`), `core/base_provider.py`, `providers/eodhd.py`, `__init__.py`, `docs/client.md` | Dataset resolution (match, no match, ambiguous, explicit subdir); warm cache makes zero HTTP calls; each staleness rule in §1.3, including the holiday case (sync finds nothing, next call within `recheck_interval` uses cache); every row of the outcomes table; `refresh="never"` makes zero HTTP calls, instantiates no provider, and returns `NOT_CACHED` when empty; returned `df` is a copy; a tz-aware stored daily index (Yahoo) is returned tz-naive with the local date kept; concurrent first calls create one provider instance; `snapshot_to` refuses to overwrite, survives a later overwrite of the source Parquet, and `load_snapshot` detects tampering; `get_quotes` batching (38 symbols → 3 calls), single-object response, missing symbol → `SYMBOL_UNKNOWN`, failed batch isolated. |
| **2 · Economic calendar** | §2 | `providers/finnhub.py`, `providers/eodhd.py`, `core/models.py` (`lookahead_days`), `runner.py` (lookahead end, empty calendar fetch), `client.py`, `docs/configuration.md`, `docs/providers.md` | Recorded Finnhub and EODHD fixtures (resolve every **[verify]** item); several events with one timestamp all stored; a rescheduled event removed from the window disappears; rows outside the window kept; future events not dropped by the cutoff; `lookahead_days` sets the provider's end date and is recorded as `fetch_end`; an empty calendar window succeeds and updates `last_checked`; `get_calendar` freshness by window and `max_age`; 403 → `PROVIDER_AUTH` with no retry. |
| **3 · Ops & release** | §4, §5 | `configs/macro_daily.json`, `ops/finance-download.plist`, `ops/README.md`, `pyproject.toml`, `uv.lock`, `__init__.py`, `CHANGELOG.md`, `README.md` | Manifest validates; `plutil -lint` passes on the plist, and the plist uses absolute paths and sets `WorkingDirectory` (or `ops/README.md` documents `configs/.env`); full suite and `ruff check` green; manual end-to-end run of the manifest against real APIs, with results recorded in the PR description. |

Estimated effort: 3 engineering days, assuming the symbol lists and plan decisions in §7 are settled first.

---

## 7. Open Questions (must be answered before the named PR starts)

1. **PR 3:** the final symbol lists for the example manifest: EODHD indices, FX, volatility, yields and crypto, and the FRED series IDs.
2. **PR 2:** whether a paid Finnhub or EODHD calendar plan is approved. If neither is, PR 2 can ship behind fixtures only, or be deferred to v0.3.1.
3. **PR 1:** whether the EODHD plan in use includes real-time quotes, and its batch-size and quota rules.
4. **PR 3:** whether to ship a cron or systemd timer example alongside the `launchd` one.
