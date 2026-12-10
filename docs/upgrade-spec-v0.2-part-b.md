# Upgrade Specification: `finance-downloader` v0.3.0 — Part B (DataClient, Calendar, Quotes, Ops)

**Target version:** `0.3.0` (Part A was released on its own as `0.2.0` on 2026-12-10, so Part B ships as the next minor version)
**Revised:** 2026-12-08
**Depends on:** [Part A](upgrade-spec-v0.2.md). PR 1 (core and storage) MUST be merged before Part B work starts. Part B uses Part A's `DataStorage.read_consistent`, `replace_range`, `touch_checked`, `ProviderError`, `ErrorCode`, the runner's injectable clock, and the metadata fields `last_checked`, `fetch_start` and `fetch_end`.

Words in capitals (MUST, MUST NOT, SHOULD) are normative. Items marked **[verify]** depend on provider behaviour that could not be checked without a paid key; they MUST be confirmed when test fixtures are recorded, and the spec updated if they differ.

---

## 1. `DataClient` (`src/finance_downloader/client.py`)

Downstream consumers (`market-briefing`, research notebooks) MUST use `DataClient` instead of reading Parquet paths directly.

### 1.1 Construction and dataset resolution

```python
class DataClient:
    def __init__(self, config: AppConfig, *, clock: Callable[[], datetime] | None = None) -> None: ...

    @classmethod
    def from_config(cls, path: str | Path) -> "DataClient": ...
```

- The client builds its **own** `ProviderRegistry` instance (not the module-level `registry` singleton, which caches the first config it sees), discovers providers, and initializes them from `config.providers`.
- **Dataset resolution:** callers name a dataset by `(provider, symbol, data_type)`. The client looks for a job in `config.jobs` with that provider and data type whose `symbols` contains the symbol, and uses that job's `output_subdir` and refresh settings (`refresh_mode`, `overlap_days`, `lookback_days`, `start_date`, settle fields). This removes the need for callers to know directory layouts.
  - No matching job: use subdir `""` and `DownloadJob` defaults.
  - More than one matching job: raise `ValueError` (the config is ambiguous).
  - An explicit `subdir=` argument overrides resolution.
- Unknown provider, or a provider that does not support the data type: raise `ValueError`. These are programming errors, not data errors.
- The client is safe to use from several threads. Writes are serialized per dataset by Part A's storage lock, which also makes it safe to use while the overnight CLI run is in progress.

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
    source_file_hash: str | None    # "sha256:..." of the file the slice was read from
    from_cache: bool                # True if no successful network sync happened in this call
    error_code: ErrorCode | None = None
    error: str | None = None        # already redacted
```

- **Index rules:** for daily and weekly series the index is a tz-naive `DatetimeIndex` named `date`, sorted ascending, where each value is the observation date (trading date, report date, or FRED period start). For the economic calendar the index is a tz-aware UTC `DatetimeIndex` named `datetime_utc` (§2).
- `df` MUST be a copy, so mutating it never affects other frames or the cache.
- The previous draft's `CalendarFrame` is dropped; the calendar uses `SeriesFrame` with `data_type=ECONOMIC_CALENDAR`.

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
    exclude_date: date | None = None,            # None = runner's computed cutoff (Part A §3.3)
) -> SeriesFrame: ...
```

`start` and `end` are inclusive and only slice the returned frame. They never change what is fetched or stored; the fetch window comes from the resolved job and refresh mode (Part A §3.2).

**Staleness (`refresh="if_stale"`).** Let `meta` be the dataset's metadata and `now = clock()`.

1. No local data → stale.
2. `end` is set and `meta.last_data_date >= end` → fresh. The request is entirely historical and already covered.
3. `stale_before` is set: stale if `meta.last_data_date < stale_before` **and** `meta.last_checked` is older than `now - recheck_interval`. The second condition stops a loop on holidays and for series that publish with a lag: once a sync has run and found nothing newer, the cache is used until `recheck_interval` passes.
4. Otherwise (no `stale_before`): stale if `meta.last_checked` (or `last_downloaded` for v1 metadata) is older than `now - max_age`.

Callers with a business-calendar notion of "the last settled date" (for example `market-briefing`'s `settled_cutoff`) pass it as `stale_before`. Callers without one rely on `max_age`. This replaces the draft rule `last_data_date >= (stale_before or end)`, which could never be satisfied for weekly or monthly series.

**Sync.** When a sync is needed, the client builds a single-symbol `DownloadJob` from the resolved job plus any `refresh_mode`, `overlap_days` and `exclude_date` overrides, and runs it through `DownloadRunner.run_job`. It then reads the dataset with `read_consistent` and slices it.

**Outcomes:**

| Situation | `df` | `from_cache` | `error_code` |
|---|---|---|---|
| Fresh cache | cached slice | `True` | `None` |
| Sync succeeded | new slice | `False` | `None` |
| Sync failed, local data exists | cached slice | `True` | from the failed `DownloadResult` |
| Sync failed, no local data | empty | `True` | from the failed `DownloadResult` |
| `refresh="never"`, local data exists | cached slice | `True` | `None` |
| `refresh="never"`, no local data | empty | `True` | `NOT_CACHED` |

- `refresh="never"` MUST make no network calls and MUST NOT construct provider HTTP sessions (supports fully offline use).
- `refresh="always"` syncs unconditionally, then behaves as in the table.
- `get_series` MUST NOT raise for provider or data errors; they are reported through `error_code` and `error`. It raises only for the programming errors in §1.1.

### 1.4 `snapshot_to` and `load_snapshot`

```python
def snapshot_to(self, frame: SeriesFrame, target_dir: str | Path, key: str) -> tuple[Path, Path]: ...
def load_snapshot(self, target_dir: str | Path, key: str) -> SeriesFrame: ...
```

- `key` MUST match `^[A-Za-z0-9._-]+$`; otherwise `ValueError`.
- `snapshot_to` writes `frame.df` (the in-memory slice, not the source file) to `<target_dir>/<key>.parquet`, always in Parquet regardless of `storage_format`, plus `<key>.meta.json`:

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

- **Immutability:** if either target file already exists, raise `FileExistsError`. Each file is written to a temp file, fsynced, then published with `os.link(tmp, target)` followed by removing the temp file. `os.link` fails if the target exists, which makes "create if absent" atomic. If the metadata link fails after the Parquet link succeeded, remove the Parquet file and re-raise.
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

- Calendars are stored with `RefreshMode.FULL` over a bounded window, using Part A's `replace_range(start, end)`. Every stored row inside the fetched window is replaced by the fetched rows; rows outside the window are kept. This handles rescheduled and cancelled events and late `actual` values without relying on a unique key. `event_id` is for consumers and for dropping exact duplicates within one fetch.
- For `replace_range` on this dataset, `start` is `start 00:00 UTC` and `end` is `end 23:59:59.999999 UTC`.
- The settled-bar cutoff does not apply (`ECONOMIC_CALENDAR` is not in `SETTLED_DAILY_TYPES`), so future events are kept.
- The shrink guard applies as in Part A.
- `default_refresh_mode(ECONOMIC_CALENDAR)` returns `FULL` for both providers.

### 2.2 Relative windows in config

Add one field to `DownloadJob` (additive to Part A): `lookahead_days: int | None = None`. When `end_date` is unset and `lookahead_days` is set, the fetch window ends at `today + lookahead_days` (today in `settle_tz`). Together with Part A's `lookback_days`, a job can express `[today - 7d, today + 14d]`.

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

- **Fresh** when `meta.fetch_start <= start`, `meta.fetch_end >= end`, and `meta.last_checked` is within `max_age`. Otherwise a sync fetches exactly `[start, end]`.
- Outcomes and error handling follow the `get_series` table (§1.3).

### 2.4 Finnhub (`providers/finnhub.py`)

- `GET https://finnhub.io/api/v1/calendar/economic?from={start}&to={end}&token=...`. Response body: `{"economicCalendar": [ {"time", "country", "event", "impact", "actual", "estimate", "prev", "unit"} ]}`. **[verify]**
- `time` is parsed as UTC. **[verify]**
- This endpoint requires a paid Finnhub plan. A 401/403 → `PROVIDER_AUTH`, not retried (Part A classification).

### 2.5 EODHD (`providers/eodhd.py`)

- `GET https://eodhd.com/api/economic-events?from={start}&to={end}&limit=1000&offset={n}&fmt=json&api_token=...`, paged until a page returns fewer than 1000 rows. **[verify]** page size limit.
- Field mapping **[verify]**: `date → datetime_utc` (treated as UTC), `country → country`, `type → event`, `period → period`, `actual → actual`, `estimate → estimate`, `previous → prev`. `impact` and `unit` are `None`.
- A 403 on lower-tier plans → `PROVIDER_AUTH`, not retried.

---

## 3. Real-Time Quotes (`DataType.REALTIME_QUOTE`)

Quotes are never stored and never run through `DownloadRunner` (Part A rejects `REALTIME_QUOTE` jobs at config load).

### 3.1 Provider hook

Add to `BaseProvider`:

```python
def get_quotes(self, symbols: list[str]) -> tuple[pd.DataFrame, dict[str, ErrorCode]]:
    raise NotImplementedError
```

Only providers that list `REALTIME_QUOTE` in `supported_data_types` implement it. In v0.3.0 that is EODHD only.

### 3.2 EODHD implementation

- Batches of `batch_size` symbols (default 15, configurable via `ProviderConfig.extra["realtime_batch_size"]`). Each batch is one call: `GET /real-time/{first}?s={comma-separated rest}&fmt=json`. 38 symbols take 3 calls at the default size. **[verify]** the maximum batch size EODHD accepts, and whether each symbol counts separately against the daily quota.
- The response is an object for one symbol and a list for several; both MUST be handled.
- Field mapping **[verify]**: `code → symbol` (index), `timestamp` (Unix seconds) `→ timestamp_utc`, `open`, `high`, `low`, `close`, `volume`, `previousClose → previous_close`, `change`, `change_p → change_pct`. The string `"NA"` is `NaN`.
- A requested symbol missing from the response, or returned with all-`NA` prices and no timestamp, is reported as `SYMBOL_UNKNOWN` in the error dict. A failed batch reports its error code for every symbol in that batch; other batches still run.
- EODHD real-time data is delayed; consumers MUST judge freshness from `timestamp_utc`, not from call time.

### 3.3 `DataClient.get_quotes`

```python
@dataclass(frozen=True)
class QuoteFrame:
    provider: str
    df: pd.DataFrame                    # index "symbol"; columns as in §3.2
    requested_at: datetime              # UTC
    errors: dict[str, ErrorCode]        # per-symbol failures; empty when all succeeded

def get_quotes(self, provider: str, symbols: list[str]) -> QuoteFrame: ...
```

No caching. Raises `ValueError` only for a provider that does not support `REALTIME_QUOTE`.

---

## 4. Overnight Manifest and Scheduling

### 4.1 `configs/macro_briefing.json`

Job groups and settings:

| Job | Provider / type | Symbols | Settings |
|---|---|---|---|
| `eodhd_indices_fx_vol_yields_crypto` | `eodhd` / `eod_prices` | 27 symbols **(list required from `market-briefing`)** | `rolling_overlap`, `overlap_days: 14`, `lookback_days: 800`. Crypto symbols MUST go in a separate job with `settle_tz: "UTC"`, `settle_after: "24:00"` |
| `eodhd_etfs` | `eodhd` / `eod_prices` | `SPY, RSP, IWM, IWD, IWF, XLI, XLU, TLT, IEF, HYG, GLD` | `full`, `lookback_days: 800` (propagates `adjusted_close` restatements across the window) |
| `fred_macro_rates_credit_liquidity` | `fred` / `economic` | 18 series **(list required)**; includes at least `PAYEMS, PCEPILFE, ICSA, GDPNOW, WRESBAL, WTREGEN` | provider default (`full`) |
| `cftc_cot_weekly` | `cftc` / `positioning` | `gpe5-46if:13874A, gpe5-46if:043602, gpe5-46if:099741, gpe5-46if:097741, 72hh-3qpy:088691, 72hh-3qpy:067651` | provider default (`full`) |
| `us_treasury_curve` | `treasury` / `yield_curve` | `yield_curve` | `rolling_overlap`, `overlap_days: 30` |
| `economic_calendar` (optional; only when a paid feed is approved) | `finnhub` or `eodhd` / `economic_calendar` | `economic_calendar` | `full`, `lookback_days: 7`, `lookahead_days: 14` |

The PR MUST NOT be merged with placeholder symbols. A test MUST load the manifest and validate every job against `AppConfig`.

### 4.2 Schedule (`ops/com.signalsense.finance-download.plist`)

- `launchd` agent that runs `finance-download run --config <abs path>/configs/macro_briefing.json`, with stdout and stderr redirected to a log file.
- `StartCalendarInterval` is an array of five dictionaries, `Weekday` 2 through 6 (Tuesday to Saturday; `launchd` uses 0 or 7 for Sunday), each with `Hour 0`, `Minute 30`. `launchd` uses the machine's local time; the host MUST be set to an EET/EEST zone (for example `Europe/Athens`), and the README MUST say so.
- Why Tuesday to Saturday: each run picks up the previous US session. The Saturday run captures Friday's close and Friday's CFTC release before the Monday 06:40 briefing.
- DST check: 00:30 EET/EEST is 17:30 ET in standard and summer time, and 18:30 ET during the weeks when US and EU DST dates differ. All are after the 17:00 ET settle time (Part A §3.3) and after the 15:30 ET CFTC release.
- Known gap: in weeks with a US federal holiday, CFTC releases on the following Monday, so the Monday briefing shows the prior week's positioning. The Tuesday run picks it up.
- If the Mac is asleep at 00:30, `launchd` runs the missed job once on wake. This is acceptable because refreshes are idempotent.
- `ops/README.md` documents install (`launchctl bootstrap gui/$UID <plist>`) and removal.

---

## 5. Release and Distribution

- Bump `version` in `pyproject.toml` and `__version__` in `__init__.py` to `0.3.0`, regenerate `uv.lock`, and add a `0.3.0` entry to `CHANGELOG.md`. (The `adjusted_close` change from Part A §1.1 is already in the `0.2.0` entry.)
- Export `DataClient`, `SeriesFrame`, `QuoteFrame`, `DataType`, `RefreshMode` and `ErrorCode` from `finance_downloader/__init__.py`.
- Tag `v0.3.0` on `main`.
- `market-briefing` consumes the tag as a git dependency, `finance-downloader @ git+ssh://git@github.com/SignalSenseUK/finance-data-download.git@v0.3.0`. Changing `market-briefing` is a separate PR in that repository and is not part of this repository's release.

---

## 6. PR Plan (Part B)

All tests mock HTTP or replay recorded fixtures, and use an injected clock.

| PR | Scope | Files | Acceptance tests |
|---|---|---|---|
| **4 · DataClient** | §1, §3 | `client.py`, `core/base_provider.py`, `providers/eodhd.py`, `__init__.py` | Dataset resolution (match, no match, ambiguous, explicit subdir); warm cache makes zero HTTP calls; each staleness rule in §1.3 including the holiday case (sync finds nothing, next call within `recheck_interval` uses cache); every row of the outcomes table; `refresh="never"` makes zero HTTP calls and returns `NOT_CACHED` when empty; returned `df` is a copy; `snapshot_to` refuses to overwrite, survives a later overwrite of the source Parquet, and `load_snapshot` detects tampering; `get_quotes` batching (38 symbols → 3 calls), single-object response, missing symbol → `SYMBOL_UNKNOWN`, failed batch isolated. |
| **5 · Economic calendar** | §2 | `providers/finnhub.py`, `providers/eodhd.py`, `core/models.py` (`lookahead_days`), `client.py` | Recorded Finnhub and EODHD fixtures (resolve every **[verify]** item); several events with one timestamp all stored; a rescheduled event removed from the window disappears; rows outside the window kept; future events not dropped by the cutoff; `get_calendar` freshness by window and `max_age`; 403 → `PROVIDER_AUTH` with no retry. |
| **6 · Ops & release** | §4, §5 | `configs/macro_briefing.json`, `ops/com.signalsense.finance-download.plist`, `ops/README.md`, `pyproject.toml`, `uv.lock`, `__init__.py`, `CHANGELOG.md`, `README.md` | Manifest validates; `plutil -lint` passes on the plist; full suite and `ruff check` green; manual end-to-end run of the manifest against real APIs with results recorded in the PR description. |

Estimated effort for Part B: 3 engineering days, assuming the symbol lists and plan decisions in §7 are settled first.

---

## 7. Open Questions (must be answered before the named PR starts)

1. **PR 6:** the 27 EODHD index/FX/vol/yield/crypto symbols and the 18 FRED series IDs, from the `market-briefing` owner.
2. **PR 5:** whether a paid Finnhub or EODHD calendar plan is approved. If neither is, PR 5 can ship behind fixtures only, or be deferred to v0.3.1.
3. **PR 4:** whether the EODHD plan in use includes real-time quotes, and its batch-size and quota rules.
4. **PR 6:** confirmation that the scheduling host is a Mac set to an EET/EEST zone, and that a git-tag dependency is acceptable for `market-briefing`.
