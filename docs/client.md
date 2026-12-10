# Python `DataClient` Guide

`DataClient` ([client.py](../src/finance_downloader/client.py)) is the typed Python read, sync, snapshot, and quote facade for applications and research notebooks. It removes the need to know Parquet/CSV directory layouts or open stored files directly.

```python
from datetime import date, timedelta

from finance_downloader import DataClient, DataType

client = DataClient.from_config("configs/example_config.json")
frame = client.get_series(
    "yahoo",
    "AAPL",
    DataType.EOD_PRICES,
    start=date(2024, 1, 1),
)
print(frame.df.tail())
print(frame.from_cache, frame.last_data_date, frame.source_file_hash)
```

---

## 1. Construction & Thread Safety

```python
# From a JSON config file (loads .env via load_config)
client = DataClient.from_config("configs/example_config.json")

# From an in-memory AppConfig (does not load .env)
client = DataClient(config, clock=my_utc_clock)
```

- **Isolated registry:** Each `DataClient` creates its own `ProviderRegistry` and calls `discover_providers()`. It never uses the module-level `registry` singleton.
- **Lazy providers:** Providers are **not** instantiated at construction time (avoiding unnecessary `requests.Session` creation). Provider names and supported `DataType`s are validated on the class via `ProviderRegistry.get_provider_class()`. An instance is created lazily under a client-level lock only on the first network sync or quote request for that provider.
- **Thread & process safety:** Per-dataset in-process locks, keyed by the resolved storage path (`{subdir}/{sanitized_symbol}_{data_type}`, compared ignoring case, so `AAPL.US`, `AAPL_US` and `aapl.us` share a lock), deduplicate concurrent syncs for the same stale dataset across threads, while `DataStorage`'s cross-process `FileLock` serializes writes against background CLI runs.
- **Provider creation failures:** If a provider's constructor raises (for example an invalid `extra["realtime_batch_size"]` for EODHD), `get_series` returns a frame with `ErrorCode.INTERNAL_ERROR` (and any cached data) and `get_quotes` reports `INTERNAL_ERROR` for every symbol; neither raises.

---

## 2. Dataset Resolution

When you call `get_series(provider, symbol, data_type, ...)`:

1. `DataClient` searches `config.jobs` for jobs matching `(provider, data_type)` whose `symbols` contain `symbol`.
2. **One match:** Uses that job's `output_subdir` and refresh settings (`refresh_mode`, `overlap_days`, `lookback_days`, `start_date`, `end_date`, settle fields, `allow_shrink`, `extra`).
3. **No match:** Uses `subdir=""` and `DownloadJob` defaults.
4. **Multiple matches:** Raises `ValueError` (ambiguous config) unless you pass an explicit `subdir=...`.
5. **Explicit `subdir=`:** Always sets the subdir. Only a matching job whose `output_subdir` equals it lends its refresh settings; with no such job, `DownloadJob` defaults apply; with several, `ValueError`.
6. **Dataset ownership:** If the stored metadata at the resolved path names a different provider or a different symbol (symbol sanitization maps `AAPL.US` and `AAPL_US` to the same file; symbols are compared ignoring case because case-insensitive filesystems map `aapl` and `AAPL` to one file), that data is never returned or overwritten: `refresh="never"` returns `NOT_CACHED`, and a sync is refused with `ErrorCode.INTERNAL_ERROR`. Pass a different `subdir=` to keep the datasets apart.
7. **Programming errors:** Unknown provider name, unsupported `DataType`, `DataType.REALTIME_QUOTE` in `get_series`, an invalid `refresh` value, or an invalid `overlap_days`/`refresh_mode` override raise `ValueError`. Date arguments of the wrong type raise `TypeError`; `pd.NaT` raises `ValueError`.

---

## 3. Reading & Syncing Series (`get_series`)

```python
frame = client.get_series(
    provider="eodhd",
    symbol="SPY.US",
    data_type=DataType.EOD_PRICES,
    start=date(2024, 1, 1),
    end=date(2024, 12, 31),
    subdir=None,
    refresh="if_stale",             # "if_stale" | "never" | "always"
    refresh_mode=None,              # optional RefreshMode override
    overlap_days=None,              # optional int override
    stale_before=None,              # optional business-calendar settled date
    max_age=timedelta(hours=24),
    recheck_interval=timedelta(hours=6),
    exclude_date=None,              # optional explicit cutoff override
)
```

- `start` and `end` are **inclusive** and only slice the returned `frame.df`; they never change what is fetched or stored.
- `start`, `end`, `stale_before` and `exclude_date` accept `date`, `datetime` or `pd.Timestamp`; datetimes are reduced to their date (`.date()`, no timezone conversion).
- `frame.df` is always a **private copy**—mutating it never affects the cache or other frames.
- **Index guarantees (`SeriesFrame`):**
  - Daily and weekly series (every `DatetimeIndex` type except `ECONOMIC_CALENDAR`) are returned with a **tz-naive** `DatetimeIndex` named `"date"`, sorted ascending. Timezone-aware stored indexes (such as `yfinance` exchange timezones) drop their timezone via `tz_localize(None)` so local trading dates are preserved.
  - Economic calendar datasets (`DataType.ECONOMIC_CALENDAR`) are returned with a **tz-aware UTC** `DatetimeIndex` named `"datetime_utc"` (non-unique, sorted ascending).
  - Non-`DatetimeIndex` datasets (such as period-indexed `fundamentals` or `filings`) are returned as stored and not sliced by `start`/`end`.

### Staleness Rules (`refresh="if_stale"`)

Let `now = clock()` (UTC) and `checked = meta.last_checked or meta.last_downloaded`:

1. No local data → **stale** (sync).
2. `end` is set and `meta.last_data_date >= end` → **fresh** (historical window already covered).
3. `stale_before` is set → **stale** only if `meta.last_data_date < stale_before` **and** `checked < now - recheck_interval`. Once a holiday/lag sync runs and finds no new rows, `last_checked` is updated so subsequent calls use cache until `recheck_interval` elapses.
4. Otherwise (no `stale_before`) → **stale** if `checked < now - max_age`.

### Outcomes

`get_series()` never raises on provider or network errors; they are returned via `frame.error_code` and redacted `frame.error`.

| Situation | `frame.df` | `frame.from_cache` | `frame.error_code` |
|---|---|---|---|
| Fresh cache | Cached slice | `True` | `None` |
| Sync succeeded (including 0 new rows) | Updated slice | `False` | `None` |
| Sync failed, local data exists | Cached slice | `True` | Failed `ErrorCode` |
| Sync failed, no local data | Empty | `True` | Failed `ErrorCode` |
| `refresh="never"`, local data exists | Cached slice | `True` | `None` |
| `refresh="never"`, no local data (or metadata without data rows) | Empty | `True` | `ErrorCode.NOT_CACHED` |

`refresh="never"` makes zero network calls and instantiates no providers, supporting fully offline execution.

---

## 4. Immutable Snapshots (`snapshot_to` & `load_snapshot`)

Use snapshots to freeze the exact in-memory slice consumed by a report or model run so later cache refreshes cannot alter historical inputs:

```python
parquet_path, meta_path = client.snapshot_to(frame, "./snapshots/2026-12-10", "spy_eod")
restored = client.load_snapshot("./snapshots/2026-12-10", "spy_eod")
```

- `key` must consist entirely of `[A-Za-z0-9._-]` characters (excluding `.` and `..`); otherwise `ValueError`.
- Always writes `<key>.parquet` (Parquet regardless of `config.storage_format`) plus `<key>.meta.json` containing `snapshot_file_hash`, `source_file_hash`, `slice_start`, `slice_end`, `row_count`, `created_at` (UTC), and `package_version`.
- **Atomic immutability:** Writes temp files, calls `fsync`, and publishes with `os.link()`. If either target file already exists, raises `FileExistsError` without overwriting.
- **Tamper detection:** `load_snapshot()` recomputes SHA-256 of `<key>.parquet` against `snapshot_file_hash` and raises `ValueError` on mismatch. Returned frames have `from_cache=True`.

---

## 5. Real-Time Quotes (`get_quotes`)

Fetch uncached real-time (or delayed) quotes from providers that support `DataType.REALTIME_QUOTE` (currently `eodhd`):

```python
quotes = client.get_quotes("eodhd", ["SPY", "TLT", "GLD.US"])
print(quotes.df)            # index="symbol"; columns: timestamp_utc, open, high, low, close, volume, previous_close, change, change_pct
print(quotes.requested_at)  # UTC datetime from client clock
print(quotes.errors)        # dict[str, ErrorCode] for any failed/unknown symbols
```

- **Batching (EODHD):** Splits requests into batches of `realtime_batch_size` (default `15`, configurable via `ProviderConfig.extra["realtime_batch_size"]`, which must be a positive integer) using `GET /real-time/{first}?s={rest}&fmt=json`.
- **Duplicate symbols:** Symbols that map to the same EODHD code (`SPY`, `SPY.US`, `spy`) are requested once; each distinct requested symbol gets one row.
- **Timestamps:** `timestamp_utc` is parsed from Unix seconds. Missing, non-numeric, non-positive or out-of-range values (including millisecond timestamps) become `NaT`.
- **Failure isolation:** Missing or all-`NA` symbols with no timestamp are reported as `ErrorCode.SYMBOL_UNKNOWN` in `quotes.errors`. A failed batch records its `ErrorCode` for every symbol in that batch while other batches continue.
- **Unexpected errors:** A batch that fails with a non-`ProviderError` exception logs a redacted warning and reports `INTERNAL_ERROR` for its symbols.
- **Missing API key:** If the provider is unavailable, returns an empty DataFrame with `ErrorCode.PROVIDER_AUTH` for every requested symbol and makes no HTTP calls.
- **Unsupported provider:** Raises `ValueError`.
- **Freshness:** EODHD quotes are delayed; judge quote freshness from `df["timestamp_utc"]`, not `quotes.requested_at`.

---

## 6. Economic Calendar (`get_calendar`)

Fetch and cache macro economic calendar events from providers supporting `DataType.ECONOMIC_CALENDAR` (`finnhub` and `eodhd`), stored under the canonical symbol `"economic_calendar"`:

```python
cal = client.get_calendar(
    "eodhd",
    start=date(2025, 1, 10),
    end=date(2025, 1, 17),
    countries=["US", "GB"],          # filters the returned slice only
    refresh="if_stale",              # "if_stale" | "never" | "always"
    max_age=timedelta(hours=6),
    subdir=None,                     # optional subdir override (e.g. to separate finnhub and eodhd)
)
print(cal.df)  # UTC DatetimeIndex "datetime_utc"; columns: event_id, country, event, impact, period, actual, estimate, prev, unit
```

- **Freshness (`refresh="if_stale"`):** Fresh only when local data exists, `meta.fetch_start <= start`, `meta.fetch_end >= end`, and `checked >= now - max_age`. Missing `fetch_start` or `fetch_end` is treated as stale. Otherwise syncs the exact window `[start, end]` in `RefreshMode.FULL` (replacing rows inside `[start, end]` while preserving rows outside it).
- **Country filtering:** `countries` is case-insensitive and filters only the returned `cal.df` copy; all countries returned by the provider remain stored on disk.
- **Empty windows:** An empty calendar window (for example a weekend) succeeds rather than failing with `PROVIDER_EMPTY` and updates `last_checked`/`fetch_start`/`fetch_end` when local data exists.
- **Outcomes & ownership:** Follows the same outcomes table, offline `refresh="never"` (`NOT_CACHED`), error isolation (e.g. HTTP `403` → `PROVIDER_AUTH`), and dataset ownership rules as `get_series()`. Pass a distinct `subdir=` if caching calendars from both `finnhub` and `eodhd` in the same `output_dir`.
