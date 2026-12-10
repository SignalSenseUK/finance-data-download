# Storage, Metadata, Errors & Secret Redaction

This document describes the on-disk storage guarantees ([storage.py](../src/finance_downloader/core/storage.py)), metadata sidecar schema ([models.py](../src/finance_downloader/core/models.py)), structured HTTP error handling ([errors.py](../src/finance_downloader/core/errors.py), [http.py](../src/finance_downloader/utils/http.py)), and log redaction ([logging.py](../src/finance_downloader/utils/logging.py)).

---

## 1. Directory Layout & Filenames

```text
{output_dir}/{subdir}/{safe_symbol}_{data_type}.{parquet|csv}
{output_dir}/{subdir}/{safe_symbol}_{data_type}.meta.json
{output_dir}/{subdir}/.{safe_symbol}_{data_type}.lock
```

Symbol names are sanitized by replacing `/`, `\`, `.`, and `:` with `_`:

- `SPY.US` (`eod_prices`) → `SPY_US_eod_prices.parquet`
- `gpe5-46if:13874A` (`positioning`) → `gpe5-46if_13874A_positioning.parquet`
- `yield_curve` (`yield_curve`) → `yield_curve_yield_curve.parquet`

Parquet files are written with Snappy compression via PyArrow; CSV files are always written and read with explicit UTF-8 encoding.

---

## 2. Atomic, Locked Write Protocol

Every mutating method (`upsert`, `replace_range`, `touch_checked`, `write`, `append`) follows a strict durability protocol:

1. **Lock:** Acquire a cross-platform `filelock.FileLock` at `<dir>/.<stem>.lock` (timeout: **120 s**). The lock covers the full read-modify-write cycle, preventing lost updates across concurrent threads or processes. Lock timeout raises `ProviderError(ErrorCode.INTERNAL_ERROR)`.
2. **Filter & Normalize:** Normalize any legacy `adj_close` column to `adjusted_close` (when `adjusted_close` is absent) and apply `exclude_date` (drop rows with `index.date >= exclude_date` on `DatetimeIndex` frames). Empty DataFrames are never written.
3. **Atomic Data Replace:** Write the DataFrame to `<dir>/.<filename>.<uuid4hex>.tmp`, call `flush()` and `os.fsync()`, then publish via `os.replace(tmp, data_path)`.
4. **Hash & Atomic Metadata Replace:** Compute `sha256:<hex>` from the replaced data file, then write `.meta.json` using the same temp-file → `fsync` → `os.replace` sequence. Data is **always** published before metadata so any reader seeing updated metadata sees matching data.
5. **Directory Fsync:** On POSIX systems, `fsync()` the parent directory to persist the directory entry updates.
6. **Cleanup:** On any failure, the temporary file is deleted in an exception handler and the existing dataset remains intact. Stale `.<filename>.*.tmp` files older than **1 hour** are purged on the next write to the same dataset.

### Damaged-File Protection

Before merging existing history in `upsert()`, windowed `replace_range()`, or `count_rows_in_window()`, `DataStorage` reads the stored file strictly (`_read_existing_for_write()`). If the file on disk is corrupt or unreadable, it raises `ProviderError(ErrorCode.INTERNAL_ERROR)` instead of treating the file as empty and silently wiping historical rows. To repair a damaged file intentionally, call `DataStorage.write()` directly or run an unwindowed `full` job with `allow_shrink: true`.

---

## 3. `DataStorage` API

Construct with an optional injectable UTC clock (defaulting to `utils/clock.system_clock`):

```python
from finance_downloader.core.models import StorageFormat
from finance_downloader.core.storage import DataStorage

storage = DataStorage("./data", StorageFormat.PARQUET)
```

| Method | Behavior |
|---|---|
| `read(symbol, data_type, subdir="") -> pd.DataFrame` | Reads data file; renames legacy `adj_close` → `adjusted_close`; returns empty DataFrame if missing or unreadable |
| `read_meta(symbol, data_type, subdir="") -> DownloadMetadata \| None` | Reads and validates `.meta.json` sidecar (migrating v1 naive local timestamps to UTC) |
| `read_consistent(symbol, data_type, subdir="") -> tuple[pd.DataFrame, DownloadMetadata \| None]` | Reads metadata then raw data bytes, verifying SHA-256 against `meta.file_hash`; retries up to 3 times 50 ms apart on mismatch, logging a warning if mismatch persists |
| `upsert(df, symbol, data_type, provider, subdir="", *, exclude_date=None, meta_updates=None) -> Path` | For a `DatetimeIndex`: keeps existing rows, overwrites matching index rows (`keep="last"`), adds new rows, sorts ascending. For any other index (e.g. EODHD fundamentals keyed by `period`): concatenates and drops only rows that are identical in every column, without sorting, so a changed row with an existing index label is kept alongside the old one. No-op if empty |
| `replace_range(df, symbol, data_type, provider, subdir="", *, start=None, end=None, exclude_date=None, meta_updates=None) -> Path` | Clips `df` to inclusive `[start, end]` (open-ended when `None`), removes existing rows in `[start, end]`, keeps rows outside the window, preserves duplicate timestamps inside the window (for multi-event series like calendars), and sorts ascending. With `start=None, end=None`, replaces the whole file |
| `touch_checked(symbol, data_type, provider, subdir="", *, fetch_start=None, fetch_end=None) -> None` | Atomically updates `last_checked`, `fetch_start`, and `fetch_end` in `.meta.json` without touching the data file. Creates nothing if the dataset does not exist |
| `count_rows_in_window(symbol, data_type, subdir="", *, start=None, end=None) -> int` | Counts stored rows inside `[start, end]`, raising `ProviderError(INTERNAL_ERROR)` if the existing file is unreadable |
| `write(...)` / `append(...)` | Backwards-compatible aliases of `replace_range(start=None, end=None)` and `upsert(...)` |
| `exists(...)`, `get_last_data_date(...)`, `list_downloads(subdir="")` | Query helpers |

---

## 4. CSV Timezone & DST Preservation

Parquet embeds IANA timezone names natively in its schema, whereas CSV serializes timestamps only as offset strings (e.g. `2024-03-28 00:00:00+00:00`, `2024-04-02 00:00:00+01:00`).

To support US and non-US timezone-aware datasets (such as `yfinance` for `Europe/London`, `Europe/Berlin`, `Australia/Sydney`, or `America/New_York`) in CSV mode without shifting positive-UTC dates across DST transitions:

- On write, `DataStorage` records the IANA timezone name in `DownloadMetadata.index_tz` (for example `"Europe/London"`).
- On CSV read, `_parse_csv_index()` parses ISO dates/timestamps explicitly (emitting zero pandas warnings on text indexes like `10-K`/`10-Q`):
  - When `index_tz` is recorded, offset timestamps are converted back to `ZoneInfo(index_tz)`, preserving exact local trading dates across DST changes and winter-to-summer upserts.
  - When `index_tz` is absent (e.g. older sidecars), a single shared offset is parsed as that fixed offset and mixed offsets fall back to UTC cleanly on both pandas 2 and pandas 3.
- During `upsert()` and `replace_range()`, `_align_index_tz()` aligns incoming tz-aware frames to the stored timezone before concatenation so pandas never degrades the `DatetimeIndex` to an object index.

---

## 5. Metadata Sidecar Schema (`DownloadMetadata`)

Writers set `schema_version = 2` (`CURRENT_SCHEMA_VERSION`). Sidecars from v0.1 omit `schema_version` and parse as `schema_version = 1`; their naive local `last_downloaded` timestamp is interpreted in the system local timezone (`dt.astimezone()`) and converted to aware UTC.

| Field | Type | Default / Written Value | Description |
|---|---|---|---|
| `schema_version` | `int` | `1` on read if missing; `2` when written | Metadata schema version |
| `provider` | `str` | *(required)* | Provider name |
| `symbol` | `str` | *(required)* | Unsanitized symbol |
| `data_type` | `str` | *(required)* | `DataType` string value |
| `last_downloaded` | `datetime` (UTC) | UTC clock at write | Last data-file write timestamp |
| `last_checked` | `datetime \| None` (UTC) | UTC clock on write / empty fetch | Last successful fetch timestamp |
| `first_data_date` | `date \| None` | Earliest index date | First observation date in file |
| `last_data_date` | `date \| None` | Latest index date | Last observation date in file |
| `row_count` | `int` | `len(df)` | Stored row count |
| `file_hash` | `str` | `"sha256:<hex>"` | SHA-256 digest of the data file |
| `refresh_mode` | `str \| None` | Effective `RefreshMode` | Mode used on the last write |
| `fetch_start` | `date \| None` | Requested start date | Start of last successful fetch window |
| `fetch_end` | `date \| None` | Requested end date | End of last successful fetch window |
| `exclude_date` | `date \| None` | Applied cutoff date | Exclusive cutoff date applied on last write |
| `index_tz` | `str \| None` | IANA zone name or `None` | Index timezone for CSV round-tripping |
| `package_version` | `str \| None` | `finance_downloader.__version__` | Package version that wrote the sidecar |

Example `.meta.json`:

```json
{
  "schema_version": 2,
  "provider": "eodhd",
  "symbol": "SPY.US",
  "data_type": "eod_prices",
  "last_downloaded": "2026-12-09T22:30:05.123456Z",
  "last_checked": "2026-12-09T22:30:05.123456Z",
  "first_data_date": "2024-09-30",
  "last_data_date": "2026-12-09",
  "row_count": 552,
  "file_hash": "sha256:9f86d081884c7d659a2feaa0c55ad015...",
  "refresh_mode": "full",
  "fetch_start": "2024-09-30",
  "fetch_end": null,
  "exclude_date": "2026-12-10",
  "index_tz": null,
  "package_version": "0.2.0"
}
```

---

## 6. Error Classification & Retries

### `ErrorCode` & `ProviderError`

All classified failures raise `ProviderError(code, message, *, status=None, retryable=False, retry_after=None)` with an already-redacted message. `DownloadRunner._download_symbol()` records `error_code` and `error` on `DownloadResult` (converting any unexpected non-`ProviderError` exception into `INTERNAL_ERROR` with `redact(str(e))`).

| `ErrorCode` | Meaning | Retryable? |
|---|---|---|
| `PROVIDER_TIMEOUT` | `requests.Timeout`, `requests.ConnectionError`, `ChunkedEncodingError` | Yes |
| `RATE_LIMITED` | HTTP `429`, or Alpha Vantage HTTP 200 `Note`/`Information` quota limit | Yes |
| `PROVIDER_HTTP` | HTTP `5xx` (retryable), non-401/403/404 `4xx` (non-retryable), or Treasury `404` | `5xx` only |
| `PROVIDER_AUTH` | HTTP `401`/`403`, missing/disabled API key, Alpha Vantage premium endpoint / invalid `apikey` | No |
| `SYMBOL_UNKNOWN` | HTTP `404` on symbol endpoints, FRED 400 unknown series, invalid CFTC/Treasury symbol | No |
| `PARSE_ERROR` | Invalid JSON/CSV, `ContentDecodingError`, missing required fields, malformed/blank dates | No |
| `PROVIDER_EMPTY` | Empty result returned in `full` refresh mode (except `economic_calendar`, where empty windows succeed) | No |
| `REPLACE_GUARD` | `full` refresh refused because fetched rows < 50% of stored rows in window | No |
| `NOT_CACHED` | `DataClient.get_series(..., refresh="never")` found no local data for the provider ([client guide](client.md)) | No |
| `INTERNAL_ERROR` | Lock timeout, unreadable existing dataset file, or any unexpected exception | No |

### HTTP Helper (`utils/http.py`)

- `http.get(session, url, *, params=None, headers=None, timeout=30, not_found=ErrorCode.SYMBOL_UNKNOWN)` classifies network errors and HTTP status codes per the table above and raises `ProviderError(...) from None` so the raw `requests` exception (whose message and traceback may contain unredacted URLs) is never chained.
- `provider_retry` is a `tenacity` decorator with **3 attempts**, exponential backoff **1–10 s**, retrying **only** when `isinstance(exc, ProviderError) and exc.retryable`.
- On HTTP `429`, `Retry-After` (numeric seconds or HTTP-date; non-finite values like `nan`/`inf` are ignored) is honoured and capped at **60 s** in the wait strategy (`MAX_RETRY_AFTER_SECONDS = 60.0`).

---

## 7. Secret Redaction & Safe Logging

Secrets are protected at three layers:

1. **Secret registration (`utils/http.py`):**
   - `BaseProvider.__init__` automatically calls `register_secret(api_key)` whenever a key is loaded (including `CFTC_APP_TOKEN`).
   - Registered values are stripped of surrounding whitespace; values shorter than `MIN_SECRET_LENGTH = 8` are ignored so short placeholders cannot corrupt ordinary text.
2. **String & URL redaction (`redact`, `redact_url`):**
   - Replaces every registered secret (longest first) with `***`.
   - Masks values of `api_token`, `token`, `apikey`, `api_key`, and `key` query parameters (and standalone `api_token=`/`token=`/`apikey=`/`api_key=` tokens) with `***`, even if the secret was never registered.
3. **Loguru patcher (`utils/logging.py`):**
   - `setup_logging()` installs `_redact_record` as a global loguru patcher redacting:
     - `record["message"]`
     - String values in `record["extra"]`
     - Attached exceptions, their `__cause__` / `__context__` chains, and `__notes__` (via redacted stand-in copies, never mutating the original exception)
   - Both stderr and rotating file sinks are configured with `diagnose=False` so loguru never dumps local variable values (such as request `params` dicts holding API keys) into tracebacks.
