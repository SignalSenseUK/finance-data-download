# Changelog

All notable changes to this project are documented in this file. The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and the project follows [Semantic Versioning](https://semver.org/).

## [0.2.0] - 2026-12-10

This release implements Part A of the [v0.2 upgrade specification](docs/upgrade-spec-v0.2.md): refresh modes, atomic storage, classified errors, provider hardening, and two new free providers. `DataClient`, the economic calendar, real-time quotes and scheduling are planned for 0.3.0 ([v0.3 specification](docs/upgrade-spec-v0.3.md)).

### Breaking changes

- **Price column rename: `adj_close` → `adjusted_close`.** Files written by `eodhd`, `yahoo` and `alpha_vantage` now use `adjusted_close`. `DataStorage.read()` renames legacy `adj_close` columns on the fly, so code that reads through the library is unaffected. Scripts that open the Parquet or CSV files directly see the new name after the first 0.2.0 write.

Existing configs keep working without edits, and the default refresh mode for existing jobs stays `incremental`.

### Added

- **Refresh modes** per job (`refresh_mode`): `incremental`, `rolling_overlap` (re-fetches `overlap_days`, default 14, behind the last stored date) and `full` (replaces the fetched window and keeps older rows). Each provider has a default mode, and `lookback_days` sets the first-download window.
- **Settled-bar cutoff** for daily prices and yield curves: today's bar is dropped until `settle_after` (default `17:00`) in `settle_tz` (default `America/New_York`). Controlled by `exclude_partial_today`.
- **Shrink guard:** a `full` refresh that would remove stored rows fails with `REPLACE_GUARD` unless `allow_shrink` is set.
- **Atomic, locked storage:** data and `.meta.json` sidecars are written to temp files and replaced atomically under a per-dataset file lock (new `filelock` dependency). Metadata is `schema_version` 2 with aware UTC timestamps, `last_checked`, `fetch_start`, `fetch_end`, `refresh_mode`, `file_hash` and `package_version`. v1 sidecars are migrated on read.
- **Classified errors:** `ErrorCode` and `ProviderError`. Each failed symbol's `DownloadResult` carries an `error_code`, and `run` / `fetch` print it.
- **Status-aware retries:** 429, 5xx and timeouts are retried (honouring `Retry-After`); 401, 403 and 404 are not.
- **Secret redaction** in logs, exception text and `DownloadResult.error`: registered API keys and `api_token` / `token` / `apikey` query parameters are masked.
- **Provider-level concurrency:** jobs for different providers run in parallel up to `max_workers` (default 4); results keep config order.
- **New provider `cftc`:** CFTC Commitments of Traders positioning (Traders in Financial Futures and Disaggregated reports), with net and `pct_oi` columns and an estimated release date. Optional `CFTC_APP_TOKEN`.
- **New provider `treasury`:** US Treasury daily par yield curve, normalised to tenor columns `m1` … `y30`.
- **New data types:** `positioning` and `yield_curve` (`economic_calendar` and `realtime_quote` are reserved for 0.3.0).
- **CLI:** `fetch --refresh-mode` and `fetch --overlap-days`.
- **`.env` loading:** `run` loads `.env` from the config file's directory or the working directory; `fetch` loads it from the working directory. Variables already set in the environment take precedence.
- **Default API key variables:** providers read their documented variable (for example `EODHD_API_KEY`) when the config omits `api_key_env`. Setting `api_key_env` to `""` disables the key.
- Documentation: [configuration](docs/configuration.md), [providers](docs/providers.md), [storage and errors](docs/storage-and-errors.md), [CLI](docs/cli.md) and [development](docs/development.md) guides.
- GitHub Actions workflow running ruff and pytest on Python 3.10, 3.11 and 3.12.

### Changed

- **FRED** no longer requires an API key. Without `FRED_API_KEY` it uses the keyless CSV endpoint; `.` missing values are dropped in both modes. The `fredapi` dependency was removed.
- **EODHD:** 404 responses map to `SYMBOL_UNKNOWN`; the default rate limit is 20 calls per minute.
- **Alpha Vantage:** HTTP 200 payloads are classified: rate-limit notes → `RATE_LIMITED`, premium-endpoint and API-key messages → `PROVIDER_AUTH`, invalid calls → `SYMBOL_UNKNOWN`.
- `finance-download providers` lists `cftc` and `treasury` and shows FRED as not requiring a key.

### Fixed

- Incremental downloads no longer freeze a partial intraday bar as a settled close, and revised bars (dividend restatements, FRED revisions) are picked up by `rolling_overlap` and `full`.
- Concurrent writers to one dataset no longer lose rows, and readers no longer see torn files.
- Provider discovery no longer skips modules on Python 3.10 when they import a type alias such as `Callable[[], datetime]`.

## [0.1.0]

Initial release.
