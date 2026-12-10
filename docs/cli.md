# CLI Reference

The `finance-download` command-line tool ([cli.py](../src/finance_downloader/cli.py)) can also be invoked as `python -m finance_downloader`.

```bash
finance-download --version
finance-download --help
```

## Exit Codes

- `0` — All jobs/symbols succeeded (or informational command completed).
- `1` — One or more symbols failed. Each failed symbol is printed with its classified `ErrorCode` and redacted error message.
- `1` with a Python traceback — the run could not start: the config file is missing (`FileNotFoundError`) or invalid (`ValueError`), or `fetch --data-type` names an unknown data type (`ValueError`). No per-symbol `FAILED` lines are printed in this case.
- `2` — Invalid command-line usage (unknown flag, missing required argument such as `run` without `--config`, or an invalid `--format` / `--refresh-mode` choice), reported by `argparse`.

---

## Subcommands

### `run` — Execute Jobs from a Config File

```bash
finance-download run --config <path>
```

| Flag | Short | Required | Description |
|---|---|---|---|
| `--config` | `-c` | Yes | Path to JSON configuration file (`AppConfig`) |

- Loads `.env` from the config directory or current working directory.
- Configures loguru with secret redaction and `diagnose=False` using `config.log_level` and `config.log_file`.
- Executes provider groups concurrently up to `config.max_workers` and prints per-symbol failures on error:

```text
  FAILED [us_equities] BADSYM (SYMBOL_UNKNOWN): HTTP 404 not found for https://eodhd.com/api/eod/BADSYM.US?api_token=***&fmt=json
Completed with errors: 4 succeeded, 1 failed
```

---

### `fetch` — Ad-Hoc Download for a Single Provider

```bash
finance-download fetch \
  --provider <name> \
  --symbols <sym1> [sym2 ...] \
  --data-type <type> \
  [--start-date YYYY-MM-DD] \
  [--end-date YYYY-MM-DD] \
  [--output-dir ./data] \
  [--subdir ""] \
  [--format parquet|csv] \
  [--refresh-mode incremental|rolling_overlap|full] \
  [--overlap-days N] \
  [--log-level INFO]
```

| Flag | Short | Default | Description |
|---|---|---|---|
| `--provider` | `-p` | *(required)* | Provider name (e.g. `yahoo`, `fred`, `eodhd`, `cftc`, `treasury`) |
| `--symbols` | `-s` | *(required)* | One or more symbols to fetch |
| `--data-type` | `-t` | *(required)* | Data type (e.g. `eod_prices`, `economic`, `positioning`, `yield_curve`) |
| `--start-date` | — | `None` | Start date (`YYYY-MM-DD`) |
| `--end-date` | — | `None` | End date (`YYYY-MM-DD`) |
| `--output-dir` | `-o` | `./data` | Base output directory |
| `--subdir` | — | `""` | Subdirectory under `--output-dir` |
| `--format` | — | `parquet` | Output format: `parquet` or `csv` |
| `--refresh-mode` | — | Provider default | Override refresh mode: `incremental`, `rolling_overlap`, or `full` |
| `--overlap-days` | — | `DownloadJob` default (`14`) | Calendar days to overlap behind `last_data_date` in `rolling_overlap` mode |
| `--log-level` | — | `INFO` | Console log level |

`fetch` loads `.env` from the current working directory (variables already set in the environment win), then each provider reads its key from its `default_api_key_env` (e.g. `EODHD_API_KEY`, `FRED_API_KEY`, `CFTC_APP_TOKEN`).

#### Examples

```bash
# Yahoo Finance daily prices (emits adjusted_close)
finance-download fetch -p yahoo -s AAPL MSFT -t eod_prices --start-date 2020-01-01

# EODHD rolling 14-day overlap to capture gold/FX revisions
finance-download fetch -p eodhd -s SPY.US GLD.US -t eod_prices \
  --refresh-mode rolling_overlap --overlap-days 14 --subdir equities/etfs

# FRED macro series (works keyless via CSV, or keyed via JSON if FRED_API_KEY is exported)
finance-download fetch -p fred -s PAYEMS PCEPILFE ICSA DGS10 -t economic --subdir macro/fred

# CFTC Commitments of Traders (TFF S&P 500 + Disaggregated Gold)
finance-download fetch -p cftc -s gpe5-46if:13874A 72hh-3qpy:088691 -t positioning --subdir macro/cftc

# US Treasury daily par yield curve with 30-day overlap
finance-download fetch -p treasury -s yield_curve -t yield_curve \
  --refresh-mode rolling_overlap --overlap-days 30 --subdir macro/treasury
```

---

### `providers` — List Discovered Providers

```bash
finance-download providers
```

Auto-discovers all providers under `src/finance_downloader/providers/` and prints their name, whether an API key is required (`Yes`/`No`), and supported data types:

```text
Provider             API Key?   Data Types
----------------------------------------------------------------------
alpha_vantage        Yes        eod_prices, economic
cftc                 No         positioning
databento            Yes        eod_prices, intraday
eodhd                Yes        eod_prices, dividends, splits, fundamentals
finnhub              Yes        eod_prices, fundamentals
fred                 No         economic
sec_edgar            No         filings
treasury             No         yield_curve
yahoo                No         eod_prices, dividends, splits, fundamentals
```

---

### `status` — Inspect Downloaded Datasets

```bash
finance-download status [--output-dir ./data]
```

| Flag | Short | Default | Description |
|---|---|---|---|
| `--output-dir` | `-o` | `./data` | Base directory scanned recursively for `*.meta.json` sidecars |

Prints symbol, provider, data type, row count, and last observation date for every stored dataset.

---

## Scheduling Tips (Cron)

Schedule jobs **after** the target market's `settle_after` time so the settled-bar cutoff includes the completed session rather than dropping it:

```cron
# Example for a host in America/New_York: run Monday–Friday at 18:30, after the
# 17:00 ET settle time and the Friday 15:30 ET CFTC release. On hosts in other
# timezones, convert the time (and shift the weekdays if it falls after midnight).
30 18 * * 1-5 /path/to/venv/bin/finance-download run --config /path/to/config.json >> /var/log/finance-download.log 2>&1
```

Re-runs are idempotent thanks to per-dataset locking and atomic writes.
