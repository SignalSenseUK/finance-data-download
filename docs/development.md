# Developer & Contributor Guide

## 1. Architecture Overview

```text
src/finance_downloader/
├── __init__.py          # __version__ and public exports (DataClient, SeriesFrame, QuoteFrame, DataType, RefreshMode, ErrorCode)
├── __main__.py          # python -m finance_downloader entry point
├── cli.py               # argparse CLI (run, fetch, providers, status)
├── client.py            # DataClient read/sync facade, snapshots, quotes (see client.md)
├── config.py            # JSON config loading & .env discovery
├── runner.py            # DownloadRunner: refresh modes, cutoffs, shrink guard, concurrency
├── core/
│   ├── base_provider.py # BaseProvider ABC, get_quotes hook, QUOTE_COLUMNS / empty_quotes_frame
│   ├── errors.py        # ProviderError structured exception
│   ├── models.py        # Pydantic models, enums, validators, sha256_hash
│   ├── registry.py      # ProviderRegistry auto-discovery (Python 3.10+ safe)
│   └── storage.py       # DataStorage: FileLock, atomic writes, CSV tz round-tripping; fsync_dir, open_synced
├── providers/
│   ├── alpha_vantage.py
│   ├── cftc_cot.py
│   ├── databento.py
│   ├── eodhd.py
│   ├── finnhub.py
│   ├── fred.py
│   ├── sec_edgar.py
│   ├── us_treasury.py
│   └── yahoo.py
└── utils/
    ├── clock.py         # Clock type alias, system_clock(), now_utc(), to_utc()
    ├── http.py          # register_secret, redact, redact_url, get, provider_retry
    ├── logging.py       # loguru setup with message/extra/exception redaction & diagnose=False
    └── rate_limiter.py  # Thread-safe interval RateLimiter
```

---

## 2. Programmatic Python Usage

Applications that only read (and lazily sync) data should use [`DataClient`](client.md). The lower-level runner API below is for orchestrating full job runs.

```python
from datetime import datetime, timezone

from finance_downloader.config import load_config
from finance_downloader.core.registry import ProviderRegistry
from finance_downloader.runner import DownloadRunner
from finance_downloader.utils.logging import setup_logging

config = load_config("configs/example_config.json")
setup_logging(config.log_level, config.log_file)

# Prefer an explicit ProviderRegistry instance in library code
reg = ProviderRegistry()
reg.discover_providers()
reg.initialize_providers(config.providers)

runner = DownloadRunner(config, reg)
job_results = runner.run_all_jobs()

# Read back consistently (verifies SHA-256 against .meta.json)
df, meta = runner.storage.read_consistent("AAPL", "eod_prices", subdir="equities/eod")
```

For deterministic tests, inject a fixed UTC clock into `DownloadRunner` (which forwards it to its `DataStorage`):

```python
fixed = lambda: datetime(2026, 12, 9, 22, 30, tzinfo=timezone.utc)
runner = DownloadRunner(config, reg, clock=fixed)
```

---

## 3. Adding a New Provider

1. Create a new module in `src/finance_downloader/providers/<my_provider>.py`.
2. Subclass `BaseProvider`:

```python
from __future__ import annotations

from datetime import date

import pandas as pd
import requests

from finance_downloader.core.base_provider import BaseProvider
from finance_downloader.core.errors import ProviderError
from finance_downloader.core.models import (
    DataType,
    DownloadJob,
    ErrorCode,
    ProviderConfig,
    RefreshMode,
)
from finance_downloader.utils import http
from finance_downloader.utils.http import provider_retry, redact
from finance_downloader.utils.rate_limiter import RateLimiter


class MyProvider(BaseProvider):
    name = "my_provider"
    supported_data_types = [DataType.EOD_PRICES]
    default_api_key_env = "MY_PROVIDER_API_KEY"  # optional; None if keyless

    def __init__(self, config: ProviderConfig | None = None) -> None:
        super().__init__(config)
        self._session = requests.Session()
        self._limiter = RateLimiter(
            calls_per_minute=self.config.rate_limit_per_minute or 60
        )

    def default_refresh_mode(self, data_type: DataType) -> RefreshMode:
        return RefreshMode.ROLLING_OVERLAP

    @provider_retry
    def _fetch(self, symbol: str, params: dict) -> dict:
        self._limiter.acquire()
        resp = http.get(
            self._session,
            f"https://api.example.com/v1/eod/{symbol}",
            params={**params, "api_key": self.api_key},
            timeout=30,
            not_found=ErrorCode.SYMBOL_UNKNOWN,
        )
        try:
            return resp.json()
        except ValueError as exc:
            raise ProviderError(
                ErrorCode.PARSE_ERROR,
                redact(f"Invalid JSON from my_provider for '{symbol}': {exc}"),
                status=resp.status_code,
                retryable=False,
            ) from None

    def download(self, job: DownloadJob, start_override: date | None = None) -> pd.DataFrame:
        symbol = job.symbols[0]
        start = start_override or job.start_date
        # ... fetch and return a DataFrame with DatetimeIndex named 'date' ...
        return pd.DataFrame()

    def get_last_available_date(self, symbol: str, data_type: DataType) -> date | None:
        return None
```

### Provider Conventions Checklist

- **Auto-discovery:** `ProviderRegistry.discover_providers()` imports every module in `finance_downloader.providers` and registers all concrete `BaseProvider` subclasses with a non-empty `name`. No manual registration is needed.
- **API keys & redaction:** Set `default_api_key_env` on the class; `BaseProvider.__init__` automatically loads the env var (unless `api_key_env=""` disables it) and registers it with `utils.http.register_secret()`. Override `requires_api_key()` to return `False` for free or optional-key providers.
- **HTTP & retries:** Use a per-instance `requests.Session`, `utils.http.get()`, and `@provider_retry` on the single-request helper so retries respect rate limits and never retry `401`/`403`/`404`/`PARSE_ERROR`.
- **Schema:**
  - Time series must return a `DatetimeIndex` named `"date"`, sorted ascending.
  - Price providers must emit standardized columns: `open, high, low, close, volume, adjusted_close`.
  - Missing required source fields or unparseable/blank dates must raise `ProviderError(ErrorCode.PARSE_ERROR, ..., retryable=False)`.
- **`start_override`:** Always honor `start = start_override or job.start_date`—the runner passes `start_override` on initial, incremental, rolling-overlap, and full fetches.
- **Clock hygiene:** Never call `date.today()` in the runner or storage layer; use `utils.clock.now_utc` and `job.settle_tz` where dates depend on wall-clock time.

---

## 4. Development Setup & Testing

```bash
# Sync runtime and dev dependencies with uv
uv sync --extra dev

# Run unit test suite (all HTTP calls are mocked or replayed from tests/fixtures/)
uv run pytest -v

# Run with coverage
uv run pytest --cov=finance_downloader --cov-report=term-missing

# Lint (line length 100, Python 3.10+ target, rules E/F/I/W)
uv run ruff check
```

### Testing Rules

- **No network calls in unit tests:** Mock `requests.Session.get` or replay recorded fixtures from `tests/fixtures/`.
- **Avoid rate-limiter sleeps in retry tests:** Disable `provider._limiter.acquire` and `provider._get.retry.sleep` in unit tests so the suite finishes in ~2–3 seconds.
- **Live integration tests:** Tests under `tests/test_integration/test_providers_live.py` are marked `@pytest.mark.integration` and skipped automatically unless run explicitly:

```bash
uv run pytest -m integration tests/test_integration/ -v
```

### CI Matrix

GitHub Actions ([.github/workflows/test.yml](../.github/workflows/test.yml)) runs `ruff check` and `pytest` with a 60% minimum coverage threshold across Python **3.10**, **3.11**, and **3.12**. Keep all new code compatible with Python 3.10 (for example, avoid Python 3.11-only methods such as `BaseException.add_note()`).
