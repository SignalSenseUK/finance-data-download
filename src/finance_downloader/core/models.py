"""Data models for finance downloader."""

from __future__ import annotations

import hashlib
import re
from collections.abc import Iterable
from datetime import date, datetime, time, timezone
from enum import Enum
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from pydantic import BaseModel, Field, field_validator, model_validator

_SETTLE_AFTER_RE = re.compile(r"^([01]\d|2[0-3]):([0-5]\d)(?::([0-5]\d))?$")


def parse_settle_after(value: str) -> time | None:
    """Parse a settle_after string ('HH:MM', 'HH:MM:SS', or '24:00').

    Returns None for '24:00' (meaning only after midnight).
    Raises ValueError if the string is not a valid settle_after time.
    """
    if not isinstance(value, str):
        raise ValueError(f"Invalid settle_after value: {value!r}")
    if value == "24:00":
        return None
    match = _SETTLE_AFTER_RE.match(value)
    if not match:
        raise ValueError(
            f"Invalid settle_after '{value}': expected 'HH:MM' (00:00–23:59) or '24:00'"
        )
    hour = int(match.group(1))
    minute = int(match.group(2))
    second = int(match.group(3)) if match.group(3) is not None else 0
    return time(hour=hour, minute=minute, second=second)


class DataType(str, Enum):
    """Supported data types across providers."""

    EOD_PRICES = "eod_prices"
    INTRADAY = "intraday"
    DIVIDENDS = "dividends"
    SPLITS = "splits"
    FUNDAMENTALS = "fundamentals"
    ECONOMIC = "economic"
    FILINGS = "filings"
    # New in v0.2.0
    POSITIONING = "positioning"
    YIELD_CURVE = "yield_curve"
    ECONOMIC_CALENDAR = "economic_calendar"
    REALTIME_QUOTE = "realtime_quote"


SETTLED_DAILY_TYPES: frozenset[DataType] = frozenset(
    {DataType.EOD_PRICES, DataType.YIELD_CURVE}
)


class RefreshMode(str, Enum):
    """Refresh strategy for a download job."""

    INCREMENTAL = "incremental"
    ROLLING_OVERLAP = "rolling_overlap"
    FULL = "full"


class ErrorCode(str, Enum):
    """Classified error codes for provider and runner failures."""

    PROVIDER_TIMEOUT = "PROVIDER_TIMEOUT"
    PROVIDER_HTTP = "PROVIDER_HTTP"
    PROVIDER_AUTH = "PROVIDER_AUTH"
    RATE_LIMITED = "RATE_LIMITED"
    PROVIDER_EMPTY = "PROVIDER_EMPTY"
    SYMBOL_UNKNOWN = "SYMBOL_UNKNOWN"
    PARSE_ERROR = "PARSE_ERROR"
    REPLACE_GUARD = "REPLACE_GUARD"
    NOT_CACHED = "NOT_CACHED"
    INTERNAL_ERROR = "INTERNAL_ERROR"


class StorageFormat(str, Enum):
    """Supported output storage formats."""

    PARQUET = "parquet"
    CSV = "csv"


class ProviderConfig(BaseModel):
    """Configuration for a single provider."""

    api_key_env: str | None = None
    rate_limit_per_minute: int | None = None
    extra: dict[str, Any] = Field(default_factory=dict)


class DownloadJob(BaseModel):
    """A single download job specification."""

    name: str
    provider: str
    data_type: DataType
    symbols: list[str]
    start_date: date | None = None
    end_date: date | None = None
    output_subdir: str = ""
    extra: dict[str, Any] = Field(default_factory=dict)
    # v0.2.0 refresh & cutoff controls
    refresh_mode: RefreshMode | None = None
    overlap_days: int = Field(default=14, ge=0)
    lookback_days: int | None = Field(default=None, gt=0)
    lookahead_days: int | None = Field(default=None, gt=0)
    exclude_partial_today: bool = True
    settle_tz: str = "America/New_York"
    settle_after: str = "17:00"
    allow_shrink: bool = False

    @model_validator(mode="after")
    def _validate_job(self) -> DownloadJob:
        if self.data_type == DataType.REALTIME_QUOTE:
            raise ValueError("data_type='realtime_quote' is not valid in a DownloadJob")
        try:
            ZoneInfo(self.settle_tz)
        except (ZoneInfoNotFoundError, KeyError, ValueError) as exc:
            raise ValueError(f"Invalid settle_tz '{self.settle_tz}': {exc}") from exc
        parse_settle_after(self.settle_after)
        return self


class AppConfig(BaseModel):
    """Top-level application configuration."""

    output_dir: str = "./data"
    storage_format: StorageFormat = StorageFormat.PARQUET
    log_level: str = "INFO"
    log_file: str | None = None
    max_workers: int = Field(default=4, ge=1)
    providers: dict[str, ProviderConfig] = Field(default_factory=dict)
    jobs: list[DownloadJob] = Field(default_factory=list)


CURRENT_SCHEMA_VERSION = 2


def sha256_hash(chunks: Iterable[bytes]) -> str:
    """Return the "sha256:<hex>" digest format stored in metadata sidecars."""
    sha256 = hashlib.sha256()
    for chunk in chunks:
        sha256.update(chunk)
    return f"sha256:{sha256.hexdigest()}"


class DownloadMetadata(BaseModel):
    """Metadata sidecar for a downloaded data file."""

    # 1 so v0.1 sidecars (which lack the field) parse; writers set CURRENT_SCHEMA_VERSION.
    schema_version: int = 1
    provider: str
    symbol: str
    data_type: str
    last_downloaded: datetime
    last_checked: datetime | None = None
    first_data_date: date | None = None
    last_data_date: date | None = None
    row_count: int = 0
    file_hash: str = ""
    refresh_mode: str | None = None
    fetch_start: date | None = None
    fetch_end: date | None = None
    exclude_date: date | None = None
    index_tz: str | None = None
    package_version: str | None = None

    @field_validator("last_downloaded", "last_checked", mode="after")
    @classmethod
    def _ensure_utc(cls, value: datetime | None) -> datetime | None:
        if value is None:
            return None
        if value.tzinfo is None:
            # v1 sidecars wrote naive local time; interpret in system local zone first
            return value.astimezone().astimezone(timezone.utc)
        return value.astimezone(timezone.utc)

    def compute_file_hash(self, filepath: Path) -> str:
        """Compute SHA-256 hash of a file."""
        with open(filepath, "rb") as f:
            self.file_hash = sha256_hash(iter(lambda: f.read(8192), b""))
        return self.file_hash


class DownloadResult(BaseModel):
    """Result of a single symbol download."""

    symbol: str
    success: bool
    rows_downloaded: int = 0
    rows_total: int = 0
    error_code: ErrorCode | None = None
    error: str | None = None
    data_date_range: tuple[date, date] | None = None

    model_config = {"arbitrary_types_allowed": True}


class JobResult(BaseModel):
    """Aggregate result of a download job."""

    job_name: str
    provider: str
    data_type: str
    total_symbols: int
    successful: int = 0
    failed: int = 0
    skipped: int = 0
    results: list[DownloadResult] = Field(default_factory=list)
    elapsed_seconds: float = 0.0

    @property
    def all_succeeded(self) -> bool:
        return self.failed == 0
