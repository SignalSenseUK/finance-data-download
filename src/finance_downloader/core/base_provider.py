"""Abstract base class for all data providers."""

from __future__ import annotations

import hashlib
import math
import os
from abc import ABC, abstractmethod
from datetime import date

import pandas as pd
from loguru import logger

from finance_downloader.core.errors import ProviderError
from finance_downloader.core.models import (
    DataType,
    DownloadJob,
    ErrorCode,
    ProviderConfig,
    RefreshMode,
)
from finance_downloader.utils.http import register_secret

# Column schema of the DataFrame returned by BaseProvider.get_quotes (index name "symbol").
QUOTE_COLUMNS = [
    "timestamp_utc",
    "open",
    "high",
    "low",
    "close",
    "volume",
    "previous_close",
    "change",
    "change_pct",
]


def empty_quotes_frame() -> pd.DataFrame:
    """Return an empty quotes DataFrame with the standard QUOTE_COLUMNS schema."""
    df = pd.DataFrame({col: pd.Series(dtype="float64") for col in QUOTE_COLUMNS})
    df["timestamp_utc"] = pd.Series(dtype="datetime64[ns, UTC]")
    df.index = pd.Index([], name="symbol", dtype="object")
    return df


# Canonical symbol and column schema for DataType.ECONOMIC_CALENDAR (index "datetime_utc").
CALENDAR_SYMBOL = "economic_calendar"
CALENDAR_COLUMNS = [
    "event_id",
    "country",
    "event",
    "impact",
    "period",
    "actual",
    "estimate",
    "prev",
    "unit",
]
_CALENDAR_FLOAT_COLUMNS = ("actual", "estimate", "prev")


def parse_optional_float(value: object) -> float:
    """Parse a numeric value into a finite float, returning NaN for missing/invalid inputs."""
    if value is None or value == "" or value == "NA" or isinstance(value, bool):
        return float("nan")
    try:
        parsed = float(value)  # type: ignore[arg-type]
    except (ValueError, TypeError, OverflowError):
        return float("nan")
    return parsed if math.isfinite(parsed) else float("nan")


def parse_optional_str(value: object, *, lower: bool = False) -> str | None:
    """Normalize an optional string field, turning None/blank into None."""
    if value is None:
        return None
    text = str(value).strip()
    if not text:
        return None
    return text.lower() if lower else text


def parse_calendar_timestamp_utc(value: object, context: str) -> pd.Timestamp:
    """Parse a calendar timestamp string as a UTC pd.Timestamp, or raise PARSE_ERROR."""
    if not isinstance(value, str) or not value.strip():
        raise ProviderError(
            ErrorCode.PARSE_ERROR,
            f"{context} missing valid timestamp: {value!r}",
            retryable=False,
        )
    try:
        ts = pd.Timestamp(value.strip())
    except (ValueError, TypeError) as exc:
        raise ProviderError(
            ErrorCode.PARSE_ERROR,
            f"{context} has invalid timestamp {value!r}: {exc}",
            retryable=False,
        ) from None
    if pd.isna(ts):
        raise ProviderError(
            ErrorCode.PARSE_ERROR,
            f"{context} has invalid timestamp {value!r}",
            retryable=False,
        )
    return ts.tz_localize("UTC") if ts.tzinfo is None else ts.tz_convert("UTC")


def calendar_event_id(provider: str, country: str, event: str, dt_utc: pd.Timestamp) -> str:
    """Deterministic 16-hex-char identifier for a single calendar event."""
    payload = f"{provider}|{country}|{event}|{dt_utc.isoformat()}"
    return hashlib.sha1(payload.encode("utf-8")).hexdigest()[:16]


def empty_calendar_frame() -> pd.DataFrame:
    """Return an empty economic calendar DataFrame with the standard schema."""
    cols: dict[str, pd.Series] = {}
    for col in CALENDAR_COLUMNS:
        dtype = "float64" if col in _CALENDAR_FLOAT_COLUMNS else "object"
        cols[col] = pd.Series(dtype=dtype)
    df = pd.DataFrame(cols)
    df.index = pd.DatetimeIndex([], tz="UTC", name="datetime_utc")
    return df


def build_calendar_frame(
    rows: list[dict[str, object]],
    timestamps: list[pd.Timestamp],
) -> pd.DataFrame:
    """Build a deduplicated, UTC-sorted economic calendar DataFrame."""
    if not rows:
        return pd.DataFrame()
    idx = pd.DatetimeIndex(timestamps, name="datetime_utc")
    if idx.tz is None:
        idx = idx.tz_localize("UTC")
    else:
        idx = idx.tz_convert("UTC")
    df = pd.DataFrame(rows, index=idx)[CALENDAR_COLUMNS]
    for col in _CALENDAR_FLOAT_COLUMNS:
        df[col] = df[col].astype("float64")
    df = df.drop_duplicates(subset=["event_id"], keep="first")
    return df.sort_index(kind="mergesort")


class BaseProvider(ABC):
    """
    Abstract base class for financial data providers.

    To add a new provider:
      1. Create a new file in providers/
      2. Subclass BaseProvider
      3. Set `name` and `supported_data_types`
      4. Implement `download()` and `get_last_available_date()`
      5. The provider will be auto-discovered by the registry
    """

    name: str = ""
    supported_data_types: list[DataType] = []
    # Environment variable read for the API key when the config does not name one.
    default_api_key_env: str | None = None

    def __init__(self, config: ProviderConfig | None = None) -> None:
        config = config or ProviderConfig()
        if config.api_key_env is None and self.default_api_key_env:
            config = config.model_copy(update={"api_key_env": self.default_api_key_env})
        self.config = config
        self._api_key: str | None = None
        if self.config.api_key_env:
            self._api_key = os.environ.get(self.config.api_key_env)
            if self._api_key:
                register_secret(self._api_key)

    @property
    def api_key(self) -> str | None:
        return self._api_key

    def requires_api_key(self) -> bool:
        """Whether this provider requires an API key to function."""
        return self.config.api_key_env is not None

    def is_available(self) -> bool:
        """Check if this provider is properly configured and available."""
        if self.requires_api_key() and not self._api_key:
            if self.config.api_key_env:
                logger.warning(
                    f"Provider '{self.name}' requires API key via "
                    f"${self.config.api_key_env} but it is not set"
                )
            else:
                logger.warning(
                    f"Provider '{self.name}' requires an API key, but api_key_env is empty "
                    "in its config (the key is disabled)"
                )
            return False
        return True

    @abstractmethod
    def download(self, job: DownloadJob, start_override: date | None = None) -> pd.DataFrame:
        """
        Download data for the given job.

        Args:
            job: The download job specification (contains symbols, data_type, dates, etc.)
            start_override: If set, the start of the fetch window computed by the runner.
                It is passed on initial, incremental, rolling-overlap and full fetches and
                takes precedence over job.start_date.

        Returns:
            A pandas DataFrame with the downloaded data.
            The DataFrame should have a DatetimeIndex named 'date' for time series data.
        """

    @abstractmethod
    def get_last_available_date(self, symbol: str, data_type: DataType) -> date | None:
        """
        Query the provider for the latest available date for a symbol/data_type.

        Returns None if unknown or unsupported.
        """

    def get_quotes(self, symbols: list[str]) -> tuple[pd.DataFrame, dict[str, ErrorCode]]:
        """Fetch real-time (or delayed) quotes for symbols.

        Implemented only by providers that include DataType.REALTIME_QUOTE
        in supported_data_types. Returns a DataFrame indexed by requested symbol
        with QUOTE_COLUMNS (see empty_quotes_frame) and a per-symbol error map.
        """
        raise NotImplementedError(f"Provider '{self.name}' does not implement get_quotes()")

    def validate_config(self) -> bool:
        """Validate that the provider configuration is sufficient."""
        if self.requires_api_key() and not self._api_key:
            return False
        return True

    def default_refresh_mode(self, data_type: DataType) -> RefreshMode:
        """Default refresh mode for this provider and data type."""
        return RefreshMode.INCREMENTAL

    def supports(self, data_type: DataType) -> bool:
        """Check if this provider supports a given data type."""
        return data_type in self.supported_data_types

    def __repr__(self) -> str:
        types = ", ".join(dt.value for dt in self.supported_data_types)
        return f"<{self.__class__.__name__} name='{self.name}' types=[{types}]>"
