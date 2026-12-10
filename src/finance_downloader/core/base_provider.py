"""Abstract base class for all data providers."""

from __future__ import annotations

import os
from abc import ABC, abstractmethod
from datetime import date

import pandas as pd
from loguru import logger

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
