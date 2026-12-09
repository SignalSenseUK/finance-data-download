"""FRED (Federal Reserve Economic Data) provider with keyed JSON and keyless CSV modes."""

from __future__ import annotations

import io
from datetime import date

import pandas as pd
import requests
from loguru import logger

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

FRED_API_BASE = "https://api.stlouisfed.org/fred"
FRED_CSV_URL = "https://fred.stlouisfed.org/graph/fredgraph.csv"

_KEYED_RATE_LIMIT_PER_MIN = 120
_KEYLESS_RATE_LIMIT_PER_MIN = 30
_UNKNOWN_SERIES_MARKERS = ("does not exist", "unknown series", "not found")


class FredProvider(BaseProvider):
    """
    FRED data provider for economic/macro time series.

    Works in two modes:
      - Keyed (FRED_API_KEY set): official JSON REST API (default 120 calls/min).
      - Keyless (no key): public fredgraph.csv endpoint (default 30 calls/min).

    Symbols are FRED series IDs (e.g. GDP, UNRATE, CPIAUCSL, PAYEMS, DGS10).
    """

    name = "fred"
    supported_data_types = [DataType.ECONOMIC]

    default_api_key_env = "FRED_API_KEY"

    def __init__(self, config: ProviderConfig | None = None) -> None:
        super().__init__(config)
        self._session = requests.Session()
        default_rpm = (
            _KEYED_RATE_LIMIT_PER_MIN if self.api_key else _KEYLESS_RATE_LIMIT_PER_MIN
        )
        self._limiter = RateLimiter(
            calls_per_minute=self.config.rate_limit_per_minute or default_rpm
        )
        self._mode_logged = False

    def requires_api_key(self) -> bool:
        return False

    def is_available(self) -> bool:
        return True

    def default_refresh_mode(self, data_type: DataType) -> RefreshMode:
        return RefreshMode.FULL

    def _log_mode_once(self) -> None:
        if self._mode_logged:
            return
        self._mode_logged = True
        if self.api_key:
            logger.info("FRED provider using keyed JSON API")
        elif self.config.api_key_env:
            logger.info(
                "FRED provider using keyless CSV endpoint "
                f"(${self.config.api_key_env} not set)"
            )
        else:
            logger.info("FRED provider using keyless CSV endpoint (API key disabled)")

    @provider_retry
    def _get_response(
        self,
        url: str,
        params: dict[str, str],
        *,
        not_found: ErrorCode = ErrorCode.SYMBOL_UNKNOWN,
    ) -> requests.Response:
        self._limiter.acquire()
        return http.get(
            self._session,
            url,
            params=params,
            timeout=30,
            not_found=not_found,
        )

    def download(self, job: DownloadJob, start_override: date | None = None) -> pd.DataFrame:
        if job.data_type != DataType.ECONOMIC:
            raise ValueError(f"Unsupported data type for FRED: {job.data_type}")

        symbol = job.symbols[0]
        start = start_override or job.start_date
        end = job.end_date

        self._log_mode_once()
        if self.api_key:
            return self._download_keyed(symbol, start, end)
        return self._download_keyless(symbol, start, end)

    def _download_keyed(
        self, symbol: str, start: date | None, end: date | None
    ) -> pd.DataFrame:
        params: dict[str, str] = {
            "series_id": symbol,
            "api_key": self.api_key or "",
            "file_type": "json",
        }
        if start:
            params["observation_start"] = str(start)
        if end:
            params["observation_end"] = str(end)

        url = f"{FRED_API_BASE}/series/observations"
        try:
            resp = self._get_response(url, params, not_found=ErrorCode.SYMBOL_UNKNOWN)
        except ProviderError as exc:
            if exc.status == 400 and any(
                marker in str(exc).lower() for marker in _UNKNOWN_SERIES_MARKERS
            ):
                raise ProviderError(
                    ErrorCode.SYMBOL_UNKNOWN,
                    str(exc),
                    status=400,
                    retryable=False,
                ) from None
            raise

        try:
            payload = resp.json()
        except ValueError as exc:
            raise ProviderError(
                ErrorCode.PARSE_ERROR,
                redact(f"Invalid JSON response from FRED for '{symbol}': {exc}"),
                status=resp.status_code,
                retryable=False,
            ) from None

        if not isinstance(payload, dict) or not isinstance(payload.get("observations"), list):
            raise ProviderError(
                ErrorCode.PARSE_ERROR,
                f"FRED response for '{symbol}' missing 'observations' list",
                status=resp.status_code,
                retryable=False,
            )

        observations = payload["observations"]
        if not observations:
            return pd.DataFrame()

        df = pd.DataFrame(observations)
        if "date" not in df.columns or "value" not in df.columns:
            raise ProviderError(
                ErrorCode.PARSE_ERROR,
                f"FRED observations for '{symbol}' missing required 'date'/'value' fields",
                status=resp.status_code,
                retryable=False,
            )

        df = df[["date", "value"]].copy()
        df["date"] = pd.to_datetime(df["date"], errors="coerce")
        df["value"] = pd.to_numeric(df["value"], errors="coerce")
        df = df.dropna(subset=["date", "value"])
        if df.empty:
            return pd.DataFrame()

        df = df.set_index("date").sort_index()
        df.index.name = "date"
        return df[["value"]]

    def _download_keyless(
        self, symbol: str, start: date | None, end: date | None
    ) -> pd.DataFrame:
        params: dict[str, str] = {"id": symbol}
        if start:
            params["cosd"] = str(start)
        if end:
            params["coed"] = str(end)

        resp = self._get_response(FRED_CSV_URL, params, not_found=ErrorCode.SYMBOL_UNKNOWN)
        text = resp.text or ""
        if not text.strip():
            return pd.DataFrame()

        try:
            df = pd.read_csv(io.StringIO(text), na_values=["."])
        except (pd.errors.ParserError, pd.errors.EmptyDataError, ValueError) as exc:
            raise ProviderError(
                ErrorCode.PARSE_ERROR,
                redact(f"Invalid CSV response from FRED for '{symbol}': {exc}"),
                status=resp.status_code,
                retryable=False,
            ) from None

        if "observation_date" in df.columns:
            date_col = "observation_date"
        elif "DATE" in df.columns:
            date_col = "DATE"
        else:
            raise ProviderError(
                ErrorCode.PARSE_ERROR,
                f"FRED CSV for '{symbol}' missing 'observation_date'/'DATE' header",
                status=resp.status_code,
                retryable=False,
            )

        other_cols = [c for c in df.columns if c != date_col]
        if symbol in other_cols:
            value_col = symbol
        elif len(other_cols) == 1:
            value_col = other_cols[0]
        else:
            raise ProviderError(
                ErrorCode.PARSE_ERROR,
                f"FRED CSV for '{symbol}' missing value column",
                status=resp.status_code,
                retryable=False,
            )

        out = pd.DataFrame(
            {
                "date": pd.to_datetime(df[date_col], errors="coerce"),
                "value": pd.to_numeric(df[value_col], errors="coerce"),
            }
        ).dropna(subset=["date", "value"])
        if out.empty:
            return pd.DataFrame()

        out = out.set_index("date").sort_index()
        out.index.name = "date"
        return out[["value"]]

    def get_last_available_date(self, symbol: str, data_type: DataType) -> date | None:
        if not self.api_key:
            return None
        try:
            self._log_mode_once()
            resp = self._get_response(
                f"{FRED_API_BASE}/series",
                {
                    "series_id": symbol,
                    "api_key": self.api_key,
                    "file_type": "json",
                },
                not_found=ErrorCode.SYMBOL_UNKNOWN,
            )
            payload = resp.json()
            seriess = payload.get("seriess") if isinstance(payload, dict) else None
            if seriess and isinstance(seriess, list) and "observation_end" in seriess[0]:
                return pd.Timestamp(seriess[0]["observation_end"]).date()
        except Exception as e:
            logger.debug(f"Could not get last date for FRED series {symbol}: {e}")
        return None
