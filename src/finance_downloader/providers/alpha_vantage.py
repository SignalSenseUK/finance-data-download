"""Alpha Vantage provider for stocks, forex, crypto, and economic data."""

from __future__ import annotations

from datetime import date, timedelta

import pandas as pd
import requests

from finance_downloader.core.base_provider import BaseProvider
from finance_downloader.core.errors import ProviderError
from finance_downloader.core.models import DataType, DownloadJob, ErrorCode, ProviderConfig
from finance_downloader.utils import http
from finance_downloader.utils.http import provider_retry, redact
from finance_downloader.utils.rate_limiter import RateLimiter

BASE_URL = "https://www.alphavantage.co/query"
# "compact" returns the latest 100 trading days (~140 calendar days); stay well inside it.
COMPACT_MAX_CALENDAR_DAYS = 100


class AlphaVantageProvider(BaseProvider):
    """
    Alpha Vantage data provider.

    Free tier: 25 API calls/day. Supports stocks, forex, crypto, economic indicators.
    Get a free key at https://www.alphavantage.co/support/#api-key
    """

    name = "alpha_vantage"
    supported_data_types = [DataType.EOD_PRICES, DataType.ECONOMIC]

    default_api_key_env = "ALPHAVANTAGE_API_KEY"

    def __init__(self, config: ProviderConfig | None = None) -> None:
        super().__init__(config)
        self._session = requests.Session()
        # Free tier: 25 calls/day ≈ conservative 5/min
        self._limiter = RateLimiter(
            calls_per_minute=self.config.rate_limit_per_minute or 5
        )

    @provider_retry
    def _get(self, params: dict) -> dict:
        self._limiter.acquire()
        req_params = dict(params)
        req_params["apikey"] = self.api_key
        resp = http.get(self._session, BASE_URL, params=req_params, timeout=30)
        try:
            data = resp.json()
        except ValueError as exc:
            raise ProviderError(
                ErrorCode.PARSE_ERROR,
                redact(f"Invalid JSON response from Alpha Vantage: {exc}"),
                status=resp.status_code,
                retryable=False,
            ) from None

        if not isinstance(data, dict):
            raise ProviderError(
                ErrorCode.PARSE_ERROR,
                "Unexpected non-object JSON response from Alpha Vantage",
                status=resp.status_code,
                retryable=False,
            )

        # Alpha Vantage reports quota limits as HTTP 200 with Note or Information. The same
        # Information field also carries "premium endpoint" refusals (which retrying cannot fix),
        # while ordinary rate-limit messages mention "premium plans" / "/premium/" as an upsell.
        if "Note" in data or "Information" in data:
            msg = str(data.get("Note") or data.get("Information"))
            if "premium endpoint" in msg.lower():
                raise ProviderError(
                    ErrorCode.PROVIDER_AUTH,
                    redact(f"Alpha Vantage premium endpoint not available on this key: {msg}"),
                    status=resp.status_code,
                    retryable=False,
                )
            raise ProviderError(
                ErrorCode.RATE_LIMITED,
                redact(f"Alpha Vantage rate limit: {msg}"),
                status=resp.status_code,
                retryable=True,
            )
        if "Error Message" in data:
            err_msg = str(data["Error Message"])
            lowered = err_msg.lower()
            if "apikey" in lowered:
                code = ErrorCode.PROVIDER_AUTH
            elif "invalid api call" in lowered:
                code = ErrorCode.SYMBOL_UNKNOWN
            else:
                code = ErrorCode.PROVIDER_HTTP
            raise ProviderError(
                code,
                redact(f"Alpha Vantage error: {err_msg}"),
                status=resp.status_code,
                retryable=False,
            )

        return data

    def download(self, job: DownloadJob, start_override: date | None = None) -> pd.DataFrame:
        symbol = job.symbols[0]

        if job.data_type == DataType.EOD_PRICES:
            return self._download_eod(symbol, job, start_override)
        elif job.data_type == DataType.ECONOMIC:
            return self._download_economic(symbol, job, start_override)
        else:
            raise ValueError(f"Unsupported data type for Alpha Vantage: {job.data_type}")

    def _download_eod(
        self, symbol: str, job: DownloadJob, start_override: date | None
    ) -> pd.DataFrame:
        """Download daily stock prices (full history or compact)."""
        start = start_override or job.start_date

        # The runner passes the window start on every fetch, including initial and full
        # refreshes, so choose by distance rather than by whether start_override is set.
        compact_ok = start is not None and start >= date.today() - timedelta(
            days=COMPACT_MAX_CALENDAR_DAYS
        )
        outputsize = "compact" if compact_ok else "full"

        data = self._get({
            "function": "TIME_SERIES_DAILY_ADJUSTED",
            "symbol": symbol,
            "outputsize": outputsize,
        })

        time_series = data.get("Time Series (Daily)", {})
        if not time_series:
            return pd.DataFrame()

        df = pd.DataFrame.from_dict(time_series, orient="index")
        try:
            df.index = pd.to_datetime(df.index)
        except (ValueError, TypeError) as exc:
            raise ProviderError(
                ErrorCode.PARSE_ERROR,
                f"Alpha Vantage EOD response for '{symbol}' has invalid dates: {exc}",
                retryable=False,
            ) from None
        df.index.name = "date"
        df = df.sort_index()

        # Normalize column names (Alpha Vantage uses "1. open", etc.)
        rename = {}
        for col in df.columns:
            lower = col.lower()
            if "open" in lower:
                rename[col] = "open"
            elif "high" in lower:
                rename[col] = "high"
            elif "low" in lower:
                rename[col] = "low"
            elif "close" in lower and "adjusted" not in lower:
                rename[col] = "close"
            elif "adjusted" in lower:
                rename[col] = "adjusted_close"
            elif "volume" in lower:
                rename[col] = "volume"
        df = df.rename(columns=rename)

        # Convert to numeric
        for col in df.columns:
            df[col] = pd.to_numeric(df[col], errors="coerce")

        cols = ["open", "high", "low", "close", "volume", "adjusted_close"]
        available = [c for c in cols if c in df.columns]
        df = df[available]

        # Filter by start date
        if start:
            df = df[df.index >= pd.Timestamp(start)]

        return df

    def _download_economic(
        self, symbol: str, job: DownloadJob, start_override: date | None
    ) -> pd.DataFrame:
        """
        Download economic indicators.

        Supported symbols (Alpha Vantage function names):
        REAL_GDP, REAL_GDP_PER_CAPITA, TREASURY_YIELD, FEDERAL_FUNDS_RATE,
        CPI, INFLATION, RETAIL_SALES, DURABLES, UNEMPLOYMENT, NONFARM_PAYROLL
        """
        # Map common names to AV function names
        func_map = {
            "REAL_GDP": "REAL_GDP",
            "GDP": "REAL_GDP",
            "CPI": "CPI",
            "INFLATION": "INFLATION",
            "UNEMPLOYMENT": "UNEMPLOYMENT",
            "TREASURY_YIELD": "TREASURY_YIELD",
            "FEDERAL_FUNDS_RATE": "FEDERAL_FUNDS_RATE",
            "RETAIL_SALES": "RETAIL_SALES",
            "NONFARM_PAYROLL": "NONFARM_PAYROLL",
        }

        function = func_map.get(symbol.upper(), symbol.upper())
        params: dict = {"function": function}

        # Some endpoints accept interval
        if function in ("REAL_GDP", "TREASURY_YIELD", "CPI"):
            params["interval"] = job.extra.get("interval", "monthly")

        # Treasury yield accepts maturity
        if function == "TREASURY_YIELD":
            params["maturity"] = job.extra.get("maturity", "10year")

        data = self._get(params)

        # Response key varies by function
        data_key = None
        for key in data:
            if (
                key != "name"
                and key != "interval"
                and key != "unit"
                and isinstance(data[key], list)
            ):
                data_key = key
                break

        if not data_key:
            return pd.DataFrame()

        records = data[data_key]
        df = pd.DataFrame(records)

        if df.empty:
            return df
        missing = [c for c in ("date", "value") if c not in df.columns]
        if missing:
            raise ProviderError(
                ErrorCode.PARSE_ERROR,
                f"Alpha Vantage {function} response missing required columns {missing}",
                retryable=False,
            )

        try:
            df["date"] = pd.to_datetime(df["date"])
        except (ValueError, TypeError) as exc:
            raise ProviderError(
                ErrorCode.PARSE_ERROR,
                f"Alpha Vantage {function} response has invalid dates: {exc}",
                retryable=False,
            ) from None
        df = df.set_index("date")
        df = df.sort_index()
        df["value"] = pd.to_numeric(df["value"], errors="coerce")
        df = df[["value"]].dropna()

        start = start_override or job.start_date
        if start:
            df = df[df.index >= pd.Timestamp(start)]

        return df

    def get_last_available_date(self, symbol: str, data_type: DataType) -> date | None:
        return None  # Rely on metadata sidecar
