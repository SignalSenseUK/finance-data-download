"""EODHD (End of Day Historical Data) provider."""

from __future__ import annotations

from datetime import date

import pandas as pd
import requests
from loguru import logger

from finance_downloader.core.base_provider import BaseProvider
from finance_downloader.core.errors import ProviderError
from finance_downloader.core.models import DataType, DownloadJob, ErrorCode, ProviderConfig
from finance_downloader.utils import http
from finance_downloader.utils.http import provider_retry, redact
from finance_downloader.utils.rate_limiter import RateLimiter

BASE_URL = "https://eodhd.com/api"
DEFAULT_REALTIME_BATCH_SIZE = 15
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


def _empty_quotes_frame() -> pd.DataFrame:
    df = pd.DataFrame({col: pd.Series(dtype="float64") for col in QUOTE_COLUMNS})
    df["timestamp_utc"] = pd.Series(dtype="datetime64[ns, UTC]")
    df.index = pd.Index([], name="symbol", dtype="object")
    return df


def _parse_quote_float(value: object) -> float:
    if value is None or value == "" or value == "NA":
        return float("nan")
    try:
        return float(value)  # type: ignore[arg-type]
    except (ValueError, TypeError):
        return float("nan")


def _parse_quote_timestamp(value: object) -> pd.Timestamp:
    if value is None or value == "" or value == "NA":
        return pd.NaT
    try:
        ts_int = int(float(value))  # type: ignore[arg-type]
    except (ValueError, TypeError):
        return pd.NaT
    if ts_int <= 0:
        return pd.NaT
    return pd.Timestamp(ts_int, unit="s", tz="UTC")


class EodhdProvider(BaseProvider):
    """
    EODHD data provider for global equities, ETFs, and more.

    Free tier: 20 API calls/day, 1 year of history.
    Symbols use EODHD format: TICKER.EXCHANGE (e.g. AAPL.US, VOD.LSE).
    If no exchange suffix is given, '.US' is assumed.
    """

    name = "eodhd"
    supported_data_types = [
        DataType.EOD_PRICES,
        DataType.DIVIDENDS,
        DataType.SPLITS,
        DataType.FUNDAMENTALS,
        DataType.REALTIME_QUOTE,
    ]

    default_api_key_env = "EODHD_API_KEY"

    def __init__(self, config: ProviderConfig | None = None) -> None:
        super().__init__(config)
        self._session = requests.Session()
        self._limiter = RateLimiter(
            calls_per_minute=self.config.rate_limit_per_minute or 20
        )

    def _symbol(self, symbol: str) -> str:
        """Ensure symbol has an exchange suffix."""
        return symbol if "." in symbol else f"{symbol}.US"

    @provider_retry
    def _get(
        self,
        endpoint: str,
        params: dict | None = None,
        *,
        not_found: ErrorCode = ErrorCode.SYMBOL_UNKNOWN,
    ) -> dict | list:
        """Make an authenticated GET request to EODHD API."""
        self._limiter.acquire()
        req_params = dict(params) if params else {}
        req_params["api_token"] = self.api_key
        req_params["fmt"] = "json"

        url = f"{BASE_URL}/{endpoint}"
        resp = http.get(
            self._session,
            url,
            params=req_params,
            timeout=30,
            not_found=not_found,
        )
        try:
            return resp.json()
        except ValueError as exc:
            raise ProviderError(
                ErrorCode.PARSE_ERROR,
                redact(f"Invalid JSON response from EODHD for {endpoint}: {exc}"),
                status=resp.status_code,
                retryable=False,
            ) from None

    def _dated_frame(self, data: object, endpoint: str, symbol: str) -> pd.DataFrame:
        """Turn an EODHD time-series body (a list of records with 'date') into a frame."""
        if not isinstance(data, list):
            raise ProviderError(
                ErrorCode.PARSE_ERROR,
                f"EODHD {endpoint} response for '{symbol}' is not a list of records",
                retryable=False,
            )
        df = pd.DataFrame(data)
        if "date" not in df.columns:
            raise ProviderError(
                ErrorCode.PARSE_ERROR,
                f"EODHD {endpoint} response for '{symbol}' missing required 'date' column",
                retryable=False,
            )
        try:
            df["date"] = pd.to_datetime(df["date"])
        except (ValueError, TypeError) as exc:
            raise ProviderError(
                ErrorCode.PARSE_ERROR,
                f"EODHD {endpoint} response for '{symbol}' has invalid dates: {exc}",
                retryable=False,
            ) from None
        return df.set_index("date")

    def download(self, job: DownloadJob, start_override: date | None = None) -> pd.DataFrame:
        symbol = job.symbols[0]
        data_type = job.data_type

        if data_type == DataType.EOD_PRICES:
            return self._download_eod(symbol, job, start_override)
        elif data_type == DataType.DIVIDENDS:
            return self._download_dividends(symbol, job, start_override)
        elif data_type == DataType.SPLITS:
            return self._download_splits(symbol, job, start_override)
        elif data_type == DataType.FUNDAMENTALS:
            return self._download_fundamentals(symbol)
        else:
            raise ValueError(f"Unsupported data type for EODHD: {data_type}")

    def _download_eod(
        self, symbol: str, job: DownloadJob, start_override: date | None
    ) -> pd.DataFrame:
        eodhd_sym = self._symbol(symbol)
        params: dict = {}
        start = start_override or job.start_date
        if start:
            params["from"] = str(start)
        if job.end_date:
            params["to"] = str(job.end_date)

        data = self._get(f"eod/{eodhd_sym}", params)

        if not data:
            return pd.DataFrame()

        df = self._dated_frame(data, "eod", symbol)

        cols = ["open", "high", "low", "close", "volume", "adjusted_close"]
        available = [c for c in cols if c in df.columns]
        return df[available]

    def _download_dividends(
        self, symbol: str, job: DownloadJob, start_override: date | None
    ) -> pd.DataFrame:
        eodhd_sym = self._symbol(symbol)
        params: dict = {}
        start = start_override or job.start_date
        if start:
            params["from"] = str(start)
        if job.end_date:
            params["to"] = str(job.end_date)

        data = self._get(f"div/{eodhd_sym}", params)

        if not data:
            return pd.DataFrame()

        df = self._dated_frame(data, "div", symbol)

        if "value" in df.columns:
            df = df.rename(columns={"value": "amount"})

        return df[["amount"]] if "amount" in df.columns else df

    def _download_splits(
        self, symbol: str, job: DownloadJob, start_override: date | None
    ) -> pd.DataFrame:
        eodhd_sym = self._symbol(symbol)
        params: dict = {}
        start = start_override or job.start_date
        if start:
            params["from"] = str(start)
        if job.end_date:
            params["to"] = str(job.end_date)

        data = self._get(f"splits/{eodhd_sym}", params)

        if not data:
            return pd.DataFrame()

        df = self._dated_frame(data, "splits", symbol)

        if "split" in df.columns:
            df = df.rename(columns={"split": "ratio"})

        return df[["ratio"]] if "ratio" in df.columns else df

    def _download_fundamentals(self, symbol: str) -> pd.DataFrame:
        eodhd_sym = self._symbol(symbol)
        data = self._get(f"fundamentals/{eodhd_sym}")

        if not data or not isinstance(data, dict):
            return pd.DataFrame()

        # Extract key financial data
        rows = []
        financials = data.get("Financials", {})
        for stmt_type in ["Income_Statement", "Balance_Sheet", "Cash_Flow"]:
            quarterly = financials.get(stmt_type, {}).get("quarterly", {})
            for period_key, values in quarterly.items():
                if isinstance(values, dict):
                    row = {"period": period_key, "statement_type": stmt_type}
                    row.update(values)
                    rows.append(row)

        if not rows:
            return pd.DataFrame()

        df = pd.DataFrame(rows)
        if "date" in df.columns:
            df["date"] = pd.to_datetime(df["date"], errors="coerce")
            df = df.dropna(subset=["date"])
            df = df.set_index("date")
            df = df.sort_index()
        elif "period" in df.columns:
            df = df.set_index("period")

        return df

    def get_quotes(self, symbols: list[str]) -> tuple[pd.DataFrame, dict[str, ErrorCode]]:
        """Fetch batched real-time (delayed) quotes from EODHD /real-time endpoint."""
        if not symbols:
            return _empty_quotes_frame(), {}

        raw_batch_size = self.config.extra.get("realtime_batch_size", DEFAULT_REALTIME_BATCH_SIZE)
        batch_size = int(raw_batch_size)
        if batch_size < 1:
            raise ValueError(f"realtime_batch_size must be >= 1, got {batch_size}")

        unique_symbols = list(dict.fromkeys(symbols))
        rows: list[dict] = []
        row_index: list[str] = []
        errors: dict[str, ErrorCode] = {}

        for offset in range(0, len(unique_symbols), batch_size):
            batch = unique_symbols[offset : offset + batch_size]
            code_to_symbols: dict[str, list[str]] = {}
            codes: list[str] = []
            for sym in batch:
                code = self._symbol(sym)
                codes.append(code)
                code_to_symbols.setdefault(code.upper(), []).append(sym)

            params = {"s": ",".join(codes[1:])} if len(codes) > 1 else {}
            try:
                data = self._get(f"real-time/{codes[0]}", params)
            except ProviderError as exc:
                for sym in batch:
                    errors[sym] = exc.code
                continue
            except Exception:
                for sym in batch:
                    errors[sym] = ErrorCode.INTERNAL_ERROR
                continue

            if isinstance(data, dict):
                items = [data]
            elif isinstance(data, list):
                items = data
            else:
                for sym in batch:
                    errors[sym] = ErrorCode.PARSE_ERROR
                continue

            seen_symbols: set[str] = set()
            for item in items:
                if not isinstance(item, dict):
                    continue
                raw_code = str(item.get("code", "")).upper()
                matched_syms = code_to_symbols.get(raw_code)
                if not matched_syms:
                    continue

                ts_utc = _parse_quote_timestamp(item.get("timestamp"))
                open_v = _parse_quote_float(item.get("open"))
                high_v = _parse_quote_float(item.get("high"))
                low_v = _parse_quote_float(item.get("low"))
                close_v = _parse_quote_float(item.get("close"))
                vol_v = _parse_quote_float(item.get("volume"))
                prev_v = _parse_quote_float(item.get("previousClose"))
                chg_v = _parse_quote_float(item.get("change"))
                chg_p = _parse_quote_float(item.get("change_p"))

                all_prices_na = all(
                    pd.isna(v) for v in (open_v, high_v, low_v, close_v, prev_v)
                )
                for sym in matched_syms:
                    seen_symbols.add(sym)
                    if all_prices_na and pd.isna(ts_utc):
                        errors[sym] = ErrorCode.SYMBOL_UNKNOWN
                        continue
                    row_index.append(sym)
                    rows.append(
                        {
                            "timestamp_utc": ts_utc,
                            "open": open_v,
                            "high": high_v,
                            "low": low_v,
                            "close": close_v,
                            "volume": vol_v,
                            "previous_close": prev_v,
                            "change": chg_v,
                            "change_pct": chg_p,
                        }
                    )

            for sym in batch:
                if sym not in seen_symbols and sym not in errors:
                    errors[sym] = ErrorCode.SYMBOL_UNKNOWN

        if not rows:
            return _empty_quotes_frame(), errors

        df = pd.DataFrame(rows, index=pd.Index(row_index, name="symbol"))
        df["timestamp_utc"] = pd.to_datetime(df["timestamp_utc"], utc=True)
        return df[QUOTE_COLUMNS], errors

    def get_last_available_date(self, symbol: str, data_type: DataType) -> date | None:
        try:
            eodhd_sym = self._symbol(symbol)
            data = self._get(f"eod/{eodhd_sym}", {"order": "d", "limit": "1"})
            if data and isinstance(data, list) and len(data) > 0:
                return pd.Timestamp(data[0]["date"]).date()
        except Exception as e:
            logger.debug(f"Could not get last date for {symbol}: {e}")
        return None
