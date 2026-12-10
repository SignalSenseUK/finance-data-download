"""EODHD (End of Day Historical Data) provider."""

from __future__ import annotations

from datetime import date

import pandas as pd
import requests
from loguru import logger

from finance_downloader.core.base_provider import (
    QUOTE_COLUMNS,
    BaseProvider,
    build_calendar_frame,
    calendar_event_id,
    empty_quotes_frame,
    parse_calendar_timestamp_utc,
    parse_optional_float,
    parse_optional_str,
)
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

BASE_URL = "https://eodhd.com/api"
DEFAULT_REALTIME_BATCH_SIZE = 15
DEFAULT_CALENDAR_PAGE_SIZE = 1000
# Quote timestamps are epoch seconds; anything above this (2100-01-01) is most likely
# milliseconds or garbage and is treated as missing rather than misparsed.
_MAX_QUOTE_EPOCH_SECONDS = 4_102_444_800


def _realtime_batch_size(extra: dict) -> int:
    value = extra.get("realtime_batch_size", DEFAULT_REALTIME_BATCH_SIZE)
    if isinstance(value, bool) or not isinstance(value, int) or value < 1:
        raise ValueError(
            f"EODHD extra['realtime_batch_size'] must be a positive integer, got {value!r}"
        )
    return value


_parse_quote_float = parse_optional_float


def _parse_quote_timestamp(value: object) -> pd.Timestamp:
    if value is None or value == "" or value == "NA" or isinstance(value, bool):
        return pd.NaT
    try:
        ts_int = int(float(value))  # type: ignore[arg-type]
    except (ValueError, TypeError, OverflowError):
        return pd.NaT
    if ts_int <= 0 or ts_int > _MAX_QUOTE_EPOCH_SECONDS:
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
        DataType.ECONOMIC_CALENDAR,
        DataType.REALTIME_QUOTE,
    ]

    default_api_key_env = "EODHD_API_KEY"
    _calendar_page_size = DEFAULT_CALENDAR_PAGE_SIZE

    def default_refresh_mode(self, data_type: DataType) -> RefreshMode:
        if data_type == DataType.ECONOMIC_CALENDAR:
            return RefreshMode.FULL
        return super().default_refresh_mode(data_type)

    def __init__(self, config: ProviderConfig | None = None) -> None:
        super().__init__(config)
        self._realtime_batch_size = _realtime_batch_size(self.config.extra)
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
        elif data_type == DataType.ECONOMIC_CALENDAR:
            return self._download_economic_calendar(job, start_override)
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

    def _download_economic_calendar(
        self, job: DownloadJob, start_override: date | None
    ) -> pd.DataFrame:
        """Download paged economic calendar events via /economic-events endpoint."""
        start = start_override or job.start_date
        end = job.end_date
        page_size = self._calendar_page_size
        offset = 0
        all_items: list[dict] = []

        while True:
            params: dict[str, object] = {"limit": page_size, "offset": offset}
            if start:
                params["from"] = str(start)
            if end:
                params["to"] = str(end)
            data = self._get("economic-events", params, not_found=ErrorCode.PROVIDER_HTTP)
            if not isinstance(data, list):
                raise ProviderError(
                    ErrorCode.PARSE_ERROR,
                    "EODHD economic-events response is not a list of records",
                    retryable=False,
                )
            for item in data:
                if not isinstance(item, dict):
                    raise ProviderError(
                        ErrorCode.PARSE_ERROR,
                        "EODHD economic-events record is not a JSON object",
                        retryable=False,
                    )
                all_items.append(item)
            if len(data) < page_size:
                break
            offset += len(data)

        rows: list[dict[str, object]] = []
        timestamps: list[pd.Timestamp] = []
        for item in all_items:
            ts_utc = parse_calendar_timestamp_utc(
                item.get("date"), "EODHD economic-events record"
            )
            country = parse_optional_str(item.get("country")) or ""
            event = parse_optional_str(item.get("type")) or ""
            timestamps.append(ts_utc)
            rows.append(
                {
                    "event_id": calendar_event_id(self.name, country, event, ts_utc),
                    "country": country,
                    "event": event,
                    "impact": None,
                    "period": parse_optional_str(item.get("period")),
                    "actual": parse_optional_float(item.get("actual")),
                    "estimate": parse_optional_float(item.get("estimate")),
                    "prev": parse_optional_float(item.get("previous")),
                    "unit": None,
                }
            )

        return build_calendar_frame(rows, timestamps)

    def get_quotes(self, symbols: list[str]) -> tuple[pd.DataFrame, dict[str, ErrorCode]]:
        """Fetch batched real-time (delayed) quotes from EODHD /real-time endpoint."""
        if not symbols:
            return empty_quotes_frame(), {}

        # Several requested spellings (SPY, SPY.US, spy) can map to one EODHD code;
        # request each code once and give every requested symbol one row.
        code_to_symbols: dict[str, list[str]] = {}
        for sym in dict.fromkeys(symbols):
            code_to_symbols.setdefault(self._symbol(sym).upper(), []).append(sym)
        unique_codes = list(code_to_symbols)

        rows: list[dict] = []
        row_index: list[str] = []
        errors: dict[str, ErrorCode] = {}
        batch_size = self._realtime_batch_size

        for offset in range(0, len(unique_codes), batch_size):
            codes = unique_codes[offset : offset + batch_size]
            batch_symbols = [sym for code in codes for sym in code_to_symbols[code]]

            params = {"s": ",".join(codes[1:])} if len(codes) > 1 else {}
            try:
                data = self._get(f"real-time/{codes[0]}", params)
            except ProviderError as exc:
                for sym in batch_symbols:
                    errors[sym] = exc.code
                continue
            except Exception as exc:
                logger.warning(
                    redact(f"EODHD real-time batch starting at {codes[0]} failed: {exc!r}")
                )
                for sym in batch_symbols:
                    errors[sym] = ErrorCode.INTERNAL_ERROR
                continue

            if isinstance(data, dict):
                items = [data]
            elif isinstance(data, list):
                items = data
            else:
                for sym in batch_symbols:
                    errors[sym] = ErrorCode.PARSE_ERROR
                continue

            batch_codes = set(codes)
            seen_codes: set[str] = set()
            for item in items:
                if not isinstance(item, dict):
                    continue
                raw_code = str(item.get("code", "")).upper()
                if raw_code not in batch_codes or raw_code in seen_codes:
                    continue
                seen_codes.add(raw_code)

                ts_utc = _parse_quote_timestamp(item.get("timestamp"))
                row = {
                    "timestamp_utc": ts_utc,
                    "open": _parse_quote_float(item.get("open")),
                    "high": _parse_quote_float(item.get("high")),
                    "low": _parse_quote_float(item.get("low")),
                    "close": _parse_quote_float(item.get("close")),
                    "volume": _parse_quote_float(item.get("volume")),
                    "previous_close": _parse_quote_float(item.get("previousClose")),
                    "change": _parse_quote_float(item.get("change")),
                    "change_pct": _parse_quote_float(item.get("change_p")),
                }
                price_keys = ("open", "high", "low", "close", "previous_close")
                if pd.isna(ts_utc) and all(pd.isna(row[k]) for k in price_keys):
                    for sym in code_to_symbols[raw_code]:
                        errors[sym] = ErrorCode.SYMBOL_UNKNOWN
                    continue
                for sym in code_to_symbols[raw_code]:
                    row_index.append(sym)
                    rows.append(dict(row))

            for code in codes:
                if code not in seen_codes:
                    for sym in code_to_symbols[code]:
                        errors[sym] = ErrorCode.SYMBOL_UNKNOWN

        if not rows:
            return empty_quotes_frame(), errors

        df = pd.DataFrame(rows, index=pd.Index(row_index, name="symbol"))
        df["timestamp_utc"] = pd.to_datetime(df["timestamp_utc"], utc=True)
        return df[QUOTE_COLUMNS], errors

    def get_last_available_date(self, symbol: str, data_type: DataType) -> date | None:
        if data_type in (DataType.ECONOMIC_CALENDAR, DataType.REALTIME_QUOTE):
            return None
        try:
            eodhd_sym = self._symbol(symbol)
            data = self._get(f"eod/{eodhd_sym}", {"order": "d", "limit": "1"})
            if data and isinstance(data, list) and len(data) > 0:
                return pd.Timestamp(data[0]["date"]).date()
        except Exception as e:
            logger.debug(f"Could not get last date for {symbol}: {e}")
        return None
