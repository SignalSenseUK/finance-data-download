"""Finnhub provider for stock prices and company fundamentals."""

from __future__ import annotations

import time as _time
from datetime import date, datetime

import pandas as pd
import requests
from loguru import logger

from finance_downloader.core.base_provider import (
    BaseProvider,
    build_calendar_frame,
    calendar_event_id,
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

BASE_URL = "https://finnhub.io/api/v1"


class FinnhubProvider(BaseProvider):
    """
    Finnhub data provider.

    Free tier: 60 API calls/minute.
    Supports stock candles, company financials, and economic data.
    Get a free key at https://finnhub.io/
    """

    name = "finnhub"
    supported_data_types = [
        DataType.EOD_PRICES,
        DataType.FUNDAMENTALS,
        DataType.ECONOMIC_CALENDAR,
    ]

    default_api_key_env = "FINNHUB_API_KEY"

    def default_refresh_mode(self, data_type: DataType) -> RefreshMode:
        if data_type == DataType.ECONOMIC_CALENDAR:
            return RefreshMode.FULL
        return super().default_refresh_mode(data_type)

    def __init__(self, config: ProviderConfig | None = None) -> None:
        super().__init__(config)
        self._session = requests.Session()
        self._limiter = RateLimiter(
            calls_per_minute=self.config.rate_limit_per_minute or 60
        )

    @provider_retry
    def _get(
        self,
        endpoint: str,
        params: dict | None = None,
        *,
        not_found: ErrorCode = ErrorCode.SYMBOL_UNKNOWN,
    ) -> dict:
        self._limiter.acquire()
        req_params = dict(params) if params else {}
        req_params["token"] = self.api_key

        url = f"{BASE_URL}/{endpoint}"
        resp = http.get(
            self._session,
            url,
            params=req_params,
            timeout=30,
            not_found=not_found,
        )
        try:
            data = resp.json()
        except ValueError as exc:
            raise ProviderError(
                ErrorCode.PARSE_ERROR,
                redact(f"Invalid JSON response from Finnhub for {endpoint}: {exc}"),
                status=resp.status_code,
                retryable=False,
            ) from None
        if not isinstance(data, dict):
            raise ProviderError(
                ErrorCode.PARSE_ERROR,
                f"Unexpected non-object JSON response from Finnhub for {endpoint}",
                status=resp.status_code,
                retryable=False,
            )
        return data

    def download(
        self, job: DownloadJob, start_override: date | None = None
    ) -> pd.DataFrame:
        symbol = job.symbols[0]

        if job.data_type == DataType.EOD_PRICES:
            return self._download_candles(symbol, job, start_override)
        elif job.data_type == DataType.FUNDAMENTALS:
            return self._download_financials(symbol)
        elif job.data_type == DataType.ECONOMIC_CALENDAR:
            return self._download_economic_calendar(job, start_override)
        else:
            raise ValueError(f"Unsupported data type for Finnhub: {job.data_type}")

    def _download_candles(
        self, symbol: str, job: DownloadJob, start_override: date | None
    ) -> pd.DataFrame:
        """Download daily candle data via /stock/candle endpoint."""
        start = start_override or job.start_date or date(2020, 1, 1)
        end = job.end_date or date.today()

        # Convert to UNIX timestamps
        start_ts = int(datetime.combine(start, datetime.min.time()).timestamp())
        end_ts = int(datetime.combine(end, datetime.min.time()).timestamp())

        data = self._get("stock/candle", {
            "symbol": symbol,
            "resolution": "D",
            "from": start_ts,
            "to": end_ts,
        })

        if data.get("s") == "no_data" or "t" not in data:
            return pd.DataFrame()

        missing = [k for k in ("o", "h", "l", "c", "v") if k not in data]
        if missing:
            raise ProviderError(
                ErrorCode.PARSE_ERROR,
                f"Finnhub candle response for '{symbol}' missing fields {missing}",
                retryable=False,
            )
        try:
            df = pd.DataFrame({
                "date": pd.to_datetime(data["t"], unit="s"),
                "open": data["o"],
                "high": data["h"],
                "low": data["l"],
                "close": data["c"],
                "volume": data["v"],
            })
        except (ValueError, TypeError) as exc:
            raise ProviderError(
                ErrorCode.PARSE_ERROR,
                f"Finnhub candle response for '{symbol}' is malformed: {exc}",
                retryable=False,
            ) from None

        df = df.set_index("date")
        return df

    def _download_financials(self, symbol: str) -> pd.DataFrame:
        """Download company financial statements via /stock/financials-reported."""
        data = self._get("stock/financials-reported", {
            "symbol": symbol,
            "freq": "quarterly",
        })

        reports = data.get("data", [])
        if not reports:
            return pd.DataFrame()

        rows = []
        for report in reports:
            row = {
                "date": report.get("filedDate") or report.get("acceptedDate", ""),
                "period": report.get("period", ""),
                "year": report.get("year", ""),
                "quarter": report.get("quarter", ""),
                "form": report.get("form", ""),
            }
            # Flatten report fields
            for section in report.get("report", {}).values():
                if isinstance(section, list):
                    for item in section:
                        if isinstance(item, dict) and "concept" in item:
                            row[item["concept"]] = item.get("value")
            rows.append(row)

        df = pd.DataFrame(rows)
        if "date" in df.columns and not df.empty:
            df["date"] = pd.to_datetime(df["date"], errors="coerce")
            df = df.dropna(subset=["date"])
            df = df.set_index("date")
            df = df.sort_index()

        return df

    def _download_economic_calendar(
        self, job: DownloadJob, start_override: date | None
    ) -> pd.DataFrame:
        """Download economic calendar events via /calendar/economic endpoint."""
        params: dict[str, str] = {}
        start = start_override or job.start_date
        if start:
            params["from"] = str(start)
        if job.end_date:
            params["to"] = str(job.end_date)

        data = self._get("calendar/economic", params, not_found=ErrorCode.PROVIDER_HTTP)
        events = data.get("economicCalendar")
        if not isinstance(events, list):
            raise ProviderError(
                ErrorCode.PARSE_ERROR,
                "Finnhub calendar/economic response missing 'economicCalendar' list",
                retryable=False,
            )

        rows: list[dict[str, object]] = []
        timestamps: list[pd.Timestamp] = []
        for item in events:
            if not isinstance(item, dict):
                raise ProviderError(
                    ErrorCode.PARSE_ERROR,
                    "Finnhub calendar/economic record is not a JSON object",
                    retryable=False,
                )
            ts_utc = parse_calendar_timestamp_utc(
                item.get("time"), "Finnhub calendar/economic record"
            )
            country = parse_optional_str(item.get("country")) or ""
            event = parse_optional_str(item.get("event")) or ""
            timestamps.append(ts_utc)
            rows.append(
                {
                    "event_id": calendar_event_id(self.name, country, event, ts_utc),
                    "country": country,
                    "event": event,
                    "impact": parse_optional_str(item.get("impact"), lower=True),
                    "period": parse_optional_str(item.get("period")),
                    "actual": parse_optional_float(item.get("actual")),
                    "estimate": parse_optional_float(item.get("estimate")),
                    "prev": parse_optional_float(item.get("prev")),
                    "unit": parse_optional_str(item.get("unit")),
                }
            )

        return build_calendar_frame(rows, timestamps)

    def get_last_available_date(self, symbol: str, data_type: DataType) -> date | None:
        if data_type == DataType.ECONOMIC_CALENDAR:
            return None
        try:
            now_ts = int(_time.time())
            week_ago = now_ts - 7 * 86400
            data = self._get("stock/candle", {
                "symbol": symbol,
                "resolution": "D",
                "from": week_ago,
                "to": now_ts,
            })
            if data.get("s") != "no_data" and "t" in data:
                last_ts = max(data["t"])
                return datetime.fromtimestamp(last_ts).date()
        except Exception as e:
            logger.debug(f"Could not get last date for {symbol}: {e}")
        return None
