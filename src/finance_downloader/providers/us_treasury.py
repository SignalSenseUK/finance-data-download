"""US Treasury daily par yield curve provider."""

from __future__ import annotations

import io
import re
from datetime import date
from zoneinfo import ZoneInfo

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
from finance_downloader.core.storage import window_mask
from finance_downloader.utils import http
from finance_downloader.utils.clock import now_utc, system_clock
from finance_downloader.utils.http import provider_retry, redact
from finance_downloader.utils.rate_limiter import RateLimiter

TREASURY_CSV_BASE = (
    "https://home.treasury.gov/resource-center/data-chart-center/"
    "interest-rates/daily-treasury-rates.csv"
)
VALID_SYMBOL = "yield_curve"

_TENOR_HEADER_RE = re.compile(r"^(\d+(?:\.\d+)?) (Mo|Month|Yr|Year)$")
_EARLY_JAN_MAX_DAY = 10
# Treasury publishes on New York business days; used where no job settle_tz is available.
_TREASURY_TZ = "America/New_York"


def _normalize_tenor_header(header: str) -> str | None:
    """Normalize a Treasury tenor header (e.g. '1.5 Month' -> 'm1_5', '10 Yr' -> 'y10')."""
    match = _TENOR_HEADER_RE.match(header.strip())
    if not match:
        return None
    num = match.group(1).replace(".", "_")
    unit = match.group(2)
    prefix = "m" if unit in ("Mo", "Month") else "y"
    return f"{prefix}{num}"


def _tenor_sort_key(col: str) -> float:
    """Sort normalized tenor columns by maturity length in months."""
    unit = col[0]
    val = float(col[1:].replace("_", "."))
    return val * 12.0 if unit == "y" else val


class UsTreasuryProvider(BaseProvider):
    """
    US Treasury daily par yield curve provider (free, no API key required).

    The only valid symbol is 'yield_curve'.
    """

    name = "treasury"
    supported_data_types = [DataType.YIELD_CURVE]

    def __init__(self, config: ProviderConfig | None = None) -> None:
        super().__init__(config)
        self._session = requests.Session()
        self._limiter = RateLimiter(
            calls_per_minute=self.config.rate_limit_per_minute or 30
        )

    def requires_api_key(self) -> bool:
        return False

    @staticmethod
    def _today(tz_name: str) -> date:
        return now_utc(system_clock).astimezone(ZoneInfo(tz_name)).date()

    def default_refresh_mode(self, data_type: DataType) -> RefreshMode:
        return RefreshMode.ROLLING_OVERLAP

    @provider_retry
    def _fetch_year_csv(self, year: int) -> str:
        self._limiter.acquire()
        url = f"{TREASURY_CSV_BASE}/{year}/all"
        resp = http.get(
            self._session,
            url,
            params={
                "type": "daily_treasury_yield_curve",
                "field_tdr_date_value": str(year),
                "page": "",
                "_format": "csv",
            },
            timeout=30,
            not_found=ErrorCode.PROVIDER_HTTP,
        )
        return resp.text or ""

    def _parse_year_csv(self, csv_text: str, year: int) -> pd.DataFrame:
        if not csv_text.strip():
            return pd.DataFrame()

        try:
            raw = pd.read_csv(io.StringIO(csv_text))
        except (pd.errors.ParserError, pd.errors.EmptyDataError, ValueError) as exc:
            raise ProviderError(
                ErrorCode.PARSE_ERROR,
                redact(f"Invalid Treasury CSV for {year}: {exc}"),
                retryable=False,
            ) from None

        raw.columns = [str(c).strip() for c in raw.columns]
        if "Date" not in raw.columns:
            raise ProviderError(
                ErrorCode.PARSE_ERROR,
                f"Treasury CSV for {year} missing required 'Date' column",
                retryable=False,
            )

        if raw.empty:
            return pd.DataFrame()

        try:
            dates = pd.to_datetime(raw["Date"], format="%m/%d/%Y")
        except (ValueError, TypeError) as exc:
            raise ProviderError(
                ErrorCode.PARSE_ERROR,
                f"Treasury CSV for {year} has invalid dates: {exc}",
                retryable=False,
            ) from None
        if dates.isna().any():
            raise ProviderError(
                ErrorCode.PARSE_ERROR,
                f"Treasury CSV for {year} has rows with a blank Date",
                retryable=False,
            )

        cols: dict[str, pd.Series] = {}
        for col in raw.columns:
            if col == "Date":
                continue
            normalized = _normalize_tenor_header(col)
            if normalized is None:
                logger.warning(f"Dropping unrecognized Treasury yield curve header: {col!r}")
                continue
            cols[normalized] = pd.to_numeric(raw[col], errors="coerce").to_numpy()

        if not cols:
            raise ProviderError(
                ErrorCode.PARSE_ERROR,
                f"Treasury CSV for {year} contained no recognized tenor columns",
                retryable=False,
            )

        df = pd.DataFrame(cols, index=pd.DatetimeIndex(dates, name="date"))
        return df.sort_index()

    def download(self, job: DownloadJob, start_override: date | None = None) -> pd.DataFrame:
        if job.data_type != DataType.YIELD_CURVE:
            raise ValueError(f"Unsupported data type for Treasury: {job.data_type}")

        symbol = job.symbols[0]
        if symbol != VALID_SYMBOL:
            raise ProviderError(
                ErrorCode.SYMBOL_UNKNOWN,
                f"Invalid Treasury symbol '{symbol}': only '{VALID_SYMBOL}' is supported",
                retryable=False,
            )

        today = self._today(job.settle_tz)
        start = start_override or job.start_date or date(today.year - 2, 1, 1)
        end = min(job.end_date, today) if job.end_date is not None else today

        if start > end:
            return pd.DataFrame()

        frames: list[pd.DataFrame] = []
        for year in range(start.year, end.year + 1):
            try:
                csv_text = self._fetch_year_csv(year)
            except ProviderError as exc:
                if (
                    exc.status == 404
                    and year == today.year
                    and today.month == 1
                    and today.day <= _EARLY_JAN_MAX_DAY
                ):
                    logger.info(
                        f"Treasury yield curve for {year} returned 404 in early January; "
                        "treating year as empty"
                    )
                    continue
                raise

            year_df = self._parse_year_csv(csv_text, year)
            if not year_df.empty:
                frames.append(year_df)

        if not frames:
            return pd.DataFrame()

        combined = pd.concat(frames, axis=0, sort=False)
        combined = combined[~combined.index.duplicated(keep="last")]
        combined = combined.sort_index()
        ordered_cols = sorted(combined.columns, key=_tenor_sort_key)
        combined = combined[ordered_cols]
        return combined[window_mask(combined, start, end)]

    def get_last_available_date(self, symbol: str, data_type: DataType) -> date | None:
        if symbol != VALID_SYMBOL or data_type != DataType.YIELD_CURVE:
            return None
        today = self._today(_TREASURY_TZ)
        # Early in January the current year has no rows yet (or returns 404), so the latest
        # published date is in the previous year.
        for year in (today.year, today.year - 1):
            try:
                df = self._parse_year_csv(self._fetch_year_csv(year), year)
            except Exception as e:
                logger.debug(f"Could not get Treasury yield curve dates for {year}: {e}")
                continue
            if not df.empty:
                return df.index.max().date()
        return None
