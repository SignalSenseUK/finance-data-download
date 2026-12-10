"""CFTC Commitments of Traders (COT) provider via the Socrata public reporting API."""

from __future__ import annotations

import re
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

CFTC_BASE_URL = "https://publicreporting.cftc.gov/resource"
PAGE_SIZE = 1000

TFF_DATASET_ID = "gpe5-46if"
DISAGG_DATASET_ID = "72hh-3qpy"

# '+' appears in consolidated market codes such as 13874+ (S&P 500 Consolidated).
_CODE_RE = re.compile(r"^[A-Za-z0-9_+-]+$")

# (group_prefix, long_source_field, short_source_field)
_DATASET_SPECS: dict[str, dict] = {
    TFF_DATASET_ID: {
        "groups": [
            ("lev", "lev_money_positions_long", "lev_money_positions_short"),
            ("am", "asset_mgr_positions_long", "asset_mgr_positions_short"),
            ("dealer", "dealer_positions_long_all", "dealer_positions_short_all"),
        ],
        "headline_group": "lev",
    },
    DISAGG_DATASET_ID: {
        "groups": [
            ("mm", "m_money_positions_long_all", "m_money_positions_short_all"),
            ("pm", "prod_merc_positions_long", "prod_merc_positions_short"),
            # Note the double underscore in the live CFTC Socrata field name.
            ("swap", "swap_positions_long_all", "swap__positions_short_all"),
        ],
        "headline_group": "mm",
    },
}


class CftcCotProvider(BaseProvider):
    """
    CFTC Commitments of Traders provider (free; optional CFTC_APP_TOKEN header).

    Symbol format: '<dataset_id>:<cftc_contract_market_code>'
      - gpe5-46if: Traders in Financial Futures (TFF), futures only
      - 72hh-3qpy: Disaggregated, futures only
    """

    name = "cftc"
    supported_data_types = [DataType.POSITIONING]
    default_api_key_env = "CFTC_APP_TOKEN"

    def __init__(self, config: ProviderConfig | None = None) -> None:
        super().__init__(config)
        self._session = requests.Session()
        self._limiter = RateLimiter(
            calls_per_minute=self.config.rate_limit_per_minute or 60
        )

    def requires_api_key(self) -> bool:
        return False

    def default_refresh_mode(self, data_type: DataType) -> RefreshMode:
        return RefreshMode.FULL

    def _parse_symbol(self, symbol: str) -> tuple[str, str]:
        if ":" not in symbol:
            raise ProviderError(
                ErrorCode.SYMBOL_UNKNOWN,
                f"Invalid CFTC symbol '{symbol}': expected '<dataset_id>:<code>'",
                retryable=False,
            )
        dataset_id, code = symbol.split(":", 1)
        if dataset_id not in _DATASET_SPECS or not _CODE_RE.match(code):
            raise ProviderError(
                ErrorCode.SYMBOL_UNKNOWN,
                f"Unsupported CFTC dataset or contract code in '{symbol}'",
                retryable=False,
            )
        return dataset_id, code

    @provider_retry
    def _fetch_page(self, dataset_id: str, params: dict[str, str]) -> list[dict]:
        self._limiter.acquire()
        headers = {"X-App-Token": self.api_key} if self.api_key else None
        url = f"{CFTC_BASE_URL}/{dataset_id}.json"
        resp = http.get(
            self._session,
            url,
            params=params,
            headers=headers,
            timeout=30,
            not_found=ErrorCode.SYMBOL_UNKNOWN,
        )
        try:
            data = resp.json()
        except ValueError as exc:
            raise ProviderError(
                ErrorCode.PARSE_ERROR,
                redact(f"Invalid JSON response from CFTC for {dataset_id}: {exc}"),
                status=resp.status_code,
                retryable=False,
            ) from None
        if not isinstance(data, list):
            raise ProviderError(
                ErrorCode.PARSE_ERROR,
                f"Unexpected non-list JSON response from CFTC for {dataset_id}",
                status=resp.status_code,
                retryable=False,
            )
        return data

    def download(self, job: DownloadJob, start_override: date | None = None) -> pd.DataFrame:
        if job.data_type != DataType.POSITIONING:
            raise ValueError(f"Unsupported data type for CFTC: {job.data_type}")

        symbol = job.symbols[0]
        dataset_id, code = self._parse_symbol(symbol)
        start = start_override or job.start_date
        end = job.end_date

        where_parts = [f"cftc_contract_market_code='{code}'"]
        if start is not None:
            where_parts.append(f"report_date_as_yyyy_mm_dd >= '{start.isoformat()}T00:00:00'")
        if end is not None:
            where_parts.append(f"report_date_as_yyyy_mm_dd <= '{end.isoformat()}T23:59:59'")
        where_clause = " AND ".join(where_parts)

        rows: list[dict] = []
        offset = 0
        while True:
            page = self._fetch_page(
                dataset_id,
                {
                    "$where": where_clause,
                    "$order": "report_date_as_yyyy_mm_dd ASC",
                    "$limit": str(PAGE_SIZE),
                    "$offset": str(offset),
                },
            )
            rows.extend(page)
            if len(page) < PAGE_SIZE:
                break
            offset += len(page)

        if not rows:
            raise ProviderError(
                ErrorCode.SYMBOL_UNKNOWN,
                f"No CFTC COT records found for '{symbol}'",
                retryable=False,
            )

        return self._build_dataframe(rows, dataset_id, symbol)

    def _build_dataframe(
        self, rows: list[dict], dataset_id: str, symbol: str
    ) -> pd.DataFrame:
        spec = _DATASET_SPECS[dataset_id]
        raw = pd.DataFrame(rows)

        required = ["report_date_as_yyyy_mm_dd", "open_interest_all"]
        for _, long_src, short_src in spec["groups"]:
            required.extend([long_src, short_src])

        missing = [col for col in required if col not in raw.columns]
        if missing:
            raise ProviderError(
                ErrorCode.PARSE_ERROR,
                f"CFTC response for '{symbol}' missing required fields {missing}",
                retryable=False,
            )

        try:
            dates = pd.to_datetime(raw["report_date_as_yyyy_mm_dd"]).dt.normalize()
        except (ValueError, TypeError) as exc:
            raise ProviderError(
                ErrorCode.PARSE_ERROR,
                f"CFTC response for '{symbol}' has invalid report dates: {exc}",
                retryable=False,
            ) from None

        out = pd.DataFrame(index=pd.DatetimeIndex(dates, name="date"))
        out["open_interest"] = pd.to_numeric(raw["open_interest_all"], errors="coerce").to_numpy()

        for prefix, long_src, short_src in spec["groups"]:
            long_vals = pd.to_numeric(raw[long_src], errors="coerce").to_numpy()
            short_vals = pd.to_numeric(raw[short_src], errors="coerce").to_numpy()
            out[f"{prefix}_long"] = long_vals
            out[f"{prefix}_short"] = short_vals
            out[f"{prefix}_net"] = long_vals - short_vals

        headline = spec["headline_group"]
        out["net"] = out[f"{headline}_net"]
        oi_nonzero = out["open_interest"].replace(0, float("nan"))
        out["pct_oi"] = 100.0 * out["net"] / oi_nonzero
        out["release_date_est"] = out.index + pd.Timedelta(days=3)

        return out.sort_index()

    def get_last_available_date(self, symbol: str, data_type: DataType) -> date | None:
        try:
            dataset_id, code = self._parse_symbol(symbol)
            rows = self._fetch_page(
                dataset_id,
                {
                    "$where": f"cftc_contract_market_code='{code}'",
                    "$order": "report_date_as_yyyy_mm_dd DESC",
                    "$limit": "1",
                },
            )
            if rows and "report_date_as_yyyy_mm_dd" in rows[0]:
                return pd.Timestamp(rows[0]["report_date_as_yyyy_mm_dd"]).date()
        except Exception as e:
            logger.debug(f"Could not get last date for CFTC '{symbol}': {e}")
        return None
